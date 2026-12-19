"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import base64
import hashlib
import logging
import multiprocessing
import multiprocessing.connection
import json
import os
import re
import socket
import socketserver
import platform
import pprint
from io import BytesIO
from tempfile import mkdtemp
import boto3
import time
import random
from datetime import datetime

import requests
from typing import Optional, Any, Dict, List, Type

from werkzeug.serving import DechunkedInput, ThreadedWSGIServer, WSGIRequestHandler
from werkzeug.exceptions import ClientDisconnected
from werkzeug.wsgi import LimitedStream
import botocore.exceptions
from moto.server import DomainDispatcherApplication, create_backend_app

from arcticdb.storage_fixtures.azure import AzureStorageFixtureFactory
from arcticdb.util.logger import get_logger
from arcticdb.util.utils import strtobool

from .api import *
from .utils import (
    GracefulProcessUtils,
    wait_for_server_to_come_up,
    safer_rmtree,
    get_ca_cert_for_testing,
)
from arcticc.pb2.storage_pb2 import EnvironmentConfigsMap
from arcticdb.version_store.helper import add_gcp_library_to_env, add_s3_library_to_env
from arcticdb_ext.storage import (
    AWSAuthMethod,
    NativeVariantStorage,
    GCPXMLSettings as NativeGCPXMLSettings,
    S3Settings as NativeS3Settings,
)
from arcticdb_ext.tools import S3Tool

# All storage client libraries to be imported on-demand to speed up start-up of ad-hoc test runs

_PermissionCapableFactory: Type["MotoS3StorageFixtureFactory"] = None  # To be set later

logging.getLogger("botocore").setLevel(logging.INFO)
logger = logging.getLogger("S3 Storage Fixture")


def _configure_moto_server_logging() -> None:
    """Drop the simulators' per-request log unless ARCTICDB_MOTO_VERBOSE is set."""
    if strtobool(os.getenv("ARCTICDB_MOTO_VERBOSE", "")):
        return

    werkzeug_logger = logging.getLogger("werkzeug")
    # In the server process werkzeug then adds its own stderr handler, so errors stay visible
    werkzeug_logger.propagate = False
    werkzeug_logger.setLevel(logging.ERROR)


class Key:
    def __init__(self, *, id: str, secret: str, user_name: str):
        self.id = id
        self.secret = secret
        self.user_name = user_name


class S3Bucket(StorageFixture):
    _FIELD_REGEX = {
        ArcticUriFields.HOST: re.compile("^s3://()([^:/]+)"),
        ArcticUriFields.BUCKET: re.compile("^s3://[^:]+(:)([^?]+)"),
        ArcticUriFields.USER: re.compile("[?&](access=)([^&]+)(&?)"),
        ArcticUriFields.PASSWORD: re.compile("[?&](secret=)([^&]+)(&?)"),
        ArcticUriFields.PATH_PREFIX: re.compile("[?&](path_prefix=)([^&]+)(&?)"),
        ArcticUriFields.CA_PATH: re.compile("[?&](CA_cert_path=)([^&]*)(&?)"),
        ArcticUriFields.SSL: re.compile("[?&](ssl=)([^&]+)(&?)"),
        ArcticUriFields.AWS_AUTH: re.compile("[?&](aws_auth=)([^&]+)(&?)"),
        ArcticUriFields.AWS_PROFILE: re.compile("[?&](aws_profile=)([^&]+)(&?)"),
    }

    key: Key
    _boto_bucket: Any = None

    def __init__(
        self,
        factory: "BaseS3StorageFixtureFactory",
        bucket: str,
        native_config: Optional[NativeVariantStorage] = None,
    ):
        super().__init__()
        self.factory = factory
        self.bucket = bucket
        self.native_config = native_config

        if isinstance(factory, _PermissionCapableFactory) and factory.enforcing_permissions:
            self.key = factory._create_user_get_key(bucket + "_user")
        else:
            self.key = factory.default_key

        self.arctic_uri = self.get_arctic_uri()

    def __exit__(self, exc_type, exc_value, traceback):
        if self.factory.clean_bucket_on_fixture_exit:
            self.factory.cleanup_bucket(self)
        if len(self.libs_from_factory) > 0:
            get_logger().warning(f"Libraries not cleared remaining {self.libs_from_factory.keys()}")

    def create_test_cfg(self, lib_name: str) -> EnvironmentConfigsMap:
        cfg = EnvironmentConfigsMap()
        if self.factory.default_prefix:
            with_prefix = f"{self.factory.default_prefix}/{lib_name}"
        else:
            with_prefix = False

        add_s3_library_to_env(
            cfg,
            lib_name=lib_name,
            env_name=Defaults.ENV,
            credential_name=self.key.id,
            credential_key=self.key.secret,
            bucket_name=self.bucket,
            endpoint=self.factory.endpoint,
            with_prefix=with_prefix,
            is_https=self.factory.endpoint.startswith("https://"),
            region=self.factory.region,
            use_mock_storage_for_testing=self.factory.use_mock_storage_for_testing,
            use_internal_client_wrapper_for_testing=self.factory.use_internal_client_wrapper_for_testing,
            ssl=self.factory.ssl,
            ca_cert_path=self.factory.client_cert_file,
            is_nfs_layout=False,
            use_raw_prefix=self.factory.use_raw_prefix,
            aws_auth=self.factory.aws_auth,
            aws_profile=self.factory.aws_profile,
            native_cfg=self.native_config,
        )  # client_cert_dir is skipped on purpose; It will be tested manually in other tests
        return cfg, self.native_config

    def get_arctic_uri(self, profile: Optional[str] = None):
        secure, host, port = re.match(r"(?:http(s?)://)?([^:/]+)(?::(\d+))?", self.factory.endpoint).groups()
        arctic_uri = f"s3{secure or ''}://{host}:{self.bucket}?"

        if self.factory.aws_auth == None or self.factory.aws_auth == AWSAuthMethod.DISABLED:
            arctic_uri += f"access={self.key.id}&secret={self.key.secret}"
        elif self.factory.aws_auth == AWSAuthMethod.STS_PROFILE_CREDENTIALS_PROVIDER:
            assert self.factory.aws_profile is not None
            arctic_uri += "aws_auth=sts"
            arctic_uri += f"&aws_profile={self.factory.aws_profile}"
        else:
            arctic_uri += "aws_auth=default"
            profile = profile or self.factory.aws_profile
            if profile:
                arctic_uri += f"&aws_profile={profile}"

        if port:
            arctic_uri += f"&port={port}"
        if self.factory.default_prefix:
            arctic_uri += f"&path_prefix={self.factory.default_prefix}"
        if self.factory.ssl:
            arctic_uri += "&ssl=True"
        if self.factory._test_only_is_nfs_layout:
            arctic_uri += "&_test_only_is_nfs_layout=True"
        if platform.system() == "Linux":
            if self.factory.client_cert_file:
                arctic_uri += f"&CA_cert_path={self.factory.client_cert_file}"
            # client_cert_dir is skipped on purpose; It will be tested manually in other tests

        return arctic_uri

    def set_permission(self, *, read: bool, write: bool):
        factory = self.factory
        assert isinstance(factory, _PermissionCapableFactory)
        assert factory.enforcing_permissions and self.key is not factory.default_key
        if read:
            factory._iam_admin.put_user_policy(
                UserName=self.key.user_name,
                PolicyName="bucket",
                PolicyDocument=factory._RW_POLICY if write else factory._RO_POLICY,
            )
        else:
            factory._iam_admin.delete_user_policy(UserName=self.key.user_name, PolicyName="bucket")

    def get_boto_bucket(self):
        """Lazy singleton. Not thread-safe."""
        if not self._boto_bucket:
            self._boto_bucket = self.factory._boto("s3", self.key, api="resource").Bucket(self.bucket)
        return self._boto_bucket

    def iter_underlying_object_names(self):
        return (obj.key for obj in self.get_boto_bucket().objects.all())

    def copy_underlying_objects_to(self, destination: "S3Bucket"):
        source_client = self.factory._boto("s3", self.key)
        dest = destination.get_boto_bucket()
        for key in self.iter_underlying_object_names():
            dest.copy({"Bucket": self.bucket, "Key": key}, key, SourceClient=source_client)

    def check_bucket(self, assert_on_fail=True):
        s3_tool = S3Tool(
            self.bucket, self.factory.default_key.id, self.factory.default_key.secret, self.factory.endpoint
        )
        content = s3_tool.list_bucket(self.bucket)

        logger.warning(f"Total objects left: {len(content)}")
        logger.warning(f"First 100: {content[0:100]}")
        logger.warning(f"BUCKET: {self.bucket}")
        left_from = set()
        for key in content:
            library_name = key.split("/")[1]  # get the name from object
            left_from.add(library_name)
        logger.warning(f"Left overs from libraries: {left_from}")
        if assert_on_fail:
            assert len(content) < 1


class NfsS3Bucket(S3Bucket):
    def create_test_cfg(self, lib_name: str) -> EnvironmentConfigsMap:
        cfg = EnvironmentConfigsMap()
        if self.factory.default_prefix:
            with_prefix = f"{self.factory.default_prefix}/{lib_name}"
        else:
            with_prefix = False

        add_s3_library_to_env(
            cfg,
            lib_name=lib_name,
            env_name=Defaults.ENV,
            credential_name=self.key.id,
            credential_key=self.key.secret,
            bucket_name=self.bucket,
            endpoint=self.factory.endpoint,
            with_prefix=with_prefix,
            is_https=self.factory.endpoint.startswith("https://"),
            region=self.factory.region,
            use_mock_storage_for_testing=self.factory.use_mock_storage_for_testing,
            ssl=self.factory.ssl,
            ca_cert_path=self.factory.client_cert_file,
            is_nfs_layout=True,
            use_raw_prefix=self.factory.use_raw_prefix,
            aws_auth=self.factory.aws_auth,
            aws_profile=self.factory.aws_profile,
        )  # client_cert_dir is skipped on purpose; It will be tested manually in other tests
        return cfg


class GcpS3Bucket(S3Bucket):
    def __init__(
        self,
        factory: "BaseGCPStorageFixtureFactory",
        bucket: str,
        native_config: Optional[NativeVariantStorage] = None,
    ):
        if any(sub in factory.endpoint for sub in ["http:", "https:"]):
            super().__init__(factory, bucket, native_config=native_config)
            self.arctic_uri = self.arctic_uri.replace("s3", "gcpxml", 1)
        else:
            StorageFixture.__init__(self)
            self.factory = factory
            self.bucket = bucket
            self.native_config = native_config

            host, port = re.match(r"(?:gcpxml://)?([^:/]+)(?::(\d+))?", factory.endpoint).groups()
            self.arctic_uri = f"gcpxml://{host}:{self.bucket}?"

            self.key = factory.default_key

            if factory.aws_auth == None or factory.aws_auth == AWSAuthMethod.DISABLED:
                self.arctic_uri += f"access={self.key.id}&secret={self.key.secret}"
            else:
                self.arctic_uri += "aws_auth=default"
            if port:
                self.arctic_uri += f"&port={port}"
            if factory.default_prefix:
                self.arctic_uri += f"&path_prefix={factory.default_prefix}"
            if factory.ssl:
                self.arctic_uri += "&ssl=True"
            if platform.system() == "Linux":
                if factory.client_cert_file:
                    self.arctic_uri += f"&CA_cert_path={self.factory.client_cert_file}"
                # client_cert_dir is skipped on purpose; It will be tested manually in other tests

    def create_test_cfg(self, lib_name: str) -> EnvironmentConfigsMap:
        cfg = EnvironmentConfigsMap()
        if self.factory.default_prefix:
            with_prefix = f"{self.factory.default_prefix}/{lib_name}"
        else:
            with_prefix = False

        add_gcp_library_to_env(
            cfg=cfg, lib_name=lib_name, env_name=Defaults.ENV, with_prefix=with_prefix
        )  # client_cert_dir is skipped on purpose; It will be tested manually in other tests
        return cfg, self.native_config


class BaseS3StorageFixtureFactory(StorageFixtureFactory):
    """Logic and fields common to real and mock S3"""

    endpoint: str
    region: str
    default_key: Key
    default_bucket: Optional[str] = None
    default_prefix: Optional[str] = None
    use_raw_prefix: bool = False
    clean_bucket_on_fixture_exit = True
    use_mock_storage_for_testing = None  # If set to true allows error simulation
    use_internal_client_wrapper_for_testing = None  # If set to true uses the internal client wrapper for testing
    _test_only_is_nfs_layout: bool = False

    def __init__(self, native_config: Optional[dict] = None):
        self.client_cert_file = None
        self.client_cert_dir = None
        self.ssl = False
        self.aws_auth = None
        self.aws_profile = None
        self.aws_profile_env: Dict[str, str] = {}
        self.aws_policy_name = None
        self.aws_role = None
        self.aws_role_arn = None
        self.sts_test_key = None
        self.native_config = native_config

    def __str__(self):
        return (
            f"{type(self).__name__}[endpoint={self.endpoint}, bucket={self.default_bucket}, prefix={self.default_prefix}, "
            f"use_raw_prefix={self.use_raw_prefix}]"
        )

    def _boto(self, service: str, key: Key, api="client"):
        ctor = getattr(boto3, api)
        return ctor(
            service_name=service,
            endpoint_url=self.endpoint if service == "s3" else self._iam_endpoint,
            region_name=self.region,
            aws_access_key_id=key.id,
            aws_secret_access_key=key.secret,
            verify=self.client_cert_file if self.client_cert_file else False,
        )

    def create_fixture(self) -> S3Bucket:
        return S3Bucket(self, self.default_bucket, self.native_config)

    def cleanup_bucket(self, b: S3Bucket):
        # When dealing with a potentially shared bucket, we only clear our the libs we know about:
        if not self.use_mock_storage_for_testing:
            # We are not writing to buckets in this case
            # and if we try to delete the bucket, it will fail
            b.slow_cleanup(failure_consequence="The following delete bucket call will also fail. ")
            b.check_bucket(assert_on_fail=True)


class BaseGCPStorageFixtureFactory(StorageFixtureFactory):
    """Logic and fields common to real and mock S3"""

    endpoint: str
    region: str
    default_key: Key
    default_bucket: Optional[str] = None
    default_prefix: Optional[str] = None
    use_raw_prefix: bool = False
    clean_bucket_on_fixture_exit = True
    use_mock_storage_for_testing = None  # If set to true allows error simulation
    use_internal_client_wrapper_for_testing = None  # If set to true uses the internal client wrapper for testing

    def __init__(self, native_config: Optional[dict] = None):
        self.client_cert_file = None
        self.client_cert_dir = None
        self.ssl = False
        self.aws_auth = None
        self.native_config = native_config

    def __str__(self):
        return f"{type(self).__name__}[{self.default_bucket or self.endpoint}]"

    def create_fixture(self) -> GcpS3Bucket:
        return GcpS3Bucket(self, self.default_bucket, self.native_config)

    def cleanup_bucket(self, b: GcpS3Bucket):
        # When dealing with a potentially shared bucket, we only clear our the libs we know about:
        if not self.use_mock_storage_for_testing:
            # We are not writing to buckets in this case
            # and if we try to delete the bucket, it will fail
            b.slow_cleanup(failure_consequence="The following delete bucket call will also fail. ")
            b.check_bucket(assert_on_fail=True)


def real_s3_from_environment_variables(
    shared_path: bool,
    native_config: Optional[NativeVariantStorage] = None,
    additional_suffix: str = "",
    validate=False,
    log=False,
) -> BaseS3StorageFixtureFactory:
    out = BaseS3StorageFixtureFactory(native_config=native_config)
    out.endpoint = os.getenv("ARCTICDB_REAL_S3_ENDPOINT", "")
    out.region = os.getenv("ARCTICDB_REAL_S3_REGION")
    out.default_bucket = os.getenv("ARCTICDB_REAL_S3_BUCKET")
    access_key = os.getenv("ARCTICDB_REAL_S3_ACCESS_KEY")
    secret_key = os.getenv("ARCTICDB_REAL_S3_SECRET_KEY")
    out.default_key = Key(id=access_key, secret=secret_key, user_name="unknown user")
    out.clean_bucket_on_fixture_exit = os.getenv("ARCTICDB_REAL_S3_CLEAR", "").lower() in ["true", "1"]
    out.ssl = out.endpoint.startswith("https://")
    if shared_path:
        out.default_prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_SHARED_PATH_PREFIX")
    else:
        out.default_prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_UNIQUE_PATH_PREFIX", "") + additional_suffix

    if log:
        logger.info(
            f"Real S3 fixture created {out}. shared_path={shared_path}, default_prefix={out.default_prefix}, "
            f"clean_on_exit={out.clean_bucket_on_fixture_exit}"
        )

    if validate:
        missing = []
        if not out.endpoint:
            missing.append("ARCTICDB_REAL_S3_ENDPOINT")
        if not out.region:
            missing.append("ARCTICDB_REAL_S3_REGION")
        if not out.default_bucket:
            missing.append("ARCTICDB_REAL_S3_BUCKET")
        if not access_key:
            missing.append("ARCTICDB_REAL_S3_ACCESS_KEY")
        if not secret_key:
            missing.append("ARCTICDB_REAL_S3_SECRET_KEY")

        assert not missing, f"Environment variables {missing} not set but required to use real S3 fixtures"

    return out


def real_gcp_from_environment_variables(
    shared_path: bool, native_config: Optional[NativeVariantStorage] = None, additional_suffix: str = ""
) -> BaseGCPStorageFixtureFactory:
    native_settings = NativeGCPXMLSettings()
    native_settings.bucket = os.getenv("ARCTICDB_REAL_GCP_BUCKET")
    native_settings.endpoint = os.getenv("ARCTICDB_REAL_GCP_ENDPOINT")
    native_settings.access = os.getenv("ARCTICDB_REAL_GCP_ACCESS_KEY")
    native_settings.secret = os.getenv("ARCTICDB_REAL_GCP_SECRET_KEY")
    out = BaseGCPStorageFixtureFactory(native_config=native_settings)
    out.default_key = Key(id=native_settings.access, secret=native_settings.secret, user_name="unknown user")
    out.default_bucket = native_settings.bucket
    out.clean_bucket_on_fixture_exit = os.getenv("ARCTICDB_REAL_GCP_CLEAR", "1").lower() in ["true", "1"]
    out.ssl = native_settings.endpoint.startswith("https://") if native_settings.endpoint is not None else False
    out.endpoint = native_settings.endpoint
    out._test_only_is_nfs_layout = False
    if shared_path:
        out.default_prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_SHARED_PATH_PREFIX")
    else:
        out.default_prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_UNIQUE_PATH_PREFIX", "") + additional_suffix
    return out


def real_s3_sts_from_environment_variables(
    user_name: str,
    role_name: str,
    policy_name: str,
    profile_name: str,
    native_config: NativeVariantStorage,
    config_file_path: str,
) -> BaseS3StorageFixtureFactory:
    additional_suffix = f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}"
    out = real_s3_from_environment_variables(False, native_config, additional_suffix)
    iam_client = boto3.client("iam", aws_access_key_id=out.default_key.id, aws_secret_access_key=out.default_key.secret)
    # Create IAM user
    try:
        iam_client.create_user(UserName=user_name)
        logger.info(f"User [{user_name}] created successfully.")
    except iam_client.exceptions.EntityAlreadyExistsException:
        logger.warning(f"User [{user_name}] already exists.")
    except Exception as e:
        logger.error(f"Error creating user [{user_name}]: {e}")
        raise e
    out.sts_test_key = Key(id=None, secret=None, user_name=user_name)

    account_id = (
        boto3.client("sts", aws_access_key_id=out.default_key.id, aws_secret_access_key=out.default_key.secret)
        .get_caller_identity()
        .get("Account")
    )
    # Create IAM role
    assume_role_policy_document = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "ec2.amazonaws.com", "AWS": account_id},
                "Action": "sts:AssumeRole",
            }
        ],
    }

    try:
        role_response = iam_client.create_role(
            RoleName=role_name, AssumeRolePolicyDocument=json.dumps(assume_role_policy_document)
        )
        out.aws_role_arn = role_response["Role"]["Arn"]
        out.aws_role = role_name
        logger.info(f"Role [{role_name}] created successfully.")
    except iam_client.exceptions.EntityAlreadyExistsException:
        out.aws_role_arn = f"arn:aws:iam::{account_id}:role/{role_name}"
        logger.warning(f"Role [{role_name}] already exists.")
    except Exception as e:
        logger.error(f"Error creating role [{role_name}]: {e}")
        raise e

    # Create a policy for S3 bucket access
    s3_access_policy_document = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [f"arn:aws:s3:::{out.default_bucket}"]},
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListObject"],
                "Resource": [f"arn:aws:s3:::{out.default_bucket}/*"],
            },
        ],
    }

    try:
        policy_response = iam_client.create_policy(
            PolicyName=policy_name, PolicyDocument=json.dumps(s3_access_policy_document)
        )
        out.aws_policy_name = policy_response["Policy"]["Arn"]
        logger.info("Policy created successfully.")
    except iam_client.exceptions.EntityAlreadyExistsException:
        out.aws_policy_name = f"arn:aws:iam::{account_id}:policy/{policy_name}"
        logger.warning("Policy already exists.")
    except Exception as e:
        logger.error(f"Error creating policy: {e}")
        raise e

    # Attach the policy to the role
    try:
        iam_client.attach_role_policy(RoleName=role_name, PolicyArn=out.aws_policy_name)
        logger.info("Policy attached to role successfully.")
    except Exception as e:
        logger.error(f"Error attaching policy to role: {e}")
        raise e

    # Create an inline policy for the user to assume the role
    assume_role_user_policy_document = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": "sts:AssumeRole",
                "Resource": f"arn:aws:iam::{account_id}:role/{role_name}",
            }
        ],
    }

    try:
        iam_client.put_user_policy(
            UserName=user_name,
            PolicyName="AssumeRolePolicy",
            PolicyDocument=json.dumps(assume_role_user_policy_document),
        )
        logger.info("Inline policy to assume role attached to user successfully.")
    except Exception as e:
        logger.error(f"Error attaching inline policy to user: {e}")
        raise e

    logger.info("User created with role to access bucket.")

    try:
        access_key_response = iam_client.create_access_key(UserName=user_name)
        out.sts_test_key.id = access_key_response["AccessKey"]["AccessKeyId"]
        out.sts_test_key.secret = access_key_response["AccessKey"]["SecretAccessKey"]
        logger.info("Access key created successfully.")
    except Exception as e:
        logger.error(f"Error creating access key: {e}")
        raise e

    out.native_config = NativeVariantStorage(
        NativeS3Settings(
            aws_auth=AWSAuthMethod.STS_PROFILE_CREDENTIALS_PROVIDER,
            aws_profile=profile_name,
            use_internal_client_wrapper_for_testing=False,
        )
    )
    out.aws_auth = AWSAuthMethod.STS_PROFILE_CREDENTIALS_PROVIDER
    out.aws_profile = profile_name
    real_s3_sts_write_local_credentials(out, config_file_path)
    out.default_key = Key(
        id="", secret="", user_name="unknown user"
    )  # Reset to ensure client can't fallback to default key+secret auth
    return out


def real_s3_sts_write_local_credentials(factory: BaseS3StorageFixtureFactory, config_file_path: str):
    base_profile_name = factory.aws_profile + "_base"
    aws_credentials = f"""
[profile {factory.aws_profile}]
role_arn = {factory.aws_role_arn}
source_profile = {base_profile_name}

[profile {base_profile_name}]
aws_access_key_id = {factory.sts_test_key.id}
aws_secret_access_key = {factory.sts_test_key.secret}
"""
    config_dir = os.path.dirname(config_file_path)
    os.makedirs(config_dir, exist_ok=True)

    with open(config_file_path, "w") as config_file:
        config_file.write(aws_credentials)


def real_s3_sts_resources_ready(factory: BaseS3StorageFixtureFactory):
    sts_client = boto3.client(
        "sts", aws_access_key_id=factory.sts_test_key.id, aws_secret_access_key=factory.sts_test_key.secret
    )
    for _ in range(20):
        try:
            assumed_role = sts_client.assume_role(RoleArn=factory.aws_role_arn, RoleSessionName="TestSession")
            logger.info("Boto3 assume role successful.")
            s3_client = boto3.client(
                "s3",
                aws_access_key_id=assumed_role["Credentials"]["AccessKeyId"],
                aws_secret_access_key=assumed_role["Credentials"]["SecretAccessKey"],
                aws_session_token=assumed_role["Credentials"]["SessionToken"],
            )
            response = s3_client.list_objects_v2(Bucket=factory.default_bucket)
            logger.info(f"S3 list objects test successful: {response['ResponseMetadata']['HTTPStatusCode']}")
            return
        except:
            logger.warning(
                f"Assume role failed. Retrying in 1 second..."
            )  # Don't print the exception as it could contain sensitive information, e.g. user id
            time.sleep(1)

    raise Exception("iam resources not ready")


def real_s3_sts_clean_up(role_name: str, policy_name: str, user_name: str):
    iam_client = boto3.client(
        "iam",
        aws_access_key_id=os.getenv("ARCTICDB_REAL_S3_ACCESS_KEY"),
        aws_secret_access_key=os.getenv("ARCTICDB_REAL_S3_SECRET_KEY"),
    )
    logger.info("Starting cleanup process...")
    try:
        for policy in iam_client.list_attached_role_policies(RoleName=role_name)["AttachedPolicies"]:
            iam_client.detach_role_policy(RoleName=role_name, PolicyArn=policy["PolicyArn"])
            iam_client.delete_policy(PolicyArn=policy["PolicyArn"])
        logger.info(f"Policy [{policy_name}] deleted successfully.")
    except Exception:
        logger.error(f"Error deleting policy [{policy_name}]")

    try:
        iam_client.delete_role(RoleName=role_name)
        logger.info(f"Role [{role_name}] deleted successfully.")
    except Exception:
        logger.error(f"Error deleting role [{role_name}]")  # Role could be non-existent as creation of it may fail

    try:
        for key in iam_client.list_access_keys(UserName=user_name)["AccessKeyMetadata"]:
            iam_client.delete_access_key(UserName=user_name, AccessKeyId=key["AccessKeyId"])
        logger.info("Access key deleted successfully.")
    except Exception:
        logger.error("Error deleting access key id")

    try:
        for policy_name in iam_client.list_user_policies(UserName=user_name)["PolicyNames"]:
            iam_client.delete_user_policy(UserName=user_name, PolicyName=policy_name)
        logger.info("Detached and deleted inline policy from user")

        # Delete the user
        iam_client.delete_user(UserName=user_name)
        logger.info(f"User [{user_name}] deleted successfully.")
    except Exception:
        logger.error(f"Error deleting user [{user_name}]")  # User could be non-existent as creation of it may fail


def mock_s3_with_error_simulation():
    """Creates a mock s3 storage fixture which can simulate errors depending on symbol names.

    The mock s3 is an internal ArctcDB construct and is intended to only test storage failures.
    For how to trigger failures you can refer to the documentation in mock_s3_client.hpp.
    """
    out = BaseS3StorageFixtureFactory()
    out.use_mock_storage_for_testing = True
    # We set some values which don't matter since we're using the mock storage
    out.default_key = Key(id="access key", secret="secret key", user_name="unknown user")
    out.endpoint = "http://test"
    out.region = "us-east-1"
    return out


class HostDispatcherApplication(DomainDispatcherApplication):
    _reqs_till_rate_limit = -1
    # When set to an access key id, any S3 request not signed with that key is rejected with 403. None disables.
    _enforced_access_key = None
    # When True, mimic a backend (e.g. Scality) that only accepts the legacy Content-MD5 digest on batch delete:
    # reject the flexible-checksum header the SDK forces by default, and require a correct Content-MD5 instead.
    _require_md5_checksum_on_delete_objs_request = False
    # When True, mimic a backend that does not implement response checksums at all, by rejecting any request
    # asking for them. Turn off to let requests through to moto, which does support them.
    _reject_checksum_mode = True
    # Number of upcoming checksum-validated GET responses whose body is corrupted in transit, keeping its length, so
    # the SDK sees a response checksum mismatch.
    _get_responses_to_corrupt = 0

    @staticmethod
    def _is_delete_objects(environ):
        query = environ.get("QUERY_STRING", "")
        if isinstance(query, bytes):
            query = query.decode("ascii", "replace")
        return environ.get("REQUEST_METHOD") == "POST" and "delete" in query.split("&")

    @staticmethod
    def _md5_checksum_error(environ):
        if environ.get("HTTP_X_AMZ_CHECKSUM_CRC64NVME"):
            return "BadDigest", "The CRC64NVME checksum is not supported by this backend."
        supplied = environ.get("HTTP_CONTENT_MD5")
        if not supplied:
            return "InvalidRequest", "Missing required header for this request: Content-MD5."
        body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
        environ["wsgi.input"] = BytesIO(body)
        expected = base64.b64encode(hashlib.md5(body).digest()).decode("ascii")
        if supplied != expected:
            return "BadDigest", "The Content-MD5 you specified did not match what we received."
        return None

    @staticmethod
    def _request_access_key(environ):
        # SigV4 Authorization header: "AWS4-HMAC-SHA256 Credential=<access_key_id>/<date>/<region>/s3/aws4_request, ..."
        auth = environ.get("HTTP_AUTHORIZATION", "")
        match = re.search(r"Credential=([^/,\s]+)/", auth)
        return match.group(1) if match else None

    def get_backend_for_host(self, host):
        """Maps a request's host to the moto app instance that serves it."""
        if host is None:
            return None
        # Both the S3 and the IAM endpoint map here, so they share one moto app instance and therefore one set of
        # data: /moto-api/reset is posted to the IAM endpoint and must reset the S3 backend. Fixtures address the
        # server by IPv4 literal, never by name, because on Windows "localhost" resolves to ::1 first and the
        # server binds IPv4 only, so every connection wastes ~2s failing over.
        if "s3" in host or host in ("localhost", "127.0.0.1"):
            return "s3"
        elif host == "moto_api":
            return "moto_api"
        else:
            raise RuntimeError(f"Unknown host {host}")

    def __call__(self, environ, start_response):
        path_info: bytes = environ.get("PATH_INFO", "")

        with self.lock:
            # Check for x-amz-checksum-mode header
            if self._reject_checksum_mode and environ.get("HTTP_X_AMZ_CHECKSUM_MODE") == "enabled":
                response_body = (
                    b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                    b"<Error><Code>MissingContentLength</Code>"
                    b"<Message>You must provide the Content-Length HTTP header.</Message></Error>"
                )
                start_response(
                    "411 Length Required", [("Content-Type", "text/xml"), ("Content-Length", str(len(response_body)))]
                )
                return [response_body]

            # Mimic a backend that only accepts the legacy Content-MD5 digest on batch delete. The check is scoped
            # to DeleteObjects (POST ?delete) because that is the only request the SDK requires a checksum header to
            # by default
            if self._require_md5_checksum_on_delete_objs_request and self._is_delete_objects(environ):
                error = self._md5_checksum_error(environ)
                if error:
                    code, message = error
                    response_body = (
                        b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>'
                        + code.encode()
                        + b"</Code><Message>"
                        + message.encode()
                        + b"</Message></Error>"
                    )
                    start_response(
                        "400 Bad Request", [("Content-Type", "text/xml"), ("Content-Length", str(len(response_body)))]
                    )
                    return [response_body]
            # Mock ec2 imds responses for testing
            if path_info in (
                "/latest/dynamic/instance-identity/document",
                b"/latest/dynamic/instance-identity/document",
            ):
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"Something to prove imds is reachable"]

            # Allow setting up a rate limit
            if path_info in ("/rate_limit", b"/rate_limit"):
                length = int(environ["CONTENT_LENGTH"])
                body = environ["wsgi.input"].read(length).decode("ascii")
                self._reqs_till_rate_limit = int(body)
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"Limit accepted"]

            # Allow enforcing that requests are signed with a specific access key id (empty body disables)
            if path_info in ("/enforce_access_key", b"/enforce_access_key"):
                length = int(environ["CONTENT_LENGTH"])
                body = environ["wsgi.input"].read(length).decode("ascii")
                self._enforced_access_key = body or None
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"Access key enforcement set"]

            # Allow toggling the Content-MD5-only batch delete behaviour (body "1" to enable, "0" to disable)
            if path_info in (
                "/require_md5_checksum_on_delete_objs_request",
                b"/require_md5_checksum_on_delete_objs_request",
            ):
                length = int(environ["CONTENT_LENGTH"])
                body = environ["wsgi.input"].read(length).decode("ascii")
                self._require_md5_checksum_on_delete_objs_request = bool(int(body))
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"md5 checksum requirement set"]

            # Corrupt the body of the next N checksum-validated GET responses
            if path_info in ("/corrupt_get_responses", b"/corrupt_get_responses"):
                length = int(environ["CONTENT_LENGTH"])
                body = environ["wsgi.input"].read(length).decode("ascii")
                self._get_responses_to_corrupt = int(body)
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"get response corruption set"]

            # Allow toggling the rejection of response checksum requests (body "1" to reject, "0" to allow)
            if path_info in ("/reject_checksum_mode", b"/reject_checksum_mode"):
                length = int(environ["CONTENT_LENGTH"])
                body = environ["wsgi.input"].read(length).decode("ascii")
                self._reject_checksum_mode = bool(int(body))
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"checksum mode rejection set"]

            if self._reqs_till_rate_limit == 0:
                response_body = (
                    b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message>'
                    b"<RequestId>176C22715A856A29</RequestId><HostId>9Gjjt1m+cjU4OPvX9O9/8RuvnG41MRb/18Oux2o5H5MY7ISNTlXN+Dz9IG62/ILVxhAGI0qyPfg=</HostId></Error>"
                )
                start_response(
                    "503 Slow Down", [("Content-Type", "text/xml"), ("Content-Length", str(len(response_body)))]
                )
                return [response_body]
            else:
                self._reqs_till_rate_limit -= 1

            # Lets add ability to identify type as S3
            if "/whoami" in path_info:
                start_response("200 OK", [("Content-Type", "text/plain")])
                return [b"Moto AWS S3"]

            if self._enforced_access_key is not None and self._request_access_key(environ) != self._enforced_access_key:
                response_body = (
                    b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code>'
                    b"<Message>Access Denied</Message></Error>"
                )
                start_response(
                    "403 Forbidden", [("Content-Type", "text/xml"), ("Content-Length", str(len(response_body)))]
                )
                return [response_body]

            # The C++ SDK names the checksum it sends in the body trailer through x-amz-trailer, while moto only stores
            # one when the request carries botocore's x-amz-sdk-checksum-algorithm.
            trailer = environ.get("HTTP_X_AMZ_TRAILER", "")
            if trailer.startswith("x-amz-checksum-") and "HTTP_X_AMZ_SDK_CHECKSUM_ALGORITHM" not in environ:
                environ["HTTP_X_AMZ_SDK_CHECKSUM_ALGORITHM"] = trailer[len("x-amz-checksum-") :].upper()

            checksum_mode = environ.get("HTTP_X_AMZ_CHECKSUM_MODE")
            corrupt = False
            if checksum_mode is not None:
                environ["HTTP_X_AMZ_CHECKSUM_MODE"] = checksum_mode.upper()
                if environ.get("REQUEST_METHOD") == "GET" and self._get_responses_to_corrupt > 0:
                    self._get_responses_to_corrupt -= 1
                    corrupt = True

        if not corrupt:
            return super().__call__(environ, start_response)
        else:
            body = bytearray(b"".join(super().__call__(environ, start_response)))
            if body:
                body[len(body) // 2] ^= 0xFF
            return [bytes(body)]


class GcpHostDispatcherApplication(HostDispatcherApplication):
    """GCP's S3 implementation does not have batch delete."""

    def __call__(self, environ, start_response):
        path_info: bytes = environ.get("PATH_INFO", "")

        if environ["REQUEST_METHOD"] == "POST" and environ["QUERY_STRING"] == "delete":
            response_body = (
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b"<Error>"
                b"<Code>NotImplemented</Code>"
                b"<Message>A header or query you provided requested a function that is not implemented.</Message>"
                b"<Details>POST ?delete is not implemented for objects.</Details>"
                b"</Error>"
            )
            start_response(
                "501 Not Implemented", [("Content-Type", "text/xml"), ("Content-Length", str(len(response_body)))]
            )
            return [response_body]

        # Lets add ability to identify type as GCP
        if "/whoami" in path_info:
            start_response("200 OK", [("Content-Type", "text/plain")])
            return [b"Moto GCP"]

        return super().__call__(environ, start_response)


class _DiscardingWriter:
    def write(self, data):
        return len(data)

    def flush(self):
        pass


class KeepAliveRequestHandler(WSGIRequestHandler):
    """werkzeug's dev server closes the connection after every response, so every S3 request opens a new connection
    and leaves a TIME_WAIT entry behind. Across a test run that exhausts the loopback ports on Windows, and connects
    then fail with WinError 10048. Keep connections open so that clients reuse them.

    werkzeug closes because http.server does not skip a request body the application left unread, so do that here.
    After each response werkzeug also reads whatever is waiting on the socket, which on a kept-alive connection would
    swallow the next request, so it is shown a socket at EOF and an empty stream instead.
    """

    # Headers and body go out in separate sends, and with Nagle on the body then waits for the client's delayed ACK,
    # which is 40ms on Linux
    disable_nagle_algorithm = True
    # Free the thread of an idle connection. This also bounds each blocking read or write. Longer than clients' idle
    # limits (libcurl's CURLOPT_MAXAGE_CONN default is 118s; Windows uses WinHTTP), so a reuse rarely races the close
    timeout = 300
    _eof_socket = None
    _in_wsgi = False

    def make_environ(self):
        # Runs while run_wsgi has swapped the socket and stream out, so give the app the real ones
        environ = super().make_environ()
        environ["werkzeug.socket"] = self._connection
        if environ.get("wsgi.input_terminated"):
            environ["wsgi.input"] = DechunkedInput(self._rfile)
        else:
            environ["wsgi.input"] = LimitedStream(self._rfile, int(environ.get("CONTENT_LENGTH") or 0))
        self._request_body = environ["wsgi.input"]
        return environ

    def send_header(self, keyword, value):
        # Only drop the header werkzeug forces on app responses: http.server's own error responses still close
        forced_close = keyword.lower() == "connection" and value.lower() == "close"
        keeping_alive = self._in_wsgi and self.request_version == "HTTP/1.1"
        if not (forced_close and keeping_alive):
            super().send_header(keyword, value)

    def end_headers(self):
        super().end_headers()
        # werkzeug sends whatever body the app returns, even for HEAD (HostDispatcherApplication's own responses have
        # one), and the client would read it as the start of the next response
        if self._in_wsgi and self.command == "HEAD":
            self.wfile = _DiscardingWriter()

    def run_wsgi(self):
        if KeepAliveRequestHandler._eof_socket is None:
            eof_socket, peer = socket.socketpair()
            peer.close()
            KeepAliveRequestHandler._eof_socket = eof_socket
        self._request_body = None
        # end_headers swaps wfile for HEAD responses
        self._connection, self._rfile, self._wfile = self.connection, self.rfile, self.wfile
        self.connection, self.rfile = KeepAliveRequestHandler._eof_socket, BytesIO()
        self._in_wsgi = True
        try:
            super().run_wsgi()
        finally:
            self._in_wsgi = False
            self.connection, self.rfile, self.wfile = self._connection, self._rfile, self._wfile
        if self.close_connection or self._request_body is None:
            return
        try:
            while self._request_body.read(1 << 16):
                pass
        except (OSError, ValueError, ClientDisconnected):
            self.close_connection = True


class _NoFqdnThreadedWSGIServer(ThreadedWSGIServer):
    """ThreadedWSGIServer that skips HTTPServer's socket.getfqdn() reverse-DNS lookup during bind."""

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port


def _create_moto_server(app, port, key_file, cert_file, host="127.0.0.1"):
    return _NoFqdnThreadedWSGIServer(
        host,
        port,
        app,
        handler=KeepAliveRequestHandler,
        ssl_context=(cert_file, key_file) if cert_file and key_file else None,
    )


def _run_moto_server(app, port, key_file, cert_file, port_conn=None):
    _configure_moto_server_logging()
    server = _create_moto_server(app, port, key_file, cert_file)
    server.log_startup()
    if port_conn is not None:
        with port_conn:
            try:
                port_conn.send(server.server_port)
            except Exception:
                server.server_close()
                raise
    server.serve_forever()


def run_s3_server(port, key_file, cert_file, port_conn=None):
    _run_moto_server(HostDispatcherApplication(create_backend_app), port, key_file, cert_file, port_conn=port_conn)


def run_gcp_server(port, key_file, cert_file, port_conn=None):
    _run_moto_server(GcpHostDispatcherApplication(create_backend_app), port, key_file, cert_file, port_conn=port_conn)


def is_server_type(url: str, server_type: str):
    """Check if a server is of certain type.

    /whoami url is added to Moto* objects to identify GCP or S3"""
    try:
        response = requests.get(url, verify=False)
        if response.status_code == 200 and server_type in response.text:
            return True
    except Exception as e:
        logger.error(f"Error during server type check: {e}")
        return False
    logger.error(f"Was not of expected type: status code {response.status_code}, text: {response.text}")
    return False


def create_bucket(s3_client, bucket_name, max_retries=15):
    for i in range(max_retries):
        try:
            s3_client.create_bucket(Bucket=bucket_name)
            return
        except botocore.exceptions.EndpointConnectionError as e:
            if i >= max_retries - 1:
                raise
            logger.warning(f"S3 create bucket failed. Retry {1}/{max_retries}")
            time.sleep(1)
        except Exception as e:
            logger.error(f"create_bucket - Error: {e.response['Error']['Message']}")
            pprint.pprint(e.response)


class MotoS3StorageFixtureFactory(BaseS3StorageFixtureFactory):
    default_key = Key(id="awd", secret="awd", user_name="dummy")
    _RO_POLICY: str
    _RW_POLICY: str
    # An IPv4 literal, not "localhost": see get_backend_for_host
    host = "127.0.0.1"
    region = "us-east-1"
    port: int
    endpoint: str
    _enforcing_permissions = False
    _iam_endpoint: str
    _p: Optional[multiprocessing.Process] = None
    working_dir: Optional[str] = None
    _s3_admin: Any
    _iam_admin: Any = None
    _bucket_id = 0
    _server_target = staticmethod(run_s3_server)
    _server_type = "S3"

    def __init__(
        self,
        use_ssl: bool,
        ssl_test_support: bool,
        bucket_versioning: bool,
        default_prefix: str = None,
        use_raw_prefix: bool = False,
        use_mock_storage_for_testing: bool = False,
        use_internal_client_wrapper_for_testing: bool = False,
        native_config: Optional[NativeVariantStorage] = None,
        _test_only_is_nfs_layout: bool = False,
        port: int = 0,
        shared_server: Optional["MotoS3StorageFixtureFactory"] = None,
    ):
        super().__init__(native_config)
        self.http_protocol = "https" if use_ssl else "http"
        self.ssl_test_support = ssl_test_support
        self.bucket_versioning = bucket_versioning
        self.default_prefix = default_prefix
        self.use_raw_prefix = use_raw_prefix
        self.use_mock_storage_for_testing = use_mock_storage_for_testing
        self.use_internal_client_wrapper_for_testing = use_internal_client_wrapper_for_testing
        self._test_only_is_nfs_layout = _test_only_is_nfs_layout
        self._requested_port = port
        self._shared_server = shared_server
        self._owns_server = shared_server is None
        self.port = port
        self.endpoint = f"{self.http_protocol}://{self.host}:{port}" if port else ""
        self._iam_endpoint = self.endpoint
        self._p = None
        self.working_dir = None
        self._live_buckets: List[S3Bucket] = []
        self._bucket_id = 0
        # This is needed because we might have multiple factory instances in the same test run
        # and we need to make sure the bucket names are unique
        # set the unique_id to the current UNIX timestamp to avoid conflicts
        self.unique_id = str(int(time.time()))

    def bucket_name(self, bucket_type="s3"):
        if self._shared_server is not None:
            return self._shared_server.bucket_name(bucket_type)
        # We need to increment the bucket_id for each new bucket
        self._bucket_id += 1
        # We need the unique_id because we have tests that are creating the factory directly
        # and not using the fixtures
        # so this guarantees a unique bucket name
        return f"test-{bucket_type}-bucket-{self.unique_id}-{self._bucket_id}"

    def is_server_type(url: str, server_type: str):
        try:
            response = requests.get(url, verify=False)
            if response.status_code == 200 and server_type in response.text:
                return True
        except Exception:
            pass
        return False

    def _start_server(self):
        self.working_dir = mkdtemp(suffix=type(self).__name__)
        self.ssl = (
            self.http_protocol == "https"
        )  # In real world, using https protocol doesn't necessarily mean ssl will be verified
        if self.ssl_test_support:
            self.ca, self.key_file, self.cert_file, self.client_cert_file = get_ca_cert_for_testing(self.working_dir)
        else:
            self.ca = ""
            self.key_file = ""
            self.cert_file = ""
            self.client_cert_file = ""
        self.client_cert_dir = self.working_dir

        spawn_context = multiprocessing.get_context(
            "spawn"
        )  # In py3.7, multiprocess with forking will lead to seg fault in moto, possibly due to the handling of file descriptors
        parent_conn, child_conn = spawn_context.Pipe(duplex=False)
        with parent_conn:
            with child_conn:
                self._p = spawn_context.Process(
                    target=self._server_target,
                    args=(
                        self._requested_port,
                        self.key_file if self.http_protocol == "https" else None,
                        self.cert_file if self.http_protocol == "https" else None,
                        child_conn,
                    ),
                )
                self._p.start()

            ready = multiprocessing.connection.wait([parent_conn, self._p.sentinel], timeout=120)
            assert ready, "Timed out waiting for moto process to bind a port"
            assert parent_conn in ready, "moto process died before reporting its bound port"
            try:
                port = parent_conn.recv()
            except (EOFError, BrokenPipeError) as e:
                raise AssertionError("moto process died before reporting its bound port") from e

        self.port = port
        self.endpoint = f"{self.http_protocol}://{self.host}:{port}"
        self._iam_endpoint = f"{self.http_protocol}://{self.host}:{port}"

        wait_for_server_to_come_up(self.endpoint, "moto", self._p, timeout=60)
        assert is_server_type(
            self.endpoint + "/whoami", self._server_type
        ), f"The server has not identified as {self._server_type}"

    def _attach_shared_server(self):
        shared = self._shared_server
        assert shared is not None
        assert self._requested_port == 0, "Shared Moto server cannot honor an explicit port"
        assert (
            shared.http_protocol == self.http_protocol
        ), f"Shared moto server protocol mismatch: {shared.http_protocol} != {self.http_protocol}"
        assert (
            shared._server_type == self._server_type
        ), f"Shared moto server type mismatch: {shared._server_type} != {self._server_type}"
        assert shared._p is not None and shared._p.is_alive(), "Shared moto server process is not running"

        self.ssl = self.http_protocol == "https"
        if self.ssl_test_support:
            if shared.ssl_test_support and shared.client_cert_file:
                self.ca = shared.ca
                self.key_file = shared.key_file
                self.cert_file = shared.cert_file
                self.client_cert_file = shared.client_cert_file
                self.client_cert_dir = shared.client_cert_dir
            else:
                self.working_dir = mkdtemp(suffix=type(self).__name__)
                self.ca, self.key_file, self.cert_file, self.client_cert_file = get_ca_cert_for_testing(
                    self.working_dir
                )
                self.client_cert_dir = self.working_dir
        else:
            self.ca = ""
            self.key_file = ""
            self.cert_file = ""
            self.client_cert_file = ""
            self.client_cert_dir = shared.client_cert_dir

        self._p = shared._p
        self.port = shared.port
        self.endpoint = shared.endpoint
        self._iam_endpoint = shared._iam_endpoint
        self._live_buckets = shared._live_buckets

    def _cleanup_server(self):
        if self._owns_server and self._p is not None:
            GracefulProcessUtils.terminate(self._p)
        self._p = None
        if self.working_dir is not None:
            safer_rmtree(self, self.working_dir)
            self.working_dir = None

    def _safe_enter(self):
        if self._shared_server is not None:
            self._attach_shared_server()
            self._s3_admin = self._boto(service="s3", key=self.default_key)
            return self

        last_error = None
        for i in range(5):  # Retry startup if the spawned moto process dies transiently under load
            try:
                logger.info(f"Attempt to start server - {i}")
                self._start_server()
                self._s3_admin = self._boto(service="s3", key=self.default_key)
                logger.info(f"Moto {self._server_type} STARTED!!! on port {self.port}")
                return self
            except BaseException as e:
                self._cleanup_server()
                if not isinstance(e, Exception):
                    raise
                last_error = e
                logger.error(f"Error during startup of Moto {self._server_type}. Trying again. Error: {e}")

        raise last_error

    def __exit__(self, exc_type, exc_value, traceback):
        self._cleanup_server()

    def _create_user_get_key(self, user: str, iam=None):
        iam = iam or self._iam_admin
        user_id = iam.create_user(UserName=user)["User"]["UserId"]
        response = iam.create_access_key(UserName=user)["AccessKey"]
        return Key(id=response["AccessKeyId"], secret=response["SecretAccessKey"], username=user)

    @property
    def enforcing_permissions(self):
        return self._enforcing_permissions

    @enforcing_permissions.setter
    def enforcing_permissions(self, enforcing: bool):
        assert self._owns_server, "Cannot toggle Moto global auth enforcement on a shared server"
        # Inspired by https://github.com/getmoto/moto/blob/master/tests/test_s3/test_s3_auth.py
        if enforcing == self._enforcing_permissions:
            return
        if enforcing and not self._iam_admin:
            iam = self._boto(service="iam", key=self.default_key)

            def _policy(*statements):
                return json.dumps({"Version": "2012-10-17", "Statement": statements})

            policy = _policy(
                {"Effect": "Allow", "Action": "s3:*", "Resource": "*"},
                {"Effect": "Allow", "Action": "iam:*", "Resource": "*"},
            )
            policy_arn = iam.create_policy(PolicyName="admin", PolicyDocument=policy)["Policy"]["Arn"]

            self._RO_POLICY = _policy({"Effect": "Allow", "Action": ["s3:List*", "s3:Get*"], "Resource": "*"})
            self._RW_POLICY = _policy({"Effect": "Allow", "Action": "s3:*", "Resource": "*"})

            key = self._create_user_get_key("admin", iam)
            iam.attach_user_policy(UserName="admin", PolicyArn=policy_arn)
            self._iam_admin = self._boto(service="iam", key=key)
            self._s3_admin = self._boto(service="s3", key=key)

        # The number is the remaining requests before permission checks kick in
        requests.post(self._iam_endpoint + "/moto-api/reset-auth", "0" if enforcing else "inf")
        self._enforcing_permissions = enforcing

    def create_fixture(self) -> S3Bucket:
        bucket = self.bucket_name("s3")
        create_bucket(self._s3_admin, bucket)
        if self.bucket_versioning:
            self._s3_admin.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})

        out = S3Bucket(self, bucket, self.native_config)
        self._live_buckets.append(out)
        return out

    def cleanup_bucket(self, b: S3Bucket):
        self._live_buckets.remove(b)
        if not self._p.is_alive():
            logger.warning(
                f"Moto server process (port {self.port}) died before bucket cleanup — skipping cleanup of {b.bucket}"
            )
            return
        try:
            self._cleanup_bucket_inner(b)
        except botocore.exceptions.EndpointConnectionError:
            logger.warning(
                f"Moto server process (port {self.port}) died during bucket cleanup — skipping cleanup of {b.bucket}"
            )

    def _cleanup_bucket_inner(self, b: S3Bucket):
        if len(self._live_buckets):
            if not self.use_mock_storage_for_testing:
                # We are not writing to buckets in this case
                # and if we try to delete the bucket, it will fail
                b.slow_cleanup(failure_consequence="The following delete bucket call will also fail. ")
            try:
                self._s3_admin.delete_bucket(Bucket=b.bucket)
            except botocore.exceptions.ClientError as e:
                code = e.response["Error"]["Code"]
                if code == "BucketNotEmpty":
                    b.get_boto_bucket().objects.all().delete()
                    self._s3_admin.delete_bucket(Bucket=b.bucket)
                elif code != "NoSuchBucket":
                    raise e
        else:
            try:
                requests.post(
                    self._iam_endpoint + "/moto-api/reset", verify=False
                )  # If CA cert verify fails, it will take ages for this line to finish
            except Exception:
                # We clean bucket at session level so failure here does not matter
                pass
            self._iam_admin = None


_PermissionCapableFactory = MotoS3StorageFixtureFactory


class MotoNfsBackedS3StorageFixtureFactory(MotoS3StorageFixtureFactory):
    def create_fixture(self) -> NfsS3Bucket:
        bucket = self.bucket_name("nfs")
        create_bucket(self._s3_admin, bucket)
        out = NfsS3Bucket(self, bucket)
        self._live_buckets.append(out)
        return out


class MotoGcpS3StorageFixtureFactory(MotoS3StorageFixtureFactory):
    _server_target = staticmethod(run_gcp_server)
    _server_type = "GCP"

    def create_fixture(self) -> GcpS3Bucket:
        bucket = self.bucket_name("gcp")
        create_bucket(self._s3_admin, bucket)
        out = GcpS3Bucket(self, bucket)
        self._live_buckets.append(out)
        return out
