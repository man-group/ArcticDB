"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import re
import shutil
import ssl
import stat
import tempfile
import uuid
import requests
from typing import TYPE_CHECKING, Optional, Tuple, Union
from tempfile import mkdtemp
from urllib.parse import urlsplit

from arcticdb.util.logger import get_logger
from arcticdb_ext import get_config_int, set_config_int, unset_config_int
from arcticdb_ext.storage import NativeVariantStorage
from azure.core.exceptions import ResourceNotFoundError

from .api import *
from .utils import (
    _LINUX,
    GracefulProcessUtils,
    handle_cleanup_exception,
    safer_rmtree,
    get_ca_cert_for_testing,
)
from arcticc.pb2.storage_pb2 import EnvironmentConfigsMap
from arcticdb.version_store.helper import add_azure_library_to_env

# All storage client libraries to be imported on-demand to speed up start-up of ad-hoc test runs
if TYPE_CHECKING:
    from azure.storage.blob import ContainerClient


def new_container_name() -> str:
    # uuid4 in full, not a truncated uuid1: the first 8 characters of a uuid1 are its time_low field, and
    # xdist workers are separate processes with no shared uniqueness counter, so two of them creating a fixture
    # within one clock tick (~15.6ms on Windows) get the same name and the second create_container() gets a 409.
    return f"container{uuid.uuid4().hex}"


def _validated_azurite_port(parsed, raw: str) -> int:
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT has an invalid port: {raw!r}") from exc
    if port is None:
        return 443 if parsed.scheme == "https" else 80
    if not (1 <= port <= 65535):
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT port out of range: {port}")
    return port


def parse_azurite_endpoint(endpoint: str) -> Tuple[str, str, int, str]:
    """Validate and normalize an external Azurite endpoint URL such as 'http://127.0.0.1:10000'."""
    raw = endpoint.strip()
    if not raw:
        raise ValueError("ARCTICDB_AZURITE_ENDPOINT must not be empty")
    parsed = urlsplit(raw)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT must use http or https scheme, got {raw!r}")
    if not parsed.hostname:
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT is missing a hostname: {raw!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT must not include credentials: {raw!r}")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError(f"ARCTICDB_AZURITE_ENDPOINT must be a bare scheme://host[:port] URL, got {raw!r}")
    port = _validated_azurite_port(parsed, raw)
    host = parsed.hostname
    url_host = f"[{host}]" if ":" in host else host
    return parsed.scheme, host, port, f"{parsed.scheme}://{url_host}:{port}"


class AzureContainer(StorageFixture):
    _FIELD_REGEX = {
        ArcticUriFields.HOST: re.compile("[/;](BlobEndpoint=https?://)([^;:/]+)"),
        ArcticUriFields.USER: re.compile("[/;](AccountName=)([^;]+)(;)"),
        ArcticUriFields.PASSWORD: re.compile("[/;](AccountKey=)([^;]+)(;)"),
        ArcticUriFields.BUCKET: re.compile("[/;](Container=)([^;]+)(;)"),
        ArcticUriFields.CA_PATH: re.compile("[/;](CA_cert_path=)([^;]*)(;?)"),
        ArcticUriFields.PATH_PREFIX: re.compile("[/;](Path_prefix=)([^;]*)(;?)"),
    }

    container: str
    client: Optional["ContainerClient"]
    _admin_client: Optional["ContainerClient"] = None

    def _get_policy(self) -> str:
        from azure.storage.blob import LinearRetry

        # The retry_policy instance will be modified by the pipeline, so cannot be constant
        return {
            "connection_timeout": 5,
            "read_timeout": 10,
            "retry_policy": LinearRetry(retry_total=3, backoff=1),
            "connection_verify": self.factory.client_cert_file,
        }

    def _set_uri_and_client_azurite(self, auth: str):
        from azure.storage.blob import ContainerClient

        f = self.factory
        self.arctic_uri = (
            f"azure://DefaultEndpointsProtocol={f.http_protocol};{auth};BlobEndpoint={f.endpoint_root}/{f.account_name};"
            f"Container={self.container};CA_cert_path={f.client_cert_file}"
        )
        # CA_cert_dir is skipped on purpose; It will be tested manually in other tests

        self.client = ContainerClient.from_connection_string(self.arctic_uri, self.container, **self._get_policy())
        # add connection_verify=False to bypass ssl checking

    def __init__(self, factory: Union["AzuriteStorageFixtureFactory", "AzureStorageFixtureFactory"]) -> None:
        from azure.storage.blob import ContainerClient

        super().__init__()
        self.factory = factory
        if self.is_real_azure():
            self.container = self.factory.default_container
            self.arctic_uri = self.factory.get_arctic_uri()
            self.client = ContainerClient.from_connection_string(self.arctic_uri, self.container, **self._get_policy())
        else:
            self.container = new_container_name()
            self._set_uri_and_client_azurite(f"AccountName={factory.account_name};AccountKey={factory.account_key}")
            # __exit__() assumes this object owns the container, so always create and bail if exists:
            self.client.create_container()

    def is_real_azure(self) -> bool:
        return isinstance(self.factory, AzureStorageFixtureFactory)

    def _safe_enter(self):
        from azure.storage.blob import ContainerClient

        if self.factory.enforcing_permissions:
            from azure.storage.blob import generate_container_sas

            self._admin_client = self.client
            self.set_permission(read=False, write=False)
            sas = generate_container_sas(
                account_name=self.factory.account_name,
                account_key=self.factory.account_key,
                container_name=self.container,
                permission="racwdxyltfmei",  # All permissions, which will be tailored by the policy_id below. See
                # https://learn.microsoft.com/en-us/rest/api/storageservices/create-service-sas#permissions-for-a-directory-container-or-blob
                policy_id="main",
            )
            if self.is_real_azure():
                # Things to do against real Azure
                uri = f"{self.factory.get_arctic_uri()};SharedAccessSignature={sas}"
                self.client = ContainerClient.from_connection_string(uri, self.container, **self._get_policy())
            else:
                # Container is in a mock env - Azurite
                self._set_uri_and_client_azurite("SharedAccessSignature=" + sas)

    def __exit__(self, exc_type, exc_value, traceback):
        if self.factory.clean_bucket_on_fixture_exit:
            self.factory.cleanup_container(self)
        if self.client:
            self.client.close()
            self.client = None

    def create_test_cfg(self, lib_name: str) -> EnvironmentConfigsMap:
        cfg = EnvironmentConfigsMap()
        if self.factory.default_prefix:
            with_prefix = f"{self.factory.default_prefix}/{lib_name}"
        else:
            with_prefix = False
        add_azure_library_to_env(
            cfg=cfg,
            lib_name=lib_name,
            env_name=Defaults.ENV,
            container_name=self.container,
            endpoint=self.arctic_uri,
            ca_cert_path=self.factory.client_cert_file,
            with_prefix=with_prefix,  # to allow azure_store_factory reuse_name to work correctly
        )
        return cfg

    def set_permission(self, *, read: bool, write: bool):
        from azure.storage.blob import ContainerSasPermissions, AccessPolicy

        client = self._admin_client
        assert client, "This instance was not created with a enforcing_permissions Factory"
        # Azurite has a bug where a completely empty (all False) policy becomes undefined when read...
        perm = ContainerSasPermissions(read=read, list=read, write=write, delete=write, set_immutability_policy=True)
        client.set_container_access_policy({"main": AccessPolicy(permission=perm)})

    def iter_underlying_object_names(self):
        return (b.name for b in self.client.list_blobs())  # list_blob_names first appears in v12.14...

    def copy_underlying_objects_to(self, destination: "AzureContainer"):
        src_container = self.client
        dst_container = destination.client
        for name in self.iter_underlying_object_names():
            src_blob = src_container.get_blob_client(name)
            dst_blob = dst_container.get_blob_client(name)
            dst_blob.start_copy_from_url(src_blob.url, requires_sync=True)
            props = dst_blob.get_blob_properties()
            assert props.copy.status == "success"


class AzuriteStorageFixtureFactory(StorageFixtureFactory):
    # An IPv4 literal, not "localhost": azurite binds IPv4 only and on Windows "localhost" resolves to ::1 first,
    # so every connection wastes ~2s failing over.
    host = "127.0.0.1"

    # Per https://learn.microsoft.com/en-us/azure/storage/common/storage-configure-connection-string#configure-a-connection-string-for-azurite
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    enforcing_permissions = False
    """Set to True to create AzureContainer with SAS authentication"""

    clean_bucket_on_fixture_exit: bool = True

    default_prefix: str = None

    _prev_keep_alive: Optional[int] = None

    def __init__(
        self, port=None, working_dir: Optional[str] = None, use_ssl: bool = True, ssl_test_support: bool = True
    ):
        self.http_protocol = "https" if use_ssl else "http"
        self._requested_port = port
        self.port = port
        self.endpoint_root = self._endpoint_root_for(self.port) if self.port else None
        self.working_dir = str(working_dir) if working_dir else mkdtemp(suffix="AzuriteStorageFixtureFactory")
        self.ssl_test_support = ssl_test_support
        self._p = None

    def _endpoint_root_for(self, port: int) -> str:
        return f"{self.http_protocol}://{self.host}:{port}"

    def __str__(self):
        return f"AzuriteStorageFixtureFactory[port={self.port},dir={self.working_dir}]"

    def _try_attach_external_endpoint(self) -> bool:
        external_endpoint = os.getenv("ARCTICDB_AZURITE_ENDPOINT", "").strip()
        if (
            not external_endpoint
            or self._requested_port is not None
            or (self.http_protocol == "https" and self.ssl_test_support)
        ):
            return False
        scheme, host, port, endpoint_root = parse_azurite_endpoint(external_endpoint)
        if scheme != self.http_protocol:
            return False
        self.host = host
        self.port = port
        self.endpoint_root = endpoint_root
        self._p = None
        assert self.is_azurite(
            self.endpoint_root, timeout=10
        ), f"ARCTICDB_AZURITE_ENDPOINT is not reachable as Azurite: {self.endpoint_root}"
        return True

    def _safe_enter(self):
        # The Azure C++ SDK pools connections. Azurite is node, which closes an idle connection after 5s, and
        # reusing one it has already closed blocks the next request for seconds - ~2 minutes with several in
        # flight. Turn keep-alive off for the process while an azurite is up, rather than only in CI, so a local
        # test run is not slower than the CI one. Real Azure is unaffected: it holds connections open for minutes.
        self._prev_keep_alive = get_config_int("AzureStorage.HttpKeepAlive")
        set_config_int("AzureStorage.HttpKeepAlive", 0)
        if self.ssl_test_support:
            self.client_cert_dir = self.working_dir
            self.ca, self.key_file, self.cert_file, self.client_cert_file = get_ca_cert_for_testing(
                self.client_cert_dir
            )
        else:
            self.ca = ""
            self.key_file = ""
            self.cert_file = ""
            self.client_cert_file = ""
            self.client_cert_dir = ""

        if self._try_attach_external_endpoint():
            return self

        azurite_bin = shutil.which("azurite")
        assert azurite_bin, "azurite executable not found on PATH"

        def _build_cmd(port: int):
            cmd = [
                azurite_bin,
                "--blobPort",
                str(port),
                "--blobHost",
                self.host,
                "--queuePort",
                "0",
                "--tablePort",
                "0",
                "--skipApiVersionCheck",
                "--silent",
            ]
            if self.http_protocol == "https":
                cmd.extend(["--key", self.key_file, "--cert", self.cert_file])
            return cmd

        self._p, self.port = GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=_build_cmd,
            build_url=self._endpoint_root_for,
            service_name="azurite",
            port=self._requested_port,
            num_retries=3,
            timeout=240,
            cwd=self.working_dir,
        )
        self.endpoint_root = self._endpoint_root_for(self.port)
        if not self.ssl_test_support:
            # Do not verify when ssl test support because of need of proper certs
            assert self.is_azurite(self.endpoint_root), f"Azurite not started at: {self.endpoint_root}"
        return self

    def is_azurite(self, url: str, timeout: int = 60):
        try:
            response = requests.get(url, timeout=timeout, verify=False if url.startswith("https://") else True)
            headers = response.headers

            # Check for Azurite-specific headers
            server_header = headers.get("Server", "").lower()
            has_azurite_headers = "x-ms-request-id" in str(headers) and "azurite" in server_header

            return has_azurite_headers

        except requests.RequestException:
            return False

    def __exit__(self, exc_type, exc_value, traceback):
        if self._prev_keep_alive is None:
            unset_config_int("AzureStorage.HttpKeepAlive")
        else:
            set_config_int("AzureStorage.HttpKeepAlive", self._prev_keep_alive)
        if self._p is not None:
            with handle_cleanup_exception(self, "process", consequence="Subsequent file deletion may also fail. "):
                GracefulProcessUtils.terminate(self._p)
            self._p = None
        safer_rmtree(self, self.working_dir)

    def create_fixture(self) -> AzureContainer:
        return AzureContainer(self)

    def cleanup_container(self, b: AzureContainer):
        def delete_container_safely(client, timeout):
            try:
                client.delete_container(timeout=timeout)
            except ResourceNotFoundError:
                pass

        if b.client:
            if not b.is_real_azure():
                # This code is only for Azurite cleaning, it is faster than this for Azure
                if b._admin_client:
                    delete_container_safely(b._admin_client, timeout=10)
                    b._admin_client.close()
                else:
                    delete_container_safely(b.client, timeout=10)


def find_ca_certs():
    # Common CA certificates locations
    default_paths = ssl.get_default_verify_paths()
    possible_paths = [
        default_paths.cafile,
        default_paths.openssl_cafile_env,
        default_paths.openssl_cafile,
        "/etc/ssl/certs/ca-certificates.crt",
        "/usr/lib/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
    ]
    for path in possible_paths:
        if path and os.path.isfile(path):
            return path
    return None


def copy_ca_certs(source_path: str, new_filename: str) -> str:
    """
    Copies a file to the system's temporary directory under a new filename.
    Sets the file permissions to readable and writable by everyone (chmod 666).
    Returns the full path to the new file.
    """
    temp_dir = tempfile.gettempdir()
    destination_path = os.path.join(temp_dir, new_filename)
    shutil.copy2(source_path, destination_path)
    os.chmod(destination_path, stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IWGRP | stat.S_IROTH | stat.S_IWOTH)
    return destination_path


class AzureStorageFixtureFactory(StorageFixtureFactory):
    endpoint: str
    account_name: str
    account_key: str
    connection_string: str = None
    default_container: str = None
    default_prefix: Optional[str] = None
    client_cert_file: str = None
    protocol: str = None
    clean_bucket_on_fixture_exit = True

    def __init__(self, native_config: Optional[dict] = None):
        self.native_config = native_config
        if _LINUX:
            ca_certs_file = find_ca_certs()
            assert ca_certs_file, f"CA file: {ca_certs_file} not found!"
            ca_certs_path = copy_ca_certs(ca_certs_file, "ca-certificates.crt")
            AzureStorageFixtureFactory.client_cert_file = ca_certs_path
            file_stats = os.stat(ca_certs_path)
            get_logger().info(f"File: {ca_certs_file}, copied to: {ca_certs_path}")
            get_logger().info(f"File: {ca_certs_path}, stats: {file_stats}")

    def _safe_enter(self):
        pass

    def __exit__(self, exc_type, exc_value, traceback):
        pass

    def __str__(self):
        return f"[{type(self)}=Container:{self.default_container}], ConnectionString:{self.connection_string}"

    def initialize_from_connection_sting(
        self, conn_str: str, container: str, prefix: str = None
    ) -> "AzureStorageFixtureFactory":
        def extract_from_regex(re_expr: str, constr: str) -> str:
            match = re.search(re_expr, constr)
            return match.group(1) if match else ""

        if not conn_str:
            get_logger().info(f"Azure connection string not present")
            return self

        if container is None:
            get_logger().error(f"Azure container not available: {container}")
        AzureStorageFixtureFactory.connection_string = conn_str
        AzureStorageFixtureFactory.account_name = extract_from_regex(r"AccountName=([^;]+)", conn_str)
        AzureStorageFixtureFactory.account_key = extract_from_regex(r"AccountKey=([^;]+)", conn_str)
        AzureStorageFixtureFactory.protocol = extract_from_regex(r"DefaultEndpointsProtocol=([^;]+)", conn_str)
        endpoint_suffix = extract_from_regex(r"EndpointSuffix=([^;]+)", conn_str)
        AzureStorageFixtureFactory.endpoint = (
            f"{AzureStorageFixtureFactory.protocol}://{AzureStorageFixtureFactory.account_name}.blob.{endpoint_suffix}"
        )
        AzureStorageFixtureFactory.default_container = container
        if prefix:
            AzureStorageFixtureFactory.default_prefix = prefix
        return self

    def get_arctic_uri(self):
        url = f"azure://Container={self.default_container};Path_prefix={self.default_prefix}"
        if self.client_cert_file:
            url += f";CA_cert_path={self.client_cert_file}"
        if self.connection_string:
            url += f";{self.connection_string}"
        else:
            get_logger().error(f"Constructed URL is probably not correct: {url}")
        return url

    def create_fixture(self) -> AzureContainer:
        return AzureContainer(self)

    def cleanup_container(self, b: AzureContainer):
        b.slow_cleanup(failure_consequence="The following delete bucket call will also fail. ")
        if len(b.libs_from_factory) > 0:
            get_logger().warning(f"Libraries not cleared remaining {b.libs_from_factory.keys()}")


def real_azure_from_environment_variables(
    shared_path: bool, native_config: Optional[NativeVariantStorage] = None, additional_suffix: str = ""
) -> AzureStorageFixtureFactory:
    out = AzureStorageFixtureFactory(native_config=native_config)
    if shared_path:
        prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_SHARED_PATH_PREFIX")
    else:
        prefix = os.getenv("ARCTICDB_PERSISTENT_STORAGE_UNIQUE_PATH_PREFIX", "") + additional_suffix
    out.initialize_from_connection_sting(
        conn_str=os.getenv("ARCTICDB_REAL_AZURE_CONNECTION_STRING"),
        container=os.getenv("ARCTICDB_REAL_AZURE_CONTAINER"),
        prefix=prefix,
    )
    return out
