"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import enum
import faulthandler
import sys
from typing import Callable, Generator, Iterable, Optional, Union
from arcticdb.util.logger import get_logger
from arcticdb.version_store._store import NativeVersionStore
from arcticdb.version_store.library import Library
import hypothesis
import os
import threading
import pytest
import pandas as pd
import platform
import random
import re
import time
import requests
import uuid
import multiprocessing
from datetime import datetime
from functools import partial
from tempfile import mkdtemp

from arcticdb import LibraryOptions
from arcticdb.storage_fixtures.api import StorageFixture
from arcticdb.storage_fixtures.azure import AzureContainer, AzureStorageFixtureFactory, AzuriteStorageFixtureFactory
from arcticdb.storage_fixtures.file_backed import FileBackedStorageFixture
from arcticdb.storage_fixtures.lmdb import LmdbStorageFixture
from arcticdb.storage_fixtures.s3 import (
    BaseGCPStorageFixtureFactory,
    BaseS3StorageFixtureFactory,
    GcpS3Bucket,
    MotoS3StorageFixtureFactory,
    MotoGcpS3StorageFixtureFactory,
    MotoNfsBackedS3StorageFixtureFactory,
    NfsS3Bucket,
    S3Bucket,
    Key,
    real_gcp_from_environment_variables,
    real_s3_from_environment_variables,
    mock_s3_with_error_simulation,
    real_s3_sts_from_environment_variables,
    real_s3_sts_resources_ready,
    real_s3_sts_clean_up,
)
from arcticdb.storage_fixtures.azure import real_azure_from_environment_variables
from arcticdb.storage_fixtures.mongo import ManagedMongoDBServer, auto_detect_server
from arcticdb.storage_fixtures.in_memory import InMemoryStorageFixture
from arcticdb_ext.storage import NativeVariantStorage, AWSAuthMethod, S3Settings as NativeS3Settings
from arcticdb_ext import set_config_int, unset_config_int
import arcticdb_ext.cpp_async as adb_async
from arcticdb_ext.cpp_async import reinit_task_scheduler
from arcticdb.version_store._normalization import MsgPackNormalizer
from arcticdb.version_store._string_dtype import _ARROW_BACKED_STR_DTYPE_SUPPORTED
from arcticdb.util.test import create_df, CustomThing, TestCustomNormalizer
from arcticdb.arctic import Arctic
from tests.util.marking import Mark
from tests.util.sharding import PytestShardPlugin, SHARD_ENV_VAR, parse_shard_spec
from tests.util.shared_venv import get_or_create_shared_venv, shared_compat_venvs_dir
from tests.util.stress_heavy_lock import serialise_stress_heavy_tests  # noqa: F401 (autouse fixture)
from .util.mark import (
    EXTENDED_MARKS,
    LMDB_TESTS_MARK,
    FILE_TESTS_MARK,
    LOCAL_STORAGE_TESTS_ENABLED,
    MEM_TESTS_MARK,
    REAL_AZURE_TESTS_MARK,
    SIM_GCP_TESTS_MARK,
    SIM_NFS_TESTS_MARK,
    SIM_S3_TESTS_MARK,
    REAL_GCP_TESTS_MARK,
    TEST_ENCODING_V1_MARK,
    TEST_ENCODING_V2_MARK,
    WINDOWS,
    AZURE_TESTS_MARK,
    MONGO_TESTS_MARK,
    REAL_S3_TESTS_MARK,
    SSL_TEST_SUPPORTED,
    VENV_COMPAT_TESTS_MARK,
    PANDAS_2_COMPAT_TESTS_MARK,
    MACOS,
    ARM64,
    ARCTICDB_USING_CONDA,
    PYARROW_POST_PROCESSING,
)
from arcticdb.storage_fixtures.utils import handle_cleanup_exception, safer_rmtree
from packaging.version import Version
from arcticdb.util.venv import Venv
import arcticdb.toolbox.query_stats as query_stats
from arcticdb.options import OutputFormat, ArrowOutputStringFormat
from arcticdb.version_store._custom_normalizers import (
    register_normalizer,
    clear_registered_normalizers,
)
from arcticdb.util.test import config_context, config_context_multi

# region =================================== Misc. Constants & Setup ====================================
hypothesis.settings.register_profile("ci_linux", max_examples=100)
hypothesis.settings.register_profile("ci_windows", max_examples=100)
hypothesis.settings.register_profile("ci_macos", max_examples=100)
hypothesis.settings.register_profile("dev", max_examples=100)

hypothesis.settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dev"))

# Use a smaller memory mapped limit for all tests
MsgPackNormalizer.MMAP_DEFAULT_SIZE = 20 * (1 << 20)

# Timeout for faulthandler's C-level deadlock watchdog (seconds).
# Must be shorter than pytest-timeout (3600s) and the GH Actions step timeout
# (90min = 5400s) so it fires first and gives us a traceback.
# Disabled by default (0) — enabled in CI via parallel_test.sh.
_FAULTHANDLER_TIMEOUT = int(os.environ.get("ARCTICDB_FAULTHANDLER_TIMEOUT", "0"))
# Session-level timeout for hangs during collection or session fixture setup,
# before any test enters pytest_runtest_protocol.  Defaults to 10 minutes.
_FAULTHANDLER_SESSION_TIMEOUT = int(os.environ.get("ARCTICDB_FAULTHANDLER_SESSION_TIMEOUT", "600"))
# Directory for faulthandler crash files.  xdist workers have stderr piped
# through execnet, so writing to sys.stderr won't reach the CI log.  We write
# to a file instead, and parallel_test.sh prints any crash files after pytest.
_FAULTHANDLER_DIR = os.environ.get(
    "ARCTICDB_FAULTHANDLER_DIR",
    os.path.join(os.environ.get("TEST_OUTPUT_DIR", "/tmp"), "faulthandler"),
)


# Ensure pytest-xdist uses 'fork' start method on macOS
@pytest.fixture(scope="session", autouse=True)
def _set_multiprocessing_start_method_for_macos():
    if platform.system() == "Darwin":
        # Improve stability with forking on macOS when native libs are loaded
        os.environ.setdefault("OBJC_DISABLE_INITIALIZE_FORK_SAFETY", "YES")
        try:
            multiprocessing.set_start_method("fork", force=True)
        except RuntimeError:
            # Start method was already set by Python or another plugin
            pass


_faulthandler_file = None  # kept open so faulthandler can write to the fd


# silence warnings about custom markers
def pytest_configure(config):
    if os.environ.get("ARCTICDB_PYTEST_INFER_STRING") == "1":
        if not _ARROW_BACKED_STR_DTYPE_SUPPORTED:
            raise pytest.UsageError(
                f"ARCTICDB_PYTEST_INFER_STRING=1 requires pandas>=2.3 for the arrow-backed str dtype, "
                f"but found pandas {pd.__version__}"
            )
        pd.set_option("future.infer_string", True)

    raw_shard = os.environ.get(SHARD_ENV_VAR, "").strip()
    if raw_shard:
        try:
            shard_index, shard_count = parse_shard_spec(raw_shard)
        except ValueError as exc:
            raise pytest.UsageError(str(exc)) from exc
        if not config.pluginmanager.has_plugin("arcticdb_shard"):
            config.pluginmanager.register(PytestShardPlugin(shard_index, shard_count), name="arcticdb_shard")

    config.addinivalue_line("markers", "storage: Mark tests related to storage functionality")
    config.addinivalue_line("markers", "authentication: Mark tests related to authentication functionality")
    config.addinivalue_line("markers", "pipeline: Mark tests related to pipeline functionality")

    # Arm a session-level faulthandler watchdog on xdist workers only.
    # Workers collect tests and run session fixtures before pytest_runtest_protocol
    # arms the per-test timer — this covers that gap.
    # Skip the xdist controller (no PYTEST_XDIST_WORKER env var): it never runs
    # tests, so the per-test timer never replaces this one, and it would false-fire
    # while legitimately waiting for workers.
    is_xdist_worker = os.environ.get("PYTEST_XDIST_WORKER") is not None
    if _FAULTHANDLER_TIMEOUT > 0 and is_xdist_worker:
        os.makedirs(_FAULTHANDLER_DIR, exist_ok=True)
        crash_path = os.path.join(_FAULTHANDLER_DIR, f"crash_{os.getpid()}.log")
        global _faulthandler_file
        _faulthandler_file = open(crash_path, "w")
        _faulthandler_file.write(
            f"Faulthandler session timeout ({_FAULTHANDLER_SESSION_TIMEOUT}s): "
            f"hang during collection/setup (pid {os.getpid()})\n"
        )
        _faulthandler_file.flush()
        faulthandler.dump_traceback_later(
            _FAULTHANDLER_SESSION_TIMEOUT,
            exit=True,
            file=_faulthandler_file,
        )


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_protocol(item, nextitem):
    """Arm faulthandler's C-level timer before each test.

    Unlike pytest-timeout's thread method, dump_traceback_later() is
    implemented entirely in C and does NOT need the GIL.  This means it
    can kill the process and dump tracebacks even when C++ extension code
    is holding the GIL indefinitely.

    We write to a per-PID file because xdist worker stderr is piped through
    execnet and never reaches the CI log.  parallel_test.sh prints these
    files after pytest exits.
    """
    global _faulthandler_file
    if _FAULTHANDLER_TIMEOUT > 0:
        os.makedirs(_FAULTHANDLER_DIR, exist_ok=True)
        crash_path = os.path.join(_FAULTHANDLER_DIR, f"crash_{os.getpid()}.log")
        # Close previous file if any (rearms for the new test)
        if _faulthandler_file is not None:
            _faulthandler_file.close()
        _faulthandler_file = open(crash_path, "w")
        # Write the test id so the crash file is self-describing
        _faulthandler_file.write(f"Faulthandler timeout ({_FAULTHANDLER_TIMEOUT}s) for: {item.nodeid}\n")
        _faulthandler_file.flush()
        faulthandler.dump_traceback_later(
            _FAULTHANDLER_TIMEOUT,
            exit=True,
            file=_faulthandler_file,
        )
    return None  # Let the default protocol run


@pytest.hookimpl(trylast=True)
def pytest_runtest_teardown(item, nextitem):
    """Cancel the faulthandler timer after each test completes."""
    global _faulthandler_file
    faulthandler.cancel_dump_traceback_later()
    if _faulthandler_file is not None:
        _faulthandler_file.close()
        _faulthandler_file = None
        # Remove the crash file for tests that completed normally
        crash_path = os.path.join(_FAULTHANDLER_DIR, f"crash_{os.getpid()}.log")
        try:
            os.unlink(crash_path)
        except OSError:
            pass


if platform.system() == "Linux":
    try:
        from ctypes import cdll

        cdll.LoadLibrary("libSegFault.so")
    except:
        pass


@pytest.fixture(
    params=[True, False],
)
def single_threaded_config(request):
    """Parametrized fixture that runs the test twice: once with a single IO/CPU thread and once with defaults."""
    if request.param:
        set_config_int("VersionStore.NumIOThreads", 1)
        set_config_int("VersionStore.NumCPUThreads", 1)
        reinit_task_scheduler()

    try:
        yield request.param
    finally:
        if request.param:
            unset_config_int("VersionStore.NumIOThreads")
            unset_config_int("VersionStore.NumCPUThreads")
            reinit_task_scheduler()


@pytest.fixture()
def sym(request: "pytest.FixtureRequest"):
    return request.node.name + datetime.utcnow().strftime("%Y-%m-%dT%H_%M_%S_%f")


@pytest.fixture()
def lib_name(request: "pytest.FixtureRequest") -> str:
    name = re.sub(r"[^\w]", "_", request.node.name)[:30]
    pid = os.getpid()
    thread_id = threading.get_ident()
    # There is limit to the name length, and note that without
    # the dot (.) in the name mongo will not work!
    hashed = hash(f"{pid}_{thread_id}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S')}_{uuid.uuid4()}")
    return f"{name}.{hashed}"


@pytest.fixture
def get_stderr(capfd):
    from arcticdb_ext.log import flush_all

    def _get():
        flush_all()
        time.sleep(0.001)
        return capfd.readouterr().err

    return _get


@enum.unique
class EncodingVersion(enum.IntEnum):
    V1 = 0
    V2 = 1


# The current default encoding of ArcticDB release
DEFAULT_ENCODING = EncodingVersion.V1

# endregion
# region =================================== Encoding Fixtures ====================================


@pytest.fixture(scope="session", params=[pytest.param(DEFAULT_ENCODING, marks=TEST_ENCODING_V1_MARK)])
def only_test_encoding_version_v1(request):
    return request.param


@pytest.fixture(
    scope="session",
    params=[
        pytest.param(EncodingVersion.V1, marks=TEST_ENCODING_V1_MARK),
        pytest.param(EncodingVersion.V2, marks=TEST_ENCODING_V2_MARK),
    ],
)
def encoding_version(request):
    return request.param


@pytest.fixture(params=[False, True], ids=["read_object", "read_str"])
def read_string_dtype(request):
    if request.param and not _ARROW_BACKED_STR_DTYPE_SUPPORTED:
        pytest.skip("pandas too old for the arrow-backed str dtype (StringDtype na_value, added in 2.3)")
    return request.param


@pytest.fixture(params=[False, True], ids=["consolidate", "skip_consolidation"])
def skip_consolidation(request):
    return request.param


def check_local_storage_enabled():
    if not LOCAL_STORAGE_TESTS_ENABLED:
        pytest.skip("Local storage not enabled")


# endregion
# region ======================================= Storage Fixtures =======================================


@pytest.fixture
def mem_library(mem_storage, lib_name) -> Generator[Library, None, None]:
    yield mem_storage.create_arctic().create_library(lib_name)


@pytest.fixture(scope="session")
def lmdb_shared_storage(tmp_path_factory) -> Generator[LmdbStorageFixture, None, None]:
    check_local_storage_enabled()
    tmp_path = tmp_path_factory.mktemp("lmdb")
    with LmdbStorageFixture(tmp_path) as f:
        yield f


@pytest.fixture
def lmdb_map_size() -> Optional[str]:
    return "128MB"


@pytest.fixture(scope="function")
def lmdb_storage(tmp_path, lmdb_map_size) -> Generator[LmdbStorageFixture, None, None]:
    check_local_storage_enabled()
    with LmdbStorageFixture(tmp_path, map_size=lmdb_map_size) as f:
        yield f


@pytest.fixture
def lmdb_library(lmdb_storage, lib_name) -> Generator[Library, None, None]:
    yield lmdb_storage.create_arctic().create_library(lib_name)


@pytest.fixture
def lmdb_library_dynamic_schema(lmdb_storage, lib_name) -> Generator[Library, None, None]:
    yield lmdb_storage.create_arctic().create_library(lib_name, library_options=LibraryOptions(dynamic_schema=True))


@pytest.fixture(
    scope="function",
    params=("lmdb_library", "lmdb_library_dynamic_schema"),
)
def lmdb_library_static_dynamic(request):
    yield request.getfixturevalue(request.param)


@pytest.fixture
def lmdb_library_factory(lmdb_storage, lib_name):
    def f(library_options: LibraryOptions = LibraryOptions()):
        return lmdb_storage.create_arctic().create_library(lib_name, library_options=library_options)

    return f


@pytest.fixture
def mem_library_factory(mem_storage, lib_name):
    def f(library_options: LibraryOptions = LibraryOptions()):
        return mem_storage.create_arctic().create_library(lib_name, library_options=library_options)

    return f


@pytest.fixture
def s3_library_factory(s3_storage, lib_name):
    def f(library_options: LibraryOptions = LibraryOptions()):
        return s3_storage.create_arctic().create_library(lib_name, library_options=library_options)

    return f


# ssl is enabled by default to maximize test coverage as ssl is enabled most of the times in real world
@pytest.fixture(scope="session")
def s3_storage_factory() -> Generator[MotoS3StorageFixtureFactory, None, None]:
    with MotoS3StorageFixtureFactory(
        use_ssl=SSL_TEST_SUPPORTED, ssl_test_support=SSL_TEST_SUPPORTED, bucket_versioning=False
    ) as f:
        yield f


@pytest.fixture(scope="session")
def gcp_storage_factory() -> Generator[MotoGcpS3StorageFixtureFactory, None, None]:
    with MotoGcpS3StorageFixtureFactory(
        use_ssl=SSL_TEST_SUPPORTED, ssl_test_support=SSL_TEST_SUPPORTED, bucket_versioning=False
    ) as f:
        yield f


@pytest.fixture(scope="session")
def wrapped_s3_storage_factory() -> Generator[MotoS3StorageFixtureFactory, None, None]:
    with MotoS3StorageFixtureFactory(
        use_ssl=False,
        ssl_test_support=False,
        bucket_versioning=False,
        native_config=NativeVariantStorage(
            NativeS3Settings(AWSAuthMethod.DISABLED, "", True)
        ),  # True: use_internal_client_wrapper_for_testing
    ) as f:
        yield f


@pytest.fixture(scope="session")
def s3_no_ssl_storage_factory() -> Generator[MotoS3StorageFixtureFactory, None, None]:
    with MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=SSL_TEST_SUPPORTED, bucket_versioning=False) as f:
        yield f


@pytest.fixture(scope="session")
def s3_ssl_disabled_storage_factory() -> Generator[MotoS3StorageFixtureFactory, None, None]:
    with MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False) as f:
        yield f


@pytest.fixture(scope="session")
def nfs_backed_s3_storage_factory() -> Generator[MotoNfsBackedS3StorageFixtureFactory, None, None]:
    with MotoNfsBackedS3StorageFixtureFactory(
        use_ssl=False, ssl_test_support=False, bucket_versioning=False, _test_only_is_nfs_layout=True
    ) as f:
        yield f


@pytest.fixture(scope="session")
def test_prefix():
    return "test_bucket_prefix"


@pytest.fixture(scope="session", params=[MotoNfsBackedS3StorageFixtureFactory, MotoS3StorageFixtureFactory])
def _s3_and_nfs_storage_factory(test_prefix, request):
    with request.param(
        use_ssl=False, ssl_test_support=False, bucket_versioning=False, default_prefix=test_prefix
    ) as factory:
        yield factory


@pytest.fixture(scope="function")
def s3_and_nfs_storage_bucket(_s3_and_nfs_storage_factory):
    with _s3_and_nfs_storage_factory.create_fixture() as bucket:
        yield bucket


@pytest.fixture(scope="session")
def wrapped_s3_storage(wrapped_s3_storage_factory):
    with wrapped_s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def s3_storage(s3_storage_factory) -> Generator[S3Bucket, None, None]:
    with s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="function")
def s3_clean_bucket(s3_storage_factory) -> Generator[S3Bucket, None, None]:
    with s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="function")
def azurite_clean_bucket(azurite_storage_factory) -> Generator[S3Bucket, None, None]:
    with azurite_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="function")
def nfs_clean_bucket(nfs_backed_s3_storage_factory) -> Generator[NfsS3Bucket, None, None]:
    with nfs_backed_s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def gcp_storage(gcp_storage_factory) -> Generator[S3Bucket, None, None]:
    with gcp_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def nfs_backed_s3_storage(nfs_backed_s3_storage_factory) -> Generator[NfsS3Bucket, None, None]:
    with nfs_backed_s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def s3_no_ssl_storage(s3_no_ssl_storage_factory) -> Generator[S3Bucket, None, None]:
    with s3_no_ssl_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def s3_ssl_disabled_storage(s3_ssl_disabled_storage_factory) -> Generator[S3Bucket, None, None]:
    with s3_ssl_disabled_storage_factory.create_fixture() as f:
        yield f


# s3 storage is picked just for its versioning capabilities for verifying arcticdb atomicity
# This fixture is made at function scope on purpose
# otherwise there are problems with the moto server and the bucket versioning
@pytest.fixture(scope="function")
def s3_bucket_versioning_storage() -> Generator[S3Bucket, None, None]:
    with MotoS3StorageFixtureFactory(
        use_ssl=False, ssl_test_support=False, bucket_versioning=True
    ) as bucket_versioning_storage:
        with bucket_versioning_storage.create_fixture() as f:
            s3_admin = f.factory._s3_admin
            bucket = f.bucket
            assert s3_admin.get_bucket_versioning(Bucket=bucket)["Status"] == "Enabled"
            yield f

            # The test exectues too fast for the simulator to cleanup the version objects
            # So we need to manually delete them
            boto_bucket = f.get_boto_bucket()
            boto_bucket.object_versions.delete()
            res = s3_admin.list_object_versions(Bucket=bucket)


@pytest.fixture(scope="session")
def mock_s3_storage_with_error_simulation_factory():
    return mock_s3_with_error_simulation()


@pytest.fixture(scope="session")
def mock_s3_storage_with_error_simulation(mock_s3_storage_with_error_simulation_factory):
    with mock_s3_storage_with_error_simulation_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def real_s3_storage_factory() -> BaseS3StorageFixtureFactory:
    return real_s3_from_environment_variables(
        shared_path=False,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(scope="session")
def real_gcp_storage_factory() -> BaseGCPStorageFixtureFactory:
    return real_gcp_from_environment_variables(
        shared_path=False,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(scope="session")
def real_azure_storage_factory() -> AzureStorageFixtureFactory:
    return real_azure_from_environment_variables(
        shared_path=False,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(
    scope="session",
    params=[
        pytest.param("real_s3", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure", marks=REAL_AZURE_TESTS_MARK),
    ],
)
def real_storage_factory(
    request,
) -> Union[BaseS3StorageFixtureFactory, BaseGCPStorageFixtureFactory, AzureStorageFixtureFactory]:
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage_factory")
    return storage_fixture


@pytest.fixture(scope="session")
def real_s3_shared_path_storage_factory() -> BaseS3StorageFixtureFactory:
    return real_s3_from_environment_variables(
        shared_path=True,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(scope="session")
def real_gcp_shared_path_storage_factory() -> BaseGCPStorageFixtureFactory:
    return real_gcp_from_environment_variables(
        shared_path=True,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(scope="session")
def real_azure_shared_path_storage_factory() -> AzureStorageFixtureFactory:
    return real_azure_from_environment_variables(
        shared_path=True,
        additional_suffix=f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}",
    )


@pytest.fixture(scope="session")
def real_s3_storage_without_clean_up(real_s3_shared_path_storage_factory) -> S3Bucket:
    return real_s3_shared_path_storage_factory.create_fixture()


@pytest.fixture(scope="session")
def real_gcp_storage_without_clean_up(real_gcp_shared_path_storage_factory) -> S3Bucket:
    return real_gcp_shared_path_storage_factory.create_fixture()


@pytest.fixture(scope="session")
def real_azure_storage_without_clean_up(real_azure_shared_path_storage_factory) -> S3Bucket:
    return real_azure_shared_path_storage_factory.create_fixture()


@pytest.fixture(scope="session")
def real_s3_storage(real_s3_storage_factory) -> Generator[S3Bucket, None, None]:
    with real_s3_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def real_gcp_storage(real_gcp_storage_factory) -> Generator[GcpS3Bucket, None, None]:
    with real_gcp_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def real_azure_storage(real_azure_storage_factory) -> Generator[AzureContainer, None, None]:
    with real_azure_storage_factory.create_fixture() as f:
        yield f


@pytest.fixture(scope="session")
def monkeypatch_session():
    from _pytest.monkeypatch import MonkeyPatch

    m = MonkeyPatch()
    yield m
    m.undo()


def _putenv_shared_with_extension(name, value):
    # Off Windows the extension shares the process environment, so this stands in for arcticdb_ext.tools.putenv_s
    if value:
        os.putenv(name, value)
    else:
        os.unsetenv(name)


@pytest.fixture
def route_env_to_extension(monkeypatch):
    # We statically linked msvcrt which maintains a seprate copy of the environment
    if os.name == "nt":
        from arcticdb_ext.tools import putenv_s

        routed = set()

        def putenv(name, value):
            routed.add(name)
            putenv_s(name, value)

        monkeypatch.setattr(os, "putenv", putenv)
        monkeypatch.setattr(os, "unsetenv", lambda n: putenv(n, ""))

        undo = monkeypatch.undo

        # The undo wrapper is there because monkeypatch cleans up in two stages, in an unhelpful
        # order for us: it restores patched functions first (unsetenv and putenv), then the
        # environment variables. So by the time it's restoring env vars, the hooks are already gone
        # and the restore has only been done on the Python's copy. The arcticdb binaries would keep
        # the test's value for the rest of the session and leak it into later tests, causing flaky tests
        def undo_and_resync():
            undo()  # undo() restore only the Python's copy of the environment
            for name in routed:
                putenv_s(name, os.environ.get(name, ""))

        monkeypatch.undo = undo_and_resync
    else:
        putenv_s = _putenv_shared_with_extension

    # Opening an S3 library with neither of these set to when_supported makes configure_s3_checksum_validation set both
    # to when_required in the extension's environment, where os.environ cannot see them. Resync both, so a test that
    # sets only one does not inherit the other from an earlier test.
    for name in ("AWS_RESPONSE_CHECKSUM_VALIDATION", "AWS_REQUEST_CHECKSUM_CALCULATION"):
        putenv_s(name, os.environ.get(name, ""))
    yield


@pytest.fixture(
    scope="session"
)  # Config loaded at the first ArcticDB binary import, so we need to set it up before any tests
def real_s3_sts_storage_factory() -> Generator[BaseS3StorageFixtureFactory, None, None]:
    profile_name = "sts_test_profile"
    set_config_int("S3Storage.STSTokenExpiryMin", 15)
    # monkeypatch cannot runtime update environment variables in windows as copy of environment is made at startup
    # Need to manually setup credetial beforehand if run locally
    # CI run set the config file at .github/actions/set_s3_sts_persistent_storage_env_vars/action.yml
    if WINDOWS:
        config_file_path = os.path.expanduser(os.path.join("~", ".aws", "config"))
        f = real_s3_from_environment_variables(False, NativeVariantStorage(), "")
        f.aws_auth = AWSAuthMethod.STS_PROFILE_CREDENTIALS_PROVIDER
        f.aws_profile = profile_name
        f.native_config = NativeVariantStorage(
            NativeS3Settings(
                aws_auth=f.aws_auth,
                aws_profile=f.aws_profile,
                use_internal_client_wrapper_for_testing=False,
            )
        )
        f.default_key = Key(
            id="", secret="", user_name="unknown user"
        )  # Reset to ensure client can't fallback to default key+secret auth
        # Windows resolves the profile from the default ~/.aws/config location, so no env override is needed
        yield f
    else:
        working_dir = mkdtemp(suffix="S3STSStorageFixtureFactory")
        config_file_path = os.path.join(working_dir, "config")
        sts_test_credentials_prefix = f"{random.randint(0, 999)}_{datetime.utcnow().strftime('%Y-%m-%dT%H_%M_%S_%f')}"
        username = f"gh_sts_test_user_{sts_test_credentials_prefix}"
        role_name = f"gh_sts_test_role_{sts_test_credentials_prefix}"
        policy_name = f"gh_sts_test_policy_name_{sts_test_credentials_prefix}"
        try:
            f = real_s3_sts_from_environment_variables(
                user_name=username,
                role_name=role_name,
                policy_name=policy_name,
                profile_name=profile_name,
                native_config=NativeVariantStorage(),  # Setting here is purposely wrong to see whether it will get overridden later
                config_file_path=config_file_path,
            )
            # Check is made here as the new user gets authenticated only during being used; the check could be time consuming
            real_s3_sts_resources_ready(
                f
            )  # resources created in iam may not be ready immediately in s3; Could take 10+ seconds
            f.aws_profile_env = {"AWS_CONFIG_FILE": config_file_path}
            yield f
        finally:
            real_s3_sts_clean_up(role_name, policy_name, username)
            safer_rmtree(None, working_dir)


@pytest.fixture
def real_s3_sts_storage(real_s3_sts_storage_factory, monkeypatch) -> Generator[S3Bucket, None, None]:
    # Function-scoped so slow_cleanup() at teardown runs while AWS_CONFIG_FILE still points at the STS profile config.
    # Depending on `monkeypatch` guarantees this fixture's cleanup (and that of real_s3_sts_store_factory) runs before
    # monkeypatch undoes the env vars. Setting them on a shared session monkeypatch would instead leave them pointing at
    # whichever sibling profile fixture (e.g. real_s3_default_profile_storage_factory) was set up last by teardown time.
    for env_var, value in real_s3_sts_storage_factory.aws_profile_env.items():
        monkeypatch.setenv(env_var, value)
    with real_s3_sts_storage_factory.create_fixture() as f:
        yield f


# ssl cannot be ON by default due to azurite performance constraints https://github.com/man-group/ArcticDB/issues/1539
@pytest.fixture(scope="session")
def azurite_storage_factory() -> Generator[AzuriteStorageFixtureFactory, None, None]:
    with AzuriteStorageFixtureFactory(use_ssl=False, ssl_test_support=SSL_TEST_SUPPORTED) as f:
        yield f


def _yield_ephemeral_azurite_container(
    factory: AzuriteStorageFixtureFactory,
) -> Generator[AzureContainer, None, None]:
    f = factory.create_fixture()
    f.__enter__()
    try:
        yield f
    finally:
        if factory._p is not None:
            # Session-scoped ephemeral Azurite process is about to be terminated and its working_dir rmtree'd.
            # Skip DELETE container HTTP call; still close Azure SDK client handles.
            try:
                if f._admin_client:
                    f._admin_client.close()
                    f._admin_client = None
            finally:
                if f.client:
                    f.client.close()
                    f.client = None
        else:
            f.__exit__(None, None, None)


@pytest.fixture(scope="session")
def azurite_storage(azurite_storage_factory: AzuriteStorageFixtureFactory) -> Generator[AzureContainer, None, None]:
    yield from _yield_ephemeral_azurite_container(azurite_storage_factory)


@pytest.fixture(scope="session")
def azurite_ssl_storage_factory() -> Generator[AzuriteStorageFixtureFactory, None, None]:
    with AzuriteStorageFixtureFactory(use_ssl=True, ssl_test_support=SSL_TEST_SUPPORTED) as f:
        yield f


@pytest.fixture(scope="session")
def azurite_ssl_storage(
    azurite_ssl_storage_factory: AzuriteStorageFixtureFactory,
) -> Generator[AzureContainer, None, None]:
    yield from _yield_ephemeral_azurite_container(azurite_ssl_storage_factory)


@pytest.fixture(scope="session")
def mongo_server():
    with auto_detect_server() as s:
        yield s


@pytest.fixture(scope="session")
def mongo_storage(mongo_server):
    if isinstance(mongo_server, ManagedMongoDBServer):
        f = mongo_server.create_fixture()
        f.__enter__()
        try:
            yield f
        finally:
            # ManagedMongoDBServer is about to shut down mongod and rmtree its temp data_dir.
            # Skip per-library slow_cleanup() / drop_database() RPCs, but still close pymongo and release C++
            # mongocxx::pool handles before mongod stops (prevents 120s endSessions teardown hangs).
            f.libs_from_factory.clear()
            try:
                client = f.client
                f.client = None
                if client is not None:
                    with handle_cleanup_exception(f, "pymongo client", consequence="The test process may never exit"):
                        client.close()
            finally:
                f._release_native_clients()
    else:
        with mongo_server.create_fixture() as f:
            yield f


@pytest.fixture(scope="function")
def file_storage(tmp_path) -> Generator[FileBackedStorageFixture, None, None]:
    check_local_storage_enabled()
    with FileBackedStorageFixture(tmp_path) as f:
        yield f


@pytest.fixture(scope="function")
def mongo_server_fn_scope():
    with ManagedMongoDBServer() as s:
        yield s


@pytest.fixture(scope="session")
def mem_storage() -> Generator[InMemoryStorageFixture, None, None]:
    with InMemoryStorageFixture() as f:
        yield f


# endregion
# region ==================================== `Arctic` API Fixtures ====================================


def filter_out_unwanted_mark(request, current_param):
    """Exclude specific fixture parameters or include only certain

    Provides ability tp filter out unwanted fixture parameter
    To do that add to test as many of the marks you want to stay using:

      @pytest.mark.only_fixture_params([<fixture_param_names_list>], )

    Or alternatively you can exclude as many as wanted:
      @pytest.mark.skip_fixture_params([<fixture_param_names_list>], )
    """
    only_fixtures = request.node.get_closest_marker("only_fixture_params")
    if only_fixtures:
        # Only when defined at least one only_ mark evaluate what should stay
        values_to_include = only_fixtures.args[0]
        if not current_param in values_to_include:
            pytest.skip(reason=f"Skipping {current_param} param as not included in test 'only_fixture_params' mark.")

    skip_fixture_value_mark = request.node.get_closest_marker("skip_fixture_params")
    if skip_fixture_value_mark:
        values_to_skip = skip_fixture_value_mark.args[0]
        if current_param in values_to_skip:
            pytest.skip(reason=f"Skipping param: {current_param} as per 'skip_fixture_params' mark")


@pytest.fixture(
    scope="function",
    params=[
        # Make sure that mem and lmdb are first so we have faster startup
        pytest.param("mem", marks=MEM_TESTS_MARK),
        pytest.param("lmdb", marks=LMDB_TESTS_MARK),
        pytest.param("file", marks=FILE_TESTS_MARK),
        pytest.param("s3", marks=SIM_S3_TESTS_MARK),
        pytest.param("nfs_backed_s3", marks=SIM_NFS_TESTS_MARK),
        pytest.param("gcp", marks=SIM_GCP_TESTS_MARK),
        pytest.param("azurite", marks=AZURE_TESTS_MARK),
        pytest.param("mongo", marks=MONGO_TESTS_MARK),
        pytest.param("real_s3", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure", marks=REAL_AZURE_TESTS_MARK),
    ],
)
def arctic_client(request, encoding_version) -> Arctic:
    filter_out_unwanted_mark(request, request.param)
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage")
    ac = storage_fixture.create_arctic(encoding_version=encoding_version)
    return ac


@pytest.fixture(
    scope="function",
    params=[
        pytest.param("s3", marks=SIM_S3_TESTS_MARK),
        pytest.param("nfs_backed_s3", marks=SIM_NFS_TESTS_MARK),
        pytest.param("gcp", marks=SIM_GCP_TESTS_MARK),
        pytest.param("lmdb", marks=LMDB_TESTS_MARK),
        pytest.param("file", marks=FILE_TESTS_MARK),
        pytest.param("mem", marks=MEM_TESTS_MARK),
        pytest.param("azurite", marks=AZURE_TESTS_MARK),
        pytest.param("mongo", marks=MONGO_TESTS_MARK),
        pytest.param("real_s3", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure", marks=REAL_AZURE_TESTS_MARK),
    ],
)
def arctic_client_v1(request) -> Arctic:
    filter_out_unwanted_mark(request, request.param)
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage")
    ac = storage_fixture.create_arctic(encoding_version=EncodingVersion.V1)
    return ac


@pytest.fixture(
    scope="function",
    params=["lmdb"],
)
def arctic_client_lmdb(request, encoding_version) -> Arctic:
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage")
    ac = storage_fixture.create_arctic(encoding_version=encoding_version)
    return ac


@pytest.fixture(scope="function", params=["lmdb"])
def arctic_client_lmdb_v1_only(request) -> Arctic:
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage")
    ac = storage_fixture.create_arctic(encoding_version=EncodingVersion.V1)
    return ac


@pytest.fixture
def arctic_library(arctic_client, lib_name) -> Generator[Library, None, None]:
    yield arctic_client.create_library(lib_name)
    arctic_client.delete_library(lib_name)


@pytest.fixture
def arctic_library_dynamic(arctic_client, lib_name) -> Generator[Library, None, None]:
    lib_opts = LibraryOptions(dynamic_schema=True)
    yield arctic_client.create_library(lib_name, library_options=lib_opts)
    arctic_client.delete_library(lib_name)


@pytest.fixture
def arctic_library_v1(arctic_client_v1, lib_name) -> Generator[Library, None, None]:
    yield arctic_client_v1.create_library(lib_name)
    arctic_client_v1.delete_library(lib_name)


@pytest.fixture
def arctic_library_lmdb(arctic_client_lmdb, lib_name) -> Generator[Library, None, None]:
    yield arctic_client_lmdb.create_library(lib_name)
    arctic_client_lmdb.delete_library(lib_name)


@pytest.fixture
def arctic_library_lmdb_v1_only(arctic_client_lmdb_v1_only, lib_name) -> Generator[Library, None, None]:
    yield arctic_client_lmdb_v1_only.create_library(lib_name)
    arctic_client_lmdb_v1_only.delete_library(lib_name)


@pytest.fixture(
    scope="function",
    params=[
        pytest.param("s3", marks=SIM_S3_TESTS_MARK),
        pytest.param("mem", marks=MEM_TESTS_MARK),
        pytest.param("real_s3", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure", marks=REAL_AZURE_TESTS_MARK),
    ],
)
def basic_arctic_client(request, encoding_version) -> Arctic:
    filter_out_unwanted_mark(request, request.param)
    storage_fixture: StorageFixture = request.getfixturevalue(request.param + "_storage")
    ac = storage_fixture.create_arctic(encoding_version=encoding_version)
    return ac


@pytest.fixture
def arctic_client_lmdb_map_size_100gb(tmp_path) -> Generator[Arctic, None, None]:
    check_local_storage_enabled()
    with LmdbStorageFixture(tmp_path, map_size="100GB") as storage_fixture:
        yield storage_fixture.create_arctic(encoding_version=EncodingVersion.V2)


@pytest.fixture
def arctic_library_lmdb_100gb(arctic_client_lmdb_map_size_100gb, lib_name) -> Library:
    return arctic_client_lmdb_map_size_100gb.create_library(lib_name)


@pytest.fixture
def basic_arctic_library(basic_arctic_client, lib_name) -> Library:
    return basic_arctic_client.create_library(lib_name)


# endregion
# region ============================ `NativeVersionStore` Fixture Factories ============================
def _store_factory(lib_name, bucket, delete_bucket=True) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield bucket.create_version_store_factory(lib_name)
    if delete_bucket:
        try:
            bucket.slow_cleanup()
        except Exception as e:
            get_logger().warning(f"Exception caught during NativeVersionStore clear: {repr(e)}")


@pytest.fixture
def version_store_factory(lib_name, lmdb_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    # Do not delete LMDB library on windows
    # Otherwise there will be no storage space left for unit tests
    # very peculiar behavior for LMDB, not investigated yet
    # On MacOS ARM build this will sometimes hang test execution, so no clearing there either
    yield from _store_factory(lib_name, lmdb_storage, not (WINDOWS or (MACOS and ARM64)))


@pytest.fixture
def s3_store_factory_mock_storage_exception(lib_name, s3_storage):
    lib = s3_storage.create_version_store_factory(lib_name)
    endpoint = s3_storage.factory.endpoint
    # `rate_limit` in the uri will trigger the code injected to moto to give http 503 slow down response
    # The following interger is for how many requests until 503 repsonse is sent
    # -1 means the 503 response is disabled
    # Setting persisted throughout the lifetime of moto server, so it needs to be reset
    requests.post(endpoint + "/rate_limit", b"0", verify=False).raise_for_status()
    yield lib
    requests.post(endpoint + "/rate_limit", b"-1", verify=False).raise_for_status()


@pytest.fixture
def s3_store_factory(lib_name, s3_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, s3_storage)


@pytest.fixture
def wrapped_s3_store_factory(lib_name, wrapped_s3_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, wrapped_s3_storage)


@pytest.fixture
def s3_no_ssl_store_factory(lib_name, s3_no_ssl_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, s3_no_ssl_storage)


@pytest.fixture
def mock_s3_store_with_error_simulation_factory(
    lib_name, mock_s3_storage_with_error_simulation
) -> Callable[..., NativeVersionStore]:
    # NOTE: this store simulates errors, therefore there is no way to delete it
    return mock_s3_storage_with_error_simulation.create_version_store_factory(lib_name)


@pytest.fixture
def real_s3_store_factory(lib_name, real_s3_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, real_s3_storage)


@pytest.fixture
def nfs_backed_s3_store_factory(
    lib_name, nfs_backed_s3_storage
) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, nfs_backed_s3_storage)


@pytest.fixture
def real_gcp_store_factory(lib_name, real_gcp_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, real_gcp_storage)


@pytest.fixture
def real_azure_store_factory(lib_name, real_azure_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, real_azure_storage)


@pytest.fixture
def real_s3_sts_store_factory(
    lib_name, real_s3_sts_storage
) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, real_s3_sts_storage)


@pytest.fixture
def azure_store_factory(lib_name, azurite_storage) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, azurite_storage)


@pytest.fixture
def mongo_store_factory(mongo_storage, lib_name) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, mongo_storage)


@pytest.fixture
def in_memory_store_factory(mem_storage, lib_name) -> Generator[Callable[..., NativeVersionStore], None, None]:
    yield from _store_factory(lib_name, mem_storage)


@pytest.fixture
def wrapped_s3_version_store(wrapped_s3_store_factory):
    return wrapped_s3_store_factory()


# endregion
# region ================================ `NativeVersionStore` Fixtures =================================
@pytest.fixture
def real_s3_version_store(real_s3_store_factory):
    return real_s3_store_factory()


@pytest.fixture
def real_s3_version_store_dynamic_schema(real_s3_store_factory) -> NativeVersionStore:
    return real_s3_store_factory(dynamic_strings=True, dynamic_schema=True)


@pytest.fixture
def real_gcp_version_store(real_gcp_store_factory) -> NativeVersionStore:
    return real_gcp_store_factory()


@pytest.fixture
def real_azure_version_store(real_azure_store_factory) -> NativeVersionStore:
    return real_azure_store_factory()


@pytest.fixture
def real_gcp_version_store_dynamic_schema(real_gcp_store_factory) -> NativeVersionStore:
    return real_gcp_store_factory(dynamic_strings=True, dynamic_schema=True)


@pytest.fixture
def real_azure_version_store_dynamic_schema(real_azure_store_factory) -> NativeVersionStore:
    return real_azure_store_factory(dynamic_strings=True, dynamic_schema=True)


@pytest.fixture
def real_s3_sts_version_store(real_s3_sts_store_factory) -> NativeVersionStore:
    return real_s3_sts_store_factory()


@pytest.fixture
def mock_s3_store_with_error_simulation(mock_s3_store_with_error_simulation_factory) -> NativeVersionStore:
    return mock_s3_store_with_error_simulation_factory()


@pytest.fixture
def nfs_backed_s3_version_store_v1(nfs_backed_s3_store_factory) -> NativeVersionStore:
    return nfs_backed_s3_store_factory(dynamic_strings=True)


@pytest.fixture
def nfs_backed_s3_version_store_v2(nfs_backed_s3_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return nfs_backed_s3_store_factory(
        dynamic_strings=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def s3_version_store_v1(s3_store_factory) -> NativeVersionStore:
    return s3_store_factory(dynamic_strings=True)


@pytest.fixture
def s3_version_store_v2(s3_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return s3_store_factory(dynamic_strings=True, encoding_version=int(EncodingVersion.V2), name=library_name)


@pytest.fixture
def s3_version_store_dynamic_schema_v1(s3_store_factory) -> NativeVersionStore:
    return s3_store_factory(dynamic_strings=True, dynamic_schema=True)


@pytest.fixture
def s3_version_store_dynamic_schema_v2(s3_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return s3_store_factory(
        dynamic_strings=True, dynamic_schema=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def s3_version_store(s3_version_store_v1, s3_version_store_v2, encoding_version) -> NativeVersionStore:
    if encoding_version == EncodingVersion.V1:
        return s3_version_store_v1
    elif encoding_version == EncodingVersion.V2:
        return s3_version_store_v2
    else:
        raise ValueError(f"Unexpected encoding version: {encoding_version}")


@pytest.fixture
def nfs_backed_s3_version_store_dynamic_schema_v1(nfs_backed_s3_store_factory) -> NativeVersionStore:
    return nfs_backed_s3_store_factory(dynamic_strings=True, dynamic_schema=True)


@pytest.fixture
def nfs_backed_s3_version_store_dynamic_schema_v2(nfs_backed_s3_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return nfs_backed_s3_store_factory(
        dynamic_strings=True, dynamic_schema=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def nfs_backed_s3_version_store(
    nfs_backed_s3_version_store_v1, nfs_backed_s3_version_store_v2, encoding_version
) -> NativeVersionStore:
    if encoding_version == EncodingVersion.V1:
        return nfs_backed_s3_version_store_v1
    elif encoding_version == EncodingVersion.V2:
        return nfs_backed_s3_version_store_v2
    else:
        raise ValueError(f"Unexpected encoding version: {encoding_version}")


@pytest.fixture(scope="function")
def mongo_version_store(mongo_store_factory) -> NativeVersionStore:
    return mongo_store_factory()


@pytest.fixture(
    scope="function",
    params=[
        pytest.param("s3_store_factory", marks=SIM_S3_TESTS_MARK),
        pytest.param("nfs_backed_s3_store_factory", marks=SIM_NFS_TESTS_MARK),
        pytest.param("azure_store_factory", marks=AZURE_TESTS_MARK),
        pytest.param("real_s3_store_factory", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp_store_factory", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure_store_factory", marks=REAL_AZURE_TESTS_MARK),
    ],
)
def object_store_factory(request) -> Callable[..., NativeVersionStore]:
    """
    Designed to test all object stores and their simulations
    Doesn't support LMDB
    """
    store_factory = request.getfixturevalue(request.param)
    return store_factory


@pytest.fixture
def object_version_store(object_store_factory) -> NativeVersionStore:
    """
    Designed to test all object stores and their simulations
    Doesn't support LMDB
    """
    return object_store_factory()


@pytest.fixture
def object_version_store_prune_previous(object_store_factory) -> NativeVersionStore:
    """
    Designed to test all object stores and their simulations
    Doesn't support LMDB
    """
    return object_store_factory(prune_previous_version=True)


@pytest.fixture(
    scope="function", params=["s3_store_factory", pytest.param("azure_store_factory", marks=AZURE_TESTS_MARK)]
)
def local_object_store_factory(request):
    """
    Designed to test all local object stores and their simulations
    Doesn't support LMDB or persistent storages
    """
    store_factory = request.getfixturevalue(request.param)
    return store_factory


@pytest.fixture
def local_object_version_store(local_object_store_factory) -> NativeVersionStore:
    """
    Designed to test all local object stores and their simulations
    Doesn't support LMDB or persistent storages
    """
    return local_object_store_factory()


@pytest.fixture
def local_object_version_store_prune_previous(local_object_store_factory) -> NativeVersionStore:
    """
    Designed to test all local object stores and their simulations
    Doesn't support LMDB or persistent storages
    """
    return local_object_store_factory(prune_previous_version=True)


@pytest.fixture(
    params=[
        pytest.param("version_store_factory", marks=LMDB_TESTS_MARK),
        pytest.param("real_gcp_store_factory", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_s3_store_factory", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_azure_store_factory", marks=REAL_AZURE_TESTS_MARK),
    ]
)
def version_store_and_real_s3_basic_store_factory(request):
    """
    Just the version_store and real_s3 specifically for the test test_interleaved_store_read
    where the in_memory_store_factory is not designed to have this functionality.
    """
    filter_out_unwanted_mark(request, request.param)
    return request.getfixturevalue(request.param)


@pytest.fixture(
    params=[
        pytest.param("version_store_factory", marks=LMDB_TESTS_MARK),
        pytest.param("in_memory_store_factory", marks=MEM_TESTS_MARK),
        pytest.param("real_s3_store_factory", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp_store_factory", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure_store_factory", marks=REAL_AZURE_TESTS_MARK),
    ]
)
def basic_store_factory(request) -> Callable[..., NativeVersionStore]:
    filter_out_unwanted_mark(request, request.param)
    store_factory = request.getfixturevalue(request.param)
    return store_factory


@pytest.fixture
def basic_store(basic_store_factory) -> NativeVersionStore:
    """
    Designed to test the bare minimum of stores
     - LMDB for local storage
     - mem for in-memory storage
     - AWS S3 for persistent storage, if enabled
    """
    return basic_store_factory()


@pytest.fixture
def azure_version_store(azure_store_factory) -> NativeVersionStore:
    return azure_store_factory()


@pytest.fixture
def azure_version_store_dynamic_schema(azure_store_factory) -> NativeVersionStore:
    return azure_store_factory(dynamic_schema=True, dynamic_strings=True)


@pytest.fixture
def lmdb_version_store_string_coercion(version_store_factory) -> NativeVersionStore:
    return version_store_factory()


@pytest.fixture
def lmdb_version_store_v1(version_store_factory) -> NativeVersionStore:
    return version_store_factory(dynamic_strings=True)


@pytest.fixture
def lmdb_version_store_v2(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return version_store_factory(dynamic_strings=True, encoding_version=int(EncodingVersion.V2), name=library_name)


@pytest.fixture
def lmdb_version_store_arrow(lmdb_version_store_v1) -> NativeVersionStore:
    store = lmdb_version_store_v1
    store.set_output_format(OutputFormat.PYARROW)
    return store


# Explicitly not including `OutputFormat.POLARS` as `polars.to_pandas()` is not index aware, so all
# `assert_frame_equal_with_arrow` would not work. Also POLARS is just a thin wrapper on top of pyarrow, so testing
# just one is sufficent.
@pytest.fixture(params=[OutputFormat.PANDAS, pytest.param(OutputFormat.PYARROW, marks=PYARROW_POST_PROCESSING)])
def any_output_format(request) -> OutputFormat:
    return request.param


@pytest.fixture(params=[OutputFormat.PYARROW, OutputFormat.POLARS])
def arrow_output_format(request) -> OutputFormat:
    return request.param


# ArrowOutputStringFormat.UNSPECIFIED has its own specific tests
@pytest.fixture(params=[f for f in ArrowOutputStringFormat if f is not ArrowOutputStringFormat.UNSPECIFIED])
def any_arrow_string_format(request) -> ArrowOutputStringFormat:
    return request.param


@pytest.fixture
def custom_thing_with_registered_normalizer() -> Generator[CustomThing, None, None]:
    try:
        register_normalizer(TestCustomNormalizer())
        columns = ["a", "b"]
        index = [12, 13]
        values = [[2.0, 4.0], [3.0, 5.0]]
        yield CustomThing(custom_columns=columns, custom_index=index, custom_values=values)
    finally:
        clear_registered_normalizers()


@pytest.fixture(scope="function", params=("lmdb_version_store_v1", "lmdb_version_store_v2"))
def lmdb_version_store(request) -> Generator[NativeVersionStore, None, None]:
    yield request.getfixturevalue(request.param)


@pytest.fixture
def lmdb_version_store_prune_previous(version_store_factory) -> NativeVersionStore:
    return version_store_factory(dynamic_strings=True, prune_previous_version=True, use_tombstones=True)


@pytest.fixture
def lmdb_version_store_big_map(version_store_factory) -> NativeVersionStore:
    return version_store_factory(lmdb_config={"map_size": 2**30})


@pytest.fixture
def lmdb_version_store_very_big_map(version_store_factory) -> NativeVersionStore:
    return version_store_factory(lmdb_config={"map_size": 2**35})


@pytest.fixture
def lmdb_version_store_column_buckets(version_store_factory) -> NativeVersionStore:
    return version_store_factory(dynamic_schema=True, column_group_size=3, segment_row_size=2, bucketize_dynamic=True)


@pytest.fixture
def lmdb_version_store_dynamic_schema_v1(version_store_factory, lib_name) -> NativeVersionStore:
    return version_store_factory(dynamic_schema=True, dynamic_strings=True)


@pytest.fixture
def lmdb_version_store_dynamic_schema_v2(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return version_store_factory(
        dynamic_schema=True, dynamic_strings=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def lmdb_version_store_dynamic_schema(
    lmdb_version_store_dynamic_schema_v1, lmdb_version_store_dynamic_schema_v2, encoding_version
) -> NativeVersionStore:
    if encoding_version == EncodingVersion.V1:
        return lmdb_version_store_dynamic_schema_v1
    elif encoding_version == EncodingVersion.V2:
        return lmdb_version_store_dynamic_schema_v2
    else:
        raise ValueError(f"Unexpected encoding version: {encoding_version}")


@pytest.fixture
def lmdb_version_store_dynamic_schema_arrow(lmdb_version_store_dynamic_schema_v1) -> NativeVersionStore:
    store = lmdb_version_store_dynamic_schema_v1
    store.set_output_format(OutputFormat.PYARROW)
    return store


@pytest.fixture
def lmdb_version_store_empty_types_v1(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v1"
    return version_store_factory(dynamic_strings=True, empty_types=True, name=library_name)


@pytest.fixture
def lmdb_version_store_empty_types_v2(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return version_store_factory(
        dynamic_strings=True, empty_types=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def lmdb_version_store_empty_types_dynamic_schema_v1(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v1"
    return version_store_factory(dynamic_strings=True, empty_types=True, dynamic_schema=True, name=library_name)


@pytest.fixture
def lmdb_version_store_empty_types_dynamic_schema_v2(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return version_store_factory(
        dynamic_strings=True,
        empty_types=True,
        dynamic_schema=True,
        encoding_version=int(EncodingVersion.V2),
        name=library_name,
    )


@pytest.fixture
def lmdb_version_store_delayed_deletes_v1(version_store_factory) -> NativeVersionStore:
    return version_store_factory(
        delayed_deletes=True, dynamic_strings=True, empty_types=True, prune_previous_version=True
    )


@pytest.fixture
def lmdb_version_store_delayed_deletes_v2(version_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return version_store_factory(
        dynamic_strings=True,
        delayed_deletes=True,
        empty_types=True,
        encoding_version=int(EncodingVersion.V2),
        name=library_name,
    )


@pytest.fixture
def lmdb_version_store_tombstones_no_symbol_list(version_store_factory) -> NativeVersionStore:
    return version_store_factory(use_tombstones=True, dynamic_schema=True, symbol_list=False, dynamic_strings=True)


@pytest.fixture
def lmdb_version_store_allows_pickling(version_store_factory, lib_name) -> NativeVersionStore:
    return version_store_factory(use_norm_failure_handler_known_types=True, dynamic_strings=True)


@pytest.fixture
def lmdb_version_store_no_symbol_list(version_store_factory) -> NativeVersionStore:
    return version_store_factory(col_per_group=None, row_per_segment=None, symbol_list=False)


@pytest.fixture
def lmdb_version_store_tombstone_and_pruning(version_store_factory) -> NativeVersionStore:
    return version_store_factory(use_tombstones=True, prune_previous_version=True)


@pytest.fixture
def lmdb_version_store_tombstone(version_store_factory) -> NativeVersionStore:
    return version_store_factory(use_tombstones=True)


@pytest.fixture
def lmdb_version_store_tombstone_and_sync_passive(version_store_factory) -> NativeVersionStore:
    return version_store_factory(use_tombstones=True, sync_passive=True)


@pytest.fixture
def lmdb_version_store_ignore_order(version_store_factory) -> NativeVersionStore:
    return version_store_factory(ignore_sort_order=True)


@pytest.fixture
def lmdb_version_store_small_segment(version_store_factory) -> NativeVersionStore:
    return version_store_factory(column_group_size=1000, segment_row_size=1000, lmdb_config={"map_size": 2**30})


@pytest.fixture
def lmdb_version_store_tiny_segment(version_store_factory) -> NativeVersionStore:
    return version_store_factory(column_group_size=2, segment_row_size=2, lmdb_config={"map_size": 2**30})


@pytest.fixture
def lmdb_version_store_tiny_segment_dynamic_strings(version_store_factory) -> NativeVersionStore:
    return version_store_factory(
        column_group_size=2, segment_row_size=2, dynamic_strings=True, lmdb_config={"map_size": 2**30}
    )


@pytest.fixture
def lmdb_version_store_tiny_segment_dynamic(version_store_factory) -> NativeVersionStore:
    return version_store_factory(column_group_size=2, segment_row_size=2, dynamic_schema=True)


@pytest.fixture
def basic_store_prune_previous(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(dynamic_strings=True, prune_previous_version=True, use_tombstones=True)


@pytest.fixture
def basic_store_large_data(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(lmdb_config={"map_size": 2**30})


@pytest.fixture
def basic_store_column_buckets(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(dynamic_schema=True, column_group_size=3, segment_row_size=2, bucketize_dynamic=True)


@pytest.fixture
def basic_store_dynamic_schema_v1(basic_store_factory, lib_name) -> NativeVersionStore:
    return basic_store_factory(dynamic_schema=True, dynamic_strings=True)


@pytest.fixture
def basic_store_dynamic_schema_v2(basic_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return basic_store_factory(
        dynamic_schema=True, dynamic_strings=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def basic_store_dynamic_schema(
    basic_store_dynamic_schema_v1, basic_store_dynamic_schema_v2, encoding_version
) -> NativeVersionStore:
    if encoding_version == EncodingVersion.V1:
        return basic_store_dynamic_schema_v1
    elif encoding_version == EncodingVersion.V2:
        return basic_store_dynamic_schema_v2
    else:
        raise ValueError(f"Unexpected encoding version: {encoding_version}")


@pytest.fixture
def basic_store_delayed_deletes(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(delayed_deletes=True)


@pytest.fixture
def basic_store_delayed_deletes_v1(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(delayed_deletes=True, dynamic_strings=True, prune_previous_version=True)


@pytest.fixture
def basic_store_delayed_deletes_v2(basic_store_factory, lib_name) -> NativeVersionStore:
    library_name = lib_name + "_v2"
    return basic_store_factory(
        dynamic_strings=True, delayed_deletes=True, encoding_version=int(EncodingVersion.V2), name=library_name
    )


@pytest.fixture
def basic_store_tombstones_no_symbol_list(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(use_tombstones=True, dynamic_schema=True, symbol_list=False, dynamic_strings=True)


@pytest.fixture
def basic_store_allows_pickling(basic_store_factory, lib_name) -> NativeVersionStore:
    return basic_store_factory(use_norm_failure_handler_known_types=True, dynamic_strings=True)


@pytest.fixture
def basic_store_no_symbol_list(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(symbol_list=False)


@pytest.fixture
def basic_store_tombstone_and_pruning(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(use_tombstones=True, prune_previous_version=True)


@pytest.fixture
def basic_store_tombstone(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(use_tombstones=True)


@pytest.fixture
def basic_store_tombstone_and_sync_passive(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(use_tombstones=True, sync_passive=True)


@pytest.fixture
def basic_store_ignore_order(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(ignore_sort_order=True)


@pytest.fixture
def basic_store_small_segment(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(column_group_size=1000, segment_row_size=1000, lmdb_config={"map_size": 2**30})


@pytest.fixture
def basic_store_tiny_segment(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(column_group_size=2, segment_row_size=2, lmdb_config={"map_size": 2**30})


@pytest.fixture
def basic_store_tiny_segment_dynamic(basic_store_factory) -> NativeVersionStore:
    return basic_store_factory(column_group_size=2, segment_row_size=2, dynamic_schema=True)


# endregion
@pytest.fixture
def one_col_df():
    return partial(create_df, columns=1)


@pytest.fixture
def two_col_df():
    return partial(create_df, columns=2)


@pytest.fixture
def three_col_df():
    return partial(create_df, columns=3)


def get_val(col):
    d_type = col % 3
    if d_type == 0:
        return random.random() * 10
    elif d_type == 1:
        return random.random()
    else:
        return str(random.random() * 10)


@pytest.fixture
def get_wide_df():
    def get_df(ts, width, max_col_width):
        cols = random.sample(range(max_col_width), width)
        return pd.DataFrame(index=[pd.Timestamp(ts)], data={str(col): get_val(col) for col in cols})

    return get_df


@pytest.fixture(
    scope="function",
    params=(
        "lmdb_version_store_empty_types_v1",
        "lmdb_version_store_empty_types_v2",
        "lmdb_version_store_empty_types_dynamic_schema_v1",
        "lmdb_version_store_empty_types_dynamic_schema_v2",
    ),
)
def lmdb_version_store_static_and_dynamic(request) -> Generator[NativeVersionStore, None, None]:
    """
    Designed to test all combinations between schema and encoding version for LMDB
    """
    yield request.getfixturevalue(request.param)


@pytest.fixture(
    scope="function",
    params=(
        "lmdb_version_store_empty_types_v1",
        "lmdb_version_store_empty_types_dynamic_schema_v1",
    ),
)
def lmdb_version_store_static_and_dynamic_v1(request) -> Generator[NativeVersionStore, None, None]:
    """
    Designed to test the Native version store with API both static and dynamic schema
    Uses only lmdb with encoding V1.
    """
    yield request.getfixturevalue(request.param)


@pytest.fixture(
    scope="function",
    params=(
        pytest.param("lmdb_version_store_v1", marks=LMDB_TESTS_MARK),
        pytest.param("lmdb_version_store_v2", marks=LMDB_TESTS_MARK),
        pytest.param("s3_version_store_v1", marks=SIM_S3_TESTS_MARK),
        pytest.param("s3_version_store_v2", marks=SIM_S3_TESTS_MARK),
        pytest.param("in_memory_version_store", marks=MEM_TESTS_MARK),
        pytest.param("nfs_backed_s3_version_store_v1", marks=SIM_NFS_TESTS_MARK),
        pytest.param("nfs_backed_s3_version_store_v2", marks=SIM_NFS_TESTS_MARK),
        pytest.param("azure_version_store", marks=AZURE_TESTS_MARK),
        pytest.param("mongo_version_store", marks=MONGO_TESTS_MARK),
        pytest.param("real_s3_version_store", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp_version_store", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure_version_store", marks=REAL_AZURE_TESTS_MARK),
    ),
)
def object_and_mem_and_lmdb_version_store(request) -> Generator[NativeVersionStore, None, None]:
    """
    Designed to test all supported stores
    """
    filter_out_unwanted_mark(request, request.param)
    yield request.getfixturevalue(request.param)


@pytest.fixture(
    scope="function",
    params=(
        pytest.param("lmdb_version_store_dynamic_schema_v1", marks=LMDB_TESTS_MARK),
        pytest.param("lmdb_version_store_dynamic_schema_v2", marks=LMDB_TESTS_MARK),
        pytest.param("nfs_backed_s3_version_store_dynamic_schema_v1", marks=SIM_NFS_TESTS_MARK),
        pytest.param("nfs_backed_s3_version_store_dynamic_schema_v2", marks=SIM_NFS_TESTS_MARK),
        pytest.param("s3_version_store_dynamic_schema_v1", marks=SIM_S3_TESTS_MARK),
        pytest.param("s3_version_store_dynamic_schema_v2", marks=SIM_S3_TESTS_MARK),
        pytest.param("in_memory_version_store_dynamic_schema", marks=MEM_TESTS_MARK),
        pytest.param("azure_version_store_dynamic_schema", marks=AZURE_TESTS_MARK),
        pytest.param("real_s3_version_store_dynamic_schema", marks=REAL_S3_TESTS_MARK),
        pytest.param("real_gcp_version_store_dynamic_schema", marks=REAL_GCP_TESTS_MARK),
        pytest.param("real_azure_version_store_dynamic_schema", marks=REAL_AZURE_TESTS_MARK),
    ),
)
def object_and_mem_and_lmdb_version_store_dynamic_schema(request) -> Generator[NativeVersionStore, None, None]:
    filter_out_unwanted_mark(request, request.param)
    """
    Designed to test all supported stores
    """
    yield request.getfixturevalue(request.param)


@pytest.fixture
def in_memory_version_store(in_memory_store_factory) -> NativeVersionStore:
    return in_memory_store_factory()


@pytest.fixture
def in_memory_version_store_dynamic_schema(in_memory_store_factory) -> NativeVersionStore:
    return in_memory_store_factory(dynamic_schema=True)


@pytest.fixture
def in_memory_version_store_tiny_segment(in_memory_store_factory) -> NativeVersionStore:
    return in_memory_store_factory(column_group_size=2, segment_row_size=2)


@pytest.fixture
def in_memory_version_store_tiny_segment_dynamic(in_memory_store_factory) -> NativeVersionStore:
    return in_memory_store_factory(column_group_size=2, segment_row_size=2, dynamic_schema=True)


@pytest.fixture
def in_memory_version_store_arrow(in_memory_store_factory) -> NativeVersionStore:
    store = in_memory_store_factory(dynamic_strings=True)
    store.set_output_format(OutputFormat.PYARROW)
    return store


@pytest.fixture
def in_memory_version_store_dynamic_schema_arrow(in_memory_store_factory) -> NativeVersionStore:
    store = in_memory_store_factory(dynamic_schema=True, dynamic_strings=True)
    store.set_output_format(OutputFormat.PYARROW)
    return store


@pytest.fixture
def in_memory_version_store_tiny_segment_arrow(in_memory_store_factory) -> NativeVersionStore:
    store = in_memory_store_factory(column_group_size=2, segment_row_size=2, dynamic_strings=True)
    store.set_output_format(OutputFormat.PYARROW)
    return store


@pytest.fixture
def in_memory_library() -> Library:
    ac = Arctic("mem://")
    lib = ac.create_library("tst")
    return lib


@pytest.fixture
def in_memory_library_dynamic() -> Library:
    library_options = LibraryOptions(dynamic_schema=True)
    ac = Arctic("mem://")
    lib = ac.create_library("tst", library_options=library_options)
    return lib


@pytest.fixture
def arrow_library(in_memory_library) -> Library:
    """Static-schema in-memory V2 library configured for arrow input and arrow output."""
    in_memory_library._nvs.set_output_format(OutputFormat.PYARROW)
    return in_memory_library


@pytest.fixture
def arrow_library_dynamic(in_memory_library_dynamic) -> Library:
    """Dynamic-schema in-memory V2 library configured for arrow input and arrow output."""
    in_memory_library_dynamic._nvs.set_output_format(OutputFormat.PYARROW)
    return in_memory_library_dynamic


@pytest.fixture(params=["arrow_library", "arrow_library_dynamic"])
def arrow_library_any_schema(request) -> Library:
    """Parametrizes a test over both static and dynamic schema arrow libraries."""
    return request.getfixturevalue(request.param)


@pytest.fixture
def in_memory_library_tiny_segment() -> Library:
    library_options = LibraryOptions(rows_per_segment=2, columns_per_segment=2)
    ac = Arctic("mem://")
    lib = ac.create_library("tst", library_options=library_options)
    return lib


@pytest.fixture
def in_memory_library_tiny_segment_dynamic() -> Library:
    library_options = LibraryOptions(rows_per_segment=2, columns_per_segment=2, dynamic_schema=True)
    ac = Arctic("mem://")
    lib = ac.create_library("tst", library_options=library_options)
    return lib


@pytest.fixture(params=["in_memory_library", "in_memory_library_dynamic"])
def in_memory_library_static_dynamic(request) -> Library:
    return request.getfixturevalue(request.param)


@pytest.fixture(params=["in_memory_library_tiny_segment", "in_memory_library_tiny_segment_dynamic"])
def in_memory_library_tiny_segment_static_dynamic(request) -> Library:
    return request.getfixturevalue(request.param)


@pytest.fixture(
    params=[
        "in_memory_library_tiny_segment",
        "in_memory_library_tiny_segment_dynamic",
        "in_memory_library",
        "in_memory_library_dynamic",
    ]
)
def in_memory_library_static_dynamic_different_segments(request) -> Library:
    return request.getfixturevalue(request.param)


@pytest.fixture(params=["lmdb_version_store_tiny_segment", "in_memory_version_store_tiny_segment"])
def lmdb_or_in_memory_version_store_tiny_segment(request) -> Library:
    return request.getfixturevalue(request.param)


def _get_compat_venv(tmp_path_factory, version: str):
    # Shared across xdist workers under the session basetemp; do not remove the directory per-worker,
    # only stop this worker's persistent subprocess on session teardown.
    requirements_file = os.path.join(os.path.dirname(__file__), "compat", f"requirements-{version}.txt")
    venv_obj = get_or_create_shared_venv(
        shared_compat_venvs_dir(tmp_path_factory),
        version,
        requirements_file,
        venv_cls=Venv,
    )
    try:
        yield venv_obj
    finally:
        venv_obj.close()


@pytest.fixture(
    scope="session",
    params=[
        pytest.param("1.6.2", marks=VENV_COMPAT_TESTS_MARK),
        pytest.param("4.5.1", marks=VENV_COMPAT_TESTS_MARK),
        pytest.param("5.0.0", marks=VENV_COMPAT_TESTS_MARK),
        pytest.param("6.27.1", marks=VENV_COMPAT_TESTS_MARK),
        pytest.param("7.0.0", marks=VENV_COMPAT_TESTS_MARK),
    ],  # TODO: Extend this list with other old versions
)
def old_venv(request, tmp_path_factory):
    yield from _get_compat_venv(tmp_path_factory, request.param)


@pytest.fixture(scope="session")
def latest_venv(tmp_path_factory):
    """A venv with the latest released ArcticDB. Unparametrized, unlike ``old_venv``, so tests
    that only need a single recent version can use it without re-parametrizing ``old_venv``."""
    yield from _get_compat_venv(tmp_path_factory, "latest")


@pytest.fixture(scope="session", params=[pytest.param("tmp_path_factory", marks=PANDAS_2_COMPAT_TESTS_MARK)])
def pandas_v1_venv(request):
    """A venv with Pandas v1 installed (and an old ArcticDB version). To help test compat across Pandas versions."""
    tmp_path_factory = request.getfixturevalue("tmp_path_factory")
    # Shares the 1.6.2 venv with old_venv to avoid a duplicate pip install.
    yield from _get_compat_venv(tmp_path_factory, "1.6.2")


@pytest.fixture(
    scope="session",
    params=[
        "lmdb_shared",
        "s3_ssl_disabled",
        pytest.param("azurite", marks=AZURE_TESTS_MARK),
        pytest.param("mongo", marks=MONGO_TESTS_MARK),
    ],
)
def arctic_uri(request):
    """
    arctic_uri is a fixture which provides uri to all storages to be used for creating both old and current Arctic instances.

    We use s3_ssl_disabled because which allows running tests for older versions like 1.6.2
    """
    storage_fixture = request.getfixturevalue(request.param + "_storage")
    if request.param == "mongo":
        return storage_fixture.mongo_uri
    else:
        return storage_fixture.arctic_uri


@pytest.fixture(scope="session")
def old_venv_and_arctic_uri(old_venv, arctic_uri):
    if arctic_uri.startswith("mongo") and "1.6.2" in old_venv.version:
        pytest.skip("Mongo storage backend is not supported in 1.6.2")

    if arctic_uri.startswith("lmdb") and Version(old_venv.version) < Version("5.0.0"):
        pytest.skip("LMDB storage backed has a bug in versions before 5.0.0 which leads to flaky segfaults")

    yield old_venv, arctic_uri


@pytest.fixture
def clear_query_stats():
    # Reset before the test as well as after to make sure we start and end in a clean state
    query_stats.disable()
    query_stats.reset_stats()
    yield
    query_stats.disable()
    query_stats.reset_stats()


@pytest.fixture(params=[2, 1])
def all_recursive_metastructure_versions(request):
    set_config_int("VersionStore.RecursiveNormalizerMetastructure", request.param)
    yield request.param
    unset_config_int("VersionStore.RecursiveNormalizerMetastructure")


@pytest.fixture
def column_stats_filtering_enabled():
    with config_context("ColumnStats.UseForQueries", 1):
        yield True


@pytest.fixture
def column_stats_filtering_disabled():
    with config_context("ColumnStats.UseForQueries", 0):
        yield False


@pytest.fixture(params=["column_stats_filtering_enabled", "column_stats_filtering_disabled"])
def column_stats_filtering_enabled_and_disabled(request):
    yield request.getfixturevalue(request.param)


@pytest.fixture
def tiny_thread_pool():
    original_io = adb_async.io_thread_count()
    original_cpu = adb_async.cpu_thread_count()
    with config_context_multi({"VersionStore.NumIOThreads": 1, "VersionStore.NumCPUThreads": 1}):
        adb_async.reinit_task_scheduler()
        assert adb_async.io_thread_count() == 1
        assert adb_async.cpu_thread_count() == 1
        yield
    adb_async.reinit_task_scheduler()
    assert adb_async.io_thread_count() == original_io
    assert adb_async.cpu_thread_count() == original_cpu


# region Pytest special xfail handling


def pytest_runtest_makereport(item, call):
    from tests.pytest_xfail import pytest_runtest_makereport

    return pytest_runtest_makereport(item, call)


def pytest_terminal_summary(terminalreporter, exitstatus):
    from tests.pytest_xfail import pytest_terminal_summary

    pytest_terminal_summary(terminalreporter, exitstatus)


# endregion

# region =================================== Pytest plugins&hooks ====================================


class Marks:
    """Central Marks Registry
    Usage:
        @mark([Marks.abc, Marks.cde])
        def test_first():
            ....
        @Marks.abc.mark
        def test_two():
            ....
    """

    storage = Mark("storage")
    dedup = Mark("dedup")
    authentication = Mark("authentication")
    pipeline = Mark("pipeline")
    compat = Mark("compat")
    dynamic_schema = Mark("dynamic_schema")
    encoding_v2 = Mark("encoding_v2")
    empty_types = Mark("empty_types")
    delayed_deletes = Mark("delayed_deletes")
    use_tombstones = Mark("use_tombstones")
    sync_passive = Mark("sync_passive")
    segment_size = Mark("segment_size")
    dynamic_strings = Mark("dynamic_strings")
    prune_previous = Mark("prune_previous")
    bucketize_dynamic = Mark("bucketize_dynamic")
    lmdb = Mark("lmdb")
    mem = Mark("mem")
    nfs = Mark("nfs")
    mongo = Mark("mongo")
    azurite = Mark("azurite")
    s3 = Mark("s3")
    gcp = Mark("gcp")
    real_s3 = Mark("real_s3")
    real_gcp = Mark("real_gcp")
    real_azure = Mark("real_azure")
    integration = Mark("integration")
    unit = Mark("unit")
    stress = Mark("stress")
    nonreg = Mark("nonreg")
    sanitizers = Mark("sanitizers")
    hypothesis = Mark("hypothesis")
    arcticdb = Mark("arcticdb")
    version_store = Mark("version_store")
    toolbox = Mark("toolbox")
    priority0 = Mark("priority0")

    @classmethod
    def list_all_marks(cls):
        """Lists all marks in the registry"""
        return [v for k, v in cls.__dict__.items() if isinstance(v, Mark)]


def _compile_hybrid_rules(rules: dict):
    compiled = []
    for mark_name, patterns in rules.items():
        str_patterns = tuple(p.lower() for p in patterns if isinstance(p, str))
        re_patterns = tuple(p for p in patterns if not isinstance(p, str))
        compiled.append((mark_name, str_patterns, re_patterns))
    return tuple(compiled)


def apply_hybrid_marks(item, source_values: Iterable[str], rules: dict):
    """
    Apply marks to pytest item if any of the source_values matches a rule.

    :param item: pytest.Item
    :param source_values: values to search in (e.g., [item.name], item.fixturenames, [item.fspath])
    :param rules: dict of mark_name -> list[str | regex]
    """
    if rules is FIXTURES_TO_MARK:
        marks = _marks_for_fixture_tuple(tuple(source_values))
        if marks:
            existing_marks = {m.name for m in item.iter_markers()}
            for mark_name in marks:
                if mark_name not in existing_marks:
                    item.add_marker(mark_name)
        return

    existing_marks = {m.name for m in item.iter_markers()}
    values = tuple(source_values)
    values_lower = tuple(v.lower() for v in values)
    for mark_name, patterns in rules.items():
        if mark_name in existing_marks:
            continue

        marked = False
        for pattern in patterns:
            if marked:
                break
            if isinstance(pattern, str):
                pattern_lower = pattern.lower()
                for value_lower in values_lower:
                    if pattern_lower in value_lower:
                        item.add_marker(mark_name)
                        marked = True
                        break
            else:
                for value in values:
                    if pattern.search(value):
                        item.add_marker(mark_name)
                        marked = True
                        break


# Define how fixtures map to marks
ALL_FIXTURES = [
    re.compile(r"^arctic_client(?!.*lmdb).*", re.I),
    re.compile(r"^arctic_library(?!.*lmdb).*", re.I),
    re.compile(r"^object_and_mem_and_lmdb.*", re.I),
]
ALL_FIXTURES_AND_LMDB = [
    re.compile(r"^arctic_client.*", re.I),
    re.compile(r"^arctic_library.*", re.I),
    re.compile(r"^object_and_mem_and_lmdb.*", re.I),
]
BASIC_ARCTIC_FIXTURES = [re.compile(r"^basic_arctic", re.I)]
BASIC_STORE_FIXTURES = [re.compile(r"^(basic_store.*|basic_version_.*) ", re.I)]
OBJECT_STORE_FIXTURES = [re.compile(r"^(object_store.*|object_version_.*)", re.I)]
LOCAL_OBJECT_STORE_FIXTURES = [re.compile(r"^(local_object_store.*|local_object_version.*)", re.I)]
VERSION_STORE_AND_REAL_FIXTURES = [re.compile(r"^version_store_and_real*", re.I)]

FIXTURES_TO_MARK = {
    Marks.lmdb.name: (
        [re.compile(r"^lmdb_.*", re.I)] + ALL_FIXTURES_AND_LMDB + VERSION_STORE_AND_REAL_FIXTURES + BASIC_STORE_FIXTURES
    ),
    Marks.mem.name: [re.compile(r"^(mem_.*|in_memory_.*)", re.I)] + ALL_FIXTURES + BASIC_STORE_FIXTURES,
    Marks.s3.name: (
        [re.compile(r"^(s3_.*|mock_s3.*)", re.I)]
        + ALL_FIXTURES
        + BASIC_STORE_FIXTURES
        + LOCAL_OBJECT_STORE_FIXTURES
        + OBJECT_STORE_FIXTURES
    ),
    Marks.nfs.name: [re.compile(r"^nfs_.*", re.I)] + ALL_FIXTURES + OBJECT_STORE_FIXTURES,
    Marks.gcp.name: [re.compile(r"^gcp_.*", re.I)] + ALL_FIXTURES,
    Marks.mongo.name: [re.compile(r"^mongo_.*", re.I)] + ALL_FIXTURES,
    Marks.azurite.name: (
        [re.compile(r"^(azurite_.*|azure_.*)", re.I)]
        + ALL_FIXTURES
        + LOCAL_OBJECT_STORE_FIXTURES
        + OBJECT_STORE_FIXTURES
        + OBJECT_STORE_FIXTURES
    ),
    Marks.real_s3.name: (
        [re.compile(r"^real_s3_.*", re.I)]
        + ALL_FIXTURES
        + BASIC_STORE_FIXTURES
        + BASIC_ARCTIC_FIXTURES
        + VERSION_STORE_AND_REAL_FIXTURES
        + OBJECT_STORE_FIXTURES
    ),
    Marks.real_azure.name: (
        [re.compile(r"^real_azure_.*", re.I)]
        + ALL_FIXTURES
        + BASIC_STORE_FIXTURES
        + BASIC_ARCTIC_FIXTURES
        + VERSION_STORE_AND_REAL_FIXTURES
        + OBJECT_STORE_FIXTURES
    ),
    Marks.real_gcp.name: (
        [re.compile(r"^real_gcp_.*", re.I)]
        + ALL_FIXTURES
        + BASIC_STORE_FIXTURES
        + BASIC_ARCTIC_FIXTURES
        + VERSION_STORE_AND_REAL_FIXTURES
        + OBJECT_STORE_FIXTURES
    ),
    Marks.dynamic_schema.name: [re.compile(r".*(dynamic_schema|dynamic(?!string)).*", re.I)],
    Marks.empty_types.name: [
        "empty_types",
        "lmdb_version_store_delayed_deletes_v1",
        "lmdb_version_store_delayed_deletes_v2",
    ],
    Marks.delayed_deletes.name: ["delayed_deletes"],
    Marks.use_tombstones.name: ["tombstone", "basic_store_prune_previous", "basic_store_prune_previous"],
    Marks.sync_passive.name: ["sync_passive"],
    Marks.bucketize_dynamic.name: ["buckets"],
    Marks.prune_previous.name: [
        "prune_previous",
        "lmdb_version_store_delayed_deletes_v1",
        "lmdb_version_store_tombstone_and_pruning",
        "basic_store_delayed_deletes_v1",
        "basic_store_delayed_deletes_v2",
    ],
    Marks.segment_size.name: ["segment", "lmdb_version_store_no_symbol_list"],
    Marks.dynamic_strings.name: [
        "dynamic_strings",
        "real_s3_version_store_dynamic_schema",
        "real_gcp_version_store_dynamic_schema",
        "real_azure_version_store_dynamic_schema",
        "nfs_backed_s3_version_store_v1",
        "nfs_backed_s3_version_store_v2",
        "s3_version_store_v1",
        "s3_version_store_v2",
        "s3_version_store_dynamic_schema_v1",
        "s3_version_store_dynamic_schema_v2",
        "nfs_backed_s3_version_store_dynamic_schema_v2",
        "nfs_backed_s3_version_store_dynamic_schema_v2",
        "azure_version_store_dynamic_schema",
        "lmdb_version_store_v1",
        "lmdb_version_store_v2",
        "lmdb_version_store_prune_previous",
        "lmdb_version_store_dynamic_schema_v1",
        "lmdb_version_store_dynamic_schema_v2",
        "lmdb_version_store_dynamic_schema",
        "lmdb_version_store_empty_types_v1",
        "lmdb_version_store_empty_types_v2",
        "lmdb_version_store_empty_types_dynamic_schema_v1",
        "lmdb_version_store_empty_types_dynamic_schema_v2",
        "lmdb_version_store_delayed_deletes_v1",
        "lmdb_version_store_delayed_deletes_v2",
        "lmdb_version_store_tombstones_no_symbol_list",
        "lmdb_version_store_allows_pickling",
        "lmdb_version_store_tiny_segment_dynamic_strings",
        "basic_store_prune_previous",
        "basic_store_dynamic_schema_v1",
        "basic_store_dynamic_schema_v2",
        "basic_store_dynamic_schema",
        "basic_store_delayed_deletes_v1",
        "basic_store_delayed_deletes_v2",
        "basic_store_tombstones_no_symbol_list",
        "basic_store_allows_pickling",
    ],
    Marks.encoding_v2.name: [
        re.compile(
            r".*("
            r"arctic_client|"
            r"nfs_backed_s3_version_store_dynamic_schema|"
            r"lmdb_version_store_|"
            r"lmdb_version_store_dynamic_schema|"
            r"lmdb_version_store_empty_types_|"
            r"lmdb_version_store_empty_types_dynamic_schema|"
            r"lmdb_version_store_delayed_deletes|"
            r"basic_store_dynamic_schema"
            r").*(?!v1).*",
            re.I,
        )
    ],
}

ALL_FIXTURE_NAMES = set()

_COMPILED_FIXTURES_TO_MARK = _compile_hybrid_rules(FIXTURES_TO_MARK)
_SINGLE_FIXTURE_MARKS_CACHE: dict = {}
_FIXTURE_TUPLE_MARKS_CACHE: dict = {}
_MODULE_PATH_MARKS_CACHE: dict = {}

_PATH_MARK_RULES = (
    (Marks.unit.name, Marks.unit.mark),
    (Marks.integration.name, Marks.integration.mark),
    (Marks.stress.name, Marks.stress.mark),
    (Marks.hypothesis.name, Marks.hypothesis.mark),
    (Marks.nonreg.name, Marks.integration.mark),
    (Marks.version_store.name, Marks.version_store.mark),
    (Marks.toolbox.name, Marks.toolbox.mark),
)
_EXTENDED_MARK_NAMES = frozenset({mark.name for _, mark in _PATH_MARK_RULES} | set(FIXTURES_TO_MARK.keys()))
_MARK_TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _marks_for_single_fixture(fixture_name: str) -> tuple:
    cached = _SINGLE_FIXTURE_MARKS_CACHE.get(fixture_name)
    if cached is not None:
        return cached
    fixture_lower = fixture_name.lower()
    matched = []
    for mark_name, str_patterns, re_patterns in _COMPILED_FIXTURES_TO_MARK:
        if any(p in fixture_lower for p in str_patterns) or any(p.search(fixture_name) for p in re_patterns):
            matched.append(mark_name)
    result = tuple(matched)
    _SINGLE_FIXTURE_MARKS_CACHE[fixture_name] = result
    return result


def _marks_for_fixture_tuple(fixturenames: tuple) -> tuple:
    cached = _FIXTURE_TUPLE_MARKS_CACHE.get(fixturenames)
    if cached is not None:
        return cached
    matched = set()
    for fname in fixturenames:
        matched.update(_marks_for_single_fixture(fname))
    result = tuple(mark_name for mark_name, _, _ in _COMPILED_FIXTURES_TO_MARK if mark_name in matched)
    _FIXTURE_TUPLE_MARKS_CACHE[fixturenames] = result
    return result


def _marks_for_module_path(doc: Optional[str]) -> tuple:
    if not doc:
        return ()
    cached = _MODULE_PATH_MARKS_CACHE.get(doc)
    if cached is not None:
        return cached
    doc_lower = doc.lower()
    result = tuple(mark_to_add for part_string, mark_to_add in _PATH_MARK_RULES if part_string in doc_lower)
    _MODULE_PATH_MARKS_CACHE[doc] = result
    return result


def pytest_collection_modifyitems(config, items):
    """This hook is useful for filtering in out tests and modifying tests
    as soon as pytest collects them before execution
    """
    # Apply this process only when asked for
    if not EXTENDED_MARKS:
        return

    # Skip extended mark application when -m/-k do not reference any extended mark name (unless explicitly forced via env).
    if os.getenv("ARCTICDB_EXTENDED_MARKS") is None:
        markexpr = getattr(config.option, "markexpr", "") or ""
        keyword = getattr(config.option, "keyword", "") or ""
        combined_expr = f"{markexpr} {keyword}".strip()
        if not combined_expr or _EXTENDED_MARK_NAMES.isdisjoint(_MARK_TOKEN_RE.findall(combined_expr)):
            return

    start_time = time.time()
    for item in items:
        ## Add custom marks to test depending file path name of module to the test
        ## Electively this silently marks each test with its physical location in the repo
        ## allowing later that physical location to be used in combination with other marks
        ##
        ## Example:
        ##   pytest -s --co -m "toolbox and storage"
        for mark_to_add in _marks_for_module_path(item.module.__file__):
            item.add_marker(mark_to_add)

        # --- Auto-mark by fixtures ---
        fixturenames = tuple(item.fixturenames)
        ALL_FIXTURE_NAMES.update(fixturenames)
        marks = _marks_for_fixture_tuple(fixturenames)
        if marks:
            existing_marks = {m.name for m in item.iter_markers()}
            for mark_name in marks:
                if mark_name not in existing_marks:
                    item.add_marker(mark_name)

    get_logger().info(f"Extended marks applied for: {time.time() - start_time} sec.")


# endregion
