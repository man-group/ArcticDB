"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import gc
import logging
import os
import tempfile
import uuid
import weakref
from typing import TYPE_CHECKING, Optional

import requests

from .api import *
from .utils import GracefulProcessUtils, handle_cleanup_exception, safer_rmtree
from arcticc.pb2.storage_pb2 import EnvironmentConfigsMap
from arcticdb.version_store.helper import add_mongo_library_to_env
from arcticdb.adapters.prefixing_library_adapter_decorator import PrefixingLibraryAdapterDecorator
from arcticdb.util.test import is_pytest_running

# pymongo is an optional [Testing] dependency; keep this module importable when it is not installed.
if TYPE_CHECKING:
    from pymongo import MongoClient

try:
    from pymongo import MongoClient as _MongoClient
    from pymongo.errors import AutoReconnect as _MongoAutoReconnect
except ImportError:
    _MongoClient = None
    _MongoAutoReconnect = ()

# Configure the root logger to INFO, since all ArcticDB loggers default to INFO
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Mongo Storage Fixture")
log_level = os.getenv("ARCTICDB_mongo_test_fixture_loglevel")
if log_level:
    log_level = log_level.upper()
    assert log_level in {"DEBUG", "INFO", "WARN", "ERROR"}, "Log level must be one of DEBUG, INFO, WARN, ERROR"
    logger.setLevel(getattr(logging, log_level))


def get_mongo_client(mongo_uri: str, **client_kwargs) -> "MongoClient":
    if _MongoClient is None:
        raise ImportError("pymongo is required to connect to MongoDB")
    if is_pytest_running():
        # Avoids some issues with the PyMongo driver during tests cleanup
        client_kwargs.setdefault("heartbeatFrequencyMS", 86400000)
    return _MongoClient(mongo_uri, **client_kwargs)


class _WeakLibTracker:
    """Provides `.append()` for `Arctic._accessed_libs` without holding strong references across a session."""

    def __init__(self, target: weakref.WeakSet):
        self._target = target

    def append(self, lib) -> None:
        self._target.add(lib)


class MongoDatabase(StorageFixture):
    """Each fixture is backed by its own Mongo database, to make clean up easier."""

    def __init__(self, mongo_uri: str, name: Optional[str] = None, client: Optional["MongoClient"] = None):
        """
        Parameters
        ----------
        mongo_uri
            URI to the MongoDB server, must start with "mongodb://".
        name
            The database name to use in the MongoDB server. Must not contain ``?`` symbol.
            If not supplied, a random name is generated.
            Regardless of whether the database exists before, it will be removed on ``__exit__`` of this Fixture.
        client
            Optionally reusing a client already connected to ``mongo_uri``.
        """
        super().__init__()
        self._live_libs: weakref.WeakSet = weakref.WeakSet()
        self._live_arctics: weakref.WeakSet = weakref.WeakSet()
        self._lib_tracker = _WeakLibTracker(self._live_libs)
        assert mongo_uri.startswith("mongodb://")
        self.mongo_uri = mongo_uri
        self.client = client or get_mongo_client(mongo_uri)
        if not name:
            name = f"MongoFixture{uuid.uuid4().hex[:16]}"
        self.prefix = name + "."

        PrefixingLibraryAdapterDecorator.ensure_registered()
        self.arctic_uri = PrefixingLibraryAdapterDecorator.prefix_uri(self.prefix, mongo_uri)

    def create_arctic(self, **extras):
        out = super().create_arctic(**extras)
        out._accessed_libs = self._lib_tracker
        self._live_arctics.add(out)
        return out

    def create_version_store_factory(self, default_lib_name: str, **defaults):
        factory = super().create_version_store_factory(default_lib_name, **defaults)

        def create_and_track(*args, **kwargs):
            store = factory(*args, **kwargs)
            self._live_libs.add(store)
            return store

        return create_and_track

    def _release_native_clients(self) -> None:
        # Pytest retains the last test's funcargs across session fixture teardown (pytest#5642).
        # Drop C++ MongoClient/mongocxx::pool handles before ManagedMongoDBServer.__exit__ stops mongod;
        # destroying a pool after mongod exits blocks for serverSelectionTimeoutMS (120s) sending endSessions.
        for nvs in list(self._live_libs):
            nvs.version_store = None
            nvs._library = None
        self._live_libs.clear()
        for arctic in list(self._live_arctics):
            arctic._library_manager = None
        self._live_arctics.clear()
        gc.collect()

    def __exit__(self, exc_type, exc_value, traceback):
        self.libs_from_factory.clear()

        try:
            client = self.client
            self.client = None
            if client is not None:
                with handle_cleanup_exception(self, "prefix_mongo_database"):
                    client.drop_database("arcticc_" + self.prefix[:-1])
                with handle_cleanup_exception(self, "pymongo client", consequence="The test process may never exit"):
                    client.close()

            # With Mongo, the LibraryManager configuration database is global/reused across fixtures, so must delete the
            # library definitions
            self.slow_cleanup()
        finally:
            self._release_native_clients()

    def create_test_cfg(self, lib_name: str) -> EnvironmentConfigsMap:
        cfg = EnvironmentConfigsMap()
        add_mongo_library_to_env(cfg, lib_name=lib_name, env_name=Defaults.ENV, uri=self.mongo_uri)
        return cfg

    def set_permission(self, *, read: bool, write: bool):
        raise NotImplementedError("Will support setting permissions on Mongo soon")  # TODO


class ExternalMongoDBServer(StorageFixtureFactory):
    """A MongoDB server whose life-cycle is managed externally to this test fixture system."""

    def __init__(self, mongo_uri: str):
        self.mongo_uri = mongo_uri

    def __str__(self):
        return f"{type(self).__name__}[{self.mongo_uri}]"

    def create_fixture(self) -> StorageFixture:
        return MongoDatabase(self.mongo_uri)


class ManagedMongoDBServer(StorageFixtureFactory):
    """Represents a MongoDB server started by this class"""

    _count = -1

    def __init__(self, data_dir: Optional[str] = None, port=0, executable="mongod"):
        self._data_dir = data_dir or tempfile.mkdtemp("ManagedMongoDBServer")
        self._requested_port = port
        self._port = port
        self._executable = executable
        self._client = None
        self._p = None
        self.mongo_uri = f"mongodb://127.0.0.1:{self._port}" if self._port else ""

    def _safe_enter(self):
        self._p, self._port = GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=lambda port: [self._executable, "--port", str(port), "--dbpath", self._data_dir],
            build_url=lambda port: f"http://127.0.0.1:{port}",
            service_name="mongod",
            port=self._requested_port,
            num_retries=3,
            timeout=240,
        )
        # IPv4 literal, not "localhost": on Windows the name resolves to ::1 first and mongod binds IPv4 only
        self.mongo_uri = f"mongodb://127.0.0.1:{self._port}"

        # Bound server selection on the admin/shutdown client so close() never blocks for PyMongo's
        # 30s default if mongod is already stopping or dead.
        self._client = get_mongo_client(self.mongo_uri, serverSelectionTimeoutMS=1000)

    def _shutdown_server(self) -> None:
        # Skip the shutdown command if the test already killed the server: pymongo would wait for server selection.
        if self._client is None or self._p is None:
            return
        if self._p.poll() is not None:
            return
        with handle_cleanup_exception(self):
            try:
                self._client["admin"].command({"shutdown": 1, "force": True, "timeoutSecs": 1})
            except _MongoAutoReconnect:
                # mongod closes the connection immediately on shutdown without sending a reply.
                pass

    def _close_client(self) -> None:
        client = self._client
        self._client = None
        if client is None:
            return
        with handle_cleanup_exception(self, "pymongo client", consequence="The test process may never exit"):
            client.close()

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if self._p is not None:
                self._shutdown_server()
                with handle_cleanup_exception(self, "process", consequence="On-disk data might not be delete-able. "):
                    GracefulProcessUtils.terminate(self._p)
                self._p = None
        finally:
            self._close_client()
            if self._data_dir and os.path.exists(self._data_dir):
                safer_rmtree(self, self._data_dir)

    def create_fixture(self) -> StorageFixture:
        self._count += 1
        return MongoDatabase(self.mongo_uri, f"Managed{self._count}")

    def __str__(self):
        return f"{type(self).__name__}[{self.mongo_uri}]"


def is_mongo_host_running(host):
    try:
        res = requests.get(f"http://{host}")
    except requests.exceptions.ConnectionError:
        return False
    return res.status_code == 200 and "mongodb" in res.text.lower()


def auto_detect_server():
    """Use ARCTICDB_MONGO_URI if set, else CI_MONGO_HOST, else localhost:27017, before falling back to starting
    a dedicated managed instance on a random port."""
    explicit_uri = os.getenv("ARCTICDB_MONGO_URI", "").strip()
    if explicit_uri:
        if not explicit_uri.startswith("mongodb://"):
            raise ValueError(f"ARCTICDB_MONGO_URI must start with 'mongodb://', got {explicit_uri!r}")
        return ExternalMongoDBServer(explicit_uri)

    CI_MONGO_HOST = "CI_MONGO_HOST"
    mongo_host = os.getenv(CI_MONGO_HOST)
    if mongo_host:
        host = f"{mongo_host}:27017"
        if is_mongo_host_running(host):
            return ExternalMongoDBServer(f"mongodb://{host}")
        else:
            logger.debug(f"Could not connect to {CI_MONGO_HOST}={mongo_host}, so will try localhost.")
    else:
        logger.debug(f"Env var {CI_MONGO_HOST} not set, so will try localhost.")

    host = "localhost:27017"
    if is_mongo_host_running(host):
        return ExternalMongoDBServer(f"mongodb://{host}")
    else:
        logger.debug("Could not connect to localhost, so falling back to managed instance.")

    return ManagedMongoDBServer()
