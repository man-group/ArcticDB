"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import gc
import time
import warnings
import weakref
from unittest import mock

import pytest
from pymongo.errors import AutoReconnect, ServerSelectionTimeoutError

import arcticdb.storage_fixtures.mongo as mongo_mod
import arcticdb.storage_fixtures.utils as utils_mod
from arcticdb.storage_fixtures.api import StorageFixture
from arcticdb.storage_fixtures.mongo import ExternalMongoDBServer, ManagedMongoDBServer, MongoDatabase
from arcticdb.storage_fixtures.utils import ExceptionInCleanUpWarning, GracefulProcessUtils, get_ephemeral_port
from tests.conftest import _yield_mongo_session_database


class _FakeNativeVersionStore:
    def __init__(self):
        self.version_store = object()
        self._library = object()


class _FakeArctic:
    def __init__(self):
        self._library_manager = object()
        self._accessed_libs = None

    def open_lib(self) -> _FakeNativeVersionStore:
        lib = _FakeNativeVersionStore()
        if self._accessed_libs is not None:
            self._accessed_libs.append(lib)
        return lib


def _make_fake_process(alive: bool = True) -> mock.MagicMock:
    proc = mock.MagicMock()
    proc.poll.return_value = None if alive else 0
    return proc


def _patch_managed_server(monkeypatch, fake_proc, fake_client, *, port: int = 27019, terminate=None):
    client_calls = []

    def _fake_get_mongo_client(uri, **kwargs):
        client_calls.append((uri, kwargs))
        return fake_client

    monkeypatch.setattr(
        GracefulProcessUtils,
        "start_on_port_with_retry",
        staticmethod(lambda **kwargs: (fake_proc, port)),
    )
    monkeypatch.setattr(
        GracefulProcessUtils,
        "terminate",
        staticmethod(terminate if terminate is not None else (lambda _p: None)),
    )
    monkeypatch.setattr(mongo_mod, "get_mongo_client", _fake_get_mongo_client)
    return client_calls


def test_managed_mongo_server_exit_closes_client_and_swallows_shutdown_autoreconnect(monkeypatch, tmp_path):
    events = []
    fake_proc = _make_fake_process(alive=True)

    class _FakeAdminDB:
        def command(self, cmd):
            events.append(("shutdown", cmd))
            raise AutoReconnect("127.0.0.1:27017: connection closed")

    class _FakeClient:
        def __getitem__(self, name):
            assert name == "admin"
            return _FakeAdminDB()

        def close(self):
            events.append("close")

    fake_client = _FakeClient()
    client_calls = _patch_managed_server(
        monkeypatch,
        fake_proc,
        fake_client,
        port=27019,
        terminate=lambda p: events.append(("terminate", p)),
    )

    data_dir = tmp_path / "mongo_data"
    data_dir.mkdir()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        server = ManagedMongoDBServer(data_dir=str(data_dir))
        with server:
            assert server._client is fake_client
        # Second exit must be a clean no-op.
        server.__exit__(None, None, None)

    cleanup_warnings = [w for w in caught if issubclass(w.category, ExceptionInCleanUpWarning)]
    assert cleanup_warnings == []
    assert client_calls == [("mongodb://127.0.0.1:27019", {"serverSelectionTimeoutMS": 1000})]
    assert server._client is None
    assert server._p is None
    assert not data_dir.exists()
    assert events == [
        ("shutdown", {"shutdown": 1, "force": True, "timeoutSecs": 1}),
        ("terminate", fake_proc),
        "close",
    ]


def test_managed_mongo_server_exit_closes_client_when_process_already_dead(monkeypatch, tmp_path):
    fake_proc = _make_fake_process(alive=False)
    fake_client = mock.MagicMock()
    _patch_managed_server(monkeypatch, fake_proc, fake_client, port=27020)

    data_dir = tmp_path / "mongo_dead"
    data_dir.mkdir()
    with ManagedMongoDBServer(data_dir=str(data_dir)) as server:
        pass

    fake_client.__getitem__.assert_not_called()
    fake_client.close.assert_called_once()
    assert server._client is None


def test_managed_mongo_server_exit_closes_client_when_terminate_raises(monkeypatch, tmp_path):
    fake_proc = _make_fake_process(alive=False)
    fake_client = mock.MagicMock()

    def _boom(_p):
        raise OSError("terminate failed")

    # Force handle_cleanup_exception to re-raise so finally: unwinding is genuinely exercised under any env.
    monkeypatch.setattr(utils_mod, "_DEBUG", True)
    _patch_managed_server(monkeypatch, fake_proc, fake_client, port=27021, terminate=_boom)

    data_dir = tmp_path / "mongo_err"
    data_dir.mkdir()
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        with pytest.raises(OSError, match="terminate failed"):
            with ManagedMongoDBServer(data_dir=str(data_dir)) as server:
                pass

    fake_client.close.assert_called_once()
    assert server._client is None
    assert not data_dir.exists()


def test_managed_mongo_server_client_bounds_server_selection_on_dead_port(monkeypatch, tmp_path):
    dead_port = get_ephemeral_port()
    fake_proc = _make_fake_process(alive=False)
    monkeypatch.setattr(
        GracefulProcessUtils,
        "start_on_port_with_retry",
        staticmethod(lambda **kwargs: (fake_proc, dead_port)),
    )
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(lambda _p: None))

    data_dir = tmp_path / "mongo_dead_port"
    data_dir.mkdir()
    with ManagedMongoDBServer(data_dir=str(data_dir)) as server:
        assert server._client is not None
        assert server._client.options.server_selection_timeout == 1.0
        t0 = time.monotonic()
        with pytest.raises(ServerSelectionTimeoutError):
            server._client["admin"].command("ping")
        select_elapsed = time.monotonic() - t0
        assert select_elapsed < 5.0, f"Server selection blocked for {select_elapsed:.2f}s on dead port"
        t1 = time.monotonic()
    close_elapsed = time.monotonic() - t1

    assert server._client is None
    assert close_elapsed < 2.0, f"__exit__/_close_client blocked for {close_elapsed:.2f}s on dead port"


def test_mongo_database_exit_releases_native_clients_and_uses_weak_tracking(monkeypatch):
    fake_client = mock.MagicMock()
    db = MongoDatabase("mongodb://127.0.0.1:27017", name="Managed0", client=fake_client)

    monkeypatch.setattr(StorageFixture, "create_arctic", lambda self, **extras: _FakeArctic())
    monkeypatch.setattr(
        StorageFixture,
        "create_version_store_factory",
        lambda self, default_lib_name, **defaults: lambda **kwargs: _FakeNativeVersionStore(),
    )

    exit_order = []

    def _fake_slow_cleanup(self, failure_consequence=""):
        exit_order.append("slow_cleanup")
        # Simulate function-scoped _store_factory teardown clearing libs_from_factory before session exit.
        self.libs_from_factory.clear()

    fake_client.drop_database.side_effect = lambda _name: exit_order.append("drop_database")
    monkeypatch.setattr(StorageFixture, "slow_cleanup", _fake_slow_cleanup)

    # Short-lived handles created earlier in the session must not be retained strongly by MongoDatabase.
    ephemeral_ac = db.create_arctic()
    ephemeral_lib = ephemeral_ac.open_lib()
    ephemeral_ac_ref = weakref.ref(ephemeral_ac)
    ephemeral_lib_ref = weakref.ref(ephemeral_lib)
    del ephemeral_lib, ephemeral_ac
    gc.collect()
    assert ephemeral_ac_ref() is None
    assert ephemeral_lib_ref() is None

    # Handles still referenced at session teardown (e.g. held in pytest's last test funcargs) must have their
    # C++ handles nulled out in __exit__ before ManagedMongoDBServer stops mongod.
    retained_ac = db.create_arctic()
    retained_arctic_lib = retained_ac.open_lib()
    store_factory = db.create_version_store_factory("lib_a")
    retained_factory_lib = store_factory()
    db.libs_from_factory["lib_a"] = retained_factory_lib

    # Simulate per-test slow_cleanup removing the store from libs_from_factory while pytest still retains it.
    db.slow_cleanup()
    assert db.libs_from_factory == {}
    exit_order.clear()

    db.__exit__(None, None, None)

    assert exit_order == ["slow_cleanup", "drop_database"]
    fake_client.drop_database.assert_called_once_with("arcticc_Managed0")
    fake_client.close.assert_called_once()
    assert db.client is None
    assert retained_ac._library_manager is None
    assert retained_arctic_lib.version_store is None
    assert retained_arctic_lib._library is None
    assert retained_factory_lib.version_store is None
    assert retained_factory_lib._library is None


def test_mongo_database_exit_releases_native_clients_even_if_slow_cleanup_raises(monkeypatch):
    fake_client = mock.MagicMock()
    db = MongoDatabase("mongodb://127.0.0.1:27017", name="Managed1", client=fake_client)

    monkeypatch.setattr(StorageFixture, "create_arctic", lambda self, **extras: _FakeArctic())

    def _failing_slow_cleanup(self, failure_consequence=""):
        raise RuntimeError("mongo unreachable")

    monkeypatch.setattr(StorageFixture, "slow_cleanup", _failing_slow_cleanup)

    retained_ac = db.create_arctic()
    retained_lib = retained_ac.open_lib()

    with pytest.raises(RuntimeError, match="mongo unreachable"):
        db.__exit__(None, None, None)

    fake_client.drop_database.assert_not_called()
    fake_client.close.assert_called_once()
    assert db.client is None
    assert retained_ac._library_manager is None
    assert retained_lib.version_store is None
    assert retained_lib._library is None


def test_mongo_database_exit_skips_slow_cleanup_when_client_is_none(monkeypatch):
    fake_client = mock.MagicMock()
    db = MongoDatabase("mongodb://127.0.0.1:27017", name="ManagedNoClient", client=fake_client)
    db.client = None

    slow_cleanup = mock.MagicMock()
    monkeypatch.setattr(db, "slow_cleanup", slow_cleanup)

    db.__exit__(None, None, None)

    slow_cleanup.assert_not_called()
    fake_client.drop_database.assert_not_called()


def test_get_mongo_client_raises_when_pymongo_missing(monkeypatch):
    monkeypatch.setattr(mongo_mod, "_MongoClient", None)
    with pytest.raises(ImportError, match="pymongo is required"):
        mongo_mod.get_mongo_client("mongodb://127.0.0.1:27017")


def test_mongo_database_generates_unique_uuid_names_without_listing_databases():
    fake_client = mock.MagicMock()
    db_a = MongoDatabase("mongodb://127.0.0.1:27017", client=fake_client)
    db_b = MongoDatabase("mongodb://127.0.0.1:27017", client=fake_client)
    assert db_a.prefix != db_b.prefix
    assert db_a.prefix.startswith("MongoFixture")
    assert len("arcticc_" + db_a.prefix[:-1]) < 64
    fake_client.list_database_names.assert_not_called()


def test_mongo_database_close_clients_skips_drop_and_slow_cleanup(monkeypatch):
    fake_client = mock.MagicMock()
    db = MongoDatabase("mongodb://127.0.0.1:27017", name="Ephemeral0", client=fake_client)

    monkeypatch.setattr(StorageFixture, "create_arctic", lambda self, **extras: _FakeArctic())
    slow_cleanup = mock.MagicMock()
    monkeypatch.setattr(db, "slow_cleanup", slow_cleanup)

    retained_ac = db.create_arctic()
    retained_lib = retained_ac.open_lib()
    db.libs_from_factory["lib_a"] = retained_lib

    db.close_clients()

    fake_client.drop_database.assert_not_called()
    slow_cleanup.assert_not_called()
    fake_client.close.assert_called_once()
    assert db.client is None
    assert db.libs_from_factory == {}
    assert retained_ac._library_manager is None
    assert retained_lib.version_store is None
    assert retained_lib._library is None


def test_yield_mongo_session_database_managed_vs_external(tmp_path):
    managed_server = ManagedMongoDBServer(data_dir=str(tmp_path), port=27017)
    managed_db = mock.MagicMock()
    managed_server.create_fixture = mock.MagicMock(return_value=managed_db)

    gen = _yield_mongo_session_database(managed_server)
    assert next(gen) is managed_db
    with pytest.raises(StopIteration):
        next(gen)
    managed_db.__enter__.assert_called_once()
    managed_db.close_clients.assert_called_once()
    managed_db.__exit__.assert_not_called()

    external_server = ExternalMongoDBServer("mongodb://127.0.0.1:27017")
    external_db = mock.MagicMock()
    external_db.__enter__.return_value = external_db
    external_server.create_fixture = mock.MagicMock(return_value=external_db)

    gen_ext = _yield_mongo_session_database(external_server)
    assert next(gen_ext) is external_db
    with pytest.raises(StopIteration):
        next(gen_ext)
    external_db.__enter__.assert_called_once()
    external_db.__exit__.assert_called_once()
    external_db.close_clients.assert_not_called()
