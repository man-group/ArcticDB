"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import re
import warnings
from unittest import mock

import pytest

import tests.conftest as root_conftest
from arcticdb.storage_fixtures.mongo import ExternalMongoDBServer, ManagedMongoDBServer
from arcticdb.storage_fixtures.utils import ExceptionInCleanUpWarning


class _FakeItem:
    def __init__(self, existing_marks=()):
        self._existing = set(existing_marks)
        self.added = []

    def get_closest_marker(self, name):
        return name if name in self._existing else None

    def add_marker(self, marker):
        mark_name = marker.name if hasattr(marker, "name") else str(marker)
        self.added.append(mark_name)
        self._existing.add(mark_name)


def _reference_apply_hybrid_marks(item, source_values, rules):
    for mark_name, patterns in rules.items():
        if item.get_closest_marker(mark_name):
            continue
        marked = False
        for pattern in patterns:
            if marked:
                break
            for value in source_values:
                value_lower = value.lower()
                if isinstance(pattern, str):
                    if pattern.lower() in value_lower:
                        item.add_marker(mark_name)
                        marked = True
                        break
                elif pattern.search(value):
                    item.add_marker(mark_name)
                    marked = True
                    break


def test_apply_hybrid_marks_matches_reference_and_memoizes():
    fixture_sets = [
        ("lmdb_version_store_v1", "sym"),
        ("lmdb_version_store_dynamic_schema_v2", "encoding_version"),
        ("s3_version_store_v1", "lib_name"),
        ("nfs_backed_s3_version_store_dynamic_schema_v2",),
        ("object_and_mem_and_lmdb_version_store", "tmp_path"),
        ("arctic_client", "lib_name"),
        ("arctic_client_lmdb", "lib_name"),
        ("azure_version_store_dynamic_schema",),
        ("mongo_version_store",),
        ("basic_store_delayed_deletes_v1", "basic_store_prune_previous"),
        ("in_memory_library_tiny_segment_dynamic",),
        ("tmp_path", "monkeypatch"),
        (),
    ]

    for fixtures in fixture_sets:
        expected_item = _FakeItem()
        actual_item = _FakeItem()
        _reference_apply_hybrid_marks(expected_item, fixtures, root_conftest.FIXTURES_TO_MARK)
        root_conftest.apply_hybrid_marks(actual_item, fixtures, root_conftest.FIXTURES_TO_MARK)
        assert actual_item.added == expected_item.added

        # Second call hits the frozenset cache and produces identical marks.
        cached_item = _FakeItem()
        root_conftest.apply_hybrid_marks(cached_item, frozenset(fixtures), root_conftest.FIXTURES_TO_MARK)
        assert cached_item.added == expected_item.added
        assert frozenset(fixtures) in root_conftest._FIXTURESET_MARKS_CACHE


def test_apply_hybrid_marks_deduplicates_existing_and_handles_custom_rules():
    existing_item = _FakeItem(existing_marks={"lmdb"})
    root_conftest.apply_hybrid_marks(existing_item, ["lmdb_version_store_v1"], root_conftest.FIXTURES_TO_MARK)
    assert "lmdb" not in existing_item.added
    assert "dynamic_strings" in existing_item.added

    custom_rules = {
        "custom_str": ["FooBar"],
        "custom_rx": [re.compile(r"^baz_\d+$")],
    }
    custom_item = _FakeItem()
    root_conftest.apply_hybrid_marks(custom_item, ["my_foobar_fixture", "baz_42"], custom_rules)
    assert custom_item.added == ["custom_str", "custom_rx"]


def test_azurite_session_teardown_skips_container_delete_only_for_ephemeral_process():
    def _make_factory(proc):
        factory = mock.MagicMock()
        factory._p = proc
        factory.clean_bucket_on_fixture_exit = True
        cleanup_calls = []
        close_calls = []

        class _FakeContainer:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc_val, exc_tb):
                if factory.clean_bucket_on_fixture_exit:
                    cleanup_calls.append("deleted")
                close_calls.append("closed")

        factory.create_fixture.return_value = _FakeContainer()
        return factory, cleanup_calls, close_calls

    ephemeral_factory, ephem_cleanup, ephem_close = _make_factory(proc=object())
    gen = root_conftest._yield_azurite_session_container(ephemeral_factory)
    next(gen)
    with pytest.raises(StopIteration):
        next(gen)
    assert ephemeral_factory.clean_bucket_on_fixture_exit is False
    assert ephem_cleanup == []
    assert ephem_close == ["closed"]

    external_factory, ext_cleanup, ext_close = _make_factory(proc=None)
    gen_ext = root_conftest._yield_azurite_session_container(external_factory)
    next(gen_ext)
    with pytest.raises(StopIteration):
        next(gen_ext)
    assert external_factory.clean_bucket_on_fixture_exit is True
    assert ext_cleanup == ["deleted"]
    assert ext_close == ["closed"]


def test_mongo_session_teardown_skips_slow_cleanup_only_for_managed_server(tmp_path):
    managed = ManagedMongoDBServer(data_dir=str(tmp_path))
    fake_db = mock.MagicMock()
    fake_db.libs_from_factory = {"lib1": object()}
    fake_client = mock.MagicMock()
    fake_db.client = fake_client
    managed.create_fixture = mock.MagicMock(return_value=fake_db)

    gen = root_conftest._yield_mongo_session_database(managed)
    yielded = next(gen)
    assert yielded is fake_db
    with pytest.raises(StopIteration):
        next(gen)

    fake_db.__enter__.assert_called_once()
    fake_db.__exit__.assert_not_called()
    fake_db.slow_cleanup.assert_not_called()
    fake_client.drop_database.assert_not_called()
    fake_client.close.assert_called_once()
    fake_db._release_native_clients.assert_called_once()
    assert fake_db.libs_from_factory == {}
    assert fake_db.client is None

    # Even if client.close() fails, _release_native_clients() must still run so C++ pools never hang.
    fake_db2 = mock.MagicMock()
    fake_db2.libs_from_factory = {}
    failing_client = mock.MagicMock()
    failing_client.close.side_effect = RuntimeError("close failed")
    fake_db2.client = failing_client
    managed.create_fixture = mock.MagicMock(return_value=fake_db2)

    gen2 = root_conftest._yield_mongo_session_database(managed)
    next(gen2)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(StopIteration):
            next(gen2)
    assert any(issubclass(w.category, ExceptionInCleanUpWarning) for w in caught)
    fake_db2._release_native_clients.assert_called_once()

    # ExternalMongoDBServer must still invoke full __exit__ cleanup.
    external = ExternalMongoDBServer("mongodb://127.0.0.1:27017")
    ext_db = mock.MagicMock()
    ext_db.__enter__.return_value = ext_db
    external.create_fixture = mock.MagicMock(return_value=ext_db)

    gen_ext = root_conftest._yield_mongo_session_database(external)
    assert next(gen_ext) is ext_db
    with pytest.raises(StopIteration):
        next(gen_ext)
    ext_db.__enter__.assert_called_once()
    ext_db.__exit__.assert_called_once()
