"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from arcticdb.adapters.lmdb_library_adapter import LMDBLibraryAdapter
from arcticdb.encoding_version import EncodingVersion
from arcticdb.storage_fixtures.lmdb import LmdbStorageFixture


def test_lmdb_storage_fixture_uri_map_size(tmp_path, lmdb_map_size, lmdb_storage):
    with LmdbStorageFixture(tmp_path / "default") as fixture:
        assert fixture.arctic_uri == f"lmdb://{tmp_path / 'default'}"
        assert "?map_size=" not in fixture.arctic_uri
        adapter = LMDBLibraryAdapter(fixture.arctic_uri, EncodingVersion.V2)
        assert adapter._query_params.map_size is None

    assert lmdb_map_size == "128MB"
    assert lmdb_storage.arctic_uri.endswith("?map_size=128MB")
    assert LMDBLibraryAdapter(lmdb_storage.arctic_uri, EncodingVersion.V2)._query_params.map_size == 128_000_000

    with LmdbStorageFixture(tmp_path / "custom", map_size="1GB") as fixture:
        assert fixture.arctic_uri == f"lmdb://{tmp_path / 'custom'}?map_size=1GB"
        adapter = LMDBLibraryAdapter(fixture.arctic_uri, EncodingVersion.V2)
        assert adapter._query_params.map_size == 1_000_000_000


def test_arctic_client_lmdb_map_size_100gb_fixture(arctic_client_lmdb_map_size_100gb):
    assert arctic_client_lmdb_map_size_100gb.get_uri().endswith("?map_size=100GB")
    assert arctic_client_lmdb_map_size_100gb.get_uri().count("?") == 1
    assert arctic_client_lmdb_map_size_100gb._library_adapter._query_params.map_size == 100_000_000_000
