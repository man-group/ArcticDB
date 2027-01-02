"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import sys

import numpy as np
import pytest
import pandas as pd

from arcticdb import Lz4Compression, ZstdCompression
from arcticdb_ext.storage import KeyType
from arcticdb.exceptions import (
    ArcticDbNotYetImplemented,
    LibraryNotFound,
    MismatchingLibraryOptions,
    InternalException,
    UserInputException,
    ArcticUnsupportedDataTypeException,
    ArcticInvalidApiUsageException,
    UnsupportedLibraryOptionValue,
)
from arcticdb.arctic import Arctic
from arcticdb.options import LibraryOptions, EnterpriseLibraryOptions
from arcticdb.encoding_version import EncodingVersion
from arcticc.pb2.encoding_pb2 import VariantCodec
from arcticc.pb2.s3_storage_pb2 import Config as S3Config
from arcticdb.storage_fixtures.api import (
    StorageFixture,
    ArcticUriFields,
    StorageFixtureFactory,
)
from arcticdb.version_store.library import WritePayload, ReadRequest, StagedDataFinalizeMethod, DeleteRequest
from arcticdb.version_store.admin_tools import KeyType as AdminKeyType

from tests.conftest import Marks
from tests.util.mark import (
    AZURE_TESTS_MARK,
    MONGO_TESTS_MARK,
    REAL_S3_TESTS_MARK,
    SSL_TEST_SUPPORTED,
    SSL_TEST_SUPPORTED,
)
from tests.util.marking import marks
from tests.util.storage_test import get_s3_storage_config

from arcticdb.options import ModifiableEnterpriseLibraryOption, ModifiableLibraryOption


@pytest.mark.storage
def test_library_creation_deletion(arctic_client, lib_name):
    ac = arctic_client
    ac.create_library(lib_name)
    try:
        with pytest.raises(ValueError):
            ac.create_library(lib_name)

        assert lib_name in ac.list_libraries()
        assert ac.has_library(lib_name)
        assert lib_name in ac
        if "mongo" in arctic_client.get_uri():
            # The mongo fixture uses PrefixingLibraryAdapterDecorator which leaks in this one case
            assert ac[lib_name].name.endswith(lib_name)
        else:
            assert ac[lib_name].name == lib_name

        ac.delete_library(lib_name)
        # Want this to be silent.
        ac.delete_library("library_that_does_not_exist")

        assert lib_name not in ac.list_libraries()
        with pytest.raises(LibraryNotFound):
            _lib = ac[lib_name]
        assert not ac.has_library(lib_name)
        assert lib_name not in ac
    finally:
        ac.delete_library(lib_name)


@marks([Marks.storage, Marks.dedup])
def test_get_library(arctic_client, lib_name):
    ac = arctic_client
    # Throws if library doesn't exist
    with pytest.raises(LibraryNotFound):
        _ = ac.get_library(lib_name)
    # Creates library with default options if just create_if_missing set to True
    lib = ac.get_library(f"{lib_name}_do", create_if_missing=True)

    assert lib.options() == LibraryOptions(encoding_version=ac._encoding_version)
    # Creates library with the specified options if create_if_missing set to True and options provided
    library_options = LibraryOptions(
        dynamic_schema=True,
        dedup=True,
        rows_per_segment=10,
        columns_per_segment=10,
        encoding_version=EncodingVersion.V1 if ac._encoding_version == EncodingVersion.V2 else EncodingVersion.V2,
    )
    lib = ac.get_library(
        f"{lib_name}_so",  # specific options
        create_if_missing=True,
        library_options=library_options,
    )
    assert lib.options() == library_options

    # If the library already exists, create_if_missing is True, and options are provided, then the provided options must match the existing library
    library_options.dynamic_schema = False
    with pytest.raises(MismatchingLibraryOptions):
        _ = ac.get_library(
            f"{lib_name}_so",  # specific options
            create_if_missing=True,
            library_options=library_options,
        )
    # Throws if library_options are provided but create_if_missing is False
    with pytest.raises(ArcticInvalidApiUsageException):
        _ = ac.get_library(lib_name, create_if_missing=False, library_options=library_options)


def test_create_library_enterprise_options_defaults(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    enterprise_options = lib.enterprise_options()
    assert not enterprise_options.replication
    assert not enterprise_options.background_deletion


def test_create_library_enterprise_options_set(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(
        lib_name,
        enterprise_library_options=EnterpriseLibraryOptions(replication=True, background_deletion=True),
    )

    enterprise_options = lib.enterprise_options()
    assert enterprise_options.replication
    assert enterprise_options.background_deletion

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.sync_passive.enabled
    assert proto_options.delayed_deletes


def test_create_library_replication_option_set_writes_logs(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name, enterprise_library_options=EnterpriseLibraryOptions(replication=True))
    lt = lib._nvs.library_tool()
    assert not lt.find_keys(KeyType.LOG)

    df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
    lib.write("abc", df)

    assert len(lt.find_keys(KeyType.LOG))


@pytest.mark.parametrize("delete_op", ["single", "batch_single", "batch_delete_request"])
def test_create_library_background_deletion_option_set_does_not_delete(lmdb_storage, lib_name, delete_op):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(
        lib_name,
        enterprise_library_options=EnterpriseLibraryOptions(background_deletion=True),
    )
    lt = lib._nvs.library_tool()

    df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
    lib.write("abc", df)
    if delete_op == "single":
        lib.delete("abc")
    elif delete_op == "batch_single":
        lib.delete_batch(["abc"])
    elif delete_op == "batch_delete_request":
        lib.delete_batch([DeleteRequest("abc", [0])])

    assert len(lt.find_keys(KeyType.TABLE_DATA))


def test_modify_options_affect_in_memory_lib(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.REPLICATION, True)
    ac.modify_library_option(lib, ModifiableLibraryOption.DEDUP, False)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.sync_passive.enabled
    assert not proto_options.de_duplication


def test_modify_options_affect_persistent_lib_config(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.REPLICATION, True)
    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.BACKGROUND_DELETION, True)

    new_client = Arctic(ac.get_uri())
    new_lib = new_client[lib_name]
    proto_options = new_lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.sync_passive.enabled
    assert proto_options.delayed_deletes


@marks([Marks.dedup])
def test_modify_options_dedup(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableLibraryOption.DEDUP, False)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert not proto_options.de_duplication

    ac.modify_library_option(lib, ModifiableLibraryOption.DEDUP, True)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.de_duplication


def test_modify_options_rows_per_segment(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableLibraryOption.ROWS_PER_SEGMENT, 100)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.segment_row_size == 100

    ac.modify_library_option(lib, ModifiableLibraryOption.ROWS_PER_SEGMENT, 200)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.segment_row_size == 200


ZSTD_FRAME_MAGIC = b"\x28\xb5\x2f\xfd"


def data_keys_with_zstd(lib, symbol):
    lt = lib._nvs.library_tool()
    keys = lt.find_keys_for_symbol(KeyType.TABLE_DATA, symbol)
    return sum(ZSTD_FRAME_MAGIC in lt.read_to_segment(key).bytes for key in keys), len(keys)


def test_modify_options_compression(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    df = pd.DataFrame({"x": range(1_000)}, index=pd.date_range("2024-01-01", periods=1_000, freq="s"))
    lib.write("before", df)

    ac.modify_library_option(lib, ModifiableLibraryOption.COMPRESSION, ZstdCompression(level=9))

    assert lib.options().compression == ZstdCompression(level=9)
    assert Arctic(ac.get_uri())[lib_name].options().compression == ZstdCompression(level=9)
    lib.write("after", df)
    assert data_keys_with_zstd(lib, "before") == (0, 1)
    assert data_keys_with_zstd(lib, "after") == (1, 1)
    pd.testing.assert_frame_equal(lib.read("before").data, df, check_freq=False)
    pd.testing.assert_frame_equal(lib.read("after").data, df, check_freq=False)


def test_modify_options_compression_back_to_lz4(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name, LibraryOptions(compression=ZstdCompression(level=9)))

    ac.modify_library_option(lib, ModifiableLibraryOption.COMPRESSION, Lz4Compression())

    assert lib.options().compression == Lz4Compression()
    assert not lib._nvs.lib_cfg().lib_desc.version.write_options.HasField("codec")


@pytest.mark.parametrize("value", [9, True, "zstd", None])
def test_modify_options_compression_invalid(lmdb_storage, lib_name, value):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    with pytest.raises(UnsupportedLibraryOptionValue):
        ac.modify_library_option(lib, ModifiableLibraryOption.COMPRESSION, value)
    assert lib.options().compression == Lz4Compression()


def serialized_codec(**fields):
    codec = VariantCodec()
    for name, level in fields.items():
        getattr(codec, name).SetInParent()
        if level is not None:
            getattr(codec, name).level = level
    return codec.SerializeToString()


@pytest.mark.parametrize(
    "value",
    [9, serialized_codec(passthrough=None), serialized_codec(zstd=0), serialized_codec(zstd=23), b"not a codec"],
)
def test_library_manager_rejects_unsupported_codec(lmdb_storage, lib_name, value):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    with pytest.raises(UnsupportedLibraryOptionValue):
        ac._library_manager.modify_library_option(lib_name, ModifiableLibraryOption.COMPRESSION, value)
    assert ac[lib_name].options().compression == Lz4Compression()


def test_library_manager_rejects_codec_for_other_options(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name)
    with pytest.raises(UnsupportedLibraryOptionValue):
        ac._library_manager.modify_library_option(lib_name, ModifiableLibraryOption.DEDUP, serialized_codec(zstd=3))


def test_modify_options_cols_per_segment(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableLibraryOption.COLUMNS_PER_SEGMENT, 100)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.column_group_size == 100

    ac.modify_library_option(lib, ModifiableLibraryOption.COLUMNS_PER_SEGMENT, 200)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.column_group_size == 200


def test_modify_options_recursive_normalizers(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableLibraryOption.RECURSIVE_NORMALIZERS, True)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.recursive_normalizers

    ac.modify_library_option(lib, ModifiableLibraryOption.RECURSIVE_NORMALIZERS, False)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert not proto_options.recursive_normalizers


def test_modify_options_replication(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)

    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.REPLICATION, True)

    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert proto_options.sync_passive.enabled

    df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
    lib.write("abc", df)

    lt = lib._nvs.library_tool()
    assert len(lt.find_keys(KeyType.LOG)) == 1

    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.REPLICATION, False)
    proto_options = lib._nvs.lib_cfg().lib_desc.version.write_options
    assert not proto_options.sync_passive.enabled

    lib.write("def", df)
    assert len(lt.find_keys(KeyType.LOG)) == 1


@pytest.mark.parametrize("delete_op", ["single", "batch_single", "batch_delete_request"])
def test_modify_options_background_deletion(lmdb_storage, lib_name, delete_op):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    lt = lib._nvs.library_tool()

    ac.modify_library_option(lib, ModifiableEnterpriseLibraryOption.BACKGROUND_DELETION, True)
    df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
    lib.write("abc", df)
    if delete_op == "single":
        lib.delete("abc")
    elif delete_op == "batch_single":
        lib.delete_batch(["abc"])
    elif delete_op == "batch_delete_request":
        lib.delete_batch([DeleteRequest("abc", [0])])

    assert len(lt.find_keys(KeyType.TABLE_DATA))


@pytest.mark.storage
# The file backend deliberately rejects slashes in library names.
@pytest.mark.skip_fixture_params(["file"])
def test_create_library_with_invalid_name(arctic_client_v1, lib_name):
    ac = arctic_client_v1
    try:
        # These should succeed because the names are valid
        valid_names = [lib_name, "lib-with-dash", "lib.with.dot", "lib123"]
        # These should fail because the names are invalid
        invalid_names = [chr(0), "lib>", "lib<", "lib*", "/lib", "lib...lib", lib_name * 1000]
        # This name should fail on mongo, and succeed on other storages
        if "mongo" in ac.get_uri():
            invalid_names += ["lib/with/slash"]
        else:
            valid_names += ["lib/with/slash"]

        for lib_name in valid_names:
            ac.create_library(lib_name)

        for lib_name in invalid_names:
            with pytest.raises(UserInputException):
                ac.create_library(lib_name)

        # Verify that library list is not corrupted
        all_libraries = set(ac.list_libraries())
        assert all(lib_name in all_libraries for lib_name in valid_names)
    finally:
        for lib_name in valid_names:
            ac.delete_library(lib_name)


def test_do_not_persist_s3_details(s3_storage):
    """We apply an in-memory overlay for these instead. In particular we should absolutely not persist credentials
    in the storage."""
    if SSL_TEST_SUPPORTED:
        assert s3_storage.arctic_uri.startswith("s3s://")
    ac = Arctic(s3_storage.arctic_uri)
    try:
        lib = ac.create_library("test")
        lib.write("sym", pd.DataFrame())

        config = ac._library_manager.get_library_config("test")
        s3_storage = get_s3_storage_config(config)
        assert s3_storage.bucket_name == ""
        assert s3_storage.credential_name == ""
        assert s3_storage.credential_key == ""
        assert s3_storage.endpoint == ""
        assert s3_storage.max_connections == 0
        assert s3_storage.connect_timeout == 0
        assert s3_storage.request_timeout == 0
        assert not s3_storage.ssl
        assert s3_storage.prefix.startswith("test")
        assert s3_storage.region == ""
        assert not s3_storage.use_virtual_addressing
        # HTTS is persisted on purpose to support backwards compatibility
        if SSL_TEST_SUPPORTED:
            assert s3_storage.https
        else:
            assert not s3_storage.https
    finally:
        ac.delete_library("test")


@pytest.mark.storage
def test_library_options(arctic_client, lib_name):
    ac = arctic_client
    lib_name_do = f"{lib_name}_do"  # default options
    ac.create_library(lib_name_do)
    lib = ac[lib_name_do]
    assert lib.options() == LibraryOptions(encoding_version=ac._encoding_version)
    write_options = lib._nvs._lib_cfg.lib_desc.version.write_options
    assert not write_options.dynamic_schema
    assert not write_options.de_duplication
    assert write_options.segment_row_size == 100_000
    assert write_options.column_group_size == 127
    assert lib._nvs._lib_cfg.lib_desc.version.encoding_version == ac._encoding_version

    library_options = LibraryOptions(
        dynamic_schema=True,
        dedup=True,
        rows_per_segment=20,
        columns_per_segment=3,
        encoding_version=EncodingVersion.V2,
        recursive_normalizers=True,
        prune_previous_versions=True,
    )
    lib_name_eo = f"{lib_name}_eo"  # explicit options
    ac.create_library(
        lib_name_eo,
        library_options,
    )
    lib = ac[lib_name_eo]
    assert lib.options() == library_options
    write_options = lib._nvs._lib_cfg.lib_desc.version.write_options
    assert write_options.dynamic_schema
    assert write_options.de_duplication
    assert write_options.segment_row_size == 20
    assert write_options.column_group_size == 3
    assert write_options.dynamic_strings
    assert write_options.recursive_normalizers
    assert write_options.prune_previous_version
    assert lib._nvs._lib_cfg.lib_desc.version.encoding_version == EncodingVersion.V2


def test_library_options_recursive_normalizers_round_trip(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(recursive_normalizers=True))
    options = ac[lib_name].options()
    assert options.recursive_normalizers is True
    assert options == LibraryOptions(recursive_normalizers=True, encoding_version=ac._encoding_version)


def test_library_options_prune_previous_versions_round_trip(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(prune_previous_versions=True))
    options = ac[lib_name].options()
    assert options.prune_previous_versions is True
    assert options == LibraryOptions(prune_previous_versions=True, encoding_version=ac._encoding_version)


def test_library_options_default_compression_is_lz4(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name)
    lib = ac[lib_name]
    assert lib.options().compression == Lz4Compression()
    assert not lib._nvs._lib_cfg.lib_desc.version.write_options.HasField("codec")


def test_library_options_explicit_lz4_is_the_default():
    assert LibraryOptions(compression=Lz4Compression()) == LibraryOptions()


def test_library_options_zstd_compression_round_trip(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(compression=ZstdCompression(level=9)))
    lib = ac[lib_name]
    assert lib.options() == LibraryOptions(compression=ZstdCompression(level=9), encoding_version=ac._encoding_version)
    assert lib._nvs._lib_cfg.lib_desc.version.write_options.codec.zstd.level == 9


def test_library_options_zstd_compression_default_level(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(compression=ZstdCompression()))
    assert ac[lib_name].options().compression == ZstdCompression(level=3)


def test_zstd_compression_accepts_numpy_integer_level():
    compression = ZstdCompression(level=np.int64(5))
    assert compression == ZstdCompression(level=5)
    assert type(compression.level) is int


@pytest.mark.parametrize("level", [0, 23, -1])
def test_zstd_compression_level_out_of_range(level):
    with pytest.raises(ValueError):
        ZstdCompression(level=level)


@pytest.mark.parametrize("level", [True, 3.0, "3", None])
def test_zstd_compression_level_wrong_type(level):
    with pytest.raises(TypeError):
        ZstdCompression(level=level)


@pytest.mark.parametrize("compression", ["zstd", "lz4", 9, ZstdCompression])
def test_library_options_compression_wrong_type(compression):
    with pytest.raises(TypeError):
        LibraryOptions(compression=compression)


def test_zstd_library_reads_back_and_is_smaller_than_lz4(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lz4_lib = ac.create_library(f"{lib_name}_lz4")
    zstd_lib = ac.create_library(f"{lib_name}_zstd", LibraryOptions(compression=ZstdCompression(level=9)))
    n = 200_000
    df = pd.DataFrame(
        {
            "price": (100 + (pd.Series(range(n)) % 1_000) / 100).astype("float64"),
            "qty": (pd.Series(range(n)) % 50).astype("int32"),
            "venue": ["XEUR", "XETR", "XSTU", "XBER"] * (n // 4),
        },
        index=pd.date_range("2024-02-14 09:00", periods=n, freq="ms"),
    )
    lz4_lib.write("sym", df)
    zstd_lib.write("sym", df)

    pd.testing.assert_frame_equal(zstd_lib.read("sym").data, df, check_freq=False)
    lz4_bytes = lz4_lib.admin_tools().get_sizes()[AdminKeyType.TABLE_DATA].bytes_compressed
    zstd_bytes = zstd_lib.admin_tools().get_sizes()[AdminKeyType.TABLE_DATA].bytes_compressed
    assert zstd_bytes < lz4_bytes


def test_zstd_library_update_and_append_round_trip(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name, LibraryOptions(compression=ZstdCompression(level=5), rows_per_segment=1_000))
    index = pd.date_range("2024-02-14", periods=10_000, freq="s")
    df = pd.DataFrame({"x": range(10_000), "s": [f"v{i % 7}" for i in range(10_000)]}, index=index)
    lib.write("sym", df)

    update = pd.DataFrame({"x": range(-500, 0), "s": ["updated"] * 500}, index=index[4_000:4_500])
    lib.update("sym", update)
    appended_index = pd.date_range(index[-1] + pd.Timedelta("1s"), periods=2_000, freq="s")
    append = pd.DataFrame({"x": range(10_000, 12_000), "s": ["appended"] * 2_000}, index=appended_index)
    lib.append("sym", append)

    expected = pd.concat([df.iloc[:4_000], update, df.iloc[4_500:], append])
    pd.testing.assert_frame_equal(lib.read("sym").data, expected, check_freq=False)


def test_get_library_create_if_missing_with_recursive_normalizers(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(recursive_normalizers=True))
    lib = ac.get_library(lib_name, create_if_missing=True, library_options=LibraryOptions(recursive_normalizers=True))
    assert lib.options() == LibraryOptions(recursive_normalizers=True, encoding_version=ac._encoding_version)
    with pytest.raises(MismatchingLibraryOptions):
        ac.get_library(lib_name, create_if_missing=True, library_options=LibraryOptions(recursive_normalizers=False))


def test_get_library_create_if_missing_with_prune_previous_versions(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    ac.create_library(lib_name, LibraryOptions(prune_previous_versions=True))
    lib = ac.get_library(lib_name, create_if_missing=True, library_options=LibraryOptions(prune_previous_versions=True))
    assert lib.options() == LibraryOptions(prune_previous_versions=True, encoding_version=ac._encoding_version)
    with pytest.raises(MismatchingLibraryOptions):
        ac.get_library(lib_name, create_if_missing=True, library_options=LibraryOptions(prune_previous_versions=False))


def test_modify_recursive_normalizers_reflected_in_library_options(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    ac.modify_library_option(lib, ModifiableLibraryOption.RECURSIVE_NORMALIZERS, True)
    options = Arctic(ac.get_uri())[lib_name].options()
    assert options.recursive_normalizers is True
    assert options == LibraryOptions(recursive_normalizers=True, encoding_version=ac._encoding_version)


def test_modify_prune_previous_versions_reflected_in_library_options(lmdb_storage, lib_name):
    ac = lmdb_storage.create_arctic()
    lib = ac.create_library(lib_name)
    ac.modify_library_option(lib, ModifiableLibraryOption.PRUNE_PREVIOUS_VERSIONS, True)
    options = Arctic(ac.get_uri())[lib_name].options()
    assert options.prune_previous_versions is True
    assert options == LibraryOptions(prune_previous_versions=True, encoding_version=ac._encoding_version)


@pytest.mark.storage
def test_separation_between_libraries(arctic_client_v1, lib_name):
    # This fails for mem-backed without the library caching implemented in
    # issue #520 then re-implemented in issue #889
    """Validate that symbols in one library are not exposed in another."""
    ac = arctic_client_v1
    lib_name_1 = f"{lib_name}_1"
    lib_name_2 = f"{lib_name}_2"
    try:
        ac.create_library(lib_name_1)
        ac.create_library(lib_name_2)

        assert lib_name_1 in set(ac.list_libraries())
        assert lib_name_2 in set(ac.list_libraries())

        ac[lib_name_1].write("test_1", pd.DataFrame())
        ac[lib_name_2].write("test_2", pd.DataFrame())
        assert ac[lib_name_1].list_symbols() == ["test_1"]
        assert ac[lib_name_2].list_symbols() == ["test_2"]

    finally:
        ac.delete_library(lib_name_1)
        ac.delete_library(lib_name_2)


def add_path_prefix(storage_fixture, prefix):
    if "path_prefix".casefold() in storage_fixture.arctic_uri.casefold():
        return storage_fixture.replace_uri_field(
            storage_fixture.arctic_uri,
            ArcticUriFields.PATH_PREFIX,
            prefix,
            start=3,
            end=2,
        )

    if "azure" in storage_fixture.arctic_uri:  # azure connection string has a different format
        return f"{storage_fixture.arctic_uri};Path_prefix={prefix}"
    else:
        return f"{storage_fixture.arctic_uri}&path_prefix={prefix}"


@pytest.mark.parametrize(
    "fixture",
    [
        "s3_storage",
        pytest.param("azurite_storage", marks=AZURE_TESTS_MARK),
        pytest.param("real_s3_storage", marks=REAL_S3_TESTS_MARK),
    ],
)
def test_separation_between_libraries_with_prefixes(fixture, request):
    """The motivation for the prefix feature is that separate users want to be able to create libraries
    with the same name in the same bucket without over-writing each other's work. This can be useful when
    creating a new bucket is time-consuming, for example due to organizational issues.
    """
    storage_fixture: StorageFixture = request.getfixturevalue(fixture)
    mercury_uri = add_path_prefix(storage_fixture, "/planet/mercury")
    ac_mercury = Arctic(mercury_uri)

    mars_uri = add_path_prefix(storage_fixture, "/planet/mars")
    ac_mars = Arctic(mars_uri)

    try:
        assert ac_mars.list_libraries() == []
        ac_mercury.create_library("pytest_test_lib")
        ac_mercury.create_library("pytest_test_lib_2")
        ac_mars.create_library("pytest_test_lib")
        ac_mars.create_library("pytest_test_lib_2")
        assert ac_mercury.list_libraries() == ["pytest_test_lib", "pytest_test_lib_2"]
        assert ac_mars.list_libraries() == ["pytest_test_lib", "pytest_test_lib_2"]

        ac_mercury["pytest_test_lib"].write("test_1", pd.DataFrame())
        ac_mars["pytest_test_lib"].write("test_2", pd.DataFrame())

        assert ac_mercury["pytest_test_lib"].list_symbols() == ["test_1"]
        assert ac_mars["pytest_test_lib"].list_symbols() == ["test_2"]

    finally:
        ac_mercury.delete_library("pytest_test_lib")
        ac_mercury.delete_library("pytest_test_lib_2")

        ac_mars.delete_library("pytest_test_lib")
        ac_mars.delete_library("pytest_test_lib_2")


@pytest.mark.parametrize("fixture", ["s3_storage", pytest.param("azurite_storage", marks=AZURE_TESTS_MARK)])
def test_library_management_path_prefix(fixture, request, lib_name):
    storage_fixture: StorageFixture = request.getfixturevalue(fixture)
    uri = add_path_prefix(storage_fixture, "hello/world")
    ac = Arctic(uri)

    try:
        ac.create_library(lib_name)

        ac[lib_name].write("test_1", pd.DataFrame())
        ac[lib_name].write("test_2", pd.DataFrame())

        assert sorted(ac[lib_name].list_symbols()) == ["test_1", "test_2"]

        ac[lib_name].snapshot("test_snapshot")
        assert ac[lib_name].list_snapshots() == {"test_snapshot": None}

        keys = list(storage_fixture.iter_underlying_object_names())
        print(keys)
        # filter out the keys that are not related to the library
        keys = [k for k in keys if "test_library_management_path_p" in k]
        print(keys)
        assert all(k.startswith("hello/world") for k in keys)
        assert any(k.startswith("hello/world/_arctic_cfg") for k in keys)
        assert any(k.startswith("hello/world/test_library_management_path_p") for k in keys)
    finally:
        ac.delete_library(lib_name)

    assert lib_name not in ac.list_libraries()
    with pytest.raises(LibraryNotFound):
        _lib = ac[lib_name]
