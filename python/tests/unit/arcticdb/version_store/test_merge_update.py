"""
Copyright 2025 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import arcticdb
import os
from enum import Enum
from typing import List, Optional, Tuple, Union
import arcticdb.toolbox.query_stats as qs
import numpy as np
import pandas as pd
import polars as pl
import polars.testing
import pyarrow as pa
import pytest
from arcticdb.util.test import (
    assert_frame_equal,
    assert_index_key_structure_static_schema,
    assert_vit_equals_except_data,
    merge,
    query_stats_operation_count,
)
from arcticdb.version_store import VersionedItem
from arcticdb_ext.storage import KeyType
from arcticdb_ext.types import DataType
from arcticdb.exceptions import (
    UserInputException,
    UnsortedDataException,
    StorageException,
    ArcticException,
    NormalizationException,
    SchemaException,
    ArcticDbNotYetImplemented,
)
from arcticdb.version_store.library import MergeAction, MergeStrategy, Library
from arcticdb.version_store._store import normalize_merge_action
from arcticdb.options import OUTPUT_FORMAT_ENV_VAR, OutputFormat
from tests.util.arrow import to_format
from tests.util.mark import WINDOWS

pytestmark = [
    pytest.mark.merge_update,
    pytest.mark.skipif(
        os.environ.get("ARCTICDB_PYTEST_INFER_STRING") == "1",
        reason="merge update does not support arrow/str input",
    ),
]


@pytest.fixture(autouse=True)
def read_as_pandas(monkeypatch):
    """Results are compared with pandas frames, but merging an Arrow source makes the symbol Arrow."""
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, OutputFormat.PANDAS)


def mock_find_keys_for_symbol(key_types):
    keys = {kt: [f"{kt}_{i}" for i in range(key_types[kt])] for kt in key_types}
    return lambda key_type, symbol: keys[key_type]


class SourceFormat(Enum):
    PANDAS = "pandas"
    ARROW = "arrow"
    POLARS = "polars"


source_format_param = pytest.mark.parametrize(
    "source_format", list(SourceFormat), ids=[f"{source_format.value}_source" for source_format in SourceFormat]
)
# append/update reject this with E_INCOMPATIBLE_OBJECTS; merge writes the Arrow source as a new version instead.
ARROW_SOURCE_INTO_EMPTY_PANDAS_TARGET_XFAIL = pytest.mark.xfail(
    raises=AssertionError,
    reason="Inserting an Arrow source into an empty symbol written as pandas replaces its pandas normalization "
    "metadata with Arrow normalization metadata",
    strict=True,
)
# An Arrow column containing only nulls has the Arrow null type, which ArcticDB cannot write.
ARROW_NULL_TYPE_COLUMN_XFAIL = pytest.mark.xfail(
    raises=SchemaException, reason="ArcticDB does not support Arrow columns of null type", strict=True
)


dynamic_schema_param = pytest.mark.parametrize("dynamic_schema", [False, True], ids=["static_schema", "dynamic_schema"])


def index_type_cases(static_library: str, dynamic_library: str, datetime: Tuple, rowrange: Tuple):
    """Parameters whose first value is the library fixture. Merge with dynamic schema supports only datetime indexed
    data, so the row range case runs only with static schema."""
    return [
        pytest.param(static_library, *datetime, id="datetime-static_schema"),
        pytest.param(dynamic_library, *datetime, id="datetime-dynamic_schema"),
        pytest.param(static_library, *rowrange, id="rowrange-static_schema"),
    ]


@pytest.fixture(params=["lmdb_version_store_v1", "lmdb_version_store_dynamic_schema_v1"])
def lmdb_version_store_v1_static_dynamic(request):
    return request.getfixturevalue(request.param)


@pytest.fixture(params=["s3_version_store_v1", "s3_version_store_dynamic_schema_v1"])
def s3_version_store_v1_static_dynamic(request):
    return request.getfixturevalue(request.param)


def to_arrow_source(source_format: SourceFormat, source: pd.DataFrame) -> Tuple[Union[pa.Table, pl.DataFrame], bool]:
    is_multiindex = isinstance(source.index, pd.MultiIndex)
    if is_multiindex:
        index_column = pd.api.types.is_datetime64_any_dtype(source.index.get_level_values(0))
    else:
        index_column = isinstance(source.index, pd.DatetimeIndex)
    if is_multiindex or index_column:
        source = source.reset_index()
    if source_format == SourceFormat.POLARS:
        return pl.from_pandas(source, include_index=False), index_column
    return pa.Table.from_pandas(source, preserve_index=False), index_column


def has_unnamed_index(df: pd.DataFrame) -> bool:
    return not isinstance(df.index, pd.RangeIndex) and None in df.index.names


def with_arrow_compat_index_names(df: pd.DataFrame) -> pd.DataFrame:
    """Index names as produced by rename_columns_arrow_compat with the default index_columns."""
    if isinstance(df.index, pd.MultiIndex):
        return df.rename_axis([f"__index_level_{i}__" if n is None else n for i, n in enumerate(df.index.names)])
    return df.rename_axis(df.index.name or "__index__")


def run_merge(lib, source_format: SourceFormat, symbol: str, source: pd.DataFrame, *args, **kwargs):
    if source_format == SourceFormat.PANDAS:
        return lib.merge(symbol, source, *args, **kwargs)
    converted_source, index_column = to_arrow_source(source_format, source)
    return lib.merge(symbol, converted_source, *args, index_column=index_column, **kwargs)


def generic_merge_test(
    lib,
    source_format: SourceFormat,
    sym: str,
    target: Union[List[pd.DataFrame], pd.DataFrame],
    source: pd.DataFrame,
    strategy: MergeStrategy,
    expected: pd.DataFrame,
    on: Optional[List[str]] = None,
):
    if isinstance(target, pd.DataFrame):
        target = [target]
    oracle_expected = merge(pd.concat(target), source, strategy, on=on)
    assert_frame_equal(oracle_expected, expected)
    lib.write(sym, target[0])
    for df in target[1:]:
        lib.append(sym, df)
    if source_format != SourceFormat.PANDAS and has_unnamed_index(source):
        # Arrow data cannot match an unnamed pandas index, so the target is renamed to Arrow compatible names
        lib.rename_columns_arrow_compat(sym)
        source = with_arrow_compat_index_names(source)
        expected = with_arrow_compat_index_names(expected)
    run_merge(lib, source_format, sym, source, strategy=strategy, on=on)
    read_vit = lib.read(sym)
    assert_frame_equal(read_vit.data, expected)
    return read_vit


@pytest.mark.parametrize(
    "action",
    [
        ("update", MergeAction.UPDATE),
        ("UPDATE", MergeAction.UPDATE),
        ("uPdATe", MergeAction.UPDATE),
        (MergeAction.UPDATE, MergeAction.UPDATE),
        ("insert", MergeAction.INSERT),
        ("INSERT", MergeAction.INSERT),
        ("inSErT", MergeAction.INSERT),
        (MergeAction.INSERT, MergeAction.INSERT),
        ("do_nothing", MergeAction.DO_NOTHING),
        ("DO_NOTHING", MergeAction.DO_NOTHING),
        ("Do_NothING", MergeAction.DO_NOTHING),
        (MergeAction.DO_NOTHING, MergeAction.DO_NOTHING),
    ],
)
def test_normalize_merge_action(action):
    assert normalize_merge_action(action[0]) == action[1]


@source_format_param
@pytest.mark.parametrize(
    "strategy",
    (
        MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING),
        MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
        MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT),
    ),
)
class TestMergeTimeseriesCommon:
    def test_merge_matched_update_with_metadata(self, lmdb_library_static_dynamic, strategy, source_format):
        lib = lmdb_library_static_dynamic

        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        write_vit = lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [1, 20, 3], "b": [1.0, 20.0, 3.0]},
            index=pd.DatetimeIndex(["2024-01-01 10:00:00", "2024-01-02", "2024-01-04"], name="ts"),
        )

        metadata = {"meta": "data"}

        merge_vit = run_merge(lib, source_format, "sym", source, metadata=metadata, strategy=strategy)
        assert merge_vit.version == 1
        assert merge_vit.symbol == write_vit.symbol
        assert merge_vit.metadata == metadata
        assert merge_vit.library == write_vit.library
        assert merge_vit.host == write_vit.host
        assert merge_vit.data is None

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)

        lt = lib._dev_tools.library_tool()

        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    @pytest.mark.parametrize("metadata", ({"meta": "data"}, None))
    def test_merge_writes_new_version_with_empty_source(
        self, lmdb_library_static_dynamic, metadata, strategy, source_format
    ):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target, metadata="v0")
        merge_vit = run_merge(lib, source_format, "sym", pd.DataFrame(), metadata=metadata, strategy=strategy)
        assert merge_vit.metadata is None if metadata is None else merge_vit.metadata == metadata
        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 1
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2
        read_vit = lib.read("sym")
        assert read_vit.version == 1
        assert read_vit.metadata is None if metadata is None else read_vit.metadata == metadata
        assert_frame_equal(read_vit.data, target)

    # Merge with dynamic schema accepts differing schemas
    @pytest.mark.parametrize(
        "source",
        [
            # "a" has different type
            pd.DataFrame(
                {"a": np.array([1, 2, 3], dtype=np.int8), "b": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01 10:00:00"), pd.Timestamp("2024-01-02")],
                    name="ts",
                ),
            ),
            # "a" is missing, replaced by "c"
            pd.DataFrame(
                {"c": np.array([1, 2, 3], dtype=np.int8), "b": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01 10:00:00"), pd.Timestamp("2024-01-02")],
                    name="ts",
                ),
            ),
            # "a" is missing
            pd.DataFrame(
                {"b": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01 10:00:00"), pd.Timestamp("2024-01-02")],
                    name="ts",
                ),
            ),
            # Schemas differ but no data is loaded from the disk
            pd.DataFrame(
                {"b": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-01 10:00:00"), pd.Timestamp("2020-01-02")],
                    name="ts",
                ),
            ),
        ],
    )
    def test_static_schema_merge_throws_when_schemas_differ(self, lmdb_library, strategy, source, source_format):
        lib = lmdb_library
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)
        with pytest.raises(SchemaException):
            run_merge(lib, source_format, "sym", source, strategy=strategy)

    def test_throws_if_source_is_not_sorted(self, lmdb_library_static_dynamic, strategy, source_format):
        # This requirement can be lifted, however, passing a sorted source will be faster. We can start with it and
        # extend if needed.
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [10, 20, 30], "b": [10.1, 20.1, 30.1]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-01")], name="ts"
            ),
        )

        with pytest.raises(UnsortedDataException):
            run_merge(lib, source_format, "sym", source, strategy=strategy)


@source_format_param
class TestMergeTimeseriesUpdate:
    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)

    @pytest.mark.parametrize(
        "strategy",
        (
            MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING),
            MergeStrategy(not_matched_by_target=MergeAction.DO_NOTHING),
            MergeStrategy("update", "do_nothing"),
        ),
    )
    def test_basic(self, lmdb_library_static_dynamic, strategy, source_format):
        lib = lmdb_library_static_dynamic

        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        write_vit = lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [4, 5, 6], "b": [7.0, 8.0, 9.0], "c": ["A", "B", "C"]},
            # Only the second row: "2024-01-02" matches
            index=pd.DatetimeIndex(["2024-01-01 10:00:00", "2024-01-02", "2024-01-04"], name="ts"),
        )

        merge_vit = run_merge(lib, source_format, "sym", source, strategy=strategy)
        assert merge_vit.version == 1
        assert merge_vit.symbol == write_vit.symbol
        assert merge_vit.metadata == write_vit.metadata
        assert merge_vit.library == write_vit.library
        assert merge_vit.host == write_vit.host
        assert merge_vit.data is None

        # Only Jan2 matches → update row 1 with source values
        expected = pd.DataFrame(
            {"a": [1, 5, 3], "b": [1.0, 8.0, 3.0], "c": ["a", "B", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, expected)

        lt = lib._dev_tools.library_tool()

        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    def test_write_new_version_even_if_nothing_is_changed(self, lmdb_library_static_dynamic, source_format):
        # In theory, it's possible to make so that it doesn't write a new version when nothing is matched, but the source
        # is not empty. This has lots of edge cases and will burden the implementation for almost no gain. If nothing is
        #  changed, we'll create a new index key pointing to the existing data keys and write a new version key which is cheap.
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)
        source = pd.DataFrame({"a": [4, 5], "b": [4.0, 5.0]}, index=pd.date_range("2023-01-01", periods=2, name="ts"))
        merge_vit = run_merge(
            lib, source_format, "sym", source, strategy=MergeStrategy(not_matched_by_target=MergeAction.DO_NOTHING)
        )
        assert merge_vit.version == 1

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, target)

        lt = lib._dev_tools.library_tool()

        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 1
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    # A dynamic schema library does not slice by columns, so only row slicing runs with dynamic schema
    @pytest.mark.parametrize(
        "slicing_policy",
        [
            {"rows_per_segment": 2},
            {"columns_per_segment": 2},
            {"rows_per_segment": 2, "columns_per_segment": 2},
            {"rows_per_segment": 2, "dynamic_schema": True},
        ],
    )
    def test_row_slicing(self, lmdb_library_factory, slicing_policy, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(**slicing_policy))
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5],
                "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                "c": [True, False, True, False, True],
                "d": ["a", "b", "c", "d", "e"],
            },
            index=pd.date_range("2024-01-01", periods=5, name="ts"),
        )

        source = pd.DataFrame(
            {"a": [30, 50], "b": [30.1, 50.1], "c": [False, False], "d": ["C", "E"]},
            index=pd.DatetimeIndex([pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-05")], name="ts"),
        )
        # Jan3 and Jan5 match → update those rows
        expected = pd.DataFrame(
            {
                "a": [1, 2, 30, 4, 50],
                "b": [1.0, 2.0, 30.1, 4.0, 50.1],
                "c": [True, False, False, False, False],
                "d": ["a", "b", "C", "d", "E"],
            },
            index=pd.date_range("2024-01-01", periods=5, name="ts"),
        )
        read_vit = generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected)

        lt = lib._dev_tools.library_tool()
        if "rows_per_segment" in slicing_policy and "columns_per_segment" in slicing_policy:
            # Start with 3 row slices and 2 column slices = 6 data keys
            # The second row-slice is overwritten with column slicing = 2 data keys
            # The third row-slice is overwritten with column slicing = 2 data keys
            expected_data_keys = 10
        elif "rows_per_segment" in slicing_policy:
            # Start with 3 row slices and no column slices -> 3 data keys
            # The second row-slice is overwritten with column slicing = 1 data key
            # The third row-slice is overwritten with column slicing = 1 data key
            expected_data_keys = 5
        elif "columns_per_segment" in slicing_policy:
            # Start with one row slice and 2 column slices -> 2 data keys
            # The single row-slice is overwritten with column slicing = 2 data keys
            expected_data_keys = 4
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == expected_data_keys
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    # A dynamic schema library does not slice by columns
    def test_dedup_map_deduplicates_unchanged_column_slice(self, lmdb_library_factory, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(columns_per_segment=2, dedup=True))
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": [10, 20, 30], "d": [100.0, 200.0, 300.0]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [20, 30], "b": [20.0, 30.0], "c": [20, 30], "d": [200.0, 300.0]},
            index=pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")], name="ts"),
        )
        run_merge(lib, source_format, "sym", source, strategy=self.strategy)
        expected = pd.DataFrame(
            {"a": [1, 20, 30], "b": [1.0, 20.0, 30.0], "c": [10, 20, 30], "d": [100.0, 200.0, 300.0]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        assert_frame_equal(lib.read("sym").data, expected)

        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 3
        keys_v0 = lt.dataframe_to_keys(lt.read_index("sym", as_of=0), "sym")
        keys_v1 = lt.dataframe_to_keys(lt.read_index("sym", as_of=1), "sym")
        assert keys_v0[-1] == keys_v1[-1]

    @dynamic_schema_param
    @pytest.mark.parametrize("de_duplication", [False, True])
    def test_skips_writing_row_slice_left_unchanged_by_on_mismatch(
        self, in_memory_store_factory, dynamic_schema, de_duplication, source_format
    ):
        # A row slice whose index matches but whose "on" column does not match is not re-emitted,
        # so no data segment is written regardless of whether dedup is enabled.
        lib = in_memory_store_factory(segment_row_size=2, de_duplication=de_duplication, dynamic_schema=dynamic_schema)
        target = pd.DataFrame(
            {"a": [1, 2, 3, 4, 5, 6], "b": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]},
            index=pd.date_range("2024-01-01", periods=6, name="ts"),
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [999], "b": [99.0]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-03")], name="ts")
        )
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, self.strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 0
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_INDEX") == 1
        assert_frame_equal(lib.read("sym").data, target)

    @dynamic_schema_param
    @pytest.mark.parametrize(
        "slicing_policy",
        [
            {"columns_per_segment": 2},
            {"rows_per_segment": 2, "columns_per_segment": 2},
        ],
    )
    @pytest.mark.parametrize(
        "on, expected",
        [
            (
                ["a"],
                # a=1,3,4,5 match on index+a; a=99 no match
                pd.DataFrame(
                    {
                        "a": [1, 2, 3, 4, 5],
                        "b": [10.0, 2.0, 30.0, 40.0, 50.0],
                        "c": ["X", "y", "Z", "W", "V"],
                        "d": [10, 20, 99, 40, 50],
                    },
                    index=pd.date_range("2024-01-01", periods=5, name="ts"),
                ),
            ),
            (
                ["d"],
                # d=10,20,40,50 match on index+d; d=99 no match
                pd.DataFrame(
                    {
                        "a": [1, 99, 3, 4, 5],
                        "b": [10.0, 20.0, 3.0, 40.0, 50.0],
                        "c": ["X", "Y", "z", "W", "V"],
                        "d": [10, 20, 30, 40, 50],
                    },
                    index=pd.date_range("2024-01-01", periods=5, name="ts"),
                ),
            ),
            (
                ["a", "d"],
                # only rows where both a AND d match; row 0 (a=1,d=10), row 3 (a=4,d=40), row 4 (a=5,d=50)
                pd.DataFrame(
                    {
                        "a": [1, 2, 3, 4, 5],
                        "b": [10.0, 2.0, 3.0, 40.0, 50.0],
                        "c": ["X", "y", "z", "W", "V"],
                        "d": [10, 20, 30, 40, 50],
                    },
                    index=pd.date_range("2024-01-01", periods=5, name="ts"),
                ),
            ),
        ],
    )
    def test_on_column_with_column_slicing(
        self, lmdb_library_factory, dynamic_schema, slicing_policy, on, expected, source_format
    ):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(**slicing_policy, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5],
                "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                "c": ["x", "y", "z", "w", "v"],
                "d": [10, 20, 30, 40, 50],
            },
            index=pd.date_range("2024-01-01", periods=5, name="ts"),
        )
        source = pd.DataFrame(
            {
                "a": [1, 99, 3, 4, 5],
                "b": [10.0, 20.0, 30.0, 40.0, 50.0],
                "c": ["X", "Y", "Z", "W", "V"],
                "d": [10, 20, 99, 40, 50],
            },
            index=pd.date_range("2024-01-01", periods=5, name="ts"),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=on)

    def test_on_empty_list_same_as_none(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        source = pd.DataFrame(
            {"a": [10, 20], "b": [10.0, 20.0]},
            index=pd.DatetimeIndex(["2024-01-01", "2024-01-05"], name="ts"),
        )
        # on=[] same as None: match on index only. Jan1 matches → update; Jan5 no match
        expected = pd.DataFrame(
            {"a": [10, 2, 3], "b": [10.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=[])

    def test_on_index_and_column(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        source = pd.DataFrame(
            {"a": [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Matches index and column
                    "2024-01-02 01:00:00",  # Matches column, but not index
                    "2024-01-03",  # Matches index, but not column
                    "2024-01-04",  # Does not match either
                ],
                name="ts",
            ),
        )
        # Only first source row matches (index=Jan1, a=1)
        expected = pd.DataFrame(
            {"a": [1, 2, 3], "b": [10.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_multiple_columns(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4],
                "b": ["a", "b", "c", "d"],
                "c": ["A", "B", "A", "C"],
                "d": [10.1, 20.2, 30.3, 40.4],
                "e": [100, 200, 300, 400],
            },
            index=pd.date_range("2024-01-01", periods=4, name="ts"),
        )

        source = pd.DataFrame(
            {
                "a": [10, 20, 30, 40, 50],
                "b": ["a", "b", "c", "d", "e"],
                "c": ["A", "D", "A", "B", "C"],
                "d": [10.1, 50.5, 30.3, 40.4, 70.7],
                "e": [100, 500, 600, 400, 800],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # index + b + d + e match (should update)
                    "2024-01-02",  # index + b match, but d + e differ (do nothing)
                    "2024-01-03",  # index + b + d match, e differs (do nothing)
                    "2024-01-05",  # new index, b+d+e match (do nothing)
                    "2024-01-06",  # new index, new b, new d, new e (do nothing)
                ],
                name="ts",
            ),
        )
        # Only row 0 matches (index=Jan1, b="a", d=10.1, e=100); rows 1-4 differ on at least one on-column
        expected = pd.DataFrame(
            {
                "a": [10, 2, 3, 4],
                "b": ["a", "b", "c", "d"],
                "c": ["A", "B", "A", "C"],
                "d": [10.1, 20.2, 30.3, 40.4],
                "e": [100, 200, 300, 400],
            },
            index=pd.date_range("2024-01-01", periods=4, name="ts"),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["b", "d", "e"])

    def test_row_from_source_matches_multiple_rows_from_target(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        source = pd.DataFrame({"a": [5], "b": [20.0]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts"))
        # Source Jan1 matches both target rows at Jan1
        expected = pd.DataFrame(
            {"a": [5, 5, 3], "b": [20.0, 20.0, 3.0]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected)

    @dynamic_schema_param
    def test_row_from_source_matches_multiple_rows_from_target_in_separate_slices(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        source = pd.DataFrame(
            {"a": [5], "b": [20.0], "c": ["B"]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")], name="ts")
        )
        # Source Jan2 matches both target rows at Jan2
        expected = pd.DataFrame(
            {"a": [1, 5, 5], "b": [1.0, 20.0, 20.0], "c": ["a", "B", "B"]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected)

    def test_throws_when_target_row_is_matched_more_than_once(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),  # Matches first row of target
                    pd.Timestamp("2024-01-01"),  # Also matches first row of target
                    pd.Timestamp("2024-01-03"),
                ],
                name="ts",
            ),
        )
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy)

    @pytest.mark.parametrize("merge_metadata", (None, "meta"))
    def test_target_is_empty(self, lmdb_library_static_dynamic, merge_metadata, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": np.array([], dtype=np.int64)}, index=pd.DatetimeIndex([], name="ts"))
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": np.array([1, 2], dtype=np.int64)}, index=pd.date_range("2024-01-01", periods=2, name="ts")
        )
        merge_vit = run_merge(
            lib,
            source_format,
            "sym",
            source,
            strategy=MergeStrategy(not_matched_by_target=MergeAction.DO_NOTHING),
            metadata=merge_metadata,
        )
        assert merge_vit.metadata is None if merge_metadata is None else merge_vit.metadata == merge_metadata
        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 0
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2
        read_vit = lib.read("sym")
        assert read_vit.metadata is None if merge_metadata is None else read_vit.metadata == merge_metadata
        assert_frame_equal(read_vit.data, target)

    @pytest.mark.parametrize(
        "source",
        (
            pd.DataFrame([], index=pd.DatetimeIndex([], name="ts")),
            pd.DataFrame({"a": []}, index=pd.DatetimeIndex([], name="ts")),
            pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts")),
        ),
    )
    @pytest.mark.parametrize("upsert", (True, False))
    def test_target_symbol_does_not_exist(self, lmdb_library_static_dynamic, source, upsert, source_format):
        # An update-only strategy never inserts unmatched rows, so upserting into a non-existent symbol could only
        # ever create an empty symbol. That is most likely a user error, thus it throws instead.
        lib = lmdb_library_static_dynamic

        expected_exception = UserInputException if upsert else StorageException
        with pytest.raises(expected_exception):
            run_merge(
                lib,
                source_format,
                "sym",
                source,
                strategy=MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING),
                upsert=upsert,
            )
        assert not lib.has_symbol("sym")

    def test_upsert_with_existing_symbol(self, lmdb_library_static_dynamic, source_format):
        # When the symbol exists upsert is irrelevant and a regular merge is performed.
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts"))
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [20, 40]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-04")], name="ts")
        )
        merge_vit = run_merge(lib, source_format, "sym", source, strategy=self.strategy, upsert=True)
        assert merge_vit.version == 1
        expected = pd.DataFrame({"a": [1, 20, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts"))
        assert_frame_equal(lib.read("sym").data, expected)

    def test_updates_the_latest_live_version(self, lmdb_version_store_v1_static_dynamic, source_format):
        lib = lmdb_version_store_v1_static_dynamic

        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        lib.write("sym", target)
        # Write a second version. Nothing in this version will match the source
        lib.write(
            "sym",
            pd.DataFrame(
                {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
                index=pd.date_range("2020-01-01", periods=3, name="ts"),
            ),
        )
        lib.delete_version("sym", 1)

        source = pd.DataFrame(
            {"a": [4, 5, 6], "b": [7.0, 8.0, 9.0], "c": ["A", "B", "C"]},
            # Only the second row: "2024-01-02" matches
            index=pd.DatetimeIndex(["2024-01-01 10:00:00", "2024-01-02", "2024-01-04"], name="ts"),
        )

        # The merge will be performed on the latest undeleted version
        merge_vit = run_merge(lib, source_format, "sym", source, strategy=self.strategy)
        # Only Jan2 matches → update row 1 with source values
        expected = pd.DataFrame(
            {"a": [1, 5, 3], "b": [1.0, 8.0, 3.0], "c": ["a", "B", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert merge_vit.version == 2
        assert_frame_equal(read_vit.data, expected)

    def test_throws_if_all_versions_are_deleted(self, lmdb_version_store_v1_static_dynamic, source_format):
        lib = lmdb_version_store_v1_static_dynamic

        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        lib.write("sym", target)
        # Write a second version. Nothing in this version will match the source
        lib.write(
            "sym",
            pd.DataFrame(
                {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
                index=pd.date_range("2020-01-01", periods=3, name="ts"),
            ),
        )
        lib.delete("sym")

        source = pd.DataFrame(
            {"a": [4, 5, 6], "b": [7.0, 8.0, 9.0], "c": ["A", "B", "C"]},
            # Only the second row: "2024-01-02" matches
            index=pd.DatetimeIndex(["2024-01-01 10:00:00", "2024-01-02", "2024-01-04"], name="ts"),
        )

        # The merge will be performed on the latest undeleted version
        with pytest.raises(StorageException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy)

    def test_two_segments_with_same_index_value(self, s3_version_store_v1_static_dynamic, source_format):
        # The merge operation will write two segments with the same index range and the same content in parallel,
        # occasionally both data keys will end up with the same ID. LMDB throws in that case while S3 will overwrite
        # the key.
        lib = s3_version_store_v1_static_dynamic
        target = [
            pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
            pd.DataFrame({"a": [2]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
        ]

        source = pd.DataFrame({"a": [3]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts"))
        for df in target:
            lib.append("sym", df)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy)
        result = lib.read("sym").data
        # Both target rows at Ts0 match source at Ts0 → both updated to a=3
        expected = pd.DataFrame({"a": [3, 3]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0)], name="ts"))
        assert_frame_equal(result, expected)

    def test_sorted_segments_overlap(self, lmdb_version_store_v1_static_dynamic, source_format):
        lib = lmdb_version_store_v1_static_dynamic
        target_list = [
            pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
            pd.DataFrame({"a": [2, 3]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts")),
        ]
        source = pd.DataFrame({"a": [5, 6]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        for tgt in target_list:
            lib.append("test", tgt)
        run_merge(lib, source_format, "test", source, strategy=self.strategy)
        res = lib.read("test").data
        # Ts0 from source matches target rows 0 and 1 → both updated to a=5; Ts5 no match → do_nothing
        expected = pd.DataFrame(
            {"a": [5, 5, 3]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(1)], name="ts")
        )
        assert_frame_equal(res, expected)

    def test_sorted_segments_overlap_but_source_is_in_first_segment_only(
        self, lmdb_version_store_v1_static_dynamic, source_format
    ):
        target1 = pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(2)], name="ts"))
        target2 = pd.DataFrame({"a": [3]}, index=pd.DatetimeIndex([pd.Timestamp(2)], name="ts"))
        target_list = [target1, target2]
        source = pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts"))
        lib = lmdb_version_store_v1_static_dynamic
        # Ts(0) no match, Ts(1) matches target row 0 → a=5
        expected = pd.DataFrame(
            {"a": [5, 2, 3]}, index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(2), pd.Timestamp(2)], name="ts")
        )
        generic_merge_test(lib, source_format, "sym", target_list, source, self.strategy, expected)

    def test_source_matches_first_value_of_first_segment_and_last_value_of_second_segment(
        self, lmdb_version_store_v1_static_dynamic, source_format
    ):
        target1 = pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts"))
        target2 = pd.DataFrame({"a": [3]}, index=pd.DatetimeIndex([pd.Timestamp(1)], name="ts"))
        target_list = [target1, target2]
        source = pd.DataFrame({"a": [5, 6]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts"))
        lib = lmdb_version_store_v1_static_dynamic
        # Ts(0) matches target row 0 → a=5; Ts(1) matches target rows 1 and 2 → a=6
        expected = pd.DataFrame(
            {"a": [5, 6, 6]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(1)], name="ts")
        )
        generic_merge_test(lib, source_format, "sym", target_list, source, self.strategy, expected)

    @pytest.mark.parametrize(
        "source, expected",
        [
            (
                pd.DataFrame({"a": [1], "b": [99.0]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
                # a=1 at Ts(0) matches target row 0 → b=99.0
                pd.DataFrame(
                    {"a": [1, 2, 3], "b": [99.0, 20.0, 30.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(1)], name="ts"),
                ),
            ),
            (
                pd.DataFrame({"a": [2], "b": [99.0]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
                # a=2 at Ts(0) matches target row 1 → b=99.0
                pd.DataFrame(
                    {"a": [1, 2, 3], "b": [10.0, 99.0, 30.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(1)], name="ts"),
                ),
            ),
        ],
    )
    def test_on_column_with_overlapping_segments(
        self, lmdb_version_store_v1_static_dynamic, source, expected, source_format
    ):
        lib = lmdb_version_store_v1_static_dynamic
        target_list = [
            pd.DataFrame({"a": [1], "b": [10.0]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
            pd.DataFrame(
                {"a": [2, 3], "b": [20.0, 30.0]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts")
            ),
        ]
        generic_merge_test(lib, source_format, "sym", target_list, source, self.strategy, expected, on=["a"])

    def test_index_matches_but_on_column_differs(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        source = pd.DataFrame(
            {"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        # Index matches but a values differ (1≠10, 2≠20, 3≠30) → no updates
        expected = target.copy()
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_all_columns_in_on(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        source = pd.DataFrame(
            {"a": [1, 2, 3], "b": [99.0, 99.0, 99.0]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        # b values differ (99≠1, 99≠2, 99≠3) → no matches
        expected = target.copy()
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a", "b"])

    def test_on_column_one_source_row_matches_multiple_target_rows(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 1, 2], "b": [10.0, 20.0, 30.0]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        source = pd.DataFrame({"a": [1], "b": [99.0]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts"))
        # a=1 at Jan1 matches both target rows at Jan1 with a=1
        expected = pd.DataFrame(
            {"a": [1, 1, 2], "b": [99.0, 99.0, 30.0]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
            ),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_on_column_one_source_row_matches_multiple_target_rows_across_segments(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        target = [
            pd.DataFrame(
                {"a": [1, 1, 2], "b": [10.0, 20.0, 30.0]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
                ),
            ),
            pd.DataFrame(
                {"a": [2, 3], "b": [40.0, 50.0]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")], name="ts"),
            ),
        ]
        source = pd.DataFrame({"a": [2], "b": [99.0]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts"))
        # a=2 at Jan1: no target at Jan1 has a=2 → no match
        expected = pd.DataFrame(
            {"a": [1, 1, 2, 2, 3], "b": [10.0, 20.0, 30.0, 40.0, 50.0]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-03"),
                ],
                name="ts",
            ),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_on_nonexistent_column_raises(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0]}, index=pd.date_range("2024-01-01", periods=2, name="ts"))
        lib.write("sym", target)
        source = pd.DataFrame({"a": [1], "b": [10.0]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts"))
        with pytest.raises(UserInputException) as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["nonexistent"])
        assert '"nonexistent"' in str(exc_info.value)

    def test_on_with_repeated_index_values(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3, 4, 5], "b": [1.0, 2.0, 3.0, 4.0, 5.0], "c": ["a", "b", "c", "d", "e"]},
            index=pd.DatetimeIndex(
                [pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(1), pd.Timestamp(1), pd.Timestamp(2)], name="ts"
            ),
        )
        source = pd.DataFrame(
            {"a": [2, 100, 4], "b": [100.0, 101.0, 102.0], "c": ["B", "c", "d"]},
            index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(1), pd.Timestamp(1)], name="ts"),
        )
        # No source (a,b) pair matches any target (a,b) pair at the same timestamp → no updates
        expected = target.copy()
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a", "b"])

    def test_on_list_contains_the_same_column_twice(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        source = pd.DataFrame(
            {"a": [1, 20, 3], "b": [10.0, 20.0, 30.0]},
            index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        # Deduped to on=["a"]. Source a=3 at Ts(2) matches target a=3 at Ts(2) → update b=30.0
        expected = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 30.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a", "a"])

    def test_throws_when_multiple_source_rows_match_same_target_row(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        source = pd.DataFrame(
            {"a": [10, 20], "b": [10.0, 20.0]},
            index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(1)], name="ts"),
        )
        lib.write("sym", target)
        with pytest.raises(UserInputException, match="Multiple source rows match the same target row"):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy)

    def test_throws_when_multiple_source_rows_match_same_target_row_with_on(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        source = pd.DataFrame(
            {"a": [2, 2], "b": [10.0, 20.0]},
            index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(1)], name="ts"),
        )
        lib.write("sym", target)
        with pytest.raises(UserInputException, match="Multiple source rows match the same target row"):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])

    def test_two_segments_same_timestamp_repeated_source_values(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic

        t0 = pd.Timestamp("2000-01-01")
        t1 = pd.Timestamp("2000-01-02")

        df1 = pd.DataFrame({"a": [1], "b": [0.0]}, index=pd.DatetimeIndex([t1], name="ts"))
        df2 = pd.DataFrame({"a": [0], "b": [255.0]}, index=pd.DatetimeIndex([t1], name="ts"))
        source = pd.DataFrame({"a": [0, 1, 0], "b": [0.0, 0.0, 0.0]}, index=pd.DatetimeIndex([t0, t1, t1], name="ts"))

        # Source (t0,a=0) no match; (t1,a=1) matches df1 row → b=0.0; (t1,a=0) matches df2 row → b=0.0
        expected = pd.DataFrame({"a": [1, 0], "b": [0.0, 0.0]}, index=pd.DatetimeIndex([t1, t1], name="ts"))
        generic_merge_test(lib, source_format, "sym", [df1, df2], source, self.strategy, expected, on=["a"])

    @pytest.mark.parametrize("on", ([None], ["a", None]))
    def test_match_on_column_named_none(self, lmdb_library_static_dynamic, on, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], None: [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        source = pd.DataFrame(
            {"a": [10, 20, 30], None: [10.0, 20.0, 30.0]},
            index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
        )
        lib.write("sym", target)
        with pytest.raises(TypeError):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)

    def test_match_on_column_named_index_and_unnamed_index(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"index": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3))
        source = pd.DataFrame(
            {"index": [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Matches index and column
                    "2024-01-02 01:00:00",  # Matches column, but not index
                    "2024-01-03",  # Matches index, but not column
                    "2024-01-04",  # Does not match either
                ]
            ),
        )

        # Only first source row matches (index=Jan1, a=1)
        expected = pd.DataFrame(
            {"index": [1, 2, 3], "b": [10.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3)
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["index"])

    def test_match_on_non_existing_column_named_index_and_unnamed_index(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3))
        source = pd.DataFrame(
            {"a": [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Matches index and column
                    "2024-01-02 01:00:00",  # Matches column, but not index
                    "2024-01-03",  # Matches index, but not column
                    "2024-01-04",  # Does not match either
                ]
            ),
        )
        lib.write("sym", target)
        if source_format != SourceFormat.PANDAS:
            lib.rename_columns_arrow_compat("sym")
            source = with_arrow_compat_index_names(source)
        with pytest.raises(UserInputException) as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["index"])
        assert "E_COLUMN_NOT_FOUND" in str(exc_info.value)

    # A dynamic schema library rejects duplicate column names at write
    def test_match_on_column_named_index_and_unnamed_index_with_duplicates(self, lmdb_library, source_format):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("pyarrow Table cannot have duplicate column names")
        lib = lmdb_library
        column_names = ["index", "index"]
        target = pd.DataFrame(
            data=[[1, 2], [3, 4], [5, 6]], columns=column_names, index=pd.date_range("2024-01-01", periods=3)
        )
        source = pd.DataFrame(
            data=[[1, 2], [3, 4], [5, 6], [7, 8]],
            columns=column_names,
            index=pd.DatetimeIndex(["2024-01-01", "2024-01-02 01:00:00", "2024-01-03", "2024-01-04"]),
        )
        lib.write("sym", target)
        with pytest.raises(UserInputException, match="E_DUPLICATE_COLUMN") as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["index"])

    @pytest.mark.parametrize("index_name", ("index", "some_name"))
    @pytest.mark.parametrize("column_name", ("index", "some_name"))
    def test_match_on_column_named_as_explicitly_named_index(
        self, lmdb_library_static_dynamic, index_name, column_name, source_format
    ):
        if source_format != SourceFormat.PANDAS and index_name == column_name:
            pytest.skip("Index and column share a name so the source cannot be a pyarrow Table")
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {column_name: [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3)
        )
        target.index.name = index_name
        source = pd.DataFrame(
            {column_name: [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Matches index and column
                    "2024-01-02 01:00:00",  # Matches column, but not index
                    "2024-01-03",  # Matches index, but not column
                    "2024-01-04",  # Does not match either
                ]
            ),
        )
        source.index.name = index_name
        lib.write("sym", target)
        with pytest.raises(UserInputException) as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=[index_name])
        assert f'"{index_name}"' in str(exc_info.value)
        assert "not contain the datetime index column" in str(exc_info.value)

    # A dynamic schema library rejects duplicate column names at write
    def test_on_columns_with_repeated_name(self, lmdb_library, source_format):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("pyarrow Table cannot have duplicate column names")
        lib = lmdb_library
        target = pd.DataFrame(
            [[1, 2, 3], [4, 5, 6]],
            columns=["a", "my_duplicated_column", "my_duplicated_column"],
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts"),
        )
        source = pd.DataFrame(
            [[1, 2, 3], [4, 5, 6]],
            columns=["a", "my_duplicated_column", "my_duplicated_column"],
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1)], name="ts"),
        )
        lib.write("sym", target)
        with pytest.raises(UserInputException, match="E_DUPLICATE_COLUMN") as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["my_duplicated_column"])

    def test_on_colum_reorders_matched_rows(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 0, 0, 1, 1], "b": [1, 2, 3, 4, 5], "c": ["a", "b", "c", "d", "e"]},
            index=pd.DatetimeIndex([pd.Timestamp(0)] * 5, name="ts"),
        )
        # The test matches on column "a". Note the order of the columns of a. This means that
        # source[0]: updates target [1, 2]
        # source[1]: updates target []
        # source[2]: updates target [0, 3, 4]
        # Meaning that flatten(rows_to_be_updated) is not a sorted list
        source = pd.DataFrame(
            {"a": [0, 2, 1], "b": [100, 200, 300], "c": ["A", "B", "C"]},
            index=pd.DatetimeIndex([pd.Timestamp(0)] * 3, name="ts"),
        )
        expected = pd.DataFrame(
            {"a": [1, 0, 0, 1, 1], "b": [300, 100, 100, 300, 300], "c": ["C", "A", "A", "C", "C"]},
            index=pd.DatetimeIndex([pd.Timestamp(0)] * 5, name="ts"),
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])


@source_format_param
class TestMergeTimeseriesInsert:
    def setup_method(self):
        self.strategy = MergeStrategy("do_nothing", "insert")

    @dynamic_schema_param
    def test_insert_past_row_slice_boundary_is_not_dropped(self, lmdb_library_factory, dynamic_schema, source_format):
        # Regression test: an unmatched insert row that falls in the gap between two row slices used to be dropped.
        # With rows_per_segment=2 the target [10, 20, 30] is sliced into [10, 20] and [30]; inserting the unmatched
        # rows at 15 and 25 must keep both (25 previously landed past the first slice's end and was lost).
        lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"a": [0, 1, 2]},
            index=pd.DatetimeIndex([pd.Timestamp(10), pd.Timestamp(20), pd.Timestamp(30)], name="ts"),
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [100, 101]},
            index=pd.DatetimeIndex([pd.Timestamp(15), pd.Timestamp(25)], name="ts"),
        )
        run_merge(lib, source_format, "sym", source, strategy=self.strategy)
        expected = pd.DataFrame(
            {"a": [0, 100, 1, 101, 2]},
            index=pd.DatetimeIndex(
                [pd.Timestamp(10), pd.Timestamp(15), pd.Timestamp(20), pd.Timestamp(25), pd.Timestamp(30)], name="ts"
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)

    @pytest.mark.parametrize(
        "strategy",
        (MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT), MergeStrategy("do_nothing", "insert")),
    )
    def test_basic(self, lmdb_library_static_dynamic, strategy, source_format):
        lib = lmdb_library_static_dynamic

        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        write_vit = lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [-1, -2, -3], "b": [-1.0, -2.0, -3.0]},
            index=pd.DatetimeIndex(["2023-01-01", "2024-01-01 10:00:00", "2025-01-04"], name="ts"),
        )

        merge_vit = run_merge(lib, source_format, "sym", source, strategy=strategy)
        assert merge_vit.version == 1
        assert merge_vit.symbol == write_vit.symbol
        assert merge_vit.metadata == write_vit.metadata
        assert merge_vit.library == write_vit.library
        assert merge_vit.host == write_vit.host
        assert merge_vit.data is None

        expected = pd.concat([target, source]).sort_index()
        assert_frame_equal(lib.read("sym").data, expected)

    @dynamic_schema_param
    # The row slice is not re-emitted when unchanged, so no second data key is written regardless of dedup.
    @pytest.mark.parametrize("dedup, expected_data_keys", [(False, 1), (True, 1)])
    def test_writes_new_version_even_if_nothing_is_changed(
        self, lmdb_library_factory, dynamic_schema, dedup, expected_data_keys, source_format
    ):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(dedup=dedup, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        merge_vit = run_merge(
            lib, source_format, "sym", source, strategy=MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT)
        )
        assert merge_vit.version == 1

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(read_vit, merge_vit)
        assert_frame_equal(read_vit.data, target)

        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == expected_data_keys
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    def test_index_and_column(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Matches index and column
                    "2024-01-02 01:00:00",  # Matches column, but not index
                    "2024-01-03",  # Matches index, but not column
                    "2024-01-04",  # Does not match either
                ],
                name="ts",
            ),
        )
        run_merge(
            lib,
            source_format,
            "sym",
            source,
            on=["a"],
            strategy=MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
        )

        # The first row is matched, but the strategy for matched rows is DO_NOTHING, so no update
        # the rest rows are inserted
        expected = pd.concat([target, source.tail(len(source) - 1)]).sort_index()
        received = lib.read("sym").data
        assert_frame_equal(received, expected)

    def test_on_multiple_columns(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4],
                "b": ["a", "b", "c", "d"],
                "c": ["A", "B", "A", "C"],
                "d": [10.1, 20.2, 30.3, 40.4],
                "e": [100, 200, 300, 400],
            },
            index=pd.date_range("2024-01-01", periods=4, name="ts"),
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {
                "a": [10, 20, 30, 40, 50],
                "b": ["a", "b", "c", "d", "e"],
                "c": ["A", "D", "A", "B", "C"],
                "d": [10.1, 50.5, 30.3, 40.4, 70.7],
                "e": [100, 500, 600, 400, 800],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # MATCH: index + b + d + e match
                    "2024-01-02",  # NOT_MATCH: index + b match, but d + e differ
                    "2024-01-03",  # NOT_MATCH: index + b + d match, e differs
                    "2024-01-05",  # NOT_MATCH: new index, b+d+e match
                    "2024-01-06",  # NOT_MATCH: new index, new b, new d, new e
                ],
                name="ts",
            ),
        )

        run_merge(
            lib,
            source_format,
            "sym",
            source,
            on=["b", "d", "e"],
            strategy=MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
        )
        expected = pd.concat([target, source.tail(len(source) - 1)]).sort_index()
        received = lib.read("sym").data
        assert_frame_equal(received, expected)

    def test_does_not_throw_when_target_row_is_matched_more_than_once_when_matched_is_do_nothing(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [1, 2, 40], "b": [1.0, 2.0, 40.0]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),  # Matches first row of target
                    pd.Timestamp("2024-01-01"),  # Also matches first row of target
                    pd.Timestamp("2024-01-02 00:00:01"),
                ],
                name="ts",
            ),
        )

        run_merge(lib, source_format, "sym", source, strategy=MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT))
        expected = pd.DataFrame(
            {
                "a": [
                    1,
                    2,
                    40,
                    3,
                ],
                "b": [1.0, 2.0, 40.0, 3.0],
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-02 00:00:01"),
                    pd.Timestamp("2024-01-03"),
                ],
                name="ts",
            ),
        )
        received = lib.read("sym").data
        assert_frame_equal(received, expected)

    def test_target_is_empty(self, request, lmdb_library_static_dynamic, source_format):
        if source_format != SourceFormat.PANDAS:
            request.applymarker(ARROW_SOURCE_INTO_EMPTY_PANDAS_TARGET_XFAIL)
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": np.array([], dtype=np.int64)}, index=pd.DatetimeIndex([]))
        write_vit = lib.write("sym", target, metadata={"meta": "data"})
        assert write_vit.version == 0
        source = pd.DataFrame({"a": np.array([1, 2], dtype=np.int64)}, index=pd.date_range("2024-01-01", periods=2))
        merge_vit = run_merge(
            lib,
            source_format,
            "sym",
            source,
            strategy=MergeStrategy("do_nothing", "insert"),
            metadata={"new_meta": "new_data"},
        )
        assert merge_vit.version == 1
        expected = source
        read_vit = lib.read("sym")
        assert read_vit.metadata == {"new_meta": "new_data"}
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, expected)

    def test_insert_within_single_segment(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [100, 200, 300, 400], "b": [100.0, 200.0, 300.0, 400.0]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(2),
                    pd.Timestamp(2),
                    pd.Timestamp(6),
                    pd.Timestamp(9),
                ],
                name="ts",
            ),
        )
        run_merge(lib, source_format, "sym", source, self.strategy)
        expected = pd.concat([target, source]).sort_index()
        assert_frame_equal(lib.read("sym").data, expected)

    @pytest.mark.parametrize(
        "source,expected",
        [
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 1, 100], "b": [100.0, 200.0, 300.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
                ),
                pd.DataFrame(
                    {"a": [0, 1, 2, 3, 4, 5, 100, 6], "b": [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 300.0, 6.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_first_equal_run_Insert_in_second_equal_run.",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 100, 3], "b": [100.0, 200.0, 300.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
                ),
                pd.DataFrame(
                    {"a": [0, 1, 100, 2, 3, 4, 5, 6], "b": [0.0, 1.0, 200, 2.0, 3.0, 4.0, 5.0, 6.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_in_second_equal_run_Insert_in_first.",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 100, 1, 2, 5, 200, 4, 3], "b": [100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                        ],
                        name="ts",
                    ),
                ),
                pd.DataFrame(
                    {
                        "a": [0, 1, 100, 2, 3, 4, 5, 200, 6],
                        "b": [0.0, 1.0, 200.0, 2.0, 3.0, 4.0, 5.0, 600.0, 6.0],
                    },
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_in_both_equal_index_runs_and_insert_in_both.",
            ),
        ],
    )
    def test_within_single_segment_match_on_column(self, lmdb_library_static_dynamic, source, expected, source_format):
        lib = lmdb_library_static_dynamic
        index = pd.DatetimeIndex(
            [
                pd.Timestamp(0),
                pd.Timestamp(0),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(6),
            ],
            name="ts",
        )
        target = pd.DataFrame({"a": range(len(index)), "b": np.linspace(0, len(index) - 1, len(index))}, index=index)
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, self.strategy, on=["a"])
        assert_frame_equal(lib.read("sym").data, expected)

    @pytest.mark.parametrize(
        "source",
        [
            pd.DataFrame({"a": [10], "b": [10.0]}, index=pd.DatetimeIndex([pd.Timestamp(0)], name="ts")),
            pd.DataFrame({"a": [10], "b": [10.0]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts")),
            pd.DataFrame({"a": [10], "b": [10.0]}, index=pd.DatetimeIndex([pd.Timestamp(10)], name="ts")),
            pd.DataFrame(
                {"a": [10, 20], "b": [10.0, 20.0]},
                index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
            ),
            pd.DataFrame(
                {"a": [10, 20], "b": [10.0, 20.0]},
                index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(10)], name="ts"),
            ),
            pd.DataFrame(
                {"a": [10, 20], "b": [10.0, 20.0]},
                index=pd.DatetimeIndex([pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
            ),
            pd.DataFrame(
                {"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]},
                index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
            ),
        ],
    )
    def test_within_single_segment_matched_rows_stay_the_same(self, lmdb_library_static_dynamic, source, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
        )
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, self.strategy)
        assert_frame_equal(lib.read("sym").data, target)

    @pytest.mark.parametrize(
        "source",
        [
            pytest.param(
                pd.DataFrame(
                    {"a": [10], "b": [20.0], "c": [True]}, index=pd.DatetimeIndex([pd.Timestamp(2)], name="ts")
                ),
                id="Insert_single_row_in_first_segment",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [10], "b": [20.0], "c": [True]}, index=pd.DatetimeIndex([pd.Timestamp(21)], name="ts")
                ),
                id="Insert_single_row_in_second_segment",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [10, 100], "b": [20.0, 200.0], "c": [False, True]},
                    index=pd.DatetimeIndex([pd.Timestamp(6), pd.Timestamp(26)], name="ts"),
                ),
                id="Insert_single_value_in_both_segments",
            ),
            pytest.param(
                pd.DataFrame(
                    {
                        "a": [10, 20, 30, 40, 50, 1000, 2000],
                        "b": [60.0, 70.0, 80.0, 90.0, 100.0, 3000, 4000],
                        "c": [True, False, False, True, True, True, False],
                    },
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(1),
                            pd.Timestamp(2),
                            pd.Timestamp(3),
                            pd.Timestamp(7),
                            pd.Timestamp(9),
                            pd.Timestamp(21),
                            pd.Timestamp(26),
                        ],
                        name="ts",
                    ),
                ),
                id="Insert_multiple_values_in_both_segments",
            ),
        ],
    )
    def test_within_two_segments(self, lmdb_library_static_dynamic, source, source_format):
        lib = lmdb_library_static_dynamic
        seg0 = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": [True, False, True]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
        )
        lib.write("sym", seg0)
        seg1 = pd.DataFrame(
            {"a": [4, 5, 6], "b": [4.0, 5.0, 6.0], "c": [False, True, False]},
            index=pd.DatetimeIndex([pd.Timestamp(20), pd.Timestamp(25), pd.Timestamp(30)], name="ts"),
        )
        lib.append("sym", seg1)
        expected = pd.concat([seg0, seg1, source]).sort_index()
        run_merge(lib, source_format, "sym", source, self.strategy)
        assert_frame_equal(lib.read("sym").data, expected)

    @dynamic_schema_param
    @pytest.mark.parametrize(
        "target",
        [
            [pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts"))],
            [
                pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts")),
                pd.DataFrame({"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp(10)], name="ts")),
            ],
        ],
    )
    def test_insert_before_first_segment_start(self, in_memory_store_factory, dynamic_schema, target, source_format):
        lib = in_memory_store_factory(dynamic_schema=dynamic_schema)
        for tgt in target:
            lib.append("sym", tgt)
        source = pd.DataFrame(
            {"a": [100, 200, 300]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(1)], name="ts"),
        )
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, self.strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_INDEX") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_INDEX") == 1
        index_key = lib.read_index("sym")
        assert index_key.index[0] == source.index[0]
        assert index_key["end_index"][0] == pd.Timestamp(6)
        assert_frame_equal(lib.read("sym").data, pd.concat(target + [source]).sort_index())

    @dynamic_schema_param
    @pytest.mark.parametrize(
        "target",
        [
            [pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts"))],
            [
                pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts")),
                pd.DataFrame({"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp(10)], name="ts")),
            ],
        ],
    )
    def test_insert_after_last_segment_end(self, in_memory_store_factory, dynamic_schema, target, source_format):
        lib = in_memory_store_factory(dynamic_schema=dynamic_schema)
        for tgt in target:
            lib.append("sym", tgt)
        source = pd.DataFrame(
            {"a": [100, 200, 300]},
            index=pd.DatetimeIndex([pd.Timestamp(15), pd.Timestamp(15), pd.Timestamp(16)], name="ts"),
        )
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, self.strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_INDEX") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_INDEX") == 1
        index_key = lib.read_index("sym")
        assert index_key.index[-1] == target[-1].index[0]
        assert index_key["end_index"][-1] == pd.Timestamp(17)
        assert_frame_equal(lib.read("sym").data, pd.concat(target + [source]).sort_index())

    @pytest.mark.parametrize(
        "target",
        [
            [pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts"))],
            [
                pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts")),
                pd.DataFrame({"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp(10)], name="ts")),
            ],
        ],
    )
    def test_insert_before_first_segment_start_and_after_last_segment_end(
        self, lmdb_library_static_dynamic, target, source_format
    ):
        lib = lmdb_library_static_dynamic
        for tgt in target:
            lib.append("sym", tgt)
        source = pd.DataFrame(
            {"a": [100, 200, 300, 400, 500, 600]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(0),
                    pd.Timestamp(0),
                    pd.Timestamp(1),
                    pd.Timestamp(15),
                    pd.Timestamp(15),
                    pd.Timestamp(16),
                ],
                name="ts",
            ),
        )
        run_merge(lib, source_format, "sym", source, self.strategy)
        assert_frame_equal(lib.read("sym").data, pd.concat(target + [source]).sort_index())

    @dynamic_schema_param
    def test_insert_between_two_segments_appends_to_first(self, in_memory_store_factory, dynamic_schema, source_format):
        lib = in_memory_store_factory(dynamic_schema=dynamic_schema)
        seg0 = pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        lib.write("sym", seg0)
        seg1 = pd.DataFrame({"a": [3, 4]}, index=pd.DatetimeIndex([pd.Timestamp(10), pd.Timestamp(15)], name="ts"))
        lib.append("sym", seg1)
        source = pd.DataFrame({"a": [100, 200]}, index=pd.DatetimeIndex([pd.Timestamp(6), pd.Timestamp(7)], name="ts"))
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, self.strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 1
        assert query_stats_operation_count(stats, "Memory_GetObject", "TABLE_INDEX") == 1
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_INDEX") == 1
        assert_frame_equal(lib.read("sym").data, pd.concat([seg0, seg1, source]).sort_index())
        lt = lib.library_tool()
        segments = [lt.read_to_dataframe(key) for key in lt.dataframe_to_keys(lt.read_index("sym"), "sym")]
        segments[0].index.name = "ts"
        segments[1].index.name = "ts"
        assert_frame_equal(segments[0], pd.concat([seg0, source]).sort_index())
        assert_frame_equal(segments[1], seg1)


@source_format_param
class TestMergeTimeseriesUpdateAndInsert:
    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

    @pytest.mark.parametrize(
        "strategy",
        (None, MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT), MergeStrategy("update", "insert")),
    )
    def test_basic(self, lmdb_library_static_dynamic, strategy, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        write_vit = lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [-1, 20, -2], "b": [-1.1, 20.1, -3.1], "c": ["a", "c", "d"]},
            index=pd.DatetimeIndex(
                [pd.Timestamp("2024-01-01 15:00:00"), pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-02 01:00:00")],
                name="ts",
            ),
        )

        merge_vit = (
            run_merge(lib, source_format, "sym", source, strategy=strategy)
            if strategy
            else run_merge(lib, source_format, "sym", source)
        )
        assert merge_vit.version == 1
        assert merge_vit.symbol == write_vit.symbol
        assert merge_vit.metadata == write_vit.metadata
        assert merge_vit.library == write_vit.library
        assert merge_vit.host == write_vit.host
        assert merge_vit.data is None

        expected = pd.DataFrame(
            {"a": [1, -1, 20, -2, 3], "b": [1.0, -1.1, 20.1, -3.1, 3.0], "c": ["a", "a", "c", "d", "c"]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-01 15:00:00"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-02 01:00:00"),
                    pd.Timestamp("2024-01-03"),
                ],
                name="ts",
            ),
        )

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(read_vit, merge_vit)
        assert_frame_equal(read_vit.data, expected)

        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    @pytest.mark.parametrize(
        "source",
        (
            pd.DataFrame([], index=pd.DatetimeIndex([], name="ts")),
            pd.DataFrame({"a": []}, index=pd.DatetimeIndex([], name="ts")),
            pd.DataFrame({"a": [1]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")], name="ts")),
        ),
    )
    @pytest.mark.parametrize("upsert", (True, False))
    @pytest.mark.parametrize("strategy", (MergeStrategy("update", "insert"), MergeStrategy("do_nothing", "insert")))
    @pytest.mark.parametrize("metadata", (None, {"meta": "data"}))
    def test_target_symbol_does_not_exist(
        self, lmdb_library_static_dynamic, source, upsert, strategy, metadata, source_format
    ):
        # Model non-existing target after Library.update
        # There is an upsert parameter to control whether to create the index. If upsert=False exception is thrown.
        # Since we're doing a merge on non-existing data, I think it's logical to assume that nothing matches. No
        # updates are performed. The insert operation will insert the data into the newly created target symbol.
        lib = lmdb_library_static_dynamic

        if not upsert:
            with pytest.raises(StorageException):
                run_merge(lib, source_format, "sym", source, strategy=strategy, upsert=upsert, metadata=metadata)
            assert not lib.has_symbol("sym")
        else:
            merge_vit = run_merge(
                lib, source_format, "sym", source, strategy=strategy, upsert=upsert, metadata=metadata
            )
            assert merge_vit.version == 0
            assert merge_vit.metadata == metadata
            assert lib.list_symbols() == ["sym"]
            read_vit = lib.read("sym")
            assert_vit_equals_except_data(merge_vit, read_vit)
            assert_frame_equal(read_vit.data, source)

    def test_upsert_with_existing_symbol(self, lmdb_library_static_dynamic, source_format):
        # When the symbol exists upsert is irrelevant and a regular merge is performed.
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts"))
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [20, 40]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-04")], name="ts")
        )
        merge_vit = run_merge(lib, source_format, "sym", source, strategy=self.strategy, upsert=True)
        assert merge_vit.version == 1
        expected = pd.DataFrame(
            {"a": [1, 20, 3, 40]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-03"),
                    pd.Timestamp("2024-01-04"),
                ],
                name="ts",
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)

    def test_upsert_recreates_symbol_after_delete(self, lmdb_library_static_dynamic, source_format):
        # Recreating a deleted symbol continues the version counter and adds a symbol list key.
        lib = lmdb_library_static_dynamic
        lib.write("sym", pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts")))
        lib.delete("sym")
        lib_tool = lib._dev_tools.library_tool()
        assert not len(lib.list_symbols())
        num_symbol_list_keys = len(lib_tool.find_keys(KeyType.SYMBOL_LIST))
        source = pd.DataFrame({"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-05")], name="ts"))
        merge_vit = run_merge(lib, source_format, "sym", source, strategy=self.strategy, upsert=True)
        assert merge_vit.version == 1
        assert_frame_equal(lib.read("sym").data, source)
        assert len(lib_tool.find_keys(KeyType.SYMBOL_LIST)) == num_symbol_list_keys + 1
        assert lib.list_symbols() == ["sym"]

    def test_on_index_and_column(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["a", "b", "c"]},
            index=pd.date_range("2024-01-01", periods=3, name="ts"),
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {"a": [1, 2, 30, 40], "b": [10.0, 20.0, 30.0, 40.0], "c": ["A", "B", "A", "C"]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),  # Matches index and column
                    pd.Timestamp("2024-01-02 01:00:00"),  # Matches column, but not index
                    pd.Timestamp("2024-01-03"),  # Matches index, but not column
                    pd.Timestamp("2024-01-04"),  # Does not match either
                ],
                name="ts",
            ),
        )
        run_merge(lib, source_format, "sym", source, on=["a"])

        expected = pd.DataFrame(
            {"a": [1, 2, 2, 3, 30, 40], "b": [10.0, 2.0, 20.0, 3.0, 30.0, 40.0], "c": ["A", "b", "B", "c", "A", "C"]},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-02 01:00:00"),
                    pd.Timestamp("2024-01-03"),
                    pd.Timestamp("2024-01-03"),
                    pd.Timestamp("2024-01-04"),
                ],
                name="ts",
            ),
        )
        received = lib.read("sym").data

        assert_frame_equal(received, expected)

    def test_on_multiple_columns(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4],
                "b": ["a", "b", "c", "d"],
                "c": ["A", "B", "A", "C"],
                "d": [10.1, 20.2, 30.3, 40.4],
                "e": [100, 200, 300, 400],
            },
            index=pd.date_range("2024-01-01", periods=4, name="ts"),
        )
        lib.write("sym", target)

        source = pd.DataFrame(
            {
                "a": [10, 20, 30, 40, 50],
                "b": ["a", "b", "c", "d", "e"],
                "c": ["A", "D", "A", "B", "C"],
                "d": [10.1, 50.5, 30.3, 40.4, 70.7],
                "e": [100, 500, 600, 400, 800],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # index + b + d + e match (update)
                    "2024-01-02",  # index + b match, but d + e differ (insert)
                    "2024-01-03",  # index + b + d match, e differs (insert)
                    "2024-01-05",  # new index, b+d+e match (insert)
                    "2024-01-06",  # new index, new b, new d, new e (insert)
                ],
                name="ts",
            ),
        )

        run_merge(lib, source_format, "sym", source, on=["b", "d", "e"])
        expected = pd.DataFrame(
            {
                "a": [10, 2, 20, 3, 30, 4, 40, 50],
                "b": ["a", "b", "b", "c", "c", "d", "d", "e"],
                "c": ["A", "B", "D", "A", "A", "C", "B", "C"],
                "d": [10.1, 20.2, 50.5, 30.3, 30.3, 40.4, 40.4, 70.7],
                "e": [100, 200, 500, 300, 600, 400, 400, 800],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",  # Updated: matched on b="a", d=10.1, e=100
                    "2024-01-02",  # Original target row
                    "2024-01-02",  # Inserted: no match for b="b", d=50.5, e=500
                    "2024-01-03",  # Original target row
                    "2024-01-03",  # Inserted: no match for b="c", d=30.3, e=600
                    "2024-01-04",  # Original target row
                    "2024-01-05",  # Inserted: no match for b="d", d=40.4, e=400 (different index)
                    "2024-01-06",  # Inserted: completely new b="e", d=70.7, e=800
                ],
                name="ts",
            ),
        )
        received = lib.read("sym").data
        assert_frame_equal(received, expected)

    def test_target_is_empty(self, request, lmdb_library_static_dynamic, source_format):
        if source_format != SourceFormat.PANDAS:
            request.applymarker(ARROW_SOURCE_INTO_EMPTY_PANDAS_TARGET_XFAIL)
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame({"a": np.array([], dtype=np.int64)}, index=pd.DatetimeIndex([]))
        write_vit = lib.write("sym", target)
        source = pd.DataFrame({"a": np.array([1, 2], dtype=np.int64)}, index=pd.date_range("2024-01-01", periods=2))
        merge_vit = run_merge(lib, source_format, "sym", source)
        expected = source
        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, expected)

    @pytest.mark.parametrize(
        "source",
        [
            pytest.param(
                pd.DataFrame(
                    {"a": [10, 20], "b": [10.0, 20.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0)], name="ts"),
                ),
                id="No_unmatched",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(2)], name="ts"),
                ),
                id="Contains_unmatched",
            ),
        ],
    )
    def test_throws_when_target_row_is_matched_more_than_once(self, lmdb_library_static_dynamic, source, source_format):
        lib = lmdb_library_static_dynamic
        target = pd.DataFrame(
            {"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
        )
        lib.write("sym", target)
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy)

    @pytest.mark.parametrize(
        "source,expected",
        [
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 1, 100], "b": [100.0, 200.0, 300.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
                ),
                pd.DataFrame(
                    {"a": [0, 1, 2, 3, 4, 5, 100, 6], "b": [100.0, 200.0, 2.0, 3.0, 4.0, 5.0, 300.0, 6.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_first_equal_run_Insert_in_second_equal_run",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 100, 3], "b": [100.0, 200.0, 300.0]},
                    index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
                ),
                pd.DataFrame(
                    {"a": [0, 1, 100, 2, 3, 4, 5, 6], "b": [100.0, 1.0, 200, 2.0, 300.0, 4.0, 5.0, 6.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_in_second_equal_run_Insert_in_first",
            ),
            pytest.param(
                pd.DataFrame(
                    {"a": [0, 100, 1, 2, 5, 200, 4, 3], "b": [100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0]},
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                        ],
                        name="ts",
                    ),
                ),
                pd.DataFrame(
                    {
                        "a": [0, 1, 100, 2, 3, 4, 5, 200, 6],
                        "b": [100.0, 300.0, 200.0, 400.0, 800.0, 700.0, 500.0, 600.0, 6.0],
                    },
                    index=pd.DatetimeIndex(
                        [
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(0),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(5),
                            pd.Timestamp(6),
                        ],
                        name="ts",
                    ),
                ),
                id="Match_in_both_equal_index_runs_and_insert_in_both",
            ),
        ],
    )
    def test_within_single_segment_match_on_column(self, lmdb_library_static_dynamic, source, expected, source_format):
        lib = lmdb_library_static_dynamic
        index = pd.DatetimeIndex(
            [
                pd.Timestamp(0),
                pd.Timestamp(0),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(5),
                pd.Timestamp(6),
            ],
            name="ts",
        )
        target = pd.DataFrame({"a": range(len(index)), "b": np.linspace(0, len(index) - 1, len(index))}, index=index)
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, self.strategy, on=["a"])
        assert_frame_equal(lib.read("sym").data, expected)

    def test_insert_before_first_segment_start_and_update_first_value(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        lib.write(
            "sym", pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        )
        source = pd.DataFrame({"a": [10, 20]}, index=pd.DatetimeIndex([pd.Timestamp(-5), pd.Timestamp(0)], name="ts"))
        run_merge(lib, source_format, "sym", source, self.strategy)
        expected = pd.DataFrame(
            {"a": [10, 20, 2]}, index=pd.DatetimeIndex([pd.Timestamp(-5), pd.Timestamp(0), pd.Timestamp(5)], name="ts")
        )
        assert_frame_equal(lib.read("sym").data, expected)

    def test_insert_before_first_segment_start_and_update_first_value_on(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        lib.write(
            "sym", pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        )
        source = pd.DataFrame({"a": [10, 20]}, index=pd.DatetimeIndex([pd.Timestamp(-5), pd.Timestamp(0)], name="ts"))
        run_merge(lib, source_format, "sym", source, self.strategy, on=["a"])
        expected = pd.DataFrame(
            {"a": [10, 1, 20, 2]},
            index=pd.DatetimeIndex([pd.Timestamp(-5), pd.Timestamp(0), pd.Timestamp(0), pd.Timestamp(5)], name="ts"),
        )
        assert_frame_equal(lib.read("sym").data, expected)

    def test_insert_after_last_and_match_last(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        lib.write(
            "sym", pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        )
        source = pd.DataFrame({"a": [10, 20]}, index=pd.DatetimeIndex([pd.Timestamp(5), pd.Timestamp(10)], name="ts"))
        run_merge(lib, source_format, "sym", source, self.strategy)
        expected = pd.DataFrame(
            {"a": [1, 10, 20]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(10)], name="ts")
        )
        assert_frame_equal(lib.read("sym").data, expected)

    def test_insert_after_last_and_match_last_on(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        lib.write(
            "sym", pd.DataFrame({"a": [1, 2]}, index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5)], name="ts"))
        )
        source = pd.DataFrame({"a": [10, 20]}, index=pd.DatetimeIndex([pd.Timestamp(5), pd.Timestamp(10)], name="ts"))
        run_merge(lib, source_format, "sym", source, self.strategy, on=["a"])
        expected = pd.DataFrame(
            {"a": [1, 2, 10, 20]},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(5), pd.Timestamp(5), pd.Timestamp(10)], name="ts"),
        )
        assert_frame_equal(lib.read("sym").data, expected)


@dynamic_schema_param
@source_format_param
class TestMergeUpdateInsertIndexSpansMultipleSegments:
    """End-to-end translation of the C++ fixture ``MergeUpdateInsertIndexSpansMultipleSegments``
    (cpp/arcticdb/processing/test/test_merge_update.cpp): a single index value spans a segment boundary. The C++ tests
    assert on the internal processing-unit output; here we only check the final read result of an update+insert merge.
    The fixture's layout is reproduced with rows_per_segment=5 and columns_per_segment=1 (matching cols_per_segment=1).
    """

    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

    def _run(self, lmdb_library_factory, dynamic_schema, source_format, target, source, expected, on):
        lib = lmdb_library_factory(
            arcticdb.LibraryOptions(rows_per_segment=5, columns_per_segment=1, dynamic_schema=dynamic_schema)
        )
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)
        assert_frame_equal(lib.read("sym").data, expected)

    def test_last_index_value_same_as_next_segment_first_two_overlapping_segments(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        target = pd.DataFrame(
            {"a": np.arange(27, dtype=np.int64), "b": np.arange(27, dtype=np.int32)},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        8,
                        9,
                        9,
                        9,
                        9,
                        10,
                        11,
                        12,
                        13,
                        14,
                        15,
                        16,
                        17,
                        18,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                    ]
                ],
                name="ts",
            ),
        )
        source = pd.DataFrame(
            {"a": np.array([10, 8, 120], dtype=np.int64), "b": np.array([100, 200, 300], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in [9, 9, 9]], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        8,
                        9,
                        10,
                        11,
                        120,
                        12,
                        13,
                        14,
                        15,
                        16,
                        17,
                        18,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                        25,
                        26,
                    ],
                    dtype=np.int64,
                ),
                "b": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        200,
                        9,
                        100,
                        11,
                        300,
                        12,
                        13,
                        14,
                        15,
                        16,
                        17,
                        18,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                        25,
                        26,
                    ],
                    dtype=np.int32,
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        8,
                        9,
                        9,
                        9,
                        9,
                        9,
                        10,
                        11,
                        12,
                        13,
                        14,
                        15,
                        16,
                        17,
                        18,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                    ]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, target, source, expected, on=["a"])

    def test_last_index_value_same_as_next_segment_first_three_overlapping_segments(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        target = pd.DataFrame(
            {"a": np.arange(27, dtype=np.int64), "b": np.arange(27, dtype=np.int32)},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9, 9, 9, 9, 9, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19]
                ],
                name="ts",
            ),
        )
        source = pd.DataFrame(
            {
                "a": np.array([100, 10, 8, 120, 15, 17, 100], dtype=np.int64),
                "b": np.array([100, 200, 300, 400, 500, 600, 700], dtype=np.int32),
            },
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in [8, 9, 9, 9, 9, 10, 11]], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        100,
                        8,
                        9,
                        10,
                        11,
                        12,
                        13,
                        14,
                        15,
                        16,
                        120,
                        17,
                        18,
                        100,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                        25,
                        26,
                    ],
                    dtype=np.int64,
                ),
                "b": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        100,
                        300,
                        9,
                        200,
                        11,
                        12,
                        13,
                        14,
                        500,
                        16,
                        400,
                        600,
                        18,
                        700,
                        19,
                        20,
                        21,
                        22,
                        23,
                        24,
                        25,
                        26,
                    ],
                    dtype=np.int32,
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        8,
                        8,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        10,
                        11,
                        11,
                        12,
                        13,
                        14,
                        15,
                        16,
                        17,
                        18,
                        19,
                    ]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, target, source, expected, on=["a"])

    def test_two_groups_of_segments_with_matching_last_index_value(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        target = pd.DataFrame(
            {"a": np.arange(27, dtype=np.int64), "b": np.arange(27, dtype=np.int32)},
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9, 9, 9, 9, 9, 9, 10, 10, 10, 10, 10, 10, 11, 12, 13, 14]
                ],
                name="ts",
            ),
        )
        source = pd.DataFrame(
            {
                "a": np.array([100, 11, 16, 13, 100, 8, 200, 19, 100, 17, 20, 300, 400, 23, 500], dtype=np.int64),
                "b": np.array([i * 100 for i in range(15)], dtype=np.int32),
            },
            index=pd.DatetimeIndex(
                [pd.Timestamp(v) for v in [8, 9, 9, 9, 9, 9, 9, 10, 10, 10, 10, 10, 11, 11, 13]], name="ts"
            ),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        100,
                        8,
                        9,
                        10,
                        11,
                        12,
                        13,
                        14,
                        15,
                        16,
                        100,
                        200,
                        17,
                        18,
                        19,
                        20,
                        21,
                        22,
                        100,
                        300,
                        23,
                        400,
                        24,
                        25,
                        500,
                        26,
                    ],
                    dtype=np.int64,
                ),
                "b": np.array(
                    [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        0,
                        500,
                        9,
                        10,
                        100,
                        12,
                        300,
                        14,
                        15,
                        200,
                        400,
                        600,
                        900,
                        18,
                        700,
                        1000,
                        21,
                        22,
                        800,
                        1100,
                        1300,
                        1200,
                        24,
                        25,
                        1400,
                        26,
                    ],
                    dtype=np.int32,
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        8,
                        8,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        9,
                        10,
                        10,
                        10,
                        10,
                        10,
                        10,
                        10,
                        10,
                        11,
                        11,
                        12,
                        13,
                        13,
                        14,
                    ]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, target, source, expected, on=["a"])


@dynamic_schema_param
@source_format_param
class TestMergeUpdateInsertIndexSpansMultipleSegmentsChain:
    """End-to-end translation of the C++ fixture ``MergeUpdateInsertIndexSpansMultipleSegmentsChain``
    (cpp/arcticdb/processing/test/test_merge_update.cpp): the same index value chains across several segments. The C++
    tests assert on the internal processing-unit output; here we only check the final read result of an update+insert
    merge. The fixture's layout is reproduced with rows_per_segment=3 and columns_per_segment=1 (matching
    cols_per_segment=1). Shared target index [0,1,2,4,5,6,6,6,6,6,10,11,11,13,15,15,16,17,17,19,20], a=b=0..20.
    """

    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

    _CHAIN_INDEX = [0, 1, 2, 4, 5, 6, 6, 6, 6, 6, 10, 11, 11, 13, 15, 15, 16, 17, 17, 19, 20]

    def _chain_target(self):
        return pd.DataFrame(
            {"a": np.arange(21, dtype=np.int64), "b": np.arange(21, dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in self._CHAIN_INDEX], name="ts"),
        )

    def _run(self, lmdb_library_factory, dynamic_schema, source_format, source, expected, on):
        lib = lmdb_library_factory(
            arcticdb.LibraryOptions(rows_per_segment=3, columns_per_segment=1, dynamic_schema=dynamic_schema)
        )
        lib.write("sym", self._chain_target())
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)
        assert_frame_equal(lib.read("sym").data, expected)

    def test_source_in_row_slice_0(self, lmdb_library_factory, dynamic_schema, source_format):
        source = pd.DataFrame(
            {"a": np.array([0, 10], dtype=np.int64), "b": np.array([100, 200], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in [0, 2]], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [0, 1, 2, 10, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int64
                ),
                "b": np.array(
                    [100, 1, 2, 200, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int32
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [0, 1, 2, 2, 4, 5, 6, 6, 6, 6, 6, 10, 11, 11, 13, 15, 15, 16, 17, 17, 19, 20]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=["a"])

    def test_source_in_row_slice_1_value_is_not_in_multiple_segments(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        source = pd.DataFrame(
            {"a": np.array([4], dtype=np.int64), "b": np.array([100], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(5)], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.arange(21, dtype=np.int64),
                "b": np.array(
                    [0, 1, 2, 3, 100, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int32
                ),
            },
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in self._CHAIN_INDEX], name="ts"),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=["a"])

    def test_source_in_row_slice_1_value_is_in_multiple_segments(
        self, lmdb_library_factory, dynamic_schema, source_format
    ):
        source = pd.DataFrame(
            {"a": np.array([9, 5, 6, 100], dtype=np.int64), "b": np.array([100, 200, 300, 400], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(v) for v in [6, 6, 6, 6]], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 100, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int64
                ),
                "b": np.array(
                    [0, 1, 2, 3, 4, 200, 300, 7, 8, 100, 400, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20],
                    dtype=np.int32,
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [0, 1, 2, 4, 5, 6, 6, 6, 6, 6, 6, 10, 11, 11, 13, 15, 15, 16, 17, 17, 19, 20]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=["a"])

    def test_source_in_row_slice_3(self, lmdb_library_factory, dynamic_schema, source_format):
        source = pd.DataFrame(
            {"a": np.array([100], dtype=np.int64), "b": np.array([100], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(11)], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 100, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int64
                ),
                "b": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 100, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int32
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [0, 1, 2, 4, 5, 6, 6, 6, 6, 6, 10, 11, 11, 11, 13, 15, 15, 16, 17, 17, 19, 20]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=["a"])

    def test_source_in_row_slice_5(self, lmdb_library_factory, dynamic_schema, source_format):
        source = pd.DataFrame(
            {"a": np.array([100], dtype=np.int64), "b": np.array([100], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(15)], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 100, 16, 17, 18, 19, 20], dtype=np.int64
                ),
                "b": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 100, 16, 17, 18, 19, 20], dtype=np.int32
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [0, 1, 2, 4, 5, 6, 6, 6, 6, 6, 10, 11, 11, 13, 15, 15, 15, 16, 17, 17, 19, 20]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=["a"])

    def test_insert_in_row_slice_3_without_column_matching(self, lmdb_library_factory, dynamic_schema, source_format):
        # on=None matches on the index only; index 7 is absent from the target so the row is inserted.
        source = pd.DataFrame(
            {"a": np.array([100], dtype=np.int64), "b": np.array([100], dtype=np.int32)},
            index=pd.DatetimeIndex([pd.Timestamp(7)], name="ts"),
        )
        expected = pd.DataFrame(
            {
                "a": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 100, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int64
                ),
                "b": np.array(
                    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 100, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20], dtype=np.int32
                ),
            },
            index=pd.DatetimeIndex(
                [
                    pd.Timestamp(v)
                    for v in [0, 1, 2, 4, 5, 6, 6, 6, 6, 6, 7, 10, 11, 11, 13, 15, 15, 16, 17, 17, 19, 20]
                ],
                name="ts",
            ),
        )
        self._run(lmdb_library_factory, dynamic_schema, source_format, source, expected, on=None)


# Merge with dynamic schema supports only datetime indexed data
@source_format_param
@pytest.mark.parametrize(
    "strategy",
    (
        MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING),
        MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
        MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT),
    ),
)
class TestMergeRowrangeCommon:
    def test_merge_matched_update_with_metadata(self, lmdb_library, strategy, source_format):
        lib = lmdb_library

        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        write_vit = lib.write("sym", target)

        source = pd.DataFrame({"a": [1, 20, 3], "b": [1.0, 20.0, 3.0]})

        metadata = {"meta": "data"}

        merge_vit = run_merge(lib, source_format, "sym", source, metadata=metadata, strategy=strategy, on=["a"])
        assert merge_vit.version == 1
        assert merge_vit.symbol == write_vit.symbol
        assert merge_vit.metadata == metadata
        assert merge_vit.library == write_vit.library
        assert merge_vit.host == write_vit.host
        assert merge_vit.data is None

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)

        lt = lib._dev_tools.library_tool()
        # +1 for the never-pruned v0 key, +1 per write path exercised (UPDATE rewrites in place, INSERT appends).
        expected_data_keys = (
            3 if strategy.not_matched_by_target == MergeAction.INSERT and strategy.matched == MergeAction.UPDATE else 2
        )
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == expected_data_keys
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    @pytest.mark.parametrize("metadata", ({"meta": "data"}, None))
    def test_merge_writes_new_version_with_empty_source(self, lmdb_library, metadata, strategy, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        lib.write("sym", target)
        merge_vit = run_merge(lib, source_format, "sym", pd.DataFrame(), metadata=metadata, strategy=strategy, on=["a"])
        assert merge_vit.metadata is None if metadata is None else merge_vit.metadata == metadata
        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 1
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

        read_vit = lib.read("sym")
        assert read_vit.version == 1
        assert read_vit.metadata is None if metadata is None else read_vit.metadata == metadata
        assert_frame_equal(read_vit.data, target)

    @pytest.mark.parametrize(
        "source",
        [
            # "a" has different type
            pd.DataFrame({"a": np.array([1, 2, 3], dtype=np.int8), "b": [1.0, 2.0, 3.0]}),
            # "a" is missing, replaced by "c"
            pd.DataFrame({"c": np.array([1, 2, 3], dtype=np.int8), "b": [1.0, 2.0, 3.0]}),
            # "a" is missing
            pd.DataFrame({"b": [1.0, 2.0, 3.0]}),
        ],
    )
    def test_static_schema_merge_throws_when_schemas_differ(self, lmdb_library, strategy, source, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        lib.write("sym", target)
        with pytest.raises(SchemaException):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["b"])

    def test_requires_on_column_none(self, lmdb_library, strategy, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0]})
        lib.write("sym", target)
        source = pd.DataFrame({"a": [1], "b": [10.0]})
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=None)

    def test_requires_on_column_empty_list(self, lmdb_library, strategy, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0]})
        lib.write("sym", target)
        source = pd.DataFrame({"a": [1], "b": [10.0]})
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=[])

    def test_on_nonexistent_column_raises(self, lmdb_library, strategy, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0]})
        lib.write("sym", target)
        source = pd.DataFrame({"a": [1], "b": [10.0]})
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["nonexistent"])


# Merge with dynamic schema supports only datetime indexed data
@source_format_param
class TestMergeRowrangeUpdate:
    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)

    def test_basic(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["x", "y", "z"]})
        source = pd.DataFrame({"a": [1, 99, 3], "b": [10.0, 20.0, 30.0], "c": ["X", "Y", "Z"]})
        # a=1 matches row 0, a=99 no match, a=3 matches row 2
        expected = pd.DataFrame({"a": [1, 2, 3], "b": [10.0, 2.0, 30.0], "c": ["X", "y", "Z"]})
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_no_matches(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]})
        # No a values match → no updates
        expected = target.copy()
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_all_rows_match(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [3, 1, 2], "b": [30.0, 10.0, 20.0]})
        # All a values match: 1→10.0, 2→20.0, 3→30.0
        expected = pd.DataFrame({"a": [1, 2, 3], "b": [10.0, 20.0, 30.0]})
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    @pytest.mark.parametrize(
        "target, source, expected",
        [
            (
                pd.DataFrame({"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"], "c": [10.0, 20.0, 30.0, 40.0]}),
                pd.DataFrame({"a": [1, 2, 99, 4], "b": ["x", "wrong", "z", "w"], "c": [99.0, 99.0, 99.0, 99.0]}),
                # (a=1,b="x") and (a=4,b="w") match; (a=2,b="wrong") and (a=99,b="z") don't
                pd.DataFrame({"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"], "c": [99.0, 20.0, 30.0, 99.0]}),
            ),
            (
                pd.DataFrame({"a": [1, 1, 2, 2], "b": ["x", "y", "x", "y"], "c": [10.0, 20.0, 30.0, 40.0]}),
                pd.DataFrame({"a": [1, 2, 1, 2], "b": ["x", "x", "y", "y"], "c": [99.0, 99.0, 99.0, 99.0]}),
                # All four (a,b) combos match → all rows updated
                pd.DataFrame({"a": [1, 1, 2, 2], "b": ["x", "y", "x", "y"], "c": [99.0, 99.0, 99.0, 99.0]}),
            ),
        ],
    )
    def test_multiple_on_columns(self, lmdb_library, target, source, expected, source_format):
        lib = lmdb_library
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a", "b"])

    def test_one_source_row_matches_multiple_target_rows(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 1, 2], "b": [10.0, 20.0, 30.0]})
        source = pd.DataFrame({"a": [1], "b": [99.0]})
        # a=1 matches rows 0 and 1
        expected = pd.DataFrame({"a": [1, 1, 2], "b": [99.0, 99.0, 30.0]})
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    @pytest.mark.parametrize(
        "slicing_policy",
        [{"rows_per_segment": 2}, {"columns_per_segment": 2}, {"rows_per_segment": 2, "columns_per_segment": 2}],
    )
    def test_row_and_column_slicing(self, lmdb_library_factory, slicing_policy, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(**slicing_policy))
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5],
                "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                "c": [True, False, True, False, True],
                "d": ["a", "b", "c", "d", "e"],
            }
        )
        source = pd.DataFrame(
            {
                "a": [3, 5],
                "b": [30.1, 50.1],
                "c": [False, False],
                "d": ["C", "E"],
            }
        )
        # a=3 matches row 2, a=5 matches row 4
        expected = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5],
                "b": [1.0, 2.0, 30.1, 4.0, 50.1],
                "c": [True, False, False, False, False],
                "d": ["a", "b", "C", "d", "E"],
            }
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_all_columns_in_on(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [1, 2, 3], "b": [99.0, 99.0, 99.0]})
        # When all columns are in on, b values differ → no matches
        expected = target.copy()
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["a", "b"])

    @pytest.mark.xfail(
        reason="In pandas 2 empty data frame is written it's index is datetime by default. The current implementation"
        "checks the for schema matching before starting to read the data. At this point we don't know if the"
        "target is empty, so it's not easy to do an early return. Ideally the empty index should be used"
    )
    @pytest.mark.parametrize("merge_metadata", (None, "meta"))
    def test_target_is_empty(self, lmdb_library, merge_metadata, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": np.array([], dtype=np.int64)})
        lib.write("sym", target)
        source = pd.DataFrame({"a": np.array([1, 2], dtype=np.int64)})
        merge_vit = run_merge(
            lib, source_format, "sym", source, strategy=self.strategy, metadata=merge_metadata, on=["a"]
        )
        expected = target
        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, expected)

    def test_target_symbol_does_not_exist(self, lmdb_library, source_format):
        lib = lmdb_library
        source = pd.DataFrame({"a": [1], "b": [10.0]})
        with pytest.raises(StorageException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])

    # The row slice is not re-emitted when unchanged, so no second data key is written regardless of dedup.
    @pytest.mark.parametrize("dedup, expected_data_keys", [(False, 1), (True, 1)])
    def test_writes_new_version_even_if_nothing_is_changed(
        self, lmdb_library_factory, dedup, expected_data_keys, source_format
    ):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(dedup=dedup))
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        lib.write("sym", target)
        source = pd.DataFrame({"a": [10, 20], "b": [10.0, 20.0]})
        merge_vit = run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        assert merge_vit.version == 1

        read_vit = lib.read("sym")
        assert_vit_equals_except_data(merge_vit, read_vit)
        assert_frame_equal(read_vit.data, target)

        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == expected_data_keys
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_INDEX, "sym")) == 2
        assert len(lt.find_keys_for_symbol(KeyType.VERSION, "sym")) == 2

    @pytest.mark.parametrize(
        "slicing_policy",
        [
            {"columns_per_segment": 2},
            {"rows_per_segment": 2, "columns_per_segment": 2},
        ],
    )
    @pytest.mark.parametrize(
        "on, expected",
        [
            (
                ["a"],
                # a=1,3,4,5 match; a=99 no match
                pd.DataFrame(
                    {
                        "a": [1, 2, 3, 4, 5],
                        "b": [10.0, 2.0, 30.0, 40.0, 50.0],
                        "c": ["X", "y", "Z", "W", "V"],
                        "d": [100, 20, 300, 400, 500],
                    }
                ),
            ),
            (
                ["d"],
                # Source d=[100,200,300,400,500] vs target d=[10,20,30,40,50] → no matches
                pd.DataFrame(
                    {
                        "a": [1, 2, 3, 4, 5],
                        "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                        "c": ["x", "y", "z", "w", "v"],
                        "d": [10, 20, 30, 40, 50],
                    }
                ),
            ),
            (
                ["a", "d"],
                # must match on both, source d values don't match target d → no matches
                pd.DataFrame(
                    {
                        "a": [1, 2, 3, 4, 5],
                        "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                        "c": ["x", "y", "z", "w", "v"],
                        "d": [10, 20, 30, 40, 50],
                    }
                ),
            ),
        ],
    )
    def test_on_column_with_column_slicing(self, lmdb_library_factory, slicing_policy, on, expected, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(**slicing_policy))
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5],
                "b": [1.0, 2.0, 3.0, 4.0, 5.0],
                "c": ["x", "y", "z", "w", "v"],
                "d": [10, 20, 30, 40, 50],
            }
        )
        source = pd.DataFrame(
            {
                "a": [1, 99, 3, 4, 5],
                "b": [10.0, 20.0, 30.0, 40.0, 50.0],
                "c": ["X", "Y", "Z", "W", "V"],
                "d": [100, 200, 300, 400, 500],
            }
        )
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=on)

    def test_throws_when_multiple_source_rows_match_same_target_row(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [2, 2], "b": [10.0, 20.0]})
        lib.write("sym", target)
        with pytest.raises(UserInputException, match="Multiple source rows match the same target row"):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])

    def test_on_column_named_same_as_index(self, lmdb_library, source_format):
        """Row-range index name is protobuf-only and does not collide with data columns.
        on=["col"] should match the data column and work without error."""
        lib = lmdb_library
        target = pd.DataFrame({"col": [1, 2, 3], "val": [10.0, 20.0, 30.0]})
        target.index.name = "col"
        source = pd.DataFrame({"col": [2], "val": [99.0]})
        source.index.name = "col"
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["col"])
        result = lib.read("sym").data
        expected = pd.DataFrame({"col": [1, 2, 3], "val": [10.0, 99.0, 30.0]})
        expected.index.name = "col"
        assert_frame_equal(result, expected)

    @pytest.mark.parametrize(
        "index_name",
        ["col", None],
        ids=["row_range_index_name_same_as_duplicated_column_name", "row_range_index_does_not_have_a_name"],
    )
    def test_on_duplicate_data_columns_raises(self, lmdb_library, index_name, source_format):
        """Two data columns with the same name: on=["col"] is ambiguous → UserInputException."""
        if source_format != SourceFormat.PANDAS:
            pytest.skip("pyarrow Table cannot have duplicate column names")
        lib = lmdb_library
        target = pd.DataFrame(
            np.array([[1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [7.0, 8.0, 9.0]]),
            columns=["col", "col", "other"],
        )
        source = pd.DataFrame(np.array([[10.0, 20.0, 30.0]]), columns=["col", "col", "other"])
        if index_name:
            target.index.name = index_name
            source.index.name = index_name
        lib.write("sym", target)
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["col"])

    @pytest.mark.parametrize("on", ([None], ["a", None]))
    def test_match_on_column_named_none(self, lmdb_library, on, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], None: [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [10, 20, 30], None: [10.0, 20.0, 30.0]})
        lib.write("sym", target)
        with pytest.raises(TypeError):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)

    def test_row_range_index_name_is_not_an_actual_column(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.RangeIndex(start=0, stop=3))
        target.index.name = "my_index"
        source = pd.DataFrame({"a": [10, 20, 30], "b": [10.0, 20.0, 30.0]}, index=pd.RangeIndex(start=0, stop=3))
        source.index.name = "my_index"
        lib.write("sym", target)
        with pytest.raises(UserInputException) as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["my_index"])
        assert "E_COLUMN_NOT_FOUND" in str(exc_info.value)
        assert "my_index" in str(exc_info.value)

    def test_row_range_index_name_does_not_count_as_duplicate(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"my_index": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=pd.RangeIndex(start=0, stop=3))
        target.index.name = "my_index"
        source = pd.DataFrame({"my_index": [1, 20, 30], "b": [10.0, 20.0, 30.0]}, index=pd.RangeIndex(start=0, stop=3))
        source.index.name = "my_index"
        lib.write("sym", target)
        expected = pd.DataFrame({"my_index": [1, 2, 3], "b": [10.0, 2.0, 3.0]}, index=pd.RangeIndex(start=0, stop=3))
        expected.index.name = "my_index"
        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["my_index"])


# Merge with dynamic schema supports only datetime indexed data
@source_format_param
class TestMergeRowrangeInsert:
    """Row count indexed merge with strategy do_nothing/insert: unmatched source rows are appended to the target in
    source order; matched source rows are left untouched (no in-place rewrite)."""

    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT)

    def test_basic_append_unmatched(self, in_memory_store_factory, source_format):
        lib = in_memory_store_factory()
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        # a=1 matches (do_nothing leaves it untouched), a=99 and a=100 are unmatched and appended in source order.
        source = pd.DataFrame({"a": [1, 99, 100], "b": [10.0, 99.0, 100.0]})
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        stats = qs.get_query_stats()
        # a single-column-slice target's unmatched rows are appended as exactly one new data segment.
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 1
        expected = pd.DataFrame({"a": [1, 2, 3, 99, 100], "b": [1.0, 2.0, 3.0, 99.0, 100.0]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_none_matched_appends_all(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [10, 20], "b": [10.0, 20.0]})
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 2, 3, 10, 20], "b": [1.0, 2.0, 3.0, 10.0, 20.0]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_all_matched_writes_no_new_data_keys(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [3, 1, 2], "b": [30.0, 10.0, 20.0]})
        lib.write("sym", target)
        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 1
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        # do_nothing on matched means no row slice is rewritten, and every source row matched means nothing is
        # inserted, so no new data key is created.
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 1
        assert_frame_equal(lib.read("sym").data, target)

    def test_match_in_one_row_slice_only_suppresses_insert(self, lmdb_library_factory, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2))
        target = pd.DataFrame({"a": [1, 2, 3, 4], "b": [1.0, 2.0, 3.0, 4.0]})  # row slices [0,2) and [2,4)
        # a=3 lives in the second row slice, so only that slice's processing unit matches it. The matched bitsets are
        # ORed across all units, so a=3 must NOT be inserted even though the first slice's unit did not match it.
        source = pd.DataFrame({"a": [3, 5], "b": [30.0, 50.0]})
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 2, 3, 4, 5], "b": [1.0, 2.0, 3.0, 4.0, 50.0]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_duplicate_unmatched_source_rows_both_inserted(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1], "b": [1.0]})
        source = pd.DataFrame({"a": [7, 7], "b": [70.0, 71.0]})
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 7, 7], "b": [1.0, 70.0, 71.0]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_string_columns_inserted(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2], "s": ["x", "y"]})
        # Non-ASCII string exercises the GIL/string-pool path of the row range insert.
        source = pd.DataFrame({"a": [1, 3, 4], "s": ["x", "café", None]})
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 2, 3, 4], "s": ["x", "y", "café", None]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_column_sliced_insert(self, lmdb_library_factory, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(columns_per_segment=2))
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0], "c": [10, 20]})  # column slices [a, b] and [c]
        source = pd.DataFrame({"a": [1, 3], "b": [1.0, 30.0], "c": [10, 300]})
        lib.write("sym", target)
        lt = lib._dev_tools.library_tool()
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2  # 1 row slice x 2 column slices
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 30.0], "c": [10, 20, 300]})
        assert_frame_equal(lib.read("sym").data, expected)
        # One insert segment is appended per column slice; do_nothing leaves the matched rows untouched.
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 4


# Merge with dynamic schema supports only datetime indexed data
@source_format_param
class TestMergeRowrangeUpdateAndInsert:
    """Row count indexed merge with strategy update/insert: matched source rows update the target in place and
    unmatched source rows are appended in source order."""

    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

    def test_update_matched_and_append_unmatched(self, in_memory_store_factory, source_format):
        lib = in_memory_store_factory(dynamic_strings=True)
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["x", "y", "z"]})
        source = pd.DataFrame({"a": [1, 99, 3, 100], "b": [10.0, 99.0, 30.0, 100.0], "c": ["X", "N", "Z", "M"]})
        # a=1 updates row 0, a=3 updates row 2; a=99 and a=100 are unmatched and appended in source order.
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        stats = qs.get_query_stats()
        # update one segment in place and append one segment for insertion
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame(
            {
                "a": [1, 2, 3, 99, 100],
                "b": [10.0, 2.0, 30.0, 99.0, 100.0],
                "c": ["X", "y", "Z", "N", "M"],
            }
        )
        assert_frame_equal(lib.read("sym").data, expected)

    def test_only_matches_no_insert_segment(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        source = pd.DataFrame({"a": [1, 2], "b": [10.0, 20.0]})
        lib.write("sym", target)
        lt = lib._dev_tools.library_tool()
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])
        expected = pd.DataFrame({"a": [1, 2, 3], "b": [10.0, 20.0, 3.0]})
        assert_frame_equal(lib.read("sym").data, expected)
        # The update rewrites the single row slice (one new data key); nothing is inserted.
        assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2

    def test_multiple_on_columns(self, lmdb_library, source_format):
        lib = lmdb_library
        target = pd.DataFrame({"a": [1, 2], "b": ["x", "y"], "c": [1.0, 2.0]})
        source = pd.DataFrame({"a": [1, 3], "b": ["x", "q"], "c": [10.0, 30.0]})
        # (a=1, b="x") matches row 0 and updates c; (a=3, b="q") is unmatched and appended.
        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a", "b"])
        expected = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "q"], "c": [10.0, 2.0, 30.0]})
        assert_frame_equal(lib.read("sym").data, expected)

    def test_ambiguous_multi_match_raises(self, lmdb_library, source_format):
        lib = lmdb_library
        # Two source rows match the same target row on "a"; an update strategy cannot resolve which value wins.
        target = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0]})
        source = pd.DataFrame({"a": [1, 1], "b": [10.0, 11.0]})
        lib.write("sym", target)
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=["a"])


# Merge with dynamic schema supports only datetime indexed data
@source_format_param
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT), MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)],
    ids=["do_nothing_insert", "update_insert"],
)
class TestMergeInsertRowSlicingRowRange:
    def test_insert_splits_into_multiple_row_slices(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame({"a": [1, 2, 3, 4, 5, 6], "b": ["a", "b", "c", "d", "e", "f"]})
        source = pd.DataFrame(
            {
                "a": [1, 101, 102, 103, 104, 105, 106, 107, 108, 109],
                "b": ["Z", "A", "B", "C", "D", "E", "F", "G", "H", "I"],
            }
        )
        lib.write("sym", target)
        # With update the first segment is rewritten
        # Inserts slices unmatched rows and appends them at the back
        expected_data_key_writes = 4 if strategy.matched == MergeAction.UPDATE else 3
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == expected_data_key_writes
        if strategy.matched == MergeAction.UPDATE:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 4, 5, 6, 101, 102, 103, 104, 105, 106, 107, 108, 109],
                    "b": [
                        "Z",
                        "b",
                        "c",
                        "d",
                        "e",
                        "f",
                        "A",
                        "B",
                        "C",
                        "D",
                        "E",
                        "F",
                        "G",
                        "H",
                        "I",
                    ],
                }
            )
        else:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 4, 5, 6, 101, 102, 103, 104, 105, 106, 107, 108, 109],
                    "b": [
                        "a",
                        "b",
                        "c",
                        "d",
                        "e",
                        "f",
                        "A",
                        "B",
                        "C",
                        "D",
                        "E",
                        "F",
                        "G",
                        "H",
                        "I",
                    ],
                }
            )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @pytest.mark.parametrize(
        "num_unmatched, source_a, source_b, expected_a, expected_b, expected_num_segments, expected_data_key_writes",
        [
            (
                3,
                [100, 101, 102],
                ["A", "B", "C"],
                [1, 2, 100, 101, 102],
                ["a", "b", "A", "B", "C"],
                2,
                1,
            ),
            (
                4,
                [100, 101, 102, 103],
                ["A", "B", "C", "D"],
                [1, 2, 100, 101, 102, 103],
                ["a", "b", "A", "B", "C", "D"],
                2,
                1,
            ),
            (
                5,
                [100, 101, 102, 103, 104],
                ["A", "B", "C", "D", "E"],
                [1, 2, 100, 101, 102, 103, 104],
                ["a", "b", "A", "B", "C", "D", "E"],
                3,
                2,
            ),
        ],
        ids=["max_minus_one", "max", "max_plus_one"],
    )
    def test_insert_at_max_boundary(
        self,
        mem_library_factory,
        strategy,
        num_unmatched,
        source_a,
        source_b,
        expected_a,
        expected_b,
        expected_num_segments,
        expected_data_key_writes,
        source_format,
    ):
        """
        Rows per segment is 3. Using the formula for max allowed rows for reslicing
        max((4 * rows_per_segment) / 3, rows_per_segment + 1) the maximum allowed rows are 4. Test with row slice size
        around that value (one less, exactly the same and one more) to catch off-by-one errors
        """
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame({"a": [1, 2], "b": ["a", "b"]})
        source = pd.DataFrame({"a": source_a, "b": source_b})
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == expected_data_key_writes
        expected = pd.DataFrame({"a": expected_a, "b": expected_b})
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert len(index_df) == expected_num_segments
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    def test_alternating_matched_unmatched(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame(
            {"a": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9], "b": ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]}
        )
        source = pd.DataFrame(
            {
                "a": [1, 101, 3, 103, 5, 105, 7, 107, 9, 109],
                "b": ["Z", "A", "Y", "B", "X", "C", "W", "D", "V", "E"],
            }
        )
        lib.write("sym", target)
        # All four segments on disk are matched
        # Inserted data is sliced into two segments and apended
        expected_data_key_writes = 6 if strategy.matched == MergeAction.UPDATE else 2
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == expected_data_key_writes
        if strategy.matched == MergeAction.UPDATE:
            expected = pd.DataFrame(
                {
                    "a": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 101, 103, 105, 107, 109],
                    "b": [
                        "a",
                        "Z",
                        "c",
                        "Y",
                        "e",
                        "X",
                        "g",
                        "W",
                        "i",
                        "V",
                        "A",
                        "B",
                        "C",
                        "D",
                        "E",
                    ],
                }
            )
        else:
            expected = pd.DataFrame(
                {
                    "a": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 101, 103, 105, 107, 109],
                    "b": [
                        "a",
                        "b",
                        "c",
                        "d",
                        "e",
                        "f",
                        "g",
                        "h",
                        "i",
                        "j",
                        "A",
                        "B",
                        "C",
                        "D",
                        "E",
                    ],
                }
            )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    def test_all_source_rows_unmatched(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame({"a": [1, 2, 3, 4, 5, 6], "b": ["a", "b", "c", "d", "e", "f"]})
        source = pd.DataFrame({"a": [101, 102, 103, 104, 105, 106, 107], "b": ["A", "B", "C", "D", "E", "F", "G"]})
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5, 6, 101, 102, 103, 104, 105, 106, 107],
                "b": ["a", "b", "c", "d", "e", "f", "A", "B", "C", "D", "E", "F", "G"],
            }
        )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    def test_target_empty(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame({"a": np.array([], dtype=np.int64), "b": np.array([], dtype=np.float64)})
        source = pd.DataFrame({"a": [10, 20, 30, 40, 50], "b": [10.0, 20.0, 30.0, 40.0, 50.0]})
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame({"a": [10, 20, 30, 40, 50], "b": [10.0, 20.0, 30.0, 40.0, 50.0]})
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    def test_with_column_slicing(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, columns_per_segment=2))
        target = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5, 6],
                "b": ["a", "b", "c", "d", "e", "f"],
                "c": [10, 20, 30, 40, 50, 60],
                "d": ["aa", "bb", "cc", "dd", "ee", "ff"],
                "e": [100, 200, 300, 400, 500, 600],
                "f": ["aaa", "bbb", "ccc", "ddd", "eee", "fff"],
            }
        )
        source = pd.DataFrame(
            {
                "a": [3, 101, 102, 103, 104, 105],
                "b": ["Z", "A", "B", "C", "D", "E"],
                "c": [3000, 110, 120, 130, 140, 150],
                "d": ["ZZ", "AA", "BB", "CC", "DD", "EE"],
                "e": [30000, 1100, 1200, 1300, 1400, 1500],
                "f": ["ZZZ", "AAA", "BBB", "CCC", "DDD", "EEE"],
            }
        )
        lib.write("sym", target)
        expected_data_key_writes = 9 if strategy.matched == MergeAction.UPDATE else 6
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == expected_data_key_writes
        if strategy.matched == MergeAction.UPDATE:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 4, 5, 6, 101, 102, 103, 104, 105],
                    "b": ["a", "b", "Z", "d", "e", "f", "A", "B", "C", "D", "E"],
                    "c": [10, 20, 3000, 40, 50, 60, 110, 120, 130, 140, 150],
                    "d": ["aa", "bb", "ZZ", "dd", "ee", "ff", "AA", "BB", "CC", "DD", "EE"],
                    "e": [100, 200, 30000, 400, 500, 600, 1100, 1200, 1300, 1400, 1500],
                    "f": [
                        "aaa",
                        "bbb",
                        "ZZZ",
                        "ddd",
                        "eee",
                        "fff",
                        "AAA",
                        "BBB",
                        "CCC",
                        "DDD",
                        "EEE",
                    ],
                }
            )
        else:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 4, 5, 6, 101, 102, 103, 104, 105],
                    "b": ["a", "b", "c", "d", "e", "f", "A", "B", "C", "D", "E"],
                    "c": [10, 20, 30, 40, 50, 60, 110, 120, 130, 140, 150],
                    "d": ["aa", "bb", "cc", "dd", "ee", "ff", "AA", "BB", "CC", "DD", "EE"],
                    "e": [100, 200, 300, 400, 500, 600, 1100, 1200, 1300, 1400, 1500],
                    "f": ["aaa", "bbb", "ccc", "ddd", "eee", "fff", "AAA", "BBB", "CCC", "DDD", "EEE"],
                }
            )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    def test_duplicate_unmatched_on_values_across_slice_boundary(self, mem_library_factory, strategy, source_format):
        """Unmatched rows are inserted in order even when there are duplicates"""
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3))
        target = pd.DataFrame({"a": [1], "b": ["a"]})
        source = pd.DataFrame({"a": [7, 7, 7, 7, 7, 8], "b": ["A", "B", "C", "D", "E", "F"]})
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame({"a": [1, 7, 7, 7, 7, 7, 8], "b": ["a", "A", "B", "C", "D", "E", "F"]})
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)


@source_format_param
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT), MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)],
    ids=["do_nothing_insert", "update_insert"],
)
class TestMergeDatetimeInsertRowSlicing:
    @dynamic_schema_param
    def test_interleaved_insert_slices_touched_groups(
        self, mem_library_factory, dynamic_schema, strategy, source_format
    ):
        """
        When inserting values in a middle of the segment, the segment must be split.
        """
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"b": [1.0, 3.0, 5.0, 7.0, 9.0, 11.0], "s": ["a", "b", "c", "d", "e", "f"]},
            index=pd.DatetimeIndex(
                ["2024-01-01", "2024-01-03", "2024-01-05", "2024-01-07", "2024-01-09", "2024-01-11"], name="ts"
            ),
        )
        source = pd.DataFrame(
            {"b": [2.0, 6.0, 8.0, 10.0], "s": ["A", "B", "C", "D"]},
            index=pd.DatetimeIndex(["2024-01-02", "2024-01-06", "2024-01-08", "2024-01-10"], name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 4
        expected = pd.DataFrame(
            {
                "b": [1.0, 2.0, 3.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0],
                "s": ["a", "A", "b", "c", "B", "d", "C", "e", "D", "f"],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-05",
                    "2024-01-06",
                    "2024-01-07",
                    "2024-01-08",
                    "2024-01-09",
                    "2024-01-10",
                    "2024-01-11",
                ],
                name="ts",
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        # Each of the two touched row slices is resliced on its own. Reslicing the whole 10 row table at once would
        # give [3, 3, 4] instead.
        assert (index_df["end_row"] - index_df["start_row"]).tolist() == [2, 3, 2, 3]
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    @pytest.mark.parametrize(
        "target_index, target_b, target_s, expected_index, expected_b, expected_s, expected_num_segments",
        [
            (
                pd.date_range("2024-01-01", periods=6, name="ts"),
                [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
                ["a", "b", "c", "d", "e", "f"],
                pd.DatetimeIndex(
                    [
                        "2024-01-01",
                        "2024-01-02",
                        "2024-01-03",
                        "2024-01-04",
                        "2024-01-05",
                        "2024-01-06",
                        "2024-01-10",
                        "2024-01-11",
                        "2024-01-12",
                        "2024-01-13",
                        "2024-01-14",
                        "2024-01-15",
                        "2024-01-16",
                    ],
                    name="ts",
                ),
                [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0],
                ["a", "b", "c", "d", "e", "f", "A", "B", "C", "D", "E", "F", "G"],
                4,
            ),
            (
                pd.date_range("2024-01-01", periods=5, name="ts"),
                [1.0, 2.0, 3.0, 4.0, 5.0],
                ["a", "b", "c", "d", "e"],
                pd.DatetimeIndex(
                    [
                        "2024-01-01",
                        "2024-01-02",
                        "2024-01-03",
                        "2024-01-04",
                        "2024-01-05",
                        "2024-01-10",
                        "2024-01-11",
                        "2024-01-12",
                        "2024-01-13",
                        "2024-01-14",
                        "2024-01-15",
                        "2024-01-16",
                    ],
                    name="ts",
                ),
                [1.0, 2.0, 3.0, 4.0, 5.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0],
                ["a", "b", "c", "d", "e", "A", "B", "C", "D", "E", "F", "G"],
                4,
            ),
        ],
        ids=["full_last_segment", "partial_last_segment"],
    )
    def test_insert_after_last_timestamp_slices_tail(
        self,
        mem_library_factory,
        dynamic_schema,
        strategy,
        target_index,
        target_b,
        target_s,
        expected_index,
        expected_b,
        expected_s,
        expected_num_segments,
        source_format,
    ):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        target = pd.DataFrame({"b": target_b, "s": target_s}, index=target_index)
        source = pd.DataFrame(
            {"b": [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0], "s": ["A", "B", "C", "D", "E", "F", "G"]},
            index=pd.date_range("2024-01-10", periods=7, name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 3
        expected = pd.DataFrame({"b": expected_b, "s": expected_s}, index=expected_index)
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert len(index_df) == expected_num_segments
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    @pytest.mark.parametrize(
        "target_index, target_b, target_s, expected_index, expected_b, expected_s, expected_num_segments",
        [
            (
                pd.date_range("2024-01-10", periods=6, name="ts"),
                [10.0, 11.0, 12.0, 13.0, 14.0, 15.0],
                ["a", "b", "c", "d", "e", "f"],
                pd.DatetimeIndex(
                    [
                        "2024-01-01",
                        "2024-01-02",
                        "2024-01-03",
                        "2024-01-04",
                        "2024-01-05",
                        "2024-01-10",
                        "2024-01-11",
                        "2024-01-12",
                        "2024-01-13",
                        "2024-01-14",
                        "2024-01-15",
                    ],
                    name="ts",
                ),
                [1.0, 2.0, 3.0, 4.0, 5.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0],
                ["A", "B", "C", "D", "E", "a", "b", "c", "d", "e", "f"],
                3,
            ),
            (
                pd.DatetimeIndex(["2024-01-10", "2024-01-11"], name="ts"),
                [10.0, 11.0],
                ["a", "b"],
                pd.DatetimeIndex(
                    ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-10", "2024-01-11"],
                    name="ts",
                ),
                [1.0, 2.0, 3.0, 4.0, 5.0, 10.0, 11.0],
                ["A", "B", "C", "D", "E", "a", "b"],
                2,
            ),
        ],
        ids=["full_first_segment", "partial_first_segment"],
    )
    def test_insert_before_first_timestamp(
        self,
        mem_library_factory,
        dynamic_schema,
        strategy,
        target_index,
        target_b,
        target_s,
        expected_index,
        expected_b,
        expected_s,
        expected_num_segments,
        source_format,
    ):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        target = pd.DataFrame({"b": target_b, "s": target_s}, index=target_index)
        source = pd.DataFrame(
            {"b": [1.0, 2.0, 3.0, 4.0, 5.0], "s": ["A", "B", "C", "D", "E"]},
            index=pd.date_range("2024-01-01", periods=5, name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame({"b": expected_b, "s": expected_s}, index=expected_index)
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert len(index_df) == expected_num_segments
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    def test_index_value_spanning_two_slices(self, mem_library_factory, dynamic_schema, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"a": [1, 2, 3, 4, 5, 6], "b": ["a", "b", "c", "d", "e", "f"]},
            index=pd.DatetimeIndex(
                ["2024-01-01", "2024-01-02", "2024-01-02", "2024-01-02", "2024-01-03", "2024-01-04"], name="ts"
            ),
        )
        # on=["a"] means the Jan2 source rows are unmatched despite the equal timestamps.
        source = pd.DataFrame(
            {"a": [20, 21, 22, 50], "b": ["A", "B", "C", "D"]},
            index=pd.DatetimeIndex(["2024-01-02", "2024-01-02", "2024-01-02", "2024-01-05"], name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 3
        expected = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 20, 21, 22, 5, 6, 50],
                "b": ["a", "b", "c", "d", "A", "B", "C", "e", "f", "D"],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-02",
                    "2024-01-02",
                    "2024-01-02",
                    "2024-01-02",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                    "2024-01-05",
                ],
                name="ts",
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    @pytest.mark.parametrize("dedup", [True, False])
    def test_index_value_spanning_three_slices(
        self, mem_library_factory, dynamic_schema, strategy, dedup, source_format
    ):
        lib = mem_library_factory(
            arcticdb.LibraryOptions(rows_per_segment=3, dedup=dedup, dynamic_schema=dynamic_schema)
        )
        target = pd.DataFrame(
            {"a": [1, 2, 3, 4, 5, 6, 7, 8, 9], "b": ["a", "b", "c", "d", "e", "f", "g", "h", "i"]},
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-04",
                ],
                name="ts",
            ),
        )
        source = pd.DataFrame({"a": [999], "b": ["A"]}, index=pd.DatetimeIndex(["2024-01-03"], name="ts"))
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == (2 if dedup else 4)
        expected = pd.DataFrame(
            {
                "a": [1, 2, 3, 4, 5, 6, 7, 8, 999, 9],
                "b": ["a", "b", "c", "d", "e", "f", "g", "h", "A", "i"],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-03",
                    "2024-01-04",
                ],
                name="ts",
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert (index_df["end_row"] - index_df["start_row"]).tolist() == [3, 3, 3, 1]
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    def test_matched_update_inside_resliced_group(self, mem_library_factory, dynamic_schema, strategy, source_format):
        """Update happens in a row slice that is being resliced"""
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        target = pd.DataFrame(
            {"b": [1.0, 2.0, 5.0, 6.0, 7.0, 8.0], "s": ["a", "b", "c", "d", "e", "f"]},
            index=pd.DatetimeIndex(
                ["2024-01-01", "2024-01-02", "2024-01-05", "2024-01-06", "2024-01-07", "2024-01-08"], name="ts"
            ),
        )
        source = pd.DataFrame(
            {"b": [10.0, 1.25, 1.5], "s": ["Z", "A", "B"]},
            index=pd.DatetimeIndex(["2024-01-01", "2024-01-01 06:00:00", "2024-01-01 12:00:00"], name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected_index = pd.DatetimeIndex(
            [
                "2024-01-01",
                "2024-01-01 06:00:00",
                "2024-01-01 12:00:00",
                "2024-01-02",
                "2024-01-05",
                "2024-01-06",
                "2024-01-07",
                "2024-01-08",
            ],
            name="ts",
        )
        if strategy.matched == MergeAction.UPDATE:
            expected_b = [10.0, 1.25, 1.5, 2.0, 5.0, 6.0, 7.0, 8.0]
            expected_s = ["Z", "A", "B", "b", "c", "d", "e", "f"]
        else:
            expected_b = [1.0, 1.25, 1.5, 2.0, 5.0, 6.0, 7.0, 8.0]
            expected_s = ["a", "A", "B", "b", "c", "d", "e", "f"]
        expected = pd.DataFrame({"b": expected_b, "s": expected_s}, index=expected_index)
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    # A dynamic schema library does not slice by columns
    def test_with_column_slicing(self, mem_library_factory, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, columns_per_segment=2))
        target = pd.DataFrame(
            {
                "a": [1, 4, 8],
                "b": ["a", "b", "c"],
                "c": [10, 40, 80],
                "d": ["aa", "bb", "cc"],
                "e": [100, 400, 800],
                "f": ["aaa", "bbb", "ccc"],
            },
            index=pd.DatetimeIndex(["2024-01-01", "2024-01-04", "2024-01-08"], name="ts"),
        )
        source = pd.DataFrame(
            {
                "a": [2, 3, 400, 5, 6, 7],
                "b": ["A", "B", "Z", "C", "D", "E"],
                "c": [20, 30, 440, 50, 60, 70],
                "d": ["AA", "BB", "ZZ", "CC", "DD", "EE"],
                "e": [200, 300, 4400, 500, 600, 700],
                "f": ["AAA", "BBB", "ZZZ", "CCC", "DDD", "EEE"],
            },
            index=pd.DatetimeIndex(
                ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-06", "2024-01-07"], name="ts"
            ),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 6
        if strategy.matched == MergeAction.UPDATE:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 400, 5, 6, 7, 8],
                    "b": ["a", "A", "B", "Z", "C", "D", "E", "c"],
                    "c": [10, 20, 30, 440, 50, 60, 70, 80],
                    "d": ["aa", "AA", "BB", "ZZ", "CC", "DD", "EE", "cc"],
                    "e": [100, 200, 300, 4400, 500, 600, 700, 800],
                    "f": ["aaa", "AAA", "BBB", "ZZZ", "CCC", "DDD", "EEE", "ccc"],
                },
                index=pd.date_range("2024-01-01", periods=8, name="ts"),
            )
        else:
            expected = pd.DataFrame(
                {
                    "a": [1, 2, 3, 4, 5, 6, 7, 8],
                    "b": ["a", "A", "B", "b", "C", "D", "E", "c"],
                    "c": [10, 20, 30, 40, 50, 60, 70, 80],
                    "d": ["aa", "AA", "BB", "bb", "CC", "DD", "EE", "cc"],
                    "e": [100, 200, 300, 400, 500, 600, 700, 800],
                    "f": ["aaa", "AAA", "BBB", "bbb", "CCC", "DDD", "EEE", "ccc"],
                },
                index=pd.date_range("2024-01-01", periods=8, name="ts"),
            )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)

    @dynamic_schema_param
    def test_merging_touches_only_first_row_slice(self, mem_library_factory, dynamic_schema, strategy, source_format):
        lib = mem_library_factory(arcticdb.LibraryOptions(rows_per_segment=3, dynamic_schema=dynamic_schema))
        # Row slices [0,3) = [Jan1, Jan8, Jan9], [3,6) = [Jan20, Jan21, Jan22].
        target = pd.DataFrame(
            {"b": [1.0, 8.0, 9.0, 20.0, 21.0, 22.0], "s": ["a", "b", "c", "d", "e", "f"]},
            index=pd.DatetimeIndex(
                ["2024-01-01", "2024-01-08", "2024-01-09", "2024-01-20", "2024-01-21", "2024-01-22"], name="ts"
            ),
        )
        # 5 unmatched rows, all inside the first group's index range. Second slice is untouched. The result from
        # inserting in the first slice is resliced
        source = pd.DataFrame(
            {"b": [2.0, 3.0, 4.0, 5.0, 6.0], "s": ["A", "B", "C", "D", "E"]},
            index=pd.DatetimeIndex(["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-06"], name="ts"),
        )
        lib.write("sym", target)
        qs.reset_stats()
        with qs.query_stats():
            run_merge(lib, source_format, "sym", source, strategy=strategy)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_PutObject", "TABLE_DATA") == 2
        expected = pd.DataFrame(
            {
                "b": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 9.0, 20.0, 21.0, 22.0],
                "s": ["a", "A", "B", "C", "D", "E", "b", "c", "d", "e", "f"],
            },
            index=pd.DatetimeIndex(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                    "2024-01-05",
                    "2024-01-06",
                    "2024-01-08",
                    "2024-01-09",
                    "2024-01-20",
                    "2024-01-21",
                    "2024-01-22",
                ],
                name="ts",
            ),
        )
        assert_frame_equal(lib.read("sym").data, expected)
        index_df = lib._dev_tools.library_tool().read_index("sym")
        assert_index_key_structure_static_schema(index_df, rows_per_segment=3)


@source_format_param
class TestMergeMultiindexUpdate:
    """MultiIndex with datetime first level behaves like datetime-indexed merge.
    MultiIndex without datetime first level behaves like row-range-indexed merge."""

    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)

    ####################################################################################################################
    # On contains column that appears more than once in the dataframe. This is ambiguous and should raise. Multiindex
    # introduces another type of name mangling when a column is part of the multiindex. The primary index remains
    # unchanged, secondary index columns get __idx__ prefix. If the primary index is datetime index and is not named
    # it'll be assigned the default name "index" and in the protobuf we'll store that it's a fake name.
    ####################################################################################################################

    # Merge with dynamic schema supports only datetime indexed data
    @pytest.mark.parametrize(
        "index_column_names, data_column_names, on",
        [
            pytest.param(
                ["my_duplicate", "my_duplicate", "secondary1"],
                ["data0", "data1"],
                ["my_duplicate"],
                id="match on primary index duplicated in first secondary",
            ),
            pytest.param(
                ["my_duplicate", "secondary0", "my_duplicate"],
                ["data0", "data1"],
                ["my_duplicate"],
                id="match on primary index duplicated in second secondary",
            ),
            pytest.param(
                ["primary", "my_duplicate", "my_duplicate"],
                ["data0", "data1"],
                ["my_duplicate"],
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
                id="match on secondary index that is duplicated in the multiindex",
            ),
            pytest.param(
                ["my_duplicate", "my_duplicate", "my_duplicate"],
                ["data0", "data1"],
                ["my_duplicate"],
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
                id="match on primary index that is duplicated twice in the multiindex",
            ),
            pytest.param(
                ["my_duplicate", "secondary0", "secondary1"],
                ["my_duplicate", "data1"],
                ["my_duplicate"],
                id="match on primary index that is duplicated in the data",
            ),
            pytest.param(
                ["primary", "secondary0", "my_duplicate"],
                ["my_duplicate", "data1"],
                ["my_duplicate"],
                id="match on a secondary index that is duplicated in the data",
            ),
            pytest.param(
                ["primary", "secondary0", "secondary1"],
                ["my_duplicate", "my_duplicate"],
                ["my_duplicate"],
                id="match on data column that is duplicated but not in the multiindex",
            ),
        ],
    )
    def test_duplicate_on_column_raises_rowrange(
        self, lmdb_library, index_column_names, data_column_names, on, source_format
    ):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("Index level and column names are not unique so the source cannot be a pyarrow Table")
        lib = lmdb_library

        target_index_values = [["A", "B"], [1, 2], [10.0, 20.0]]
        target_data_values = [[pd.Timestamp(0), "A"], [pd.Timestamp(0), "B"]]
        target_idx = pd.MultiIndex.from_arrays(target_index_values, names=index_column_names)
        target = pd.DataFrame(target_data_values, columns=data_column_names, index=target_idx)

        source_index_values = [["A", "b"], [10, 20], [100.0, 200.0]]
        source_data_values = [[pd.Timestamp(100), "A"], [pd.Timestamp(200), "B"]]
        source_idx = pd.MultiIndex.from_arrays(source_index_values, names=index_column_names)
        source = pd.DataFrame(source_data_values, columns=data_column_names, index=source_idx)

        lib.write("sym", target)
        with pytest.raises(UserInputException, match="E_DUPLICATE_COLUMN") as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)
        assert '"my_duplicate"' in str(exc_info.value)

    @pytest.mark.parametrize(
        "index_column_names, data_column_names, on",
        [
            pytest.param(
                ["index", "index", "secondary1"],
                ["data0", "data1"],
                ["index"],
                id="Primary index explicitly named index not duplicated",
            ),
            pytest.param(
                ["index", "index", "secondary1"],
                ["data0", "data1"],
                ["index"],
                id="Primary index explicitly named index duplicated in secondary index",
            ),
            pytest.param(
                ["index", "index", "index"],
                ["data0", "data1"],
                ["index"],
                id="Primary index explicitly named index duplicated in secondary index twice",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                ["index", "secondary0", "secondary1"],
                ["index", "data1"],
                ["index"],
                id="Primary index explicitly named index duplicated in data",
            ),
            pytest.param(
                ["my_index", "my_index", "secondary1"],
                ["data0", "data1"],
                ["my_index"],
                id="Primary index explicitly named index not duplicated",
            ),
            pytest.param(
                ["my_index", "my_index", "secondary1"],
                ["data0", "data1"],
                ["my_index"],
                id="Primary index explicitly named index duplicated in secondary index",
            ),
            pytest.param(
                ["my_index", "my_index", "my_index"],
                ["data0", "data1"],
                ["my_index"],
                id="Primary index explicitly named index duplicated in secondary index twice",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                ["my_index", "secondary0", "secondary1"],
                ["my_index", "data1"],
                ["my_index"],
                id="Primary index explicitly named index duplicated in data",
            ),
        ],
    )
    def test_cannot_contain_index_column_name_when_datetime(
        self, lmdb_library_static_dynamic, index_column_names, data_column_names, on, source_format
    ):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("Index level and column names are not unique so the source cannot be a pyarrow Table")
        lib = lmdb_library_static_dynamic

        target_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [1, 2], [10.0, 20.0]]
        target_data_values = [[pd.Timestamp(0), "A"], [pd.Timestamp(0), "B"]]
        target_idx = pd.MultiIndex.from_arrays(target_index_values, names=index_column_names)
        target = pd.DataFrame(target_data_values, columns=data_column_names, index=target_idx)

        source_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [10, 20], [100.0, 200.0]]
        source_data_values = [[pd.Timestamp(100), "A"], [pd.Timestamp(200), "B"]]
        source_idx = pd.MultiIndex.from_arrays(source_index_values, names=index_column_names)
        source = pd.DataFrame(source_data_values, columns=data_column_names, index=source_idx)

        lib.write("sym", target)
        with pytest.raises(UserInputException) as exc_info:
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)
        assert "not contain the datetime index column" in str(exc_info.value)

    def test_unnamed_datetime_index_on_contains_column_named_index_not_in_dataframe(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic

        index_column_names = [None, "secondary0", "secondary1"]
        data_column_names = ["data0", "data1"]
        on = ["index"]

        target_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [1, 2], [10.0, 20.0]]
        target_data_values = [[pd.Timestamp(0), "A"], [pd.Timestamp(0), "B"]]
        target_idx = pd.MultiIndex.from_arrays(target_index_values, names=index_column_names)
        target = pd.DataFrame(target_data_values, columns=data_column_names, index=target_idx)

        source_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [10, 20], [100.0, 200.0]]
        source_data_values = [[pd.Timestamp(100), "A"], [pd.Timestamp(200), "B"]]
        source_idx = pd.MultiIndex.from_arrays(source_index_values, names=index_column_names)
        source = pd.DataFrame(source_data_values, columns=data_column_names, index=source_idx)

        lib.write("sym", target)
        if source_format != SourceFormat.PANDAS:
            lib.rename_columns_arrow_compat("sym")
            source = with_arrow_compat_index_names(source)
        with pytest.raises(UserInputException, match="E_COLUMN_NOT_FOUND"):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)

    # The other cases run only with static schema, their duplicate column names are rejected at write with dynamic schema
    @pytest.mark.parametrize(
        "lmdb_library_static_dynamic, index_column_names, data_column_names, on",
        [
            pytest.param(
                "lmdb_library",
                [None, "index", "index"],
                ["data0", "data1"],
                ["index"],
                id="Unnamed primary index and column named index appears twice in secondary index",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                "lmdb_library",
                [None, "index", "index"],
                ["index", "data1"],
                ["index"],
                id="Unnamed primary index and column named index appears twice in secondary index and once in data",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                "lmdb_library",
                [None, "index", "secondary1"],
                ["index", "data1"],
                ["index"],
                id="Unnamed primary index and column named index appears in secondary index and data",
            ),
            pytest.param(
                "lmdb_library_dynamic_schema",
                [None, "index", "secondary1"],
                ["index", "data1"],
                ["index"],
                id="Unnamed primary index and column named index appears in secondary index and data-dynamic_schema",
            ),
            pytest.param(
                "lmdb_library",
                [None, "duplicate", "duplicate"],
                ["data0", "data1"],
                ["duplicate"],
                id="Unnamed primary index and column named duplicate appears twice in secondary index",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                "lmdb_library",
                [None, "duplicate", "duplicate"],
                ["duplicate", "data1"],
                ["duplicate"],
                id="Unnamed primary index and column named duplicate appears twice in secondary index and once in data",
                marks=pytest.mark.xfail(
                    raises=ArcticException,
                    reason="ArcticDB fails on write when there are duplicate column names in the secondary index",
                ),
            ),
            pytest.param(
                "lmdb_library",
                [None, "duplicate", "secondary1"],
                ["duplicate", "data1"],
                ["duplicate"],
                id="Unnamed primary index and column named duplicate appears in secondary index and in data columns",
            ),
            pytest.param(
                "lmdb_library_dynamic_schema",
                [None, "duplicate", "secondary1"],
                ["duplicate", "data1"],
                ["duplicate"],
                id="Unnamed primary index and column named duplicate appears in secondary index and in data columns-dynamic_schema",
            ),
            pytest.param(
                "lmdb_library",
                [None, "secondary0", "secondary1"],
                ["duplicate", "duplicate"],
                ["duplicate"],
                id="Unnamed primary index and column named duplicate appears twice in data columns",
            ),
            pytest.param(
                "lmdb_library",
                [None, "secondary0", "secondary1"],
                ["index", "index"],
                ["index"],
                id="Unnamed primary index and column named index appears twice in data columns",
            ),
        ],
        indirect=["lmdb_library_static_dynamic"],
    )
    def test_unnamed_datetime_index_and_on_contains_duplicate_colum(
        self, lmdb_library_static_dynamic, index_column_names, data_column_names, on, source_format
    ):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("Index level and column names are not unique so the source cannot be a pyarrow Table")
        lib = lmdb_library_static_dynamic

        target_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [1, 2], [10.0, 20.0]]
        target_data_values = [[pd.Timestamp(0), "A"], [pd.Timestamp(0), "B"]]
        target_idx = pd.MultiIndex.from_arrays(target_index_values, names=index_column_names)
        target = pd.DataFrame(target_data_values, columns=data_column_names, index=target_idx)

        source_index_values = [pd.date_range("2025-01-01", "2025-01-02"), [10, 20], [100.0, 200.0]]
        source_data_values = [[pd.Timestamp(100), "A"], [pd.Timestamp(200), "B"]]
        source_idx = pd.MultiIndex.from_arrays(source_index_values, names=index_column_names)
        source = pd.DataFrame(source_data_values, columns=data_column_names, index=source_idx)

        lib.write("sym", target)
        with pytest.raises(UserInputException, match="E_DUPLICATE_COLUMN"):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)

    # Merge with dynamic schema supports only datetime indexed data
    def test_default_on_rowrange_raises(self, lmdb_library, source_format):
        index_names = ["idx", "a", "b"]
        primary_target_vals = ["P", "Q", "R"]
        primary_source_vals = ["Q", "Z"]
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["B", "X"], [2, 9]], names=index_names)
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)
        source = pd.DataFrame({"c": [1000, 2000], "d": [-1000.0, -2000.0]}, index=source_idx)
        lmdb_library.write("sym", target)
        with pytest.raises(UserInputException):
            run_merge(lmdb_library, source_format, "sym", source, strategy=self.strategy)

    ####################################################################################################################
    # Happy paths
    ####################################################################################################################

    def test_can_match_on_data_column_named_index_when_primary_is_unnamed_datetime_index(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        index_names = [None, "a", "b"]
        data_names = ["index", "d"]

        primary_target_vals = pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(4), pd.Timestamp(10)])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        target_data = [[1.0, 10], [2.0, 20], [3.0, 30]]
        target = pd.DataFrame(target_data, columns=data_names, index=target_idx)

        primary_source_vals = pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(4)])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["aaa", "b"], [222, 444]], names=index_names)
        source_data = [[1.0, 999], [2.0, 888]]
        source = pd.DataFrame(source_data, columns=data_names, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "b", "C"], [1, 444, 3]], names=index_names)
        expected_data = [[1.0, 10], [2.0, 888], [3.0, 30]]
        expected = pd.DataFrame(expected_data, columns=data_names, index=expected_idx)

        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["index"])

    def test_can_match_on_secondary_index_column_named_index_when_primary_is_unnamed_datetime_index(
        self, lmdb_library_static_dynamic, source_format
    ):
        lib = lmdb_library_static_dynamic
        index_names = [None, "index", "b"]
        data_names = ["c", "d"]

        primary_target_vals = pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(4), pd.Timestamp(10)])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        target_data = [[1.0, 10], [2.0, 20], [3.0, 30]]
        target = pd.DataFrame(target_data, columns=data_names, index=target_idx)

        primary_source_vals = pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(4)])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["aa", "B"], [222, 444]], names=index_names)
        source_data = [[1.0, 999], [2.0, 888]]
        source = pd.DataFrame(source_data, columns=data_names, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 444, 3]], names=index_names)
        expected_data = [[1.0, 10], [2.0, 888], [3.0, 30]]
        expected = pd.DataFrame(expected_data, columns=data_names, index=expected_idx)

        generic_merge_test(lib, source_format, "sym", target, source, self.strategy, expected, on=["index"])

    def test_default_on_datetime(self, lmdb_library_static_dynamic, source_format):
        index_names = ["idx", "a", "b"]
        primary_target_vals = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        primary_source_vals = pd.to_datetime(["2024-01-02", "2024-01-05"])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["a", "b"], [200, 300]], names=index_names)
        source = pd.DataFrame({"c": [1000, 2000], "d": [-1000.0, -2000.0]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [primary_target_vals, ["A", "a", "C"], [1, 200, 3]], names=["idx", "a", "b"]
        )
        expected = pd.DataFrame({"c": [1, 1000, 3], "d": [-1.0, -1000.0, -3.0]}, index=expected_idx)
        generic_merge_test(lmdb_library_static_dynamic, source_format, "sym", target, source, self.strategy, expected)

    def test_on_secondary_index_column_datetime(self, lmdb_library_static_dynamic, source_format):
        index_names = ["ts", "a", "b"]
        primary_target_vals = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        primary_source_vals = pd.to_datetime(["2024-01-02", "2024-01-05"])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["B", "b"], [200, 300]], names=index_names)
        source = pd.DataFrame({"c": [1000, 2000], "d": [-1000.0, -2000.0]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [primary_target_vals, ["A", "B", "C"], [1, 200, 3]], names=["ts", "a", "b"]
        )
        expected = pd.DataFrame({"c": [1, 1000, 3], "d": [-1.0, -1000.0, -3.0]}, index=expected_idx)
        generic_merge_test(
            lmdb_library_static_dynamic, source_format, "sym", target, source, self.strategy, expected, on=["a"]
        )

    # Merge with dynamic schema supports only datetime indexed data
    def test_on_secondary_index_column_rowrange(self, lmdb_library, source_format):
        index_names = ["idx", "a", "b"]
        target_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -2, -3], dtype=np.int8), ["A", "B", "C"], [1, 2, 3]], names=index_names
        )
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays(
            [np.array([-10, -20], dtype=np.int8), ["B", "b"], [200, 300]], names=index_names
        )
        source = pd.DataFrame({"c": [1000, 2000], "d": [-1000.0, -2000.0]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -10, -3], dtype=np.int8), ["A", "B", "C"], [1, 200, 3]],
            names=["idx", "a", "b"],
        )
        expected = pd.DataFrame({"c": [1, 1000, 3], "d": [-1.0, -1000.0, -3.0]}, index=expected_idx)
        generic_merge_test(lmdb_library, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    def test_on_data_column_datetime(self, lmdb_library_static_dynamic, source_format):
        index_names = ["ts", "a", "b"]
        primary_target_vals = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"], [1, 2, 3]], names=index_names)
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        primary_source_vals = pd.to_datetime(["2024-01-02", "2024-01-05"])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["a", "b"], [200, 300]], names=index_names)
        source = pd.DataFrame({"c": [2, 2000], "d": [-1000.0, -2000.0]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [primary_target_vals, ["A", "a", "C"], [1, 200, 3]], names=["ts", "a", "b"]
        )
        expected = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -1000.0, -3.0]}, index=expected_idx)
        generic_merge_test(
            lmdb_library_static_dynamic, source_format, "sym", target, source, self.strategy, expected, on=["c"]
        )

    # Merge with dynamic schema supports only datetime indexed data
    def test_on_data_column_rowrange(self, lmdb_library, source_format):
        index_names = ["ts", "a", "b"]
        target_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -2, -3], dtype=np.int8), ["A", "B", "C"], [1, 2, 3]], names=index_names
        )
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays(
            [np.array([-10, -20], dtype=np.int8), ["a", "b"], [200, 300]], names=index_names
        )
        source = pd.DataFrame({"c": [1000, 2], "d": [-1000.0, -2000.0]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -20, -3], dtype=np.int8), ["A", "b", "C"], [1, 300, 3]], names=index_names
        )
        expected = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2000.0, -3.0]}, index=expected_idx)
        generic_merge_test(lmdb_library, source_format, "sym", target, source, self.strategy, expected, on=["c"])

    def test_on_secondary_index_and_data_column_datetime(self, lmdb_library_static_dynamic, source_format):
        index_names = ["ts", "a", "b"]
        primary_target_vals = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"])
        target_idx = pd.MultiIndex.from_arrays(
            [primary_target_vals, ["A", "B", "C", "D"], [1, 2, 3, 4]], names=index_names
        )
        target = pd.DataFrame({"c": [10, 20, 30, 40], "d": [-1.0, -2.0, -3.0, -4.0]}, index=target_idx)

        primary_source_vals = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"])
        source_idx = pd.MultiIndex.from_arrays(
            [primary_source_vals, ["B", "X", "D"], [200, 300, 400]], names=index_names
        )
        source = pd.DataFrame({"c": [20, 30, 99], "d": [-200.0, -300.0, -400.0]}, index=source_idx)
        expected_idx = pd.MultiIndex.from_arrays(
            [primary_target_vals, ["A", "B", "C", "D"], [1, 200, 3, 4]], names=index_names
        )
        expected = pd.DataFrame({"c": [10, 20, 30, 40], "d": [-1.0, -200.0, -3.0, -4.0]}, index=expected_idx)
        generic_merge_test(
            lmdb_library_static_dynamic, source_format, "sym", target, source, self.strategy, expected, on=["a", "c"]
        )

    # Merge with dynamic schema supports only datetime indexed data
    def test_on_secondary_index_and_data_column_rowrange(self, lmdb_library, source_format):
        index_names = ["idx", "a", "b"]
        target_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -2, -3, -4], dtype=np.int8), ["A", "B", "C", "D"], [1, 2, 3, 4]], names=index_names
        )
        target = pd.DataFrame({"c": [10, 20, 30, 40], "d": [-1.0, -2.0, -3.0, -4.0]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays(
            [np.array([-10, -20, -30], dtype=np.int8), ["B", "X", "D"], [200, 300, 400]], names=index_names
        )
        source = pd.DataFrame({"c": [20, 30, 99], "d": [-200.0, -300.0, -400.0]}, index=source_idx)
        expected_idx = pd.MultiIndex.from_arrays(
            [np.array([-1, -10, -3, -4], dtype=np.int8), ["A", "B", "C", "D"], [1, 200, 3, 4]], names=index_names
        )
        expected = pd.DataFrame({"c": [10, 20, 30, 40], "d": [-1.0, -200.0, -3.0, -4.0]}, index=expected_idx)
        generic_merge_test(lmdb_library, source_format, "sym", target, source, self.strategy, expected, on=["a", "c"])

    def test_no_data_columns_datetime(self, lmdb_library_static_dynamic, source_format):
        dates = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"])
        target_idx = pd.MultiIndex.from_arrays([dates, ["A", "B", "C"]], names=["idx", "a"])
        target = pd.DataFrame(index=target_idx)

        source_idx = pd.MultiIndex.from_arrays(
            [pd.to_datetime(["2024-01-02", "2024-01-05"]), ["X", "Z"]], names=["idx", "a"]
        )
        source = pd.DataFrame(index=source_idx)
        # on=None matches by timestamp only. Jan2 matches → __idx__a updated from B to X. Jan5 no match.
        expected_idx = pd.MultiIndex.from_arrays([dates, ["A", "X", "C"]], names=["idx", "a"])
        expected = pd.DataFrame(index=expected_idx)
        generic_merge_test(lmdb_library_static_dynamic, source_format, "sym", target, source, self.strategy, expected)

    # Merge with dynamic schema supports only datetime indexed data
    def test_no_data_columns_rowrange(self, lmdb_library, source_format):
        target_idx = pd.MultiIndex.from_arrays([["A", "B", "C"], [1, 2, 3]], names=["a", "b"])
        target = pd.DataFrame(index=target_idx)

        source_idx = pd.MultiIndex.from_arrays([["B", "X"], [2, 9]], names=["a", "b"])
        source = pd.DataFrame(index=source_idx)
        # a=B matches row 1, but b=2 same in source and target; no data columns → unchanged
        expected = target.copy()
        generic_merge_test(lmdb_library, source_format, "sym", target, source, self.strategy, expected, on=["a"])

    @pytest.mark.parametrize("on", ([None], ["a", None]))
    @pytest.mark.parametrize(
        "lmdb_library_static_dynamic, is_datetime",
        index_type_cases("lmdb_library", "lmdb_library_dynamic_schema", datetime=(True,), rowrange=(False,)),
        indirect=["lmdb_library_static_dynamic"],
    )
    @pytest.mark.parametrize(
        "index_names, data_names", [([None, "a"], ["b"]), (["a", None], ["b"]), (["a", "b"], [None])]
    )
    def test_match_on_column_named_none(
        self, lmdb_library_static_dynamic, on, is_datetime, index_names, data_names, source_format
    ):
        lib = lmdb_library_static_dynamic
        if is_datetime:
            idx = pd.MultiIndex.from_arrays(
                [[pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], [1, 2, 3]], names=index_names
            )
            src_idx = pd.MultiIndex.from_arrays([[pd.Timestamp(0)], [1]], names=index_names)
        else:
            idx = pd.MultiIndex.from_arrays([["A", "B", "C"], [1, 2, 3]], names=index_names)
            src_idx = pd.MultiIndex.from_arrays([["A"], [1]], names=index_names)
        target = pd.DataFrame({c: [1.0, 2.0, 3.0] for c in data_names}, index=idx)
        source = pd.DataFrame({c: [99.0] for c in data_names}, index=src_idx)
        lib.write("sym", target)
        with pytest.raises(TypeError):
            run_merge(lib, source_format, "sym", source, strategy=self.strategy, on=on)


@source_format_param
@pytest.mark.parametrize(
    "target_segments, source, expected",
    [
        pytest.param(
            [
                pd.DataFrame({"a": [0]}, index=pd.DatetimeIndex([10], name="ts")),
                pd.DataFrame({"a": [1, 2, 3]}, index=pd.DatetimeIndex([10, 10, 30], name="ts")),
                pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 30], name="ts")),
            ],
            pd.DataFrame({"a": [1000, 1001, 1002, 1003]}, index=pd.DatetimeIndex([30, 40, 50, 60], name="ts")),
            pd.DataFrame(
                {"a": [0, 1, 2, 3, 4, 5, 1000, 1001, 1002, 1003]},
                index=pd.DatetimeIndex([10, 10, 10, 30, 30, 30, 30, 40, 50, 60], name="ts"),
            ),
            id="end_trailing",
        ),
        pytest.param(
            [
                pd.DataFrame({"a": [0]}, index=pd.DatetimeIndex([10], name="ts")),
                pd.DataFrame({"a": [1, 2, 3]}, index=pd.DatetimeIndex([10, 10, 30], name="ts")),
                pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 30], name="ts")),
                pd.DataFrame({"a": [6]}, index=pd.DatetimeIndex([100], name="ts")),
            ],
            pd.DataFrame({"a": [1000, 1001, 1002]}, index=pd.DatetimeIndex([30, 40, 50], name="ts")),
            pd.DataFrame(
                {"a": [0, 1, 2, 3, 4, 5, 1000, 1001, 1002, 6]},
                index=pd.DatetimeIndex([10, 10, 10, 30, 30, 30, 30, 40, 50, 100], name="ts"),
            ),
            id="middle_gap",
        ),
        pytest.param(
            [
                pd.DataFrame({"a": [0]}, index=pd.DatetimeIndex([10], name="ts")),
                pd.DataFrame({"a": [1, 2, 3]}, index=pd.DatetimeIndex([10, 10, 30], name="ts")),
                pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 30], name="ts")),
            ],
            pd.DataFrame({"a": [1000, 1001, 1002]}, index=pd.DatetimeIndex([1, 2, 30], name="ts")),
            pd.DataFrame(
                {"a": [1000, 1001, 0, 1, 2, 3, 4, 5, 1002]},
                index=pd.DatetimeIndex([1, 2, 10, 10, 10, 30, 30, 30, 30], name="ts"),
            ),
            id="beginning_prepend",
        ),
        pytest.param(
            [
                pd.DataFrame({"a": [0]}, index=pd.DatetimeIndex([10], name="ts")),
                pd.DataFrame({"a": [1, 2, 3]}, index=pd.DatetimeIndex([10, 10, 30], name="ts")),
                pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 30], name="ts")),
            ],
            pd.DataFrame({"a": [1000, 1001]}, index=pd.DatetimeIndex([20, 30], name="ts")),
            pd.DataFrame(
                {"a": [0, 1, 2, 1000, 3, 4, 5, 1001]},
                index=pd.DatetimeIndex([10, 10, 10, 20, 30, 30, 30, 30], name="ts"),
            ),
            id="within_span",
        ),
    ],
)
def test_merge_insert_with_repeated_boundary_timestamps(
    lmdb_library_static_dynamic, target_segments, source, expected, source_format
):
    lib = lmdb_library_static_dynamic
    lib.write("sym", target_segments[0])
    for segment in target_segments[1:]:
        lib.append("sym", segment)

    lt = lib._dev_tools.library_tool()
    assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == len(target_segments)

    run_merge(
        lib, source_format, "sym", source, strategy=MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT), on=["a"]
    )
    assert_frame_equal(lib.read("sym").data, expected)


@source_format_param
def test_merge_insert_into_back_shared_middle_group(lmdb_library_static_dynamic, source_format):
    lib = lmdb_library_static_dynamic
    lib.write("sym", pd.DataFrame({"a": [0, 1]}, index=pd.DatetimeIndex([10, 20], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [2, 3]}, index=pd.DatetimeIndex([20, 30], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 40], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [6, 7]}, index=pd.DatetimeIndex([40, 50], name="ts")))
    assert len(lib._dev_tools.library_tool().find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 4

    source = pd.DataFrame({"a": [1000, 1001, 1002]}, index=pd.DatetimeIndex([15, 25, 35], name="ts"))
    run_merge(
        lib, source_format, "sym", source, strategy=MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT), on=["a"]
    )

    expected = pd.DataFrame(
        {"a": [0, 1000, 1, 2, 1001, 3, 4, 1002, 5, 6, 7]},
        index=pd.DatetimeIndex([10, 15, 20, 20, 25, 30, 30, 35, 40, 40, 50], name="ts"),
    )
    assert_frame_equal(lib.read("sym").data, expected)


@source_format_param
def test_merge_insert_only_into_chain_with_shared_boundaries(lmdb_library_static_dynamic, source_format):
    lib = lmdb_library_static_dynamic
    lib.write("sym", pd.DataFrame({"a": [0, 1]}, index=pd.DatetimeIndex([10, 20], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [2, 3]}, index=pd.DatetimeIndex([20, 30], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [4, 5]}, index=pd.DatetimeIndex([30, 40], name="ts")))
    lib.append("sym", pd.DataFrame({"a": [6, 7]}, index=pd.DatetimeIndex([40, 50], name="ts")))
    assert len(lib._dev_tools.library_tool().find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 4

    source = pd.DataFrame({"a": [1000]}, index=pd.DatetimeIndex([25], name="ts"))
    run_merge(
        lib,
        source_format,
        "sym",
        source,
        strategy=MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
        on=["a"],
    )

    expected = pd.DataFrame(
        {"a": [0, 1, 2, 1000, 3, 4, 5, 6, 7]},
        index=pd.DatetimeIndex([10, 20, 20, 25, 30, 30, 40, 40, 50], name="ts"),
    )
    assert_frame_equal(lib.read("sym").data, expected)


@source_format_param
class TestMergeMultiindexInsert:
    """MultiIndex insert tests for datetime and row-range merge strategies."""

    @pytest.mark.parametrize(
        "strategy",
        [
            MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
            MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT),
        ],
        ids=["do_nothing_insert", "update_insert"],
    )
    def test_datetime_basic(self, lmdb_library_static_dynamic, strategy, source_format):
        lib = lmdb_library_static_dynamic
        index_names = ["ts", "sec"]
        primary_target_vals = pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-03"])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"]], names=index_names)
        target = pd.DataFrame({"c": [1, 2, 3], "d": [-1.0, -2.0, -3.0]}, index=target_idx)

        primary_source_vals = pd.DatetimeIndex(["2023-12-31", "2024-01-02", "2024-01-02 10:00:00", "2024-01-05"])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["p", "q", "r", "s"]], names=index_names)
        source = pd.DataFrame({"c": [10, 20, 30, 40], "d": [10.0, 20.0, 30.0, 40.0]}, index=source_idx)

        if strategy.matched == MergeAction.DO_NOTHING:
            expected_primary = pd.DatetimeIndex(
                [
                    "2023-12-31",
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-02 10:00:00",
                    "2024-01-03",
                    "2024-01-05",
                ]
            )
            expected_secondary = ["p", "A", "B", "r", "C", "s"]
            expected_c = [10, 1, 2, 30, 3, 40]
            expected_d = [10.0, -1.0, -2.0, 30.0, -3.0, 40.0]
        else:  # UPDATE
            expected_primary = pd.DatetimeIndex(
                [
                    "2023-12-31",
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-02 10:00:00",
                    "2024-01-03",
                    "2024-01-05",
                ]
            )
            expected_secondary = ["p", "A", "q", "r", "C", "s"]
            expected_c = [10, 1, 20, 30, 3, 40]
            expected_d = [10.0, -1.0, 20.0, 30.0, -3.0, 40.0]

        expected_idx = pd.MultiIndex.from_arrays([expected_primary, expected_secondary], names=index_names)
        expected = pd.DataFrame({"c": expected_c, "d": expected_d}, index=expected_idx)

        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=None)
        assert_frame_equal(lib.read("sym").data, expected)

    # Merge with dynamic schema supports only datetime indexed data
    @pytest.mark.parametrize(
        "strategy",
        [
            MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
            MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT),
        ],
        ids=["do_nothing_insert", "update_insert"],
    )
    def test_rowrange_basic(self, lmdb_library, strategy, source_format):
        lib = lmdb_library
        index_names = ["p", "s"]
        target_idx = pd.MultiIndex.from_arrays([["P", "Q", "R"], [1, 2, 3]], names=index_names)
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays([["X", "Y"], [20, 90]], names=index_names)
        source = pd.DataFrame({"a": [2, 9], "b": [20.0, 90.0]}, index=source_idx)

        if strategy.matched == MergeAction.DO_NOTHING:
            expected_idx = pd.MultiIndex.from_arrays([["P", "Q", "R", "Y"], [1, 2, 3, 90]], names=index_names)
            expected = pd.DataFrame({"a": [1, 2, 3, 9], "b": [1.0, 2.0, 3.0, 90.0]}, index=expected_idx)
        else:  # UPDATE
            expected_idx = pd.MultiIndex.from_arrays([["P", "X", "R", "Y"], [1, 20, 3, 90]], names=index_names)
            expected = pd.DataFrame({"a": [1, 2, 3, 9], "b": [1.0, 20.0, 3.0, 90.0]}, index=expected_idx)

        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        assert_frame_equal(lib.read("sym").data, expected)

    # Merge with dynamic schema supports only datetime indexed data
    @pytest.mark.parametrize(
        "strategy",
        [
            MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT),
            MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT),
        ],
        ids=["do_nothing_insert", "update_insert"],
    )
    def test_rowrange_requires_on(self, lmdb_library, strategy, source_format):
        lib = lmdb_library
        index_names = ["p", "s"]
        target_idx = pd.MultiIndex.from_arrays([["P", "Q", "R"], [1, 2, 3]], names=index_names)
        target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays([["X", "Y"], [20, 90]], names=index_names)
        source = pd.DataFrame({"a": [2, 9], "b": [20.0, 90.0]}, index=source_idx)

        lib.write("sym", target)
        with pytest.raises(UserInputException):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=None)

    @pytest.mark.parametrize(
        "lmdb_library_static_dynamic, is_datetime",
        index_type_cases("lmdb_library", "lmdb_library_dynamic_schema", datetime=(True,), rowrange=(False,)),
        indirect=["lmdb_library_static_dynamic"],
    )
    def test_on_secondary_index_level(self, lmdb_library_static_dynamic, is_datetime, source_format):
        lib = lmdb_library_static_dynamic
        strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

        if is_datetime:
            index_names = ["ts", "a"]
            primary_target_vals = pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-03"])
            target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["A", "B", "C"]], names=index_names)
            target = pd.DataFrame({"c": [1, 2, 3]}, index=target_idx)

            primary_source_vals = pd.DatetimeIndex(["2024-01-02", "2024-01-02", "2024-01-05"])
            source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["B", "Z", "E"]], names=index_names)
            source = pd.DataFrame({"c": [20, 99, 50]}, index=source_idx)

            expected_primary = pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-02", "2024-01-03", "2024-01-05"])
            expected_secondary = ["A", "B", "Z", "C", "E"]
            expected_c = [1, 20, 99, 3, 50]
        else:  # rowrange
            index_names = ["p", "a"]
            target_idx = pd.MultiIndex.from_arrays([["P", "Q", "R"], ["A", "B", "C"]], names=index_names)
            target = pd.DataFrame({"c": [1, 2, 3]}, index=target_idx)

            source_idx = pd.MultiIndex.from_arrays([["X", "Y"], ["B", "Z"]], names=index_names)
            source = pd.DataFrame({"c": [20, 90]}, index=source_idx)

            expected_primary = ["P", "X", "R", "Y"]
            expected_secondary = ["A", "B", "C", "Z"]
            expected_c = [1, 20, 3, 90]

        expected_idx = pd.MultiIndex.from_arrays([expected_primary, expected_secondary], names=index_names)
        expected = pd.DataFrame({"c": expected_c}, index=expected_idx)

        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
        assert_frame_equal(lib.read("sym").data, expected)

    def test_string_secondary_level_insert(self, lmdb_library_static_dynamic, source_format):
        lib = lmdb_library_static_dynamic
        strategy = MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT)
        index_names = ["ts", "s"]

        primary_target_vals = pd.DatetimeIndex(["2024-01-01", "2024-01-02"])
        target_idx = pd.MultiIndex.from_arrays([primary_target_vals, ["x", "y"]], names=index_names)
        target = pd.DataFrame({"a": [1, 2]}, index=target_idx)

        primary_source_vals = pd.DatetimeIndex(["2024-01-02", "2024-01-03", "2024-01-04"])
        source_idx = pd.MultiIndex.from_arrays([primary_source_vals, ["y", "café", None]], names=index_names)
        source = pd.DataFrame({"a": [2, 3, 4]}, index=source_idx)

        expected_primary = pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"])
        expected_secondary = ["x", "y", "café", None]
        expected_idx = pd.MultiIndex.from_arrays([expected_primary, expected_secondary], names=index_names)
        expected = pd.DataFrame({"a": [1, 2, 3, 4]}, index=expected_idx)

        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=None)
        assert_frame_equal(lib.read("sym").data, expected)

    @dynamic_schema_param
    def test_datetime_insert_across_row_slices(self, lmdb_library_factory, dynamic_schema, source_format):
        lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
        strategy = MergeStrategy(MergeAction.DO_NOTHING, MergeAction.INSERT)
        index_names = ["ts", "s"]

        target_idx = pd.MultiIndex.from_arrays(
            [
                pd.to_datetime([10, 20, 30], unit="ns"),
                [1, 2, 3],
            ],
            names=index_names,
        )
        target = pd.DataFrame({"a": [0, 1, 2]}, index=target_idx)

        source_idx = pd.MultiIndex.from_arrays(
            [
                pd.to_datetime([15, 25], unit="ns"),
                [15, 25],
            ],
            names=index_names,
        )
        source = pd.DataFrame({"a": [100, 101]}, index=source_idx)

        expected_idx = pd.MultiIndex.from_arrays(
            [
                pd.to_datetime([10, 15, 20, 25, 30], unit="ns"),
                [1, 15, 2, 25, 3],
            ],
            names=index_names,
        )
        expected = pd.DataFrame({"a": [0, 100, 1, 101, 2]}, index=expected_idx)

        lib.write("sym", target)
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=None)
        assert_frame_equal(lib.read("sym").data, expected)

    @pytest.mark.parametrize(
        "lmdb_library_static_dynamic, is_datetime",
        index_type_cases("lmdb_library", "lmdb_library_dynamic_schema", datetime=(True,), rowrange=(False,)),
        indirect=["lmdb_library_static_dynamic"],
    )
    def test_upsert_nonexistent_symbol(self, request, lmdb_library_static_dynamic, is_datetime, source_format):
        if source_format != SourceFormat.PANDAS:
            pytest.skip("Upserting with multiindex cannot happen with pyarrow because it does not support multiindex")
        lib = lmdb_library_static_dynamic
        strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)

        if is_datetime:
            index_names = [None, "s"]
            primary_vals = pd.DatetimeIndex(["2024-01-01", "2024-01-02"])
            source_idx = pd.MultiIndex.from_arrays([primary_vals, ["A", "B"]], names=index_names)
            source = pd.DataFrame({"a": [1, 2]}, index=source_idx)
            on = None
        else:  # rowrange
            index_names = ["p", "s"]
            source_idx = pd.MultiIndex.from_arrays([["P", "Q"], [1, 2]], names=index_names)
            source = pd.DataFrame({"a": [1, 2]}, index=source_idx)
            on = ["s"]

        sym = f"nonexistent_{is_datetime}"
        run_merge(lib, source_format, sym, source, strategy=strategy, upsert=True, on=on)
        assert_frame_equal(lib.read(sym).data, source)


# ---- match_na semantics (consolidated from TestMergeTimeseriesUpdate /
# TestMergeRowrangeUpdate duplicates, plus requester-approved NaT and insert-path
# additions) ----


@source_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "lmdb_library_static_dynamic, target, source, expected_match_na_true, expected_match_na_false",
    index_type_cases(
        "lmdb_library",
        "lmdb_library_dynamic_schema",
        datetime=(
            pd.DataFrame(
                {"a": [1.0, np.nan, 3.0], "b": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
            ),
            pd.DataFrame(
                {"a": [np.nan, 3.0], "b": [20, 30]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")], name="ts"),
            ),
            pd.DataFrame(
                {"a": [1.0, np.nan, 3.0], "b": [1, 20, 30]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
            ),
            pd.DataFrame(
                {"a": [1.0, np.nan, 3.0], "b": [1, 2, 30]}, index=pd.date_range("2024-01-01", periods=3, name="ts")
            ),
        ),
        rowrange=(
            pd.DataFrame({"a": [1.0, np.nan, 3.0], "b": [1, 2, 3]}),
            pd.DataFrame({"a": [np.nan, 3.0], "b": [20, 30]}),
            pd.DataFrame({"a": [1.0, np.nan, 3.0], "b": [1, 20, 30]}),
            pd.DataFrame({"a": [1.0, np.nan, 3.0], "b": [1, 2, 30]}),
        ),
    ),
    indirect=["lmdb_library_static_dynamic"],
)
def test_match_on_float_nan(
    lmdb_library_static_dynamic,
    match_na,
    target,
    source,
    expected_match_na_true,
    expected_match_na_false,
    source_format,
):
    lib = lmdb_library_static_dynamic
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)
    lib.write("sym", target)
    run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"], match_na=match_na)
    expected = expected_match_na_true if match_na else expected_match_na_false
    assert_frame_equal(lib.read("sym").data, expected)
    lt = lib._dev_tools.library_tool()
    assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 2


@source_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "lmdb_version_store_v1_static_dynamic, target, source, on, expected_match_na_true, expected_match_na_false",
    index_type_cases(
        "lmdb_version_store_v1",
        "lmdb_version_store_dynamic_schema_v1",
        datetime=(
            pd.DataFrame(
                {"a": ["x", np.nan, None, np.nan, None], "b": [1, 2, 3, 4, 5]},
                index=pd.date_range("2024-01-01", periods=5, name="ts"),
            ),
            pd.DataFrame(
                {"a": ["x", np.nan, None, None, np.nan], "b": [10, 20, 30, 40, 50]},
                index=pd.date_range("2024-01-01", periods=5, name="ts"),
            ),
            ["a"],
            pd.DataFrame(
                {"a": ["x", np.nan, None, np.nan, None], "b": [10, 20, 30, 40, 50]},
                index=pd.date_range("2024-01-01", periods=5, name="ts"),
            ),
            pd.DataFrame(
                {"a": ["x", np.nan, None, np.nan, None], "b": [10, 2, 3, 4, 5]},
                index=pd.date_range("2024-01-01", periods=5, name="ts"),
            ),
        ),
        rowrange=(
            pd.DataFrame({"a": ["x", np.nan, None, np.nan, None], "b": [1, 2, 3, 4, 5], "c": [1, 2, 3, 4, 5]}),
            pd.DataFrame({"a": ["x", np.nan, None, None, np.nan], "b": [1, 2, 3, 4, 5], "c": [10, 20, 30, 40, 50]}),
            ["a", "b"],
            pd.DataFrame({"a": ["x", np.nan, None, np.nan, None], "b": [1, 2, 3, 4, 5], "c": [10, 20, 30, 40, 50]}),
            pd.DataFrame({"a": ["x", np.nan, None, np.nan, None], "b": [1, 2, 3, 4, 5], "c": [10, 2, 3, 4, 5]}),
        ),
    ),
    indirect=["lmdb_version_store_v1_static_dynamic"],
)
def test_match_on_string_none_nan(
    lmdb_version_store_v1_static_dynamic,
    match_na,
    target,
    source,
    on,
    expected_match_na_true,
    expected_match_na_false,
    source_format,
):
    lib = lmdb_version_store_v1_static_dynamic
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)
    lib.write("sym", target)
    run_merge(lib, source_format, "sym", source, strategy=strategy, on=on, match_na=match_na)
    expected = expected_match_na_true if match_na else expected_match_na_false
    assert_frame_equal(lib.read("sym").data, expected)


@source_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "lmdb_library_static_dynamic, target, source",
    index_type_cases(
        "lmdb_library",
        "lmdb_library_dynamic_schema",
        datetime=(
            pd.DataFrame(
                {"a": [None, "x", "y"], "b": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(2)], name="ts"),
            ),
            pd.DataFrame(
                {"a": np.array([None, np.nan], dtype=object), "b": [10.0, 20.0]},
                index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(0)], name="ts"),
            ),
        ),
        rowrange=(
            pd.DataFrame({"a": [None, "x", "y"], "b": [1.0, 2.0, 3.0]}),
            pd.DataFrame({"a": np.array([np.nan, None], dtype=object), "b": [10.0, 20.0]}),
        ),
    ),
    indirect=["lmdb_library_static_dynamic"],
)
def test_multiple_source_rows_match_via_missing(
    request, lmdb_library_static_dynamic, match_na, target, source, source_format
):
    if source_format != SourceFormat.PANDAS:
        request.applymarker(
            pytest.mark.xfail(
                raises=ArcticDbNotYetImplemented,
                reason="Source column a has the Arrow null type, which is not supported yet",
                strict=True,
            )
        )
    lib = lmdb_library_static_dynamic
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)
    lib.write("sym", target)
    if match_na:
        with pytest.raises(UserInputException, match="Multiple source rows match the same target row"):
            run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"], match_na=match_na)
    else:
        run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"], match_na=match_na)
        assert_frame_equal(lib.read("sym").data, target)


@source_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "lmdb_library_static_dynamic, target, source, expected_match_na_true, expected_match_na_false",
    index_type_cases(
        "lmdb_library",
        "lmdb_library_dynamic_schema",
        datetime=(
            pd.DataFrame(
                {"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 2, 3]},
                index=pd.date_range("2024-06-01", periods=3, name="ts"),
            ),
            pd.DataFrame(
                {"a": [pd.NaT, pd.Timestamp("2024-01-03")], "b": [20, 30]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-06-02"), pd.Timestamp("2024-06-03")], name="ts"),
            ),
            pd.DataFrame(
                {"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 20, 30]},
                index=pd.date_range("2024-06-01", periods=3, name="ts"),
            ),
            pd.DataFrame(
                {"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 2, 30]},
                index=pd.date_range("2024-06-01", periods=3, name="ts"),
            ),
        ),
        rowrange=(
            pd.DataFrame({"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 2, 3]}),
            pd.DataFrame({"a": [pd.NaT, pd.Timestamp("2024-01-03")], "b": [20, 30]}),
            pd.DataFrame({"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 20, 30]}),
            pd.DataFrame({"a": [pd.Timestamp("2024-01-01"), pd.NaT, pd.Timestamp("2024-01-03")], "b": [1, 2, 30]}),
        ),
    ),
    indirect=["lmdb_library_static_dynamic"],
)
def test_match_on_datetime_nat(
    lmdb_library_static_dynamic,
    match_na,
    target,
    source,
    expected_match_na_true,
    expected_match_na_false,
    source_format,
):
    lib = lmdb_library_static_dynamic
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)
    lib.write("sym", target)
    run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"], match_na=match_na)
    expected = expected_match_na_true if match_na else expected_match_na_false
    assert_frame_equal(lib.read("sym").data, expected)


@source_format_param
@pytest.mark.parametrize(
    "lmdb_library_static_dynamic, target, source, expected",
    index_type_cases(
        "lmdb_library",
        "lmdb_library_dynamic_schema",
        datetime=(
            pd.DataFrame(
                {"a": [1.0, np.nan], "b": [1, 2]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"),
            ),
            pd.DataFrame(
                {"a": [np.nan, 1.0], "b": [20, 10]},
                index=pd.DatetimeIndex([pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01")], name="ts"),
            ),
            # the inserted NaN row follows the target row sharing its timestamp
            pd.DataFrame(
                {"a": [1.0, np.nan, np.nan], "b": [10, 20, 2]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")], name="ts"
                ),
            ),
        ),
        rowrange=(
            pd.DataFrame({"a": [1.0, np.nan], "b": [1, 2]}),
            pd.DataFrame({"a": [np.nan, 1.0], "b": [20, 10]}),
            # unmatched rows append after all target rows in source order
            pd.DataFrame({"a": [1.0, np.nan, np.nan], "b": [10, 2, 20]}),
        ),
    ),
    indirect=["lmdb_library_static_dynamic"],
)
def test_unmatched_nan_source_rows_inserted_default(
    lmdb_library_static_dynamic, target, source, expected, source_format
):
    lib = lmdb_library_static_dynamic
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.INSERT)
    lib.write("sym", target)
    run_merge(lib, source_format, "sym", source, strategy=strategy, on=["a"])
    assert_frame_equal(lib.read("sym").data, expected)


class TestMergeUpdateSchemaCombine:
    """What combining the target and source schemas rejects, and the one promotion it allows."""

    def setup_method(self):
        self.strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)

    def test_index_name_mismatch(self, in_memory_library_static_dynamic):
        lib = in_memory_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="date"))
        lib.write("sym", target)
        source = pd.DataFrame({"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")], name="other"))
        with pytest.raises(SchemaException):
            lib.merge("sym", source, strategy=self.strategy)

    def test_index_type_mismatch(self, in_memory_library_static_dynamic):
        lib = in_memory_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts"))
        lib.write("sym", target)
        source = pd.DataFrame({"a": [10]})
        with pytest.raises(SchemaException, match="DatetimeIndex and the other is a RangeIndex"):
            lib.merge("sym", source, strategy=self.strategy, on=["a"])

    # With dynamic schema a timezone mismatch makes the index timezone naive instead of raising
    def test_index_timezone_mismatch(self, mem_library):
        lib = mem_library
        target = pd.DataFrame(
            {"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, tz="Europe/London", name="ts")
        )
        lib.write("sym", target)
        source = pd.DataFrame(
            {"a": [10]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")], name="ts").tz_localize("America/New_York")
        )
        with pytest.raises(SchemaException, match="timezones for column"):
            lib.merge("sym", source, strategy=self.strategy)

    def test_series_source_onto_dataframe_target(self, in_memory_library_static_dynamic):
        lib = in_memory_library_static_dynamic
        target = pd.DataFrame({"a": [1, 2, 3]}, index=pd.date_range("2024-01-01", periods=3, name="ts"))
        lib.write("sym", target)
        source = pd.Series([10], name="a", index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")], name="ts"))
        with pytest.raises(SchemaException, match="Series cannot be combined with a DataFrame"):
            lib.merge("sym", source, strategy=self.strategy)

    @dynamic_schema_param
    @pytest.mark.skipif(WINDOWS, reason="We do not support fixed-width strings on Windows")
    def test_fixed_width_string_target_is_rejected(self, in_memory_store_factory, dynamic_schema):
        """The combine promotes a fixed-width target column to dynamic strings, because merge always normalizes its
        source with dynamic strings. Nothing observes that promotion: processing refuses fixed-width columns first."""
        lib = in_memory_store_factory(dynamic_strings=False, dynamic_schema=dynamic_schema)
        index = pd.date_range("2024-01-01", periods=3, name="ts")
        lib.write("sym", pd.DataFrame({"a": ["x", "y", "z"]}, index=index))
        with pytest.raises(UserInputException, match="Fixed string sequences are not supported for merge update"):
            lib.merge("sym", pd.DataFrame({"a": ["q"]}, index=index[1:2]), strategy=self.strategy)


########################################################################################
################################## SPARSE COLUMNS ######################################
########################################################################################

# Nulls in Arrow data are stored as sparse columns. Unless a test is about pandas, the target, the source and the
# expected result are all Arrow or Polars. The datetime index is the first column, named "ts".
arrow_format_param = pytest.mark.parametrize(
    "arrow_format", [OutputFormat.PYARROW, OutputFormat.POLARS], ids=["arrow", "polars"]
)
# For tests whose target is written from pandas
arrow_source_format_param = pytest.mark.parametrize(
    "source_format", [SourceFormat.ARROW, SourceFormat.POLARS], ids=["arrow_source", "polars_source"]
)
arrow_library_index_type_param = pytest.mark.parametrize(
    "arrow_library_any_schema, index_type",
    index_type_cases("arrow_library", "arrow_library_dynamic", datetime=("datetime",), rowrange=("rowrange",)),
    indirect=["arrow_library_any_schema"],
)


def ts(*days: int) -> pa.Array:
    return pa.array([pd.Timestamp(2024, 1, day) for day in days], type=pa.timestamp("ns"))


def write_arrow(lib, symbol: str, table: pa.Table, arrow_format: OutputFormat, index_column: bool):
    lib.write(symbol, to_format(table, arrow_format), index_column=index_column)


@arrow_format_param
def test_timeseries_update_and_insert_sparse_source(arrow_library_any_schema, arrow_format):
    """Update and insert with a sparse source: target rows before, between and after source rows, update of a matched
    row and insertion of unmatched rows.
    """
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 3, 5), "a": pa.array([1.0, 3.0, 5.0]), "b": pa.array([1, 3, 5])})
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    source = pa.table({"ts": ts(2, 3, 4, 6), "a": pa.array([None, 30.0, None, 60.0]), "b": pa.array([2, 30, 40, 60])})
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=MergeStrategy("update", "insert"))
    expected = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5, 6),
            "a": pa.array([1.0, None, 30.0, None, 5.0, 60.0]),
            "b": pa.array([1, 2, 30, 40, 5, 60]),
        }
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@pytest.mark.parametrize(
    "strategy, expected_b",
    [(MergeStrategy("update", "insert"), [10, 2, 20]), (MergeStrategy("do_nothing", "insert"), [1, 2, 20])],
    ids=["update_insert", "do_nothing_insert"],
)
def test_timeseries_unmatched_sparse_row_inserted_after_repeated_index(
    arrow_library_any_schema, arrow_format, strategy, expected_b
):
    """With repeated index values, the matched row is updated or left as it is depending on the strategy, and the
    unmatched null source row is inserted after the target rows with the same index value.
    """
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 1), "a": pa.array([1.0, 2.0]), "b": pa.array([1, 2])})
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # The null source row matches nothing, so it is inserted after all target rows with the same index value
    source = pa.table({"ts": ts(1, 1), "a": pa.array([1.0, None]), "b": pa.array([10, 20])})
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["a"])
    expected = pa.table({"ts": ts(1, 1, 1), "a": pa.array([1.0, 2.0, None]), "b": pa.array(expected_b)})
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@dynamic_schema_param
@arrow_format_param
def test_timeseries_update_and_insert_sparse_source_row_slicing(lmdb_library_factory, dynamic_schema, arrow_format):
    """Update and insert with a sparse source with output resliced into several segments and several processing
    groups, i.e. a non-zero source row offset.
    """
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    target = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "a": pa.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0]),
            "s": pa.array(["t1", "t2", "t3", "t4", "t5", "t6"]),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # Source rows fall in every row slice so that each processing group starts at a non-zero source offset. Nulls are
    # at different positions in each group to detect an offset error. Days 3, 7 and 11 update target rows.
    source = pa.table(
        {
            "ts": ts(2, 3, 6, 7, 10, 11),
            "a": pa.array([10.0, None, 30.0, None, None, 60.0]),
            "s": pa.array([None, "s2", "s3", None, "s5", None]),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=MergeStrategy("update", "insert"))
    expected = pa.table(
        {
            "ts": ts(1, 2, 3, 5, 6, 7, 9, 10, 11),
            "a": pa.array([1.0, 10.0, None, 3.0, 30.0, None, 5.0, None, 60.0]),
            "s": pa.array(["t1", None, "s2", "t3", "s3", None, "t5", "s5", None]),
        }
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))
    index_df = lib._dev_tools.library_tool().read_index("sym")
    assert_index_key_structure_static_schema(index_df, rows_per_segment=2)


@dynamic_schema_param
@pytest.mark.parametrize(
    "strategy, matched_a",
    [(MergeStrategy("update", "insert"), 20.0), (MergeStrategy("do_nothing", "insert"), 2.0)],
    ids=["update_insert", "do_nothing_insert"],
)
@pytest.mark.parametrize("last_slice_values", [[3.0, None], [None, 4.0]], ids=["owned_row", "neighbour_row"])
def test_timeseries_insert_sparse_target_index_value_spans_row_slices(
    lmdb_library_factory, dynamic_schema, strategy, matched_a, last_slice_values
):
    """Two processing groups share the last row slice because day 3 spans both row slices. The first group owns one row
    of it, which equals the number of values the sparse column "a" stores in that row slice.
    """
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    target = pa.table(
        {"ts": ts(1, 3, 3, 5), "a": pa.array([1.0, 2.0, *last_slice_values]), "b": pa.array([1, 2, 3, 4])}
    )
    write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    source = pa.table({"ts": ts(3, 3, 6), "a": pa.array([20.0, 30.0, 60.0]), "b": pa.array([2, 30, 60])})
    lib.merge("sym", source, index_column=True, strategy=strategy, on=["b"])
    expected = pa.table(
        {
            "ts": ts(1, 3, 3, 3, 5, 6),
            "a": pa.array([1.0, matched_a, last_slice_values[0], 30.0, last_slice_values[1], 60.0]),
            "b": pa.array([1, 2, 3, 30, 4, 60]),
        }
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_source_format_param
def test_timeseries_update_and_insert_sparse_source_strings(arrow_library_any_schema, source_format):
    """Update and insert string handling with a sparse source: source strings moved to the new string pool, target NA
    placeholders copied as they are. The target is written from pandas, because only pandas keeps None and NaN as
    distinct string placeholders.
    """
    lib = arrow_library_any_schema
    target = pd.DataFrame(
        {"s": ["x", None, np.nan]}, index=pd.DatetimeIndex(["2024-01-01", "2024-01-03", "2024-01-05"], name="ts")
    )
    lib.write("sym", target)
    source = pd.DataFrame(
        {"s": ["y", None, "café"]}, index=pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-04"], name="ts")
    )
    run_merge(lib, source_format, "sym", source, strategy=MergeStrategy("update", "insert"))
    expected = pd.DataFrame(
        {"s": ["y", None, None, "café", np.nan]},
        index=pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"], name="ts"),
    )
    assert_frame_equal(lib.read("sym", output_format="pandas").data, expected)


def test_timeseries_update_and_insert_sparse_target_pandas_source(arrow_library_any_schema):
    """Update and insert with a sparse target and a dense pandas source: missing target values stay missing and the
    pandas NA placeholders are kept.
    """
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 3, 5), "a": pa.array([1.0, None, 3.0]), "s": pa.array(["a", None, "c"])})
    write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    source = pd.DataFrame(
        {"a": [10.0, 20.0, 30.0], "s": ["u", None, np.nan]},
        index=pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-04"], name="ts"),
    )
    lib.merge("sym", source, strategy=MergeStrategy("update", "insert"))
    # Missing target values stay missing
    expected = pd.DataFrame(
        {"a": [10.0, 20.0, np.nan, 30.0, 3.0], "s": ["u", None, None, np.nan, "c"]},
        index=pd.DatetimeIndex(["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"], name="ts"),
    )
    assert_frame_equal(lib.read("sym", output_format="pandas").data, expected)


@arrow_format_param
# Merge with dynamic schema supports only datetime indexed data
@pytest.mark.parametrize(
    "index_type, dynamic_schema",
    [("datetime", False), ("datetime", True), ("rowrange", False)],
    ids=["datetime-static_schema", "datetime-dynamic_schema", "rowrange-static_schema"],
)
@pytest.mark.parametrize("rows_per_segment", [100_000, 2])
def test_update_sparse_source_non_on_column(
    lmdb_library_factory, dynamic_schema, arrow_format, index_type, rows_per_segment
):
    """Update with a sparse source: a matched missing value makes the target missing, unmatched target rows are
    copied. With two rows per segment, the matched null and the matched value fall in different processing groups.
    """
    lib = lmdb_library_factory(
        arcticdb.LibraryOptions(rows_per_segment=rows_per_segment, dynamic_schema=dynamic_schema)
    )
    datetime_index = index_type == "datetime"
    target = {"a": pa.array([1, 2, 3]), "b": pa.array([1.0, 2.0, 3.0])}
    # The matched null source value makes the target missing, the unmatched target row keeps its value
    source = {"a": pa.array([2, 3]), "b": pa.array([None, 30.0])}
    expected = {"a": pa.array([1, 2, 3]), "b": pa.array([1.0, None, 30.0])}
    if datetime_index:
        target, source, expected = (
            {"ts": ts(*days), **cols} for days, cols in [((1, 2, 3), target), ((2, 3), source), ((1, 2, 3), expected)]
        )
    write_arrow(lib, "sym", pa.table(target), arrow_format, index_column=datetime_index)
    lib.merge(
        "sym",
        to_format(pa.table(source), arrow_format),
        index_column=datetime_index,
        strategy=MergeStrategy("update", "do_nothing"),
        on=None if datetime_index else ["a"],
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(pa.table(expected)))


def test_update_sparse_target_pandas_source(arrow_library_any_schema):
    """Update with a sparse target and a dense pandas source: updating the only missing value makes the column
    fully dense.
    """
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 2, 3), "b": pa.array([1, None, 3])})
    write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    source = pd.DataFrame({"b": [20]}, index=pd.DatetimeIndex(["2024-01-02"], name="ts"))
    lib.merge("sym", source, strategy=MergeStrategy("update", "do_nothing"))
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"ts": ts(1, 2, 3), "b": pa.array([1, 20, 3])})),
    )


@arrow_source_format_param
def test_update_sparse_strings_non_on_column(arrow_library_any_schema, source_format):
    """Update string handling with a sparse source. The target is written from pandas, because only pandas keeps
    the NaN string placeholder of unmatched rows.
    """
    lib = arrow_library_any_schema
    index = pd.date_range("2024-01-01", periods=3, name="ts")
    target = pd.DataFrame({"t": ["p", np.nan, "r"]}, index=index)
    lib.write("sym", target)
    source = pd.DataFrame({"t": [None, "Q"]}, index=index[[0, 2]])
    run_merge(lib, source_format, "sym", source, strategy=MergeStrategy("update", "do_nothing"))
    expected = pd.DataFrame({"t": [None, np.nan, "Q"]}, index=index)
    assert_frame_equal(lib.read("sym", output_format="pandas").data, expected)


@arrow_format_param
def test_update_sparse_strings(arrow_library_any_schema, arrow_format):
    """Update string handling with both the target and the source sparse."""
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 2, 3), "t": pa.array(["p", None, "r"])})
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    source = pa.table({"ts": ts(1, 2, 3), "t": pa.array([None, "café", "R"])})
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=MergeStrategy("update", "do_nothing"))
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"ts": ts(1, 2, 3), "t": pa.array([None, "café", "R"])})),
    )


@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "target_values, source_values",
    [(pa.array([1.0, None, 3.0]), pa.array([None, 3.0])), (pa.array(["x", None, "z"]), pa.array([None, "z"]))],
    ids=["float", "string"],
)
def test_match_on_sparse_target(arrow_library_any_schema, arrow_format, match_na, target_values, source_values):
    """Matching on a column of a sparse target with a sparse source: a missing value is equivalent to NA."""
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 2, 3), "a": target_values, "b": pa.array([1, 2, 3])})
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    source = pa.table({"ts": ts(2, 3), "a": source_values, "b": pa.array([20, 30])})
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=True,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["a"],
        match_na=match_na,
    )
    # A missing target value is equivalent to NA, so it matches the missing source value only if match_na is true
    expected_b = [1, 20, 30] if match_na else [1, 2, 30]
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"ts": ts(1, 2, 3), "a": target_values, "b": pa.array(expected_b)})),
    )


@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "target_values, source_values",
    [(pa.array([1.0, None, 3.0]), [np.nan, 3.0]), (pa.array(["x", None, "z"]), [None, "z"])],
    ids=["float", "string"],
)
def test_match_on_sparse_target_pandas_source(arrow_library_any_schema, match_na, target_values, source_values):
    """Matching on a column of a sparse target with a dense pandas source: a missing target value matches the NA
    source value only if match_na is true.
    """
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 2, 3), "a": target_values, "b": pa.array([1, 2, 3])})
    write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    source = pd.DataFrame(
        {"a": source_values, "b": [20, 30]}, index=pd.DatetimeIndex(["2024-01-02", "2024-01-03"], name="ts")
    )
    lib.merge("sym", source, strategy=MergeStrategy("update", "do_nothing"), on=["a"], match_na=match_na)
    expected_b = [1, 20, 30] if match_na else [1, 2, 30]
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"ts": ts(1, 2, 3), "a": target_values, "b": pa.array(expected_b)})),
    )


@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@arrow_library_index_type_param
@pytest.mark.parametrize(
    "target_values, source_values",
    [
        (pa.array([1.0, None, 3.0, None]), pa.array([None, 3.0, 4.0])),
        (pa.array(["x", None, "z", None]), pa.array([None, "z", "w"])),
        # The last source value equals the last present target value, which must not match the missing target row
        (pa.array([1, None, 3, None]), pa.array([None, 3, 3])),
        (pa.array([True, None, False, None]), pa.array([None, False, False])),
    ],
    ids=["float", "string", "int64", "bool"],
)
def test_match_sparse_source_second_on_column(
    arrow_library_any_schema, arrow_format, match_na, index_type, target_values, source_values
):
    """Matching with a sparse source: the nullable column is second in "on", so it filters the matches found on the
    first column.
    """
    lib = arrow_library_any_schema
    datetime_index = index_type == "datetime"
    # The nullable column is second in "on", so it is filtered after the matches on "k" are found. The last source
    # row matches on "k" but not on "a", which must discard the match.
    target = {"k": pa.array([1, 2, 3, 4]), "a": target_values, "b": pa.array([1, 2, 3, 4])}
    source = {"k": pa.array([2, 3, 4]), "a": source_values, "b": pa.array([20, 30, 40])}
    expected = {**target, "b": pa.array([1, 20, 30, 4] if match_na else [1, 2, 30, 4])}
    if datetime_index:
        target = {"ts": ts(1, 2, 3, 4), **target}
        source = {"ts": ts(2, 3, 4), **source}
        expected = {"ts": ts(1, 2, 3, 4), **expected}
    write_arrow(lib, "sym", pa.table(target), arrow_format, index_column=datetime_index)
    lib.merge(
        "sym",
        to_format(pa.table(source), arrow_format),
        index_column=datetime_index,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["k", "a"],
        match_na=match_na,
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(pa.table(expected)))


@dynamic_schema_param
@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
def test_match_sparse_source_second_on_column_row_slicing(lmdb_library_factory, dynamic_schema, arrow_format, match_na):
    """Matching with a sparse source over several processing groups, i.e. a non-zero start of the source range."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5, 6),
            "k": pa.array([1, 2, 3, 4, 5, 6]),
            "a": pa.array([1.0, None, 3.0, None, 5.0, None]),
            "b": pa.array([1, 2, 3, 4, 5, 6]),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # Each row slice is a separate processing group. Groups after the first start at a non-zero source row, and the
    # missing source values are at different positions in each group.
    source = pa.table(
        {
            "ts": ts(2, 3, 4, 5, 6),
            "k": pa.array([2, 3, 4, 5, 6]),
            "a": pa.array([None, 3.0, None, 50.0, None]),
            "b": pa.array([20, 30, 40, 50, 60]),
        }
    )
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=True,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["k", "a"],
        match_na=match_na,
    )
    expected_b = [1, 20, 30, 40, 5, 60] if match_na else [1, 2, 30, 4, 5, 6]
    expected = target.set_column(target.schema.get_field_index("b"), "b", pa.array(expected_b))
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


# Merge with dynamic schema supports only datetime indexed data
@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "target_values, source_values",
    [
        (pa.array([1.0, None, 3.0, None, None]), pa.array([None, 7.0])),
        (pa.array(["x", None, "z", None, None]), pa.array([None, "q"])),
    ],
    ids=["float", "string"],
)
def test_rowrange_match_sparse_target_trailing_missing(
    arrow_library, arrow_format, match_na, target_values, source_values
):
    """Row range matching with a sparse target: missing rows, including the ones after the last present value,
    are mapped to the NA key.
    """
    lib = arrow_library
    # Trailing missing rows come after the last present value of the column
    target = pa.table({"a": target_values, "b": pa.array([1, 2, 3, 4, 5])})
    write_arrow(lib, "sym", target, arrow_format, index_column=False)
    # The second source row matches nothing
    source = pa.table({"a": source_values, "b": pa.array([99, 100])})
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=False,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["a"],
        match_na=match_na,
    )
    # One source row is allowed to match multiple target rows
    expected_b = [1, 99, 3, 99, 99] if match_na else [1, 2, 3, 4, 5]
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"a": target_values, "b": pa.array(expected_b)})),
    )


# Merge with dynamic schema supports only datetime indexed data
@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@pytest.mark.parametrize(
    "target_values, source_values",
    [(pa.array([1, None, 3]), pa.array([None, 3])), (pa.array([True, None, False]), pa.array([None, False]))],
    ids=["int64", "bool"],
)
def test_rowrange_match_on_nullable_int_and_bool(arrow_library, arrow_format, match_na, target_values, source_values):
    """Row range matching on nullable integer and bool columns."""
    lib = arrow_library
    target = pa.table({"a": target_values, "b": pa.array([1.0, 2.0, 3.0])})
    write_arrow(lib, "sym", target, arrow_format, index_column=False)
    source = pa.table({"a": source_values, "b": pa.array([20.0, 30.0])})
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=False,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["a"],
        match_na=match_na,
    )
    expected_b = [1.0, 20.0, 30.0] if match_na else [1.0, 2.0, 30.0]
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"a": target_values, "b": pa.array(expected_b)})),
    )


@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@arrow_library_index_type_param
def test_match_nan_against_missing(arrow_library_any_schema, arrow_format, match_na, index_type):
    """A NaN and a missing value are both NA, so they match each other only if match_na is true."""
    lib = arrow_library_any_schema
    datetime_index = index_type == "datetime"
    # The source swaps the target's NaN and missing value
    target = {"k": pa.array([1, 2, 3, 4]), "a": pa.array([1.0, np.nan, None, 4.0]), "b": pa.array([1, 2, 3, 4])}
    source = {"k": pa.array([2, 3]), "a": pa.array([None, np.nan]), "b": pa.array([20, 30])}
    expected = {**target, "b": pa.array([1, 20, 30, 4] if match_na else [1, 2, 3, 4])}
    if datetime_index:
        target = {"ts": ts(1, 2, 3, 4), **target}
        source = {"ts": ts(2, 3), **source}
        expected = {"ts": ts(1, 2, 3, 4), **expected}
    write_arrow(lib, "sym", pa.table(target), arrow_format, index_column=datetime_index)
    lib.merge(
        "sym",
        to_format(pa.table(source), arrow_format),
        index_column=datetime_index,
        strategy=MergeStrategy("update", "do_nothing"),
        on=["k", "a"],
        match_na=match_na,
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(pa.table(expected)))


@arrow_format_param
@pytest.mark.parametrize("match_na", [True, False], ids=["match_na_true", "match_na_false"])
@arrow_library_index_type_param
def test_multiple_sparse_source_rows_match_via_missing(arrow_library_any_schema, arrow_format, match_na, index_type):
    """Two missing source values both match a missing target value if match_na is true, which is rejected."""
    lib = arrow_library_any_schema
    datetime_index = index_type == "datetime"
    target = {"a": pa.array([None, "x", "y"]), "b": pa.array([1.0, 2.0, 3.0])}
    source = {"a": pa.array([None, None], type=pa.string()), "b": pa.array([10.0, 20.0])}
    if datetime_index:
        target = {"ts": ts(1, 2, 3), **target}
        source = {"ts": ts(1, 1), **source}
    write_arrow(lib, "sym", pa.table(target), arrow_format, index_column=datetime_index)
    merge_kwargs = dict(
        index_column=datetime_index, strategy=MergeStrategy("update", "do_nothing"), on=["a"], match_na=match_na
    )
    if match_na:
        with pytest.raises(UserInputException, match="Multiple source rows match the same target row"):
            lib.merge("sym", to_format(pa.table(source), arrow_format), **merge_kwargs)
    else:
        lib.merge("sym", to_format(pa.table(source), arrow_format), **merge_kwargs)
        polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(pa.table(target)))


# Merge with dynamic schema supports only datetime indexed data
@arrow_format_param
def test_rowrange_insert_sparse_source_all_inserted_present(arrow_library, arrow_format):
    """Row range insert with a sparse source whose inserted rows are all present."""
    lib = arrow_library
    target = pa.table({"a": pa.array([1, 2]), "s": pa.array(["x", "y"])})
    write_arrow(lib, "sym", target, arrow_format, index_column=False)
    # The only null source row is matched and not inserted, so every inserted value is present
    source = pa.table({"a": pa.array([1, 3, 4]), "s": pa.array([None, "z", "w"])})
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=False,
        strategy=MergeStrategy("do_nothing", "insert"),
        on=["a"],
    )
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data,
        pl.from_arrow(pa.table({"a": pa.array([1, 2, 3, 4]), "s": pa.array(["x", "y", "z", "w"])})),
    )


# Merge with dynamic schema supports only datetime indexed data
@arrow_format_param
def test_rowrange_insert_sparse_source_row_and_column_slicing(lmdb_library_factory, arrow_format):
    """Row range insert with a sparse source over several inserted row slices and column slices."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, columns_per_segment=2))
    target = pa.table({"a": pa.array([1]), "b": pa.array([1.0]), "c": pa.array(["c1"])})
    write_arrow(lib, "sym", target, arrow_format, index_column=False)
    # The five unmatched rows are inserted as two row slices of 3 and 2 rows, in two column slices. The second
    # inserted row slice of column "c" has only present values.
    source = pa.table(
        {
            "a": pa.array([2, 3, 4, 5, 6]),
            "b": pa.array([None, 3.0, None, None, 6.0]),
            "c": pa.array([None, "c3", None, "c5", "c6"]),
        }
    )
    lib.merge(
        "sym",
        to_format(source, arrow_format),
        index_column=False,
        strategy=MergeStrategy("do_nothing", "insert"),
        on=["a"],
    )
    expected = pa.table(
        {
            "a": pa.array([1, 2, 3, 4, 5, 6]),
            "b": pa.array([1.0, None, 3.0, None, None, 6.0]),
            "c": pa.array(["c1", None, "c3", None, "c5", "c6"]),
        }
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))
    lt = lib._dev_tools.library_tool()
    # The target row slice plus two inserted row slices, each in two column slices
    assert len(lt.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")) == 6


@dynamic_schema_param
@pytest.mark.parametrize("sparse_target", [False, True], ids=["dense_target", "sparse_target"])
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("update", "insert")],
    ids=["update", "update_insert"],
)
def test_string_encoding_error_reports_source_row(lmdb_library_factory, dynamic_schema, sparse_target, strategy):
    """The string encoding error reports the row of the whole source, also when the row falls in a processing group
    other than the first one.
    """
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    if sparse_target:
        target = pa.table({"ts": ts(1, 2, 3, 4, 5, 6), "s": pa.array([None, "b", None, "d", None, "f"])})
        write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    else:
        lib.write(
            "sym",
            pd.DataFrame(
                {"s": ["a", "b", "c", "d", "e", "f"]}, index=pd.date_range("2024-01-01", periods=6, name="ts")
            ),
        )
    # A lone surrogate cannot be encoded as UTF-8. Source row 3 falls in the second row slice.
    bad_string = b"\xff\xfe".decode("utf-8", "surrogateescape")
    source = pd.DataFrame({"s": ["A", "B", "C", bad_string]}, index=pd.date_range("2024-01-01", periods=4, name="ts"))
    with pytest.raises(UserInputException, match="row 3,"):
        lib.merge("sym", source, strategy=strategy)


# Merge with dynamic schema supports only datetime indexed data
@pytest.mark.parametrize(
    "lmdb_library_static_dynamic, timeseries",
    [("lmdb_library", True), ("lmdb_library_dynamic_schema", True), ("lmdb_library", False)],
    ids=["timeseries-static_schema", "timeseries-dynamic_schema", "rowrange-static_schema"],
    indirect=["lmdb_library_static_dynamic"],
)
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("update", "insert")],
    ids=["update", "update_insert"],
)
def test_merge_source_with_fortran_styled_columns_work(lmdb_library_static_dynamic, timeseries, strategy):
    """A DataFrame built from a 2D numpy array stores its columns in Fortran style."""
    lib = lmdb_library_static_dynamic
    index = pd.date_range("2024-01-01", periods=4, name="ts") if timeseries else None
    target = pd.DataFrame({"a": [0, 1, 2, 3], "b": [10, 11, 12, 13]}, index=index)
    lib.write("sym", target)
    source_index = pd.DatetimeIndex(["2024-01-02", "2024-01-05"], name="ts") if timeseries else None
    source = pd.DataFrame(np.array([[1, 100], [7, 200]]), columns=["a", "b"], index=source_index)
    assert not source["b"].to_numpy().flags["C_CONTIGUOUS"]
    lib.merge("sym", source, strategy=strategy, on=None if timeseries else ["a"])
    expected_index = pd.date_range("2024-01-01", periods=4, name="ts") if timeseries else None
    expected = pd.DataFrame({"a": [0, 1, 2, 3], "b": [10, 100, 12, 13]}, index=expected_index)
    if normalize_merge_action(strategy.not_matched_by_target) == MergeAction.INSERT:
        inserted_index = pd.DatetimeIndex(["2024-01-05"], name="ts") if timeseries else None
        expected = pd.concat([expected, pd.DataFrame({"a": [7], "b": [200]}, index=inserted_index)])
        if not timeseries:
            expected = expected.reset_index(drop=True)
    assert_frame_equal(lib.read("sym").data, expected)


# Merge with dynamic schema supports only datetime indexed data
@pytest.mark.parametrize("sparse_target", [False, True], ids=["dense_target", "sparse_target"])
def test_rowrange_update_insert_keeps_matching_string_column(arrow_library, sparse_target):
    """The columns used for matching keep the target values when matched rows are updated. With match_na=True the
    source NaN matches the target's missing value, which must not be overwritten.
    """
    lib = arrow_library
    if sparse_target:
        write_arrow(
            lib, "sym", pa.table({"k": pa.array(["x", None]), "v": pa.array([1, 2])}), OutputFormat.PYARROW, False
        )
    else:
        lib.write("sym", pd.DataFrame({"k": ["x", None], "v": [1, 2]}))
    source = pd.DataFrame({"k": [np.nan, "q"], "v": [20, 30]})
    lib.merge("sym", source, strategy=MergeStrategy("update", "insert"), on=["k"], match_na=True)
    result = lib.read("sym", output_format="pandas").data
    assert_frame_equal(result, pd.DataFrame({"k": ["x", None, "q"], "v": [1, 20, 30]}))
    # assert_frame_equal treats None and NaN as equal, so check that the target's None was not replaced by NaN
    assert result["k"][1] is None


@dynamic_schema_param
@arrow_format_param
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("update", "insert")],
    ids=["update", "update_insert"],
)
def test_update_sparse_target_trailing_and_fully_missing_slice(
    lmdb_library_factory, dynamic_schema, arrow_format, strategy
):
    """Updates reach target rows after the last present value of a row slice, including a row slice with no values."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    # Row slices [1, 2], [3, 4] and [5, 6]. The first and the last end with a missing value, the second has none.
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5, 6),
            "a": pa.array([1.0, None, None, None, 5.0, None]),
            "s": pa.array(["t1", None, None, None, "t5", None]),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    source = pa.table(
        {"ts": ts(2, 3, 4, 6), "a": pa.array([20.0, 30.0, 40.0, 60.0]), "s": pa.array(["s2", "s3", "s4", "s6"])}
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy)
    expected = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5, 6),
            "a": pa.array([1.0, 20.0, 30.0, 40.0, 5.0, 60.0]),
            "s": pa.array(["t1", "s2", "s3", "s4", "t5", "s6"]),
        }
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@arrow_library_index_type_param
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("do_nothing", "insert"), MergeStrategy("update", "insert")],
    ids=["update", "insert", "update_insert"],
)
def test_merge_all_missing_source_column(arrow_library_any_schema, arrow_format, index_type, strategy):
    """A source column without any values updates matched rows to missing and inserts missing values."""
    lib = arrow_library_any_schema
    datetime_index = index_type == "datetime"
    target = {"k": pa.array([1, 2, 3]), "a": pa.array([1.0, 2.0, 3.0]), "s": pa.array(["x", "y", "z"])}
    # Typed nulls, an untyped all-null column has the Arrow null type which cannot be written
    source = {
        "k": pa.array([2, 4]),
        "a": pa.array([None, None], type=pa.float64()),
        "s": pa.array([None, None], type=pa.string()),
    }
    update = normalize_merge_action(strategy.matched) == MergeAction.UPDATE
    insert = normalize_merge_action(strategy.not_matched_by_target) == MergeAction.INSERT
    expected_a = [1.0, None if update else 2.0, 3.0] + ([None] if insert else [])
    expected_s = ["x", None if update else "y", "z"] + ([None] if insert else [])
    expected = {
        "k": pa.array([1, 2, 3, 4] if insert else [1, 2, 3]),
        "a": pa.array(expected_a, type=pa.float64()),
        "s": pa.array(expected_s, type=pa.string()),
    }
    if datetime_index:
        target = {"ts": ts(1, 2, 3), **target}
        source = {"ts": ts(2, 4), **source}
        expected = {"ts": ts(1, 2, 3, 4) if insert else ts(1, 2, 3), **expected}
    write_arrow(lib, "sym", pa.table(target), arrow_format, index_column=datetime_index)
    lib.merge(
        "sym",
        to_format(pa.table(source), arrow_format),
        index_column=datetime_index,
        strategy=strategy,
        on=None if datetime_index else ["k"],
    )
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(pa.table(expected)))


@dynamic_schema_param
@arrow_format_param
@pytest.mark.parametrize(
    "strategy, expected_days, expected_a, expected_s",
    [
        (
            MergeStrategy("update", "do_nothing"),
            (1, 3, 5, 7, 9, 11),
            [1.0, 3.0, None, 70.0, 9.0, 11.0],
            ["a", "b", None, "s7", "e", "f"],
        ),
        (
            MergeStrategy("update", "insert"),
            (1, 3, 5, 6, 7, 9, 11),
            [1.0, 3.0, None, 60.0, 70.0, 9.0, 11.0],
            ["a", "b", None, "s6", "s7", "e", "f"],
        ),
    ],
    ids=["update", "update_insert"],
)
def test_merge_target_column_missing_in_whole_row_slice(
    lmdb_library_factory, dynamic_schema, arrow_format, strategy, expected_days, expected_a, expected_s
):
    """The target column has no values in a whole row slice. A null source value keeps a row missing, an inserted and
    an updated value make the row slice partially present.
    """
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=dynamic_schema))
    # Row slices [1, 3], [5, 7] and [9, 11]. The second has no values.
    target = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "a": pa.array([1.0, 3.0, None, None, 9.0, 11.0]),
            "s": pa.array(["a", "b", None, None, "e", "f"]),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    source = pa.table({"ts": ts(5, 6, 7), "a": pa.array([None, 60.0, 70.0]), "s": pa.array([None, "s6", "s7"])})
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy)
    expected = pa.table({"ts": ts(*expected_days), "a": pa.array(expected_a), "s": pa.array(expected_s)})
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@pytest.mark.parametrize(
    "target_values, value_type",
    [(pa.array([1.0, None, 3.0]), pa.float64()), (pa.array(["x", None, "z"]), pa.string())],
    ids=["float", "string"],
)
def test_merge_column_becomes_all_missing(arrow_library_any_schema, arrow_format, target_values, value_type):
    """Two updates with null values and an insertion of a null value leave the column without any values."""
    lib = arrow_library_any_schema
    write_arrow(lib, "sym", pa.table({"ts": ts(1, 2, 3), "a": target_values}), arrow_format, index_column=True)
    source = pa.table({"ts": ts(1, 3, 4), "a": pa.array([None] * 3, type=value_type)})
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=MergeStrategy("update", "insert"))
    expected = pa.table({"ts": ts(1, 2, 3, 4), "a": pa.array([None] * 4, type=value_type)})
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("update", "insert")],
    ids=["update", "update_insert"],
)
def test_update_sparse_target_with_pandas_nan(arrow_library_any_schema, strategy):
    """A pandas NaN or None updating a missing value of an Arrow target is stored as NaN or None, not as missing."""
    lib = arrow_library_any_schema
    target = pa.table({"ts": ts(1, 2, 3), "s": pa.array(["a", None, "c"]), "f": pa.array([1.0, None, 3.0])})
    write_arrow(lib, "sym", target, OutputFormat.PYARROW, index_column=True)
    source = pd.DataFrame(
        {"s": np.array([None, np.nan], dtype=object), "f": [10.0, np.nan]},
        index=pd.DatetimeIndex([pd.Timestamp(2024, 1, 1), pd.Timestamp(2024, 1, 2)], name="ts"),
    )
    lib.merge("sym", source, strategy=strategy)
    result = lib.read("sym", output_format="pandas").data
    expected = pd.DataFrame(
        {"s": [None, np.nan, "c"], "f": [10.0, np.nan, 3.0]},
        index=pd.DatetimeIndex([pd.Timestamp(2024, 1, day) for day in (1, 2, 3)], name="ts"),
    )
    assert_frame_equal(result, expected)
    # assert_frame_equal treats None and NaN as equal
    assert result["s"].iloc[0] is None
    assert isinstance(result["s"].iloc[1], float) and np.isnan(result["s"].iloc[1])
    polars_f = lib.read("sym", output_format="polars").data["f"]
    assert polars_f.is_nan()[1] and not polars_f.is_null()[1]


@arrow_format_param
@pytest.mark.parametrize("upsert", [False, True])
@pytest.mark.parametrize("source_index", [[None, 2, 3], [None, None]], ids=["leading_nat", "all_nat"])
def test_merge_rejects_nat_in_source_index(lmdb_library_static_dynamic, arrow_format, upsert, source_index):
    lib = lmdb_library_static_dynamic
    nat = np.iinfo(np.int64).min
    if not upsert:
        write_arrow(
            lib, "sym", pa.table({"ts": ts(1, 2, 3), "a": pa.array([1, 2, 3])}), arrow_format, index_column=True
        )
    index_values = [nat if day is None else pd.Timestamp(2024, 1, day).value for day in source_index]
    source = pa.table(
        {
            "ts": pa.array(index_values, type=pa.int64()).cast(pa.timestamp("ns")),
            "a": pa.array(range(len(source_index))),
        }
    )
    with pytest.raises(UserInputException, match="NaT"):
        lib.merge(
            "sym",
            to_format(source, arrow_format),
            index_column=True,
            strategy=MergeStrategy("update", "insert"),
            upsert=upsert,
        )


########################################################################################
################################## DYNAMIC SCHEMA ######################################
########################################################################################

# Only datetime indexed data can be merged with dynamic schema. Targets, sources and expected results are Arrow tables
# whose first column "ts" is the index. A test runs with pandas data read back as pandas or with polars data read back
# as polars.
data_format_param = pytest.mark.parametrize(
    "data_format", [OutputFormat.PANDAS, OutputFormat.POLARS], ids=["pandas", "polars"]
)
merge_strategy_param = pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("do_nothing", "insert"), MergeStrategy("update", "insert")],
    ids=["update", "insert", "update_insert"],
)
on_param = pytest.mark.parametrize("on", [[], ["k"]], ids=["on_index", "on_index_and_k"])
on_column_location_param = pytest.mark.parametrize(
    "location", ["not_in_source", "not_in_target", "in_some_target_segments"]
)


def updates(strategy: MergeStrategy) -> bool:
    return normalize_merge_action(strategy.matched) == MergeAction.UPDATE


def inserts(strategy: MergeStrategy) -> bool:
    return normalize_merge_action(strategy.not_matched_by_target) == MergeAction.INSERT


def to_data_format(table: pa.Table, data_format: OutputFormat) -> Union[pd.DataFrame, pl.DataFrame]:
    if data_format == OutputFormat.PANDAS:
        return table.to_pandas().set_index("ts")
    return pl.from_arrow(table)


def write_segments(lib, symbol: str, segments: List[pa.Table], data_format: OutputFormat):
    """Writes the first table and appends the others, so that each table is one row slice."""
    index_column = data_format != OutputFormat.PANDAS
    lib.write(symbol, to_data_format(segments[0], data_format), index_column=index_column)
    for segment in segments[1:]:
        lib.append(symbol, to_data_format(segment, data_format), index_column=index_column)


def merge_table(lib, symbol: str, source: pa.Table, data_format: OutputFormat, **kwargs):
    return lib.merge(
        symbol, to_data_format(source, data_format), index_column=data_format != OutputFormat.PANDAS, **kwargs
    )


def backfilled_pandas(table: pa.Table) -> pd.DataFrame:
    """The pandas DataFrame ArcticDB returns for table. A missing value is read as 0 in an integer column, NaN in a
    float column, None in a string column and False in a bool column."""
    columns = {}
    for name, column in zip(table.column_names, table.columns):
        if pa.types.is_integer(column.type):
            column = column.fill_null(0)
        elif pa.types.is_boolean(column.type):
            column = column.fill_null(False)
        columns[name] = column.to_pandas()
    return pd.DataFrame(columns).set_index("ts")


def assert_merge_result(lib, symbol: str, data_format: OutputFormat, expected: pa.Table):
    """Pandas data is read back as pandas, polars data as polars. Nulls in expected are missing values."""
    if data_format == OutputFormat.PANDAS:
        assert_frame_equal(lib.read(symbol, output_format=OutputFormat.PANDAS).data, backfilled_pandas(expected))
    else:
        polars.testing.assert_frame_equal(
            lib.read(symbol, output_format=OutputFormat.POLARS).data, pl.from_arrow(expected)
        )


def latest_index_key(lib, symbol: str):
    index_keys = lib._dev_tools.library_tool().find_keys_for_symbol(KeyType.TABLE_INDEX, symbol)
    return max(index_keys, key=lambda key: key.version_id)


def stored_fields(lib, symbol: str) -> List[Tuple[str, DataType]]:
    """Name and type of each field in the descriptor of the latest index key."""
    descriptor = lib._dev_tools.library_tool().read_timeseries_descriptor(latest_index_key(lib, symbol))
    return [(field.name, field.type.data_type()) for field in descriptor.fields]


def segment_fields(lib, symbol: str) -> List[List[Tuple[str, DataType]]]:
    """Name and type of each field of every data segment of the latest version, in row order."""
    lib_tool = lib._dev_tools.library_tool()
    return [
        [(field.name, field.type.data_type()) for field in lib_tool.read_descriptor(key).fields()]
        for key in lib_tool.read_to_keys(latest_index_key(lib, symbol))
    ]


def assert_merge_rejected(lib, symbol: str, source: pa.Table, exception, message: str, **kwargs):
    """Merging pandas data raises and leaves the latest version, its data and its descriptor as they were."""
    before = lib.read(symbol, output_format=OutputFormat.PANDAS)
    fields_before = stored_fields(lib, symbol)
    with pytest.raises(exception, match=message):
        merge_table(lib, symbol, source, OutputFormat.PANDAS, **kwargs)
    after = lib.read(symbol, output_format=OutputFormat.PANDAS)
    assert after.version == before.version
    assert_frame_equal(after.data, before.data, check_exact=True)
    assert stored_fields(lib, symbol) == fields_before


def on_column_mismatch_data(location: str) -> Tuple[List[pa.Table], pa.Table]:
    """Target segments and source of a merge on "k", a float column with missing values that is not in the source,
    not in the target or only in the first of two target segments."""
    if location == "not_in_source":
        target = [
            pa.table({"ts": ts(1, 2, 3, 4), "k": pa.array([1.0, None, 3.0, None]), "v": pa.array([1.0, 2.0, 3.0, 4.0])})
        ]
        source = pa.table({"ts": ts(2, 3, 5), "v": pa.array([20.0, 30.0, 50.0])})
    elif location == "not_in_target":
        target = [pa.table({"ts": ts(1, 2, 3, 4), "v": pa.array([1.0, 2.0, 3.0, 4.0])})]
        source = pa.table({"ts": ts(2, 3, 5), "k": pa.array([None, 30.0, None]), "v": pa.array([20.0, 30.0, 50.0])})
    else:
        target = [
            pa.table({"ts": ts(1, 2, 3), "k": pa.array([1.0, None, 3.0]), "v": pa.array([1.0, 2.0, 3.0])}),
            pa.table({"ts": ts(10, 11, 12), "v": pa.array([4.0, 5.0, 6.0])}),
        ]
        source = pa.table(
            {
                "ts": ts(2, 3, 4, 10, 11),
                "k": pa.array([None, 3.0, 9.0, None, 7.0]),
                "v": pa.array([20.0, 30.0, 40.0, 100.0, 110.0]),
            }
        )
    return target, source


@on_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_target_column_not_in_source(lmdb_library_dynamic_schema, on, data_format, strategy):
    """Target columns that are not in the source become missing in updated and inserted rows and keep their values in
    all other rows."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4),
            "k": pa.array([1, 2, 3, 4], type=pa.int64()),
            "v": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64()),
            "int": pa.array([10, 20, 30, 40], type=pa.int64()),
            "float": pa.array([1.5, 2.5, 3.5, 4.5], type=pa.float64()),
            "string": pa.array(["a", "b", "c", "d"], type=pa.string()),
            "bool": pa.array([True, True, True, True], type=pa.bool_()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    fields_before = stored_fields(lib, "sym")
    # Day 2 always matches, day 3 matches only when k is not in on, day 5 never matches
    source = pa.table(
        {
            "ts": ts(2, 3, 5),
            "k": pa.array([2, 33, 5], type=pa.int64()),
            "v": pa.array([20.0, 30.0, 50.0], type=pa.float64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=on)

    day_3_matches = on == []
    rows = [(1, 1, 1.0, 10, 1.5, "a", True)]
    rows.append((2, 2, 20.0, None, None, None, None) if updates(strategy) else (2, 2, 2.0, 20, 2.5, "b", True))
    if day_3_matches and updates(strategy):
        rows.append((3, 33, 30.0, None, None, None, None))
    else:
        rows.append((3, 3, 3.0, 30, 3.5, "c", True))
    if not day_3_matches and inserts(strategy):
        rows.append((3, 33, 30.0, None, None, None, None))
    rows.append((4, 4, 4.0, 40, 4.5, "d", True))
    if inserts(strategy):
        rows.append((5, 5, 50.0, None, None, None, None))
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=target.schema)

    assert stored_fields(lib, "sym") == fields_before
    assert_merge_result(lib, "sym", data_format, expected)
    if data_format == OutputFormat.PANDAS:
        # assert_frame_equal treats None and NaN as equal
        result = lib.read("sym", output_format=OutputFormat.PANDAS).data
        assert [value is None for value in result["string"]] == expected["string"].is_null().to_pylist()


@on_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_source_column_not_in_target(lmdb_library_dynamic_schema, on, data_format, strategy):
    """Columns only the source has are added after the target columns. They have values only in updated and inserted
    rows."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4),
            "k": pa.array([1, 2, 3, 4], type=pa.int64()),
            "v": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    fields_before_merge = stored_fields(lib, "sym")
    source = pa.table(
        {
            "ts": ts(2, 3, 5),
            "k": pa.array([2, 30, 5], type=pa.int64()),
            "v": pa.array([20.0, 30.0, 50.0], type=pa.float64()),
            "new_int": pa.array([200, 300, 500], type=pa.int64()),
            "new_float": pa.array([2.5, 3.5, 5.5], type=pa.float64()),
            "new_string": pa.array(["b", "c", "e"], type=pa.string()),
            "new_bool": pa.array([True, True, True], type=pa.bool_()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=on)

    assert stored_fields(lib, "sym") == fields_before_merge + [
        ("new_int", DataType.INT64),
        ("new_float", DataType.FLOAT64),
        ("new_string", DataType.UTF_DYNAMIC64),
        ("new_bool", DataType.BOOL8),
    ]

    target_1, target_2, target_3, target_4 = target.to_pylist()
    source_2, source_3, source_5 = source.to_pylist()
    # Day 2 always matches, day 3 matches only on the index, day 5 never matches
    day_3_matches = not on
    expected_rows = [target_1, source_2 if updates(strategy) else target_2]
    expected_rows.append(source_3 if day_3_matches and updates(strategy) else target_3)
    if not day_3_matches and inserts(strategy):
        expected_rows.append(source_3)
    expected_rows.append(target_4)
    if inserts(strategy):
        expected_rows.append(source_5)
    # Target rows do not have the new columns, from_pylist makes them null
    assert_merge_result(lib, "sym", data_format, pa.Table.from_pylist(expected_rows, schema=source.schema))

    if data_format == OutputFormat.PANDAS:
        # assert_frame_equal treats None and NaN as equal
        assert lib.read("sym", output_format=OutputFormat.PANDAS).data["new_string"].iloc[0] is None


@on_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_global_type_promotion(lmdb_library_dynamic_schema, on, data_format, strategy):
    """Source and target have the same columns with different types. Each column gets the common type of the two."""
    lib = lmdb_library_dynamic_schema
    # In each column the values of the two sides together fit only in the promoted type
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4),
            "k": pa.array([1, 2, 3, 4], type=pa.int64()),
            "a": pa.array([-128, 2, 3, 127], type=pa.int8()),
            "b": pa.array([1.5, 2.5, 3.5, -4.5], type=pa.float32()),
            "c": pa.array([65535, 2, 3, 40000], type=pa.uint16()),
            "d": pa.array([2**32 - 1, 2, 3, 2**31], type=pa.uint32()),
            "e": pa.array([-(2**31), 2, 3, 2**31 - 1], type=pa.int32()),
            "f": pa.array([-128, -2, -3, -4], type=pa.int8()),
        }
    )
    source = pa.table(
        {
            "ts": ts(2, 3, 5),
            "k": pa.array([2, 30, 5], type=pa.int64()),
            "a": pa.array([-32768, 300, 32767], type=pa.int16()),
            "b": pa.array([1e300, -1e300, 1e200], type=pa.float64()),
            "c": pa.array([0.25, -30.5, 50.75], type=pa.float32()),
            "d": pa.array([-(2**40), -30, 2**40], type=pa.int64()),
            "e": pa.array([200, 230, 255], type=pa.uint8()),
            "f": pa.array([200, 230, 255], type=pa.uint8()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=on)

    assert stored_fields(lib, "sym") == [
        ("ts", DataType.NANOSECONDS_UTC64),
        ("k", DataType.INT64),
        ("a", DataType.INT16),
        ("b", DataType.FLOAT64),
        ("c", DataType.FLOAT32),
        ("d", DataType.INT64),
        ("e", DataType.INT32),
        ("f", DataType.INT16),
    ]

    promoted_schema = pa.schema(
        {
            "ts": pa.timestamp("ns"),
            "k": pa.int64(),
            "a": pa.int16(),
            "b": pa.float64(),
            "c": pa.float32(),
            "d": pa.int64(),
            "e": pa.int32(),
            "f": pa.int16(),
        }
    )
    # Day 2 always matches, day 3 matches only on the index, day 5 never matches
    day_3_matches = not on
    rows = [
        target.slice(0, 1),
        source.slice(0, 1) if updates(strategy) else target.slice(1, 1),
        source.slice(1, 1) if updates(strategy) and day_3_matches else target.slice(2, 1),
    ]
    if inserts(strategy) and not day_3_matches:
        rows.append(source.slice(1, 1))
    rows.append(target.slice(3, 1))
    if inserts(strategy):
        rows.append(source.slice(2, 1))
    expected = pa.concat_tables([row.cast(promoted_schema) for row in rows]).combine_chunks()
    assert_merge_result(lib, "sym", data_format, expected)


@on_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_local_type_promotion(lmdb_library_dynamic_schema, on, data_format, strategy):
    """A rewritten row slice stores the common type of its own type and the source type if that type promotes to the
    global type, otherwise the global type. The row slice which is not rewritten keeps its types."""
    lib = lmdb_library_dynamic_schema
    first_segment = pa.table(
        {
            "ts": ts(1, 2, 3),
            "k": pa.array([1, 2, 3], type=pa.int64()),
            "a": pa.array([-1, -2, -3], type=pa.int8()),
            "b": pa.array([1.5, 2.5, 3.5], type=pa.float32()),
            "c": pa.array([-10, -20, -30], type=pa.int16()),
        }
    )
    second_segment = pa.table(
        {
            "ts": ts(10, 11, 12),
            "k": pa.array([10, 11, 12], type=pa.int64()),
            "a": pa.array([2**40, 11, 12], type=pa.int64()),
            "b": pa.array([10.1, 11.1, 12.1], type=pa.float64()),
            "c": pa.array([10.5, 11.5, 12.5], type=pa.float32()),
        }
    )
    write_segments(lib, "sym", [first_segment, second_segment], data_format)
    index_and_k = [("ts", DataType.NANOSECONDS_UTC64), ("k", DataType.INT64)]
    global_fields = index_and_k + [("a", DataType.INT64), ("b", DataType.FLOAT64), ("c", DataType.FLOAT32)]
    assert stored_fields(lib, "sym") == global_fields

    # Days 2 and 3 match on the index, only day 2 matches on the index and k
    source = pa.table(
        {
            "ts": ts(2, 3, 4),
            "k": pa.array([2, 30, 4], type=pa.int64()),
            "a": pa.array([200, 300, -400], type=pa.int16()),
            "b": pa.array([20, -30, 40], type=pa.int8()),
            "c": pa.array([40000, 50000, 60000], type=pa.uint16()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=on)

    # int16 and uint16 have the common type int32, which does not promote to float32
    assert stored_fields(lib, "sym") == global_fields
    assert segment_fields(lib, "sym") == [
        index_and_k + [("a", DataType.INT16), ("b", DataType.FLOAT32), ("c", DataType.FLOAT32)],
        global_fields,
    ]

    # Rows are (day, k, a, b, c)
    rows = [
        (1, 1, -1, 1.5, -10),
        (2, 2, 200, 20, 40000) if updates(strategy) else (2, 2, -2, 2.5, -20),
        (3, 30, 300, -30, 50000) if updates(strategy) and not on else (3, 3, -3, 3.5, -30),
    ]
    if inserts(strategy):
        if on:
            rows.append((3, 30, 300, -30, 50000))
        rows.append((4, 4, -400, 40, 60000))
    rows += [(10, 10, 2**40, 10.1, 10.5), (11, 11, 11, 11.1, 11.5), (12, 12, 12, 12.1, 12.5)]
    days, k, a, b, c = zip(*rows)
    expected = pa.table(
        {
            "ts": ts(*days),
            "k": pa.array(k, type=pa.int64()),
            "a": pa.array(a, type=pa.int64()),
            "b": pa.array(b, type=pa.float64()),
            "c": pa.array(c, type=pa.float32()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)


@merge_strategy_param
@pytest.mark.parametrize("on", [[], ["v"]], ids=["on_index", "on_index_and_v"])
@pytest.mark.parametrize(
    "target_values, source_values",
    [
        (pa.array([1, 2, 3], type=pa.int64()), pa.array(["2", "3", "4"], type=pa.string())),
        (pa.array(["1", "2", "3"], type=pa.string()), pa.array([2.0, 3.0, 4.0], type=pa.float64())),
        (pa.array([1, 2, 3], type=pa.int64()), pa.array([2, 3, 4], type=pa.uint64())),
        (pa.array([True, False, True], type=pa.bool_()), pa.array([0, 1, 4], type=pa.int64())),
        (ts(1, 2, 3), pa.array([2, 3, 4], type=pa.int64())),
    ],
    ids=["int64_string", "string_float64", "int64_uint64", "bool_int64", "timestamp_int64"],
)
def test_dynamic_schema_incompatible_types(lmdb_library_dynamic_schema, strategy, on, target_values, source_values):
    """Merging a column whose target and source types have no common type throws and leaves the symbol unchanged."""
    lib = lmdb_library_dynamic_schema
    target = pa.table({"ts": ts(1, 2, 3), "a": pa.array([1.0, 2.0, 3.0]), "v": target_values})
    write_segments(lib, "sym", [target], OutputFormat.PANDAS)
    fields_before_merge = stored_fields(lib, "sym")
    # Days 2 and 3 are in the target, day 4 is not
    source = pa.table({"ts": ts(2, 3, 4), "a": pa.array([20.0, 30.0, 40.0]), "v": source_values})
    with pytest.raises(SchemaException, match="no common type for column"):
        merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=on)
    assert lib.read("sym").version == 0
    assert_merge_result(lib, "sym", OutputFormat.PANDAS, target)
    assert stored_fields(lib, "sym") == fields_before_merge


@merge_strategy_param
@pytest.mark.parametrize("source_location", ["overlaps_target", "after_target"])
@pytest.mark.parametrize("role", ["data_column", "on_column"])
@pytest.mark.parametrize(
    "target_type, source_type",
    [
        ("int64", "float32"),
        ("int64", "float64"),
        ("uint64", "float32"),
        ("uint64", "float64"),
        ("float32", "int64"),
        ("float64", "int64"),
        ("float32", "uint64"),
        ("float64", "uint64"),
        ("int64", "uint64"),
        ("uint64", "int64"),
        ("uint64", "int32"),
        ("int32", "uint64"),
        ("uint64", "int8"),
        ("int16", "uint64"),
    ],
)
def test_dynamic_schema_lossy_type_pair_throws(
    lmdb_library_dynamic_schema, strategy, target_type, source_type, role, source_location
):
    """A 64 bit integer column cannot be merged with a type that would make the result inexact. Only the descriptors are
    checked, so it does not matter which rows the source has."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3], type=pa.int64()), "x": pa.array([1, 2, 3], type=target_type)}
    )
    write_segments(lib, "sym", [target], OutputFormat.PANDAS)
    # When the source overlaps the target day 2 matches, day 3 has different k and x and day 4 is not in the target
    source = pa.table(
        {
            "ts": ts(2, 3, 4) if source_location == "overlaps_target" else ts(10, 11, 12),
            "k": pa.array([2, 30, 4], type=pa.int64()),
            "x": pa.array([2, 30, 4], type=source_type),
        }
    )
    if "float" not in target_type and "float" not in source_type:
        exception, message = SchemaException, "no common type for column"
    elif role == "on_column":
        exception, message = UserInputException, "cannot be matched against a floating point column"
    else:
        exception, message = SchemaException, "which cannot hold every 64 bit integer"
    on = ["x"] if role == "on_column" else ["k"]
    assert_merge_rejected(lib, "sym", source, exception, message, strategy=strategy, on=on)


@merge_strategy_param
def test_dynamic_schema_match_on_float_overlapping_int64_segment_throws(lmdb_library_dynamic_schema, strategy):
    """The descriptor type of k is float64, the same as in the source, but the source overlaps the row slice where k is
    int64."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3], type=pa.int64()), "v": pa.array([1.0, 2.0, 3.0])}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10.0, 11.0, 12.0]), "v": pa.array([4.0, 5.0, 6.0])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    source = pa.table({"ts": ts(2, 3), "k": pa.array([2.0, 30.0]), "v": pa.array([20.0, 30.0])})
    message = "cannot be matched against a floating point column"
    assert_merge_rejected(lib, "sym", source, UserInputException, message, strategy=strategy, on=["k"])


@merge_strategy_param
def test_dynamic_schema_match_on_float_skips_int64_segment(lmdb_library_dynamic_schema, strategy):
    """The source does not overlap the row slice where k is int64, so that row slice is not compared."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3], type=pa.int64()), "v": pa.array([1.0, 2.0, 3.0])}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10.0, 11.0, 12.0]), "v": pa.array([4.0, 5.0, 6.0])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    # Days 10 and 12 match, day 11 has a different k
    source = pa.table({"ts": ts(10, 11, 12), "k": pa.array([10.0, 11.5, 12.0]), "v": pa.array([40.0, 50.0, 60.0])})
    merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
    first, last = (40.0, 60.0) if updates(strategy) else (4.0, 6.0)
    if inserts(strategy):
        expected = pa.table(
            {
                "ts": ts(1, 2, 3, 10, 11, 11, 12),
                "k": pa.array([1.0, 2.0, 3.0, 10.0, 11.0, 11.5, 12.0]),
                "v": pa.array([1.0, 2.0, 3.0, first, 5.0, 50.0, last]),
            }
        )
    else:
        expected = pa.table(
            {
                "ts": ts(1, 2, 3, 10, 11, 12),
                "k": pa.array([1.0, 2.0, 3.0, 10.0, 11.0, 12.0]),
                "v": pa.array([1.0, 2.0, 3.0, first, 5.0, last]),
            }
        )
    assert_merge_result(lib, "sym", OutputFormat.PANDAS, expected)
    assert dict(segment_fields(lib, "sym")[0])["k"] == DataType.INT64


def version_and_index_key_counts(lib, symbol: str) -> List[int]:
    lib_tool = lib._dev_tools.library_tool()
    return [len(lib_tool.find_keys_for_symbol(key_type, symbol)) for key_type in (KeyType.VERSION, KeyType.TABLE_INDEX)]


@merge_strategy_param
@pytest.mark.parametrize("float_matching", ["strict", "permissive"])
def test_dynamic_schema_float_matching_float32_source(lmdb_library_dynamic_schema, float_matching, strategy):
    """The descriptor type of k is float64 and the source has float32."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {"ts": ts(1, 2, 3), "k": pa.array([0.1, 0.5, 0.25], type=pa.float64()), "v": pa.array([1.0, 2.0, 3.0])}
    )
    write_segments(lib, "sym", [target], OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    assert dict(fields_before)["k"] == DataType.FLOAT64
    source = pa.table(
        {"ts": ts(1, 2, 4), "k": pa.array([0.1, 0.5, 0.75], type=pa.float32()), "v": pa.array([10.0, 20.0, 40.0])}
    )
    merge_args = {"strategy": strategy, "on": ["k"], "float_matching": float_matching}
    if float_matching == "strict":
        keys_before = version_and_index_key_counts(lib, "sym")
        message = "float32 and float64 columns are not compared by default"
        assert_merge_rejected(lib, "sym", source, UserInputException, message, **merge_args)
        assert version_and_index_key_counts(lib, "sym") == keys_before
        return

    merge_table(lib, "sym", source, OutputFormat.PANDAS, **merge_args)
    float32_0_1 = float(np.float32(0.1))
    assert float32_0_1 != 0.1
    # Day 1 does not match because float32(0.1) != float64(0.1), day 2 matches because 0.5 is the same in both types.
    # Day 4 is not in the target. Rows are (day, k, v).
    rows = [
        (1, 0.1, 1.0),
        *([(1, float32_0_1, 10.0)] if inserts(strategy) else []),
        (2, 0.5, 20.0 if updates(strategy) else 2.0),
        (3, 0.25, 3.0),
        *([(4, 0.75, 40.0)] if inserts(strategy) else []),
    ]
    days, k, v = zip(*rows)
    expected = pa.table({"ts": ts(*days), "k": pa.array(k), "v": pa.array(v)})
    # The default tolerance of assert_frame_equal does not tell float32(0.1) from float64(0.1)
    result = lib.read("sym", output_format=OutputFormat.PANDAS).data
    assert_frame_equal(result, backfilled_pandas(expected), check_exact=True)
    assert stored_fields(lib, "sym") == fields_before


@merge_strategy_param
@pytest.mark.parametrize("float_matching", ["strict", "permissive"])
def test_dynamic_schema_float_matching_float32_row_slice(lmdb_library_dynamic_schema, float_matching, strategy):
    """The descriptor type of k is float64, the same as in the source, but the source overlaps the row slice where k is
    float32."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table(
            {"ts": ts(1, 2, 3), "k": pa.array([0.1, 0.5, 0.25], type=pa.float32()), "v": pa.array([1.0, 2.0, 3.0])}
        ),
        pa.table(
            {"ts": ts(10, 11, 12), "k": pa.array([0.1, 0.5, 0.25], type=pa.float64()), "v": pa.array([4.0, 5.0, 6.0])}
        ),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    assert dict(fields_before)["k"] == DataType.FLOAT64
    assert [dict(fields)["k"] for fields in segment_fields(lib, "sym")] == [DataType.FLOAT32, DataType.FLOAT64]
    source = pa.table(
        {"ts": ts(1, 2, 4), "k": pa.array([0.1, 0.5, 0.75], type=pa.float64()), "v": pa.array([10.0, 20.0, 40.0])}
    )
    merge_args = {"strategy": strategy, "on": ["k"], "float_matching": float_matching}
    if float_matching == "strict":
        keys_before = version_and_index_key_counts(lib, "sym")
        message = "float32 and float64 columns are not compared by default"
        assert_merge_rejected(lib, "sym", source, UserInputException, message, **merge_args)
        assert version_and_index_key_counts(lib, "sym") == keys_before
        return

    merge_table(lib, "sym", source, OutputFormat.PANDAS, **merge_args)
    float32_0_1 = float(np.float32(0.1))
    assert float32_0_1 != 0.1
    # Day 1 does not match because float32(0.1) != float64(0.1), day 2 matches because 0.5 is the same in both types.
    # Day 4 is not in the target. Rows are (day, k, v).
    rows = [
        (1, float32_0_1, 1.0),
        *([(1, 0.1, 10.0)] if inserts(strategy) else []),
        (2, 0.5, 20.0 if updates(strategy) else 2.0),
        (3, 0.25, 3.0),
        *([(4, 0.75, 40.0)] if inserts(strategy) else []),
        (10, 0.1, 4.0),
        (11, 0.5, 5.0),
        (12, 0.25, 6.0),
    ]
    days, k, v = zip(*rows)
    expected = pa.table({"ts": ts(*days), "k": pa.array(k), "v": pa.array(v)})
    # The default tolerance of assert_frame_equal does not tell float32(0.1) from float64(0.1)
    result = lib.read("sym", output_format=OutputFormat.PANDAS).data
    assert_frame_equal(result, backfilled_pandas(expected), check_exact=True)
    assert stored_fields(lib, "sym") == fields_before


@merge_strategy_param
@pytest.mark.parametrize(
    "target_type, source_type, stored_type",
    [
        ("int32", "float32", "float64"),
        ("float32", "int32", "float64"),
        ("uint32", "float64", "float64"),
        ("float64", "uint32", "float64"),
        ("int64", "int32", "int64"),
        ("int32", "int64", "int64"),
        ("uint64", "uint32", "uint64"),
        ("uint32", "uint64", "uint64"),
    ],
)
def test_dynamic_schema_exact_type_pair(lmdb_library_dynamic_schema, strategy, target_type, source_type, stored_type):
    """Types whose common type holds every value of both are merged without changing any value."""
    lib = lmdb_library_dynamic_schema
    # 2**24 + 1 is not exact in float32, 2**53 + 1 is not exact in float64
    values = {
        "int32": [-(2**31), 2**31 - 1, 2**24 + 1],
        "uint32": [2**32 - 1, 2**31 + 1, 2**24 + 1],
        "int64": [-(2**63), 2**63 - 1, 2**53 + 1],
        "uint64": [2**64 - 1, 2**63 + 1, 2**53 + 1],
        "float32": [0.1, float(np.finfo(np.float32).max), float(np.finfo(np.float32).min)],
        "float64": [0.1, np.finfo(np.float64).max, np.finfo(np.float64).min],
    }
    target = pa.table(
        {
            "ts": ts(1, 2, 3),
            "k": pa.array([1, 2, 3], type=pa.int64()),
            "x": pa.array(values[target_type], type=target_type),
        }
    )
    write_segments(lib, "sym", [target], OutputFormat.PANDAS)
    # Day 2 matches, day 3 has a different k and day 4 is not in the target
    source = pa.table(
        {
            "ts": ts(2, 3, 4),
            "k": pa.array([2, 30, 4], type=pa.int64()),
            "x": pa.array(values[source_type], type=source_type),
        }
    )
    merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])

    stored_data_type = {"float64": DataType.FLOAT64, "int64": DataType.INT64, "uint64": DataType.UINT64}[stored_type]
    assert dict(stored_fields(lib, "sym"))["x"] == stored_data_type
    rows = [target.slice(0, 1), source.slice(0, 1) if updates(strategy) else target.slice(1, 1), target.slice(2, 1)]
    if inserts(strategy):
        rows.append(source.slice(1, 2))
    schema = pa.schema({"ts": pa.timestamp("ns"), "k": pa.int64(), "x": pa.type_for_alias(stored_type)})
    expected = pa.concat_tables([row.cast(schema) for row in rows])
    result = lib.read("sym", output_format=OutputFormat.PANDAS).data
    assert_frame_equal(result, backfilled_pandas(expected), check_exact=True)


@merge_strategy_param
@pytest.mark.parametrize("source_type", ["float32", "float64"])
@pytest.mark.parametrize(
    "source_days, source_k, has_match, has_no_match",
    [
        ((3, 4), (3, 40), True, True),
        ((2, 3), (2, 3), True, False),
        ((3, 4), (30, 40), False, True),
        ((5, 6), (5, 6), False, True),
        ((1,), (1,), False, True),
    ],
    ids=["matching_and_not_matching", "matching", "not_matching", "after_int64_row_slice", "before_int64_row_slice"],
)
def test_dynamic_schema_float_source_int64_row_slice(
    lmdb_library_dynamic_schema, strategy, source_type, source_days, source_k, has_match, has_no_match
):
    """Float source values cannot be written into a row slice which stores int64 even though the descriptor type is
    float64. A merge that does not write source values changes nothing."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(2, 3, 4), "k": pa.array([2, 3, 4]), "x": pa.array([2, 3, 4], type=pa.int64())}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10, 11, 12]), "x": pa.array([10.5, 11.5, 12.5])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    source = pa.table(
        {"ts": ts(*source_days), "k": pa.array(source_k), "x": pa.array([0.5] * len(source_days), type=source_type)}
    )
    if (updates(strategy) and has_match) or (inserts(strategy) and has_no_match):
        message = "which cannot hold every 64 bit integer"
        assert_merge_rejected(lib, "sym", source, SchemaException, message, strategy=strategy, on=["k"])
    else:
        before = lib.read("sym", output_format=OutputFormat.PANDAS).data
        fields_before = stored_fields(lib, "sym")
        merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
        assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, before, check_exact=True)
        assert stored_fields(lib, "sym") == fields_before


@merge_strategy_param
@pytest.mark.parametrize(
    "first_type, source_type, source_days, source_k",
    [
        ("int64", "float64", (10, 11), (10, 110)),
        ("int64", "float64", (13,), (13,)),
        ("int64", "int32", (2, 3), (2, 30)),
        ("uint64", "int8", (10, 11), (10, 110)),
        ("uint64", "uint32", (2, 3), (2, 30)),
    ],
    ids=[
        "int64_row_slice_float64_source_in_float64_row_slice",
        "int64_row_slice_float64_source_after_last_row_slice",
        "int64_row_slice_int32_source_in_int64_row_slice",
        "uint64_row_slice_int8_source_in_float64_row_slice",
        "uint64_row_slice_uint32_source_in_uint64_row_slice",
    ],
)
def test_dynamic_schema_64_bit_integer_row_slice_stays_exact(
    lmdb_library_dynamic_schema, strategy, first_type, source_type, source_days, source_k
):
    """The row slices are 64 bit integer and float64. The integer row slice keeps its type and its exact values when the
    source does not touch it or has a narrower integer type."""
    lib = lmdb_library_dynamic_schema
    # float64 does not hold these values
    first_x = [2**53 + 1, 2**53 + 3, 2**63 - 1]
    target = [
        pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3]), "x": pa.array(first_x, type=first_type)}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10, 11, 12]), "x": pa.array([10.5, 11.5, 12.5])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    source_x = [100, 101][: len(source_days)]
    source = pa.table({"ts": ts(*source_days), "k": pa.array(source_k), "x": pa.array(source_x, type=source_type)})
    merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])

    # Maps (day, k) to x
    rows = dict(zip([(1, 1), (2, 2), (3, 3), (10, 10), (11, 11), (12, 12)], first_x + [10.5, 11.5, 12.5]))
    for key, x in zip(zip(source_days, source_k), source_x):
        if updates(strategy) if key in rows else inserts(strategy):
            rows[key] = x
    rows = sorted(rows.items())

    assert stored_fields(lib, "sym") == fields_before
    first_data_type = {"int64": DataType.INT64, "uint64": DataType.UINT64}[first_type]
    assert [dict(fields)["x"] for fields in segment_fields(lib, "sym")] == [first_data_type, DataType.FLOAT64]
    lib_tool = lib._dev_tools.library_tool()
    first_segment = lib_tool.read_to_dataframe(lib_tool.read_to_keys(latest_index_key(lib, "sym"))[0])
    assert first_segment["x"].tolist() == [x for (day, _), x in rows if day <= 3]
    # Reading converts the integer row slice to the descriptor type
    expected = pa.table(
        {
            "ts": ts(*[day for (day, _), _ in rows]),
            "k": pa.array([k for (_, k), _ in rows]),
            "x": pa.array([float(x) for _, x in rows]),
        }
    )
    result = lib.read("sym", output_format=OutputFormat.PANDAS).data
    assert_frame_equal(result, backfilled_pandas(expected), check_exact=True)


@merge_strategy_param
def test_dynamic_schema_int64_row_slice_column_not_in_source(lmdb_library_dynamic_schema, strategy):
    """Rewriting the int64 row slice of a float64 column keeps it int64 when the source does not have the column."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3]), "x": pa.array([1, 2, 3], type=pa.int64())}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10, 11, 12]), "x": pa.array([10.5, 11.5, 12.5])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    # Day 2 matches, day 3 has a different k
    source = pa.table({"ts": ts(2, 3), "k": pa.array([2, 30])})
    merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])

    # Rows are (day, k, x)
    rows = [
        (1, 1, 1.0),
        (2, 2, None if updates(strategy) else 2.0),
        (3, 3, 3.0),
        *([(3, 30, None)] if inserts(strategy) else []),
        (10, 10, 10.5),
        (11, 11, 11.5),
        (12, 12, 12.5),
    ]
    days, k, x = zip(*rows)
    expected = pa.table({"ts": ts(*days), "k": pa.array(k), "x": pa.array(x)})
    assert_merge_result(lib, "sym", OutputFormat.PANDAS, expected)
    assert stored_fields(lib, "sym") == fields_before
    assert [dict(fields)["x"] for fields in segment_fields(lib, "sym")] == [DataType.INT64, DataType.FLOAT64]


@merge_strategy_param
@pytest.mark.parametrize(
    "first_type, second_type, source_type, message",
    [
        ("int64", "float64", "int64", "which cannot hold every 64 bit integer"),
        ("uint64", "float64", "uint64", "which cannot hold every 64 bit integer"),
        ("uint16", "uint64", "int16", "no common type for column"),
        ("uint64", "float64", "int8", "which cannot hold every 64 bit integer"),
    ],
    ids=["int64_float64_int64", "uint64_float64_uint64", "uint16_uint64_int16", "uint64_float64_int8"],
)
def test_dynamic_schema_integer_source_touching_integer_row_slice_throws(
    lmdb_library_dynamic_schema, strategy, first_type, second_type, source_type, message
):
    """The source type is checked against the descriptor type even when the row slice it touches could hold the result.
    int8 can be merged with the float64 descriptor type but not with the uint64 row slice."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3]), "x": pa.array([1, 2, 3], type=first_type)}),
        pa.table({"ts": ts(10, 11, 12), "k": pa.array([10, 11, 12]), "x": pa.array([10, 11, 12], type=second_type)}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    # Day 2 matches, day 3 has a different k
    source = pa.table({"ts": ts(2, 3), "k": pa.array([2, 30]), "x": pa.array([20, 30], type=source_type)})
    assert_merge_rejected(lib, "sym", source, SchemaException, message, strategy=strategy, on=["k"])


@merge_strategy_param
def test_dynamic_schema_int64_and_float64_row_slices_rewritten_together(lmdb_library_dynamic_schema, strategy):
    """Day 3 is in both row slices, so a row inserted there rewrites them together and x would mix int64 and float64
    although the source does not have it."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 3), "k": pa.array([1, 2]), "x": pa.array([1, 2], type=pa.int64())}),
        pa.table({"ts": ts(3, 5), "k": pa.array([3, 4]), "x": pa.array([3.5, 4.5])}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    # Matches nothing
    source = pa.table({"ts": ts(3), "k": pa.array([30])})
    if inserts(strategy):
        message = "which cannot hold every 64 bit integer"
        assert_merge_rejected(lib, "sym", source, SchemaException, message, strategy=strategy, on=["k"])
    else:
        before = lib.read("sym", output_format=OutputFormat.PANDAS).data
        fields_before = stored_fields(lib, "sym")
        merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
        assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, before, check_exact=True)
        assert stored_fields(lib, "sym") == fields_before


@on_column_location_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_on_column_missing_match_na_false(lmdb_library_dynamic_schema, location, data_format, strategy):
    """A column in on which is missing from the source, the target or a target segment matches nothing there when
    match_na is False."""
    lib = lmdb_library_dynamic_schema
    target, source = on_column_mismatch_data(location)
    write_segments(lib, "sym", target, data_format)
    lib_tool = lib._dev_tools.library_tool()
    data_keys_before = lib_tool.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")

    merge_table(lib, "sym", source, data_format, strategy=strategy, on=["k"], match_na=False)

    if location == "not_in_source":
        expected_fields = [("ts", DataType.NANOSECONDS_UTC64), ("k", DataType.FLOAT64), ("v", DataType.FLOAT64)]
        if inserts(strategy):
            expected = {
                "ts": ts(1, 2, 2, 3, 3, 4, 5),
                "k": pa.array([1.0, None, None, 3.0, None, None, None]),
                "v": pa.array([1.0, 2.0, 20.0, 3.0, 30.0, 4.0, 50.0]),
            }
        else:
            expected = {
                "ts": ts(1, 2, 3, 4),
                "k": pa.array([1.0, None, 3.0, None]),
                "v": pa.array([1.0, 2.0, 3.0, 4.0]),
            }
    elif location == "not_in_target":
        expected_fields = [("ts", DataType.NANOSECONDS_UTC64), ("v", DataType.FLOAT64), ("k", DataType.FLOAT64)]
        if inserts(strategy):
            expected = {
                "ts": ts(1, 2, 2, 3, 3, 4, 5),
                "v": pa.array([1.0, 2.0, 20.0, 3.0, 30.0, 4.0, 50.0]),
                "k": pa.array([None, None, None, None, 30.0, None, None], type=pa.float64()),
            }
        else:
            expected = {
                "ts": ts(1, 2, 3, 4),
                "v": pa.array([1.0, 2.0, 3.0, 4.0]),
                "k": pa.array([None] * 4, type=pa.float64()),
            }
    else:
        expected_fields = [("ts", DataType.NANOSECONDS_UTC64), ("k", DataType.FLOAT64), ("v", DataType.FLOAT64)]
        # Only day 3 matches
        day_3 = 30.0 if updates(strategy) else 3.0
        if inserts(strategy):
            expected = {
                "ts": ts(1, 2, 2, 3, 4, 10, 10, 11, 11, 12),
                "k": pa.array([1.0, None, None, 3.0, 9.0, None, None, None, 7.0, None]),
                "v": pa.array([1.0, 2.0, 20.0, day_3, 40.0, 4.0, 100.0, 5.0, 110.0, 6.0]),
            }
        else:
            expected = {
                "ts": ts(1, 2, 3, 10, 11, 12),
                "k": pa.array([1.0, None, 3.0, None, None, None]),
                "v": pa.array([1.0, 2.0, day_3, 4.0, 5.0, 6.0]),
            }
    assert_merge_result(lib, "sym", data_format, pa.table(expected))
    assert stored_fields(lib, "sym") == expected_fields
    if location != "in_some_target_segments" and not inserts(strategy):
        assert lib_tool.find_keys_for_symbol(KeyType.TABLE_DATA, "sym") == data_keys_before


@on_column_location_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_on_column_missing_match_na_true(lmdb_library_dynamic_schema, location, data_format, strategy):
    """An "on" column missing from the source, the target or some target segments counts as a column of missing values,
    which match each other."""
    lib = lmdb_library_dynamic_schema
    target, source = on_column_mismatch_data(location)
    write_segments(lib, "sym", target, data_format)
    fields_before = stored_fields(lib, "sym")
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=["k"], match_na=True)

    update, insert = updates(strategy), inserts(strategy)
    # Rows are (day, k, v)
    if location == "not_in_source":
        # Day 2 matches, the target has a value in k on day 3
        rows = [
            (1, 1.0, 1.0),
            (2, None, 20.0 if update else 2.0),
            (3, 3.0, 3.0),
            *([(3, None, 30.0)] if insert else []),
            (4, None, 4.0),
            *([(5, None, 50.0)] if insert else []),
        ]
    elif location == "not_in_target":
        # Day 2 matches, the source has a value in k on day 3
        rows = [
            (1, None, 1.0),
            (2, None, 20.0 if update else 2.0),
            (3, None, 3.0),
            *([(3, 30.0, 30.0)] if insert else []),
            (4, None, 4.0),
            *([(5, None, 50.0)] if insert else []),
        ]
    else:
        # Days 2 and 3 match in the first segment, day 10 in the segment without k
        rows = [
            (1, 1.0, 1.0),
            (2, None, 20.0 if update else 2.0),
            (3, 3.0, 30.0 if update else 3.0),
            *([(4, 9.0, 40.0)] if insert else []),
            (10, None, 100.0 if update else 4.0),
            (11, None, 5.0),
            *([(11, 7.0, 110.0)] if insert else []),
            (12, None, 6.0),
        ]
    days, k, v = zip(*rows)
    expected = pa.table({"ts": ts(*days), "k": pa.array(k, type=pa.float64()), "v": pa.array(v)})
    if location == "not_in_target":
        # Columns only the source has are after the target columns
        assert_merge_result(lib, "sym", data_format, expected.select(["ts", "v", "k"]))
        assert stored_fields(lib, "sym") == fields_before + [("k", DataType.FLOAT64)]
    else:
        assert_merge_result(lib, "sym", data_format, expected)
        assert stored_fields(lib, "sym") == fields_before


SIGNED_TYPES = ["int8", "int16", "int32", "int64"]
UNSIGNED_TYPES = ["uint8", "uint16", "uint32", "uint64"]
FLOAT_TYPES = ["float32", "float64"]
NUMERIC_TYPES = SIGNED_TYPES + UNSIGNED_TYPES + FLOAT_TYPES
# Two values per type which only a type that holds every value of that type can store
EXTREME_VALUES = {
    **{name: (int(np.iinfo(name).min), int(np.iinfo(name).max)) for name in SIGNED_TYPES + UNSIGNED_TYPES},
    "float32": (float(np.float32(0.1)), float(np.finfo("float32").max)),
    "float64": (0.1, 1e300),
}


def is_uint64_and_signed(left: str, right: str) -> bool:
    return (left == "uint64" and right in SIGNED_TYPES) or (right == "uint64" and left in SIGNED_TYPES)


def is_lossy_pair(left: str, right: str) -> bool:
    """No numeric type holds every value of both types."""
    wide_integers = ["int64", "uint64"]
    return (
        is_uint64_and_signed(left, right)
        or (left in wide_integers and right in FLOAT_TYPES)
        or (right in wide_integers and left in FLOAT_TYPES)
    )


def holds_exactly(stored_type: str, value_type: str) -> bool:
    """Every value of value_type can be stored in stored_type without a change."""
    if value_type in FLOAT_TYPES:
        return stored_type == "float64" or stored_type == value_type
    values = np.iinfo(value_type)
    if stored_type in FLOAT_TYPES:
        return values.bits <= (16 if stored_type == "float32" else 32)
    stored = np.iinfo(stored_type)
    return stored.min <= values.min and values.max <= stored.max


def write_two_typed_row_slices(lib, symbol: str, first_type: str, second_type: str):
    first_low, first_high = EXTREME_VALUES[first_type]
    second_low, second_high = EXTREME_VALUES[second_type]
    target = [
        pa.table(
            {
                "ts": ts(1, 2, 2, 3),
                "k": pa.array([1, 2, 3, 4], type=pa.int64()),
                "x": pa.array([first_low, 1, 2, first_high], type=pa.type_for_alias(first_type)),
            }
        ),
        pa.table(
            {
                "ts": ts(10, 11, 12),
                "k": pa.array([10, 11, 12], type=pa.int64()),
                "x": pa.array([second_low, 1, second_high], type=pa.type_for_alias(second_type)),
            }
        ),
    ]
    write_segments(lib, symbol, target, OutputFormat.PANDAS)


def check_numeric_types_merge(lib, symbol: str, first_type: str, second_type: str, source_type: str, strategy):
    write_two_typed_row_slices(lib, symbol, first_type, second_type)
    descriptor_type = dict(stored_fields(lib, symbol))["x"].name.lower()
    first_low, first_high = EXTREME_VALUES[first_type]
    source_low, source_high = EXTREME_VALUES[source_type]
    # Both rows on day 2 match, both rows on day 3 do not
    source = pa.table(
        {
            "ts": ts(2, 2, 3, 3),
            "k": pa.array([2, 3, 40, 50], type=pa.int64()),
            "x": pa.array([source_high, source_low, source_low, source_high], type=pa.type_for_alias(source_type)),
        }
    )
    if is_lossy_pair(descriptor_type, source_type) or is_lossy_pair(first_type, source_type):
        message = "which cannot hold every 64 bit integer|no common type for column"
        assert_merge_rejected(lib, symbol, source, SchemaException, message, strategy=strategy, on=["k"])
        return

    merge_table(lib, symbol, source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
    first_segment, second_segment = segment_fields(lib, symbol)
    stored_type = dict(first_segment)["x"].name.lower()
    assert holds_exactly(stored_type, first_type) and holds_exactly(stored_type, source_type), stored_type
    assert dict(second_segment)["x"] == getattr(DataType, second_type.upper())

    expected = [first_low, *([source_high, source_low] if updates(strategy) else [1, 2]), first_high]
    if inserts(strategy):
        expected += [source_low, source_high]
    lib_tool = lib._dev_tools.library_tool()
    first_data_key = lib_tool.read_to_keys(latest_index_key(lib, symbol))[0]
    # Python compares an int with a float exactly, without converting the int
    assert lib_tool.read_to_dataframe(first_data_key)["x"].tolist() == expected


@pytest.mark.parametrize("source_type", NUMERIC_TYPES, ids=[f"{name}_source" for name in NUMERIC_TYPES])
@pytest.mark.parametrize("first_type", NUMERIC_TYPES, ids=[f"{name}_target" for name in NUMERIC_TYPES])
@merge_strategy_param
def test_dynamic_schema_numeric_types_merge_is_exact_or_rejected(
    lmdb_library_dynamic_schema, first_type, source_type, strategy
):
    """A merge into a first_type row slice is rejected if the types cannot be combined without loss, otherwise it stores
    every value exactly. The type of the other row slice changes only the descriptor type."""
    failures = {}
    for second_type in NUMERIC_TYPES:
        if is_uint64_and_signed(first_type, second_type):
            # The append of the second row slice is rejected
            continue
        try:
            check_numeric_types_merge(
                lmdb_library_dynamic_schema, f"sym_{second_type}", first_type, second_type, source_type, strategy
            )
        except (AssertionError, ArcticException, pytest.fail.Exception) as e:
            failures[second_type] = f"{type(e).__name__}: {e}"
    assert not failures, "\n".join(f"second_type={name}: {error}" for name, error in failures.items())


@pytest.mark.parametrize("first_type", NUMERIC_TYPES, ids=[f"{name}_target" for name in NUMERIC_TYPES])
@merge_strategy_param
def test_dynamic_schema_numeric_types_kept_when_column_not_in_source(lmdb_library_dynamic_schema, first_type, strategy):
    """A merge whose source does not have the column is accepted for all types and changes no row slice's type."""
    lib = lmdb_library_dynamic_schema
    # Day 2 matches, day 3 does not
    source = pa.table({"ts": ts(2, 3), "k": pa.array([2, 40], type=pa.int64())})
    expected, actual = {}, {}
    for second_type in NUMERIC_TYPES:
        if is_uint64_and_signed(first_type, second_type):
            # The append of the second row slice is rejected
            continue
        symbol = f"sym_{second_type}"
        write_two_typed_row_slices(lib, symbol, first_type, second_type)
        expected[second_type] = [getattr(DataType, first_type.upper()), getattr(DataType, second_type.upper())]
        try:
            merge_table(lib, symbol, source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
            actual[second_type] = [dict(fields)["x"] for fields in segment_fields(lib, symbol)]
        except ArcticException as e:
            actual[second_type] = f"{type(e).__name__}: {e}"
    assert actual == expected


@data_format_param
@merge_strategy_param
def test_dynamic_schema_row_slices_with_different_columns_rewritten_together(
    lmdb_library_dynamic_schema, data_format, strategy
):
    """Day 3 is in three row slices with different column sets and a different type of "a". Inserting rewrites their day
    3 rows as one group, update only rewrites each row slice on its own."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table(
            {
                "ts": ts(1, 3),
                "k": pa.array([1, 2], type=pa.int64()),
                "v": pa.array([1.0, 2.0]),
                "a": pa.array([1, 2], type=pa.int8()),
                "first_only": pa.array([1.5, 2.5]),
            }
        ),
        pa.table(
            {
                "ts": ts(3, 3),
                "k": pa.array([3, 4], type=pa.int64()),
                "v": pa.array([3.0, 4.0]),
                "a": pa.array([70_003, 70_004], type=pa.int32()),
            }
        ),
        pa.table(
            {
                "ts": ts(3, 5),
                "k": pa.array([5, 6], type=pa.int64()),
                "v": pa.array([5.0, 6.0]),
                "a": pa.array([2**40 + 5, 2**40 + 6], type=pa.int64()),
                "third_only": pa.array(["e", "f"]),
            }
        ),
    ]
    write_segments(lib, "sym", target, data_format)
    # On day 3 k=5, k=3 and k=2 match one row in each row slice and k=30 matches nothing. Day 5 matches, day 6 does not.
    # The values of a do not fit in int8.
    source = pa.table(
        {
            "ts": ts(3, 3, 3, 3, 5, 6),
            "k": pa.array([5, 30, 3, 2, 6, 7], type=pa.int64()),
            "v": pa.array([50.0, 300.0, 30.0, 20.0, 60.0, 70.0]),
            "a": pa.array([500, 3000, 300, 200, 600, 700], type=pa.int16()),
            "source_only": pa.array([True, True, True, True, True, True]),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=["k"])

    # Rows are (day, k, v, a, first_only, third_only, source_only)
    if updates(strategy):
        matched = {
            2: (3, 2, 20.0, 200, None, None, True),
            3: (3, 3, 30.0, 300, None, None, True),
            5: (3, 5, 50.0, 500, None, None, True),
            6: (5, 6, 60.0, 600, None, None, True),
        }
    else:
        matched = {
            2: (3, 2, 2.0, 2, 2.5, None, None),
            3: (3, 3, 3.0, 70_003, None, None, None),
            5: (3, 5, 5.0, 2**40 + 5, None, "e", None),
            6: (5, 6, 6.0, 2**40 + 6, None, "f", None),
        }
    rows = [
        (1, 1, 1.0, 1, 1.5, None, None),
        matched[2],
        matched[3],
        (3, 4, 4.0, 70_004, None, None, None),
        matched[5],
        *([(3, 30, 300.0, 3000, None, None, True)] if inserts(strategy) else []),
        matched[6],
        *([(6, 7, 70.0, 700, None, None, True)] if inserts(strategy) else []),
    ]
    days, k, v, a, first_only, third_only, source_only = zip(*rows)
    expected = pa.table(
        {
            "ts": ts(*days),
            "k": pa.array(k, type=pa.int64()),
            "v": pa.array(v, type=pa.float64()),
            "a": pa.array(a, type=pa.int64()),
            "first_only": pa.array(first_only, type=pa.float64()),
            "third_only": pa.array(third_only, type=pa.string()),
            "source_only": pa.array(source_only, type=pa.bool_()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)

    shared = [("ts", DataType.NANOSECONDS_UTC64), ("k", DataType.INT64), ("v", DataType.FLOAT64)]
    first_only_field = ("first_only", DataType.FLOAT64)
    third_only_field = ("third_only", DataType.UTF_DYNAMIC64)
    source_only_field = ("source_only", DataType.BOOL8)
    all_fields = [*shared, ("a", DataType.INT64), first_only_field, third_only_field, source_only_field]
    assert stored_fields(lib, "sym") == all_fields
    if inserts(strategy):
        # Days 1 and 3 are one group. Days 5 and 6 are another one, made of the third row slice and the source.
        assert segment_fields(lib, "sym") == [
            all_fields,
            [*shared, ("a", DataType.INT64), third_only_field, source_only_field],
        ]
    else:
        assert segment_fields(lib, "sym") == [
            [*shared, ("a", DataType.INT16), first_only_field, source_only_field],
            [*shared, ("a", DataType.INT32), source_only_field],
            [*shared, ("a", DataType.INT64), third_only_field, source_only_field],
        ]


@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("do_nothing", "insert"), MergeStrategy("update", "insert")],
    ids=["insert", "update_insert"],
)
@pytest.mark.parametrize("last_slice_values", [[3.0, None], [None, 4.0]], ids=["owned_row", "neighbour_row"])
@pytest.mark.parametrize("appended_part", ["lacks_columns", "adds_columns"])
def test_dynamic_schema_insert_sparse_target_index_value_spans_row_slices(
    lmdb_library_factory, strategy, last_slice_values, appended_part
):
    """Two processing groups share the last row slice because day 3 spans both row slices. The first group owns the day
    3 row of it. Columns "c" and "d" are in only one of the row slices and "d" is not in the source."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=True))
    first = {"ts": ts(1, 3), "a": pa.array([1.0, 2.0]), "b": pa.array([1, 2])}
    last = {"ts": ts(3, 5), "a": pa.array(last_slice_values), "b": pa.array([3, 4])}
    if appended_part == "lacks_columns":
        c, d = [0.1, 0.2, None, None], [0.01, 0.02, None, None]
        first.update({"c": pa.array(c[:2]), "d": pa.array(d[:2])})
    else:
        c = [None, None, *last_slice_values]
        d = [None, None, *last_slice_values]
        last.update({"c": pa.array(last_slice_values), "d": pa.array(last_slice_values)})
    write_segments(lib, "sym", [pa.table(first), pa.table(last)], OutputFormat.POLARS)
    fields_before = stored_fields(lib, "sym")
    # Only b=2 matches
    source = pa.table(
        {
            "ts": ts(3, 3, 6),
            "a": pa.array([20.0, 30.0, 60.0]),
            "b": pa.array([2, 30, 60]),
            "c": pa.array([200.0, 300.0, 600.0]),
        }
    )
    merge_table(lib, "sym", source, OutputFormat.POLARS, strategy=strategy, on=["b"])

    matched_a, matched_c, matched_d = (20.0, 200.0, None) if updates(strategy) else (2.0, c[1], d[1])
    expected = pa.table(
        {
            "ts": ts(1, 3, 3, 3, 5, 6),
            "a": pa.array([1.0, matched_a, last_slice_values[0], 30.0, last_slice_values[1], 60.0]),
            "b": pa.array([1, 2, 3, 30, 4, 60]),
            "c": pa.array([c[0], matched_c, c[2], 300.0, c[3], 600.0]),
            "d": pa.array([d[0], matched_d, d[2], None, d[3], None], type=pa.float64()),
        }
    )
    assert_merge_result(lib, "sym", OutputFormat.POLARS, expected)
    assert stored_fields(lib, "sym") == fields_before


@merge_strategy_param
def test_dynamic_schema_int64_float64_and_uint64_row_slices_rewritten_together(lmdb_library_dynamic_schema, strategy):
    """Day 3 is in three row slices which store x as int64, float64 and uint64. A row inserted there would rewrite them
    together as float64 although the source does not have x."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 3), "k": pa.array([1, 2]), "x": pa.array([1, 2], type=pa.int64())}),
        pa.table({"ts": ts(3, 3), "k": pa.array([3, 4]), "x": pa.array([3.5, 4.5], type=pa.float64())}),
        pa.table({"ts": ts(3, 5), "k": pa.array([5, 6]), "x": pa.array([5, 6], type=pa.uint64())}),
    ]
    write_segments(lib, "sym", target, OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    assert fields_before[-1] == ("x", DataType.FLOAT64)
    # Matches nothing
    source = pa.table({"ts": ts(3), "k": pa.array([30])})
    if inserts(strategy):
        message = "which cannot hold every 64 bit integer"
        assert_merge_rejected(lib, "sym", source, SchemaException, message, strategy=strategy, on=["k"])
    else:
        before = lib.read("sym", output_format=OutputFormat.PANDAS).data
        segments_before = segment_fields(lib, "sym")
        merge_table(lib, "sym", source, OutputFormat.PANDAS, strategy=strategy, on=["k"])
        assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, before, check_exact=True)
        assert stored_fields(lib, "sym") == fields_before
        assert segment_fields(lib, "sym") == segments_before


def string_k_table(rows, columns) -> pa.Table:
    """Table of (day, k, v) rows. NaN in k becomes null."""
    days, k, v = zip(*rows)
    k = [None if pd.isna(value) else value for value in k]
    table = pa.table({"ts": ts(*days), "k": pa.array(k, type=pa.string()), "v": pa.array(v, type=pa.float64())})
    return table.select(["ts", *columns])


def string_k_data(rows, columns, data_format: OutputFormat):
    """Data of (day, k, v) rows. The pandas data keeps None and NaN in k apart."""
    data = to_data_format(string_k_table(rows, columns), data_format)
    if data_format == OutputFormat.PANDAS and "k" in columns:
        data["k"] = pd.Series([k for _, k, _ in rows], index=data.index, dtype=object)
    return data


@on_column_location_param
@pytest.mark.parametrize("match_na", [False, True], ids=["match_na_false", "match_na_true"])
@data_format_param
@merge_strategy_param
def test_dynamic_schema_string_on_column_missing(
    lmdb_library_dynamic_schema, location, match_na, data_format, strategy
):
    """A string column in on which is missing from one side counts as missing values. They match only other missing
    values and only when match_na is True."""
    lib = lmdb_library_dynamic_schema
    update, insert = updates(strategy), inserts(strategy)
    update_na = update and match_na
    insert_na = insert and not match_na
    target_columns = source_columns = ["k", "v"]
    # Rows are (day, k, v)
    if location == "not_in_source":
        source_columns = ["v"]
        target = [[(1, "a", 1.0), (2, None, 2.0), (3, "c", 3.0), (4, np.nan, 4.0), (5, None, 5.0), (6, np.nan, 6.0)]]
        source = [(2, None, 20.0), (3, None, 30.0), (4, None, 40.0), (7, None, 70.0)]
        # Days 2 and 4 match when match_na is True, the target has a string on day 3
        expected = [
            (1, "a", 1.0),
            (2, None, 20.0 if update_na else 2.0),
            *([(2, None, 20.0)] if insert_na else []),
            (3, "c", 3.0),
            *([(3, None, 30.0)] if insert else []),
            (4, np.nan, 40.0 if update_na else 4.0),
            *([(4, None, 40.0)] if insert_na else []),
            (5, None, 5.0),
            (6, np.nan, 6.0),
            *([(7, None, 70.0)] if insert else []),
        ]
    elif location == "not_in_target":
        target_columns = ["v"]
        target = [[(1, None, 1.0), (2, None, 2.0), (3, None, 3.0), (4, None, 4.0)]]
        source = [(2, None, 20.0), (3, "c", 30.0), (4, np.nan, 40.0), (5, "e", 50.0)]
        # Days 2 and 4 match when match_na is True, the source has a string on day 3
        expected = [
            (1, None, 1.0),
            (2, None, 20.0 if update_na else 2.0),
            *([(2, None, 20.0)] if insert_na else []),
            (3, None, 3.0),
            *([(3, "c", 30.0)] if insert else []),
            (4, None, 40.0 if update_na else 4.0),
            *([(4, np.nan, 40.0)] if insert_na else []),
            *([(5, "e", 50.0)] if insert else []),
        ]
    else:
        target = [
            [(1, "a", 1.0), (2, None, 2.0), (3, np.nan, 3.0), (4, "d", 4.0), (5, "e", 5.0), (6, None, 6.0)],
            [(10, None, 10.0), (11, None, 11.0), (12, None, 12.0)],
        ]
        source = [
            (1, "x", 100.0),
            (2, np.nan, 200.0),
            (3, None, 300.0),
            (4, "d", 400.0),
            (5, None, 500.0),
            (10, None, 1000.0),
            (11, "k", 1100.0),
        ]
        # Day 4 always matches, days 2, 3 and 10 match when match_na is True
        expected = [
            (1, "a", 1.0),
            *([(1, "x", 100.0)] if insert else []),
            (2, None, 200.0 if update_na else 2.0),
            *([(2, np.nan, 200.0)] if insert_na else []),
            (3, np.nan, 300.0 if update_na else 3.0),
            *([(3, None, 300.0)] if insert_na else []),
            (4, "d", 400.0 if update else 4.0),
            (5, "e", 5.0),
            *([(5, None, 500.0)] if insert else []),
            (6, None, 6.0),
            (10, None, 1000.0 if update_na else 10.0),
            *([(10, None, 1000.0)] if insert_na else []),
            (11, None, 11.0),
            *([(11, "k", 1100.0)] if insert else []),
            (12, None, 12.0),
        ]
    index_column = data_format != OutputFormat.PANDAS
    lib.write("sym", string_k_data(target[0], target_columns, data_format), index_column=index_column)
    for rows in target[1:]:
        lib.append("sym", string_k_data(rows, ["v"], data_format), index_column=index_column)

    source = string_k_data(source, source_columns, data_format)
    lib.merge("sym", source, strategy=strategy, on=["k"], match_na=match_na, index_column=index_column)

    # Columns only the source has are after the target columns
    expected_columns = ["v", "k"] if location == "not_in_target" else ["k", "v"]
    if data_format == OutputFormat.PANDAS:
        result = lib.read("sym", output_format=OutputFormat.PANDAS).data
        assert_frame_equal(result, string_k_data(expected, expected_columns, data_format))
        # assert_frame_equal treats None and NaN as equal, their repr differs
        assert [repr(k) for k in result["k"]] == [repr(k) for _, k, _ in expected]
    else:
        assert_merge_result(lib, "sym", data_format, string_k_table(expected, expected_columns))
    types = {"k": DataType.UTF_DYNAMIC64, "v": DataType.FLOAT64}
    assert stored_fields(lib, "sym") == [
        ("ts", DataType.NANOSECONDS_UTC64),
        *((name, types[name]) for name in expected_columns),
    ]


@data_format_param
def test_dynamic_schema_source_only_string_column_added_to_updated_row_slice(lmdb_library_dynamic_schema, data_format):
    """Only the row slice with matched rows stores a string column that only the source has."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3, 4), "v": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64())}),
        pa.table({"ts": ts(10, 11), "v": pa.array([10.0, 11.0], type=pa.float64())}),
    ]
    write_segments(lib, "sym", target, data_format)
    # Days 2 and 4 match, day 12 does not
    source = pa.table(
        {
            "ts": ts(2, 4, 12),
            "v": pa.array([20.0, 40.0, 120.0], type=pa.float64()),
            "s": pa.array(["b", "d", "unmatched"], type=pa.string()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=MergeStrategy("update", "do_nothing"), on=[])

    expected = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 10, 11),
            "v": pa.array([1.0, 20.0, 3.0, 40.0, 10.0, 11.0], type=pa.float64()),
            "s": pa.array([None, "b", None, "d", None, None], type=pa.string()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)
    target_fields = [("ts", DataType.NANOSECONDS_UTC64), ("v", DataType.FLOAT64)]
    all_fields = target_fields + [("s", DataType.UTF_DYNAMIC64)]
    assert stored_fields(lib, "sym") == all_fields
    assert segment_fields(lib, "sym") == [all_fields, target_fields]


@data_format_param
@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy("update", "do_nothing"), MergeStrategy("update", "insert")],
    ids=["update", "update_insert"],
)
def test_dynamic_schema_target_only_string_column_all_rows_of_row_slice_updated(
    lmdb_library_dynamic_schema, data_format, strategy
):
    """A string column the source does not have loses all its values in a row slice whose rows are all updated."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table(
            {
                "ts": ts(1, 2, 3),
                "s": pa.array(["a", "b", "c"], type=pa.string()),
                "v": pa.array([1.0, 2.0, 3.0], type=pa.float64()),
            }
        ),
        pa.table(
            {
                "ts": ts(10, 11, 12),
                "s": pa.array(["a", None, "d"], type=pa.string()),
                "v": pa.array([10.0, 11.0, 12.0], type=pa.float64()),
            }
        ),
    ]
    write_segments(lib, "sym", target, data_format)
    fields_before = stored_fields(lib, "sym")
    # Days 1, 2 and 3 match, day 4 is inserted in the first row slice
    source = pa.table({"ts": ts(1, 2, 3, 4), "v": pa.array([100.0, 200.0, 300.0, 400.0], type=pa.float64())})
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=[])

    rows = [(1, None, 100.0), (2, None, 200.0), (3, None, 300.0)]
    if inserts(strategy):
        rows.append((4, None, 400.0))
    rows += [(10, "a", 10.0), (11, None, 11.0), (12, "d", 12.0)]
    days, *columns = zip(*rows)
    assert_merge_result(lib, "sym", data_format, pa.table([ts(*days), *columns], schema=target[0].schema))
    assert stored_fields(lib, "sym") == fields_before


@data_format_param
def test_dynamic_schema_source_only_string_column_missing_on_matched_rows(lmdb_library_dynamic_schema, data_format):
    """A string column only the source has is added to the descriptor. When all its values on the matched rows are
    missing, the rewritten row slice stores the column only for pandas data."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table({"ts": ts(1, 2, 3), "v": pa.array([1.0, 2.0, 3.0], type=pa.float64())}),
        pa.table({"ts": ts(10, 11), "v": pa.array([10.0, 11.0], type=pa.float64())}),
    ]
    write_segments(lib, "sym", target, data_format)
    # Days 2 and 3 match, day 4 has the only string and does not match
    source = pa.table(
        {
            "ts": ts(2, 3, 4),
            "v": pa.array([20.0, 30.0, 40.0], type=pa.float64()),
            "s": pa.array([None, None, "unmatched"], type=pa.string()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=MergeStrategy("update", "do_nothing"), on=[])

    expected = pa.table(
        {
            "ts": ts(1, 2, 3, 10, 11),
            "v": pa.array([1.0, 20.0, 30.0, 10.0, 11.0], type=pa.float64()),
            "s": pa.array([None] * 5, type=pa.string()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)
    target_fields = [("ts", DataType.NANOSECONDS_UTC64), ("v", DataType.FLOAT64)]
    all_fields = target_fields + [("s", DataType.UTF_DYNAMIC64)]
    assert stored_fields(lib, "sym") == all_fields
    # A pandas None is a stored placeholder, a polars null is not stored
    rewritten_fields = all_fields if data_format == OutputFormat.PANDAS else target_fields
    assert segment_fields(lib, "sym") == [rewritten_fields, target_fields]


@data_format_param
@merge_strategy_param
def test_dynamic_schema_empty_and_non_ascii_strings(lmdb_library_dynamic_schema, data_format, strategy):
    """Empty and non-ASCII strings are stored unchanged and empty strings stay distinct from missing values."""
    lib = lmdb_library_dynamic_schema
    strings = ["", "žluťoučký", "日本語", None]
    # Replaces an empty string with a missing value and a missing value with an empty string
    reversed_strings = strings[::-1]
    missing = [None] * 4
    target_schema = pa.schema([("ts", pa.timestamp("ns")), ("target_only", pa.string()), ("shared", pa.string())])
    target = [
        pa.table([ts(*range(1, 9)), strings * 2, strings * 2], schema=target_schema),
        pa.table([ts(*range(11, 15)), strings, strings], schema=target_schema),
    ]
    write_segments(lib, "sym", target, data_format)
    # Days 5 to 8 match in the first row slice, days 15 to 18 are inserted in the second
    source = pa.table(
        {
            "ts": ts(*range(5, 9), *range(15, 19)),
            "shared": pa.array(reversed_strings * 2, type=pa.string()),
            "source_only": pa.array(strings * 2, type=pa.string()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=[])

    days = [*range(1, 9), *range(11, 15)]
    # Values of days 1 to 4, 5 to 8 and 11 to 14
    target_only = strings + (missing if updates(strategy) else strings) + strings
    shared = strings + (reversed_strings if updates(strategy) else strings) + strings
    source_only = missing + (strings if updates(strategy) else missing) + missing
    if inserts(strategy):
        days += range(15, 19)
        target_only += missing
        shared += reversed_strings
        source_only += strings
    expected = pa.table(
        {
            "ts": ts(*days),
            "target_only": pa.array(target_only, type=pa.string()),
            "shared": pa.array(shared, type=pa.string()),
            "source_only": pa.array(source_only, type=pa.string()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)


def days_index(*days):
    """Unnamed datetime index."""
    return pd.DatetimeIndex([pd.Timestamp(2024, 1, day) for day in days])


def column_named_index_data(location):
    """Target row slices and source with an unnamed datetime index. The data column named "index" is not in the source,
    not in the target or only in the first of two target row slices."""
    if location == "not_in_source":
        target = [
            pd.DataFrame({"index": [1.0, np.nan, 3.0, np.nan], "v": [1.0, 2.0, 3.0, 4.0]}, days_index(1, 2, 3, 4))
        ]
        source = pd.DataFrame({"v": [20.0, 30.0, 50.0]}, days_index(2, 3, 5))
    elif location == "not_in_target":
        target = [pd.DataFrame({"v": [1.0, 2.0, 3.0, 4.0]}, days_index(1, 2, 3, 4))]
        source = pd.DataFrame({"index": [np.nan, 30.0, 5.0], "v": [20.0, 30.0, 50.0]}, days_index(2, 3, 5))
    else:
        target = [
            pd.DataFrame({"index": [1.0, np.nan, 3.0], "v": [1.0, 2.0, 3.0]}, days_index(1, 2, 3)),
            pd.DataFrame({"v": [4.0, 5.0, 6.0]}, days_index(10, 11, 12)),
        ]
        source = pd.DataFrame(
            {"index": [np.nan, 3.0, 9.0, np.nan, 7.0], "v": [20.0, 30.0, 40.0, 100.0, 110.0]},
            days_index(2, 3, 4, 10, 11),
        )
    return target, source


def assert_column_named_index_result(lib, location, rows):
    """Rows are (day, value of the data column named "index", v)."""
    days, index_column, v = zip(*rows)
    expected = pd.DataFrame({"index": index_column, "v": v}, days_index(*days), dtype="float64")
    expected_fields = [("__col_index__0", DataType.FLOAT64), ("v", DataType.FLOAT64)]
    if location == "not_in_target":
        # Columns only the source has are after the target columns
        expected = expected[["v", "index"]]
        expected_fields.reverse()
    assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, expected)
    assert stored_fields(lib, "sym") == [("index", DataType.NANOSECONDS_UTC64), *expected_fields]


@on_column_location_param
@merge_strategy_param
def test_dynamic_schema_column_named_index_not_in_on(lmdb_library_dynamic_schema, location, strategy):
    """A data column named "index" next to an unnamed datetime index is an ordinary column when it is not in on."""
    lib = lmdb_library_dynamic_schema
    target, source = column_named_index_data(location)
    lib.write("sym", target[0])
    for df in target[1:]:
        lib.append("sym", df)
    lib.merge("sym", source, strategy=strategy, on=[])

    update, insert = updates(strategy), inserts(strategy)
    if location == "not_in_source":
        # Days 2 and 3 match, updated rows lose their value
        rows = [
            (1, 1.0, 1.0),
            (2, np.nan, 20.0 if update else 2.0),
            (3, np.nan, 30.0) if update else (3, 3.0, 3.0),
            (4, np.nan, 4.0),
            *([(5, np.nan, 50.0)] if insert else []),
        ]
    elif location == "not_in_target":
        # Days 2 and 3 match
        rows = [
            (1, np.nan, 1.0),
            (2, np.nan, 20.0 if update else 2.0),
            (3, 30.0, 30.0) if update else (3, np.nan, 3.0),
            (4, np.nan, 4.0),
            *([(5, 5.0, 50.0)] if insert else []),
        ]
    else:
        # All source rows except day 4 match
        rows = [
            (1, 1.0, 1.0),
            (2, np.nan, 20.0 if update else 2.0),
            (3, 3.0, 30.0 if update else 3.0),
            *([(4, 9.0, 40.0)] if insert else []),
            (10, np.nan, 100.0 if update else 4.0),
            (11, 7.0, 110.0) if update else (11, np.nan, 5.0),
            (12, np.nan, 6.0),
        ]
    assert_column_named_index_result(lib, location, rows)


@on_column_location_param
@pytest.mark.parametrize("match_na", [False, True], ids=["match_na_false", "match_na_true"])
@merge_strategy_param
def test_dynamic_schema_match_on_column_named_index(lmdb_library_dynamic_schema, location, match_na, strategy):
    """on=["index"] is the data column named "index" and never the unnamed datetime index, also where the data column is
    missing. Taking the index instead would match every source row whose day is in the target."""
    lib = lmdb_library_dynamic_schema
    target, source = column_named_index_data(location)
    lib.write("sym", target[0])
    for df in target[1:]:
        lib.append("sym", df)
    lib.merge("sym", source, strategy=strategy, on=["index"], match_na=match_na)

    update, insert = updates(strategy), inserts(strategy)
    # Rows with a missing value on both sides match only with match_na
    update_na, insert_na = update and match_na, insert and not match_na
    if location == "not_in_source":
        # Day 2 is missing on both sides, the target has a value on day 3
        rows = [
            (1, 1.0, 1.0),
            (2, np.nan, 20.0 if update_na else 2.0),
            *([(2, np.nan, 20.0)] if insert_na else []),
            (3, 3.0, 3.0),
            *([(3, np.nan, 30.0)] if insert else []),
            (4, np.nan, 4.0),
            *([(5, np.nan, 50.0)] if insert else []),
        ]
    elif location == "not_in_target":
        # Day 2 is missing on both sides, the source has a value on day 3
        rows = [
            (1, np.nan, 1.0),
            (2, np.nan, 20.0 if update_na else 2.0),
            *([(2, np.nan, 20.0)] if insert_na else []),
            (3, np.nan, 3.0),
            *([(3, 30.0, 30.0)] if insert else []),
            (4, np.nan, 4.0),
            *([(5, 5.0, 50.0)] if insert else []),
        ]
    else:
        # Day 3 has equal values, days 2 and 10 are missing on both sides, the source has a value on day 11
        rows = [
            (1, 1.0, 1.0),
            (2, np.nan, 20.0 if update_na else 2.0),
            *([(2, np.nan, 20.0)] if insert_na else []),
            (3, 3.0, 30.0 if update else 3.0),
            *([(4, 9.0, 40.0)] if insert else []),
            (10, np.nan, 100.0 if update_na else 4.0),
            *([(10, np.nan, 100.0)] if insert_na else []),
            (11, np.nan, 5.0),
            *([(11, 7.0, 110.0)] if insert else []),
            (12, np.nan, 6.0),
        ]
    assert_column_named_index_result(lib, location, rows)


@pytest.mark.parametrize("extra_column_in", ["source", "target"])
@merge_strategy_param
def test_dynamic_schema_match_on_index_without_column_named_index(
    lmdb_library_dynamic_schema, extra_column_in, strategy
):
    """on=["index"] does not fall back to the unnamed datetime index when neither side has a data column named
    "index"."""
    lib = lmdb_library_dynamic_schema
    target = pd.DataFrame({"v": [1.0, 2.0]}, days_index(1, 2))
    source = pd.DataFrame({"v": [20.0, 30.0]}, days_index(2, 3))
    (source if extra_column_in == "source" else target)["extra"] = [0.5, 1.5]
    lib.write("sym", target)
    fields_before = stored_fields(lib, "sym")
    key_counts_before = version_and_index_key_counts(lib, "sym")

    with pytest.raises(UserInputException, match="E_COLUMN_NOT_FOUND"):
        lib.merge("sym", source, strategy=strategy, on=["index"])

    assert version_and_index_key_counts(lib, "sym") == key_counts_before
    assert stored_fields(lib, "sym") == fields_before
    assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, target)


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_match_on_column_named_index_arrow_source(lmdb_library_dynamic_schema, arrow_format, strategy):
    """After rename_columns_arrow_compat the index is "__index__" and on=["index"] is the data column in the target and
    in the Arrow source."""
    lib = lmdb_library_dynamic_schema
    lib.write("sym", pd.DataFrame({"index": [1.0, 2.0, 3.0], "v": [1.0, 2.0, 3.0]}, days_index(1, 2, 3)))
    lib.rename_columns_arrow_compat("sym")
    # Day 2 matches, day 3 is in the target with another value in "index", day 4 is not in the target
    source = pa.table(
        {"__index__": ts(2, 3, 4), "index": [2.0, 33.0, 4.0], "v": [20.0, 30.0, 40.0], "extra": [0.2, 0.3, 0.4]}
    )
    lib.merge("sym", to_format(source, arrow_format), strategy=strategy, on=["index"], index_column=True)

    rows = [
        (1, 1.0, 1.0, None),
        (2, 2.0, 20.0, 0.2) if updates(strategy) else (2, 2.0, 2.0, None),
        (3, 3.0, 3.0, None),
        *([(3, 33.0, 30.0, 0.3), (4, 4.0, 40.0, 0.4)] if inserts(strategy) else []),
    ]
    days, index_column, v, extra = zip(*rows)
    expected = pa.table({"__index__": ts(*days), "index": index_column, "v": v, "extra": pa.array(extra, pa.float64())})
    polars.testing.assert_frame_equal(lib.read("sym", output_format=OutputFormat.POLARS).data, pl.from_arrow(expected))
    assert stored_fields(lib, "sym") == [
        ("__index__", DataType.NANOSECONDS_UTC64),
        ("index", DataType.FLOAT64),
        ("v", DataType.FLOAT64),
        ("extra", DataType.FLOAT64),
    ]


@pytest.mark.parametrize("match_na", [False, True], ids=["match_na_false", "match_na_true"])
@data_format_param
@merge_strategy_param
def test_dynamic_schema_on_columns_missing_from_different_sides(
    lmdb_library_dynamic_schema, match_na, data_format, strategy
):
    """a is only in the target, b is in both and c is only in the source. Rows can match only with match_na=True, when b
    is equal and both a and c are missing."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5),
            "a": pa.array([None, None, 3.5, None, None], type=pa.float64()),
            "b": pa.array([1, 2, 3, 4, 5], type=pa.int64()),
            "v": pa.array([1.0, 2.0, 3.0, 4.0, 5.0], type=pa.float64()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    fields_before = stored_fields(lib, "sym")
    lib_tool = lib._dev_tools.library_tool()
    data_keys_before = lib_tool.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")
    # All conditions hold on day 2. Day 3 has a value in a, day 4 a different b and day 5 a value in c. Day 6 is not in
    # the target.
    source = pa.table(
        {
            "ts": ts(2, 3, 4, 5, 6),
            "b": pa.array([2, 3, 44, 5, 6], type=pa.int64()),
            "c": pa.array([None, None, None, 5.5, 6.5], type=pa.float64()),
            "v": pa.array([20.0, 30.0, 40.0, 50.0, 60.0], type=pa.float64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=["a", "b", "c"], match_na=match_na)

    insert = inserts(strategy)
    # Rows are (day, a, b, v, c)
    rows = [
        (1, None, 1, 1.0, None),
        (2, None, 2, 20.0 if match_na and updates(strategy) else 2.0, None),
        *([(2, None, 2, 20.0, None)] if insert and not match_na else []),
        (3, 3.5, 3, 3.0, None),
        *([(3, None, 3, 30.0, None)] if insert else []),
        (4, None, 4, 4.0, None),
        *([(4, None, 44, 40.0, None)] if insert else []),
        (5, None, 5, 5.0, None),
        *([(5, None, 5, 50.0, 5.5), (6, None, 6, 60.0, 6.5)] if insert else []),
    ]
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=target.schema.append(pa.field("c", pa.float64())))
    assert_merge_result(lib, "sym", data_format, expected)
    assert stored_fields(lib, "sym") == fields_before + [("c", DataType.FLOAT64)]
    if not match_na and not insert:
        assert lib_tool.find_keys_for_symbol(KeyType.TABLE_DATA, "sym") == data_keys_before


@pytest.mark.parametrize("match_na", [False, True], ids=["match_na_false", "match_na_true"])
@data_format_param
@merge_strategy_param
def test_dynamic_schema_on_columns_missing_from_source_target_and_row_slice(
    lmdb_library_dynamic_schema, match_na, data_format, strategy
):
    """a is only in the first target row slice, b is in both sides and c is only in the source. With match_na=True a
    does not restrict the matches in the second row slice."""
    lib = lmdb_library_dynamic_schema
    target = [
        pa.table(
            {
                "ts": ts(1, 2, 3),
                "a": pa.array([None, 2.5, None], type=pa.float64()),
                "b": pa.array([1, 2, 3], type=pa.int64()),
                "v": pa.array([1.0, 2.0, 3.0], type=pa.float64()),
            }
        ),
        pa.table(
            {
                "ts": ts(10, 11, 12, 13),
                "b": pa.array([10, 11, 12, 13], type=pa.int64()),
                "v": pa.array([10.0, 11.0, 12.0, 13.0], type=pa.float64()),
            }
        ),
    ]
    write_segments(lib, "sym", target, data_format)
    fields_before = stored_fields(lib, "sym")
    # All conditions hold on days 1 and 10. Day 2 has a value in a, day 11 a different b and day 12 a value in c.
    source = pa.table(
        {
            "ts": ts(1, 2, 10, 11, 12),
            "b": pa.array([1, 2, 10, 111, 12], type=pa.int64()),
            "c": pa.array([None, None, None, None, 12.5], type=pa.float64()),
            "v": pa.array([100.0, 200.0, 1000.0, 1100.0, 1200.0], type=pa.float64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=["a", "b", "c"], match_na=match_na)

    insert = inserts(strategy)
    update_matched = match_na and updates(strategy)
    insert_matching = insert and not match_na
    # Rows are (day, a, b, v, c)
    rows = [
        (1, None, 1, 100.0 if update_matched else 1.0, None),
        *([(1, None, 1, 100.0, None)] if insert_matching else []),
        (2, 2.5, 2, 2.0, None),
        *([(2, None, 2, 200.0, None)] if insert else []),
        (3, None, 3, 3.0, None),
        (10, None, 10, 1000.0 if update_matched else 10.0, None),
        *([(10, None, 10, 1000.0, None)] if insert_matching else []),
        (11, None, 11, 11.0, None),
        *([(11, None, 111, 1100.0, None)] if insert else []),
        (12, None, 12, 12.0, None),
        *([(12, None, 12, 1200.0, 12.5)] if insert else []),
        (13, None, 13, 13.0, None),
    ]
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=target[0].schema.append(pa.field("c", pa.float64())))
    assert_merge_result(lib, "sym", data_format, expected)
    assert stored_fields(lib, "sym") == fields_before + [("c", DataType.FLOAT64)]


@merge_strategy_param
def test_dynamic_schema_on_column_in_neither_source_nor_target(lmdb_library_dynamic_schema, strategy):
    lib = lmdb_library_dynamic_schema
    target = pa.table({"ts": ts(1, 2), "b": pa.array([1, 2], type=pa.int64()), "v": pa.array([1.0, 2.0])})
    write_segments(lib, "sym", [target], OutputFormat.PANDAS)
    # Day 2 would match on b and day 3 would be inserted
    source = pa.table({"ts": ts(2, 3), "b": pa.array([2, 3], type=pa.int64()), "v": pa.array([20.0, 30.0])})
    assert_merge_rejected(
        lib, "sym", source, UserInputException, "E_COLUMN_NOT_FOUND", strategy=strategy, on=["b", "missing"]
    )


def assert_arrow_merge_rejected(lib, symbol, source, arrow_format, exception, message, **kwargs):
    """Merging Arrow or polars data raises and leaves the latest version, its data and its descriptor as they were."""
    before = lib.read(symbol, output_format="polars")
    fields_before = stored_fields(lib, symbol)
    with pytest.raises(exception, match=message):
        lib.merge(symbol, to_format(source, arrow_format), index_column=True, **kwargs)
    after = lib.read(symbol, output_format="polars")
    assert after.version == before.version
    polars.testing.assert_frame_equal(after.data, before.data, check_exact=True)
    assert stored_fields(lib, symbol) == fields_before


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_sparse_source_only_columns(lmdb_library_dynamic_schema, arrow_format, strategy):
    """Columns with nulls that only the source has are added. Rows written from the source take its values and nulls,
    all other rows are null."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4),
            "k": pa.array([1, 2, 3, 4], type=pa.int64()),
            "v": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64()),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # Days 1 and 2 match, day 3 differs in k, day 5 is after the last target row
    source = pa.table(
        {
            "ts": ts(1, 2, 3, 5),
            "k": pa.array([1, 2, 33, 5], type=pa.int64()),
            "v": pa.array([10.0, 20.0, 30.0, 50.0], type=pa.float64()),
            "int": pa.array([100, None, None, 500], type=pa.int64()),
            "float": pa.array([None, 2.5, 3.5, None], type=pa.float64()),
            "string": pa.array(["a", None, "c", None], type=pa.string()),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["k"])

    if updates(strategy):
        rows = [(1, 1, 10.0, 100, None, "a"), (2, 2, 20.0, None, 2.5, None)]
    else:
        rows = [(1, 1, 1.0, None, None, None), (2, 2, 2.0, None, None, None)]
    rows.append((3, 3, 3.0, None, None, None))
    if inserts(strategy):
        rows.append((3, 33, 30.0, None, 3.5, "c"))
    rows.append((4, 4, 4.0, None, None, None))
    if inserts(strategy):
        rows.append((5, 5, 50.0, 500, None, None))
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=source.schema)

    assert stored_fields(lib, "sym") == [
        ("ts", DataType.NANOSECONDS_UTC64),
        ("k", DataType.INT64),
        ("v", DataType.FLOAT64),
        ("int", DataType.INT64),
        ("float", DataType.FLOAT64),
        ("string", DataType.UTF_DYNAMIC64),
    ]
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_sparse_target_only_columns(lmdb_library_dynamic_schema, arrow_format, strategy):
    """Columns with nulls that only the target has become null in updated and inserted rows. The other rows keep their
    value or their null."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4),
            "k": pa.array([1, 2, 3, 4], type=pa.int64()),
            "v": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64()),
            "int": pa.array([100, None, 300, None], type=pa.int64()),
            "float": pa.array([None, 2.5, None, 4.5], type=pa.float64()),
            "string": pa.array(["a", None, None, "d"], type=pa.string()),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    fields_before = stored_fields(lib, "sym")
    # Days 1 and 2 match, day 3 differs in k, day 5 is after the last target row
    source = pa.table(
        {
            "ts": ts(1, 2, 3, 5),
            "k": pa.array([1, 2, 33, 5], type=pa.int64()),
            "v": pa.array([10.0, 20.0, 30.0, 50.0], type=pa.float64()),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["k"])

    if updates(strategy):
        rows = [(1, 1, 10.0, None, None, None), (2, 2, 20.0, None, None, None)]
    else:
        rows = [(1, 1, 1.0, 100, None, "a"), (2, 2, 2.0, None, 2.5, None)]
    rows.append((3, 3, 3.0, 300, None, None))
    if inserts(strategy):
        rows.append((3, 33, 30.0, None, None, None))
    rows.append((4, 4, 4.0, None, 4.5, "d"))
    if inserts(strategy):
        rows.append((5, 5, 50.0, None, None, None))
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=target.schema)

    assert stored_fields(lib, "sym") == fields_before
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@merge_strategy_param
@pytest.mark.parametrize(
    "target_type, source_type, stored_type, target_values, source_values",
    [
        # The source values do not fit in int8
        (pa.int8(), pa.int16(), DataType.INT16, (2, 5), (1000, 4000, 7000)),
        # The source values are not exact in float32
        (pa.float32(), pa.float64(), DataType.FLOAT64, (2.5, 5.5), (0.1, 0.4, 0.7)),
    ],
    ids=["int8_int16", "float32_float64"],
)
def test_dynamic_schema_sparse_column_type_promotion(
    lmdb_library_dynamic_schema,
    arrow_format,
    strategy,
    target_type,
    source_type,
    stored_type,
    target_values,
    source_values,
):
    """A column with nulls on both sides is stored with the wider source type and its nulls are preserved."""
    lib = lmdb_library_dynamic_schema
    target_2, target_5 = target_values
    source_1, source_4, source_7 = source_values
    target = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5),
            "k": pa.array([1, 2, 3, 4, 5], type=pa.int64()),
            "v": pa.array([None, target_2, None, None, target_5], type=target_type),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # Days 1, 2 and 3 match, day 4 differs in k, days 6 and 7 are after the last target row
    source = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 6, 7),
            "k": pa.array([1, 2, 3, 44, 6, 7], type=pa.int64()),
            "v": pa.array([source_1, None, None, source_4, None, source_7], type=source_type),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["k"])

    rows = [(1, 1, source_1), (2, 2, None)] if updates(strategy) else [(1, 1, None), (2, 2, target_2)]
    rows += [(3, 3, None), (4, 4, None)]
    if inserts(strategy):
        rows.append((4, 44, source_4))
    rows.append((5, 5, target_5))
    if inserts(strategy):
        rows += [(6, 6, None), (7, 7, source_7)]
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=source.schema)

    expected_fields = [("ts", DataType.NANOSECONDS_UTC64), ("k", DataType.INT64), ("v", stored_type)]
    assert stored_fields(lib, "sym") == expected_fields
    assert segment_fields(lib, "sym") == [expected_fields]
    polars.testing.assert_frame_equal(
        lib.read("sym", output_format="polars").data, pl.from_arrow(expected), check_exact=True
    )


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_sparse_column_missing_in_first_row_slice(lmdb_library_dynamic_schema, arrow_format, strategy):
    """The source writes values and nulls to a row slice without the columns and to one that has them with nulls."""
    lib = lmdb_library_dynamic_schema
    first = pa.table({"ts": ts(1, 2, 3), "k": pa.array([1, 2, 3], type=pa.int64())})
    second = pa.table(
        {
            "ts": ts(5, 6, 7, 8),
            "k": pa.array([5, 6, 7, 8], type=pa.int64()),
            "int": pa.array([500, None, 700, None], type=pa.int64()),
            "float": pa.array([5.5, None, None, 8.5], type=pa.float64()),
            "string": pa.array(["e", None, "g", None], type=pa.string()),
        }
    )
    write_arrow(lib, "sym", first, arrow_format, index_column=True)
    lib.append("sym", to_format(second, arrow_format), index_column=True)
    fields_before = stored_fields(lib, "sym")
    # Days 1, 2, 5 and 6 match, days 3 and 7 differ in k, day 4 is between the row slices, day 9 is after the last one
    source = pa.table(
        {
            "ts": ts(1, 2, 3, 4, 5, 6, 7, 9),
            "k": pa.array([1, 2, 33, 4, 5, 6, 77, 9], type=pa.int64()),
            "int": pa.array([-1, None, -3, None, None, -6, None, -9], type=pa.int64()),
            "float": pa.array([-1.5, None, None, -4.5, None, -6.5, -7.5, None], type=pa.float64()),
            "string": pa.array(["A", None, "C", None, None, "F", None, "I"], type=pa.string()),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["k"])

    rows = [(1, 1, -1, -1.5, "A") if updates(strategy) else (1, 1, None, None, None)]
    rows += [(2, 2, None, None, None), (3, 3, None, None, None)]
    if inserts(strategy):
        rows += [(3, 33, -3, None, "C"), (4, 4, None, -4.5, None)]
    if updates(strategy):
        rows += [(5, 5, None, None, None), (6, 6, -6, -6.5, "F")]
    else:
        rows += [(5, 5, 500, 5.5, "e"), (6, 6, None, None, None)]
    rows.append((7, 7, 700, None, "g"))
    if inserts(strategy):
        rows.append((7, 77, None, -7.5, None))
    rows.append((8, 8, None, 8.5, None))
    if inserts(strategy):
        rows.append((9, 9, -9, None, "I"))
    days, *columns = zip(*rows)
    expected = pa.table([ts(*days), *columns], schema=second.schema)

    assert stored_fields(lib, "sym") == fields_before
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


def write_int64_and_float64_row_slices(lib, arrow_format):
    """Two row slices that store "v" as int64 and then as float64, so its descriptor type is float64."""
    first = pa.table(
        {
            "ts": ts(1, 2, 3),
            "k": pa.array([1, 2, 3], type=pa.int64()),
            "v": pa.array([10, 20, 30], type=pa.int64()),
        }
    )
    second = pa.table(
        {
            "ts": ts(5, 6),
            "k": pa.array([5, 6], type=pa.int64()),
            "v": pa.array([5.5, 6.5], type=pa.float64()),
        }
    )
    write_arrow(lib, "sym", first, arrow_format, index_column=True)
    lib.append("sym", to_format(second, arrow_format), index_column=True)
    assert [dict(fields)["v"] for fields in segment_fields(lib, "sym")] == [DataType.INT64, DataType.FLOAT64]
    assert dict(stored_fields(lib, "sym"))["v"] == DataType.FLOAT64


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_all_null_float_source_rejected_by_int64_row_slice(
    lmdb_library_dynamic_schema, arrow_format, strategy
):
    """A float64 source without any values is rejected by a row slice that stores int64."""
    lib = lmdb_library_dynamic_schema
    write_int64_and_float64_row_slices(lib, arrow_format)
    # Day 2 matches, day 3 differs in k. Both are in the int64 row slice
    source = pa.table(
        {
            "ts": ts(2, 3),
            "k": pa.array([2, 33], type=pa.int64()),
            "v": pa.array([None, None], type=pa.float64()),
        }
    )
    assert_arrow_merge_rejected(
        lib,
        "sym",
        source,
        arrow_format,
        SchemaException,
        "which cannot hold every 64 bit integer",
        strategy=strategy,
        on=["k"],
    )


@arrow_format_param
@merge_strategy_param
def test_dynamic_schema_sparse_int32_source_keeps_int64_row_slice(lmdb_library_dynamic_schema, arrow_format, strategy):
    """An int32 source with nulls is accepted by an int64 row slice of a float64 column, which stays int64."""
    lib = lmdb_library_dynamic_schema
    write_int64_and_float64_row_slices(lib, arrow_format)
    # Days 1 and 2 match, day 3 differs in k, day 7 is after the last target row and goes to the float64 row slice
    source = pa.table(
        {
            "ts": ts(1, 2, 3, 3, 7),
            "k": pa.array([1, 2, 33, 34, 7], type=pa.int64()),
            "v": pa.array([-1, None, -3, None, -7], type=pa.int32()),
        }
    )
    lib.merge("sym", to_format(source, arrow_format), index_column=True, strategy=strategy, on=["k"])

    rows = [(1, 1, -1.0), (2, 2, None)] if updates(strategy) else [(1, 1, 10.0), (2, 2, 20.0)]
    rows.append((3, 3, 30.0))
    if inserts(strategy):
        rows += [(3, 33, -3.0), (3, 34, None)]
    rows += [(5, 5, 5.5), (6, 6, 6.5)]
    if inserts(strategy):
        rows.append((7, 7, -7.0))
    days, k, v = zip(*rows)
    expected = pa.table({"ts": ts(*days), "k": pa.array(k, type=pa.int64()), "v": pa.array(v, type=pa.float64())})

    assert [dict(fields)["v"] for fields in segment_fields(lib, "sym")] == [DataType.INT64, DataType.FLOAT64]
    assert dict(stored_fields(lib, "sym"))["v"] == DataType.FLOAT64
    polars.testing.assert_frame_equal(lib.read("sym", output_format="polars").data, pl.from_arrow(expected))


@arrow_format_param
@merge_strategy_param
@pytest.mark.parametrize("source_values", [[2.0, None, 5.0], [None, None, None]], ids=["some_nulls", "only_nulls"])
def test_dynamic_schema_sparse_float_source_rejected_by_int64_target(
    lmdb_library_dynamic_schema, arrow_format, strategy, source_values
):
    """A float64 source is rejected by an int64 column with nulls, whether or not the source has values."""
    lib = lmdb_library_dynamic_schema
    target = pa.table(
        {
            "ts": ts(1, 2, 3),
            "k": pa.array([1, 2, 3], type=pa.int64()),
            "v": pa.array([10, None, 30], type=pa.int64()),
        }
    )
    write_arrow(lib, "sym", target, arrow_format, index_column=True)
    # Day 2 matches, day 3 differs in k, day 5 is after the last target row
    source = pa.table(
        {
            "ts": ts(2, 3, 5),
            "k": pa.array([2, 33, 5], type=pa.int64()),
            "v": pa.array(source_values, type=pa.float64()),
        }
    )
    assert_arrow_merge_rejected(
        lib,
        "sym",
        source,
        arrow_format,
        SchemaException,
        "which cannot hold every 64 bit integer",
        strategy=strategy,
        on=["k"],
    )


@on_param
@data_format_param
@merge_strategy_param
def test_dynamic_schema_row_slicing_all_row_slices_touched(lmdb_library_factory, on, data_format, strategy):
    """Every row slice has matched rows and gets inserted rows. Row slices that become too long are cut again."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=True))
    target = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "k": pa.array([1, 3, 5, 7, 9, 11], type=pa.int64()),
            "v": pa.array([1.0, 3.0, 5.0, 7.0, 9.0, 11.0], type=pa.float64()),
            "target_only": pa.array(["a", "b", "c", "d", "e", "f"], type=pa.string()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    day_0 = pd.Timestamp(2023, 12, 31)
    # Days 1, 5 and 9 always match, one in each row slice. Day 7 matches only when k is not in on. Days 2, 6 and 10 are
    # between the two rows of a row slice, day 0 is before the first row slice, days 12 to 15 are after the last.
    source = pa.table(
        {
            "ts": pa.concat_arrays(
                [pa.array([day_0], type=pa.timestamp("ns")), ts(1, 2, 5, 6, 7, 9, 10, 12, 13, 14, 15)]
            ),
            "k": pa.array([0, 1, 2, 5, 6, 77, 9, 10, 12, 13, 14, 15], type=pa.int64()),
            "v": pa.array(
                [0.5, 10.0, 20.0, 50.0, 60.0, 70.0, 90.0, 100.0, 120.0, 130.0, 140.0, 150.0], type=pa.float64()
            ),
            "source_only": pa.array([100, 101, 102, 105, 106, 107, 109, 110, 112, 113, 114, 115], type=pa.int64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=strategy, on=on)

    day_7_matches = on == []
    # Rows of day, k, v, target_only and source_only
    rows = []
    if inserts(strategy):
        rows.append((0, 0, 0.5, None, 100))
    rows.append((1, 1, 10.0, None, 101) if updates(strategy) else (1, 1, 1.0, "a", None))
    if inserts(strategy):
        rows.append((2, 2, 20.0, None, 102))
    rows.append((3, 3, 3.0, "b", None))
    rows.append((5, 5, 50.0, None, 105) if updates(strategy) else (5, 5, 5.0, "c", None))
    if inserts(strategy):
        rows.append((6, 6, 60.0, None, 106))
    if day_7_matches and updates(strategy):
        rows.append((7, 77, 70.0, None, 107))
    else:
        rows.append((7, 7, 7.0, "d", None))
    if not day_7_matches and inserts(strategy):
        rows.append((7, 77, 70.0, None, 107))
    rows.append((9, 9, 90.0, None, 109) if updates(strategy) else (9, 9, 9.0, "e", None))
    if inserts(strategy):
        rows.append((10, 10, 100.0, None, 110))
    rows.append((11, 11, 11.0, "f", None))
    if inserts(strategy):
        rows += [(n, n, 10.0 * n, None, 100 + n) for n in (12, 13, 14, 15)]
    days, *columns = zip(*rows)
    expected = pa.table(
        [pa.array([day_0 + pd.Timedelta(days=day) for day in days], type=pa.timestamp("ns")), *columns],
        schema=target.schema.append(pa.field("source_only", pa.int64())),
    )

    assert_merge_result(lib, "sym", data_format, expected)
    assert stored_fields(lib, "sym") == [
        ("ts", DataType.NANOSECONDS_UTC64),
        ("k", DataType.INT64),
        ("v", DataType.FLOAT64),
        ("target_only", DataType.UTF_DYNAMIC64),
        ("source_only", DataType.INT64),
    ]
    # All row slices were rewritten with the same columns, so the static schema check of the index key applies
    index_df = lib._dev_tools.library_tool().read_index("sym")
    assert_index_key_structure_static_schema(index_df, rows_per_segment=2)
    assert index_df["start_row"].iloc[0] == 0
    assert index_df["end_row"].iloc[-1] == len(rows)


@on_param
@data_format_param
def test_dynamic_schema_row_slicing_update_keeps_untouched_row_slices(lmdb_library_factory, on, data_format):
    """Update only rewrites the row slice with the matched row. The others keep their data keys and do not get the
    column that only the source has."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=True))
    target = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "k": pa.array([1, 3, 5, 7, 9, 11], type=pa.int64()),
            "v": pa.array([1.0, 3.0, 5.0, 7.0, 9.0, 11.0], type=pa.float64()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    lib_tool = lib._dev_tools.library_tool()
    keys_before = lib_tool.read_to_keys(latest_index_key(lib, "sym"))
    fields_before = stored_fields(lib, "sym")
    # Only day 5 matches, it is in the second row slice. Days 2 and 10 are inside the other two row slices.
    source = pa.table(
        {
            "ts": ts(2, 5, 10),
            "k": pa.array([2, 5, 10], type=pa.int64()),
            "v": pa.array([20.0, 50.0, 100.0], type=pa.float64()),
            "source_only": pa.array([102, 105, 110], type=pa.int64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=MergeStrategy("update", "do_nothing"), on=on)

    keys_after = lib_tool.read_to_keys(latest_index_key(lib, "sym"))
    assert len(keys_before) == len(keys_after) == 3
    assert [after == before for before, after in zip(keys_before, keys_after)] == [True, False, True]
    fields_after = fields_before + [("source_only", DataType.INT64)]
    assert segment_fields(lib, "sym") == [fields_before, fields_after, fields_before]
    assert stored_fields(lib, "sym") == fields_after
    expected = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "k": pa.array([1, 3, 5, 7, 9, 11], type=pa.int64()),
            "v": pa.array([1.0, 3.0, 50.0, 7.0, 9.0, 11.0], type=pa.float64()),
            "source_only": pa.array([None, None, 105, None, None, None], type=pa.int64()),
        }
    )
    assert_merge_result(lib, "sym", data_format, expected)


@on_param
@data_format_param
def test_dynamic_schema_row_slicing_insert_with_all_rows_matched(lmdb_library_factory, on, data_format):
    """Insert only with nothing to insert keeps all data keys and still adds the source column to the descriptor."""
    lib = lmdb_library_factory(arcticdb.LibraryOptions(rows_per_segment=2, dynamic_schema=True))
    target = pa.table(
        {
            "ts": ts(1, 3, 5, 7, 9, 11),
            "k": pa.array([1, 3, 5, 7, 9, 11], type=pa.int64()),
            "v": pa.array([1.0, 3.0, 5.0, 7.0, 9.0, 11.0], type=pa.float64()),
        }
    )
    write_segments(lib, "sym", [target], data_format)
    lib_tool = lib._dev_tools.library_tool()
    index_key_before = latest_index_key(lib, "sym")
    keys_before = lib_tool.read_to_keys(index_key_before)
    fields_before = stored_fields(lib, "sym")
    # One matching row in each row slice
    source = pa.table(
        {
            "ts": ts(1, 7, 9),
            "k": pa.array([1, 7, 9], type=pa.int64()),
            "v": pa.array([10.0, 70.0, 90.0], type=pa.float64()),
            "source_only": pa.array([101, 107, 109], type=pa.int64()),
        }
    )
    merge_table(lib, "sym", source, data_format, strategy=MergeStrategy("do_nothing", "insert"), on=on)

    index_key_after = latest_index_key(lib, "sym")
    assert index_key_after.version_id == index_key_before.version_id + 1
    assert lib_tool.read_to_keys(index_key_after) == keys_before
    assert stored_fields(lib, "sym") == fields_before + [("source_only", DataType.INT64)]
    expected = target.append_column("source_only", pa.nulls(6, type=pa.int64()))
    assert_merge_result(lib, "sym", data_format, expected)


DYNAMIC_SCHEMA_ROW_RANGE_XFAIL = pytest.mark.xfail(
    raises=UserInputException,
    reason="Merge with dynamic schema does not support row range indexed data yet",
    strict=True,
)


@DYNAMIC_SCHEMA_ROW_RANGE_XFAIL
@merge_strategy_param
def test_dynamic_schema_row_range_same_columns(lmdb_library_dynamic_schema, strategy):
    """Matched rows are updated in place and unmatched source rows are appended in source order."""
    lib = lmdb_library_dynamic_schema
    target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "c": ["x", "y", "z"]})
    lib.write("sym", target)
    # a=3 and a=1 match, a=100 and a=99 do not
    source = pd.DataFrame({"a": [3, 100, 1, 99], "b": [30.0, 100.0, 10.0, 99.0], "c": ["Z", "M", "X", "N"]})
    lib.merge("sym", source, strategy=strategy, on=["a"])

    rows = (
        [(1, 10.0, "X"), (2, 2.0, "y"), (3, 30.0, "Z")] if updates(strategy) else list(target.itertuples(index=False))
    )
    if inserts(strategy):
        rows += [(100, 100.0, "M"), (99, 99.0, "N")]
    expected = pd.DataFrame(rows, columns=["a", "b", "c"])
    assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, expected)


@DYNAMIC_SCHEMA_ROW_RANGE_XFAIL
@merge_strategy_param
def test_dynamic_schema_row_range_different_columns(lmdb_library_dynamic_schema, strategy):
    """Rows written from the source are missing in the target-only column, all other rows are missing in the
    source-only column."""
    lib = lmdb_library_dynamic_schema
    target = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0], "target_only": ["x", "y", "z"]})
    lib.write("sym", target)
    # a=1 and a=3 match, a=99 does not
    source = pd.DataFrame({"a": [1, 3, 99], "b": [10.0, 30.0, 99.0], "source_only": [0.1, 0.3, 0.99]})
    lib.merge("sym", source, strategy=strategy, on=["a"])

    if updates(strategy):
        rows = [(1, 10.0, None, 0.1), (2, 2.0, "y", np.nan), (3, 30.0, None, 0.3)]
    else:
        rows = [(1, 1.0, "x", np.nan), (2, 2.0, "y", np.nan), (3, 3.0, "z", np.nan)]
    if inserts(strategy):
        rows.append((99, 99.0, None, 0.99))
    expected = pd.DataFrame(rows, columns=["a", "b", "target_only", "source_only"])
    assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, expected)
    assert stored_fields(lib, "sym") == [
        ("a", DataType.INT64),
        ("b", DataType.FLOAT64),
        ("target_only", DataType.UTF_DYNAMIC64),
        ("source_only", DataType.FLOAT64),
    ]


@merge_strategy_param
def test_dynamic_schema_row_range_upsert_missing_symbol(lmdb_library_dynamic_schema, strategy):
    """The inserting strategies write the source as a new symbol. Update only never inserts, so it raises."""
    lib = lmdb_library_dynamic_schema
    source = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0], "c": ["x", "y"]})
    if inserts(strategy):
        lib.merge("sym", source, strategy=strategy, on=["a"], upsert=True)
        assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, source)
    else:
        with pytest.raises(UserInputException):
            lib.merge("sym", source, strategy=strategy, on=["a"], upsert=True)
        assert not lib.has_symbol("sym")


@pytest.mark.parametrize("target_format", [OutputFormat.PANDAS, OutputFormat.PYARROW], ids=["pandas", "arrow"])
@merge_strategy_param
def test_dynamic_schema_row_range_empty_target(lmdb_library_dynamic_schema, target_format, strategy):
    """Merging into a symbol without rows writes the source rows only if the strategy inserts."""
    lib = lmdb_library_dynamic_schema
    source = pd.DataFrame({"a": [1, 2], "b": [1.0, 2.0], "c": ["x", "y"]})
    # An empty pandas DataFrame is stored as datetime indexed, an empty Arrow table as row range indexed
    if target_format == OutputFormat.PANDAS:
        target = source.iloc[:0]
    else:
        target = pa.table({"a": [1], "b": [1.0], "c": ["x"]}).slice(0, 0)
    lib.write("sym", target)
    before = lib.read("sym", output_format=OutputFormat.PANDAS).data
    assert len(before) == 0
    lib.merge("sym", source, strategy=strategy, on=["a"])
    expected = source if inserts(strategy) else before
    assert_frame_equal(lib.read("sym", output_format=OutputFormat.PANDAS).data, expected)


@merge_strategy_param
def test_dynamic_schema_duplicate_source_column_names_rejected(lmdb_library_dynamic_schema, strategy):
    lib = lmdb_library_dynamic_schema
    target = pd.DataFrame(
        {"a": [1, 2], "b": [1.0, 2.0]}, index=pd.DatetimeIndex([pd.Timestamp(2024, 1, 1), pd.Timestamp(2024, 1, 2)])
    )
    lib.write("sym", target)
    before = lib.read("sym", output_format=OutputFormat.PANDAS)
    fields_before = stored_fields(lib, "sym")
    # Day 2 matches, day 3 does not
    source = pd.DataFrame(
        [[20, 20.0, 21.0], [30, 30.0, 31.0]],
        columns=["a", "b", "b"],
        index=pd.DatetimeIndex([pd.Timestamp(2024, 1, 2), pd.Timestamp(2024, 1, 3)]),
    )
    with pytest.raises(ArcticException, match="Same column names not allowed in dynamic_schema"):
        lib.merge("sym", source, strategy=strategy)
    after = lib.read("sym", output_format=OutputFormat.PANDAS)
    assert after.version == before.version
    assert_frame_equal(after.data, before.data)
    assert stored_fields(lib, "sym") == fields_before
