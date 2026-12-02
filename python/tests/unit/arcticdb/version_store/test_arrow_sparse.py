"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from hypothesis import assume, given, settings, strategies as st
from hypothesis.extra.pandas import columns, data_frames

import polars as pl
from polars.testing import assert_frame_equal as polars_assert_frame_equal

from arcticdb import concat
from arcticdb.options import ArrowOutputStringFormat, LibraryOptions, OutputFormat
from arcticdb.util.hypothesis import use_of_function_scoped_fixtures_in_hypothesis_checked
from arcticdb.util.arrow import convert_arrow_to_pandas_for_tests
from arcticdb.util.test import arrow_string_read, assert_frame_equal, assert_frame_equal_with_arrow_for_sparse
from arcticdb.version_store.processing import QueryBuilder
from tests.util.arrow import assert_arrow_equal, to_format, undictionarify_table


@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.parametrize("use_query_builder", [True, False])
@pytest.mark.parametrize("row_range_start", list(range(15)))
@pytest.mark.parametrize("row_range_width", [0, 1, 2, 5, 7, 10, 14, 15])
def test_sparse_arrow_row_range(
    in_memory_store_factory, dynamic_schema, use_query_builder, row_range_start, row_range_width
):
    lib = in_memory_store_factory(segment_row_size=5, dynamic_schema=dynamic_schema)
    lib.set_output_format("pyarrow")
    sym = "test_sparse_arrow_row_range"
    # Three segments of 5 rows with complementary null patterns across dtypes
    str_data = [None, "a", None, "b", None, "c", None, None, None, None, None, None, "d", "e", "f"]
    table = pa.table(
        {
            "int_col": pa.array([1, None, 2, None, 3, 4, None, None, None, None, None, 5, 6, 7, 8], pa.int64()),
            "float_col": pa.array(
                [None, 1.0, None, 2.0, None, None, None, 3.0, None, None, 4.0, None, None, 5.0, None],
                pa.float64(),
            ),
            "bool_col": pa.array(
                [True, None, False, None, True, None, None, None, True, False, None, True, False, True, None],
                pa.bool_(),
            ),
            "str_col": pa.array(str_data, pa.string()),
            "large_str_col": pa.array(str_data, pa.large_string()),
            "cat_str_col": pa.array(str_data, pa.large_string()),
        }
    )
    lib.write(sym, table)
    row_range = (row_range_start, row_range_start + row_range_width)
    expected = table.slice(offset=row_range_start, length=row_range_width)
    if use_query_builder:
        q = QueryBuilder().row_range(row_range)
        received = lib.read(sym, query_builder=q).data
        received_pandas = lib.read(sym, query_builder=q, output_format="PANDAS").data
    else:
        received = lib.read(sym, row_range=row_range).data
        received_pandas = lib.read(sym, row_range=row_range, output_format="PANDAS").data
    assert expected.equals(undictionarify_table(received))
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.parametrize("use_query_builder", [True, False])
@pytest.mark.parametrize("date_range_start", list(pd.date_range("2025-01-01", periods=15)))
@pytest.mark.parametrize("date_range_width", [0, 1, 2, 5, 7, 10, 14, 15])
def test_sparse_arrow_date_range(
    in_memory_store_factory, dynamic_schema, use_query_builder, date_range_start, date_range_width
):
    lib = in_memory_store_factory(segment_row_size=5, dynamic_schema=dynamic_schema)
    lib.set_output_format("pyarrow")
    sym = "test_sparse_arrow_date_range"
    # Three segments of 5 rows with complementary null patterns across dtypes
    dates = pd.date_range("2025-01-01", periods=15)
    str_data = [None, "a", None, "b", None, "c", None, None, None, None, None, None, "d", "e", "f"]
    table = pa.table(
        {
            "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
            "int_col": pa.array([1, None, 2, None, 3, 4, None, None, None, None, None, 5, 6, 7, 8], pa.int64()),
            "float_col": pa.array(
                [None, 1.0, None, 2.0, None, None, None, 3.0, None, None, 4.0, None, None, 5.0, None],
                pa.float64(),
            ),
            "bool_col": pa.array(
                [True, None, False, None, True, None, None, None, True, False, None, True, False, True, None],
                pa.bool_(),
            ),
            "str_col": pa.array(str_data, pa.string()),
            "large_str_col": pa.array(str_data, pa.large_string()),
            "cat_str_col": pa.array(str_data, pa.large_string()),
        }
    )
    lib.write(sym, table, index_column=True)
    date_range = (date_range_start, date_range_start + pd.Timedelta(days=date_range_width - 1))
    offset = (date_range_start - pd.Timestamp("2025-01-01")).days
    expected = table.slice(offset=offset, length=date_range_width)
    if use_query_builder:
        q = QueryBuilder().date_range(date_range)
        received = lib.read(sym, query_builder=q).data
        received_pandas = lib.read(sym, query_builder=q, output_format="PANDAS").data.reset_index()
    else:
        received = lib.read(sym, date_range=date_range).data
        received_pandas = lib.read(sym, date_range=date_range, output_format="PANDAS").data.reset_index()
    assert expected.equals(undictionarify_table(received))
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


# The kept rows of the end-truncated last segment have no nulls, but the rows cut off do. Rows 3-12 make that
# segment's validity bitmap 13 bits (2 bytes) for a 3-row block when sized in frame rows, which ASan reports as
# new-delete-type-mismatch when sparrow frees it as 1 byte. Rows 6-12 start inside the second segment, so the frame
# starts there too. Pandas output with pyarrow-backed strings decodes strings through the same Arrow handler.
@pytest.mark.parametrize("first_row, last_row", [(3, 12), (6, 12)], ids=["starts_in_first", "starts_in_second"])
@pytest.mark.parametrize("use_date_range", [True, False], ids=["date_range", "row_range"])
@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.parametrize("column_group_size", [127, 2], ids=["one_column_slice", "column_sliced"])
@pytest.mark.parametrize("output", ["pyarrow", "pandas_pyarrow_strings"])
def test_sparse_arrow_read_ends_inside_later_segment(
    in_memory_store_factory, first_row, last_row, use_date_range, dynamic_schema, column_group_size, output
):
    if dynamic_schema and column_group_size == 2:
        pytest.skip("Dynamic schema ignores column_group_size, so this would repeat one_column_slice")
    lib = in_memory_store_factory(
        segment_row_size=5, column_group_size=column_group_size, dynamic_schema=dynamic_schema
    )
    sym = "test_sparse_arrow_read_ends_inside_later_segment"
    dates = pd.date_range("2025-01-01", periods=15)
    valid = [True, False, True, True, True, True, False, True, True, True, True, True, True, False, True]
    table = pa.table(
        {
            "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
            "int_col": pa.array([i if v else None for i, v in enumerate(valid)], pa.int64()),
            "float_col": pa.array([float(i) if v else None for i, v in enumerate(valid)], pa.float64()),
            "bool_col": pa.array([bool(i % 2) if v else None for i, v in enumerate(valid)], pa.bool_()),
            "str_col": pa.array([str(i) if v else None for i, v in enumerate(valid)], pa.large_string()),
        }
    )
    lib.write(sym, table, index_column=True)
    expected = table.slice(first_row, last_row - first_row + 1)
    read_kwargs = (
        {"date_range": (dates[first_row], dates[last_row])}
        if use_date_range
        else {"row_range": (first_row, last_row + 1)}
    )
    if output == "pandas_pyarrow_strings":
        with arrow_string_read(True):
            received = lib.read(sym, output_format=OutputFormat.PANDAS, **read_kwargs).data.reset_index()
        assert str(received["str_col"].dtype) == "str"
        # Convert before slicing: on Windows, pyarrow 21's fill_null is wrong for a sliced int64 array with nulls
        expected_pandas = convert_arrow_to_pandas_for_tests(table).iloc[first_row : last_row + 1].reset_index(drop=True)
        expected_pandas["str_col"] = pd.array(
            expected["str_col"].to_pylist(), dtype=pd.StringDtype(storage="pyarrow", na_value=np.nan)
        )
        assert_frame_equal(expected_pandas, received, check_column_type=False)
        return
    received = lib.read(sym, output_format=OutputFormat.PYARROW, **read_kwargs).data
    assert expected.equals(undictionarify_table(received))
    for name in ["int_col", "float_col", "bool_col", "str_col"]:
        last_chunk = received.column(name).chunks[-1]
        assert last_chunk.null_count == 0, name
        assert last_chunk.buffers()[0] is None, name


@pytest.mark.parametrize(
    "values, rows_per_segment, first_row, last_row",
    [
        ([None, False], 1, 1, 1),
        ([True, None, False], 1, 2, 2),
        ([None, None, False, False], 1, 1, 1),
        ([None, None, False, False], 1, 1, 3),
        ([None, True, False], 2, 2, 2),
        ([True] * 8 + [None, False], 9, 9, 9),
    ],
)
@pytest.mark.parametrize("dynamic_schema", [True, False])
def test_bool_arrow_date_range_drops_whole_segment(
    in_memory_store_factory, values, rows_per_segment, first_row, last_row, dynamic_schema
):
    # Starting 1ns after the previous segment's last row still selects that segment, as reads treat its index key's
    # exclusive end (last row + 1ns) as inclusive, and the read then drops all of its rows
    lib = in_memory_store_factory(segment_row_size=rows_per_segment, dynamic_schema=dynamic_schema)
    sym = "test_bool_arrow_date_range_drops_whole_segment"
    dates = pd.date_range("2025-01-06", periods=len(values), freq="s")
    table = pa.table({"ts": pa.array(dates, pa.timestamp("ns")), "b": pa.array(values, pa.bool_())})
    lib.write(sym, table, index_column=True)
    date_range = (dates[first_row - 1] + pd.Timedelta(1, "ns"), dates[last_row])
    received = lib.read(sym, output_format=OutputFormat.PYARROW, date_range=date_range).data
    assert received.column("b").to_pylist() == values[first_row : last_row + 1]


@use_of_function_scoped_fixtures_in_hypothesis_checked
@settings(deadline=None)
@given(
    df=data_frames(
        columns(["float_col"], elements=st.floats(min_value=0, max_value=1000, allow_nan=False), fill=st.just(np.nan)),
    ),
    rows_per_slice=st.integers(2, 10),
    use_row_range=st.booleans(),
)
def test_sparse_arrow_hypothesis(in_memory_version_store_arrow, df, rows_per_slice, use_row_range):
    row_count = len(df)
    assume(row_count > 0)
    lib = in_memory_version_store_arrow
    lib._cfg.write_options.segment_row_size = rows_per_slice
    sym = "test_sparse_arrow_hypothesis"
    float_array = pa.Array.from_pandas(df["float_col"])
    # Derive int, bool, and str columns, propagating nulls from the float column
    vals = float_array.to_pylist()
    int_col = pa.array([None if v is None else round(v) for v in vals], pa.int64())
    bool_col = pa.array([None if v is None else v > 500.0 for v in vals], pa.bool_())
    str_data = [None if v is None else str(round(v)) for v in vals]
    str_col = pa.array(str_data, pa.string())
    large_str_col = pa.array(str_data, pa.large_string())
    cat_str_col = pa.array(str_data, pa.large_string())
    table = pa.table(
        {
            "float_col": float_array,
            "int_col": int_col,
            "bool_col": bool_col,
            "str_col": str_col,
            "large_str_col": large_str_col,
            "cat_str_col": cat_str_col,
        }
    )
    lib.write(sym, table)
    if use_row_range:
        row_range = (row_count // 3, (2 * row_count) // 3)
        expected = table.slice(offset=row_range[0], length=row_range[1] - row_range[0])
        received = lib.read(sym, row_range=row_range).data
        received_pandas = lib.read(sym, row_range=row_range, output_format="PANDAS").data
    else:
        expected = table
        received = lib.read(sym).data
        received_pandas = lib.read(sym, output_format="PANDAS").data
    assert expected.equals(undictionarify_table(received))
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


@pytest.mark.parametrize("column_group_size", [1, 2, 3])
@pytest.mark.parametrize("use_row_range", [False, True])
@pytest.mark.parametrize("index_column", [False, True])
@pytest.mark.parametrize(
    "columns",
    [
        ["a", "c"],
        ["b"],
    ],
)
def test_sparse_column_selection(in_memory_store_factory, column_group_size, use_row_range, index_column, columns):
    lib = in_memory_store_factory(column_group_size=column_group_size)
    lib.set_output_format("pyarrow")
    sym = "test_sparse_col_selection"
    if index_column:
        ts = pa.Array.from_pandas(pd.date_range("2025-01-01", periods=5), type=pa.timestamp("ns"))
        table = pa.table(
            {
                "ts": ts,
                "a": pa.array([1, None, 3, None, 5], pa.int64()),
                "b": pa.array([None, 2.0, None, 4.0, None], pa.float64()),
                "c": pa.array([True, None, False, None, True], pa.bool_()),
            }
        )
    else:
        table = pa.table(
            {
                "a": pa.array([1, None, 3, None, 5], pa.int64()),
                "b": pa.array([None, 2.0, None, 4.0, None], pa.float64()),
                "c": pa.array([True, None, False, None, True], pa.bool_()),
            }
        )
    lib.write(sym, table, index_column=index_column)
    row_range = (1, 4) if use_row_range else None
    expected_columns = (["ts"] if index_column else []) + columns
    expected_table = table.select(expected_columns)
    if use_row_range:
        expected_table = expected_table.slice(offset=1, length=3)
    received = lib.read(sym, columns=columns, row_range=row_range).data
    assert expected_table.equals(received)
    received_pandas = lib.read(sym, columns=columns, row_range=row_range, output_format="PANDAS").data
    if index_column:
        received_pandas = received_pandas.reset_index()
    assert_frame_equal_with_arrow_for_sparse(expected_table, received_pandas)


class TestSparseArrowQueryBuilder:
    sym = "TestSparseArrowQueryBuilder"

    @pytest.fixture(autouse=True)
    def setup(self, in_memory_version_store_arrow):
        lib = in_memory_version_store_arrow
        self.table = pa.table(
            {
                "ts": pa.Array.from_pandas(pd.date_range("2025-01-01", periods=8), type=pa.timestamp("ns")),
                "int_col": pa.array([1, None, 3, None, 5, None, 7, None], pa.int64()),
                "float_col": pa.array([None, 2.0, None, 4.0, None, 6.0, None, 8.0], pa.float64()),
            }
        )
        lib.write(self.sym, self.table, index_column=True)

    def test_filter_isnull(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["int_col"].isnull()]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.is_null(self.table.column("int_col"))
        expected = self.table.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_filter_notnull(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["int_col"].notnull()]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.is_valid(self.table.column("int_col"))
        expected = self.table.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_filter_equals(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["int_col"] == 3]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.equal(self.table.column("int_col"), 3)
        expected = self.table.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_filter_greater_than(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["int_col"] > 3]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.greater(self.table.column("int_col"), 3)
        expected = self.table.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param([1, 5, 7], id="no_none"),
            pytest.param(
                [1, 5, 7, None],
                id="with_none",
                marks=pytest.mark.xfail(
                    reason="QueryBuilder with isin None can't be constructed (monday: 11460233570)",
                    raises=Exception,
                ),
            ),
        ],
    )
    def test_filter_isin(self, in_memory_version_store_arrow, values):
        q = QueryBuilder()
        q = q[q["int_col"].isin(values)]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.is_in(self.table.column("int_col"), pa.array(values, pa.int64()))
        expected = self.table.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_filter_combined_columns(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[(q["int_col"].notnull()) & (q["float_col"].notnull())]
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        assert len(received) == 0
        received_pandas = in_memory_version_store_arrow.read(self.sym, query_builder=q, output_format="PANDAS").data
        assert len(received_pandas) == 0

    def test_project_multiple_cols(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q.apply("sum", q["int_col"] + 10)
        q = q.apply("product", q["int_col"] * q["float_col"])
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        sum = pc.add(self.table.column("int_col"), 10)
        product = pc.multiply(self.table.column("int_col"), self.table.column("float_col"))
        expected = self.table.append_column("sum", sum)
        expected = expected.append_column("product", product)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_filter_then_project(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["float_col"].notnull()]
        q = q.apply("doubled", q["float_col"] * 2)
        received = in_memory_version_store_arrow.read(self.sym, query_builder=q).data
        mask = pc.is_valid(self.table.column("float_col"))
        filtered = self.table.filter(mask)
        doubled = pc.multiply(filtered.column("float_col"), 2)
        expected = filtered.append_column("doubled", doubled)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym, query_builder=q, output_format="PANDAS"
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_date_range_with_filter(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["int_col"].notnull()]
        received = in_memory_version_store_arrow.read(
            self.sym,
            date_range=(pd.Timestamp("2025-01-02"), pd.Timestamp("2025-01-06")),
            query_builder=q,
        ).data
        sliced = self.table.slice(1, 5)
        mask = pc.is_valid(sliced.column("int_col"))
        expected = sliced.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym,
            date_range=(pd.Timestamp("2025-01-02"), pd.Timestamp("2025-01-06")),
            query_builder=q,
            output_format="PANDAS",
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)

    def test_row_range_with_filter(self, in_memory_version_store_arrow):
        q = QueryBuilder()
        q = q[q["float_col"].notnull()]
        received = in_memory_version_store_arrow.read(
            self.sym,
            row_range=(2, 6),
            query_builder=q,
        ).data
        sliced = self.table.slice(2, 4)
        mask = pc.is_valid(sliced.column("float_col"))
        expected = sliced.filter(mask)
        assert expected.equals(received)
        received_pandas = in_memory_version_store_arrow.read(
            self.sym,
            row_range=(2, 6),
            query_builder=q,
            output_format="PANDAS",
        ).data.reset_index()
        assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


@pytest.mark.parametrize("write_sparse", [True, False])
@pytest.mark.parametrize("append_sparse", [True, False])
def test_sparse_append_roundtrip(in_memory_version_store_arrow, write_sparse, append_sparse, arrow_output_format):
    lib = in_memory_version_store_arrow
    sym = "test_sparse_append_roundtrip"
    if write_sparse:
        str_data_1 = [None, "b", None]
        t1 = pa.table(
            {
                "int_col": pa.array([1, None, 3], pa.int64()),
                "float_col": pa.array([None, 2.0, None], pa.float64()),
                "bool_col": pa.array([True, None, False], pa.bool_()),
                "str_col": pa.array(str_data_1, pa.string()),
                "large_str_col": pa.array(str_data_1, pa.large_string()),
                "cat_str_col": pa.array(str_data_1, pa.large_string()),
            }
        )
    else:
        str_data_1 = ["a", "b", "c"]
        t1 = pa.table(
            {
                "int_col": pa.array([1, 2, 3], pa.int64()),
                "float_col": pa.array([1.0, 2.0, 3.0], pa.float64()),
                "bool_col": pa.array([True, False, True], pa.bool_()),
                "str_col": pa.array(str_data_1, pa.string()),
                "large_str_col": pa.array(str_data_1, pa.large_string()),
                "cat_str_col": pa.array(str_data_1, pa.large_string()),
            }
        )
    if append_sparse:
        str_data_2 = ["d", None, "f"]
        t2 = pa.table(
            {
                "int_col": pa.array([None, 5, None], pa.int64()),
                "float_col": pa.array([4.0, None, 6.0], pa.float64()),
                "bool_col": pa.array([None, True, None], pa.bool_()),
                "str_col": pa.array(str_data_2, pa.string()),
                "large_str_col": pa.array(str_data_2, pa.large_string()),
                "cat_str_col": pa.array(str_data_2, pa.large_string()),
            }
        )
    else:
        str_data_2 = ["d", "e", "f"]
        t2 = pa.table(
            {
                "int_col": pa.array([4, 5, 6], pa.int64()),
                "float_col": pa.array([4.0, 5.0, 6.0], pa.float64()),
                "bool_col": pa.array([False, True, False], pa.bool_()),
                "str_col": pa.array(str_data_2, pa.string()),
                "large_str_col": pa.array(str_data_2, pa.large_string()),
                "cat_str_col": pa.array(str_data_2, pa.large_string()),
            }
        )
    lib.write(sym, to_format(t1, arrow_output_format))
    lib.append(sym, to_format(t2, arrow_output_format))
    received = lib.read(sym, output_format=arrow_output_format).data
    expected = pa.concat_tables([t1, t2])
    assert_arrow_equal(expected, undictionarify_table(received))
    received_pandas = lib.read(sym, output_format="PANDAS").data
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


def test_sparse_append_all_nulls(lmdb_version_store_arrow):
    lib = lmdb_version_store_arrow
    sym = "test_sparse_append_all_nulls"
    t1 = pa.table({"col": pa.array([1, 2, 3], pa.int64())})
    t2 = pa.table({"col": pa.array([None, None, None], pa.int64())})
    lib.write(sym, t1)
    lib.append(sym, t2)
    received = lib.read(sym).data
    expected = pa.concat_tables([t1, t2])
    assert expected.equals(received)
    received_pandas = lib.read(sym, output_format="PANDAS").data
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


@pytest.mark.parametrize("column_group_size", [1, 3, 13, 100, 127, 400])
@pytest.mark.parametrize("segment_row_size", [1, 3, 100])
def test_sparse_write_many_all_null_columns(
    version_store_factory, encoding_version, column_group_size, segment_row_size
):
    lib = version_store_factory(
        encoding_version=int(encoding_version), column_group_size=column_group_size, segment_row_size=segment_row_size
    )
    num_rows = 5
    table = pa.table({f"c_{i}": pa.array([i if i % 20 == 0 else None] * num_rows, pa.int64()) for i in range(400)})
    lib.write("sym", table, index_column=False)
    assert table.equals(lib.read("sym", output_format="pyarrow").data)


@pytest.mark.parametrize("num_dense_columns", [50, 100, 126])
def test_sparse_read_trailing_all_null_column(version_store_factory, encoding_version, num_dense_columns):
    # LMDB rather than in-memory storage, so that a V1 read decodes the segment's protobuf header
    lib = version_store_factory(encoding_version=int(encoding_version))
    dense = {f"c_{i}": pa.array([i, i], pa.int64()) for i in range(num_dense_columns)}
    table = pa.table({**dense, "all_null": pa.array([None, None], pa.int64())})
    lib.write("sym", table, index_column=False)
    assert table.equals(lib.read("sym", output_format="pyarrow").data)


@pytest.mark.parametrize("write_sparse", [True, False])
@pytest.mark.parametrize("update_sparse", [True, False])
@pytest.mark.parametrize(
    "date_range",
    [
        pytest.param(None, id="no_date_range"),
        pytest.param((pd.Timestamp("2025-01-02"), pd.Timestamp("2025-01-05")), id="wider"),
        pytest.param(
            (pd.Timestamp("2025-01-03 12:00:00"), pd.Timestamp("2025-01-04")),
            id="narrower",
        ),
    ],
)
def test_sparse_update_roundtrip(
    in_memory_version_store_arrow, write_sparse, update_sparse, date_range, arrow_output_format
):
    lib = in_memory_version_store_arrow
    sym = "test_sparse_update_roundtrip"
    dates = pd.date_range("2025-01-01", periods=6)
    update_dates = pd.date_range("2025-01-03", periods=2)  # replaces rows 2 and 3
    if write_sparse:
        write_str_data = [None, "b", None, "d", None, "f"]
        write_table = pa.table(
            {
                "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
                "int_col": pa.array([1, None, 3, None, 5, 6], pa.int64()),
                "float_col": pa.array([None, 2.0, None, 4.0, None, None], pa.float64()),
                "bool_col": pa.array([True, None, False, None, True, False], pa.bool_()),
                "str_col": pa.array(write_str_data, pa.string()),
                "large_str_col": pa.array(write_str_data, pa.large_string()),
                "cat_str_col": pa.array(write_str_data, pa.large_string()),
            }
        )
    else:
        write_str_data = ["a", "b", "c", "d", "e", "f"]
        write_table = pa.table(
            {
                "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
                "int_col": pa.array([1, 2, 3, 4, 5, 6], pa.int64()),
                "float_col": pa.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], pa.float64()),
                "bool_col": pa.array([True, False, True, False, True, False], pa.bool_()),
                "str_col": pa.array(write_str_data, pa.string()),
                "large_str_col": pa.array(write_str_data, pa.large_string()),
                "cat_str_col": pa.array(write_str_data, pa.large_string()),
            }
        )
    if update_sparse:
        update_str_data = ["C", None]
        update_table = pa.table(
            {
                "ts": pa.Array.from_pandas(update_dates, type=pa.timestamp("ns")),
                "int_col": pa.array([None, 40], pa.int64()),
                "float_col": pa.array([30.0, None], pa.float64()),
                "bool_col": pa.array([None, True], pa.bool_()),
                "str_col": pa.array(update_str_data, pa.string()),
                "large_str_col": pa.array(update_str_data, pa.large_string()),
                "cat_str_col": pa.array(update_str_data, pa.large_string()),
            }
        )
    else:
        update_str_data = ["C", "D"]
        update_table = pa.table(
            {
                "ts": pa.Array.from_pandas(update_dates, type=pa.timestamp("ns")),
                "int_col": pa.array([30, 40], pa.int64()),
                "float_col": pa.array([30.0, 40.0], pa.float64()),
                "bool_col": pa.array([False, True], pa.bool_()),
                "str_col": pa.array(update_str_data, pa.string()),
                "large_str_col": pa.array(update_str_data, pa.large_string()),
                "cat_str_col": pa.array(update_str_data, pa.large_string()),
            }
        )
    lib.write(sym, to_format(write_table, arrow_output_format), index_column=True)
    lib.update(sym, to_format(update_table, arrow_output_format), date_range=date_range)

    # Compute expected
    start = date_range[0] if date_range is not None else update_dates[0]
    end = date_range[1] if date_range is not None else update_dates[-1]
    write_ts = write_table.column("ts").to_pylist()
    update_ts = update_table.column("ts").to_pylist()
    write_before = write_table.filter(pa.array([t < start for t in write_ts]))
    write_after = write_table.filter(pa.array([t > end for t in write_ts]))
    applied_update = update_table.filter(pa.array([start <= t <= end for t in update_ts]))
    expected = pa.concat_tables([write_before, applied_update, write_after])

    received = lib.read(sym, output_format=arrow_output_format).data
    assert_arrow_equal(expected, undictionarify_table(received))
    received_pandas = lib.read(sym, output_format="PANDAS").data.reset_index()
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


def test_sparse_update_all_nulls(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "test_sparse_update_all_nulls"
    dates = pd.date_range("2025-01-01", periods=4)
    write_table = pa.table(
        {
            "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
            "col": pa.array([1, 2, 3, 4], pa.int64()),
        }
    )
    lib.write(sym, write_table, index_column=True)
    update_dates = pd.date_range("2025-01-02", periods=2)
    update_table = pa.table(
        {
            "ts": pa.Array.from_pandas(update_dates, type=pa.timestamp("ns")),
            "col": pa.array([None, None], pa.int64()),
        }
    )
    lib.update(sym, update_table)
    received = lib.read(sym).data
    expected = pa.table(
        {
            "ts": pa.Array.from_pandas(dates, type=pa.timestamp("ns")),
            "col": pa.array([1, None, None, 4], pa.int64()),
        }
    )
    assert expected.equals(received)
    received_pandas = lib.read(sym, output_format="PANDAS").data.reset_index()
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


def test_sparse_dynamic_schema_combined(in_memory_store_factory):
    lib = in_memory_store_factory(dynamic_schema=True, dynamic_strings=True)
    lib.set_output_format(OutputFormat.PYARROW)
    sym = "test_sparse_dynschema_combined"
    # Segment 1: int_col (sparse) + bool_col (sparse), no str_col
    t1 = pa.table(
        {
            "int_to_float_col": pa.array([1, None, 3], pa.int64()),
            "bool_col": pa.array([True, None, False], pa.bool_()),
        }
    )
    # Segment 2: int_col as float64 (sparse, upgrades int64 from segment 1) + str_col (sparse), no bool_col
    str_data_2 = ["d", None, "f"]
    t2 = pa.table(
        {
            "int_to_float_col": pa.array([None, 5.0, None], pa.float64()),
            "str_col": pa.array(str_data_2, pa.string()),
            "large_str_col": pa.array(str_data_2, pa.large_string()),
            "cat_str_col": pa.array(str_data_2, pa.large_string()),
        }
    )
    # Segment 3: only bool_col
    t3 = pa.table(
        {
            "bool_col": pa.array([None, False], pa.bool_()),
        }
    )
    lib.write(sym, t1)
    lib.append(sym, t2)
    lib.append(sym, t3)
    received = lib.read(sym).data
    str_data_expected = [None, None, None, "d", None, "f", None, None]
    expected = pa.table(
        {
            "int_to_float_col": pa.array([1.0, None, 3.0, None, 5.0, None, None, None], pa.float64()),
            "bool_col": pa.array([True, None, False, None, None, None, None, False], pa.bool_()),
            "str_col": pa.array(str_data_expected, pa.string()),
            "large_str_col": pa.array(str_data_expected, pa.large_string()),
            "cat_str_col": pa.array(str_data_expected, pa.large_string()),
        }
    )
    assert expected.equals(undictionarify_table(received))
    received_pandas = lib.read(sym, output_format="PANDAS").data
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


@pytest.mark.parametrize(
    "write_type, append_type, result_type",
    [
        # Signed to signed
        pytest.param(pa.int8(), pa.int64(), pa.int64(), id="int8_to_int64"),
        pytest.param(pa.int64(), pa.int8(), pa.int64(), id="int64_to_int8"),
        # Unsigned to unsigned
        pytest.param(pa.uint8(), pa.uint32(), pa.uint32(), id="uint8_to_uint32"),
        # Unsigned to signed
        pytest.param(pa.uint8(), pa.int16(), pa.int16(), id="uint8_to_int16"),
        # Int to float
        pytest.param(pa.int16(), pa.float32(), pa.float32(), id="int16_to_float32"),
        pytest.param(pa.int32(), pa.float64(), pa.float64(), id="int32_to_float64"),
        # Float to float
        pytest.param(pa.float32(), pa.float64(), pa.float64(), id="float32_to_float64"),
    ],
)
@pytest.mark.parametrize("row_range", [None, (2, 6)])
def test_sparse_dynamic_schema_type_upgrade(
    in_memory_store_factory, write_type, append_type, result_type, row_range, arrow_output_format
):
    lib = in_memory_store_factory(dynamic_schema=True)
    lib.set_output_format(OutputFormat.PYARROW)
    sym = "test_sparse_type_upgrade"

    def make_array(values, nulls, typ):
        cast = float if pa.types.is_floating(typ) else int
        return pa.array([None if n else cast(v) for v, n in zip(values, nulls)], type=typ)

    t1 = pa.table({"col": make_array([1, 2, 3, 4], [False, True, False, True], write_type)})
    t2 = pa.table({"col": make_array([10, 20, 30, 40], [True, False, True, False], append_type)})

    lib.write(sym, to_format(t1, arrow_output_format))
    lib.append(sym, to_format(t2, arrow_output_format))

    expected = pa.table(
        {
            "col": make_array(
                [1, 2, 3, 4, 10, 20, 30, 40], [False, True, False, True, True, False, True, False], result_type
            )
        }
    )
    if row_range is not None:
        expected = expected.slice(offset=row_range[0], length=row_range[1] - row_range[0])

    received = lib.read(sym, row_range=row_range, output_format=arrow_output_format).data
    received_arrow = to_format(received, OutputFormat.PYARROW)
    assert received_arrow.schema.field("col").type == result_type
    assert_arrow_equal(expected, received)
    received_pandas = lib.read(sym, row_range=row_range, output_format="PANDAS").data
    assert_frame_equal_with_arrow_for_sparse(expected, received_pandas)


def _polars_agg_expr(col, op, alias=None):
    # drop_nulls() is required to match pandas resampling behavior for `first` and `last`.
    expr = getattr(pl.col(col).drop_nulls(), op)()
    return expr.alias(alias) if alias is not None else expr


def _assert_polars_equal_for_aggregation(received, expected, count_columns=None, check_row_order=True):
    if count_columns:
        # Polars groupby behaves differently to arcticdb groupby in two ways:
        # - Polars uses uint32 for counts where arcticdb uses uint64
        # - Polars returns 0 vs arcticdb returns null for group filled with only `null`s
        for col in count_columns:
            expected = expected.with_columns(
                pl.when(pl.col(col) == 0).then(None).otherwise(pl.col(col)).cast(pl.UInt64).alias(col)
            )
    # We use check_column_order=False because arcticdb and polars order aggregated columns differently.
    # We use check_dtypes=False because sum in polars can have different dtype to arcticdb.
    polars_assert_frame_equal(
        received, expected, check_row_order=check_row_order, check_column_order=False, check_dtypes=False
    )


def _check_query_result(lib, sym, q, expected, count_columns=None, check_row_order=True, **read_kwargs):
    received = lib.read(sym, query_builder=q, **read_kwargs).data
    _assert_polars_equal_for_aggregation(
        received, expected, count_columns=count_columns, check_row_order=check_row_order
    )
    received_pd = lib.read(sym, query_builder=q, output_format="PANDAS", **read_kwargs).data
    if not check_row_order:
        expected = expected.sort(expected.columns[0])
        received_pd = received_pd.sort_index()
    assert_frame_equal_with_arrow_for_sparse(
        expected.to_arrow(), received_pd.reset_index(), check_dtype=False, check_like=True
    )


class TestSparseArrowGroupBy:
    sym = "test_sparse_groupby"

    @pytest.fixture(autouse=True)
    def setup(self, in_memory_store_factory):
        self.lib = in_memory_store_factory(segment_row_size=3)
        self.lib.set_output_format(OutputFormat.POLARS)
        self.pldf = pl.DataFrame(
            {
                "group_str": ["a", "a", "b", "b", "b", "a", "all_null", "all_null"],
                "group_int": [1, 1, 2, 2, 2, 1, 3, 3],
                "int_col": [10, None, 30, None, 50, None, None, None],
                "float_col": [None, 2.0, None, 4.0, None, 6.0, None, None],
                "bool_col": [True, None, False, None, True, None, None, None],
            }
        )
        self.lib.write(self.sym, self.pldf)

    @pytest.mark.parametrize("agg_op", ["sum", "mean", "min", "max", "count"])
    @pytest.mark.parametrize("group_col", ["group_str", "group_int"])
    @pytest.mark.parametrize("agg_col", ["int_col", "float_col", "bool_col"])
    def test_single_agg(self, agg_op, group_col, agg_col):
        q = QueryBuilder().groupby(group_col).agg({agg_col: agg_op})
        expected = self.pldf.group_by(group_col).agg(getattr(pl.col(agg_col), agg_op)())
        count_columns = [agg_col] if agg_op == "count" else None
        _check_query_result(self.lib, self.sym, q, expected, count_columns=count_columns, check_row_order=False)

    @pytest.mark.parametrize("group_col", ["group_str", "group_int"])
    def test_named_aggs(self, group_col):
        agg_dict = {
            "int_sum": ("int_col", "sum"),
            "int_max": ("int_col", "max"),
            "float_mean": ("float_col", "mean"),
            "float_count": ("float_col", "count"),
        }
        q = QueryBuilder().groupby(group_col).agg(agg_dict)
        exprs = [getattr(pl.col(col), op)().alias(name) for name, (col, op) in agg_dict.items()]
        expected = self.pldf.group_by(group_col).agg(exprs)
        count_columns = [name for name, (_, op) in agg_dict.items() if op == "count"]
        _check_query_result(self.lib, self.sym, q, expected, count_columns=count_columns, check_row_order=False)


class TestSparseArrowResample:
    sym = "test_sparse_resample"

    # TODO: `origin` = one of (start_day, end, end_day, explicit timestamp) doesn't have polars equvalent.
    # Add sparse coverage for those origin values

    @pytest.fixture(autouse=True)
    def setup(self, in_memory_store_factory):
        self.lib = in_memory_store_factory(segment_row_size=4)
        self.lib.set_output_format(OutputFormat.POLARS)
        # First timestamp is 00:15 (mid-bucket) so `origin="start"` produces different bucket
        # boundaries than the default `origin="epoch"`.
        # Bucket 2 (hours 6-8) is fully null for every column when resampled at 3h
        ts = pd.date_range("2025-01-01", periods=12, freq="h").to_list()
        ts[0] = pd.Timestamp("2025-01-01 00:15")
        self.pldf = pl.DataFrame(
            {
                "ts": ts,
                "int_col": [1, None, 3, None, 5, None, None, None, None, None, 11, None],
                "float_col": [None, 2.0, None, 4.0, None, 6.0, None, None, None, 10.0, None, 12.0],
                "datetime_col": [
                    None,
                    pd.Timestamp("2025-02-02"),
                    None,
                    pd.Timestamp("2025-02-04"),
                    None,
                    pd.Timestamp("2025-02-06"),
                    None,
                    None,
                    None,
                    pd.Timestamp("2025-02-10"),
                    None,
                    pd.Timestamp("2025-02-12"),
                ],
                "str_col": [None, "b", None, "d", None, "f", None, None, None, "j", None, "l"],
            },
            schema_overrides={"ts": pl.Datetime("ns"), "datetime_col": pl.Datetime("ns")},
        )
        self.lib.write(self.sym, self.pldf, index_column=True)

    @pytest.mark.parametrize("agg_op", ["sum", "mean", "min", "max", "first", "last", "count"])
    @pytest.mark.parametrize("agg_col", ["int_col", "float_col", "datetime_col"])
    @pytest.mark.parametrize("rule", ["3h", "6h"])
    def test_single_agg(self, agg_op, agg_col, rule):
        if agg_col == "datetime_col" and agg_op == "sum":
            pytest.skip("sum is not a valid aggregation on a datetime column")
        q = QueryBuilder().resample(rule).agg({agg_col: agg_op})
        expected = self.pldf.group_by_dynamic("ts", every=rule).agg(_polars_agg_expr(agg_col, agg_op))
        count_columns = [agg_col] if agg_op == "count" else None
        _check_query_result(self.lib, self.sym, q, expected, count_columns=count_columns)

    @pytest.mark.parametrize("agg_op", ["first", "last"])
    @pytest.mark.parametrize("rule", ["3h", "6h"])
    def test_string_agg(self, agg_op, rule):
        q = QueryBuilder().resample(rule).agg({"str_col": agg_op})
        expected = self.pldf.group_by_dynamic("ts", every=rule).agg(_polars_agg_expr("str_col", agg_op))
        _check_query_result(self.lib, self.sym, q, expected)

    @pytest.mark.parametrize("rule", ["3h", "6h"])
    def test_named_aggs(self, rule):
        agg_dict = {
            "int_sum": ("int_col", "sum"),
            "float_max": ("float_col", "max"),
            "int_count": ("int_col", "count"),
            "float_first": ("float_col", "first"),
            "datetime_mean": ("datetime_col", "mean"),
            "datetime_first": ("datetime_col", "first"),
            "str_last": ("str_col", "last"),
        }
        q = QueryBuilder().resample(rule).agg(agg_dict)
        exprs = [_polars_agg_expr(col, op, name) for name, (col, op) in agg_dict.items()]
        expected = self.pldf.group_by_dynamic("ts", every=rule).agg(exprs)
        count_columns = [name for name, (_, op) in agg_dict.items() if op == "count"] or None
        _check_query_result(self.lib, self.sym, q, expected, count_columns=count_columns)

    @pytest.mark.parametrize("closed", ["left", "right"])
    @pytest.mark.parametrize("label", ["left", "right"])
    def test_closed_label(self, closed, label):
        q = QueryBuilder().resample("3h", closed=closed, label=label).agg({"int_col": "sum"})
        expected = self.pldf.group_by_dynamic("ts", every="3h", closed=closed, label=label).agg(pl.col("int_col").sum())
        _check_query_result(self.lib, self.sym, q, expected)

    # pandas/arcticdb use "min" as the minute unit; polars uses "m". Same offset, different spelling.
    @pytest.mark.parametrize("pd_offset,pl_offset", [("30min", "30m"), ("1h", "1h")])
    @pytest.mark.parametrize("rule", ["3h", "6h"])
    def test_offset(self, pd_offset, pl_offset, rule):
        q = QueryBuilder().resample(rule, offset=pd_offset).agg({"int_col": "sum"})
        expected = self.pldf.group_by_dynamic("ts", every=rule, offset=pl_offset).agg(pl.col("int_col").sum())
        _check_query_result(self.lib, self.sym, q, expected)

    @pytest.mark.parametrize("rule", ["3h", "6h"])
    def test_origin_start(self, rule):
        # Uses the shared pldf — its first timestamp is 00:15 so bucket boundaries with
        # origin="start" (00:15, 03:15, ...) differ from the default origin="epoch" (00:00, 03:00, ...).
        q = QueryBuilder().resample(rule, origin="start").agg({"int_col": "sum"})
        expected = self.pldf.group_by_dynamic("ts", every=rule, start_by="datapoint").agg(pl.col("int_col").sum())
        _check_query_result(self.lib, self.sym, q, expected)

    def test_with_date_range(self):
        start, end = pd.Timestamp("2025-01-01 03:00"), pd.Timestamp("2025-01-01 08:00")
        q = QueryBuilder().date_range((start, end)).resample("3h").agg({"int_col": "sum"})
        sliced = self.pldf.filter(pl.col("ts").is_between(start, end, closed="both"))
        expected = sliced.group_by_dynamic("ts", every="3h").agg(pl.col("int_col").sum())
        _check_query_result(self.lib, self.sym, q, expected)


@use_of_function_scoped_fixtures_in_hypothesis_checked
@settings(deadline=None)
@given(
    data=st.data(),
    rule=st.sampled_from(["1h", "2h", "3h", "6h"]),
    agg_op=st.sampled_from(["sum", "mean", "min", "max", "count", "first", "last"]),
)
def test_sparse_polars_resample_hypothesis(in_memory_version_store_arrow, data, rule, agg_op):
    # Draw a sorted list of unique minute-offsets within 5 days, then matching float values.
    # Unique sorted offsets give strictly-increasing timestamps so bucket sizes vary naturally.
    offsets = sorted(
        data.draw(st.lists(st.integers(min_value=0, max_value=7200), min_size=1, max_size=500, unique=True))
    )
    float_values = data.draw(
        st.lists(
            st.one_of(st.none(), st.floats(min_value=0, max_value=1000, allow_nan=False)),
            min_size=len(offsets),
            max_size=len(offsets),
        )
    )
    lib = in_memory_version_store_arrow
    lib.set_output_format(OutputFormat.POLARS)
    sym = "test_sparse_polars_resample_hypothesis"
    base = pd.Timestamp("2025-01-01")
    ts = [base + pd.Timedelta(minutes=int(m)) for m in offsets]
    pldf = pl.DataFrame(
        {"ts": ts, "float_col": float_values},
        schema_overrides={"ts": pl.Datetime("ns"), "float_col": pl.Float64},
    )
    lib.write(sym, pldf, index_column=True)
    q = QueryBuilder().resample(rule).agg({"float_col": agg_op})
    count_columns = ["float_col"] if agg_op == "count" else None
    expected = pldf.group_by_dynamic("ts", every=rule).agg(_polars_agg_expr("float_col", agg_op))
    _check_query_result(lib, sym, q, expected, count_columns=count_columns)


class TestSparseArrowConcat:
    @pytest.fixture(autouse=True)
    def setup(self, mem_library_factory):
        self.lib = mem_library_factory(LibraryOptions())
        self.lib._nvs.set_output_format(OutputFormat.POLARS)

    @pytest.mark.parametrize(
        "t1,t2",
        [
            (
                pl.DataFrame({"int_col": [1, None, 3], "float_col": [None, 2.0, None]}),
                pl.DataFrame({"int_col": [None, 5, None], "float_col": [4.0, None, 6.0]}),
            ),
            (
                pl.DataFrame({"a": [None, None, None], "b": [1.0, None, 3.0]}, schema_overrides={"a": pl.Int64}),
                pl.DataFrame({"a": [4, None, 6], "b": [None, None, None]}, schema_overrides={"b": pl.Float64}),
            ),
            (
                pl.DataFrame({"bool_col": [True, None, False], "str_col": [None, "b", None]}),
                pl.DataFrame({"bool_col": [None, True, None], "str_col": ["d", None, "f"]}),
            ),
        ],
        ids=["int_float", "all_sparse", "bool_string"],
    )
    def test_basic_concat(self, t1, t2):
        self.lib.write("sym1", t1)
        self.lib.write("sym2", t2)
        received = concat(self.lib.read_batch(["sym1", "sym2"], lazy=True)).collect().data
        expected = pl.concat([t1, t2])
        polars_assert_frame_equal(received, expected)

    @pytest.mark.parametrize("join", ["inner", "outer"])
    @pytest.mark.parametrize(
        "type1,type2",
        [
            pytest.param(pl.Float64, pl.Float64, id="same_type"),
            pytest.param(pl.Int32, pl.Int64, id="int32_and_int64"),
            pytest.param(pl.Int16, pl.Float32, id="int16_and_float32"),
            pytest.param(pl.Int64, pl.Float32, id="int64_and_float32"),
        ],
    )
    def test_different_columns(self, join, type1, type2):
        t1 = pl.DataFrame({"a": [1, None], "b": [None, 2]}, schema_overrides={"b": type1})
        t2 = pl.DataFrame({"b": [3, None], "c": [None, 4]}, schema_overrides={"b": type2})
        self.lib.write("s1", t1)
        self.lib.write("s2", t2)
        received = concat(self.lib.read_batch(["s1", "s2"], lazy=True), join).collect().data
        if join == "outer":
            expected = pl.concat([t1, t2], how="diagonal_relaxed")
        else:
            common = set(t1.columns) & set(t2.columns)
            expected = pl.concat([t1.select(common), t2.select(common)], how="vertical_relaxed")
        polars_assert_frame_equal(received, expected)

    def test_concat_with_index(self):
        t1 = pl.DataFrame(
            {"ts": pd.date_range("2025-01-01", periods=3, freq="h"), "val": [1, None, 3]},
            schema_overrides={"ts": pl.Datetime("ns")},
        )
        t2 = pl.DataFrame(
            {"ts": pd.date_range("2025-01-01T03:00:00", periods=3, freq="h"), "val": [None, 5, None]},
            schema_overrides={"ts": pl.Datetime("ns")},
        )
        self.lib.write("s1", t1, index_column=True)
        self.lib.write("s2", t2, index_column=True)
        received = concat(self.lib.read_batch(["s1", "s2"], lazy=True)).collect().data
        expected = pl.concat([t1, t2])
        polars_assert_frame_equal(received, expected)

    def test_concat_with_resample(self):
        t1 = pl.DataFrame(
            {"ts": pd.date_range("2025-01-01", periods=6, freq="h"), "val": [1, None, 3, None, 5, None]},
            schema_overrides={"ts": pl.Datetime("ns")},
        )
        t2 = pl.DataFrame(
            {"ts": pd.date_range("2025-01-01T06:00:00", periods=6, freq="h"), "val": [None, 8, None, 10, None, 12]},
            schema_overrides={"ts": pl.Datetime("ns")},
        )
        self.lib.write("r1", t1, index_column=True)
        self.lib.write("r2", t2, index_column=True)
        received = (
            concat(self.lib.read_batch(["r1", "r2"], lazy=True)).resample("3h").agg({"val": "sum"}).collect().data
        )
        combined = pl.concat([t1, t2]).sort("ts")
        expected = combined.group_by_dynamic("ts", every="3h").agg(pl.col("val").sum())
        polars_assert_frame_equal(received, expected)


# sort and regular finalize do the same thing when staged segments are internally sorted and disjoint
@pytest.mark.parametrize("method", ["finalize_staged_data", "sort_and_finalize_staged_data"])
@pytest.mark.parametrize(
    "values",
    [
        pa.array([0, 1, 2, 3, 4, 5], pa.int64()),
        pa.array([True, True, False, False, True, True], pa.bool_()),
        pa.array(["a", "bb", "cc", "cc", "d", "e"], pa.string()),
    ],
)
@pytest.mark.parametrize(
    "mask",
    [
        [False] * 6,
        [True, True, True, False, False, False],
        [False, False, False, True, True, True],
        [True, False, True, False, True, False],
    ],
)
def test_sparse_arrow_staging(arrow_library, method, values, mask):
    lib = arrow_library
    sym = "test_sparse_arrow_staging"
    table = pa.table(
        {
            "ts": pa.Array.from_pandas(pd.date_range("2026-01-01", periods=6), type=pa.timestamp("ns")),
            "col": pa.array(values, mask=mask),
        }
    )
    lib.stage(sym, table.slice(0, 3), index_column=True)
    lib.stage(sym, table.slice(3), index_column=True)
    getattr(lib, method)(sym)
    received = lib.read(sym).data
    assert received.equals(table)
    # To ensure test coverage parity, also check Pandas string columns with Nones in the mask positions
    if values.type == pa.string():
        df = table.to_pandas()
        df.set_index("ts", inplace=True)
        lib.stage(sym, df[:3])
        lib.stage(sym, df[3:])
        getattr(lib, method)(sym)
        received = lib.read(sym, output_format="pandas").data
        assert_frame_equal(received, df)


@pytest.mark.parametrize(
    "values",
    [
        pa.array([0, 1, 2, 3, 4, 5], pa.int64()),
        pa.array([True, True, False, False, True, True], pa.bool_()),
        pa.array(["a", "bb", "cc", "cc", "d", "e"], pa.string()),
    ],
)
@pytest.mark.parametrize(
    "mask",
    [
        [False] * 6,
        [True, True, True, False, False, False],
        [False, False, False, True, True, True],
        [True, False, True, False, True, False],
    ],
)
def test_sparse_arrow_sort_and_finalize_staged_data(arrow_library, values, mask):
    lib = arrow_library
    sym = "test_sparse_arrow_sort_and_finalize_staged_data"
    # Index values are internally unsorted in each staged segment, and the segment's time ranges overlap
    index = [pd.Timestamp(0), pd.Timestamp(10), pd.Timestamp(5), pd.Timestamp(7), pd.Timestamp(6), pd.Timestamp(11)]
    table = pa.table(
        {
            "ts": pa.Array.from_pandas(index, type=pa.timestamp("ns")),
            "col": pa.array(values, mask=mask),
        }
    )
    lib.stage(sym, table.slice(0, 3), validate_index=False, index_column=True)
    lib.stage(sym, table.slice(3), validate_index=False, index_column=True)
    lib.sort_and_finalize_staged_data(sym)
    received = lib.read(sym).data
    expected = table.sort_by("ts")
    assert received.equals(expected)
    # To ensure test coverage parity, also check Pandas string columns with Nones in the mask positions
    if values.type == pa.string():
        df = table.to_pandas()
        df.set_index("ts", inplace=True)
        lib.stage(sym, df[:3], validate_index=False)
        lib.stage(sym, df[3:], validate_index=False)
        lib.sort_and_finalize_staged_data(sym)
        received = lib.read(sym, output_format="pandas").data
        expected = df.sort_index()
        assert_frame_equal(received, expected)


BITMAGIC_BLOCK_ROWS = 65_536
# Longer than two BitMagic blocks
MANY_ROWS = 150_003
# Shorter than MANY_ROWS, so the read spans two segments
MANY_ROWS_SEGMENT_SIZE = 140_000
# A long run of nulls, giving GAP blocks
NULL_RUN = slice(80_000, 100_000)


@pytest.mark.parametrize("null_fraction", [0.0, 0.05, 0.5, 0.95, 0.999, 1.0])
@pytest.mark.parametrize(
    "row_range",
    [
        None,
        (1, MANY_ROWS - 3),  # Starts after the first row, ends before the last, spans both segments
        (63, BITMAGIC_BLOCK_ROWS + 65),  # Spans the first block boundary, unaligned to words
        (0, BITMAGIC_BLOCK_ROWS),  # Ends exactly on the first block boundary
        (70_000, 70_001),  # One row
        (MANY_ROWS - 1_000, MANY_ROWS),  # The tail, in the second segment
    ],
)
def test_sparse_arrow_many_rows(
    in_memory_store_factory, any_arrow_string_format, arrow_output_format, null_fraction, row_range
):
    # Sparse columns of several types, each several BitMagic blocks long, read back whole or in part
    if any_arrow_string_format == ArrowOutputStringFormat.SMALL_STRING and arrow_output_format == OutputFormat.POLARS:
        pytest.skip("Polars output does not support SMALL_STRING")
    lib = in_memory_store_factory(segment_row_size=MANY_ROWS_SEGMENT_SIZE)
    lib.set_arrow_string_format_default(any_arrow_string_format)
    rng = np.random.default_rng(42)
    mask = rng.random(MANY_ROWS) < null_fraction
    mask[NULL_RUN] = null_fraction > 0
    # Each column's nulls are shifted by a different amount, so their blocks start at different offsets
    table = pa.table(
        {
            "int_col": pa.array(rng.integers(-1000, 1000, MANY_ROWS), pa.int64(), mask=mask),
            "uint8_col": pa.array(rng.integers(0, 200, MANY_ROWS), pa.uint8(), mask=np.roll(mask, 1)),
            "float_col": pa.array(rng.random(MANY_ROWS), pa.float32(), mask=np.roll(mask, 7)),
            "str_col": pa.array(
                [f"id{v:03}" for v in rng.integers(0, 100, MANY_ROWS)], pa.large_string(), mask=np.roll(mask, 64)
            ),
        }
    )
    sym = "test_sparse_arrow_many_rows"
    lib.write(sym, table)
    received = lib.read(sym, row_range=row_range, output_format=arrow_output_format).data
    expected = table if row_range is None else table.slice(row_range[0], row_range[1] - row_range[0])
    if arrow_output_format == OutputFormat.POLARS:
        polars_assert_frame_equal(pl.from_arrow(expected), received, check_dtypes=False)
    else:
        received = undictionarify_table(received)
        assert received.num_rows == expected.num_rows
        for name in expected.column_names:
            assert received.column(name).cast(expected.schema.field(name).type).equals(expected.column(name)), name
