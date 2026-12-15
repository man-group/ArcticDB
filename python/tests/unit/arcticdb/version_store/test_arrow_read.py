import datetime

import pandas as pd
import numpy as np
import pytest
from packaging import version
from hypothesis import assume, given, settings, strategies as st
from hypothesis.extra.numpy import unsigned_integer_dtypes, integer_dtypes, floating_dtypes

from arcticdb.util.arrow import cast_string_columns
from arcticdb.util.test import assert_frame_equal_with_arrow
from arcticdb.version_store.processing import QueryBuilder, where
from arcticdb.options import OutputFormat, ArrowOutputStringFormat
import pyarrow as pa
import pyarrow.compute as pc
from arcticdb.util.hypothesis import (
    use_of_function_scoped_fixtures_in_hypothesis_checked,
    ENDIANNESS,
    supported_string_dtypes,
    dataframe_strategy,
    column_strategy,
)
import polars as pl
from arcticdb.util.test import get_sample_dataframe, make_dynamic
from arcticdb.util._versions import IS_PANDAS_ONE
from arcticdb_ext.storage import KeyType
from tests.util.mark import WINDOWS
from tests.util.arrow import arrow_output_string_format_to_pa_type, create_1d_arrow_structure


def test_basic(lmdb_version_store_arrow):
    lib = lmdb_version_store_arrow
    df = pd.DataFrame({"x": np.arange(10)})
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_basic_with_index(lmdb_version_store_arrow):
    lib = lmdb_version_store_arrow
    df = pd.DataFrame({"x": np.arange(10)}, index=pd.date_range(pd.Timestamp(0), periods=10))
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_basic_small_slices(in_memory_version_store_tiny_segment_arrow):
    lib = in_memory_version_store_tiny_segment_arrow
    df = pd.DataFrame({"x": np.arange(10)})
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_basic_small_slices_with_index(in_memory_version_store_tiny_segment_arrow):
    lib = in_memory_version_store_tiny_segment_arrow
    df = pd.DataFrame({"x": np.arange(10)}, index=pd.date_range(pd.Timestamp(0), periods=10))
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_double_columns(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    df = pd.DataFrame({"x": np.arange(10), "y": np.arange(10.0, 20.0)})
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_bool_columns(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    df = pd.DataFrame({"x": [i % 3 == 0 for i in range(10)], "y": [i % 2 == 0 for i in range(10)]})
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_read_empty(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "sym"
    df = pd.DataFrame()
    lib.write(sym, df)
    table = lib.read(sym).data
    expected = lib.read(sym, output_format=OutputFormat.PANDAS).data
    # During normalization when doing the write we attach an empty DateTimeIndex to the DataFrame. We correctly see it
    # in arrow
    assert table.column_names == ["__index__"]
    assert table.shape == (0, 1)
    # arcticdb read(output_format=PANDAS) produces `pd.RangeIndex(start=0, stop=0, step=1)` column index if no columns
    # pyarrow to_pandas produces `pd.Index([])` if no columns.
    expected.columns = pd.Index([])
    assert_frame_equal_with_arrow(table, expected)


def test_read_empty_column_filter(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "sym"
    df = pd.DataFrame({"col": [1, 2, 3]})
    lib.write(sym, df)
    # Table has no rows (because it has no columns)
    table = lib.read(sym, columns=[], implement_read_index=True).data
    assert table.column_names == []
    assert table.shape == (0, 0)
    # However in pandas we can have 3 rows even when no columns because pandas includes the row range index
    pandas_df = lib.read(sym, columns=[], implement_read_index=True, output_format=OutputFormat.PANDAS).data
    assert pandas_df.shape == (3, 0)


@pytest.mark.skipif(IS_PANDAS_ONE, reason="Different empty frame handling in pandas 1.x")
def test_read_empty_with_columns(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "sym"
    df = pd.DataFrame({"col_int": np.zeros(0, dtype=np.int32), "col_float": np.zeros(0, dtype=np.float64)})
    lib.write(sym, df)
    table = lib.read(sym).data
    expected = lib.read(sym, output_format=OutputFormat.PANDAS).data
    assert table.column_names == ["__index__", "col_int", "col_float"]
    assert table.shape == (0, 3)
    assert_frame_equal_with_arrow(table, expected)


def test_column_filtering(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    df = pd.DataFrame({"x": np.arange(10), "y": np.arange(10.0, 20.0)})
    lib.write("arrow", df)
    table = lib.read("arrow", columns=["y"]).data
    df = df.drop("x", axis=1)
    assert_frame_equal_with_arrow(table, df)


@pytest.mark.parametrize(
    "dynamic_strings",
    [
        True,
        pytest.param(
            False, marks=pytest.mark.skipif(WINDOWS, reason="Fixed-width string columns not supported on Windows")
        ),
    ],
)
def test_strings_basic(in_memory_version_store_arrow, dynamic_strings, any_arrow_string_format):
    lib = in_memory_version_store_arrow
    lib.set_arrow_string_format_default(any_arrow_string_format)
    df = pd.DataFrame({"x": ["mene", "mene", "tekel", "upharsin", ""]})
    lib.write("arrow", df, dynamic_strings=dynamic_strings)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


@pytest.mark.parametrize("row_range", [None, (2, 3), (2, 4), (2, 5), (2, 6), (3, 4), (3, 5), (3, 6)])
def test_strings_with_nones_and_nans(in_memory_version_store_tiny_segment_arrow, row_range, any_arrow_string_format):
    lib = in_memory_version_store_tiny_segment_arrow
    lib.set_arrow_string_format_default(any_arrow_string_format)
    # in_memory_version_store_tiny_segment_arrow has 2 rows per segment
    # This column is constructed so that every 2-element permutation of strings, Nones, and NaNs are tested
    df = pd.DataFrame(
        {
            "x": [
                "a",
                "b",
                "c",
                None,
                None,
                "d",
                "e",
                np.nan,
                np.nan,
                "f",
                None,
                None,
                None,
                np.nan,
                np.nan,
                None,
                np.nan,
                np.nan,
            ]
        }
    )
    lib.write("arrow", df, dynamic_strings=True)
    table = lib.read("arrow", row_range=row_range).data
    expected = lib.read("arrow", row_range=row_range, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)


@pytest.mark.parametrize("row_range", [None, (2, 3), (2, 5), (2, 6), (3, 5)])
@pytest.mark.parametrize("segment_size", [None, 1, 2, 1000])
@pytest.mark.parametrize("use_query_builder", [False, True])
def test_datetime_col_with_nats(version_store_factory, row_range, segment_size, use_query_builder):
    slicing_params = (
        {"segment_row_size": segment_size, "column_group_size": segment_size} if segment_size is not None else {}
    )
    lib = version_store_factory(**slicing_params, dynamic_strings=True)
    lib.set_output_format(OutputFormat.PYARROW)
    df = pd.DataFrame(
        {
            "x": pd.to_datetime(
                [
                    "2025-01-01",
                    "2025-01-02",
                    "2025-01-03",
                    pd.NaT,
                    pd.NaT,
                    "2025-01-04",
                    pd.NaT,
                    pd.NaT,
                ]
            )
        }
    )
    lib.write("arrow", df)
    if use_query_builder and row_range is not None:
        q = QueryBuilder().row_range(row_range)
        table = lib.read("arrow", query_builder=q).data
        expected = lib.read("arrow", query_builder=q, output_format=OutputFormat.PANDAS).data
    else:
        table = lib.read("arrow", row_range=row_range).data
        expected = lib.read("arrow", row_range=row_range, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)
    assert table.column("x").is_null().to_pylist() == expected["x"].isna().tolist()


@pytest.mark.parametrize("row_range", [None, (1, 5), (2, 7), (3, 6)])
@pytest.mark.parametrize("use_query_builder", [False, True])
def test_datetime_col_with_nats_sparse(lmdb_version_store_tiny_segment_dynamic, row_range, use_query_builder):
    # Dynamic schema: column "x" is absent in some segments, producing sparse timestamp data.
    lib = lmdb_version_store_tiny_segment_dynamic
    lib.set_output_format(OutputFormat.PYARROW)
    df1 = pd.DataFrame({"y": [1, 2]})
    df2 = pd.DataFrame({"x": pd.to_datetime(["2025-01-01", pd.NaT]), "y": [3, 4]})
    df3 = pd.DataFrame({"x": pd.to_datetime([pd.NaT, "2025-01-02"]), "y": [5, 6]})
    df4 = pd.DataFrame({"y": [7, 8]})
    lib.write("arrow", df1)
    lib.append("arrow", df2)
    lib.append("arrow", df3)
    lib.append("arrow", df4)
    if use_query_builder and row_range is not None:
        q = QueryBuilder().row_range(row_range)
        table = lib.read("arrow", query_builder=q).data
        expected = lib.read("arrow", query_builder=q, output_format=OutputFormat.PANDAS).data
    else:
        table = lib.read("arrow", row_range=row_range).data
        expected = lib.read("arrow", row_range=row_range, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)
    assert table.column("x").is_null().to_pylist() == expected["x"].isna().tolist()


def test_datetime_col_with_nats_and_sparse(lmdb_version_store_arrow):
    # Arrow writes store nulls as sparse gaps. To get NaT sentinels (int64 min) alongside
    # sparse data, we write the sentinel as a valid (non-null) timestamp value.
    # On read, the handler must detect both sparse gaps AND NaT sentinels as nulls.
    lib = lmdb_version_store_arrow
    lib.set_output_format(OutputFormat.PYARROW)
    nat_sentinel = np.iinfo(np.int64).min
    timestamps = pa.array(
        [pd.Timestamp("2025-01-01").value, nat_sentinel, None, nat_sentinel, pd.Timestamp("2025-01-02").value, None],
        type=pa.int64(),
    )
    timestamps = timestamps.cast(pa.timestamp("ns"))
    table = pa.table({"x": timestamps, "y": pa.array([1, 2, 3, 4, 5, 6])})
    lib.write("arrow", table)
    result = lib.read("arrow").data
    # Positions 1,3 have NaT sentinel → null. Positions 2,5 are Arrow nulls (sparse) → null.
    expected_nulls = [False, True, True, True, False, True]
    assert result.column("x").is_null().to_pylist() == expected_nulls


def test_strings_in_multi_index(in_memory_version_store_arrow, any_arrow_string_format):
    lib = in_memory_version_store_arrow
    df = pd.DataFrame(
        {"x": ["hello", "world", "!"]},
        index=[
            ["first", "index", "column"],
            ["yet", "another", "index"],
        ],
    )
    df.index.names = ["index1", "index2"]
    arrow_string_format_per_column = {
        "index1": any_arrow_string_format,
        "index2": any_arrow_string_format,
        "x": any_arrow_string_format,
    }
    lib.write("arrow", df, dynamic_strings=True)
    table = lib.read("arrow", arrow_string_format_per_column=arrow_string_format_per_column).data
    expected_type = arrow_output_string_format_to_pa_type(any_arrow_string_format)
    assert table.field("index1").type == expected_type
    assert table.field("index2").type == expected_type
    assert table.field("x").type == expected_type
    assert_frame_equal_with_arrow(table, df)


@pytest.mark.xfail(reason="Monday issue 10679807500")
def test_explicit_string_format__idx__prefix(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "test_explicit_string_format__idx__prefix"
    df = pd.DataFrame({"__idx__blah": ["hello"], "blah": ["goodbye"]})
    lib.write(sym, df)
    arrow_string_format_per_column = {"blah": ArrowOutputStringFormat.SMALL_STRING}
    table = lib.read(sym, arrow_string_format_per_column=arrow_string_format_per_column).data
    assert table.field("blah").type == pa.string()
    assert table.field("__idx__blah").type == pa.large_string()


@pytest.mark.parametrize(
    "dynamic_strings",
    [
        True,
        pytest.param(
            False, marks=pytest.mark.skipif(WINDOWS, reason="Fixed-width string columns not supported on Windows")
        ),
    ],
)
def test_strings_multiple_segments_and_columns(
    in_memory_version_store_tiny_segment_arrow, dynamic_strings, any_arrow_string_format
):
    lib = in_memory_version_store_tiny_segment_arrow
    lib.set_arrow_string_format_default(any_arrow_string_format)
    df = pd.DataFrame(
        {
            "x": [f"x_{i//2}" for i in range(100)],
            "x_copy": [f"x_{i//2}" for i in range(100)],
            "y": [f"y_{i}" for i in range(100)],
            "z": [f"z_{i//5}" for i in range(100)],
        }
    )
    lib.write("arrow", df, dynamic_strings=dynamic_strings)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


def test_all_types(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    # sample dataframe contains all dtypes + unicode strings
    df = get_sample_dataframe()
    lib.write("arrow", df)
    table = lib.read("arrow").data
    assert_frame_equal_with_arrow(table, df)


@pytest.mark.parametrize("date_range_start", [0, 1, 2, 3, 4, 5, 6])
@pytest.mark.parametrize("date_range_width", [0, 1, 2, 3])
@pytest.mark.parametrize("dynamic_schema", [True, False])
def test_date_range_corner_cases(in_memory_store_factory, date_range_start, date_range_width, dynamic_schema):
    lib = in_memory_store_factory(
        segment_row_size=2, column_group_size=2, dynamic_schema=dynamic_schema, dynamic_strings=True
    )
    lib.set_output_format(OutputFormat.PYARROW)
    df = pd.DataFrame(
        data={
            "col1": np.arange(7),
            "col2": np.arange(7),
            "col3": np.arange(7),
            "col_bool": [True, False, True, True, False, False, False],
            "col_str_cat": [f"{i}" for i in range(7)],
            "col_str_large": [f"{i}" for i in range(7)],
            "col_str_small": [f"{i}" for i in range(7)],
        },
        index=pd.date_range(pd.Timestamp(0), freq="ns", periods=7),
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "test_date_range_corner_cases"
    lib.write(sym, df)

    query_start_ts = pd.Timestamp(date_range_start)
    query_end_ts = pd.Timestamp(date_range_start + date_range_width)

    date_range = (query_start_ts, query_end_ts)
    expected_df = lib.read(sym, date_range=date_range, output_format=OutputFormat.PANDAS).data
    data_closed_table = lib.read(
        sym, date_range=date_range, arrow_string_format_per_column=arrow_string_format_per_column
    ).data
    assert_frame_equal_with_arrow(expected_df, data_closed_table)


@pytest.mark.skipif(
    IS_PANDAS_ONE, reason="For pandas 1.x with OutputFormat.PANDAS we return empty string columns as float64"
)
def test_date_range_between_index_values(in_memory_version_store_tiny_segment_arrow):
    lib = in_memory_version_store_tiny_segment_arrow
    df = pd.DataFrame(
        data={
            "col1": np.arange(2),
            "col_str_cat": ["a", "bb"],
            "col_str_large": ["a", "bb"],
            "col_str_small": ["a", "bb"],
        },
        index=[pd.Timestamp(0), pd.Timestamp(10)],
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "test_date_range_between_index_values"
    lib.write(sym, df, dynamic_strings=True)

    date_range = (pd.Timestamp(4), pd.Timestamp(5))
    expected_df = lib.read(sym, date_range=date_range, output_format=OutputFormat.PANDAS).data
    data_closed_table = lib.read(
        sym, date_range=date_range, arrow_string_format_per_column=arrow_string_format_per_column
    ).data
    assert_frame_equal_with_arrow(expected_df, data_closed_table)


@pytest.mark.parametrize("date_range_start", [-5, 10])
@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.skipif(
    IS_PANDAS_ONE, reason="For pandas 1.x with OutputFormat.PANDAS we return empty string columns as float64"
)
def test_date_range_empty_result(in_memory_store_factory, date_range_start, dynamic_schema):
    lib = in_memory_store_factory(
        segment_row_size=2, column_group_size=2, dynamic_schema=dynamic_schema, dynamic_strings=True
    )
    lib.set_output_format(OutputFormat.PYARROW)
    df = pd.DataFrame(
        data={
            "col1": np.arange(7),
            "col2": np.arange(7),
            "col_str_cat": [f"{i}" for i in range(7)],
            "col_str_large": [f"{i}" for i in range(7)],
            "col_str_small": [f"{i}" for i in range(7)],
        },
        index=pd.date_range(pd.Timestamp(0), freq="ns", periods=7),
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "test_date_range_empty_result"
    lib.write(sym, df)

    query_start_ts = pd.Timestamp(date_range_start)
    query_end_ts = pd.Timestamp(date_range_start + 1)

    date_range = (query_start_ts, query_end_ts)
    expected_df = lib.read(sym, date_range=date_range, output_format=OutputFormat.PANDAS).data
    data_closed_table = lib.read(
        sym, date_range=date_range, arrow_string_format_per_column=arrow_string_format_per_column
    ).data
    assert_frame_equal_with_arrow(expected_df, data_closed_table)


@pytest.mark.parametrize(
    "output_format",
    [
        OutputFormat.PYARROW,
        pytest.param(
            OutputFormat.PANDAS,
            marks=pytest.mark.skipif(IS_PANDAS_ONE, reason="Monday ref: 18013444785"),
        ),
    ],
)
@pytest.mark.parametrize("segment_row_size", [1, 2, 10, 100])
@pytest.mark.parametrize("use_query_builder", [True, False])
@pytest.mark.parametrize(
    "start_offset,end_offset",
    [
        (2, 3),
        (3, 75),
        (4, 32),
        (0, 99),
        (7, 56),
        (97, 120),
        (-20, 3),
        # Open ended
        (None, 30),
        (30, None),
        (None, None),
        # Empty slices
        (11, 10),
        (-10, -5),
        (110, 120),
    ],
)
def test_date_range(
    in_memory_store_factory, segment_row_size, start_offset, end_offset, use_query_builder, output_format
):
    lib = in_memory_store_factory(segment_row_size=segment_row_size, dynamic_strings=True)
    lib.set_output_format(output_format)
    initial_timestamp = pd.Timestamp("2019-01-01")
    df = pd.DataFrame(
        {
            "numeric": np.arange(100),
            "col_str_cat": [f"{i}" for i in range(100)],
            "col_str_large": [f"{i}" for i in range(100)],
            "col_str_small": [f"{i}" for i in range(100)],
        },
        index=pd.date_range(initial_timestamp, periods=100),
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "arrow_date_test"
    lib.write(sym, df)

    query_start_ts = None if start_offset is None else initial_timestamp + pd.DateOffset(start_offset)
    query_end_ts = None if end_offset is None else initial_timestamp + pd.DateOffset(end_offset)

    filter_after_start = df.index >= (query_start_ts if query_start_ts else initial_timestamp)
    filter_before_end = df.index <= (query_end_ts if query_end_ts else initial_timestamp + pd.DateOffset(100))
    expected_df = df[filter_after_start & filter_before_end]

    date_range = (query_start_ts, query_end_ts)
    if use_query_builder:
        q = QueryBuilder().date_range(date_range)
        result = lib.read(sym, query_builder=q, arrow_string_format_per_column=arrow_string_format_per_column).data
    else:
        result = lib.read(
            sym, date_range=date_range, arrow_string_format_per_column=arrow_string_format_per_column
        ).data

    assert_frame_equal_with_arrow(expected_df, result)


@pytest.mark.parametrize("segment_row_size", [1, 2, 10, 100])
@pytest.mark.parametrize("use_query_builder", [True, False])
@pytest.mark.parametrize(
    "start_date,end_date",
    [
        (1, 1),
        (1, 4),
        (1, 5),
        (3, 7),
        (6, 7),
        (6, 10),
        (7, 7),
        (3, 4),  # Empty slice within a slice
    ],
)
def test_date_range_with_duplicates(
    in_memory_store_factory, segment_row_size, start_date, end_date, use_query_builder, any_output_format
):
    lib = in_memory_store_factory(segment_row_size=segment_row_size)
    lib.set_output_format(any_output_format)
    index_with_duplicates = (
        [pd.Timestamp(2025, 1, 1)] * 10
        + [pd.Timestamp(2025, 1, 2)] * 13
        + [pd.Timestamp(2025, 1, 5)] * 5
        + [pd.Timestamp(2025, 1, 6)] * 1
        + [pd.Timestamp(2025, 1, 7)] * 25
    )
    size = len(index_with_duplicates)
    df = pd.DataFrame(data=np.arange(size, dtype=np.int64), index=index_with_duplicates, columns=["x"])
    sym = "arrow_date_test"
    lib.write(sym, df)

    query_start_ts = pd.Timestamp(2025, 1, start_date)
    query_end_ts = pd.Timestamp(2025, 1, end_date)

    expected_df = df[(df.index >= query_start_ts) & (df.index <= query_end_ts)]
    date_range = (query_start_ts, query_end_ts)
    if use_query_builder:
        q = QueryBuilder().date_range(date_range)
        result = lib.read(sym, query_builder=q).data
    else:
        result = lib.read(sym, date_range=date_range).data
    assert_frame_equal_with_arrow(result, expected_df)


@pytest.mark.parametrize("row_range_start", [0, 1, 2, 3, 4, 5, 6])
@pytest.mark.parametrize("row_range_width", [0, 1, 2, 3])
@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.parametrize("index", [None, pd.date_range(pd.Timestamp(0), freq="ns", periods=7)])
def test_row_range_corner_cases(in_memory_store_factory, row_range_start, row_range_width, dynamic_schema, index):
    lib = in_memory_store_factory(
        segment_row_size=2, column_group_size=2, dynamic_schema=dynamic_schema, dynamic_strings=True
    )
    lib.set_output_format(OutputFormat.PYARROW)
    df = pd.DataFrame(
        data={
            "col1": np.arange(7),
            "col2": np.arange(7),
            "col3": np.arange(7),
            "col_bool": [True, False, True, True, False, False, False],
            "col_str_cat": [f"{i}" for i in range(7)],
            "col_str_large": [f"{i}" for i in range(7)],
            "col_str_small": [f"{i}" for i in range(7)],
        },
        index=index,
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "test_row_range_corner_cases"
    lib.write(sym, df)

    row_range = (row_range_start, row_range_start + row_range_width + 1)
    expected_df = lib.read(sym, row_range=row_range, output_format=OutputFormat.PANDAS).data
    data_closed_table = lib.read(
        sym, row_range=row_range, arrow_string_format_per_column=arrow_string_format_per_column
    ).data
    assert_frame_equal_with_arrow(expected_df, data_closed_table)


@pytest.mark.parametrize("row_range_start", [-10, 10])
@pytest.mark.parametrize("dynamic_schema", [True, False])
@pytest.mark.parametrize("index", [None, pd.date_range(pd.Timestamp(0), freq="ns", periods=7)])
@pytest.mark.skipif(
    IS_PANDAS_ONE, reason="For pandas 1.x with OutputFormat.PANDAS we return empty string columns as float64"
)
def test_row_range_empty_result(in_memory_store_factory, row_range_start, dynamic_schema, index):
    lib = in_memory_store_factory(
        segment_row_size=2, column_group_size=2, dynamic_schema=dynamic_schema, dynamic_strings=True
    )
    lib.set_output_format(OutputFormat.PYARROW)
    df = pd.DataFrame(
        data={
            "col1": np.arange(7),
            "col2": np.arange(7),
            "col_str_cat": [f"{i}" for i in range(7)],
            "col_str_large": [f"{i}" for i in range(7)],
            "col_str_small": [f"{i}" for i in range(7)],
        },
        index=index,
    )
    arrow_string_format_per_column = {
        "col_str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "col_str_large": ArrowOutputStringFormat.LARGE_STRING,
        "col_str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "test_row_range_empty_result"
    lib.write(sym, df)

    row_range = (row_range_start, row_range_start + 1)
    expected_df = lib.read(sym, row_range=row_range, output_format=OutputFormat.PANDAS).data
    data_closed_table = lib.read(
        sym, row_range=row_range, arrow_string_format_per_column=arrow_string_format_per_column
    ).data
    assert_frame_equal_with_arrow(expected_df, data_closed_table)


@pytest.mark.parametrize(
    "output_format",
    [
        OutputFormat.PYARROW,
        pytest.param(
            OutputFormat.PANDAS,
            marks=pytest.mark.skipif(IS_PANDAS_ONE, reason="Monday ref: 18013444785"),
        ),
    ],
)
@pytest.mark.parametrize("segment_row_size", [1, 2, 10, 100])
@pytest.mark.parametrize("use_query_builder", [True, False])
@pytest.mark.parametrize(
    "start_offset,end_offset",
    [
        # Regular ranges
        (2, 4),
        (3, 76),
        (4, 33),
        (0, 100),
        (7, 57),
        # Open ended
        (None, 30),
        (30, None),
        (None, None),
        # Emtpy slices
        (2, 2),
        (3, 2),
        (120, 130),
        (-120, -110),
        # Negative ranges
        (5, -5),
        (-50, 80),
        (-21, -17),
    ],
)
def test_row_range(
    in_memory_store_factory, segment_row_size, start_offset, end_offset, use_query_builder, output_format
):
    lib = in_memory_store_factory(segment_row_size=segment_row_size, dynamic_strings=True)
    lib.set_output_format(output_format)
    initial_timestamp = pd.Timestamp("2019-01-01")
    df = pd.DataFrame(
        {
            "numeric": np.arange(100),
            "strings_cat": [f"{i}" for i in range(100)],
            "strings_large": [f"{i}" for i in range(100)],
            "strings_small": [f"{i}" for i in range(100)],
        },
        index=pd.date_range(initial_timestamp, periods=100),
    )
    arrow_string_format_per_column = {
        "strings_cat": ArrowOutputStringFormat.CATEGORICAL,
        "strings_large": ArrowOutputStringFormat.LARGE_STRING,
        "strings_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    sym = "arrow_row_test"

    lib.write(sym, df)

    row_range = (start_offset, end_offset)
    expected_df = df.iloc[start_offset:end_offset]
    if use_query_builder:
        q = QueryBuilder().row_range(row_range)
        result = lib.read(sym, query_builder=q, arrow_string_format_per_column=arrow_string_format_per_column).data
    else:
        result = lib.read(sym, row_range=row_range, arrow_string_format_per_column=arrow_string_format_per_column).data

    assert_frame_equal_with_arrow(expected_df, result)


def test_with_querybuilder(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    df = pd.DataFrame({"x": np.arange(10), "y": np.arange(10.0, 20.0)})
    q = QueryBuilder()
    q = q[q["x"] < 5]
    lib.write("arrow", df)
    table = lib.read("arrow", query_builder=q).data
    expected = df[df["x"] < 5]
    assert_frame_equal_with_arrow(table, expected)


def test_arrow_layout(in_memory_version_store_tiny_segment_arrow):
    lib = in_memory_version_store_tiny_segment_arrow
    lib_tool = lib.library_tool()
    num_rows = 100
    df = pd.DataFrame(
        data={
            "int": np.arange(num_rows, dtype=np.int64),
            "str_cat": [f"x_{i//3}" for i in range(num_rows)],
            "str_large": [f"x_{i//3}" for i in range(num_rows)],
            "str_small": [f"x_{i//3}" for i in range(num_rows)],
        },
        index=pd.date_range(pd.Timestamp(0), periods=num_rows),
    )
    lib.write("sym", df, dynamic_strings=True)
    data_keys = lib_tool.find_keys_for_symbol(KeyType.TABLE_DATA, "sym")
    assert len(data_keys) == (num_rows // 2) * (len(df.columns) // 2)

    arrow_string_format_per_column = {
        "str_cat": ArrowOutputStringFormat.CATEGORICAL,
        "str_large": ArrowOutputStringFormat.LARGE_STRING,
        "str_small": ArrowOutputStringFormat.SMALL_STRING,
    }
    arrow_table = lib.read("sym", arrow_string_format_per_column=arrow_string_format_per_column).data
    batches = arrow_table.to_batches()
    assert len(batches) == num_rows // 2
    for record_batch in batches:
        index_arr, int_arr, str_cat_arr, str_large_arr, str_small_arr = record_batch.columns
        assert index_arr.type == pa.timestamp("ns")
        assert int_arr.type == pa.int64()
        assert str_cat_arr.type == pa.dictionary(pa.int32(), pa.large_string())
        assert str_large_arr.type == pa.large_string()
        assert str_small_arr.type == pa.string()


@pytest.mark.parametrize(
    "row_range_and_expected_segment_sizes",
    [
        ((3, 8), [5]),  # Within a segment
        ((7, 15), [3, 5]),  # Truncating first and last
        ((10, 20), [10]),  # Aligned to segment boundaries
    ],
)
def test_arrow_string_layout_after_truncation(in_memory_store_factory, row_range_and_expected_segment_sizes):
    row_range, expected_segment_sizes = row_range_and_expected_segment_sizes
    lib = in_memory_store_factory(segment_row_size=10, dynamic_strings=True)
    lib.set_output_format(OutputFormat.PYARROW)
    sym = "test_arrow_string_layout_after_truncation"
    # Each string is of the same width for easier calculation of buffer sizes
    str_values = [f"string_{i:02d}" for i in range(25)]
    df = pd.DataFrame({"str_col": str_values, "cat_col": str_values})
    lib.write(sym, df)
    table = lib.read(
        sym,
        row_range=row_range,
        arrow_string_format_per_column={
            "str_col": ArrowOutputStringFormat.LARGE_STRING,
            "cat_col": ArrowOutputStringFormat.CATEGORICAL,
        },
    ).data
    expected_df = df.iloc[row_range[0] : row_range[1]].reset_index(drop=True)
    assert_frame_equal_with_arrow(table, expected_df)
    batches = table.to_batches()
    assert len(batches) == len(expected_segment_sizes)
    for record_batch, expected_size in zip(batches, expected_segment_sizes):
        # Arrow string arrays's offsets buffer has one more element than the number of strings because it includes the end offset of the last string
        # Each offset for large_string is an int64 (8 bytes)
        expected_offset_buffer_size_bytes = (expected_size + 1) * 8
        # Arrow string arrays's strings buffer has all concatenated string data. Since all strings are of the same length, we can calculate the expected size as:
        expected_strings_buffer_size_bytes = expected_size * len("string_00")

        str_arr, cat_arr = record_batch.columns
        assert str_arr.type == pa.large_string()
        assert str_arr.buffers()[1].size == expected_offset_buffer_size_bytes  # Offsets buffer size
        assert str_arr.buffers()[2].size == expected_strings_buffer_size_bytes  # Strings buffer size
        assert cat_arr.type == pa.dictionary(pa.int32(), pa.large_string())
        assert cat_arr.buffers()[1].size == expected_size * 4  # Keys buffer size
        assert cat_arr.dictionary.buffers()[1].size == expected_offset_buffer_size_bytes  # Offsets buffer size
        assert cat_arr.dictionary.buffers()[2].size == expected_strings_buffer_size_bytes  # Strings buffer size


@pytest.mark.parametrize(
    "first_type",
    [
        pa.uint8(),
        pa.uint16(),
        pa.uint32(),
        pa.uint64(),
        pa.int8(),
        pa.int16(),
        pa.int32(),
        pa.int64(),
        pa.float32(),
        pa.float64(),
    ],
)
@pytest.mark.parametrize(
    "second_type",
    [
        pa.uint8(),
        pa.uint16(),
        pa.uint32(),
        pa.uint64(),
        pa.int8(),
        pa.int16(),
        pa.int32(),
        pa.int64(),
        pa.float32(),
        pa.float64(),
    ],
)
def test_arrow_dynamic_schema_changing_types(in_memory_version_store_dynamic_schema_arrow, first_type, second_type):
    if (pa.types.is_uint64(first_type) and pa.types.is_signed_integer(second_type)) or (
        pa.types.is_uint64(second_type) and pa.types.is_signed_integer(first_type)
    ):
        pytest.skip("Unsupported ArcticDB type combination")
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "test_arrow_dynamic_schema_changing_types"
    write_table = pa.table({"col": pa.array([0], first_type)})
    append_table = pa.table({"col": pa.array([1], second_type)})
    # TODO: Remove to_pandas() when we support writing Arrow structures directly
    lib.write(sym, write_table.to_pandas())
    lib.append(sym, append_table.to_pandas())
    expected = pa.concat_tables([write_table, append_table], promote_options="permissive")
    received = lib.read(sym).data
    assert expected.equals(received)


@pytest.mark.parametrize("rows_per_column", [1, 7, 8, 9, 100_000])
@pytest.mark.parametrize("segment_row_size", [1, 2, 100_000])
def test_arrow_dynamic_schema_missing_columns_numeric(in_memory_store_factory, rows_per_column, segment_row_size):
    if rows_per_column == 100_000 and segment_row_size != 100_000:
        pytest.skip("Slow to write and doesn't tell us anything the other variants do not")
    lib = in_memory_store_factory(segment_row_size=segment_row_size, dynamic_schema=True)
    lib.set_output_format(OutputFormat.PYARROW)
    sym = "test_arrow_dynamic_schema_missing_columns_numeric"
    write_table = pa.table({"col1": pa.array([1] * rows_per_column, pa.int64())})
    append_table = pa.table({"col2": pa.array([2] * rows_per_column, pa.int32())})
    # TODO: Remove to_pandas() when we support writing Arrow structures directly
    lib.write(sym, write_table.to_pandas())
    lib.append(sym, append_table.to_pandas())
    expected = pa.concat_tables([write_table, append_table], promote_options="permissive")
    received = lib.read(sym).data
    assert expected.equals(received)


@pytest.mark.parametrize("rows_per_column", [1, 7, 8, 9, 100_000])
def test_arrow_dynamic_schema_missing_columns_strings(
    in_memory_version_store_dynamic_schema_arrow, rows_per_column, any_arrow_string_format
):
    lib = in_memory_version_store_dynamic_schema_arrow
    lib.set_arrow_string_format_default(any_arrow_string_format)
    sym = "test_arrow_dynamic_schema_missing_columns_strings"
    write_table = pa.table({"col1": pa.array(["hello"] * rows_per_column, pa.string())})
    append_table = pa.table({"col2": pa.array(["goodbye"] * rows_per_column, pa.string())})
    # TODO: Remove to_pandas() when we support writing Arrow structures directly
    lib.write(sym, write_table.to_pandas())
    lib.append(sym, append_table.to_pandas())
    expected = pa.concat_tables([write_table, append_table], promote_options="permissive")
    received = lib.read(sym).data
    received = cast_string_columns(received, string_type=pa.string())
    assert expected.equals(received)


# Omit uint64 as it cannot be combined with signed int types in calls to append
# Omit int64 as pyarrow refuses to concatenate arrays together if an int is greater than 2^53
@st.composite
def combinable_numeric_dtypes(draw):
    return draw(
        st.one_of(
            st.one_of(
                unsigned_integer_dtypes(endianness=ENDIANNESS, sizes=[8, 16, 32]),
                integer_dtypes(endianness=ENDIANNESS, sizes=[8, 16, 32]),
                floating_dtypes(endianness=ENDIANNESS, sizes=[32, 64]),
            )
        )
    )


@use_of_function_scoped_fixtures_in_hypothesis_checked
@settings(deadline=None)
@given(
    df_0=dataframe_strategy(
        [
            column_strategy("numeric_1", combinable_numeric_dtypes()),
            column_strategy("numeric_2", combinable_numeric_dtypes()),
            column_strategy("string_1", supported_string_dtypes()),
            column_strategy("string_2", supported_string_dtypes()),
        ]
    ),
    df_1=dataframe_strategy(
        [
            column_strategy("numeric_1", combinable_numeric_dtypes()),
            column_strategy("numeric_2", combinable_numeric_dtypes()),
            column_strategy("string_1", supported_string_dtypes()),
            column_strategy("string_2", supported_string_dtypes()),
        ]
    ),
    df_2=dataframe_strategy(
        [
            column_strategy("numeric_1", combinable_numeric_dtypes()),
            column_strategy("numeric_2", combinable_numeric_dtypes()),
            column_strategy("string_1", supported_string_dtypes()),
            column_strategy("string_2", supported_string_dtypes()),
        ]
    ),
    columns_0=st.lists(
        st.sampled_from(["numeric_1", "numeric_2", "string_1", "string_2"]), min_size=1, max_size=4, unique=True
    ),
    columns_1=st.lists(
        st.sampled_from(["numeric_1", "numeric_2", "string_1", "string_2"]), min_size=1, max_size=4, unique=True
    ),
    columns_2=st.lists(
        st.sampled_from(["numeric_1", "numeric_2", "string_1", "string_2"]), min_size=1, max_size=4, unique=True
    ),
)
def test_arrow_dynamic_schema_missing_columns_hypothesis(
    in_memory_version_store_dynamic_schema_arrow, df_0, df_1, df_2, columns_0, columns_1, columns_2
):
    assume(len(df_0) and len(df_1) and len(df_2))
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "test_arrow_dynamic_schema_missing_columns_hypothesis"
    df_0 = df_0[columns_0]
    df_1 = df_1[columns_1]
    df_2 = df_2[columns_2]
    lib.write(sym, df_0)
    lib.append(sym, df_1)
    lib.append(sym, df_2)
    expected = pa.concat_tables(
        [pa.Table.from_pandas(df_0), pa.Table.from_pandas(df_1), pa.Table.from_pandas(df_2)],
        promote_options="permissive",
    )
    received = lib.read(sym).data
    received = cast_string_columns(received, string_type=pa.string())
    assert expected.equals(received)


@pytest.mark.parametrize("row_range_start", [0, 1, 3, 6, 12])
@pytest.mark.parametrize("row_range_width", [0, 1, 2, 5])
@pytest.mark.parametrize("use_query_builder", [True, False])
def test_arrow_dynamic_schema_row_range(
    in_memory_store_factory, row_range_start, row_range_width, use_query_builder, any_arrow_string_format
):
    lib = in_memory_store_factory(segment_row_size=3, dynamic_schema=True, dynamic_strings=True)
    lib.set_output_format(OutputFormat.PYARROW)
    lib.set_arrow_string_format_default(any_arrow_string_format)
    sym = "test_arrow_dynamic_schema_row_range"

    df1 = pd.DataFrame(
        {
            "a": [1, 2, 3, 4],
        },
        index=pd.date_range("2025-01-01", periods=4),
    )
    lib.write(sym, df1)

    df2 = pd.DataFrame(
        {},
        index=pd.date_range("2025-01-05", periods=4),
    )
    lib.append(sym, df2)

    df3 = pd.DataFrame(
        {
            "b": ["a", "b", "c", "d"],
            "c": [10.0, 20.0, 30.0, 40.0],
        },
        index=pd.date_range("2025-01-09", periods=4),
    )
    lib.append(sym, df3)

    row_range = (row_range_start, row_range_start + row_range_width)
    expected = lib.read(sym, row_range=row_range, output_format=OutputFormat.PANDAS).data
    if use_query_builder:
        q = QueryBuilder().row_range(row_range)
        result = lib.read(
            sym,
            query_builder=q,
        ).data
    else:
        result = lib.read(sym, row_range=row_range).data
    assert_frame_equal_with_arrow(expected, result)


@pytest.mark.parametrize("date_range_start", [0, 1, 3, 6, 12])
@pytest.mark.parametrize("date_range_width", [0, 1, 2, 5])
@pytest.mark.parametrize("use_query_builder", [True, False])
def test_arrow_dynamic_schema_date_range(
    in_memory_store_factory, date_range_start, date_range_width, use_query_builder, any_arrow_string_format
):
    lib = in_memory_store_factory(segment_row_size=3, dynamic_schema=True, dynamic_strings=True)
    lib.set_output_format(OutputFormat.PYARROW)
    lib.set_arrow_string_format_default(any_arrow_string_format)
    sym = "test_arrow_dynamic_schema_date_range"

    df1 = pd.DataFrame(
        {
            "a": [1, 2, 3, 4],
        },
        index=pd.date_range("2025-01-01", periods=4),
    )
    lib.write(sym, df1)

    df2 = pd.DataFrame(
        {},
        index=pd.date_range("2025-01-05", periods=4),
    )
    lib.append(sym, df2)

    df3 = pd.DataFrame(
        {
            "b": ["a", "b", "c", "d"],
            "c": [10.0, 20.0, 30.0, 40.0],
        },
        index=pd.date_range("2025-01-09", periods=4),
    )
    lib.append(sym, df3)

    date_range = (
        pd.Timestamp("2025-01-01") + pd.Timedelta(days=date_range_start),
        pd.Timestamp("2025-01-01") + pd.Timedelta(days=date_range_start + date_range_width - 1),
    )
    expected = lib.read(sym, date_range=date_range, output_format=OutputFormat.PANDAS).data
    if use_query_builder:
        q = QueryBuilder().date_range(date_range)
        result = lib.read(sym, query_builder=q).data
    else:
        result = lib.read(sym, date_range=date_range).data
    assert_frame_equal_with_arrow(expected, result)


@pytest.mark.parametrize("type_to_drop", [pa.int64(), pa.float64(), pa.large_string()])
def test_arrow_dynamic_schema_filtered_column(in_memory_version_store_dynamic_schema_arrow, type_to_drop):
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "sym"
    column_to_drop = (
        pa.array(["a", "b"], type_to_drop) if type_to_drop == pa.large_string() else pa.array([1, 2], type_to_drop)
    )
    table_1 = pa.table({"col": pa.array([0, 1])})
    table_2 = pa.table({"col": pa.array([5, 6]), "col_to_drop": column_to_drop})
    table_3 = pa.table({"col": pa.array([2, 3])})
    # TODO: Remove to_pandas() when we support writing Arrow structures directly
    lib.write(sym, table_1.to_pandas())
    lib.append(sym, table_2.to_pandas())
    lib.append(sym, table_3.to_pandas())
    expected = pa.concat_tables([table_1, table_2, table_3], promote_options="permissive")
    expected = expected.filter(pa.compute.field("col") < 5)
    q = QueryBuilder()
    q = q[q["col"] < 5]
    received = lib.read(sym, query_builder=q).data
    assert expected.equals(received)


def test_project_dynamic_schema(in_memory_version_store_dynamic_schema_arrow):
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "sym"
    table_1 = pa.table({"a": pa.array([1, 2])})
    table_2 = pa.table({"a": pa.array([3, 4]), "b": pa.array([1, 2])})
    table_3 = pa.table({"b": pa.array([3, 4])})
    lib.write(sym, table_1.to_pandas())
    lib.append(sym, table_2.to_pandas())
    lib.append(sym, table_3.to_pandas())
    q = QueryBuilder()
    q = q.apply("c", q["a"] * q["b"] + 10)
    received = lib.read(sym, query_builder=q).data
    expected = pa.concat_tables([table_1, table_2, table_3], promote_options="permissive")
    expected_new_col = pc.add(pc.multiply(expected.column("a"), expected.column("b")), 10)
    expected = expected.append_column("c", expected_new_col)
    assert expected.equals(received)


def test_project_dynamic_schema_complex(in_memory_version_store_dynamic_schema_arrow):
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "sym"
    df = pd.DataFrame(
        {
            "int_col_1": np.arange(0, 10, dtype=np.int16),
            "int_col_2": np.arange(10, 20, dtype=np.int32),
            "float_col": np.arange(20, 30, dtype=np.float64),
        }
    )
    expected, slices = make_dynamic(df)
    for df_slice in slices:
        lib.append(sym, df_slice, write_if_missing=True)

    q = QueryBuilder()
    q = q.apply("new_float_1", q["int_col_1"] / q["float_col"] + 1)
    q = q.apply("new_float_2", q["int_col_2"] * q["new_float_1"])

    table = lib.read(sym, query_builder=q).data
    expected = lib.read(sym, query_builder=q, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)


def test_aggregation_empty_slices(in_memory_version_store_dynamic_schema_arrow):
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "sym"
    df_1 = pd.DataFrame(
        {
            "group_col": [chr(ord("a") + i) for i in range(5)],
            "mean_col": np.arange(0, 5, dtype=np.float64),
            "sum_col": np.arange(0, 5, dtype=np.float64),
            "min_col": np.arange(0, 5, dtype=np.float64),
            "max_col": np.arange(0, 5, dtype=np.float64),
            "count_col": np.arange(0, 5, dtype=np.float64),
        }
    )
    df_2 = pd.DataFrame(
        {
            "group_col": [chr(ord("a") + i + 10) for i in range(5)],
        }
    )
    lib.write(sym, df_1, dynamic_strings=True)
    lib.append(sym, df_2, dynamic_strings=True)

    q = QueryBuilder()
    q.groupby("group_col").agg(
        {
            "mean_col": "mean",
            "sum_col": "sum",
            "min_col": "min",
            "max_col": "max",
            "count_col": "count",
        }
    )

    table = lib.read(sym, query_builder=q).data
    # sum_col is correctly filled with 0s instead of nulls
    assert pc.count(table.column("sum_col"), mode="only_null").as_py() == 0
    assert pc.count(table.column("mean_col"), mode="only_null").as_py() == 5
    assert pc.count(table.column("min_col"), mode="only_null").as_py() == 5
    assert pc.count(table.column("max_col"), mode="only_null").as_py() == 5
    assert pc.count(table.column("count_col"), mode="only_null").as_py() == 5
    expected = lib.read(sym, query_builder=q, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)


def test_resample_empty_slices(in_memory_version_store_dynamic_schema_arrow):
    lib = in_memory_version_store_dynamic_schema_arrow
    sym = "sym"

    def gen_df(start, num_rows, with_columns=True):
        data = {}
        if with_columns:
            data = {
                "mean_col": np.arange(start, start + num_rows, dtype=np.float64),
                "sum_col": np.arange(start, start + num_rows, dtype=np.float64),
                "min_col": np.arange(start, start + num_rows, dtype=np.float64),
                "max_col": np.arange(start, start + num_rows, dtype=np.float64),
                "count_col": np.arange(start, start + num_rows, dtype=np.float64),
            }
        index = pd.date_range(pd.Timestamp(2025, 1, start), periods=num_rows)
        return pd.DataFrame(data, index=index)

    slices = [
        gen_df(1, 3),
        gen_df(4, 2, False),  # We expect an entirely missing slice 4th-5th
        gen_df(6, 3),
        gen_df(9, 5, False),  # We expect two missing slices 10th-11th and 12th-13th
        gen_df(14, 2),
        gen_df(16, 2, False),  # We expect one missing slice 16th-17th
        # TODO: If we don't finish with an append with columns our normalization metadata will be broken
        gen_df(18, 1),
    ]
    for df_slice in slices:
        lib.append(sym, df_slice, write_if_missing=True)

    q = QueryBuilder()
    q.resample("2d").agg(
        {
            "mean_col": "mean",
            "sum_col": "sum",
            "min_col": "min",
            "max_col": "max",
            "count_col": "count",
        }
    )

    table = lib.read(sym, query_builder=q).data
    # sum_col is correctly filled with 0s instead of nulls
    assert pc.count(table.column("sum_col"), mode="only_null").as_py() == 0
    # We expect 4 entirely empty buckets
    assert pc.count(table.column("mean_col"), mode="only_null").as_py() == 4
    assert pc.count(table.column("min_col"), mode="only_null").as_py() == 4
    assert pc.count(table.column("max_col"), mode="only_null").as_py() == 4
    assert pc.count(table.column("count_col"), mode="only_null").as_py() == 4
    expected = lib.read(sym, query_builder=q, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(table, expected)


def test_sparse_strings_from_processing_pipeline(in_memory_version_store_dynamic_schema_arrow, any_arrow_string_format):
    lib = in_memory_version_store_dynamic_schema_arrow
    lib.set_arrow_string_format_default(any_arrow_string_format)
    sym = "test_sparse_strings_from_processing_pipeline"
    df_1 = pd.DataFrame(
        {
            "condition": [True, False],
            "col_1": ["a", "b"],
            "col_2": ["cc", "dd"],
        }
    )
    df_2 = pd.DataFrame(
        {
            "condition": [i % 4 == 0 for i in range(10)],
            "col_2": [chr(i + ord("a")) * (i + 1) if i % 3 > 0 else None for i in range(10)],
        }
    )
    df_3 = pd.DataFrame(
        {
            "condition": [i % 3 == 0 for i in range(10)],
            "col_1": [chr(10 + i + ord("a")) * (i + 1) if i % 2 == 0 else np.nan for i in range(10)],
        }
    )
    lib.write(sym, df_1)
    lib.append(sym, df_2)
    lib.append(sym, df_3)

    q = QueryBuilder()
    q = q.apply("new_col", where(q["condition"], q["col_1"], q["col_2"]))
    table = lib.read(sym, query_builder=q).data

    expected = pd.concat([df_1, df_2, df_3])
    expected["new_col"] = np.where(expected["condition"].to_numpy(), expected["col_1"], expected["col_2"])
    expected.reset_index(drop=True, inplace=True)
    assert_frame_equal_with_arrow(table, expected)


def test_arrow_read_batch_with_strings(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym_1, sym_2 = "sym_1", "sym_2"
    df_1 = pd.DataFrame({"col_1": ["a", "a", "bb"], "col_2": ["x", "y", "z"]})
    df_2 = pd.DataFrame({"col_1": ["a", "aa", "aaa"], "col_2": ["a", "a", "a"]})
    lib.batch_write([sym_1, sym_2], [df_1, df_2])

    arrow_string_format_default = ArrowOutputStringFormat.SMALL_STRING
    arrow_string_format_per_column = {"col_1": ArrowOutputStringFormat.CATEGORICAL}
    per_symbol_arrow_string_format_default = [ArrowOutputStringFormat.LARGE_STRING, None]
    per_symbol_arrow_string_format_per_column = [
        None,  # First item will use the global arrow_string_format_per_column
        {"col_2": ArrowOutputStringFormat.CATEGORICAL},
    ]
    batch_result = lib.batch_read(
        [sym_1, sym_2],
        arrow_string_format_default=arrow_string_format_default,
        arrow_string_format_per_column=arrow_string_format_per_column,
        per_symbol_arrow_string_format_default=per_symbol_arrow_string_format_default,
        per_symbol_arrow_string_format_per_column=per_symbol_arrow_string_format_per_column,
    )
    table_1 = batch_result[sym_1].data
    assert table_1.schema.field(0).type == pa.dictionary(pa.int32(), pa.large_string())  # global per_column
    assert table_1.schema.field(1).type == pa.large_string()  # per symbol default
    assert_frame_equal_with_arrow(table_1, df_1)
    table_2 = batch_result[sym_2].data
    assert table_2.schema.field(0).type == pa.string()  # global default for all symbols
    assert table_2.schema.field(1).type == pa.dictionary(pa.int32(), pa.large_string())  # per_column override
    assert_frame_equal_with_arrow(table_2, df_2)


def test_polars_basic(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    lib.set_output_format(OutputFormat.POLARS)
    sym = "polars"
    df = pd.DataFrame(
        {
            "col_int": np.arange(10, dtype=np.int64),
            "col_float": np.arange(10, dtype=np.float32),
            "col_bool": [i % 2 == 0 for i in range(10)],
            "col_str": ["x" * (i + 1) for i in range(10)],
            "col_cat": [f"str_{i%3}" for i in range(10)],
        },
        index=pd.date_range(pd.Timestamp(2025, 1, 1), periods=10),
    )
    lib.write(sym, df)
    result = lib.read(sym, arrow_string_format_per_column={"col_cat": ArrowOutputStringFormat.CATEGORICAL}).data
    df.index.name = "__index__"
    expected = pl.from_pandas(df.reset_index())
    expected = expected.with_columns(pl.col("col_cat").cast(pl.Categorical))
    expected.columns[0] = "__index__"
    assert result.columns == ["__index__", "col_int", "col_float", "col_bool", "col_str", "col_cat"]
    assert result.dtypes == [pl.Datetime("ns"), pl.Int64, pl.Float32, pl.Boolean, pl.String, pl.Categorical]
    assert result.equals(expected)


def test_polars_unsupported_small_string(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    lib.set_output_format(OutputFormat.POLARS)
    sym = "polars"
    df = pd.DataFrame({"col": ["a", "bb"]})
    lib.write(sym, df)

    with pytest.raises(ValueError):
        lib.read(sym, arrow_string_format_default=pa.string())

    with pytest.raises(ValueError):
        lib.read(sym, arrow_string_format_per_column={"col": ArrowOutputStringFormat.SMALL_STRING}).data


def test_arrow_read_all_empty_strings(in_memory_version_store_arrow, any_arrow_string_format):
    lib = in_memory_version_store_arrow
    sym = "test_arrow_read_all_empty_strings"

    df = pd.DataFrame({"empty_string_col": [""] * 10})
    lib.write(sym, df)

    result = lib.read(sym, arrow_string_format_default=any_arrow_string_format).data
    expected = lib.read(sym, output_format=OutputFormat.PANDAS).data
    assert_frame_equal_with_arrow(result, expected)


# See test with the same name in test_arrow_api.py for V2 API equivalent
def test_arrow_written_data_get_info_non_timeseries(in_memory_version_store_arrow):
    lib = in_memory_version_store_arrow
    sym = "test_arrow_written_data_get_info_non_timeseries"
    table = pa.table({"col": pa.array(np.arange(10), type=pa.int64())})
    lib.write(sym, table)
    info = lib.get_info(sym)
    assert info["col_names"]["columns"] == ["col"]
    assert len(info["dtype"]) == 1
    assert "INT64" in str(info["dtype"][0])
    assert len(info["col_names"]["index"]) == 0
    assert len(info["col_names"]["index_dtype"]) == 0
    assert info["rows"] == 10
    assert info["input_type"] == "arrow"
    assert info["index_type"] == "NA"
    assert info["type"] == "arrow_dataframe"
    assert np.isnat(info["date_range"][0]) and np.isnat(info["date_range"][1])
    assert info["sorted"] == "UNKNOWN"


# See test with the same name in test_arrow_api.py for V2 API equivalent
@pytest.mark.parametrize(
    "table",
    [
        pytest.param(
            pa.table(
                {
                    "ts": pa.Array.from_pandas(
                        pd.date_range("2025-01-01", periods=20),
                        type=pa.timestamp("ns"),
                    ),
                    "col": pa.array(np.arange(20), type=pa.uint8()),
                }
            ),
            id="sorted",
        ),
        pytest.param(
            pa.table(
                {
                    "ts": pa.Array.from_pandas(
                        reversed(pd.date_range("2025-01-01", periods=20)),
                        type=pa.timestamp("ns"),
                    ),
                    "col": pa.array(np.arange(20), type=pa.uint8()),
                }
            ),
            id="unsorted",
        ),
    ],
)
@pytest.mark.parametrize("tz", [None, "UTC", "Europe/Brussels"])
@pytest.mark.parametrize("has_index", [False, True])
@pytest.mark.parametrize("validate_index", [False, True])
def test_arrow_written_data_get_info_timeseries(in_memory_version_store_arrow, table, tz, has_index, validate_index):
    lib = in_memory_version_store_arrow
    sym = "test_arrow_written_data_get_info_timeseries"
    if tz is not None:
        table = table.set_column(0, "ts", table.column(0).cast(pa.timestamp("ns", tz=tz)))
    sorted = (pc.sort_indices(table.column(0)).to_numpy() == np.arange(20, dtype=np.uint64)).all()
    if has_index and validate_index and not sorted:
        pytest.skip("Write will fail")
    lib.write(sym, table, validate_index=validate_index, index_column=has_index)
    info = lib.get_info(sym)
    assert info["col_names"]["columns"] == (["col"] if has_index else ["ts", "col"])
    assert len(info["dtype"]) == (1 if has_index else 2)
    if not has_index:
        assert "NANOSECONDS_UTC64" in str(info["dtype"][0])
    assert "UINT8" in str(info["dtype"][-1])
    assert info["col_names"]["index"] == (["ts"] if has_index else [])
    assert len(info["col_names"]["index_dtype"]) == (1 if has_index else 0)
    if has_index:
        assert "NANOSECONDS_UTC64" in str(info["col_names"]["index_dtype"][0])
    assert info["rows"] == 20
    assert info["input_type"] == "arrow"
    assert info["index_type"] == "NA"
    assert info["type"] == "arrow_dataframe"
    if has_index:
        assert info["date_range"] == (table.to_pandas()["ts"][0], table.to_pandas()["ts"][19])
    else:
        assert np.isnat(info["date_range"][0]) and np.isnat(info["date_range"][1])
    # With Arrow and validate_index enabled, it is impossible to write sorted-descending data
    if has_index and validate_index and sorted:
        assert info["sorted"] == "ASCENDING"
    else:
        assert info["sorted"] == "UNKNOWN"


# See test with the same name in test_arrow_api.py for V2 API equivalent
@pytest.mark.parametrize("timeseries", [False, True])
@pytest.mark.parametrize("input_type", ["Array", "ChunkedArray", "UnnamedSeries", "NamedSeries"])
def test_arrow_written_1d_data_get_info(in_memory_version_store_arrow, timeseries, input_type):
    lib = in_memory_version_store_arrow
    sym = "test_arrow_written_1d_data_get_info"
    data = (
        pa.Array.from_pandas(pd.date_range("2026-01-01", periods=10), type=pa.timestamp("ns"))
        if timeseries
        else pa.array(np.arange(10), pa.int64())
    )
    input = create_1d_arrow_structure(input_type, data)
    lib.write(sym, input, validate_index=True, index_column=timeseries)
    info = lib.get_info(sym)
    assert info["col_names"]["columns"] == (
        [] if timeseries else ["series_name" if input_type == "NamedSeries" else ""]
    )
    assert len(info["dtype"]) == (0 if timeseries else 1)
    if not timeseries:
        assert "INT64" in str(info["dtype"][0])
    assert len(info["col_names"]["index"]) == (1 if timeseries else 0)
    assert len(info["col_names"]["index_dtype"]) == (1 if timeseries else 0)
    assert info["rows"] == 10
    assert info["input_type"] == "arrow"
    assert info["index_type"] == "NA"
    assert info["type"] == "arrow_series"
    if timeseries:
        assert info["date_range"] == (data.to_pandas()[0], data.to_pandas()[9])
    else:
        assert np.isnat(info["date_range"][0]) and np.isnat(info["date_range"][1])
    assert info["sorted"] == ("ASCENDING" if timeseries else "UNKNOWN")


def test_binary_op_trailing_nulls_mixed_types(in_memory_version_store_arrow):
    """Regression test. This used to crash due to the type mismatch between c0 and c1."""
    lib = in_memory_version_store_arrow
    sym = "sym_0"
    table = pa.table(
        {
            "ts": pa.array([0, 10**9], pa.timestamp("ns")),
            "c0": pa.array([1, 2], pa.uint8()),
            "c1": pa.array([3, None], pa.uint16()),
        }
    )
    lib.write(sym, table, index_column=True)

    q = QueryBuilder()
    q = q.apply("new_column", q["c0"] * (q["c0"] * q["c1"]))
    result = lib.read(sym, query_builder=q).data
    expected = pa.table(
        {
            "ts": pa.array([0, 10**9], pa.timestamp("ns")),
            "c0": pa.array([1, 2], pa.uint8()),
            "c1": pa.array([3, None], pa.uint16()),
            "new_column": pa.array([3, None], pa.uint64()),
        }
    )
    assert_frame_equal_with_arrow(result, expected)


def test_binary_op_trailing_nulls_no_swapped_operands(in_memory_version_store_arrow):
    """
    Regression test. Nullable columns which only have trailing null values are interpreted as dense but
    with shorter row count. In a querybuilder expression, a binary operation between a dense and
    sparse column can then be computed as a binary operation over two dense columns with
    mismatched lengths.
    In an earlier version, the C++ implementation ended up computing (b OP a) instead of (a OP b)
    by incident.
    """
    lib = in_memory_version_store_arrow
    sym = "sym_0"
    table = pa.table(
        {
            "ts": pa.array([0, 10**9], pa.timestamp("ns")),
            "c0": pa.array([10.0, 20.0], pa.float64()),
            "c1": pa.array([3, None], pa.uint16()),
        }
    )
    lib.write(sym, table, index_column=True)

    q = QueryBuilder()
    q = q.apply("new_column", q["c0"] - (q["c0"] * q["c1"]))
    result = lib.read(sym, query_builder=q).data
    expected = pa.table(
        {
            "ts": pa.array([0, 10**9], pa.timestamp("ns")),
            "c0": pa.array([10.0, 20.0], pa.float64()),
            "c1": pa.array([3, None], pa.uint16()),
            "new_column": pa.array([-20.0, None]),
        }
    )
    assert_frame_equal_with_arrow(result, expected)
