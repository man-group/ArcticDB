"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from functools import partial
import numpy as np
import pandas as pd
import datetime as dt
import pickle
import pytest

from arcticdb import QueryBuilder
from arcticdb.exceptions import ArcticDbNotYetImplemented, SchemaException, UserInputException
from arcticdb.util.test import (
    assert_frame_equal,
    generic_resample_test,
    largest_numeric_type,
    common_sum_aggregation_dtype,
    compute_common_type_for_columns_in_df_list,
    expected_aggregation_type,
    valid_common_type,
)
from packaging.version import Version
from arcticdb.util._versions import IS_PANDAS_TWO, PANDAS_VERSION
import itertools

pytestmark = pytest.mark.pipeline


ALL_AGGREGATIONS = ["sum", "mean", "min", "max", "first", "last", "count"]


def all_aggregations_dict(col):
    return {f"to_{agg}": (col, agg) for agg in ALL_AGGREGATIONS}


# Pandas recommended way to resample and exclude buckets with no index values, which is our behaviour
# See https://pandas.pydata.org/pandas-docs/stable/user_guide/timeseries.html#sparse-resampling
def round(t, freq):
    freq = pd.tseries.frequencies.to_offset(freq)
    td = pd.Timedelta(freq)
    return pd.Timestamp((t.value // td.value) * td.value)


def generic_resample_test_with_empty_buckets(lib, sym, rule, aggregations, date_range=None):
    """
    Perform a resampling in ArcticDB and compare it against the same query in Pandas.

    This will remove all empty buckets mirroring ArcticDB's behavior. It cannot take additional parameters such as
    orign and offset. In case such parameters are needed arcticdb.util.test.generic_resample_test can be used.

    This can drop buckets even all columns are of float type while generic_resample_test needs at least one non-float
    column.
    """
    # Pandas doesn't have a good date_range equivalent in resample, so just use read for that
    expected = lib.read(sym, date_range=date_range).data
    # Pandas 1.X needs None as the first argument to agg with named aggregators
    expected = expected.groupby(partial(round, freq=rule)).agg(None, **aggregations)
    expected = expected.reindex(columns=sorted(expected.columns))
    q = QueryBuilder()
    q = q.resample(rule).agg(aggregations)
    received = lib.read(sym, date_range=date_range, query_builder=q).data
    received = received.reindex(columns=sorted(received.columns))

    assert_frame_equal(expected, received, check_dtype=False)


@pytest.mark.parametrize("freq", ("min", "h", "D", "1h30min"))
@pytest.mark.parametrize(
    "date_range", (None, (pd.Timestamp("2024-01-02T12:00:00"), pd.Timestamp("2024-01-03T12:00:00")))
)
@pytest.mark.parametrize("closed", ("left", "right"))
@pytest.mark.parametrize("label", ("left", "right"))
def test_resampling(lmdb_version_store_v1, freq, date_range, closed, label, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling"
    # Want an index with data every minute for 2 days, with additional data points 1 nanosecond before and after each
    # minute to catch off-by-one errors
    idx_start_base = pd.Timestamp("2024-01-02")
    idx_end_base = pd.Timestamp("2024-01-04")

    idx = pd.date_range(idx_start_base, idx_end_base, freq="min")
    idx_1_nano_before = pd.date_range(idx_start_base - pd.Timedelta(1), idx_end_base - pd.Timedelta(1), freq="min")
    idx_1_nano_after = pd.date_range(idx_start_base + pd.Timedelta(1), idx_end_base + pd.Timedelta(1), freq="min")
    idx = idx.join(idx_1_nano_before, how="outer").join(idx_1_nano_after, how="outer")
    rng = np.random.default_rng()
    df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
    lib.write(sym, df)

    generic_resample_test(
        lib,
        sym,
        freq,
        {
            "sum": ("col", "sum"),
            "min": ("col", "min"),
            "max": ("col", "max"),
            "mean": ("col", "mean"),
            "count": ("col", "count"),
            "first": ("col", "first"),
            "last": ("col", "last"),
        },
        df,
        date_range=date_range,
        closed=closed,
        label=label,
    )


@pytest.mark.parametrize("closed", ("left", "right"))
def test_resampling_duplicated_index_value_on_segment_boundary(lmdb_version_store_v1, closed, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_duplicated_index_value_on_segment_boundary"
    # Will group on microseconds
    df_0 = pd.DataFrame({"col": np.arange(4)}, index=np.array([0, 1, 2, 1000], dtype="datetime64[ns]"))
    df_1 = pd.DataFrame({"col": np.arange(4, 8)}, index=np.array([1000, 1000, 1000, 1000], dtype="datetime64[ns]"))
    df_2 = pd.DataFrame({"col": np.arange(8, 12)}, index=np.array([1000, 1001, 2000, 2001], dtype="datetime64[ns]"))
    lib.write(sym, df_0)
    lib.append(sym, df_1)
    lib.append(sym, df_2)

    generic_resample_test(
        lib,
        sym,
        "us",
        {"sum": ("col", "sum")},
        pd.concat([df_0, df_1, df_2]),
        closed=closed,
    )


class TestResamplingBucketInsideSegment:

    def test_all_buckets_have_values(self, lmdb_version_store_v1, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_inner_buckets_are_empty"
        start = dt.datetime(2023, 12, 7, 23, 59, 47, 500000)
        idx = [start + i * pd.Timedelta("1s") for i in range(0, 8)]
        df = pd.DataFrame({"mid": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]}, index=idx)
        lib.write(sym, df)

        date_range = (dt.datetime(2023, 12, 7, 23, 59, 48), dt.datetime(2023, 12, 7, 23, 59, 52))
        generic_resample_test_with_empty_buckets(lib, sym, "s", {"high": ("mid", "max")}, date_range=date_range)

    @pytest.mark.parametrize("closed", ("left", "right"))
    def test_first_bucket_is_empy(self, lmdb_version_store_v1, closed, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_first_bucket_is_empy"
        idx = pd.DatetimeIndex(
            [
                dt.datetime(2023, 12, 7, 23, 59, 48, 342000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 717000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 921000),
                dt.datetime(2023, 12, 7, 23, 59, 50, 75000),
                dt.datetime(2023, 12, 7, 23, 59, 50, 76000),
                dt.datetime(2023, 12, 7, 23, 59, 55, 75000),
            ]
        )
        df = pd.DataFrame({"mid": [1, 2, 3, 4, 5, 6]}, index=idx)
        lib.write(sym, df)

        date_range = (dt.datetime(2023, 12, 7, 23, 59, 49), dt.datetime(2023, 12, 7, 23, 59, 50))
        generic_resample_test(lib, sym, "s", {"high": ("mid", "max")}, df, date_range=date_range, closed=closed)

    @pytest.mark.parametrize("closed", ("left", "right"))
    def test_last_bucket_is_empty(self, lmdb_version_store_v1, closed, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_last_bucket_is_empty"
        idx = pd.DatetimeIndex(
            [
                dt.datetime(2023, 12, 7, 23, 59, 47, 342000),
                dt.datetime(2023, 12, 7, 23, 59, 48, 342000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 717000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 921000),
                dt.datetime(2023, 12, 7, 23, 59, 50, 75000),
                dt.datetime(2023, 12, 7, 23, 59, 50, 76000),
                dt.datetime(2023, 12, 7, 23, 59, 55, 75000),
            ]
        )
        df = pd.DataFrame({"mid": [1, 2, 3, 4, 5, 6, 7]}, index=idx)
        lib.write(sym, df)

        date_range = (dt.datetime(2023, 12, 7, 23, 59, 48), dt.datetime(2023, 12, 7, 23, 59, 49, 500000))
        generic_resample_test(lib, sym, "s", {"high": ("mid", "max")}, df, date_range=date_range, closed=closed)

    def test_inner_buckets_are_empty(self, lmdb_version_store_v1, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_inner_buckets_are_empty"
        idx = pd.DatetimeIndex(
            [
                dt.datetime(2023, 12, 7, 23, 59, 48, 342000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 717000),
                dt.datetime(2023, 12, 7, 23, 59, 49, 921000),
                dt.datetime(2023, 12, 7, 23, 59, 52, 75000),
                dt.datetime(2023, 12, 7, 23, 59, 53, 76000),
                dt.datetime(2023, 12, 7, 23, 59, 55, 75000),
            ]
        )
        df = pd.DataFrame({"mid": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]}, index=idx)
        lib.write(sym, df)

        date_range = (dt.datetime(2023, 12, 7, 23, 59, 48), dt.datetime(2023, 12, 7, 23, 59, 55))
        generic_resample_test_with_empty_buckets(lib, sym, "s", {"high": ("mid", "max")}, date_range=date_range)


def test_resampling_timezones(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_timezones"
    # UK clocks go forward at 1am on March 31st in 2024
    index = pd.date_range("2024-03-31T00:00:00", freq="min", periods=240, tz="Europe/London")
    df = pd.DataFrame({"col": np.arange(len(index))}, index=index)
    lib.write(sym, df)
    generic_resample_test(lib, sym, "h", {"sum": ("col", "sum")}, df)

    # UK clocks go back at 2am on October 27th in 2024
    index = pd.date_range("2024-10-27T00:00:00", freq="min", periods=240, tz="Europe/London")
    df = pd.DataFrame({"col": np.arange(len(index))}, index=index)
    lib.write(sym, df)
    generic_resample_test(lib, sym, "h", {"sum": ("col", "sum")}, df)


def test_resampling_nan_correctness(version_store_factory, any_output_format):
    lib = version_store_factory(
        column_group_size=2, segment_row_size=2, dynamic_strings=True, lmdb_config={"map_size": 2**30}
    )
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_nan_correctness"
    # NaN here means NaT for datetime columns and NaN/None in string columns
    # Create 5 buckets worth of data, each containing 3 values:
    # - No nans
    # - All nans
    # - First value nan
    # - Middle value nan
    # - Last value nan
    # Will group on microseconds
    idx = [0, 1, 2, 1000, 1001, 1002, 2000, 2001, 2002, 3000, 3001, 3002, 4000, 4001, 4002]
    idx = np.array(idx, dtype="datetime64[ns]")
    float_col = np.arange(15, dtype=np.float64)
    string_col = [f"str {str(i)}" for i in range(15)]
    datetime_col = np.array(np.arange(0, 30, 2), dtype="datetime64[ns]")
    for i in [3, 4, 5, 6, 10, 14]:
        float_col[i] = np.nan
        string_col[i] = None if i % 2 == 0 else np.nan
        datetime_col[i] = np.datetime64("NaT")

    df = pd.DataFrame({"float_col": float_col, "string_col": string_col, "datetime_col": datetime_col}, index=idx)
    lib.write(sym, df)

    agg_dict = {
        "float_sum": ("float_col", "sum"),
        "float_mean": ("float_col", "mean"),
        "float_min": ("float_col", "min"),
        "float_max": ("float_col", "max"),
        "float_first": ("float_col", "first"),
        "float_last": ("float_col", "last"),
        "float_count": ("float_col", "count"),
    }

    # Pandas 1.X does not support all of these aggregators, or behaves in a less intuitive way than Pandas 2.X
    if IS_PANDAS_TWO:
        agg_dict.update(
            {
                "string_first": ("string_col", "first"),
                "string_last": ("string_col", "last"),
                "string_count": ("string_col", "count"),
                "datetime_mean": ("datetime_col", "mean"),
                "datetime_min": ("datetime_col", "min"),
                "datetime_max": ("datetime_col", "max"),
                "datetime_first": ("datetime_col", "first"),
                "datetime_last": ("datetime_col", "last"),
                "datetime_count": ("datetime_col", "count"),
            }
        )

    generic_resample_test(lib, sym, "us", agg_dict, df)


def test_resampling_bool_columns(lmdb_version_store_tiny_segment, any_output_format):
    lib = lmdb_version_store_tiny_segment
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_bool_columns"

    idx = [0, 1, 1000, 1001, 2000, 2001, 3000, 3001]
    idx = np.array(idx, dtype="datetime64[ns]")

    col = [True, True, True, False, False, True, False, False]

    df = pd.DataFrame({"col": col}, index=idx)
    lib.write(sym, df)

    generic_resample_test(
        lib,
        sym,
        "us",
        {
            "sum": ("col", "sum"),
            "mean": ("col", "mean"),
            "min": ("col", "min"),
            "max": ("col", "max"),
            "first": ("col", "first"),
            "last": ("col", "last"),
            "count": ("col", "count"),
        },
        df,
    )


def test_resampling_dynamic_schema_types_changing(lmdb_version_store_dynamic_schema_v1, any_output_format):
    lib = lmdb_version_store_dynamic_schema_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_dynamic_schema_types_changing"
    # Will group on microseconds
    idx_0 = [0, 1, 2, 1000]
    idx_0 = np.array(idx_0, dtype="datetime64[ns]")
    col_0 = np.arange(4, dtype=np.uint8)
    df_0 = pd.DataFrame({"col": col_0}, index=idx_0)
    lib.write(sym, df_0)

    idx_1 = [1001, 1002, 2000, 2001]
    idx_1 = np.array(idx_1, dtype="datetime64[ns]")
    col_1 = np.arange(1000, 1004, dtype=np.int64)
    df_1 = pd.DataFrame({"col": col_1}, index=idx_1)
    lib.append(sym, df_1)

    generic_resample_test(
        lib,
        sym,
        "us",
        {
            "sum": ("col", "sum"),
            "mean": ("col", "mean"),
            "min": ("col", "min"),
            "max": ("col", "max"),
            "first": ("col", "first"),
            "last": ("col", "last"),
            "count": ("col", "count"),
        },
        pd.concat([df_0, df_1]),
    )


def test_resampling_empty_bucket_in_range(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_empty_bucket_in_range"
    # Group on microseconds, so bucket 1000-1999 will be empty
    idx = [0, 1, 2000, 2001]
    idx = np.array(idx, dtype="datetime64[ns]")
    col = np.arange(4, dtype=np.float64)

    df = pd.DataFrame({"col": col}, index=idx)
    rng = np.random.default_rng()
    df = pd.DataFrame(
        {
            "to_sum": rng.integers(0, 100, len(idx)),
            "to_min": rng.integers(0, 100, len(idx)),
            "to_max": rng.integers(0, 100, len(idx)),
            "to_mean": rng.integers(0, 100, len(idx)),
            "to_count": rng.integers(0, 100, len(idx)),
            "to_first": rng.integers(0, 100, len(idx)),
            "to_last": rng.integers(0, 100, len(idx)),
        },
        index=idx,
    )
    lib.write(sym, df)

    generic_resample_test_with_empty_buckets(
        lib,
        sym,
        "us",
        {
            "to_sum": ("to_sum", "sum"),
            "to_mean": ("to_mean", "mean"),
            "to_min": ("to_min", "min"),
            "to_max": ("to_max", "max"),
            "to_first": ("to_first", "first"),
            "to_last": ("to_last", "last"),
            "to_count": ("to_count", "count"),
        },
    )


def test_resampling_row_slice_responsible_for_no_buckets(lmdb_version_store_tiny_segment, any_output_format):
    # Covers a corner case where the date_range argument specifies that a row-slice is needed, but the bucket boundaries
    # mean that all of the index values required fall into a bucket being handled by the previous row-slice, and so
    # the call to ResampleClause::process produces a segment with no rows
    # Magic numbers:
    # Date range of 0-1500ns with frequency of 1 microsecond will generate bucket boundaries of [0, 1000, 2000] ns
    # First row-slice (2 rows per slice with this fixture) will be responsible for bucket 0-1000, which includes the
    # first index value (200) from the second row slice
    # Therefore the only index value from the second row slice remaining to be processed is 3000ns. But this is outside
    # the specified date range, and so this call to ResampleClause::process produces a segment with no rows
    lib = lmdb_version_store_tiny_segment
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_row_slice_responsible_for_no_buckets"
    df = pd.DataFrame(
        {
            "to_sum": [0, 1, 2, 3],
        },
        index=[pd.Timestamp(0), pd.Timestamp(100), pd.Timestamp(200), pd.Timestamp(3000)],
    )
    lib.write(sym, df)
    generic_resample_test(
        lib,
        sym,
        "us",
        {"to_sum": ("to_sum", "sum")},
        df,
        date_range=(pd.Timestamp(0), pd.Timestamp(1500)),
    )


@pytest.mark.parametrize("tz", (None, "Europe/London"))
@pytest.mark.parametrize("named_levels", (True, False))
def test_resample_multiindex(lmdb_version_store_v1, tz, named_levels, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resample_multiindex"
    multiindex = pd.MultiIndex.from_product(
        [pd.date_range("2024-01-01", freq="h", periods=5, tz=tz), [0, 1], ["hello", "goodbye"]]
    )
    if named_levels:
        multiindex.names = ["datetime", "sequence number", "another index level"]
    df = pd.DataFrame(
        data={
            "to_sum": np.arange(len(multiindex)),
            "to_mean": np.arange(len(multiindex)) * 10,
        },
        index=multiindex,
    )
    lib.write(sym, df)
    freq = "2h"
    aggs = {"to_sum": "sum", "to_mean": "mean"}

    # Pandas doesn't support resampling multiindexed dataframes, but our behaviour is equivalent to there only being a
    # top-level timeseries index
    df.index = multiindex.droplevel(2).droplevel(1)
    expected = df.resample(freq).agg(aggs)

    q = QueryBuilder()
    q = q.resample(freq).agg(aggs)
    received = lib.read(sym, query_builder=q).data
    expected.sort_index(inplace=True, axis=1)
    received.sort_index(inplace=True, axis=1)
    assert_frame_equal(expected, received, check_dtype=False)


@pytest.mark.parametrize("use_date_range", (True, False))
@pytest.mark.parametrize("single_query", (True, False))
def test_resampling_batch_read_query(lmdb_version_store_v1, use_date_range, single_query, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym_0 = "test_resampling_batch_read_query_0"
    sym_1 = "test_resampling_batch_read_query_1"

    if use_date_range:
        date_range_0 = (pd.Timestamp("2024-01-01T01:00:00"), pd.Timestamp("2024-01-01T12:00:00"))
        date_range_1 = (pd.Timestamp("2024-01-02T01:00:00"), pd.Timestamp("2024-01-02T11:00:00"))
        date_ranges = [date_range_0, date_range_1]
    else:
        date_range_0 = None
        date_range_1 = None
        date_ranges = None

    df_0 = pd.DataFrame({"col": np.arange(2000)}, index=pd.date_range("2024-01-01", freq="min", periods=2000))
    df_1 = pd.DataFrame({"col": np.arange(1000)}, index=pd.date_range("2024-01-02", freq="min", periods=1000))
    lib.batch_write([sym_0, sym_1], [df_0, df_1])

    if single_query:
        agg_dict_0 = {"col": "sum"}
        agg_dict_1 = agg_dict_0
        q = QueryBuilder().resample("h").agg(agg_dict_0)
    else:
        agg_dict_0 = {"col": "sum"}
        agg_dict_1 = {"col": "mean"}
        q_0 = QueryBuilder().resample("h").agg(agg_dict_0)
        q_1 = QueryBuilder().resample("h").agg(agg_dict_1)
        q = [q_0, q_1]

    # Date range filtering in Pandas is painful, so use our read call for that bit
    expected_0 = lib.read(sym_0, date_range=date_range_0).data.resample("h").agg(agg_dict_0)
    expected_1 = lib.read(sym_1, date_range=date_range_1).data.resample("h").agg(agg_dict_1)
    expected_0 = expected_0.reindex(columns=sorted(expected_0.columns))
    expected_1 = expected_1.reindex(columns=sorted(expected_1.columns))

    res = lib.batch_read([sym_0, sym_1], date_ranges=date_ranges, query_builder=q)
    received_0 = res[sym_0].data
    received_1 = res[sym_1].data

    received_0 = received_0.reindex(columns=sorted(received_0.columns))
    received_1 = received_1.reindex(columns=sorted(received_1.columns))
    assert_frame_equal(expected_0, received_0, check_dtype=False)
    assert_frame_equal(expected_1, received_1, check_dtype=False)


# All following tests cover that an appropriate exception is thrown when unsupported operations are attempted


@pytest.mark.parametrize(
    "freq",
    (
        "B",
        "W",
        "M",
        "Q",
        "Y",
        "cbh",
        "bh",
        "BYS",
        "YS",
        "BYE",
        "YE",
        "BQS",
        "QS",
        "BQE",
        "QE",
        "CBMS",
        "BMS",
        "SMS",
        "MS",
        "CBME",
        "BME",
        "SME",
        "ME",
        "C",
    ),
)
def test_resample_rejects_unsupported_frequency_strings(freq):
    with pytest.raises(ArcticDbNotYetImplemented):
        QueryBuilder().resample(freq)
    with pytest.raises(ArcticDbNotYetImplemented):
        QueryBuilder().resample("2" + freq)
    # Pandas 1.X throws an attribute error here
    if IS_PANDAS_TWO:
        with pytest.raises(ArcticDbNotYetImplemented):
            QueryBuilder().resample(freq + "1h")


@pytest.mark.parametrize("freq", ("0s", "0h", "-1h", "-1D", "-2h30min"))
def test_resample_rejects_non_positive_frequency_strings(freq):
    # Bucket generation needs a positive interval, so anything else must be rejected up front
    with pytest.raises(ArcticDbNotYetImplemented):
        QueryBuilder().resample(freq)


@pytest.mark.parametrize("freq", ("106752D", "200000D"))
def test_resample_rejects_out_of_range_frequency_strings(freq):
    # Fixed frequencies exceeding INT64_MAX ns must fail cleanly rather than raising a pybind11 TypeError
    with pytest.raises(ArcticDbNotYetImplemented):
        QueryBuilder().resample(freq)


@pytest.mark.parametrize("rule", ("60000D", "100000D"))
def test_resample_large_rule_no_overflow(lmdb_version_store_v1, any_output_format, rule):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = f"test_resample_large_rule_{rule}"
    idx = pd.date_range("2024-01-01", "2024-01-02", freq="1h")
    df = pd.DataFrame({"col": np.arange(len(idx), dtype=np.int64)}, index=idx)
    lib.write(sym, df)

    q = QueryBuilder().resample(rule).agg({"col": "sum"})
    received = lib.read(sym, query_builder=q).data
    expected = df.resample(rule, origin="epoch").agg({"col": "sum"})
    assert_frame_equal(expected, received, check_freq=False)


def test_resample_boundary_overflow_raises(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resample_boundary_overflow_raises"
    idx = pd.date_range("2024-01-01", "2024-01-02", freq="1h")
    df = pd.DataFrame({"col": np.arange(len(idx), dtype=np.int64)}, index=idx)
    lib.write(sym, df)

    q = QueryBuilder().resample("100000D", origin="start").agg({"col": "sum"})
    with pytest.raises(UserInputException, match="overflow"):
        lib.read(sym, query_builder=q)

    # Stepping back from pd.Timestamp.min (INT64_MIN + 1) by 1ns would land on INT64_MIN (NaT)
    sym_min = "test_resample_boundary_nat_raises"
    lib.write(sym_min, pd.DataFrame({"col": [1]}, index=pd.DatetimeIndex([pd.Timestamp.min])))
    q_min = QueryBuilder().resample("1ns", closed="right", label="left", origin="epoch").agg({"col": "sum"})
    with pytest.raises(UserInputException, match="overflow"):
        lib.read(sym_min, query_builder=q_min)


def test_resampling_pickled_query_builder(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_pickled_query_builder"
    idx = pd.date_range(pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03"), freq="min")
    df = pd.DataFrame({"col": np.arange(len(idx), dtype=np.int64)}, index=idx)
    lib.write(sym, df)

    q = QueryBuilder().resample("1h30min").agg({"col": "sum"})
    expected = lib.read(sym, query_builder=q).data
    received = lib.read(sym, query_builder=pickle.loads(pickle.dumps(q))).data
    assert_frame_equal(expected, received)


def test_resampling_unsupported_aggregation_type_combos(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_unsupported_aggregation_type_combos"

    df = pd.DataFrame({"string": ["hello"], "datetime": [pd.Timestamp(0)]}, index=[pd.Timestamp(0)])
    lib.write(sym, df)

    for agg in ["sum", "mean", "min", "max"]:
        q = QueryBuilder()
        q = q.resample("min").agg({"string": agg})
        with pytest.raises(SchemaException):
            lib.read(sym, query_builder=q)

    q = QueryBuilder()
    q = q.resample("min").agg({"datetime": "sum"})
    with pytest.raises(SchemaException):
        lib.read(sym, query_builder=q)


def test_resampling_empty_type_column(lmdb_version_store_empty_types_v1, any_output_format):
    lib = lmdb_version_store_empty_types_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_resampling_empty_type_column"

    lib.write(sym, pd.DataFrame({"col": ["hello"]}, index=[pd.Timestamp(0)]))
    lib.append(sym, pd.DataFrame({"col": [None]}, index=[pd.Timestamp(2000)]))

    # Schema exception should be thrown regardless of whether there are any buckets that span segments or not
    q = QueryBuilder()
    q = q.resample("us").agg({"col": "first"})
    with pytest.raises(SchemaException):
        lib.read(sym, query_builder=q)

    q = QueryBuilder()
    q = q.resample("s").agg({"col": "first"})
    with pytest.raises(SchemaException):
        lib.read(sym, query_builder=q)


@pytest.mark.skipif(PANDAS_VERSION < Version("1.1.0"), reason="Pandas < 1.1.0 do not have offset param")
@pytest.mark.parametrize("closed", ["left", "right"])
class TestResamplingOffset:

    @pytest.mark.parametrize("offset", ("30s", pd.Timedelta(seconds=30)))
    def test_offset_smaller_than_freq(self, lmdb_version_store_v1, closed, offset, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_offset_smaller_than_freq"
        idx = pd.date_range(pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-04"), freq="min")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(lib, sym, "2min", all_aggregations_dict("col"), df, closed=closed, offset="30s")

    @pytest.mark.parametrize("offset", ("2min37s", pd.Timedelta(minutes=2, seconds=37)))
    def test_offset_larger_than_freq(self, lmdb_version_store_v1, closed, offset, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_offset_larger_than_freq"
        idx = pd.date_range(pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-04"), freq="min")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(lib, sym, "2min", all_aggregations_dict("col"), df, closed=closed, offset=offset)

    @pytest.mark.parametrize("offset", ("30s", pd.Timedelta(seconds=30)))
    def test_values_on_offset_boundary(self, lmdb_version_store_v1, closed, offset, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_offset_larger_than_freq"
        start = pd.Timestamp("2024-01-02")
        end = pd.Timestamp("2024-01-04")
        idx = pd.date_range(start, end, freq="30s")
        idx_1_nano_before = pd.date_range(start - pd.Timedelta(1), end - pd.Timedelta(1), freq="min")
        idx_1_nano_after = pd.date_range(start + pd.Timedelta(1), end + pd.Timedelta(1), freq="min")
        idx = idx.join(idx_1_nano_before, how="outer").join(idx_1_nano_after, how="outer")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(lib, sym, "2min", all_aggregations_dict("col"), df, closed=closed, offset=offset)

    @pytest.mark.parametrize("offset", ("30s", pd.Timedelta(seconds=30)))
    @pytest.mark.parametrize(
        "date_range",
        [
            (dt.datetime(2024, 1, 2, 5, 0, 30), dt.datetime(2024, 1, 3, 5, 0, 30)),
            (dt.datetime(2024, 1, 2, 5, 0, 45), dt.datetime(2024, 1, 3, 5, 0, 50)),
            (dt.datetime(2024, 1, 2, 5, 0, 30, 1), dt.datetime(2024, 1, 3, 5, 0, 29, 999999)),
        ],
    )
    def test_with_date_range(self, lmdb_version_store_v1, closed, date_range, offset, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_offset_larger_than_freq"
        start = pd.Timestamp("2024-01-02")
        end = pd.Timestamp("2024-01-04")
        idx = pd.date_range(start, end, freq="30s")
        idx_1_nano_before = pd.date_range(start - pd.Timedelta(1), end - pd.Timedelta(1), freq="min")
        idx_1_nano_after = pd.date_range(start + pd.Timedelta(1), end + pd.Timedelta(1), freq="min")
        idx = idx.join(idx_1_nano_before, how="outer").join(idx_1_nano_after, how="outer")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(
            lib, sym, "2min", all_aggregations_dict("col"), df, closed=closed, offset=offset, date_range=date_range
        )


@pytest.mark.skipif(PANDAS_VERSION < Version("1.1.0"), reason="Pandas < 1.1.0 do not have offset param")
@pytest.mark.parametrize("closed", ["left", "right"])
class TestResamplingOrigin:

    # Timestamps: pre start, between start and end, post end, first date in the index, last date in the index
    @pytest.mark.parametrize(
        "origin",
        [
            "start",
            "start_day",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
            "epoch",
            pd.Timestamp("2024-01-01"),
            pd.Timestamp("2025-01-01 15:00:00"),
            pd.Timestamp("2025-01-03 15:00:00"),
            pd.Timestamp("2025-01-01 10:00:33"),
            pd.Timestamp("2025-01-02 12:00:13"),
        ],
    )
    def test_origin(self, lmdb_version_store_v1, closed, origin, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_special_values"
        # Start and end are picked so that #bins * rule + start != end on purpose to test
        # the bin generation in case of end and end_day
        start = pd.Timestamp("2025-01-01 10:00:33")
        end = pd.Timestamp("2025-01-02 12:00:20")
        idx = pd.date_range(start, end, freq="10s")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(lib, sym, "2min", all_aggregations_dict("col"), df, closed=closed, origin=origin)

    @pytest.mark.parametrize(
        "origin",
        [
            "start",
            "start_day",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
        ],
    )
    @pytest.mark.parametrize(
        "date_range",
        [
            (
                pd.Timestamp("2025-01-01 10:00:00"),
                pd.Timestamp("2025-01-02 12:00:00"),
            ),  # start and end are multiples of rule
            (pd.Timestamp("2025-01-01 10:00:00"), pd.Timestamp("2025-01-02 12:00:03")),  # start is multiple of rule
            (pd.Timestamp("2025-01-01 10:00:03"), pd.Timestamp("2025-01-02 12:00:00")),  # end is multiple of rule
        ],
    )
    def test_origin_is_multiple_of_freq(self, lmdb_version_store_v1, closed, origin, date_range, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_special_values"
        start, end = date_range
        idx = pd.date_range(start, end, freq="10s")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(
            lib,
            sym,
            "2min",
            all_aggregations_dict("col"),
            df,
            closed=closed,
            origin=origin,
            drop_empty_buckets_for="col",
        )

    @pytest.mark.parametrize(
        "origin",
        [
            "start",
            "start_day",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
            "epoch",
        ],
    )
    def test_pre_epoch_data(self, lmdb_version_store_v1, closed, origin, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_special_values"
        start = pd.Timestamp("1800-01-01 10:00:00")
        end = pd.Timestamp("1800-01-02 10:00:00")
        idx = pd.date_range(start, end, freq="30s")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(
            lib,
            sym,
            "2min",
            all_aggregations_dict("col"),
            df,
            closed=closed,
            origin=origin,
            drop_empty_buckets_for="col",
        )

    @pytest.mark.parametrize(
        "origin",
        [
            "start",
            "start_day",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
        ],
    )
    @pytest.mark.parametrize(
        "date_range",
        list(
            itertools.product(
                [pd.Timestamp("2024-01-01") - pd.Timedelta(1), pd.Timestamp("2024-01-01") + pd.Timedelta(1)],
                [pd.Timestamp("2024-01-02") - pd.Timedelta(1), pd.Timestamp("2024-01-02") + pd.Timedelta(1)],
            )
        ),
    )
    def test_origin_off_by_one_on_boundary(self, lmdb_version_store_v1, closed, origin, date_range, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_special_values"
        start, end = date_range
        idx = pd.date_range(start, end, freq="10s")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(
            lib,
            sym,
            "2min",
            all_aggregations_dict("col"),
            df,
            closed=closed,
            origin=origin,
            drop_empty_buckets_for="col",
        )

    @pytest.mark.parametrize(
        "origin",
        [
            "start_day",
            "start",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
        ],
    )
    def test_non_epoch_origin_throws_with_daterange(self, lmdb_version_store_v1, origin, closed, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_start_throws_with_daterange"

        lib.write(
            sym,
            pd.DataFrame(
                {"col": [1, 2, 3]},
                index=pd.DatetimeIndex(
                    [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")]
                ),
            ),
        )
        q = QueryBuilder()
        q = q.resample("1min", origin=origin, closed=closed).agg({"col_min": ("col", "min")})
        with pytest.raises(UserInputException) as exception_info:
            lib.read(sym, query_builder=q, date_range=(pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")))
        assert all(w in str(exception_info.value) for w in [origin, "origin"])

    @pytest.mark.parametrize("origin", ["epoch", pd.Timestamp("2025-01-03 12:00:00")])
    def test_epoch_and_ts_origin_works_with_date_range(self, lmdb_version_store_v1, closed, origin, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_origin_special_values"
        # Start and end are picked so that #bins * rule + start != end on purpose to test
        # the bin generation in case of end and end_day
        start = pd.Timestamp("2025-01-01 00:00:00")
        end = pd.Timestamp("2025-01-04 00:00:00")
        idx = pd.date_range(start, end, freq="3s")
        rng = np.random.default_rng()
        df = pd.DataFrame({"col": rng.integers(0, 100, len(idx))}, index=idx)
        lib.write(sym, df)
        generic_resample_test(
            lib,
            sym,
            "2min",
            all_aggregations_dict("col"),
            df,
            closed=closed,
            origin=origin,
            date_range=(pd.Timestamp("2025-01-02 00:00:00"), pd.Timestamp("2025-01-03 00:00:00")),
        )

    @pytest.mark.parametrize(
        "origin",
        [
            "start_day",
            "start",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
        ],
    )
    def test_multiple_date_range_clauses_then_unsupported_origin_resample_raises(
        self, lmdb_version_store_v1, origin, closed, any_output_format
    ):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_multiple_date_range_clauses_then_unsupported_origin_resample_raises"

        lib.write(
            sym,
            pd.DataFrame(
                {"col": [1, 2, 3, 4, 5]},
                index=pd.date_range("2024-01-01", periods=5),
            ),
        )
        q = (
            QueryBuilder()
            .date_range((pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-04")))
            .date_range((pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-05")))
            .resample("1min", origin=origin, closed=closed)
            .agg({"col_min": ("col", "min")})
        )
        with pytest.raises(UserInputException) as exception_info:
            lib.read(sym, query_builder=q)
        assert all(w in str(exception_info.value) for w in [origin, "origin"])

    @pytest.mark.parametrize(
        "origin",
        [
            "start_day",
            "start",
            pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
            pytest.param(
                "end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")
            ),
        ],
    )
    def test_date_range_then_filter_then_any_origin_resample_allowed(
        self, lmdb_version_store_v1, origin, closed, any_output_format
    ):
        # Unlike leading date ranges folding straight into the resample, a filter in between stops the fold, so
        # the resample computes its bucket boundaries from the real, already-filtered data it receives rather than
        # the raw requested date range - so start/end/start_day/end_day origins work correctly here. Filter out the
        # row at the start of the date range, so the filtered data's true first timestamp (which "start"/"start_day"
        # origins anchor on) differs from the date range's own boundary.
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_date_range_then_filter_then_any_origin_resample_allowed"

        idx = pd.date_range("2024-01-01", periods=10, freq="D")
        df = pd.DataFrame({"col": np.arange(10)}, index=idx)
        lib.write(sym, df)

        date_range = (pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-09"))
        q = QueryBuilder().date_range(date_range)
        q = q[q["col"] != 1]
        q = q.resample("2D", origin=origin, closed=closed).agg({"col": "sum"})
        received = lib.read(sym, query_builder=q).data

        filtered = df.loc[date_range[0] : date_range[1]]
        filtered = filtered[filtered["col"] != 1]
        resampler = filtered.resample("2D", origin=origin, closed=closed)
        # ArcticDB never emits empty buckets, but pandas can, eg for origin="end"/"end_day" with closed="left".
        expected = resampler.agg({"col": "sum"})[resampler["col"].count() > 0]

        assert_frame_equal(expected, received)

    def test_date_range_after_any_origin_resample_allowed(self, lmdb_version_store_v1, closed, any_output_format):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_date_range_after_any_origin_resample_allowed"
        idx = pd.date_range("2024-01-01", periods=10, freq="min")
        df = pd.DataFrame({"col": np.arange(10)}, index=idx)
        lib.write(sym, df)

        reference = QueryBuilder().resample("2min", origin="start", closed=closed).agg({"col": "sum"})
        reference_full = lib.read(sym, query_builder=reference).data
        post_range = (pd.Timestamp("2024-01-01 00:02:00"), pd.Timestamp("2024-01-01 00:06:00"))
        expected = reference_full.loc[post_range[0] : post_range[1]]

        q = QueryBuilder().resample("2min", origin="start", closed=closed).agg({"col": "sum"}).date_range(post_range)
        received = lib.read(sym, query_builder=q).data

        assert_frame_equal(expected, received)

    def test_epoch_origin_resample_with_multiple_leading_date_ranges_allowed(
        self, lmdb_version_store_v1, closed, any_output_format
    ):
        lib = lmdb_version_store_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_epoch_origin_resample_with_multiple_leading_date_ranges_allowed"
        idx = pd.date_range("2024-01-01", periods=10, freq="min")
        df = pd.DataFrame({"col": np.arange(10)}, index=idx)
        lib.write(sym, df)

        pre_range_a = (pd.Timestamp("2024-01-01 00:00:00"), pd.Timestamp("2024-01-01 00:07:00"))
        pre_range_b = (pd.Timestamp("2024-01-01 00:02:00"), pd.Timestamp("2024-01-01 00:09:00"))
        merged_pre = (max(pre_range_a[0], pre_range_b[0]), min(pre_range_a[1], pre_range_b[1]))

        reference = QueryBuilder().resample("2min", origin="epoch", closed=closed).agg({"col": "sum"})
        expected = lib.read(sym, date_range=merged_pre, query_builder=reference).data

        q = (
            QueryBuilder()
            .date_range(pre_range_a)
            .date_range(pre_range_b)
            .resample("2min", origin="epoch", closed=closed)
            .agg({"col": "sum"})
        )
        received = lib.read(sym, query_builder=q).data

        assert_frame_equal(expected, received)


@pytest.mark.skipif(PANDAS_VERSION < Version("1.1.0"), reason="Pandas < 1.1.0 do not have offset param")
@pytest.mark.parametrize("closed", ["left", "right"])
@pytest.mark.parametrize("label", ["left", "right"])
@pytest.mark.parametrize(
    "origin",
    [
        "start",
        "start_day",
        pytest.param("end", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
        pytest.param("end_day", marks=pytest.mark.skipif(PANDAS_VERSION < Version("1.3.0"), reason="Not supported")),
        "epoch",
        pd.Timestamp("2024-01-01"),
        pd.Timestamp("2025-01-01 15:00:00"),
        pd.Timestamp("2025-01-03 15:00:00"),
    ],
)
@pytest.mark.parametrize("offset", ["10s", "13s", "2min"])
def test_origin_offset_combined(lmdb_version_store_v1, closed, origin, label, offset, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_origin_special_values"
    # Start and end are picked so that #bins * rule + start != end on purpose to test
    # the bin generation in case of end and end_day
    start = pd.Timestamp("2025-01-01 10:00:33")
    end = pd.Timestamp("2025-01-02 12:00:20")
    idx = pd.date_range(start, end, freq="10s")
    df = pd.DataFrame({"col": range(len(idx))}, index=idx)
    lib.write(sym, df)
    generic_resample_test(
        lib,
        sym,
        "2min",
        all_aggregations_dict("col"),
        df,
        closed=closed,
        origin=origin,
        drop_empty_buckets_for="col",
        label=label,
        offset=offset,
    )


def test_max_with_one_infinity_element(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_max_with_one_infinity_element"

    lib.write(sym, pd.DataFrame({"col": [np.inf]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")])))
    q = QueryBuilder()
    q = q.resample("1min").agg({"col_max": ("col", "max")})
    assert np.isinf(lib.read(sym, query_builder=q).data["col_max"][0])


def test_min_with_one_infinity_element(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_min_with_one_infinity_element"

    lib.write(sym, pd.DataFrame({"col": [-np.inf]}, index=pd.DatetimeIndex([pd.Timestamp("2024-01-01")])))
    q = QueryBuilder()
    q = q.resample("1min").agg({"col_min": ("col", "min")})
    assert np.isneginf(lib.read(sym, query_builder=q).data["col_min"][0])


def test_date_range_outside_symbol_timerange(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_date_range_outside_symbol_timerange"
    df = pd.DataFrame({"col": np.arange(10)}, index=pd.date_range("2025-01-01", periods=10))
    lib.write(sym, df)
    # Date range after time range
    q = (
        QueryBuilder()
        .date_range((pd.Timestamp("2025-02-01"), pd.Timestamp("2025-02-02")))
        .resample("1min")
        .agg({"col": "sum"})
    )
    received_df = lib.read(sym, query_builder=q).data
    assert not len(received_df)
    assert received_df.columns == df.columns


def test_disjoint_date_ranges_fold_into_resample_produce_empty_result(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_disjoint_date_ranges_fold_into_resample_produce_empty_result"
    df = pd.DataFrame({"col": np.arange(10)}, index=pd.date_range("2025-01-01", periods=10))
    lib.write(sym, df)
    q = (
        QueryBuilder()
        .date_range((pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-04")))
        .date_range((pd.Timestamp("2025-01-07"), pd.Timestamp("2025-01-09")))
        .resample("1min")
        .agg({"col": "sum"})
    )
    received_df = lib.read(sym, query_builder=q).data
    assert not len(received_df)
    assert list(received_df.columns) == list(df.columns)


def test_date_ranges_both_sides_of_resample_intersect_independently(lmdb_version_store_v1, any_output_format):
    lib = lmdb_version_store_v1
    lib._set_output_format_for_pipeline_tests(any_output_format)
    sym = "test_date_ranges_both_sides_of_resample_intersect_independently"
    df = pd.DataFrame({"col": np.arange(20)}, index=pd.date_range("2025-01-01", periods=20, freq="D"))
    lib.write(sym, df)

    pre_range_a = (pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-12"))
    pre_range_b = (pd.Timestamp("2025-01-04"), pd.Timestamp("2025-01-15"))
    merged_pre = (max(pre_range_a[0], pre_range_b[0]), min(pre_range_a[1], pre_range_b[1]))
    post_range_c = (pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-10"))
    post_range_d = (pd.Timestamp("2025-01-03"), pd.Timestamp("2025-01-20"))
    merged_post = (max(post_range_c[0], post_range_d[0]), min(post_range_c[1], post_range_d[1]))

    reference_q = QueryBuilder().resample("2D").agg({"col": "sum"})
    reference_resampled = lib.read(sym, date_range=merged_pre, query_builder=reference_q).data
    expected = reference_resampled.loc[merged_post[0] : merged_post[1]]

    q = (
        QueryBuilder()
        .date_range(pre_range_a)
        .date_range(pre_range_b)
        .resample("2D")
        .agg({"col": "sum"})
        .date_range(post_range_c)
        .date_range(post_range_d)
    )
    received = lib.read(sym, query_builder=q).data

    assert_frame_equal(expected, received)


class TestResampleDynamicSchema:

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    @pytest.mark.parametrize("dtype", [np.int32, np.float32, np.uint16, "datetime64[ns]"])
    def test_aggregation_column_not_in_segment(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, dtype, any_output_format
    ):
        rule = "10ns"
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "sym"
        is_datetime = np.issubdtype(np.dtype(dtype), np.datetime64)
        df1 = pd.DataFrame(
            {"aggregated": np.array([1, 2, 3], dtype), "_empty_bucket_tracker_": [0] * 3},
            index=pd.DatetimeIndex([pd.Timestamp(0), pd.Timestamp(1), pd.Timestamp(30)]),
        )
        df2 = pd.DataFrame(
            {"not_aggregated": np.array([4, 5, 6], dtype), "_empty_bucket_tracker_": [0] * 3},
            index=pd.DatetimeIndex([pd.Timestamp(50), pd.Timestamp(55), pd.Timestamp(80)]),
        )
        df3 = pd.DataFrame(
            {"aggregated": np.array([7, 8, 9], dtype), "_empty_bucket_tracker_": [0] * 3},
            index=pd.DatetimeIndex([pd.Timestamp(100), pd.Timestamp(120), pd.Timestamp(121)]),
        )
        df_list = [df1, df2, df3]
        for df in df_list:
            lib.append(sym, df)
        # sum is not a valid aggregation for datetime columns
        ops = [op for op in ALL_AGGREGATIONS if not (is_datetime and op == "sum")]
        agg = {f"aggregated_{op}": ("aggregated", op) for op in ops}
        expected_types = {
            "aggregated_min": dtype,
            "aggregated_max": dtype,
            "aggregated_mean": dtype if is_datetime else np.float64,
            "aggregated_first": dtype,
            "aggregated_last": dtype,
            "aggregated_count": np.uint64,
        }
        if not is_datetime:
            expected_types["aggregated_sum"] = largest_numeric_type(dtype)
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            label=label,
            closed=closed,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for="_empty_bucket_tracker_",
            expected_types=expected_types,
        )

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    @pytest.mark.parametrize("dtype", [np.int32, np.float32, np.uint16])
    def test_bucket_intersects_two_segments_aggregation_column_not_in_first(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, dtype, any_output_format
    ):
        rule = "10ns"
        df1 = pd.DataFrame({"col_0": np.array([1], dtype)}, index=pd.DatetimeIndex([pd.Timestamp(0)]))
        df2 = pd.DataFrame(
            {"col_1": np.array([2, 3], dtype)}, index=pd.to_datetime([pd.Timestamp(10), pd.Timestamp(20)])
        )
        df3 = pd.DataFrame(
            {"col_0": np.array([4, 5], dtype)}, index=pd.to_datetime([pd.Timestamp(21), pd.Timestamp(30)])
        )
        df_list = [df1, df2, df3]

        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "sym"
        for df in df_list:
            lib.append(sym, df)

        agg = {f"{name}_{op}": (name, op) for name in ["col_0"] for op in ALL_AGGREGATIONS}
        expected_types = {
            "col_0_min": dtype,
            "col_0_max": dtype,
            "col_0_sum": largest_numeric_type(dtype),
            "col_0_mean": np.float64,
            "col_0_first": dtype,
            "col_0_last": dtype,
            "col_0_count": np.uint64,
        }
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            label=label,
            closed=closed,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for=None,
            expected_types=expected_types,
        )

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    def test_bucket_intersects_two_segments_aggregation_column_not_in_second(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, any_output_format
    ):
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        dtype = np.int32
        df1 = pd.DataFrame({"col_0": np.array([1], dtype)}, index=pd.DatetimeIndex([pd.Timestamp(0)]))
        df2 = pd.DataFrame({"col_1": np.array([50], dtype)}, index=pd.DatetimeIndex([pd.Timestamp(1)]))
        df_list = [df1, df2]
        rule = "10ns"
        sym = "sym"
        for df in df_list:
            # This column will be used to keep track of empty buckets.
            df["_empty_bucket_tracker_"] = np.zeros(df.shape[0], dtype=int)
            lib.append(sym, df)

        expected_types = {
            "col_0_min": dtype,
            "col_0_max": dtype,
            "col_0_sum": np.int64,
            "col_0_mean": np.float64,
            "col_0_first": dtype,
            "col_0_last": dtype,
            "col_0_count": np.uint64,
        }
        agg = {f"{name}_{op}": (name, op) for name in ["col_0"] for op in ALL_AGGREGATIONS}
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            origin="epoch",
            offset=None,
            closed=closed,
            label=label,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for="_empty_bucket_tracker_",
            expected_types=expected_types,
        )

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    @pytest.mark.parametrize("dtype", [np.int32, np.float32, np.uint16])
    def test_bucket_spans_two_segments(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, dtype, any_output_format
    ):
        """
        Both segments belong to the same bucket. Resampling two columns, col_0 is only in the first segment, col_1 is
        only in the second segment.
        """
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_bucket_spans_two_segments"
        df0 = pd.DataFrame(data={"col_0": np.array([1], dtype=dtype)}, index=[pd.Timestamp(1)])
        df1 = pd.DataFrame(data={"col_1": np.array([2], dtype=dtype)}, index=[pd.Timestamp(2)])
        df_list = [df0, df1]
        rule = "10ns"
        origin = "epoch"
        offset = None
        for df in df_list:
            # This column will be used to keep track of empty buckets.
            df["_empty_bucket_tracker_"] = np.zeros(df.shape[0], dtype=int)
            lib.append(sym, df)

        expected_types = {
            # col_ 0
            "col_0_min": dtype,
            "col_0_max": dtype,
            "col_0_sum": largest_numeric_type(dtype),
            "col_0_mean": np.float64,
            "col_0_first": dtype,
            "col_0_last": dtype,
            "col_0_count": np.uint64,
            # col_1
            "col_1_min": dtype,
            "col_1_max": dtype,
            "col_1_sum": largest_numeric_type(dtype),
            "col_1_mean": np.float64,
            "col_1_first": dtype,
            "col_1_last": dtype,
            "col_1_count": np.uint64,
        }
        agg = {f"{name}_{op}": (name, op) for name in ["col_0", "col_1"] for op in ALL_AGGREGATIONS}
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            origin=origin,
            offset=offset,
            closed=closed,
            label=label,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for="_empty_bucket_tracker_",
            expected_types=expected_types,
        )

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    @pytest.mark.parametrize("dtype", [np.int32, np.float32, np.uint16])
    def test_bucket_spans_three_segments(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, dtype, any_output_format
    ):
        """
        Both segments belong to the same bucket. Resampling two columns, col_0 is only in the first segment, col_1 is
        only in the second segment.
        """
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_bucket_spans_two_segments"
        df0 = pd.DataFrame(
            {"col_0": np.array([0, 0], dtype=dtype)}, index=pd.to_datetime([pd.Timestamp(0), pd.Timestamp(1)])
        )
        df1 = pd.DataFrame({"col_1": np.array([0], dtype=dtype)}, index=pd.to_datetime([pd.Timestamp(2)]))
        df2 = pd.DataFrame({"col_0": np.array([0], dtype=dtype)}, index=pd.to_datetime([pd.Timestamp(3)]))
        df_list = [df0, df1, df2]
        rule = "10ns"
        origin = "epoch"
        offset = None
        for df in df_list:
            # This column will be used to keep track of empty buckets.
            df["_empty_bucket_tracker_"] = np.zeros(df.shape[0], dtype=int)
            lib.append(sym, df)

        expected_types = {
            # col_ 0
            "col_0_min": dtype,
            "col_0_max": dtype,
            "col_0_sum": largest_numeric_type(dtype),
            "col_0_mean": np.float64,
            "col_0_first": dtype,
            "col_0_last": dtype,
            "col_0_count": np.uint64,
            # col_1
            "col_1_min": dtype,
            "col_1_max": dtype,
            "col_1_sum": largest_numeric_type(dtype),
            "col_1_mean": np.float64,
            "col_1_first": dtype,
            "col_1_last": dtype,
            "col_1_count": np.uint64,
        }
        agg = {f"{name}_{op}": (name, op) for name in ["col_0", "col_1"] for op in ALL_AGGREGATIONS}
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            origin=origin,
            offset=offset,
            closed=closed,
            label=label,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for="_empty_bucket_tracker_",
            expected_types=expected_types,
        )

    @pytest.mark.parametrize(
        "first_dtype",
        [
            np.int8,
            np.int16,
            np.int32,
            np.int64,
            np.uint8,
            np.uint16,
            np.uint32,
            np.uint64,
            np.float32,
            np.float64,
            bool,
        ],
    )
    @pytest.mark.parametrize(
        "second_dtype",
        [
            np.int8,
            np.int16,
            np.int32,
            np.int64,
            np.uint8,
            np.uint16,
            np.uint32,
            np.uint64,
            np.float32,
            np.float64,
            bool,
        ],
    )
    def test_sum_aggregation_type(
        self, lmdb_version_store_dynamic_schema_v1, first_dtype, second_dtype, any_output_format
    ):
        """
        Sum aggregation in resamling promotes to the largest type of the respective category.
        int -> int64, uint -> uint64, float -> float64. Dynamic schema allows mixing int and uint.
        In the case of sum aggregation, this will require mixing uint64 and int64 in the end segment, and those do
        not have a common type. In that case, we use int64 (pyarrow does the same). In this test we test all
        configurations of dtypes and grouping options (same group vs different group)
        """
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        df1 = pd.DataFrame({"to_sum": np.array([1], first_dtype)}, index=pd.DatetimeIndex([pd.Timestamp(1)]))
        df2 = pd.DataFrame({"to_sum": np.array([1], second_dtype)}, index=pd.DatetimeIndex([pd.Timestamp(2)]))
        lib.write("sym", df1)
        if valid_common_type(first_dtype, second_dtype) is None:
            with pytest.raises(SchemaException):
                lib.append("sym", df2)
        else:
            lib.append("sym", df2)
            q = QueryBuilder()
            q = q.resample(rule="1min").agg({"to_sum": "sum"})
            data = lib.read("sym", query_builder=q).data
            expected_type = common_sum_aggregation_dtype(first_dtype, second_dtype)
            assert np.dtype(data["to_sum"].dtype) == np.dtype(expected_type)
            assert data["to_sum"][0] == 2

    @pytest.mark.parametrize("label", ["left", "right"])
    @pytest.mark.parametrize("closed", ["left", "right"])
    def test_middle_segment_does_not_contain_column(
        self, lmdb_version_store_dynamic_schema_v1, label, closed, any_output_format
    ):
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_middle_segment_does_not_contain_column"
        rule = "10ns"
        origin = "epoch"
        offset = None
        df1 = pd.DataFrame(
            {
                "col": np.array([1], dtype=np.int8),
                "to_resample": np.array([2], dtype=np.int8),
            },
            index=[pd.Timestamp(10)],
        )

        df2 = pd.DataFrame(
            {"col": np.array([-1, 3, 0, 15], dtype=np.int8)},
            index=[pd.Timestamp(12), pd.Timestamp(13), pd.Timestamp(14), pd.Timestamp(33)],
        )

        df3 = pd.DataFrame(
            {
                "col": np.array([2], dtype=np.int8),
                "to_resample": np.array([4], dtype=np.uint8),
            },
            index=[pd.Timestamp(34)],
        )
        df_list = [df1, df2, df3]
        for df in df_list:
            # This column will be used to keep track of empty buckets.
            df["_empty_bucket_tracker_"] = np.zeros(df.shape[0], dtype=int)
            lib.append(sym, df)

        columns_to_resample = ["to_resample"]
        agg = {f"{name}_{op}": (name, op) for name in columns_to_resample for op in ALL_AGGREGATIONS}
        expected_types = {
            f"{name}_{op}": expected_aggregation_type(op, df_list, name)
            for name in columns_to_resample
            for op in ALL_AGGREGATIONS
        }
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            origin=origin,
            offset=offset,
            closed=closed,
            label=label,
            # Must be int or uint column otherwise dropping of empty buckets will not work
            drop_empty_buckets_for="_empty_bucket_tracker_",
            expected_types=expected_types,
        )

    def test_int_float_promotion(self, lmdb_version_store_dynamic_schema_v1, any_output_format):
        lib = lmdb_version_store_dynamic_schema_v1
        lib._set_output_format_for_pipeline_tests(any_output_format)
        sym = "test_int_float_promotion"
        rule = "10ns"
        origin = "epoch"
        # This first value is in a separate bucket. The dtype for that bucket is float32
        df1 = pd.DataFrame({"to_resample": np.array(1, dtype=np.float32)}, index=pd.DatetimeIndex([pd.Timestamp(1)]))
        # The next 3 values are in the same bucket, and the dtype is computed as follows:
        # common dtype of uint16 and int8 = int32
        # common dtype of float32 and int32 = int64
        # The TSD will have float32 as the global type for the "to_resample" column it does not contain any values not
        # representable via float32, however, the order of which types appear matters and that bucket will have float64
        # dtype even though in practice all values are representable by float32
        df2 = pd.DataFrame({"to_resample": np.array(2, dtype=np.uint16)}, index=pd.DatetimeIndex([pd.Timestamp(11)]))
        df3 = pd.DataFrame({"to_resample": np.array(3, dtype=np.int8)}, index=pd.DatetimeIndex([pd.Timestamp(12)]))
        df4 = pd.DataFrame({"to_resample": np.array(4, dtype=np.float32)}, index=pd.DatetimeIndex([pd.Timestamp(13)]))
        df_list = [df1, df2, df3, df4]
        for df in df_list:
            lib.append(sym, df)
        agg = {"to_resample_first": ("to_resample", "first")}
        expected_types = {"to_resample_first": np.float32}
        generic_resample_test(
            lib,
            sym,
            rule,
            agg,
            pd.concat(df_list),
            origin=origin,
            closed="left",
            label="left",
            expected_types=expected_types,
        )
