"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import sys

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from polars.testing import assert_frame_equal as polars_assert_frame_equal
from polars.testing import assert_series_equal as polars_assert_series_equal

from arcticdb import QueryBuilder, concat
import arcticdb.options
import arcticdb.version_store._store
from arcticdb import Arctic
from arcticdb.options import (
    OUTPUT_FORMAT_ENV_VAR,
    ArrowOutputStringFormat,
    LibraryOptions,
    OutputFormat,
    resolve_output_format,
)
from arcticdb.util.test import assert_frame_equal, assert_series_equal
from arcticdb.version_store._string_dtype import _use_pyarrow_strings_in_pandas
from arcticdb.version_store.library import ReadRequest


@pytest.fixture(autouse=True)
def no_output_format_env_var(monkeypatch):
    monkeypatch.delenv(OUTPUT_FORMAT_ENV_VAR, raising=False)


def pandas_df():
    return pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]}, index=pd.date_range("2025-01-01", periods=3))


def pyarrow_table():
    return pa.table({"a": pa.array([1, 2, 3], pa.int64()), "b": pa.array(["x", "y", "z"], pa.large_string())})


def polars_df():
    return pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})


def assert_equal_to_written(written, received):
    assert type(received) is type(written)
    if isinstance(written, pd.DataFrame):
        assert_frame_equal(written, received)
    elif isinstance(written, pd.Series):
        assert_series_equal(written, received)
    elif isinstance(written, pl.DataFrame):
        polars_assert_frame_equal(written, received)
    elif isinstance(written, pl.Series):
        polars_assert_series_equal(written, received)
    elif isinstance(written, np.ndarray):
        np.testing.assert_array_equal(written, received)
    else:
        assert received.equals(written)


@pytest.mark.parametrize(
    "data",
    [
        pandas_df(),
        pd.Series([1, 2, 3], name="s"),
        np.arange(5),
        pyarrow_table(),
        pa.chunked_array([[1, 2], [3]]),
        polars_df(),
        pl.Series("s", [1, 2, 3]),
    ],
    ids=["pd.DataFrame", "pd.Series", "np.ndarray", "pa.Table", "pa.ChunkedArray", "pl.DataFrame", "pl.Series"],
)
def test_default_read_returns_write_format(lmdb_library, data):
    lmdb_library.write("sym", data)
    assert_equal_to_written(data, lmdb_library.read("sym").data)


def test_record_batch_is_returned_as_table(lmdb_library):
    table = pyarrow_table()
    lmdb_library.write("sym", table.to_batches()[0])
    assert_equal_to_written(table, lmdb_library.read("sym").data)


@pytest.mark.parametrize(
    "arctic_format, library_format, read_format, expected_type",
    [
        (OutputFormat.UNSPECIFIED, OutputFormat.UNSPECIFIED, OutputFormat.UNSPECIFIED, pl.DataFrame),
        (OutputFormat.PANDAS, None, None, pd.DataFrame),
        (OutputFormat.PANDAS, OutputFormat.UNSPECIFIED, None, pd.DataFrame),
        (OutputFormat.UNSPECIFIED, OutputFormat.PYARROW, None, pa.Table),
        (OutputFormat.UNSPECIFIED, OutputFormat.PYARROW, OutputFormat.UNSPECIFIED, pa.Table),
        (OutputFormat.UNSPECIFIED, OutputFormat.PANDAS, OutputFormat.AUTO, pl.DataFrame),
        (OutputFormat.UNSPECIFIED, OutputFormat.PANDAS, "auto", pl.DataFrame),
    ],
)
def test_unspecified_defers_to_next_level(
    lmdb_storage, lib_name, arctic_format, library_format, read_format, expected_type
):
    lib = lmdb_storage.create_arctic(output_format=arctic_format).create_library(lib_name, output_format=library_format)
    lib.write("sym", polars_df())
    assert type(lib.read("sym", output_format=read_format).data) is expected_type


@pytest.mark.parametrize("env_value, expected_type", [("pyarrow", pa.Table), ("PANDAS", pd.DataFrame)])
def test_env_var_overrides_auto(lmdb_library, monkeypatch, env_value, expected_type):
    lmdb_library.write("sym", polars_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, env_value)
    assert type(lmdb_library.read("sym").data) is expected_type


@pytest.mark.parametrize("env_value", ["UNSPECIFIED", ""])
def test_env_var_without_format_uses_auto(lmdb_library, monkeypatch, env_value):
    lmdb_library.write("sym", polars_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, env_value)
    assert type(lmdb_library.read("sym").data) is pl.DataFrame


def test_explicit_formats_override_env_var(lmdb_storage, lib_name, monkeypatch):
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, "PANDAS")
    lib = lmdb_storage.create_arctic().create_library(lib_name, output_format=OutputFormat.PYARROW)
    lib.write("sym", polars_df())
    assert type(lib.read("sym").data) is pa.Table
    assert type(lib.read("sym", output_format=OutputFormat.AUTO).data) is pl.DataFrame


def test_invalid_env_var_raises(lmdb_library, monkeypatch):
    lmdb_library.write("sym", pandas_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, "numpy")
    with pytest.raises(ValueError, match="numpy"):
        lmdb_library.read("sym")


@pytest.mark.parametrize("where", ["read", "arctic", "create_library"])
def test_invalid_output_format_raises(lmdb_storage, lib_name, where):
    with pytest.raises(ValueError, match="numpy"):
        if where == "arctic":
            Arctic(lmdb_storage.arctic_uri, output_format="numpy")
        elif where == "create_library":
            lmdb_storage.create_arctic().create_library(lib_name, output_format="numpy")
        else:
            lib = lmdb_storage.create_arctic().create_library(lib_name)
            lib.write("sym", pandas_df())
            lib.read("sym", output_format="numpy")


def test_output_format_str_is_its_value():
    assert str(OutputFormat.PYARROW) == "PYARROW"
    assert f"{OutputFormat.AUTO}" == "AUTO"


def test_auto_without_pyarrow_reads_as_pandas(lmdb_library, monkeypatch):
    lmdb_library.write("sym", pandas_df())
    monkeypatch.setattr(arcticdb.options, "_PYARROW_AVAILABLE", False)
    assert resolve_output_format() == OutputFormat.PANDAS
    assert_frame_equal(pandas_df(), lmdb_library.read("sym").data)


def test_auto_without_polars_returns_polars_data_as_pyarrow(lmdb_library, monkeypatch):
    lmdb_library.write("sym", polars_df())
    monkeypatch.setattr(arcticdb.version_store._store, "_POLARS_AVAILABLE", False)
    assert lmdb_library.read("sym").data.equals(polars_df().to_arrow())


def test_auto_small_string_request_is_large_for_polars_data(lmdb_library):
    lmdb_library.write("polars", polars_df())
    lmdb_library.write("pyarrow", pa.table({"b": pa.array(["x", "y"], pa.large_string())}))
    polars_result, pyarrow_result = (
        lmdb_library.read(sym, arrow_string_format_default=ArrowOutputStringFormat.SMALL_STRING).data
        for sym in ["polars", "pyarrow"]
    )
    assert polars_result.schema["b"] == pl.String
    assert pyarrow_result.schema.field("b").type == pa.string()


def test_auto_small_string_request_is_large_for_streamed_pandas_data(lmdb_library):
    lmdb_library.write("sym", pandas_df())
    slices = list(
        lmdb_library.read_streaming_experimental(
            "sym", arrow_string_format_default=ArrowOutputStringFormat.SMALL_STRING
        )
    )
    assert slices and all(row_slice.schema["b"] == pl.String for row_slice in slices)


def test_resolve_output_format_never_returns_unspecified():
    assert resolve_output_format() == OutputFormat.AUTO
    assert resolve_output_format(None, OutputFormat.UNSPECIFIED) == OutputFormat.AUTO
    assert resolve_output_format("unspecified", "Polars") == OutputFormat.POLARS


def test_read_batch_returns_each_write_format(lmdb_library):
    data = {"pandas": pandas_df(), "pyarrow": pyarrow_table(), "polars": polars_df()}
    for sym, value in data.items():
        lmdb_library.write(sym, value)
    results = lmdb_library.read_batch(list(data))
    for (sym, written), result in zip(data.items(), results):
        assert result.symbol == sym
        assert_equal_to_written(written, result.data)


def test_read_batch_with_queries_returns_each_write_format(lmdb_library):
    lmdb_library.write("pandas", pandas_df())
    lmdb_library.write("polars", polars_df())
    q = QueryBuilder()
    q = q[q["a"] > 1]
    results = lmdb_library.read_batch([ReadRequest("pandas", query_builder=q), ReadRequest("polars", query_builder=q)])
    assert_frame_equal(pandas_df().iloc[1:], results[0].data)
    polars_assert_frame_equal(polars_df().filter(pl.col("a") > 1), results[1].data)


@pytest.mark.parametrize("method", ["head", "tail"])
def test_head_and_tail(lmdb_library, method):
    lmdb_library.write("sym", polars_df())
    assert type(getattr(lmdb_library, method)("sym", 2).data) is pl.DataFrame


def test_lazy_read(lmdb_library):
    lmdb_library.write("sym", pyarrow_table())
    lazy_df = lmdb_library.read("sym", lazy=True)
    lazy_df = lazy_df[lazy_df["a"] > 1]
    assert type(lazy_df.collect().data) is pa.Table


@pytest.mark.parametrize("output_format", [None, OutputFormat.AUTO])
@pytest.mark.parametrize(
    "data, expected_type",
    [(pyarrow_table(), pa.Table), (polars_df(), pl.DataFrame), (pandas_df(), pl.DataFrame)],
    ids=["pa.Table", "pl.DataFrame", "pd.DataFrame"],
)
def test_streaming_read(lmdb_library, data, expected_type, output_format):
    lmdb_library.write("sym", data)
    slices = list(lmdb_library.read_streaming_experimental("sym", output_format=output_format))
    assert slices and all(type(row_slice) is expected_type for row_slice in slices)


def test_concat_polars_and_pyarrow_takes_first_symbol_source_format(lmdb_library):
    lmdb_library.write("polars", polars_df())
    lmdb_library.write("pyarrow", pyarrow_table())
    result = concat(lmdb_library.read_batch(["polars", "pyarrow"], lazy=True)).collect().data
    assert type(result) is pl.DataFrame


@pytest.mark.parametrize(
    "first, second, expected_type",
    [
        (pd.DataFrame({"a": [1, 2]}), pa.table({"a": pa.array([3, 4], pa.int64())}), pa.Table),
        (pd.DataFrame({"a": [1, 2]}), pl.DataFrame({"a": [3, 4]}), pl.DataFrame),
        (pa.table({"a": pa.array([1, 2], pa.int64())}), pd.DataFrame({"a": [3, 4]}), pa.Table),
        (pa.table({"a": pa.array([1, 2], pa.int64())}), pl.DataFrame({"a": [3, 4]}), pa.Table),
        (pl.DataFrame({"a": [1, 2]}), pa.table({"a": pa.array([3, 4], pa.int64())}), pl.DataFrame),
    ],
    ids=["pandas-pyarrow", "pandas-polars", "pyarrow-pandas", "pyarrow-polars", "polars-pyarrow"],
)
def test_append_keeps_first_recorded_source_format(lmdb_library, first, second, expected_type):
    lmdb_library.write("sym", first)
    lmdb_library.append("sym", second)
    assert type(lmdb_library.read("sym").data) is expected_type


def test_arrow_string_format_applies_to_arrow_written_data(lmdb_library):
    lmdb_library.write("arrow", pyarrow_table())
    lmdb_library.write("pandas", pandas_df())
    arrow_result = lmdb_library.read("arrow", arrow_string_format_default=ArrowOutputStringFormat.CATEGORICAL).data
    assert arrow_result.schema.field("b").type == pa.dictionary(pa.int32(), pa.large_string())
    pandas_result = lmdb_library.read("pandas", arrow_string_format_default=ArrowOutputStringFormat.CATEGORICAL).data
    assert_frame_equal(pandas_df(), pandas_result)


def test_small_strings_written_by_pyarrow_are_preserved(lmdb_library):
    table = pa.table({"b": pa.array(["x", "y"], pa.string())})
    lmdb_library.write("sym", table)
    assert lmdb_library.read("sym").data.schema.field("b").type == pa.string()


def test_pickled_data_is_returned_as_written(lmdb_library):
    data = {"a": [1, 2, 3]}
    lmdb_library.write_pickle("sym", data)
    assert lmdb_library.read("sym").data == data


@pytest.mark.parametrize("data, expected_type", [(polars_df(), pl.DataFrame), (pyarrow_table(), pa.Table)])
def test_groupby_returns_write_format(lmdb_library, data, expected_type):
    lmdb_library.write("sym", data)
    q = QueryBuilder().groupby("b").agg({"a": "sum"})
    assert type(lmdb_library.read("sym", query_builder=q).data) is expected_type
    assert type(lmdb_library.read_batch(["sym"], query_builder=q)[0].data) is expected_type


@pytest.mark.skipif(_use_pyarrow_strings_in_pandas(), reason="NaN references only exist in object-dtype strings")
@pytest.mark.parametrize("batch", [False, True])
def test_recursively_normalized_arrow_first_counts_pandas_nan_references(lmdb_library_factory, batch):
    lib = lmdb_library_factory(LibraryOptions(recursive_normalizers=True))
    strings = pd.DataFrame({"s": pd.Series(["x", np.nan, "y", np.nan, np.nan, np.nan], dtype=object)})
    lib.write("sym", {"a": pa.table({"x": [1, 2]}), "b": strings})
    received = lib.read_batch(["sym"])[0].data if batch else lib.read("sym").data
    assert_frame_equal(strings, received["b"])
    values = received["b"]["s"].to_numpy()
    nan = values[1]
    nan_cells = sum(value is nan for value in values)
    # Every cell holds a reference to the shared NaN object, plus the local variable and getrefcount's argument
    assert sys.getrefcount(nan) >= nan_cells + 2


def test_recursively_normalized_leaves_return_each_write_format(lmdb_library_factory):
    lib = lmdb_library_factory(LibraryOptions(recursive_normalizers=True))
    data = {"arrow": pyarrow_table(), "pandas": pandas_df()}
    lib.write("sym", data)
    received = lib.read("sym").data
    for key, written in data.items():
        assert_equal_to_written(written, received[key])


@pytest.mark.parametrize("string_format", [None, ArrowOutputStringFormat.CATEGORICAL])
@pytest.mark.parametrize(
    "data",
    [
        pl.DataFrame({"c": pl.Series(["a", "b", "a"], dtype=pl.Categorical), "v": [1, 2, 3]}),
        pl.DataFrame({"c": ["a", "b", "a"], "v": [1, 2, 3]}),
    ],
    ids=["categorical", "string"],
)
def test_polars_written_data_matches_explicit_polars_read(lmdb_library, data, string_format):
    lmdb_library.write("sym", data)
    kwargs = {} if string_format is None else {"arrow_string_format_default": string_format}
    received = lmdb_library.read("sym", **kwargs).data
    expected = lmdb_library.read("sym", output_format=OutputFormat.POLARS, **kwargs).data
    assert type(received) is pl.DataFrame
    assert received.dtypes == expected.dtypes
    polars_assert_frame_equal(expected, received)
