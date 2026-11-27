"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from polars.testing import assert_frame_equal as polars_assert_frame_equal
from polars.testing import assert_series_equal as polars_assert_series_equal

from arcticdb import QueryBuilder, concat
from arcticdb.options import (
    OUTPUT_FORMAT_ENV_VAR,
    ArrowOutputStringFormat,
    LibraryOptions,
    OutputFormat,
    resolve_output_format,
)
from arcticdb.util.test import assert_frame_equal, assert_series_equal
from arcticdb.version_store._normalization import ArrowTableNormalizer
from arcticdb.version_store.library import ReadRequest


@pytest.fixture(autouse=True)
def no_output_format_env_var(monkeypatch):
    monkeypatch.delenv(OUTPUT_FORMAT_ENV_VAR, raising=False)


@pytest.fixture
def without_recorded_source_format(monkeypatch):
    """Writes Arrow data as clients that predate `NormalizationMetadata.Arrow.source_format` did."""
    normalize = ArrowTableNormalizer.normalize

    def normalize_without_source_format(self, item, **kwargs):
        record_batches, norm_meta = normalize(self, item, **kwargs)
        norm_meta.arrow.ClearField("source_format")
        return record_batches, norm_meta

    monkeypatch.setattr(ArrowTableNormalizer, "normalize", normalize_without_source_format)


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
    "data, expected_type",
    [
        (pyarrow_table(), pl.DataFrame),
        (pa.chunked_array([[1, 2], [3]]), pa.ChunkedArray),
        (polars_df(), pl.DataFrame),
        (pl.Series("s", [1, 2, 3]), pl.Series),
    ],
)
def test_arrow_written_without_recorded_source_format(
    lmdb_library, without_recorded_source_format, data, expected_type
):
    lmdb_library.write("sym", data)
    assert type(lmdb_library.read("sym").data) is expected_type


@pytest.mark.parametrize(
    "arctic_format, library_format, read_format, expected_type",
    [
        (OutputFormat.UNSPECIFIED, OutputFormat.UNSPECIFIED, OutputFormat.UNSPECIFIED, pl.DataFrame),
        (OutputFormat.PANDAS, None, None, pd.DataFrame),
        (OutputFormat.PANDAS, OutputFormat.UNSPECIFIED, None, pl.DataFrame),
        (OutputFormat.UNSPECIFIED, OutputFormat.PYARROW, None, pa.Table),
        (OutputFormat.UNSPECIFIED, OutputFormat.PYARROW, OutputFormat.UNSPECIFIED, pa.Table),
        (OutputFormat.UNSPECIFIED, OutputFormat.PANDAS, OutputFormat.SAME_AS_WRITE_FORMAT, pl.DataFrame),
        (OutputFormat.UNSPECIFIED, OutputFormat.PANDAS, "same_as_write_format", pl.DataFrame),
    ],
)
def test_unspecified_defers_to_next_level(
    lmdb_storage, lib_name, arctic_format, library_format, read_format, expected_type
):
    lib = lmdb_storage.create_arctic(output_format=arctic_format).create_library(lib_name, output_format=library_format)
    lib.write("sym", polars_df())
    assert type(lib.read("sym", output_format=read_format).data) is expected_type


@pytest.mark.parametrize("env_value, expected_type", [("pyarrow", pa.Table), ("PANDAS", pd.DataFrame)])
def test_env_var_overrides_same_as_write(lmdb_library, monkeypatch, env_value, expected_type):
    lmdb_library.write("sym", polars_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, env_value)
    assert type(lmdb_library.read("sym").data) is expected_type


@pytest.mark.parametrize("env_value", ["UNSPECIFIED", ""])
def test_env_var_without_format_uses_same_as_write(lmdb_library, monkeypatch, env_value):
    lmdb_library.write("sym", polars_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, env_value)
    assert type(lmdb_library.read("sym").data) is pl.DataFrame


def test_explicit_formats_override_env_var(lmdb_storage, lib_name, monkeypatch):
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, "PANDAS")
    lib = lmdb_storage.create_arctic().create_library(lib_name, output_format=OutputFormat.PYARROW)
    lib.write("sym", polars_df())
    assert type(lib.read("sym").data) is pa.Table
    assert type(lib.read("sym", output_format=OutputFormat.SAME_AS_WRITE_FORMAT).data) is pl.DataFrame


def test_invalid_env_var_raises(lmdb_library, monkeypatch):
    lmdb_library.write("sym", pandas_df())
    monkeypatch.setenv(OUTPUT_FORMAT_ENV_VAR, "numpy")
    with pytest.raises(ValueError, match="numpy"):
        lmdb_library.read("sym")


def test_resolve_output_format_never_returns_unspecified():
    assert resolve_output_format() == OutputFormat.SAME_AS_WRITE_FORMAT
    assert resolve_output_format(None, OutputFormat.UNSPECIFIED) == OutputFormat.SAME_AS_WRITE_FORMAT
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


def test_recursively_normalized_leaves_return_each_write_format(lmdb_library_factory):
    lib = lmdb_library_factory(LibraryOptions(recursive_normalizers=True))
    data = {"arrow": pyarrow_table(), "pandas": pandas_df()}
    lib.write("sym", data)
    received = lib.read("sym").data
    for key, written in data.items():
        assert_equal_to_written(written, received[key])


@pytest.mark.parametrize("arrow_string_format_default", [None, ArrowOutputStringFormat.CATEGORICAL])
@pytest.mark.parametrize(
    "appended",
    [
        None,
        pa.table({"c": pa.array(["b", "a"], pa.large_string()).dictionary_encode(), "v": pa.array([2, 3], pa.int64())}),
    ],
    ids=["polars_only", "pyarrow_dictionary_appended"],
)
@pytest.mark.parametrize("dtype", [pl.Categorical, pl.String])
def test_polars_written_matches_explicit_polars_read(lmdb_library, dtype, appended, arrow_string_format_default):
    lmdb_library.write("sym", pl.DataFrame({"c": pl.Series(["a", "b", "a"], dtype=dtype), "v": [1, 2, 3]}))
    if appended is not None:
        lmdb_library.append(
            "sym",
            appended.cast(pa.schema([("c", pa.large_string()), ("v", pa.int64())])) if dtype == pl.String else appended,
        )
    kwargs = {} if arrow_string_format_default is None else {"arrow_string_format_default": arrow_string_format_default}
    default = lmdb_library.read("sym", **kwargs).data
    explicit = lmdb_library.read("sym", output_format=OutputFormat.POLARS, **kwargs).data
    assert type(default) is pl.DataFrame
    assert default.dtypes == explicit.dtypes
    polars_assert_frame_equal(default, explicit)
