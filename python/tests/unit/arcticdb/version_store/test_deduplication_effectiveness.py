"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import numpy as np
import pandas as pd
import pytest

SEGMENT_SIZE = 10


def gen_series(size: int) -> pd.Series:
    return pd.Series(np.arange(size), index=pd.date_range("2020-01-01", periods=size, name="date"), name="data")


def gen_df(rows, columns: int, date_index: bool = True) -> pd.DataFrame:
    index = pd.date_range("2020-01-01", periods=rows, name="date") if date_index else None
    return pd.DataFrame(
        {f"column_{i}": np.arange(rows) for i in range(columns)},
        index=index,
    )


def check_symbol_results(results, expected):
    assert len(results) == len(expected)
    for i, (x, y) in enumerate(zip(results, expected)):
        assert x == pytest.approx(y), f"Position {i} differs"


def test_basic(in_memory_store_factory):

    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)
    df1 = gen_series(SEGMENT_SIZE)
    df2 = gen_series(2 * SEGMENT_SIZE)
    symbol_name: str = "symbol"

    lib.write(symbol_name, df1)
    lib.write(symbol_name, df2)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (1, 1 / 2)]
    check_symbol_results(result[0], expected)

    df3 = gen_series(3 * SEGMENT_SIZE)
    lib.write(symbol_name, df3)
    lib.delete_version(symbol_name, 1)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (2, 1 / 3)]
    check_symbol_results(result[0], expected)

    lib.delete_version(symbol_name, 0)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(2, 0)]
    check_symbol_results(result[0], expected)


def test_deleted_versions_in_snapshots(in_memory_store_factory):
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)
    df1 = gen_series(SEGMENT_SIZE)
    df2 = gen_series(2 * SEGMENT_SIZE)
    df3 = gen_series(3 * SEGMENT_SIZE)
    symbol_name: str = "symbol"

    lib.write(symbol_name, df1)
    lib.snapshot("snapshot")
    lib.write(symbol_name, df2)
    lib.snapshot("snapshot2")
    lib.write(symbol_name, df3)
    # This will be kept alive by the snapshot
    lib.delete_version(symbol_name, 0)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (1, 0.5), (2, 2 / 3)]
    check_symbol_results(result[0], expected)

    lib.delete_version(symbol_name, 1)
    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (1, 0.5), (2, 2 / 3)]
    check_symbol_results(result[0], expected)


def test_snapshot_deduplication(in_memory_store_factory):
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True, snapshot_dedup=True)
    df1 = gen_series(SEGMENT_SIZE)
    df2 = gen_series(2 * SEGMENT_SIZE)
    df3 = gen_series(3 * SEGMENT_SIZE)
    symbol_name: str = "symbol"

    lib.write(symbol_name, df1)
    lib.snapshot("snapshot")
    lib.delete_version(symbol_name, 0)
    lib.write(symbol_name, df2)
    lib.snapshot("snapshot2")
    lib.delete_version(symbol_name, 1)
    lib.write(symbol_name, df3)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (1, 0.5), (2, 2 / 3)]
    check_symbol_results(result[0], expected)


def test_irregular_size(in_memory_store_factory):
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)
    df = gen_series(2 * SEGMENT_SIZE)
    lib.write("sym", df.iloc[3:10])  # 7 rows
    lib.append("sym", df.iloc[10:])  # 17 rows (7 of which shared with previous)
    # 20 rows (10 rows are shared, the latter 10 so we test shared segment not being in the beginning
    lib.write("sym", df)
    result = lib.library_tool().batch_dedup_ratios(["sym"])
    expected = [(0, 0.0), (1, 7 / 17), (2, 1 / 2)]
    check_symbol_results(result[0], expected)


@pytest.mark.parametrize("date_index,expected_ratio", [[True, 10 / 20 * 8 / 11], [False, 10 / 20 * 5 / 7]])
def test_column_sliced_dedupe(in_memory_store_factory, date_index: bool, expected_ratio):
    """
    For date_index=True, the index is stored in every column slice. Each column slice has width 3.
    Expected ratio is: 1 / 2 row-wise * (3 + 3 + 2) / (3 + 3 + 3 + 2) column-wise
                       1 / 2 * 8 / 11

    For date_index=False, each column slice has width 2.
    Expected ratio is: 1 / 2 row-wise * (2 + 2 + 1) / (2 + 2 + 2 + 1) column-wise
                       1 / 2 * 5 / 7
    """
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, column_group_size=2, de_duplication=True)
    df_with_7_columns = gen_df(20, 7, date_index)
    df_with_third_col_different = df_with_7_columns.assign(column_2=np.zeros(len(df_with_7_columns)))
    lib.write("sym", df_with_7_columns.iloc[:10])
    lib.write("sym", df_with_third_col_different.iloc[:20])

    result = lib.library_tool().batch_dedup_ratios(["sym"])
    expected = [(0, 0.0), (1, expected_ratio)]
    check_symbol_results(result[0], expected)


def test_batch_operation(in_memory_store_factory):
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)

    lib.write("symbol1", gen_series(SEGMENT_SIZE))
    lib.snapshot("snapshot")
    lib.write("symbol2", gen_series(2 * SEGMENT_SIZE))
    lib.snapshot("snapshot2")
    lib.write("symbol1", gen_series(3 * SEGMENT_SIZE))
    lib.write("symbol2", gen_series(4 * SEGMENT_SIZE))
    # This will be kept alive by the snapshot
    lib.delete_version("symbol1", 0)

    result = lib.library_tool().batch_dedup_ratios(["symbol1", "symbol2"])
    expected1 = [(0, 0.0), (1, 1 / 3)]
    expected2 = [(0, 0.0), (1, 1 / 2)]
    check_symbol_results(result[0], expected1)
    check_symbol_results(result[1], expected2)


def test_empty_writes(in_memory_store_factory):
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)

    lib.write("symbol", gen_series(0))
    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    check_symbol_results(result[0], [(0, 0.0)])


def test_recursive_normalizers(in_memory_store_factory):
    # Unit test covers corner case where de-duplication can lead to multi keys pointing at
    # index keys whose data key entries have more than one unique StreamId. Can't rely on the
    # StreamId inherited from the version key.
    lib = in_memory_store_factory(segment_row_size=SEGMENT_SIZE, de_duplication=True)
    df1 = gen_series(SEGMENT_SIZE)
    df2 = gen_series(2 * SEGMENT_SIZE)
    df3 = gen_series(3 * SEGMENT_SIZE)

    lib.write("symbol", {"x": df1, "y": df2}, recursive_normalizers=True)
    # VERY SURPRISINGLY the first two segments of df3 are deduplicated from version 0 of the "symbol__y" stream.
    lib.write("symbol", {"x": df3, "y": df2}, recursive_normalizers=True)

    result = lib.library_tool().batch_dedup_ratios(["symbol"])
    expected = [(0, 0.0), (1, 4 / 5)]
    check_symbol_results(result[0], expected)
