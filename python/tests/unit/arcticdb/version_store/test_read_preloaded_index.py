"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License,
use of this software will be governed by the Apache License, version 2.0.
"""

import numpy as np
import pandas as pd
import pytest

import arcticdb.toolbox.query_stats as qs
from arcticdb.util.test import (
    assert_frame_equal,
    config_context,
    query_stats_operation_count,
)
from arcticdb.exceptions import SchemaException


def _layout_as_tuples(layout):
    return [(s.row_range.start, s.row_range.end, s.col_range.start, s.col_range.end) for s in layout]


@pytest.mark.parametrize("timeseries", [False, True], ids=["row-index", "time-index"])
@pytest.mark.parametrize("num_rows", [0, 7], ids=["empty", "nonempty"])
def test_preloaded_index_layout(
    in_memory_library_tiny_segment_static_dynamic,
    clear_query_stats,
    timeseries,
    num_rows,
):
    """Return the pinned layout without storage reads or changes to the index."""
    lib = in_memory_library_tiny_segment_static_dynamic

    original = pd.DataFrame(
        {
            "a": np.arange(num_rows, dtype=np.int64),
            "b": np.arange(num_rows, dtype=np.int64) + 10,
            "c": np.arange(num_rows, dtype=np.int64) + 20,
        }
    )

    if timeseries:
        original.index = pd.date_range(
            "2020-01-01",
            periods=num_rows,
            name="ts",
        )

    lib.write("data", original)

    expected_layout = lib._nvs.read_index("data", as_of=0)

    expected_records = [
        tuple(int(value) for value in row)
        for row in expected_layout[["start_row", "end_row", "start_col", "end_col"]].itertuples(index=False, name=None)
    ]

    expected_data = lib.read("data", as_of=0).data

    lazy_df = lib.read("data", as_of=0, lazy=True)
    lazy_df._collect_schema()
    preloaded = lazy_df.read_request.as_of

    newer = pd.DataFrame(
        {
            "a": np.arange(11, dtype=np.int64),
            "b": np.arange(11, dtype=np.int64) + 100,
            "c": np.arange(11, dtype=np.int64) + 200,
        }
    )
    if timeseries:
        newer.index = pd.date_range(
            "2021-01-01",
            periods=11,
            name="ts",
        )

    lib.write("data", newer)

    # Disable the version-map refresh delay so its cache cannot hide
    # an accidental version lookup
    with config_context("VersionMap.ReloadInterval", 0):
        qs.reset_stats()
        with qs.query_stats():
            # Both calls must leave the loaded index reusable
            first = _layout_as_tuples(preloaded.get_layout())
            second = _layout_as_tuples(preloaded.get_layout())
            stats = qs.get_query_stats()

    # Return version 0's complete layout, not latest's layout
    assert first == expected_records
    assert second == expected_records

    # Conversion should use memory only
    for key_type in (
        "VERSION_REF",
        "VERSION",
        "TABLE_INDEX",
        "TABLE_DATA",
        "COLUMN_STATS",
    ):
        assert query_stats_operation_count(stats, "Memory_GetObject", key_type) == 0

    # Layout conversion must leave the loaded index usable for data reads
    result = lazy_df.collect()
    assert result.version == 0
    assert_frame_equal(result.data, expected_data, check_freq=False)


def test_preloaded_index_no_shared_memory_with_layout(mem_library):
    """Changing a returned list must not change the cached layout."""
    lib = mem_library
    lib.write("data", pd.DataFrame({"a": [1, 2, 3]}))

    lazy_df = lib.read("data", as_of=0, lazy=True)
    lazy_df._collect_schema()
    preloaded = lazy_df.read_request.as_of

    expected = _layout_as_tuples(preloaded.get_layout())
    assert expected

    returned = preloaded.get_layout()
    returned.clear()

    assert _layout_as_tuples(preloaded.get_layout()) == expected


def test_preloaded_index_layout_recursive_normalizers(mem_library):
    lib = mem_library
    df = pd.DataFrame({"a": [1, 2, 3]})
    lib.write("data", {"a": df, "b": df}, recursive_normalizers=True)

    lazy_df = lib.read("data", lazy=True)
    with pytest.raises(SchemaException):
        lazy_df._collect_schema()
    with pytest.raises(SchemaException):
        lazy_df.read_request.as_of.get_layout()
