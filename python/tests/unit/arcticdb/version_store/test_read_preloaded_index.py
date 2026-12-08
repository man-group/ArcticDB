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
from arcticdb.exceptions import InternalException
from arcticdb.util.test import (
    assert_frame_equal,
    config_context,
    query_stats_operation_count,
)
from arcticdb_ext.version_store import PreloadedIndexQuery


@pytest.mark.parametrize("timeseries", [False, True], ids=["row-index", "time-index"])
@pytest.mark.parametrize("num_rows", [0, 7], ids=["empty", "nonempty"])
def test_read_index_reuses_preloaded_segment(
    in_memory_library_tiny_segment_static_dynamic,
    clear_query_stats,
    timeseries,
    num_rows,
):
    """Return the pinned layout without storage reads or changes to the loaded index."""
    lib = in_memory_library_tiny_segment_static_dynamic

    # Several columns should use multiple small column segments of the library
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

    # Use the existing version-number path as the reference
    expected_layout = lib._nvs.read_index("data", as_of=0)
    expected_data = lib.read("data", as_of=0).data

    # Load version 0's index before measuring storage reads
    info = lib._nvs._get_info(
        "data",
        0,
        include_index_segment=True,
    )
    preloaded = PreloadedIndexQuery(
        info.key,
        info.index_segment,
        info.column_stats_segment,
    )

    # Publish a separate version 1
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
            first = lib._nvs.read_index("data", as_of=preloaded)
            second = lib._nvs.read_index("data", as_of=preloaded)
            stats = qs.get_query_stats()

    # Return version 0's complete layout, not latest's layout
    assert_frame_equal(first, expected_layout)
    assert_frame_equal(second, expected_layout)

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
    result = lib.read("data", as_of=preloaded)
    assert result.version == 0
    assert_frame_equal(result.data, expected_data, check_freq=False)


def test_read_index_rejects_preloaded_index_for_another_symbol(mem_library):
    """Reject an index belonging to a different symbol."""
    lib = mem_library

    # Ensure both symbols exist
    lib.write("first", pd.DataFrame({"a": [1, 2, 3]}))
    lib.write("second", pd.DataFrame({"a": [10, 20]}))

    info = lib._nvs._get_info(
        "first",
        0,
        include_index_segment=True,
    )
    preloaded = PreloadedIndexQuery(
        info.key,
        info.index_segment,
        info.column_stats_segment,
    )

    # Do not return the first symbol's layout for a request for the second
    with pytest.raises(
        InternalException,
        match="read_index: preloaded index belongs to a different symbol",
    ):
        lib._nvs.read_index("second", as_of=preloaded)
