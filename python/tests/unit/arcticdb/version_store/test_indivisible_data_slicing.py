"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import numpy as np
import pytest

from arcticdb.util.test import config_context


@pytest.mark.parametrize("arr", [np.arange(100_000), np.arange(500).reshape((250, 2)), np.arange(0)])
@pytest.mark.parametrize("config", [None, 0, 10, 256, 1_000])
def test_ndarray_slicing(in_memory_version_store_tiny_segment, arr, config):
    lib = in_memory_version_store_tiny_segment
    sym = "test_ndarray_slicing"
    if config is None:
        lib.write(sym, arr)
    else:
        with config_context("VersionStore.IndivisibleObjectMaxDataKeys", config):
            lib.write(sym, arr)
    # 256 is the default as defined in slicing.cpp::indivisible_object_rows_per_segment
    expected_row_slices = min(config or 256, (arr.size + 1) // 2)
    assert len(lib.read_index(sym)) == expected_row_slices
    assert np.array_equal(lib.read(sym).data, arr)
    if config is None:
        lib.append(sym, arr)
    else:
        with config_context("VersionStore.IndivisibleObjectMaxDataKeys", config):
            lib.append(sym, arr)
    expected_row_slices *= 2
    assert len(lib.read_index(sym)) == expected_row_slices
    assert np.array_equal(lib.read(sym).data, np.concatenate([arr, arr]))


def test_ndarray_slicing_large(in_memory_version_store_tiny_segment):
    with config_context("VersionStore.IndivisibleObjectMaxDataKeys", 3):
        lib = in_memory_version_store_tiny_segment
        sym = "test_ndarray_slicing_large"
        arr = np.arange(1_000_000)
        lib.write(sym, arr)
        assert len(lib.read_index(sym)) == 3
        assert np.array_equal(lib.read(sym).data, arr)
        lib.append(sym, arr)
        assert len(lib.read_index(sym)) == 6
        assert np.array_equal(lib.read(sym).data, np.concatenate([arr, arr]))


@pytest.mark.parametrize("obj", [100_000 * "a", 500 * "b", ""])
@pytest.mark.parametrize("config", [None, 10, 256, 1_000])
def test_msgpacked_object_slicing(in_memory_version_store_tiny_segment, obj, config):
    lib = in_memory_version_store_tiny_segment
    sym = "test_msgpacked_object_slicing"
    if config is None:
        lib.write(sym, obj)
        # Default as defined in slicing.cpp::indivisible_object_rows_per_segment
        config = 256
    else:
        with config_context("VersionStore.IndivisibleObjectMaxDataKeys", config):
            lib.write(sym, obj)
    assert lib.is_symbol_pickled(sym)
    assert len(lib.read_index(sym)) <= config
    assert lib.read(sym).data == obj


def compact_data_and_check_explain_plan(lib, sym):
    version_before = lib.read(sym).version
    compact_data_info = lib.compact_data_explain_plan(sym)
    assert compact_data_info.will_do_work
    assert lib.compact_data(sym).version == compact_data_info.version_id_after
    index = lib.read_index(sym)
    assert compact_data_info.num_row_slices_after == len(index)
    assert compact_data_info.row_slices_after == [0] + index["end_row"].tolist()
    # Second compaction should be a no-op, and the explain plan should agree
    compact_data_info = lib.compact_data_explain_plan(sym)
    assert not compact_data_info.will_do_work
    assert compact_data_info.row_slices_before == compact_data_info.row_slices_after
    assert lib.compact_data(sym).version == version_before + 1


def test_ndarray_slicing_compact_data(in_memory_version_store_tiny_segment):
    lib = in_memory_version_store_tiny_segment
    sym = "test_ndarray_slicing_compact_data"
    # This will get sliced normally on each call, but result in fragmented data
    arr = np.arange(512)
    num_appends = 10
    for _ in range(num_appends):
        lib.append(sym, arr)
    assert len(lib.read_index(sym)) == num_appends * 256
    compact_data_and_check_explain_plan(lib, sym)
    assert np.array_equal(lib.read(sym).data, np.concatenate(num_appends * [arr]))
    # This invariant will not always hold exactly due to the +-33% nature of compaction
    assert len(lib.read_index(sym)) == 256


def test_msgpacked_object_compact_data(in_memory_version_store):
    lib = in_memory_version_store
    sym = "test_msgpacked_object_compact_data"
    data = list(range(10_000_000))
    # Simulate data written prior to indivisible objects being sliced differently (Monday 13654366019)
    with config_context("VersionStore.IndivisibleObjectMaxDataKeys", 1_000_000_000):
        lib.write(sym, data)
    # This isn't very precise, but empirically observed 63 data keys in practice
    assert len(lib.read_index(sym)) > 30
    with config_context("VersionStore.IndivisibleObjectMaxDataKeys", 2):
        compact_data_and_check_explain_plan(lib, sym)
    assert len(lib.read_index(sym)) == 2
    assert lib.read(sym).data == data
