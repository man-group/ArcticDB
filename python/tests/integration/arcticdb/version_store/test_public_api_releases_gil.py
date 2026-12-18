"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import threading
import time

import pandas as pd
import pytest

from arcticdb.util.test import config_context
from arcticdb.version_store.library import Library

DELAY_S = 0.3
DELAY_MS = int(DELAY_S * 1000)


def delayed(name, operation):
    return f"{name}#Delay_{operation}_{DELAY_MS}"


class LongestGilWait:
    """Measures the longest time a background Python thread waited for the GIL inside the `with` block."""

    def __init__(self):
        self.longest = 0.0
        self._stop = threading.Event()
        self._ticker = threading.Thread(target=self._tick)

    def _tick(self):
        last = time.perf_counter()
        while not self._stop.is_set():
            time.sleep(0.001)
            now = time.perf_counter()
            self.longest = max(self.longest, now - last)
            last = now

    def __enter__(self):
        self._ticker.start()
        return self

    def __exit__(self, *exc_info):
        self._stop.set()
        self._ticker.join()


def assert_releases_gil(operation):
    with LongestGilWait() as gil_wait:
        start = time.perf_counter()
        operation()
        elapsed = time.perf_counter() - start
    assert elapsed >= DELAY_S, "the storage delay was not triggered"
    # Holding the GIL across the delayed storage IO stops the ticker for at least DELAY_S, so that is the bound.
    # Any shorter wait is scheduling noise, which has reached 0.16s on a loaded Windows runner.
    assert gil_wait.longest < DELAY_S


@pytest.fixture
def lib(mock_s3_store_with_error_simulation_factory):
    return mock_s3_store_with_error_simulation_factory(column_group_size=1, segment_row_size=1)


def df(start=0):
    return pd.DataFrame({"col": [start, start + 1]}, index=pd.to_datetime([start, start + 1]))


READ = "Read"
LIST = "List"
DELETE = "Delete"


SYMBOL_OPERATIONS = {
    "has_symbol": (READ, None, lambda lib, sym: lib.has_symbol(sym)),
    "read_metadata": (READ, None, lambda lib, sym: lib.read_metadata(sym)),
    "batch_read_metadata": (READ, None, lambda lib, sym: lib.batch_read_metadata([sym])),
    "get_info": (READ, None, lambda lib, sym: lib.get_info(sym)),
    "batch_get_info": (READ, None, lambda lib, sym: lib.batch_get_info([sym])),
    "read_index": (READ, None, lambda lib, sym: lib.read_index(sym)),
    "list_versions_of_symbol": (READ, None, lambda lib, sym: lib.list_versions(sym)),
    "restore_version": (READ, None, lambda lib, sym: lib.restore_version(sym, 0)),
    "batch_restore_version": (READ, None, lambda lib, sym: lib.batch_restore_version([sym], [0])),
    "update_time": (READ, None, lambda lib, sym: lib.update_time(sym)),
    "update_times": (READ, None, lambda lib, sym: lib.update_times([sym])),
    "is_symbol_fragmented": (READ, None, lambda lib, sym: lib.is_symbol_fragmented(sym)),
    "defragment_symbol_data": (READ, "appended", lambda lib, sym: lib.defragment_symbol_data(sym, segment_size=10)),
    "delete_range": (
        READ,
        None,
        lambda lib, sym: lib.delete(sym, date_range=(pd.Timestamp(1), pd.Timestamp(1))),
    ),
    "snapshot": (READ, None, lambda lib, sym: lib.snapshot("snap", metadata={"a": 1})),
    "add_to_snapshot": (READ, "snapshot", lambda lib, sym: lib.add_to_snapshot("snap", [sym])),
    "remove_from_snapshot": (READ, "snapshot", lambda lib, sym: lib.remove_from_snapshot("snap", [sym], [0])),
    "list_symbols": (LIST, None, lambda lib, sym: lib.list_symbols()),
    "list_versions": (LIST, None, lambda lib, sym: lib.list_versions()),
    "compact_symbol_list": (LIST, None, lambda lib, sym: lib.compact_symbol_list()),
    "reload_symbol_list": (LIST, None, lambda lib, sym: lib.version_store.reload_symbol_list()),
    "get_sizes": (LIST, None, lambda lib, sym: Library("lib", lib).admin_tools().get_sizes()),
    "get_sizes_by_symbol": (LIST, None, lambda lib, sym: Library("lib", lib).admin_tools().get_sizes_by_symbol()),
    "get_sizes_for_symbol": (LIST, None, lambda lib, sym: Library("lib", lib).admin_tools().get_sizes_for_symbol(sym)),
    "finalize_staged_data": (READ, "staged", lambda lib, sym: Library("lib", lib).finalize_staged_data(sym)),
    "sort_and_finalize_staged_data": (
        READ,
        "staged",
        lambda lib, sym: Library("lib", lib).sort_and_finalize_staged_data(sym),
    ),
    "get_staged_symbols": (LIST, "staged", lambda lib, sym: Library("lib", lib).get_staged_symbols()),
    "delete_staged_data": (DELETE, "staged", lambda lib, sym: Library("lib", lib).delete_staged_data(sym)),
    "remove_incompletes": (DELETE, "staged", lambda lib, sym: lib.version_store.remove_incompletes({sym}, "")),
}


@pytest.mark.timeout(120)
@pytest.mark.parametrize("name", SYMBOL_OPERATIONS)
def test_storage_operations_release_the_gil(lib, name):
    trigger, setup, operation = SYMBOL_OPERATIONS[name]
    sym = delayed("sym", trigger)
    with config_context("SymbolDataCompact.SegmentCount", 1):
        lib.write(sym, df(0), metadata={"a": 1})
        if setup == "snapshot":
            lib.snapshot("snap", versions={sym: 0})
            lib.write(sym, df(2))
        elif setup == "staged":
            lib.write(sym, df(2), parallel=True)
        elif setup == "appended":
            lib.append(sym, df(2))
        lib.version_store.flush_version_map()
        assert_releases_gil(lambda: operation(lib, sym))


@pytest.mark.timeout(120)
def test_list_snapshots_releases_the_gil(lib):
    lib.write("sym", df(0))
    lib.snapshot(delayed("snap", READ), metadata={"a": 1})
    assert_releases_gil(lambda: lib.list_snapshots())
