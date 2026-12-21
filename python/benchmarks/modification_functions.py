"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import random
import time
from shutil import copytree, rmtree

from arcticdb import Arctic, WritePayload
from arcticdb.util.test import config_context

import pandas as pd
from asv_runner.benchmarks.mark import SkipNotImplemented

from benchmarks.common import *
from benchmarks.common import generate_random_floats_dataframe_with_index
from arcticdb.util.logger import get_logger

from benchmarks.environment_setup import Storage, create_libraries_across_storages, is_storage_enabled


def get_time_at_fraction_of_df(fraction, rows):
    end_time = pd.Timestamp("1/1/2023")
    time_delta = pd.tseries.offsets.DateOffset(seconds=round(rows * (fraction - 1)))
    return end_time + time_delta


def _sym_name(rows, cols):
    return f"sym_{rows}_{cols}"


_MODIFICATION_DF_CACHE = {"shape": None, "dfs": {}}


def _get_modification_dfs(rows, cols, compact_data):
    shape = (rows, cols)
    if _MODIFICATION_DF_CACHE["shape"] != shape:
        _MODIFICATION_DF_CACHE["shape"] = shape
        _MODIFICATION_DF_CACHE["dfs"] = {}
    dfs = _MODIFICATION_DF_CACHE["dfs"]

    # These dfs will never be used when compact_data is True
    specs = []
    if not compact_data:
        specs.extend(
            [
                ("update_single", 1, 0.5),
                ("update_half", rows // 2, 0.75),
                ("update_outside_date_range", rows, 1.5),
            ]
        )
    specs.append(("append_single", 1, 1.1))
    for key, num_rows, fraction in specs:
        if key not in dfs:
            dfs[key] = generate_random_floats_dataframe_with_index(
                num_rows, cols, end_timestamp=get_time_at_fraction_of_df(fraction, rows)
            )
    if "append_large" not in dfs:
        df_append_large = generate_random_floats_dataframe_with_index(rows, cols)
        df_append_large.index = pd.date_range(start="1/2/2023", periods=rows, freq="ms")
        dfs["append_large"] = df_append_large
    return dfs


class ModificationFunctions:
    number = 1  # We do a single run between setup and teardown so we always start in the same state
    warmup_time = 0
    timeout = 600

    rows_and_cols = [(1_000_000, 2), (10_000_000, 2), (5_000, 30_000)]
    storages = [Storage.LMDB, Storage.AMAZON]
    compact_data = [False, True]
    param_names = ["rows_and_cols", "storage", "compact_data"]

    params = [rows_and_cols, storages, compact_data]

    def __init__(self):
        self.logger = get_logger()
        self.lib = None
        self.sym = None

    def setup_cache(self):
        start = time.time()
        libs_for_storage = self._setup_cache()
        self.logger.info(f"SETUP_CACHE TIME: {time.time() - start}")
        return libs_for_storage

    def _setup_cache(self):
        lib_for_storage = create_libraries_across_storages(ModificationFunctions.storages)
        enabled_libs = [lib for lib in lib_for_storage.values() if lib is not None]
        if not enabled_libs:
            return lib_for_storage

        for rows, cols in ModificationFunctions.rows_and_cols:
            df = generate_random_floats_dataframe_with_index(num_rows=rows, num_cols=cols, end_timestamp="1/1/2023")
            sym = _sym_name(rows, cols)
            for lib in enabled_libs:
                lib.write(sym, df)

        return lib_for_storage

    def setup(self, libs_for_storage, rows_and_cols, storage, compact_data):
        if not is_storage_enabled(storage):
            raise SkipNotImplemented
        self.lib = libs_for_storage[storage]
        if self.lib is None:
            raise SkipNotImplemented

        rows, cols = rows_and_cols

        self.sym = _sym_name(rows, cols)
        assert self.lib.has_symbol(self.sym)
        self.lib._nvs.restore_version(self.sym, 0)
        assert self.lib.get_description(self.sym).row_count == rows

        dfs = _get_modification_dfs(rows, cols, compact_data)
        if not compact_data:
            self.df_update_single = dfs["update_single"]
            self.df_update_half = dfs["update_half"]
            self.df_update_outside_date_range = dfs["update_outside_date_range"]
        self.df_append_single = dfs["append_single"]
        self.df_append_large = dfs["append_large"]

    def time_update_single(self, libs_for_storage, rows_and_cols, storage, compact_data):
        if compact_data:
            raise SkipNotImplemented
        self.lib.update(self.sym, self.df_update_single)

    def time_update_half(self, libs_for_storage, rows_and_cols, storage, compact_data):
        if compact_data:
            raise SkipNotImplemented
        self.lib.update(self.sym, self.df_update_half)

    def time_update_outside_date_range(self, libs_for_storage, rows_and_cols, storage, compact_data):
        if compact_data:
            raise SkipNotImplemented
        self.lib.update(self.sym, self.df_update_outside_date_range, upsert=True)

    def time_append_single(self, libs_for_storage, rows_and_cols, storage, compact_data):
        self.lib.append(self.sym, self.df_append_single, compact_data=compact_data)

    def time_append_large(self, libs_for_storage, rows_and_cols, storage, compact_data):
        self.lib.append(self.sym, self.df_append_large, compact_data=compact_data)


class Deletion:
    number = 1  # We do a single run between setup and teardown because we can't delete a symbol twice
    warmup_time = 0
    timeout = 600

    rows_and_cols = [(1_000_000, 2), (10_000_000, 2), (5_000, 30_000)]
    storages = [Storage.AMAZON, Storage.LMDB]
    params = [rows_and_cols, storages]
    param_names = ["rows_and_cols", "storage"]

    def setup_cache(self):
        lib_for_storage = create_libraries_across_storages(Deletion.storages)
        return lib_for_storage

    def setup(self, lib_for_storage, rows_and_cols, storage):
        lib = lib_for_storage[storage]
        if lib is None:
            raise SkipNotImplemented
        self.lib = lib
        self.lib._nvs.version_store.clear()

        rows, cols = rows_and_cols
        df = generate_random_floats_dataframe_with_index(num_rows=rows, num_cols=cols)
        self.lib.write("sym", df)

    def time_delete(self, *args):
        assert self.lib.has_symbol("sym")
        self.lib.delete("sym")


class DeleteOverTimeModificationFunctions:
    ARCTIC_DIR = "modification_functions_delete"
    CONNECTION_STRING = f"lmdb://{ARCTIC_DIR}"

    def setup(self):
        self.ac = Arctic(self.CONNECTION_STRING)
        self.ac.delete_library("test_lib")
        self.lib = self.ac.create_library("test_lib")

    def teardown(self):
        self.ac.delete_library("test_lib")
        del self.ac
        rmtree(self.ARCTIC_DIR, ignore_errors=True)

    def time_delete_over_time(self):
        sym = f"sym_{random.randint(0, 1_000_000)}"
        with config_context("VersionMap.ReloadInterval", 0):
            for i in range(100):
                self.lib.write(sym, pd.DataFrame({"a": [1]}))
                self.lib.delete(sym)


class DeleteMultipleVersions:
    number = 1  # need to prepare the symbol in setup so can only run a single time per setup
    warmup_time = 0

    ARCTIC_DIR = "modification_functions_delete_versions"
    CONNECTION_STRING = f"lmdb://{ARCTIC_DIR}"

    def setup(self):
        self.ac = Arctic(self.CONNECTION_STRING)
        self.ac.delete_library("test_lib")
        self.lib = self.ac.create_library("test_lib")
        self.sym = f"sym_{random.randint(0, 1_000_000)}"

        for i in range(100):
            self.lib.write(self.sym, pd.DataFrame({"a": [0]}), prune_previous_versions=False)

    def teardown(self):
        self.ac.delete_library("test_lib")
        del self.ac
        rmtree(self.ARCTIC_DIR, ignore_errors=True)

    def time_delete_multiple_versions(self):
        self.lib.delete(self.sym, list(range(99)))


class DeleteBatchSymbols:
    """Benchmark batch deletion of multiple symbols."""

    number = 1
    warmup_time = 0
    timeout = 600

    num_symbols_list = [10, 100]
    storages = [Storage.LMDB, Storage.AMAZON]
    params = [num_symbols_list, storages]
    param_names = ["num_symbols", "storage"]

    ARCTIC_DIR = "bench_delete_batch_symbols"

    def setup(self, num_symbols, storage):
        if not is_storage_enabled(storage):
            raise SkipNotImplemented

        if storage == Storage.LMDB:
            self.ac = Arctic(f"lmdb://{self.ARCTIC_DIR}")
        elif storage == Storage.AMAZON:
            from arcticdb.storage_fixtures.s3 import real_s3_from_environment_variables

            factory = real_s3_from_environment_variables(shared_path=True, validate=True, log=True)
            self.ac = factory.create_fixture().create_arctic()

        self.ac.delete_library("test_lib")
        self.lib = self.ac.create_library("test_lib")

        df = pd.DataFrame({"col": range(1000)})
        self.syms = [f"sym_{i}" for i in range(num_symbols)]
        for sym in self.syms:
            self.lib.write(sym, df)

    def teardown(self, *args):
        if hasattr(self, "ac"):
            self.ac.delete_library("test_lib")
            del self.ac
        if os.path.exists(self.ARCTIC_DIR):
            rmtree(self.ARCTIC_DIR, ignore_errors=True)

    def time_delete_batch_symbols(self, *args):
        self.lib.delete_batch(self.syms)


class DeleteBatchVersions:
    """Benchmark batch deletion of specific versions across multiple symbols."""

    number = 1
    warmup_time = 0
    timeout = 600

    num_symbols_list = [10, 100]
    versions_per_symbol = 10
    storages = [Storage.LMDB, Storage.AMAZON]
    params = [num_symbols_list, storages]
    param_names = ["num_symbols", "storage"]

    ARCTIC_DIR = "bench_delete_batch_versions"

    def setup(self, num_symbols, storage):
        if not is_storage_enabled(storage):
            raise SkipNotImplemented

        if storage == Storage.LMDB:
            self.ac = Arctic(f"lmdb://{self.ARCTIC_DIR}")
        elif storage == Storage.AMAZON:
            from arcticdb.storage_fixtures.s3 import real_s3_from_environment_variables

            factory = real_s3_from_environment_variables(shared_path=True, validate=True, log=True)
            self.ac = factory.create_fixture().create_arctic()

        self.ac.delete_library("test_lib")
        self.lib = self.ac.create_library("test_lib")

        df = pd.DataFrame({"col": range(1000)})
        self.syms = [f"sym_{i}" for i in range(num_symbols)]
        for sym in self.syms:
            for _ in range(self.versions_per_symbol):
                self.lib.write(sym, df, prune_previous_versions=False)

        from arcticdb.version_store.library import DeleteRequest

        # Prepare delete requests to delete all but the latest version for each symbol
        self.delete_requests = [DeleteRequest(sym, list(range(self.versions_per_symbol - 1))) for sym in self.syms]

    def teardown(self, *args):
        if hasattr(self, "ac"):
            self.ac.delete_library("test_lib")
            del self.ac
        if os.path.exists(self.ARCTIC_DIR):
            rmtree(self.ARCTIC_DIR, ignore_errors=True)

    def time_delete_batch_versions(self, *args):
        self.lib.delete_batch(self.delete_requests)


class DeleteSymbolWithSnapshots:
    """Benchmark deleting a single symbol in a library where every version is pinned by snapshots."""

    number = 1  # the deleted symbol is gone after one run, so setup restores it and re-pins snapshots
    warmup_time = 0
    timeout = 600

    NUM_SYMBOLS = 5_000
    NUM_SNAPSHOTS = 20
    # Hold `VersionMap.ReloadInterval` (ns) during population/restore so snapshot updates
    # do not re-read version refs after the 2s default expires on S3.
    _POPULATION_VERSION_CACHE_NS = 24 * 60 * 60 * 1_000_000_000

    storages = [Storage.LMDB, Storage.AMAZON]
    params = [storages]
    param_names = ["storage"]

    def setup_cache(self):
        lib_for_storage = create_libraries_across_storages(DeleteSymbolWithSnapshots.storages)
        enabled_libs = [
            lib_for_storage[storage]
            for storage in self.storages
            if is_storage_enabled(storage) and lib_for_storage[storage] is not None
        ]
        if not enabled_libs:
            return lib_for_storage

        df = pd.DataFrame({"a": [1]})
        writes = [WritePayload(f"sym_{i}", df) for i in range(self.NUM_SYMBOLS)]
        with config_context("VersionMap.ReloadInterval", self._POPULATION_VERSION_CACHE_NS):
            for lib in enabled_libs:
                lib.write_batch(writes)
                for i in range(self.NUM_SNAPSHOTS):
                    lib.snapshot(f"snap_{i}")
        return lib_for_storage

    def setup(self, lib_for_storage, storage):
        if not is_storage_enabled(storage):
            raise SkipNotImplemented
        lib = lib_for_storage[storage]
        if lib is None:
            raise SkipNotImplemented
        self.lib = lib
        if not self.lib.has_symbol("sym_0"):
            with config_context("VersionMap.ReloadInterval", self._POPULATION_VERSION_CACHE_NS):
                res = self.lib.write("sym_0", pd.DataFrame({"a": [1]}))
                for i in range(self.NUM_SNAPSHOTS):
                    self.lib._nvs.add_to_snapshot(f"snap_{i}", ["sym_0"], [res.version])

    def time_delete(self, *args):
        self.lib.delete("sym_0")

    def peakmem_delete(self, *args):
        self.lib.delete("sym_0")
