"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import concurrent.futures
import itertools
import random
from arcticdb import Arctic, WritePayload
from arcticdb.util.test import config_context
from asv_runner.benchmarks.mark import SkipNotImplemented, skip_for_params

from benchmarks.common import *
from arcticdb.util.logger import get_logger
from benchmarks.environment_setup import Storage, create_arctic, is_storage_enabled

# `VersionMap.ReloadInterval` (ns): how long the version map's cache is honoured.
# Hold it for the duration of setup_cache population so snapshot creation does not
# re-read version refs after the 2s default expires on S3.
_POPULATION_VERSION_CACHE_NS = 24 * 60 * 60 * 1_000_000_000


class ListVersions:
    number = 2
    rounds = 1
    repeat = 3
    timeout = 500
    warmup_time = 0.1

    param_names = [
        "storage",
        "num_symbols",
        "num_versions",
        "num_snapshots",
        "symbol",
        "snapshot",
        "latest_only",
        "skip_snapshots",
    ]
    params = [
        [Storage.LMDB, Storage.AMAZON],
        [10, 100],
        [1, 10],
        [0, 100],
        [None, "0_sym"],
        [None, "0_snap"],
        [True, False],
        [True, False],
    ]
    _SKIP_PARAMS = [
        combo
        for combo in itertools.product(*params)
        if (combo[4] and combo[1] != 10) or (combo[5] and combo[3] == 0) or (combo[6] and combo[5])
    ]

    def __init__(self):
        self.logger = get_logger()
        self._cached_lib_key = None
        self._cached_lib = None

    def check_if_skipped_parameter(
        self, storage, num_symbols, num_versions, num_snapshots, symbol, snapshot, latest_only, skip_snapshots
    ):
        """At the time of writing there are two choices for each parameter. This is 128 parameterizations in total if
        we do not skip any.

        This function skips less interesting combinations, so that the benchmark executes faster."""
        if not is_storage_enabled(storage):
            raise SkipNotImplemented

        if symbol and num_symbols != 10:
            # Cost is independent of the number of symbols when symbol is specified
            raise SkipNotImplemented

        if snapshot and num_snapshots == 0:
            raise SkipNotImplemented

        if latest_only and snapshot:
            # snapshot has no effect when latest_only is specified
            raise SkipNotImplemented

    def _lib_name(self, num_symbols, num_versions, num_snapshots):
        return f"{num_symbols}_num_symbols_{num_versions}_num_versions_{num_snapshots}_num_snapshots"

    def _sym_name(self, sym_idx):
        return f"{sym_idx}_sym"

    def _snap_name(self, snap_idx):
        return f"{snap_idx}_snap"

    def _populate_library(self, lib, syms, versions, snapshots):
        write_payloads = [WritePayload(self._sym_name(sym), 0) for sym in range(syms)]
        for _ in range(versions):
            lib.write_pickle_batch(write_payloads)

        for snapshot in range(snapshots):
            lib.snapshot(
                self._snap_name(snapshot),
                versions={self._sym_name(sym): random.randint(0, versions - 1) for sym in range(syms)},
            )

    def setup_cache(self):
        storages = self.params[0]
        num_symbols = self.params[1]
        num_versions = self.params[2]
        num_snapshots = self.params[3]

        uri_for_storage = {}
        combos = list(itertools.product(num_symbols, num_versions, num_snapshots))
        library_names = [self._lib_name(syms, versions, snaps) for syms, versions, snaps in combos]

        with config_context("VersionMap.ReloadInterval", _POPULATION_VERSION_CACHE_NS):
            for storage in storages:
                ac = create_arctic(storage)
                if ac is None:
                    continue
                libraries = []
                for lib_name in library_names:
                    ac.delete_library(lib_name)
                    libraries.append(ac.create_library(lib_name))
                uri_for_storage[storage] = ac.get_uri()

                tasks = [(lib, s, v, sn) for lib, (s, v, sn) in zip(libraries, combos, strict=True)]
                if storage == Storage.LMDB or len(tasks) <= 1:
                    for lib, syms, versions, snapshots in tasks:
                        self._populate_library(lib, syms, versions, snapshots)
                else:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=len(tasks)) as executor:
                        futures = [
                            executor.submit(self._populate_library, lib, syms, versions, snapshots)
                            for lib, syms, versions, snapshots in tasks
                        ]
                        for future in futures:
                            future.result()

        return uri_for_storage

    def teardown(self, *args):
        pass

    def setup(
        self,
        uri_for_storage,
        storage,
        num_symbols,
        num_versions,
        num_snapshots,
        symbol,
        snapshot,
        latest_only,
        skip_snapshots,
    ):
        self.check_if_skipped_parameter(
            storage, num_symbols, num_versions, num_snapshots, symbol, snapshot, latest_only, skip_snapshots
        )
        uri = uri_for_storage.get(storage)
        if uri is None:
            raise SkipNotImplemented
        lib_name = self._lib_name(num_symbols, num_versions, num_snapshots)
        key = (storage, lib_name)
        if self._cached_lib_key != key:
            self._cached_lib = Arctic(uri)[lib_name]
            self._cached_lib_key = key
        self.lib = self._cached_lib

    @skip_for_params(_SKIP_PARAMS)
    def time_list_versions(
        self,
        uri_for_storage,
        storage,
        num_symbols,
        num_versions,
        num_snapshots,
        symbol,
        snapshot,
        latest_only,
        skip_snapshots,
    ):
        assert self.lib.list_versions(
            symbol=symbol, snapshot=snapshot, latest_only=latest_only, skip_snapshots=skip_snapshots
        )

    @skip_for_params(_SKIP_PARAMS)
    def peakmem_list_versions(
        self,
        uri_for_storage,
        storage,
        num_symbols,
        num_versions,
        num_snapshots,
        symbol,
        snapshot,
        latest_only,
        skip_snapshots,
    ):
        assert self.lib.list_versions(
            symbol=symbol, snapshot=snapshot, latest_only=latest_only, skip_snapshots=skip_snapshots
        )
