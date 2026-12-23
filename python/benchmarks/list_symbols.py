"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import shutil
import tempfile

from asv_runner.benchmarks.mark import SkipNotImplemented

from .environment_setup import Storage, create_libraries_across_storages, is_storage_enabled
from benchmarks.common import *
from arcticdb import Arctic
from arcticdb.util.logger import get_logger

from arcticdb.version_store.library import WritePayload


class ListSymbolsWithoutCache:
    """Measure how long symbol list operations take before the symbol list cache is compacted."""

    rounds = 1
    number = 1  # run only once within a setup-teardown
    timeout = 600
    warmup_time = 0

    storages = [Storage.LMDB, Storage.AMAZON]
    num_symbols = [100, 1000]

    params = [num_symbols, storages]
    param_names = ["num_symbols", "storage"]

    def __init__(self):
        self.logger = get_logger()
        self._ac = None
        self._run_dir = None
        self.lib = None
        self.test_counter = (
            None  # used to ensure each test runs once within a setup-teardown cycle, so that the cache is uncompacted
        )

    def setup_cache(self):
        lmdb_templates = {}
        if is_storage_enabled(Storage.LMDB):
            base_dir = os.path.abspath("list_symbols_templates")
            shutil.rmtree(base_dir, ignore_errors=True)
            os.makedirs(base_dir, exist_ok=True)
            simple_df = pd.DataFrame({"a": [1]})
            for n in self.num_symbols:
                tmpl_dir = os.path.join(base_dir, f"n_{n}")
                lib_name = f"syms_{n}"
                ac = Arctic(f"lmdb://{tmpl_dir}")
                lib = ac.create_library(lib_name)
                lib.write_batch([WritePayload(f"{i}", simple_df) for i in range(n)])
                del lib, ac
                lmdb_templates[n] = (tmpl_dir, lib_name)

        other_storages = [s for s in self.storages if s != Storage.LMDB]
        lib_for_storage = create_libraries_across_storages(other_storages)
        return {"libs": lib_for_storage, "lmdb_templates": lmdb_templates}

    def teardown(self, *args):
        if self._run_dir is not None:
            self.lib = None
            self._ac = None
            shutil.rmtree(self._run_dir, ignore_errors=True)
            self._run_dir = None
        elif self.lib is not None:
            self.lib._nvs.version_store.clear()
            self.lib = None

    def setup(self, cache, num_symbols, storage):
        self.test_counter = 1
        if storage == Storage.LMDB:
            tmpl_info = cache["lmdb_templates"].get(num_symbols)
            if tmpl_info is None:
                raise SkipNotImplemented
            tmpl_dir, lib_name = tmpl_info
            self._run_dir = tempfile.mkdtemp(prefix="list_syms_")
            db_dir = os.path.join(self._run_dir, "db")
            shutil.copytree(tmpl_dir, db_dir)
            self._ac = Arctic(f"lmdb://{db_dir}")
            self.lib = self._ac.get_library(lib_name)
            return

        self.lib = cache["libs"].get(storage)
        if self.lib is None:
            raise SkipNotImplemented

        simple_df = pd.DataFrame({"a": [1]})
        write_payloads = [WritePayload(f"{i}", simple_df) for i in range(num_symbols)]
        self.lib.write_batch(write_payloads)

    def time_list_symbols(self, *args):
        self._check_test_counter()
        self.lib.list_symbols()

    def peakmem_list_symbols(self, *args):
        self._check_test_counter()
        self.lib.list_symbols()

    def time_has_symbol(self, *args):
        self._check_test_counter()
        for i in range(50, 150):
            self.lib.has_symbol(f"{i}")

    def _check_test_counter(self):
        assert self.test_counter == 1
        self.test_counter += 1
