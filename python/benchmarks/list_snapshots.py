"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import concurrent.futures
import itertools
import multiprocessing
import os
import shutil
import sys

import pandas as pd
from arcticdb import Arctic, WritePayload
from arcticdb.util.test import config_context

from arcticdb.util.test_utils import CachedDFGenerator
from asv_runner.benchmarks.mark import SkipNotImplemented
from benchmarks.common import *
from arcticdb.util.logger import get_logger

from benchmarks.environment_setup import Storage, create_arctic, is_storage_enabled

# `VersionMap.ReloadInterval` (ns): how long the version map's cache is honoured.
# Hold it for the duration of setup_cache population so snapshot creation does not
# re-read version refs after the 2s default expires on S3.
_POPULATION_VERSION_CACHE_NS = 24 * 60 * 60 * 1_000_000_000


def get_metadata(n_entries: int):
    return {f"{i}": [i, sys.maxsize - i] for i in range(n_entries)}


def get_lib_name(num_syms: int, num_snaps: int, metadata_size: str):
    return f"n_syms-{num_syms}__n_snaps-{num_snaps}__md_size-{metadata_size}"


class Snapshots:
    rounds = 1
    repeat = 3
    storages = [Storage.LMDB, Storage.AMAZON]
    num_symbols = [1, 1_000]
    num_snapshots = [1, 1_000]
    metadata_entries = [0, 10_000]
    load_metadata = [True, False]
    timeout = 3_000

    params = [storages, num_symbols, num_snapshots, metadata_entries, load_metadata]
    param_names = ["storage", "num_symbols", "num_snapshots", "metadata_entries", "load_metadata"]

    def __init__(self):
        self.logger = get_logger()
        self._cached_lib_key = None
        self._cached_lib = None

    def _populate_library(self, lib, lib_name, n_syms, n_snaps, metadata, write_symbols=True):
        print(f"lib_name={lib_name}, lib={lib}", file=sys.stderr)
        if lib is None:
            return
        if write_symbols:
            simple_df = pd.DataFrame({"a": [1]})
            writes = [WritePayload(f"sym_{i}", simple_df) for i in range(n_syms)]
            lib.write_batch(writes)

        for i in range(n_snaps):
            lib.snapshot(f"snap_{i}", metadata=metadata)

    def _copy_lmdb_symbol_templates(self, storage_libs, library_names, write_parameters):
        src_for_n_syms = {}
        simple_df = pd.DataFrame({"a": [1]})
        libs_to_copy = []
        for lib_name, (n_syms, _, _) in zip(library_names, write_parameters, strict=True):
            if n_syms not in src_for_n_syms:
                writes = [WritePayload(f"sym_{i}", simple_df) for i in range(n_syms)]
                storage_libs[lib_name].write_batch(writes)
                src_for_n_syms[n_syms] = lib_name
            else:
                libs_to_copy.append((src_for_n_syms[n_syms], lib_name))
        return libs_to_copy

    def _copy_lmdb_dirs(self, uri, libs_to_copy):
        lmdb_root = uri.removeprefix("lmdb://").split("?", 1)[0]
        for src_name, dst_name in libs_to_copy:
            src_dir = os.path.join(lmdb_root, src_name)
            dst_dir = os.path.join(lmdb_root, dst_name)
            for filename in os.listdir(src_dir):
                if filename == "lock.mdb":
                    continue
                shutil.copy2(os.path.join(src_dir, filename), os.path.join(dst_dir, filename))

    def _prepare_lmdb_libs(self, uri, library_names, write_parameters):
        ac = Arctic(uri)
        storage_libs = {}
        for lib_name in library_names:
            ac.delete_library(lib_name)
            storage_libs[lib_name] = ac.create_library(lib_name)
        libs_to_copy = self._copy_lmdb_symbol_templates(storage_libs, library_names, write_parameters)
        if libs_to_copy:
            storage_libs.clear()
            del ac
            self._copy_lmdb_dirs(uri, libs_to_copy)
            ac = Arctic(uri)
            storage_libs = {lib_name: ac.get_library(lib_name) for lib_name in library_names}
        return ac, storage_libs

    def _create_storage_libs(self, storage, library_names, write_parameters):
        ac = create_arctic(storage)
        if ac is None:
            return None, None, None
        uri = ac.get_uri()
        if storage == Storage.LMDB:
            del ac
            ac, storage_libs = self._prepare_lmdb_libs(uri, library_names, write_parameters)
            return ac, uri, storage_libs
        storage_libs = {}
        for lib_name in library_names:
            ac.delete_library(lib_name)
            storage_libs[lib_name] = ac.create_library(lib_name)
        return ac, uri, storage_libs

    def setup_cache(self):
        write_parameters = list(itertools.product(self.num_symbols, self.num_snapshots, self.metadata_entries))
        assert write_parameters
        uri_for_storage = {}
        library_names = [
            get_lib_name(num_syms=n_syms, num_snaps=n_snaps, metadata_size=md_size)
            for n_syms, n_snaps, md_size in write_parameters
        ]
        metadata_by_size = {md_size: get_metadata(md_size) for md_size in set(self.metadata_entries)}

        with config_context("VersionMap.ReloadInterval", _POPULATION_VERSION_CACHE_NS):
            for storage in self.storages:
                ac, uri, storage_libs = self._create_storage_libs(storage, library_names, write_parameters)
                if ac is None:
                    continue
                uri_for_storage[storage] = uri
                is_lmdb = storage == Storage.LMDB

                tasks = [
                    (
                        storage_libs[lib_name],
                        lib_name,
                        n_syms,
                        n_snaps,
                        metadata_by_size[md_size],
                        not is_lmdb,
                    )
                    for lib_name, (n_syms, n_snaps, md_size) in zip(library_names, write_parameters, strict=True)
                ]
                if len(tasks) <= 1:
                    for task in tasks:
                        self._populate_library(*task)
                else:
                    max_workers = min(len(tasks), 4) if is_lmdb else len(tasks)
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                        futures = [executor.submit(self._populate_library, *task) for task in tasks]
                        for future in futures:
                            future.result()

        return uri_for_storage

    def setup(self, uri_for_storage, storage, num_symbols, num_snapshots, metadata_entries, load_metadata):
        if not is_storage_enabled(storage):
            raise SkipNotImplemented
        uri = uri_for_storage.get(storage)
        if uri is None:
            raise SkipNotImplemented
        lib_name = get_lib_name(num_symbols, num_snapshots, metadata_entries)
        key = (storage, lib_name)
        if self._cached_lib_key != key:
            self._cached_lib = Arctic(uri)[lib_name]
            self._cached_lib_key = key
        self.lib = self._cached_lib

    def time_list_snapshots(
        self, uri_for_storage, storage, num_symbols, num_snapshots, metadata_entries, load_metadata
    ):
        res = self.lib.list_snapshots(load_metadata=load_metadata)
        assert len(res) == num_snapshots, f"Expected {num_snapshots} snapshots but were {len(res)}"

    def peakmem_list_snapshots(
        self, uri_for_storage, storage, num_symbols, num_snapshots, metadata_entries, load_metadata
    ):
        res = self.lib.list_snapshots(load_metadata=load_metadata)
        assert len(res) == num_snapshots, f"Expected {num_snapshots} snapshots but were {len(res)}"
