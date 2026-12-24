"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
will be governed by the Apache License, version 2.0.
"""

import pandas as pd

import arcticdb.toolbox.query_stats as qs
from arcticdb.util.test import assert_frame_equal, config_context_multi, query_stats_operation_count


def _df(version_idx: int) -> pd.DataFrame:
    return pd.DataFrame({"v": [version_idx]}, index=pd.Index([0]))


def test_compact_library_lists_version_refs_and_reads_only_merged_chunks(in_memory_version_store, clear_query_stats):
    lib = in_memory_version_store
    sym = "sym"
    cfg = {
        "VersionMap.ChunkMinimalRows": 2,
        "VersionMap.ChunkExponentialLevels": 2,
        "VersionMap.MaxVersionBlocks": 2,
        "VersionMap.ReloadInterval": 0,
    }

    with config_context_multi(cfg):
        for v in range(30):
            lib.write(sym, _df(v))
        lib.version_store.compact_library(4)

        # Already compacted: lists VERSION_REF (never VERSION) and reads only ref, head, and parent.
        with qs.query_stats():
            lib.version_store.compact_library(4)
        stats = qs.get_query_stats()
        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION_REF") == 1
        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION") == 0
        assert query_stats_operation_count(stats, "Memory_GetObject", "VERSION_REF") == 1
        assert query_stats_operation_count(stats, "Memory_GetObject", "VERSION") == 2
        assert query_stats_operation_count(stats, "Memory_PutObject", "VERSION") == 0
        assert query_stats_operation_count(stats, "Memory_DeleteObject", "VERSION") == 0

        # Add 2 versions so one piece (2 rows) moves into chunks without touching older top chunks.
        qs.reset_stats()
        for v in range(30, 32):
            lib.write(sym, _df(v))
        with qs.query_stats():
            lib.version_store.compact_library(4)
        stats = qs.get_query_stats()
        version_reads = query_stats_operation_count(stats, "Memory_GetObject", "VERSION")
        version_deletes = query_stats_operation_count(stats, "Memory_DeleteObject", "VERSION")
        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION_REF") == 1
        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION") == 0
        assert query_stats_operation_count(stats, "Memory_GetObject", "VERSION_REF") == 1
        assert version_reads == 2 + version_deletes

        # Recent as_of reads fewer VERSION keys than an oldest as_of read.
        qs.reset_stats()
        with qs.query_stats():
            recent = lib.read(sym, as_of=29)
        recent_version_reads = query_stats_operation_count(qs.get_query_stats(), "Memory_GetObject", "VERSION")

        qs.reset_stats()
        with qs.query_stats():
            oldest = lib.read(sym, as_of=0)
        oldest_version_reads = query_stats_operation_count(qs.get_query_stats(), "Memory_GetObject", "VERSION")

        assert_frame_equal(recent.data, _df(29))
        assert_frame_equal(oldest.data, _df(0))
        assert recent_version_reads < oldest_version_reads


def test_compact_version_map_reads_only_uncompacted_and_merged_keys(in_memory_version_store, clear_query_stats):
    lib = in_memory_version_store
    sym = "growing"
    cfg = {
        "VersionMap.ChunkMinimalRows": 2,
        "VersionMap.ChunkExponentialLevels": 3,
        "VersionMap.MaxVersionBlocks": 1,
        "VersionMap.ReloadInterval": 0,
    }

    with config_context_multi(cfg):
        for v in range(40):
            lib.write(sym, _df(v))
            if v % 4 != 3:
                continue
            qs.reset_stats()
            with qs.query_stats():
                lib.version_store._compact_version_map(sym)
            stats = qs.get_query_stats()
            version_reads = query_stats_operation_count(stats, "Memory_GetObject", "VERSION")
            version_deletes = query_stats_operation_count(stats, "Memory_DeleteObject", "VERSION")
            assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION") == 0
            assert query_stats_operation_count(stats, "Memory_GetObject", "VERSION_REF") == 1
            # Reads exactly head, parent, and each key replaced by compaction (never any kept chunk).
            assert version_reads == 2 + version_deletes

        for v in range(0, 40, 5):
            assert_frame_equal(lib.read(sym, as_of=v).data, _df(v))


def test_compact_library_handles_legacy_large_batch_size(in_memory_version_store, clear_query_stats):
    lib = in_memory_version_store
    cfg = {
        "VersionMap.ChunkMinimalRows": 2,
        "VersionMap.ChunkExponentialLevels": 2,
        "VersionMap.MaxVersionBlocks": 4,
        "VersionMap.ReloadInterval": 0,
    }

    with config_context_multi(cfg):
        for v in range(12):
            lib.write("hot", _df(v))
        for v in range(3):
            lib.write("cold", _df(v))

        with qs.query_stats():
            lib.version_store.compact_library(1_000_000)
        stats = qs.get_query_stats()

        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION_REF") == 1
        assert query_stats_operation_count(stats, "Memory_ListObjects", "VERSION") == 0
        # hot deletes 10 uncompacted keys; cold stays below MaxVersionBlocks=4 and deletes 0.
        assert query_stats_operation_count(stats, "Memory_DeleteObject", "VERSION") == 10

        assert_frame_equal(lib.read("hot", as_of=0).data, _df(0))
        assert_frame_equal(lib.read("hot", as_of=11).data, _df(11))
        assert_frame_equal(lib.read("cold", as_of=0).data, _df(0))
        assert_frame_equal(lib.read("cold", as_of=2).data, _df(2))
