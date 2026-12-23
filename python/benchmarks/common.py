"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import functools
import os
import uuid
from shutil import copytree, ignore_patterns, rmtree

import numpy as np
import pandas as pd
from arcticdb import Arctic

## You can now define SLOW ASV tests
## To run those tests also you have to set following OS variable
## Then you can use this variable along with asv_runner.benchmarks.mark.SkipNotImplemented exception
## (see finalized_staged_data.py)
SLOW_TESTS = os.getenv("ARCTICDB_SLOW_TESTS") == "1"


def generate_pseudo_random_dataframe(n, freq="s", end_timestamp="1/1/2023"):
    """
    Generates a Data Frame with 2 columns (timestamp and value) and N rows
    - timestamp contains timestamps with a given frequency that end at end_timestamp
    - value contains random floats that sum up to approximately N, for easier testing/verifying
    """
    # Generate random values such that their sum is equal to N
    values = np.random.uniform(0, 2, size=n)
    # Generate timestamps
    timestamps = pd.date_range(end=end_timestamp, periods=n, freq=freq)
    # Create dataframe
    df = pd.DataFrame({"value": values})
    df.index = timestamps
    df.index.name = "ts"
    return df


def generate_random_floats_dataframe(num_rows, num_cols):
    """
    Generates a dataframe of random 64 bit floats with num_rows rows and num_cols columns.
    Columns are named "col_n" for n in range(num_cols).
    Row range indexed.
    """
    columns = [f"col_{n}" for n in range(num_cols)]
    rng = np.random.default_rng()
    data = rng.random((num_rows, num_cols), dtype=np.float64)
    return pd.DataFrame(data, columns=columns)


def generate_random_floats_dataframe_with_index(num_rows, num_cols, freq="s", end_timestamp="1/1/2023"):
    timestamps = pd.date_range(end=end_timestamp, periods=num_rows, freq=freq)
    df = generate_random_floats_dataframe(num_rows, num_cols)
    df.index = timestamps
    return df


def generate_benchmark_df(n, freq="min", end_timestamp="1/1/2023"):
    timestamps = pd.date_range(end=end_timestamp, periods=n, freq=freq)
    k = n // 10
    # Based on https://github.com/duckdblabs/db-benchmark/blob/master/_data/groupby-datagen.R#L19
    dt = pd.DataFrame()
    # Indexing an object array of the pool draws the same values as np.random.choice(pool, n), but keeps
    # the python strings pandas stores anyway instead of round tripping them through a fixed width array.
    short_ids = np.asarray([f"id{str(i).zfill(3)}" for i in range(1, k + 1)], dtype=object)
    long_ids = np.asarray([f"id{str(i).zfill(10)}" for i in range(1, n // k + 1)], dtype=object)
    dt["id1"] = short_ids[np.random.randint(0, len(short_ids), n)]
    dt["id2"] = short_ids[np.random.randint(0, len(short_ids), n)]
    dt["id3"] = long_ids[np.random.randint(0, len(long_ids), n)]
    dt["id4"] = np.random.randint(1, k + 1, n, dtype=np.int64)
    dt["id5"] = np.random.randint(1, k + 1, n, dtype=np.int64)
    dt["id6"] = np.random.randint(1, n // k + 1, n, dtype=np.int64)
    dt["v1"] = np.random.randint(1, 6, n, dtype=np.int64)
    dt["v2"] = np.random.randint(1, 16, n, dtype=np.int64)
    dt["v3"] = np.round(np.random.uniform(0, 100, n), 6)

    assert len(timestamps) == len(dt)

    dt.index = timestamps

    return dt


def get_prewritten_lib_name(rows):
    return f"prewritten_{rows}"


def lib_name(*args):
    return "_".join(f"{arg}" for arg in args)


def with_setup(setup_method_name: str):
    """Attach a per-method setup hook bound to the benchmark instance for asv_runner."""

    def decorator(func):
        class _BoundSetupMethod:
            def __get__(self, instance, owner=None):
                if instance is None:
                    return func
                bound = func.__get__(instance, owner)

                def wrapper(*args, **kwargs):
                    return bound(*args, **kwargs)

                functools.update_wrapper(wrapper, func)
                wrapper.setup = getattr(instance, setup_method_name)
                return wrapper

        return _BoundSetupMethod()

    return decorator


def copy_lmdb_dir(src: str, dst: str) -> None:
    """Replace dst with a copy of a closed LMDB directory, skipping lock.mdb.

    Flushes copied data.mdb files so copytree dirty pages do not stall the first
    timed LMDB commit (fdatasync) inside a benchmark.
    """
    rmtree(dst, ignore_errors=True)
    copytree(src, dst, ignore=ignore_patterns("lock.mdb"))
    for root, _, files in os.walk(dst):
        for name in files:
            if name == "data.mdb":
                with open(os.path.join(root, name), "r+b") as mdb_file:
                    os.fsync(mdb_file.fileno())


def cleanup_lmdb_instance(bench) -> None:
    """Release Arctic/Library handles and remove any temporary LMDB working directory."""
    bench.lib = None
    bench.ac = None
    bench._ac = None
    work_dir = getattr(bench, "_lmdb_work_dir", None)
    if work_dir is not None:
        rmtree(work_dir, ignore_errors=True)
        bench._lmdb_work_dir = None


def open_lmdb_copy(bench, template_dir: str, prefix: str, lib_name: str = "test_lib"):
    """Copy a closed LMDB template directory into a unique temp dir and open it on bench."""
    cleanup_lmdb_instance(bench)
    work_dir = os.path.join("tmp", f"{prefix}_{uuid.uuid4().hex}")
    bench._lmdb_work_dir = work_dir
    copy_lmdb_dir(template_dir, work_dir)
    ac = Arctic(f"lmdb://{work_dir}")
    bench.ac = ac
    bench.lib = ac.get_library(lib_name)
    return bench.lib
