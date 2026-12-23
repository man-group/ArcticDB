"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import functools
import itertools
import random
import time
import numpy as np
import pandas as pd

from arcticdb import Arctic, OutputFormat, ArrowOutputStringFormat
from arcticdb.options import LibraryOptions
from arcticdb.dependencies import pyarrow as pa
from arcticdb.util.logger import get_logger
from arcticdb.util.test import random_strings_of_length
from asv_runner.benchmarks.mark import SkipNotImplemented, skip_for_params


def _with_setup(setup_name):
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
                wrapper.setup = getattr(instance, setup_name)
                return wrapper

        return _BoundSetupMethod()

    return decorator


def _teardown_non_prewritten_libs(bench):
    ac = getattr(bench, "ac", None)
    if ac is None:
        return
    for lib in ac.list_libraries():
        if "prewritten" in lib:
            continue
        ac.delete_library(lib)
    del bench.ac


def _setup_cached_fixture(bench, key, factory):
    bench.fresh_lib = bench.get_fresh_lib()
    if bench._cached_fixture_key != key:
        bench._cached_fixture = factory()
        bench._cached_fixture_key = key
    return bench._cached_fixture


class ArrowNumeric:
    timeout = 600
    connection_string = "lmdb://arrow_numeric"
    lib_name_prewritten = "arrow_numeric_prewritten"
    lib_name_fresh = "arrow_numeric_fresh"
    params = ([1_000_000, 10_000_000], [None, "middle"])
    param_names = ["rows", "date_range"]
    _SKIP_WRITE_PARAMS = [(r, d) for r, d in itertools.product(*params) if d is not None]

    def symbol_name(self, num_rows: int):
        return f"numeric_{num_rows}_rows"

    def __init__(self):
        self.logger = get_logger()
        self._cached_fixture_key = None
        self._cached_fixture = None

    def setup_cache(self):
        start = time.time()
        self._setup_cache()
        self.logger.info(f"SETUP_CACHE TIME: {time.time() - start}")

    def _setup_cache(self):
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        num_rows, date_ranges = self.params
        num_cols = 9  # 10 including the index column
        self.ac.delete_library(self.lib_name_prewritten)
        self.ac.create_library(self.lib_name_prewritten)
        lib = self.ac.get_library(self.lib_name_prewritten)
        for rows in num_rows:
            df = pd.DataFrame(
                {f"col{idx}": np.arange(idx * rows, (idx + 1) * rows, dtype=np.int64) for idx in range(num_cols)},
                index=pd.date_range("1970-01-01", freq="ns", periods=rows),
            )
            lib.write(self.symbol_name(rows), df)

    def teardown(self, rows, date_range):
        _teardown_non_prewritten_libs(self)

    def setup(self, rows, date_range):
        np.random.seed(42)
        random.seed(42)
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)

    def _setup_read(self, rows, date_range):
        self.lib = self.ac.get_library(self.lib_name_prewritten)
        if date_range is None:
            self.date_range = None
        else:
            # Create a date range that excludes the first and last 10 rows of the data only
            self.date_range = (pd.Timestamp(10), pd.Timestamp(rows - 10))

    def _generate_table(self, rows):
        num_cols = 9
        index = pd.date_range("1970-01-01", freq="ns", periods=rows)
        names = ["ts"] + [f"col{idx}" for idx in range(num_cols)]
        return pa.Table.from_arrays(
            [index] + [np.arange(idx * rows, (idx + 1) * rows, dtype=np.int64) for idx in range(num_cols)],
            names=names,
        )

    def _setup_write(self, rows, date_range):
        self.table = _setup_cached_fixture(self, rows, lambda: self._generate_table(rows))

    def get_fresh_lib(self):
        self.ac.delete_library(self.lib_name_fresh)
        return self.ac.create_library(self.lib_name_fresh)

    @_with_setup("_setup_write")
    @skip_for_params(_SKIP_WRITE_PARAMS)
    def time_write(self, rows, date_range):
        self.fresh_lib.write(f"sym_{rows}", self.table, index_column=True)

    @_with_setup("_setup_write")
    @skip_for_params(_SKIP_WRITE_PARAMS)
    def peakmem_write(self, rows, date_range):
        self.fresh_lib.write(f"sym_{rows}", self.table, index_column=True)

    @_with_setup("_setup_read")
    def time_read(self, rows, date_range):
        self.lib.read(self.symbol_name(rows), date_range=self.date_range)

    @_with_setup("_setup_read")
    def peakmem_read(self, rows, date_range):
        self.lib.read(self.symbol_name(rows), date_range=self.date_range)


class ArrowSparseNumeric:
    timeout = 600
    connection_string = "lmdb://arrow_sparse_numeric"
    lib_name_prewritten = "arrow_sparse_numeric_prewritten"
    lib_name_fresh = "arrow_sparse_numeric_fresh"
    type_promotion_suffix = "_with_type_promotion"
    num_cols = 9
    params = ([1_000_000, 10_000_000], [0.1, 0.5, 0.9])
    param_names = ["rows", "sparsity"]

    def __init__(self):
        self._cached_fixture_key = None
        self._cached_fixture = None

    def symbol_name(self, num_rows: int, sparsity: float, suffix=""):
        return f"sparse_{num_rows}_{sparsity}{suffix}"

    def _generate_table(self, num_rows, sparsity, pa_type=pa.int64()):
        rng = np.random.default_rng(42)
        mask = rng.random(num_rows) < sparsity
        columns = {}
        for i in range(self.num_cols):
            vals = np.arange(i * num_rows, (i + 1) * num_rows, dtype=np.int64)
            columns[f"col{i}"] = pa.array(vals, type=pa_type, mask=mask)
        return pa.table(columns)

    def setup_cache(self):
        ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        num_rows_list, sparsity_list = self.params
        ac.delete_library(self.lib_name_prewritten)
        lib = ac.create_library(self.lib_name_prewritten, library_options=LibraryOptions(dynamic_schema=True))
        for rows in num_rows_list:
            for sparsity in sparsity_list:
                lib.write(self.symbol_name(rows, sparsity), self._generate_table(rows, sparsity))
                lib.write(
                    self.symbol_name(rows, sparsity, self.type_promotion_suffix),
                    self._generate_table(rows // 2, sparsity, pa.int32()),
                )
                lib.append(
                    self.symbol_name(rows, sparsity, self.type_promotion_suffix),
                    self._generate_table(rows // 2, sparsity, pa.int64()),
                )

    def teardown(self, rows, sparsity):
        _teardown_non_prewritten_libs(self)

    def setup(self, rows, sparsity):
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        self.sym = self.symbol_name(rows, sparsity)

    def _setup_read(self, rows, sparsity):
        self.lib = self.ac.get_library(self.lib_name_prewritten)
        self.sym_with_type_promotion = self.symbol_name(rows, sparsity, self.type_promotion_suffix)

    def _setup_write(self, rows, sparsity):
        self.table = _setup_cached_fixture(self, (rows, sparsity), lambda: self._generate_table(rows, sparsity))

    def get_fresh_lib(self):
        self.ac.delete_library(self.lib_name_fresh)
        return self.ac.create_library(self.lib_name_fresh)

    @_with_setup("_setup_write")
    def time_write(self, rows, sparsity):
        self.fresh_lib.write(self.sym, self.table)

    @_with_setup("_setup_write")
    def peakmem_write(self, rows, sparsity):
        self.fresh_lib.write(self.sym, self.table)

    @_with_setup("_setup_read")
    def time_read(self, rows, sparsity):
        self.lib.read(self.sym)

    @_with_setup("_setup_read")
    def peakmem_read(self, rows, sparsity):
        self.lib.read(self.sym)

    @_with_setup("_setup_read")
    def time_read_pandas(self, rows, sparsity):
        self.lib.read(self.sym, output_format="PANDAS")

    @_with_setup("_setup_read")
    def peakmem_read_pandas(self, rows, sparsity):
        self.lib.read(self.sym, output_format="PANDAS")

    @_with_setup("_setup_read")
    def time_read_with_type_promotion(self, rows, sparsity):
        self.lib.read(self.sym_with_type_promotion)

    @_with_setup("_setup_read")
    def peakmem_read_with_type_promotion(self, rows, sparsity):
        self.lib.read(self.sym_with_type_promotion)


class ArrowBools:
    timeout = 600
    connection_string = "lmdb://arrow_bools"
    lib_name_prewritten = "arrow_bools_prewritten"
    lib_name_fresh = "arrow_bools_fresh"
    num_cols = 9
    params = ([1_000_000, 10_000_000], [0.0, 0.1, 0.5, 0.9])
    param_names = ["rows", "sparsity"]

    def __init__(self):
        self._cached_fixture_key = None
        self._cached_fixture = None

    def symbol_name(self, num_rows: int, sparsity: float):
        return f"bools_{num_rows}_{sparsity}"

    def _generate_table(self, num_rows, sparsity):
        rng = np.random.default_rng(42)
        vals = rng.random(num_rows) < 0.5
        if sparsity > 0.0:
            null_mask = rng.random(num_rows) < sparsity
            columns = {f"col{i}": pa.array(vals, type=pa.bool_(), mask=null_mask) for i in range(self.num_cols)}
        else:
            columns = {f"col{i}": pa.array(vals, pa.bool_()) for i in range(self.num_cols)}
        return pa.table(columns)

    def setup_cache(self):
        ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        num_rows_list, sparsity_list = self.params
        ac.delete_library(self.lib_name_prewritten)
        lib = ac.create_library(self.lib_name_prewritten)
        for rows in num_rows_list:
            for sparsity in sparsity_list:
                lib.write(self.symbol_name(rows, sparsity), self._generate_table(rows, sparsity))

    def teardown(self, rows, sparsity):
        _teardown_non_prewritten_libs(self)

    def setup(self, rows, sparsity):
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        self.sym = self.symbol_name(rows, sparsity)

    def _setup_read(self, rows, sparsity):
        self.lib = self.ac.get_library(self.lib_name_prewritten)

    def _setup_write(self, rows, sparsity):
        self.table = _setup_cached_fixture(self, (rows, sparsity), lambda: self._generate_table(rows, sparsity))

    def get_fresh_lib(self):
        self.ac.delete_library(self.lib_name_fresh)
        return self.ac.create_library(self.lib_name_fresh)

    @_with_setup("_setup_write")
    def time_write(self, rows, sparsity):
        self.fresh_lib.write(self.sym, self.table)

    @_with_setup("_setup_write")
    def peakmem_write(self, rows, sparsity):
        self.fresh_lib.write(self.sym, self.table)

    @_with_setup("_setup_read")
    def time_read(self, rows, sparsity):
        self.lib.read(self.sym)

    @_with_setup("_setup_read")
    def time_read_row_range_byte_aligned(self, rows, sparsity):
        # Should read the first two blocks and truncate both to a byte aligned offsets
        self.lib.read(self.sym, row_range=(8, 100_008))

    @_with_setup("_setup_read")
    def time_read_row_range_byte_unaligned(self, rows, sparsity):
        # Should read the first two blocks and truncate both to a byte unaligned offsets
        self.lib.read(self.sym, row_range=(5, 100_005))

    @_with_setup("_setup_read")
    def peakmem_read(self, rows, sparsity):
        self.lib.read(self.sym)


class ArrowStrings:
    timeout = 600
    connection_string = "lmdb://arrow_strings"
    lib_name_prewritten = "arrow_strings_prewritten"
    lib_name_fresh = "arrow_strings_fresh"
    params = (
        [100_000, 1_000_000],
        [None, "middle"],
        [100, 10_000],
        [
            ArrowOutputStringFormat.CATEGORICAL,
            ArrowOutputStringFormat.LARGE_STRING,
            ArrowOutputStringFormat.SMALL_STRING,
        ],
    )
    param_names = ["rows", "date_range", "unique_string_count", "arrow_string_format"]
    num_cols = 10
    _SKIP_WRITE_PARAMS = [(r, d, u, f) for r, d, u, f in itertools.product(*params) if d is not None]
    _SKIP_READ_PARAMS = [
        (r, d, u, f) for r, d, u, f in itertools.product(*params) if d and f != ArrowOutputStringFormat.LARGE_STRING
    ]
    _SKIP_PANDAS_READ_PARAMS = [
        (r, d, u, f) for r, d, u, f in itertools.product(*params) if f != ArrowOutputStringFormat.LARGE_STRING
    ]
    _SKIP_PANDAS_WRITE_PARAMS = [
        (r, d, u, f)
        for r, d, u, f in itertools.product(*params)
        if d is not None or f != ArrowOutputStringFormat.LARGE_STRING
    ]

    def symbol_name(self, num_rows: int, unique_strings: int):
        return f"string_{num_rows}_rows_{unique_strings}_unique_strings"

    def __init__(self):
        self.logger = get_logger()
        self._cached_fixture_key = None
        self._cached_fixture = None

    def setup_cache(self):
        start = time.time()
        self._setup_cache()
        self.logger.info(f"SETUP_CACHE TIME: {time.time() - start}")

    def _take(self, pool, indices):
        taken = pool.take(indices)
        # take() tags its result with an all-valid null bitmap, which converting the values directly
        # does not produce. Drop it so the array is buffer for buffer the one this replaced.
        return pa.Array.from_buffers(taken.type, len(taken), [None] + taken.buffers()[1:], offset=taken.offset)

    def _string_array(self, strings, indices, arrow_string_format, pool=None):
        # Taking the values out of an array of the unique strings gives the same array as converting
        # strings[indices] element by element, without boxing a python string for every row.
        if arrow_string_format == ArrowOutputStringFormat.SMALL_STRING:
            src = pool if pool is not None else pa.array(strings, pa.string())
            return self._take(src, indices)
        src = pool if pool is not None else pa.array(strings, pa.large_string())
        taken = self._take(src, indices)
        if arrow_string_format == ArrowOutputStringFormat.LARGE_STRING:
            return taken
        # CATEGORICAL and DICTIONARY_ENCODED are aliases for dictionary-encoded strings (int32 keys, large_string values)
        return taken.dictionary_encode()

    def _generate_table(
        self, num_rows, num_cols, unique_string_count, arrow_string_format=ArrowOutputStringFormat.SMALL_STRING
    ):
        np.random.seed(42)
        random.seed(42)
        strings = np.array(random_strings_of_length(unique_string_count, 10, unique=True, kind="ascii"))
        pool_type = pa.string() if arrow_string_format == ArrowOutputStringFormat.SMALL_STRING else pa.large_string()
        pool = pa.array(strings, pool_type)
        names = ["ts"] + [f"col{idx}" for idx in range(num_cols)]
        index = pd.date_range("1970-01-01", freq="ns", periods=num_rows)
        columns = [index] + [
            # np.random.choice(strings, num_rows) draws exactly these indices, so the values are unchanged
            self._string_array(strings, np.random.randint(0, len(strings), num_rows), arrow_string_format, pool=pool)
            for _ in range(num_cols)
        ]
        return pa.Table.from_arrays(columns, names=names)

    def _generate_pandas_frame(self, num_rows, num_cols, unique_string_count, use_str_dtype):
        np.random.seed(42)
        random.seed(42)
        strings = np.array(random_strings_of_length(unique_string_count, 10, unique=True, kind="ascii"))
        index = pd.date_range("1970-01-01", freq="ns", periods=num_rows)
        # Indexing an object array draws the same values as np.random.choice(strings, num_rows) but hands
        # pandas the python strings it stores anyway, instead of a fixed width array it has to unpack.
        object_strings = np.asarray(strings, dtype=object)
        data = {f"col{idx}": object_strings[np.random.randint(0, len(strings), num_rows)] for idx in range(num_cols)}
        with pd.option_context("future.infer_string", use_str_dtype):
            return pd.DataFrame(data, index=index)

    def _setup_cache(self):
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)
        num_rows, date_ranges, unique_string_counts, arrow_string_format = self.params
        self.ac.delete_library(self.lib_name_prewritten)
        self.ac.create_library(self.lib_name_prewritten)
        lib = self.ac.get_library(self.lib_name_prewritten)
        for rows in num_rows:
            for unique_string_count in unique_string_counts:
                table = self._generate_table(rows, self.num_cols, unique_string_count)
                lib.write(self.symbol_name(rows, unique_string_count), table, index_column=True)

    def teardown(self, rows, date_range, unique_string_count, arrow_string_format):
        _teardown_non_prewritten_libs(self)

    def setup(self, rows, date_range, unique_string_count, arrow_string_format):
        self.ac = Arctic(self.connection_string, output_format=OutputFormat.PYARROW)

    def _setup_read(self, rows, date_range, unique_string_count, arrow_string_format):
        self.lib = self.ac.get_library(self.lib_name_prewritten)
        if date_range is None:
            self.date_range = None
        else:
            # Create a date range that excludes the first and last 10 rows of the data only
            self.date_range = (pd.Timestamp(10), pd.Timestamp(rows - 10))

    def _setup_write_arrow(self, rows, date_range, unique_string_count, arrow_string_format):
        key = ("arrow", rows, unique_string_count, arrow_string_format)
        self.table = _setup_cached_fixture(
            self, key, lambda: self._generate_table(rows, self.num_cols, unique_string_count, arrow_string_format)
        )

    def _setup_write_pandas_object(self, rows, date_range, unique_string_count, arrow_string_format):
        key = ("pandas_object", rows, unique_string_count)
        self.pandas_frame_object = _setup_cached_fixture(
            self, key, lambda: self._generate_pandas_frame(rows, self.num_cols, unique_string_count, False)
        )

    def _setup_write_pandas_str(self, rows, date_range, unique_string_count, arrow_string_format):
        key = ("pandas_str", rows, unique_string_count)
        self.pandas_frame_str = _setup_cached_fixture(
            self, key, lambda: self._generate_pandas_frame(rows, self.num_cols, unique_string_count, True)
        )

    def get_fresh_lib(self):
        self.ac.delete_library(self.lib_name_fresh)
        return self.ac.create_library(self.lib_name_fresh)

    @_with_setup("_setup_write_arrow")
    @skip_for_params(_SKIP_WRITE_PARAMS)
    def time_write(self, rows, date_range, unique_string_count, arrow_string_format):
        # No point in running with all read time options
        if date_range is None:
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.table, index_column=True)
        else:
            raise SkipNotImplemented

    @_with_setup("_setup_write_arrow")
    @skip_for_params(_SKIP_WRITE_PARAMS)
    def peakmem_write(self, rows, date_range, unique_string_count, arrow_string_format):
        # No point in running with all read time options
        if date_range is None:
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.table, index_column=True)
        else:
            raise SkipNotImplemented

    def _check_should_run_benchmark(self, *, date_range, arrow_string_format):
        # No need to run against all arrow_string_format to check the date_range filtering
        if date_range and arrow_string_format != ArrowOutputStringFormat.LARGE_STRING:
            raise SkipNotImplemented

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_READ_PARAMS)
    def time_read(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        self.lib.read(
            self.symbol_name(rows, unique_string_count),
            date_range=self.date_range,
            arrow_string_format_default=arrow_string_format,
        )

    def _check_should_run_pandas_benchmark(self, arrow_string_format):
        # arrow_string_format only affects pyarrow output; the pandas paths ignore it, so only run once.
        if arrow_string_format != ArrowOutputStringFormat.LARGE_STRING:
            raise SkipNotImplemented

    def _check_should_run_pandas_write_benchmark(self, *, date_range, arrow_string_format):
        # date_range/arrow_string_format don't affect a pandas write; only run once.
        if date_range is not None:
            raise SkipNotImplemented
        self._check_should_run_pandas_benchmark(arrow_string_format=arrow_string_format)

    @_with_setup("_setup_write_pandas_object")
    @skip_for_params(_SKIP_PANDAS_WRITE_PARAMS)
    def time_write_pandas_object(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_write_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", False):
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.pandas_frame_object)

    @_with_setup("_setup_write_pandas_object")
    @skip_for_params(_SKIP_PANDAS_WRITE_PARAMS)
    def peakmem_write_pandas_object(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_write_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", False):
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.pandas_frame_object)

    @_with_setup("_setup_write_pandas_str")
    @skip_for_params(_SKIP_PANDAS_WRITE_PARAMS)
    def time_write_pandas_str(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_write_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", True):
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.pandas_frame_str)

    @_with_setup("_setup_write_pandas_str")
    @skip_for_params(_SKIP_PANDAS_WRITE_PARAMS)
    def peakmem_write_pandas_str(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_write_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", True):
            self.fresh_lib.write(self.symbol_name(rows, unique_string_count), self.pandas_frame_str)

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_PANDAS_READ_PARAMS)
    def time_read_pandas_object(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_benchmark(arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", False):
            self.lib.read(
                self.symbol_name(rows, unique_string_count),
                date_range=self.date_range,
                output_format=OutputFormat.PANDAS,
            )

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_PANDAS_READ_PARAMS)
    def peakmem_read_pandas_object(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_benchmark(arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", False):
            self.lib.read(
                self.symbol_name(rows, unique_string_count),
                date_range=self.date_range,
                output_format=OutputFormat.PANDAS,
            )

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_PANDAS_READ_PARAMS)
    def time_read_pandas_str(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_benchmark(arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", True):
            self.lib.read(
                self.symbol_name(rows, unique_string_count),
                date_range=self.date_range,
                output_format=OutputFormat.PANDAS,
            )

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_PANDAS_READ_PARAMS)
    def peakmem_read_pandas_str(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_pandas_benchmark(arrow_string_format=arrow_string_format)
        with pd.option_context("future.infer_string", True):
            self.lib.read(
                self.symbol_name(rows, unique_string_count),
                date_range=self.date_range,
                output_format=OutputFormat.PANDAS,
            )

    @_with_setup("_setup_read")
    @skip_for_params(_SKIP_READ_PARAMS)
    def peakmem_read(self, rows, date_range, unique_string_count, arrow_string_format):
        self._check_should_run_benchmark(date_range=date_range, arrow_string_format=arrow_string_format)
        self.lib.read(
            self.symbol_name(rows, unique_string_count),
            date_range=self.date_range,
            arrow_string_format_default=arrow_string_format,
        )
