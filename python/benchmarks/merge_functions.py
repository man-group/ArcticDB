"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import random

import numpy as np
import pandas as pd

from arcticdb import Arctic, LibraryOptions
from arcticdb.version_store.library import MergeStrategy
from arcticdb.util.test import random_strings_of_length

from benchmarks.common import lib_name
from benchmarks.seaweed_utils import SeaweedClient

CACHE_BUCKET = "arcticdb-merge-update-cache"
WORK_BUCKET = "arcticdb-merge-work"
ROWS_PER_SEGMENT = 100_000
START_DATE = pd.Timestamp("1960-01-01")
SPLIT_ROWS_PER_SEGMENT = 10_000
SPLIT_SOURCE_ROWS = 1_000_000
random.seed(0)  # random_strings_of_length draws string pools from stdlib random


def generate_merge_target(num_rows, num_value_cols, value_dtype, index_kind, rng, num_unique_strings=None):
    if pd.api.types.is_string_dtype(value_dtype):
        assert num_unique_strings is not None
        strings = random_strings_of_length(num_unique_strings, length=10, unique=True, kind="ascii")
        df = pd.DataFrame({f"val_{j}": rng.choice(strings, num_rows) for j in range(num_value_cols)})
    elif pd.api.types.is_float_dtype(value_dtype):
        assert num_unique_strings is None
        df = pd.DataFrame(
            {f"val_{j}": np.linspace(0, 100_000, num_rows, dtype=value_dtype) for j in range(num_value_cols)}
        )
    else:
        raise ValueError(f"Unsupported value_dtype: {value_dtype}")
    if index_kind == "datetime":
        df.index = pd.date_range(start=START_DATE, periods=num_rows, freq="s")
    elif index_kind == "rowrange":
        df.index = pd.RangeIndex(len(df))
    return df


def get_random_unique_rows(target, count, rng, unique_on=None):
    """
    Picks `count` amount of rows from `target`, drops any that repeat a join key and returns them as a dataframe.
    The join key is `unique_on` plus, for a datetime-indexed target, the index.
    """
    on_cols = unique_on or []
    picks = rng.choice(len(target), size=count, replace=False)
    matched = target.iloc[picks]
    key = matched[on_cols]
    key = key.reset_index() if isinstance(matched.index, pd.DatetimeIndex) else key
    if key.columns.empty:
        return matched.copy()
    return matched[~key.duplicated(keep="first").values].copy()


def generate_source_for_row_range(target, source_size, matched_count, rng, on=None, value_dtype=None, string_pool=None):
    """
    Create a dataframe with RowRange index where ~`matched_count` amount of rows match at least one row in `target` on
    all columns in `on`. The columns that are not in `on` get fresh values.
    """
    on = on if on else []
    assert len(on) > 0
    matched = get_random_unique_rows(target, matched_count, rng, on)
    is_string = pd.api.types.is_string_dtype(value_dtype)
    if is_string and string_pool is None:
        string_pool = pd.unique(target.select_dtypes(include="object").values.ravel())
    for col in target.columns:
        if col not in on:
            matched[col] = (
                rng.choice(string_pool, len(matched))
                if is_string
                else np.linspace(0, 100_000, len(matched), dtype=value_dtype)
            )
    rest_count = source_size - len(matched)
    if is_string and matched_count == 0:
        # No row may match, so the pool must hold strings absent from the target. The target's strings are all 10
        # characters long, so a longer one cannot be among them.
        string_pool = [f"zz{value}" for value in string_pool]
    rest = pd.DataFrame(
        {
            col: (
                rng.choice(string_pool, rest_count)
                if is_string
                # Must not exist in the target, whose values span [0, 100_000].
                else np.linspace(100_000, 200_000, rest_count + 1)[1:].astype(value_dtype)
            )
            for col in target.columns
        }
    )
    # Concatenating an empty frame would upcast the dtypes
    source = rest if matched.empty else pd.concat([matched, rest])
    source = source[~source.duplicated(subset=on, keep="first").values]
    source.index = pd.RangeIndex(len(source))
    return source.sample(frac=1, random_state=42).reset_index(drop=True)


def generate_source_for_datetime(
    target,
    source_size,
    rng,
    affected_row_slice_idx=None,
    rows_per_segment=100_000,
    on=None,
    value_dtype="float32",
    string_pool=None,
):
    """
    Spread `source_size` rows over the affected target row slices: half of each slice's share matches target rows
    on the index + `on` columns (capped at half the slice), the rest is inserted at fresh in-slice timestamps.
    """
    affected_row_slice_idx = affected_row_slice_idx if affected_row_slice_idx else []
    assert len(affected_row_slice_idx) > 0

    affected_row_slices = []
    for slice_idx in sorted(affected_row_slice_idx):
        start = slice_idx * rows_per_segment
        end = min(start + rows_per_segment, len(target))
        affected_row_slices.append(target[start:end])

    source_rows_per_affected_segment = source_size // len(affected_row_slices)

    on = on if on else []
    is_string = pd.api.types.is_string_dtype(value_dtype)
    if is_string and string_pool is None:
        string_pool = pd.unique(target.select_dtypes(include="object").values.ravel())

    source_segments = []
    for row_slice in affected_row_slices:
        matched_count = min(source_rows_per_affected_segment // 2, len(row_slice) // 2)
        inserted_count = source_rows_per_affected_segment - matched_count
        matched = get_random_unique_rows(row_slice, matched_count, rng, on)
        for col in target.columns:
            if col not in on:
                matched[col] = (
                    rng.choice(string_pool, len(matched))
                    if is_string
                    else np.linspace(0, 100_000, len(matched), dtype=value_dtype)
                )
        inserted = pd.DataFrame(
            {
                col: (
                    rng.choice(string_pool, inserted_count)
                    if is_string
                    else np.linspace(0, 100_000, inserted_count, dtype=value_dtype)
                )
                for col in target.columns
            }
        )
        first_index, last_index = row_slice.index[0], row_slice.index[-1]
        inserted.index = pd.to_datetime(
            rng.integers(first_index.value, last_index.value, size=inserted_count), unit="ns"
        )
        source_segments.append(matched)
        source_segments.append(inserted)

    source = pd.concat(source_segments)
    source_reset = source.reset_index()
    index_col = source_reset.columns[0]
    assert not source_reset.duplicated(subset=[index_col] + on).any()
    return source.sort_index()


def affected_slices(num_rows_in_target, matched_slices_count):
    num_slices = max(1, (num_rows_in_target // ROWS_PER_SEGMENT))
    count = max(1, min(matched_slices_count, num_slices))
    return np.linspace(0, num_slices - 1, count, dtype=int).tolist()


def reset_bucket(seaweed, bucket):
    seaweed.delete_bucket(bucket)
    seaweed.create_bucket(bucket)


class MergeBase:

    STRATEGIES = {
        "update": MergeStrategy(matched="update", not_matched_by_target="do_nothing"),
        "insert": MergeStrategy(matched="do_nothing", not_matched_by_target="insert"),
        "update_and_insert": MergeStrategy(matched="update", not_matched_by_target="insert"),
    }

    def __init__(self):
        self.rounds = 1
        # merge is destructive, so we must restore a fresh base and run once per measurement
        self.number = 1
        self.warmup_time = 0
        self.repeat = 5
        self.timeout = 600
        self.ac = None
        self.lib = None
        self.value_dtype = None
        self.source = None
        self._source_key = None
        self.on = None
        self.target_prefix = "target"
        self.source_prefix = "source"
        self.seaweed = SeaweedClient()
        self._work_bucket_ready = False
        self._work_bucket_dirty = True

    SYM = "sym"

    def _write_cache_target(self, lib_name, target, rows_per_segment):
        uri = self.seaweed.arctic_uri(CACHE_BUCKET, self.target_prefix)
        options = LibraryOptions(rows_per_segment=rows_per_segment)
        Arctic(uri).create_library(lib_name, library_options=options).write(self.SYM, target)

    def _generate_source(self, target, source_size, rows_per_segment, matched_slices=None, string_pool=None):
        # Params-seeded rng: the same (class, params) always generate the identical source.
        rng = np.random.default_rng([source_size, matched_slices or 0])
        on = [f"val_{j}" for j in range(max(dict(zip(self.param_names, self.params))["on_count"]))]
        if self.INDEX_KIND == "datetime":
            slices = matched_slices or max(1, len(target) // rows_per_segment)
            return generate_source_for_datetime(
                target,
                source_size,
                rng,
                affected_row_slice_idx=affected_slices(len(target), slices),
                rows_per_segment=rows_per_segment,
                on=on,
                value_dtype=self.value_dtype,
                string_pool=string_pool,
            )
        return generate_source_for_row_range(
            target,
            source_size,
            self._row_range_matched_count(source_size),
            rng,
            on=on,
            value_dtype=self.value_dtype,
            string_pool=string_pool,
        )

    def _row_range_matched_count(self, source_size):
        return source_size // 2

    def _source_sym(self, source_size, matched_slices=None):
        return f"src_{source_size}" if matched_slices is None else f"src_{source_size}_{matched_slices}"

    def _precompute_sources(self, lib_name, target, rows_per_segment):
        src_lib = Arctic(self.seaweed.arctic_uri(CACHE_BUCKET, self.source_prefix)).create_library(lib_name)
        parameter_map = dict(zip(self.param_names, self.params))
        string_pool = (
            pd.unique(target.select_dtypes(include="object").values.ravel())
            if pd.api.types.is_string_dtype(self.value_dtype)
            else None
        )
        for source_size in parameter_map["source_size"]:
            for matched_slices in parameter_map.get("matched_slices", [None]):
                source = self._generate_source(
                    target, source_size, rows_per_segment, matched_slices, string_pool=string_pool
                )
                src_lib.write(self._source_sym(source_size, matched_slices), source)

    def _prepare_merge(self, lib_name, on_count, source_size, matched_slices=None):
        # Fresh Arctic per sample so nothing cached from the previous sample's bucket survives.
        del self.ac
        if not self._work_bucket_ready:
            created = self.seaweed.ensure_bucket(WORK_BUCKET)
            self._work_bucket_ready = True
            if not created and self._work_bucket_dirty:
                self.seaweed.clear_bucket(WORK_BUCKET)
        elif self._work_bucket_dirty:
            self.seaweed.clear_bucket(WORK_BUCKET)
        self._work_bucket_dirty = True
        self.seaweed.copy_bucket(
            CACHE_BUCKET, WORK_BUCKET, prefixes=[f"{self.target_prefix}/"], cache_source_listing=True
        )
        self.ac = Arctic(self.seaweed.arctic_uri(WORK_BUCKET, self.target_prefix))
        self.lib = self.ac.get_library(lib_name)
        self.on = [f"val_{j}" for j in range(on_count)]
        # The source is immutable; reuse it across the repeat samples of one benchmark process.
        key = (self.source_prefix, lib_name, self._source_sym(source_size, matched_slices))
        if self._source_key != key:
            src_ac = Arctic(self.seaweed.arctic_uri(CACHE_BUCKET, self.source_prefix))
            self.source = src_ac.get_library(lib_name).read(key[2]).data
            self._source_key = key

    def _cleanup_merge(self):
        self.seaweed.clear_bucket(WORK_BUCKET)
        self._work_bucket_dirty = False

    def teardown_cache(self):
        self.seaweed.delete_bucket(WORK_BUCKET)
        self._work_bucket_ready = False
        self._work_bucket_dirty = True

    def merge(self, strategy):
        self.lib.merge(self.SYM, self.source, strategy=self.STRATEGIES[strategy], on=self.on)


class MergeThinDatetime(MergeBase):
    """All merge strategies, long-thin numeric dataframe (5M rows x 3 cols), datetime index.
    matched_slices is the number of the target's row slices the source touches (50 slices here)."""

    INDEX_KIND = "datetime"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "matched_slices"]
        self.params = [
            [(5_000_000, 3)],  # scenario: (num_rows, num_value_cols) — long-thin
            ["update", "insert", "update_and_insert"],  # strategy
            [0],  # on_count
            [1_000, 500_000],  # source_size (source row count)
            [10, 40],  # matched_slices (number of the target's 50 row slices the source touches)
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, matched_slices):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size, matched_slices)

    def teardown(self, scenario, strategy, on_count, source_size, matched_slices):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, matched_slices):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, matched_slices):
        self.merge(strategy)


class MergeThinRowRange(MergeBase):
    """All merge strategies, long-thin numeric dataframe (5M rows x 3 cols), row-range index.
    matched_slices is dropped: row-range merge reads every slice and matching is global, not slice-scoped."""

    INDEX_KIND = "rowrange"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size"]
        self.params = [
            [(5_000_000, 3)],  # scenario: (num_rows, num_value_cols) — long-thin
            ["update", "insert", "update_and_insert"],  # strategy
            [1],  # on_count: row-range indexes cannot be a join key on their own, so on_count >= 1
            [1_000, 500_000],  # source_size (source row count)
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)


class MergeThinStringDatetime(MergeBase):
    """All merge strategies, long-thin string dataframe (1M rows x 3 cols), datetime index (10 slices)."""

    INDEX_KIND = "datetime"

    def __init__(self):
        super().__init__()
        self.value_dtype = "string"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "matched_slices", "num_unique_strings"]
        self.params = [
            [(1_000_000, 3)],  # scenario: (num_rows, num_value_cols)
            ["update", "insert", "update_and_insert"],  # strategy
            [1],  # on_count
            [1_000, 500_000],  # source_size (source row count)
            [2, 8],  # matched_slices (number of the target's 10 row slices the source touches)
            [100, 100_000],  # num_unique_strings (size of the pool each column is drawn from)
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        parameter_map = dict(zip(self.param_names, self.params))
        for scenario in parameter_map["scenario"]:
            for num_unique_strings in parameter_map["num_unique_strings"]:
                num_rows, num_value_cols = scenario
                rng = np.random.default_rng([num_rows, num_value_cols, num_unique_strings])
                target = generate_merge_target(
                    num_rows,
                    num_value_cols,
                    self.value_dtype,
                    self.INDEX_KIND,
                    rng,
                    num_unique_strings=num_unique_strings,
                )
                # One target per pool size; per-size prefixes let setup copy only the variant being merged.
                self.target_prefix = f"target_{num_unique_strings}"
                self.source_prefix = f"source_{num_unique_strings}"
                library_name = lib_name(*scenario, self.INDEX_KIND)
                self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
                self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.target_prefix = f"target_{num_unique_strings}"
        self.source_prefix = f"source_{num_unique_strings}"
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size, matched_slices)

    def teardown(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.merge(strategy)


class MergeThinStringRowRange(MergeBase):
    """All merge strategies, long-thin string dataframe (1M rows x 3 cols), row-range index (matched_slices dropped)."""

    INDEX_KIND = "rowrange"

    def __init__(self):
        super().__init__()
        self.value_dtype = "string"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "num_unique_strings"]
        self.params = [
            [(1_000_000, 3)],  # scenario: (num_rows, num_value_cols)
            ["update", "insert", "update_and_insert"],  # strategy
            # on_count: the source needs source_size unique join keys and the key space is
            # num_unique_strings ** on_count, so one column would cap the source at the pool size.
            [2],
            [1_000, 500_000],  # source_size (source row count)
            [5000, 100_000],  # num_unique_strings (size of the pool each column is drawn from)
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        param_map = dict(zip(self.param_names, self.params))
        for scenario in param_map["scenario"]:
            for num_unique_strings in param_map["num_unique_strings"]:
                num_rows, num_value_cols = scenario
                rng = np.random.default_rng([num_rows, num_value_cols, num_unique_strings])
                target = generate_merge_target(
                    num_rows,
                    num_value_cols,
                    self.value_dtype,
                    self.INDEX_KIND,
                    rng,
                    num_unique_strings=num_unique_strings,
                )
                # One target per pool size; per-size prefixes let setup copy only the variant being merged.
                self.target_prefix = f"target_{num_unique_strings}"
                self.source_prefix = f"source_{num_unique_strings}"
                library_name = lib_name(*scenario, self.INDEX_KIND)
                self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
                self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.target_prefix = f"target_{num_unique_strings}"
        self.source_prefix = f"source_{num_unique_strings}"
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.merge(strategy)


class MergeWideDatetime(MergeBase):
    """All merge strategies, wide numeric dataframe (5k rows x 10k cols), datetime index.
    5k rows = a single 100k row slice, so the segment (matched_slices) axis does not apply here."""

    INDEX_KIND = "datetime"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size"]
        self.repeat = 5
        self.params = [
            [(5_000, 10_000)],  # scenario: (num_rows, num_value_cols)
            ["update", "insert", "update_and_insert"],  # strategy
            [0, 1000],  # on_count
            [100],  # source_size
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)


class MergeWideRowRange(MergeBase):
    """All merge strategies, wide numeric dataframe (5k rows x 10k cols), row-range index (matched_slices dropped)."""

    INDEX_KIND = "rowrange"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size"]
        self.repeat = 5
        self.params = [
            [(5_000, 10_000)],  # scenario: (num_rows, num_value_cols)
            ["update", "insert", "update_and_insert"],  # strategy
            [1, 1000],  # on_count: row-range indexes cannot be a join key on their own, so on_count >= 1
            [100],  # source_size
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)


class MergeSplitSegmentsThinDatetime(MergeBase):
    """
    Insertion into a single full 100k row segment, long-thin numeric dataframe, datetime index. The source is
    much larger than the target, so the merged row slice group is resliced into several output segments. All source
    rows fall inside the target's index range and matching is done on an additional column.
    """

    INDEX_KIND = "datetime"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "matched_slices"]
        self.params = [
            [(SPLIT_ROWS_PER_SEGMENT, 3)],  # scenario: (num_rows, num_value_cols) — exactly one row slice
            ["update_and_insert"],  # strategy
            [1],  # on_count
            [SPLIT_SOURCE_ROWS],  # source_size (source row count)
            [1],  # matched_slices: the whole source lands in the target's single row slice
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, SPLIT_ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, SPLIT_ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, matched_slices):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size, matched_slices)

    def teardown(self, scenario, strategy, on_count, source_size, matched_slices):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, matched_slices):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, matched_slices):
        self.merge(strategy)


class MergeSplitSegmentsThinStringDatetime(MergeBase):
    """As MergeSplitSegmentsThinDatetime, with string columns so a string pool is rebuilt for every output segment."""

    INDEX_KIND = "datetime"

    def __init__(self):
        super().__init__()
        self.value_dtype = "string"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "matched_slices", "num_unique_strings"]
        self.params = [
            [(SPLIT_ROWS_PER_SEGMENT, 3)],  # scenario: (num_rows, num_value_cols) — exactly one row slice
            ["update_and_insert"],  # strategy
            [1],  # on_count
            [SPLIT_SOURCE_ROWS],  # source_size (source row count)
            [1],  # matched_slices: the whole source lands in the target's single row slice
            [5_000, 100_000],  # num_unique_strings (size of the pool each column is drawn from)
        ]

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        parameter_map = dict(zip(self.param_names, self.params))
        for scenario in parameter_map["scenario"]:
            for num_unique_strings in parameter_map["num_unique_strings"]:
                num_rows, num_value_cols = scenario
                rng = np.random.default_rng([num_rows, num_value_cols, num_unique_strings])
                target = generate_merge_target(
                    num_rows,
                    num_value_cols,
                    self.value_dtype,
                    self.INDEX_KIND,
                    rng,
                    num_unique_strings=num_unique_strings,
                )
                self.target_prefix = f"target_{num_unique_strings}"
                self.source_prefix = f"source_{num_unique_strings}"
                library_name = lib_name(*scenario, self.INDEX_KIND)
                self._write_cache_target(library_name, target, SPLIT_ROWS_PER_SEGMENT)
                self._precompute_sources(library_name, target, SPLIT_ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.target_prefix = f"target_{num_unique_strings}"
        self.source_prefix = f"source_{num_unique_strings}"
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size, matched_slices)

    def teardown(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, matched_slices, num_unique_strings):
        self.merge(strategy)


class MergeSplitSegmentsThinRowRange(MergeBase):
    """
    Insertion after a single full 100k row segment, long-thin numeric dataframe, row-range index. No source row
    matches, so all of them are appended and resliced into several output segments.
    """

    INDEX_KIND = "rowrange"

    def __init__(self):
        super().__init__()
        self.value_dtype = "float32"
        self.param_names = ["scenario", "strategy", "on_count", "source_size"]
        self.params = [
            [(SPLIT_ROWS_PER_SEGMENT, 3)],  # scenario: (num_rows, num_value_cols) — exactly one row slice
            ["update_and_insert"],  # strategy
            [1],  # on_count: row-range indexes cannot be a join key on their own, so on_count >= 1
            [SPLIT_SOURCE_ROWS],  # source_size (source row count)
        ]

    def _row_range_matched_count(self, source_size):
        return 0

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        for scenario in self.params[0]:
            num_rows, num_value_cols = scenario
            rng = np.random.default_rng([num_rows, num_value_cols])
            target = generate_merge_target(num_rows, num_value_cols, self.value_dtype, self.INDEX_KIND, rng)
            library_name = lib_name(*scenario, self.INDEX_KIND)
            self._write_cache_target(library_name, target, SPLIT_ROWS_PER_SEGMENT)
            self._precompute_sources(library_name, target, SPLIT_ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size):
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size):
        self.merge(strategy)


class MergeSplitSegmentsThinStringRowRange(MergeBase):
    """As MergeSplitSegmentsThinRowRange, with string columns so a string pool is rebuilt for every output segment."""

    INDEX_KIND = "rowrange"

    def __init__(self):
        super().__init__()
        self.value_dtype = "string"
        self.param_names = ["scenario", "strategy", "on_count", "source_size", "num_unique_strings"]
        self.params = [
            [(SPLIT_ROWS_PER_SEGMENT, 3)],  # scenario: (num_rows, num_value_cols) — exactly one row slice
            ["update_and_insert"],  # strategy
            # on_count: the source needs source_size unique join keys and the key space is
            # num_unique_strings ** on_count, so one column would cap the source at the pool size.
            [2],
            [SPLIT_SOURCE_ROWS],  # source_size (source row count)
            [5_000, 100_000],  # num_unique_strings (size of the pool each column is drawn from)
        ]

    def _row_range_matched_count(self, source_size):
        return 0

    def setup_cache(self):
        reset_bucket(self.seaweed, CACHE_BUCKET)
        param_map = dict(zip(self.param_names, self.params))
        for scenario in param_map["scenario"]:
            for num_unique_strings in param_map["num_unique_strings"]:
                num_rows, num_value_cols = scenario
                rng = np.random.default_rng([num_rows, num_value_cols, num_unique_strings])
                target = generate_merge_target(
                    num_rows,
                    num_value_cols,
                    self.value_dtype,
                    self.INDEX_KIND,
                    rng,
                    num_unique_strings=num_unique_strings,
                )
                self.target_prefix = f"target_{num_unique_strings}"
                self.source_prefix = f"source_{num_unique_strings}"
                library_name = lib_name(*scenario, self.INDEX_KIND)
                self._write_cache_target(library_name, target, SPLIT_ROWS_PER_SEGMENT)
                self._precompute_sources(library_name, target, SPLIT_ROWS_PER_SEGMENT)

    def setup(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.target_prefix = f"target_{num_unique_strings}"
        self.source_prefix = f"source_{num_unique_strings}"
        self._prepare_merge(lib_name(*scenario, self.INDEX_KIND), on_count, source_size)

    def teardown(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self._cleanup_merge()

    def time_merge(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.merge(strategy)

    def peakmem_merge(self, scenario, strategy, on_count, source_size, num_unique_strings):
        self.merge(strategy)
