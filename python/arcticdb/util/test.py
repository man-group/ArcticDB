"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import copy
import gc
import os
import sys
from contextlib import contextmanager
from typing import Mapping, Any, Iterator, Optional, NamedTuple, List, AnyStr, Union, Dict
import numpy as np
import pandas as pd
from pandas import DateOffset, Timedelta

from pandas._typing import Scalar
import datetime as dt
import string
import random
import time
import attr
from functools import wraps, reduce
from arcticdb.dependencies import pyarrow as pa
from arcticdb.dependencies import polars as pl

from arcticdb.util.marks import SHORTER_LOGS
from arcticdb.util._versions import IS_PYARROW_WINDOWS_NULL_COMPUTE_FIXED

PYARROW_WINDOWS_SPARSE_FILL_BROKEN = (
    sys.platform.lower().startswith("win32") and not IS_PYARROW_WINDOWS_NULL_COMPUTE_FIXED
)

try:
    from pandas.errors import UndefinedVariableError
except ImportError:
    from pandas.core.computation.ops import UndefinedVariableError

from arcticdb import QueryBuilder
from arcticdb import OutputFormat
from arcticdb.util._versions import IS_PANDAS_ONE, PANDAS_VERSION, CHECK_FREQ_VERSION
from arcticdb.util.arrow import convert_arrow_to_pandas_for_tests
from arcticdb.version_store import NativeVersionStore
from arcticdb.version_store._custom_normalizers import CustomNormalizer
from arcticc.pb2.descriptors_pb2 import NormalizationMetadata
from arcticc.pb2.storage_pb2 import LibraryDescriptor, VersionStoreConfig
from arcticdb.version_store.helper import ArcticFileConfig
from arcticdb.config import _DEFAULT_ENVS_PATH
from arcticdb_ext import (
    set_config_int,
    get_config_int,
    unset_config_int,
    get_config_string,
    set_config_string,
    unset_config_string,
)
from arcticdb_ext.util import (
    reset_segment_residency_tracking,
    segment_residency_high_water,
    segment_residency_live,
    set_segment_residency_tracking,
)
from packaging.version import Version
from arcticdb.version_store._store import MergeStrategy, normalize_merge_strategy
from arcticdb.version_store._string_dtype import _ARROW_BACKED_STR_DTYPE_SUPPORTED


def create_df(start=0, columns=1) -> pd.DataFrame:
    data = {}
    for i in range(columns):
        col_name = chr(ord("x") + i)  # Generates column names like 'x', 'y', 'z', etc.
        data[col_name] = np.arange(start + i * 10, start + (i + 1) * 10, dtype=np.int64)

    index = np.arange(start, start + 10, dtype=np.int64)
    return pd.DataFrame(data, index=index)


def create_df_index_rownum(num_columns: int, start_index: int, end_index: int) -> pd.DataFrame:
    """
    Creates a data frame with (integer index) specified number of columns with integer index starting
    from specified and ending in specified position. The content of the dataframe is
    integer random numbers ['start_index', 'end_index')

    Why this is useful? Consider this example:

      df1 = create_df_index_rownum(num_columns=2, start_index=0, end_index=2)
      df2 = create_df_index_rownum(num_columns=2, start_index=2, end_index=4)
      df_full = pd.concat([df1, df2])

    This will produce 3 dataframes and the result of the update full operation would be
    visibly correct, even without other methods of comparison:

        df1:
        COL_0  COL_1
        0      1      1
        1      1      0
        --------------------
        df2:
        COL_0  COL_1
        2      3      2
        3      2      2
        --------------------
        df_full:
        COL_0  COL_1
        0      1      1
        1      1      0
        2      3      2
        3      2      2

    """
    rows = end_index - start_index
    cols = [f"COL_{i}" for i in range(num_columns)]
    rng = np.random.default_rng()
    df = pd.DataFrame(rng.integers(start_index, end_index, size=(rows, num_columns), dtype=np.int64), columns=cols)
    df.index = np.arange(start_index, end_index, 1)
    return df


def create_datetime_index(
    df: pd.DataFrame,
    name_col: str,
    freq: Union[str, dt.timedelta, Timedelta, DateOffset],
    start_time: pd.Timestamp = pd.Timestamp(0),
):
    """
    creates a datetime index to a dataframe. The index will start at specified timestamp
    and will be generated using specified frequency having same number of periods as the rows
    in the table
    """
    periods = len(df)
    index = pd.date_range(start=start_time, periods=periods, freq=freq, name=name_col)
    df.index = index


def create_df_index_datetime(num_columns: int, start_hour: int, end_hour: int) -> pd.DataFrame:
    """
    Creates data frame with specified number of columns
    with datetime index sorted, starting from start_hour till
    end hour (you can use thousands of hours if needed).
    The data is random integer data again with min 'start_hour' and
    max 'end_hour'. The goal is to achieve same visually understandable
    correctness validation of append/update operations (see 'create_df_index_rownum()' doc)
    """
    assert start_hour >= 0, "start index must be positive"
    assert end_hour >= 0, "end index must be positive"

    time_start = dt.datetime(2000, 1, 1, 0)
    rows = end_hour - start_hour
    cols = [f"COL_{i}" for i in range(num_columns)]
    rng = np.random.default_rng()
    df = pd.DataFrame(rng.integers(start_hour, end_hour, size=(rows, num_columns), dtype=np.int64), columns=cols)
    start_date = time_start + dt.timedelta(hours=start_hour)
    dr = pd.date_range(start_date, periods=rows, freq="h").astype("datetime64[ns]")
    df.index = dr
    return df


def dataframe_dump_to_log(label_for_df, df: pd.DataFrame):
    """
    Useful for printing in log content and data types of columns of
    a dataframe. This way in the full log of a test we will have actual dataframe, that later
    we could use to reproduce something or further analyze failures caused by
    a problems in test code or arctic
    """
    if SHORTER_LOGS:
        return
    print("-" * 80)
    if isinstance(df, pd.DataFrame):
        print("dataframe : , ", label_for_df)
        print(df.to_csv())
        print("column definitions : ")
        print(df.dtypes)
    else:
        print(f"Not a dataframe passed : {type(df)}")
        print(df)
    print("-" * 80)


def dataframe_single_column_string(length=1000, column_label="string_short", seed=0, string_len=1):
    """
    creates a dataframe with one column, which label can be changed, containing string
    with specified length. Useful for combining this dataframe with another dataframe
    """
    np.random.seed(seed)
    return pd.DataFrame({column_label: [random_string(string_len) for _ in range(length)]})


def dataframe_filter_with_datetime_index(
    df: pd.DataFrame, start_timestamp: Scalar, end_timestamp: Scalar, inclusive="both"
) -> pd.DataFrame:
    """
    Filters dataframe which has datetime index, and selects dates from start till end,
    where inclusive can be one of (both,left,right,neither)
    start and end can be pandas.Timeframe, datetime or string datetime
    """

    return df[df.index.to_series().between(start_timestamp, end_timestamp, inclusive="both")]


def maybe_not_check_freq(f):
    """Ignore frequency when pandas is newer as starts to check frequency which it did not previously do."""

    @wraps(f)
    def wrapper(*args, **kwargs):
        if PANDAS_VERSION >= CHECK_FREQ_VERSION and "check_freq" not in kwargs:
            kwargs["check_freq"] = False
        try:
            return f(*args, **kwargs)
        except AssertionError as ae:
            df = []
            if "left" in kwargs:
                df = kwargs["left"]
            else:
                df = args[0]
            dataframe_dump_to_log("LEFT dataframe (expected)", df)
            if "right" in kwargs:
                df = kwargs["right"]
            else:
                df = args[1]
            dataframe_dump_to_log("RIGHT dataframe (actual)", df)
            raise ae

    return wrapper


assert_frame_equal = maybe_not_check_freq(pd.testing.assert_frame_equal)
assert_series_equal = maybe_not_check_freq(pd.testing.assert_series_equal)


def assert_pandas_equal(expected, actual, **kwargs):
    assert type(expected) is type(actual)
    if isinstance(expected, pd.DataFrame):
        assert_frame_equal(expected, actual, **kwargs)
    elif isinstance(expected, pd.Series):
        assert_series_equal(expected, actual, **kwargs)
    else:
        assert False, f"Unexpected type {type(expected)} in assert_pandas_equal"


def assert_series_equal_pandas_1(expected: pd.Series, actual: pd.Series, **kwargs):
    """For Pandas 1 type of empty series will be float64 when returned by arctic"""
    if IS_PANDAS_ONE:
        if (np.issubdtype(expected.dtype, np.object_) and np.issubdtype(actual.dtype, np.floating)) or (
            np.issubdtype(expected.dtype, np.floating) and np.issubdtype(actual.dtype, np.object_)
        ):
            if (expected.size == 0) and (actual.size == 0):
                assert expected.name == actual.name
                # Compare the indexes as indexes without the frequency which can be None sometimes for some types (str)
                assert pd.Index(expected.index).equals(
                    pd.Index(actual.index)
                ), f"Investigate why {expected.index} == {actual.index}"
                return
    assert_series_equal(expected, actual, **kwargs)


def assert_frame_equal_rebuild_index_first(expected: pd.DataFrame, actual: pd.DataFrame) -> None:
    """
    Use for dataframes that have index row range and you
    obtain data from arctic with QueryBuilder.

    First will rebuild index for dataframes to assure we
    have same index in both frames when row range index is used
    """
    if IS_PANDAS_ONE:
        # On zero size frames some column types will not match when pandas 1.x is used
        if expected.shape[0] == expected.shape[0] and expected.shape[0] == 0:
            assert_frame_equal(left=expected, right=actual, check_dtype=False)
    expected.reset_index(inplace=True, drop=True)
    actual.reset_index(inplace=True, drop=True)
    assert_frame_equal(left=expected, right=actual)


def assert_frame_equal_with_arrow(left, right, **kwargs):
    if isinstance(left, pa.Table):
        left = convert_arrow_to_pandas_for_tests(left)
    if isinstance(right, pa.Table):
        right = convert_arrow_to_pandas_for_tests(right)

    # Polars does not have a concept of pandas metadata, so this assertion would fail on any pandas dataframe, which
    # has indices or any pandas specific column names (e.g. integers, duplicated column names, etc.)
    if isinstance(left, pl.DataFrame):
        left = left.to_pandas()
    if isinstance(right, pl.DataFrame):
        right = right.to_pandas()

    assert_frame_equal(left, right, **kwargs)


def assert_frame_equal_with_arrow_for_sparse(left, right, **kwargs):
    if PYARROW_WINDOWS_SPARSE_FILL_BROKEN:
        # Skipping assertion because conversion from arrow to pandas may be broken for old version of pyarrow
        # https://github.com/apache/arrow/issues/47234
        return
    assert_frame_equal_with_arrow(left, right, **kwargs)


def random_ascii_string(length: int) -> str:
    return "".join(random.choices(string.ascii_letters + string.digits, k=length))


def random_ascii_strings(count, max_length):
    return [random_ascii_string(random.randrange(max_length + 1)) for _ in range(count)]


def unicode_symbols():
    unicode_symbol = "\u00a0"  # start of latin extensions
    return "".join([chr(ord(unicode_symbol) + i) for i in range(100)])


def random_unicode_string(length: int) -> str:

    return "".join(random.choices(string.ascii_uppercase + unicode_symbols(), k=length))


@contextmanager
def arrow_string_read(enabled: bool):
    """Read strings back as the pandas arrow-backed ``str`` dtype (``future.infer_string``) or as ``object``.

    Use this around reads so writes keep the CI variant's ``future.infer_string`` setting. Skips when ``enabled``
    is requested on pandas that lacks either ``future.infer_string``
    (< 2.1) or the ``str`` dtype (StringDtype na_value, added in 2.3).
    """
    if enabled and not _ARROW_BACKED_STR_DTYPE_SUPPORTED:
        import pytest

        pytest.skip("pandas too old for the arrow-backed str dtype (StringDtype na_value, added in 2.3)")
    try:
        with pd.option_context("future.infer_string", enabled):
            yield
    except pd.errors.OptionError:
        # enabled=False on pandas < 2.1, where the option does not exist. enabled=True is skipped above.
        yield


def assert_null_string(value, is_str_dtype: bool):
    """Assert a missing string: ``np.nan`` under the arrow-backed ``str`` dtype, ``None`` under ``object``."""
    if is_str_dtype:
        assert value is not None and np.isnan(value), f"expected NaN, got {value!r}"
    else:
        assert value is None, f"expected None, got {value!r}"


def random_string(length: int):
    # (probably) Give a unicode string one time in three, we have special handling in C++ for unicode
    return random_unicode_string(length) if random.randint(0, 3) == 0 else random_ascii_string(length)


def random_strings_of_length(num, length, unique=False, kind="mixed"):
    kind = kind.lower()
    if kind == "ascii":
        out = [random_ascii_string(length) for _ in range(num)]
    elif kind == "unicode":
        out = [random_unicode_string(length) for _ in range(num)]
    elif kind == "mixed":
        out = [random_string(length) for _ in range(num)]
    else:
        raise ValueError(f"Unknown kind of strings: {kind}. Accepted values are: ascii, unicode, mixed")
    return list(set(out)) if unique else out


def random_strings_of_length_with_nan(num, length):
    return [np.nan if i % 3 == 1 else random_ascii_string(length) for i in range(num)]


def get_sample_dataframe(size=1000, seed=0, str_size=10):
    np.random.seed(seed)
    df = pd.DataFrame(
        {
            "uint8": random_integers(size, np.uint8),
            "strings": [random_string(str_size) for _ in range(size)],
            "uint16": random_integers(size, np.uint16),
            "uint32": random_integers(size, np.uint32),
            "uint64": random_integers(size, np.uint64),
            "int8": random_integers(size, np.int8),
            "int16": random_integers(size, np.int16),
            "int32": random_integers(size, np.int32),
            "int64": random_integers(size, np.int64),
            "float32": np.random.randn(size).astype(np.float32),
            "float64": np.arange(size, dtype=np.float64),
            "bool": np.random.randn(size) > 0,
        }
    )
    return df


def get_sample_dataframe_only_strings(size=1000, seed=0, num_cols=1):
    np.random.seed(seed)
    df = pd.DataFrame({"strings" + str(idx): [random_string(10) for _ in range(size)] for idx in range(num_cols)})
    return df


def get_sample_dataframe_no_strings(size=1000, seed=0):
    np.random.seed(seed)
    df = pd.DataFrame(
        {
            "uint8": random_integers(size, np.uint8),
            "uint16": random_integers(size, np.uint16),
            "uint32": random_integers(size, np.uint32),
            "uint64": random_integers(size, np.uint64),
            "int8": random_integers(size, np.int8),
            "int16": random_integers(size, np.int16),
            "int32": random_integers(size, np.int32),
            "int64": random_integers(size, np.int64),
            "float32": np.random.randn(size).astype(np.float32),
            "float64": np.arange(size, dtype=np.float64),
            "bool": np.random.randn(size) > 0,
        }
    )
    return df


def get_lib_by_name(lib_name, env, conf_path=_DEFAULT_ENVS_PATH):
    local_conf = ArcticFileConfig(env, conf_path)
    lib = local_conf[lib_name]
    return lib


@contextmanager
def config_context(name: str, value: int):
    initial = get_config_int(name)
    try:
        set_config_int(name, value)
        yield
    finally:
        if initial is not None:
            set_config_int(name, initial)
        else:
            unset_config_int(name)


@contextmanager
def config_context_multi(config: Dict[str, int]):
    """Call set_config_int for each entry in the dict."""
    initial = dict()
    try:
        for name, value in config.items():
            initial[name] = get_config_int(name)
            if value is None:
                unset_config_int(name)
            else:
                set_config_int(name, value)
        yield
    finally:
        for name, value in config.items():
            if name in initial and initial[name]:
                set_config_int(name, initial[name])
            else:
                unset_config_int(name)


class SegmentResidency:
    """View of the process-wide SegmentResidencyTracker counters."""

    @property
    def high_water(self) -> int:
        return segment_residency_high_water()

    @property
    def live(self) -> int:
        return segment_residency_live()


@contextmanager
def segment_residency_tracking() -> Iterator[SegmentResidency]:
    """Count segments decoded from storage by the processing pipeline that are resident in memory at once.

    Read `high_water` inside the block: the counters are reset on exit.

    Test-only instrumentation, disabled outside this block. Only `DecodeSliceTask` marks segments, so a plain read
    (which decodes straight into the output frame) counts nothing; this measures `QueryBuilder` reads and the other
    clause-pipeline entry points.
    """
    live = segment_residency_live()
    assert live == 0, f"counted segment leaked from an earlier block: live={live}"
    reset_segment_residency_tracking()
    set_segment_residency_tracking(True)
    try:
        yield SegmentResidency()
        # On a clean exit every read has completed and every clause has run, so the count is already zero. The poll
        # only covers a release landing on another thread as the read unwinds, hence the short deadline.
        gc.collect()
        deadline = time.time() + 2.0
        while segment_residency_live() != 0 and time.time() < deadline:
            time.sleep(0.01)
        assert segment_residency_live() == 0, f"segments still resident after the block: {segment_residency_live()}"
    finally:
        set_segment_residency_tracking(False)
        reset_segment_residency_tracking()


@contextmanager
def config_context_string(name: str, value: str):
    try:
        initial = get_config_string(name)
        set_config_string(name, value)
        yield
    finally:
        if initial is not None:
            set_config_string(name, initial)
        else:
            unset_config_string(name)


CustomThing = NamedTuple(
    "CustomThing",
    [
        ("custom_index", np.ndarray),
        ("custom_columns", List[AnyStr]),
        ("custom_values", List[np.ndarray]),
    ],
)


class TestCustomNormalizer(CustomNormalizer):
    def normalize(self, item, **kwargs):
        if isinstance(item, CustomThing):
            norm_meta = NormalizationMetadata.CustomNormalizerMeta()
            df = pd.DataFrame(index=item.custom_index, columns=item.custom_columns, data=item.custom_values)
            return df, norm_meta

    def denormalize(self, item: Any, norm_meta: NormalizationMetadata.CustomNormalizerMeta) -> Any:
        return CustomThing(custom_index=item.index, custom_columns=item.columns, custom_values=item.values)


class CustomClassSeparatorInStr:
    def __init__(self, n):
        self.n = n

    def __str__(self):
        return "CustomClass__str"

    def __repr__(self):
        return "CustomClass__repr"

    def __hash__(self):
        return self.n % 10

    def __eq__(self, other):
        return self.n == other.n


class CustomArray:
    def __init__(self, x, y, z):
        self._x = x
        self._y = y
        self._z = z

    def __eq__(self, other):
        return self._x == other._x and self._y == other._y and self._z == other._z


class CustomArrayNormalizer(CustomNormalizer):
    NESTED_STRUCTURE = True

    def normalize(self, item, **kwargs):
        if not isinstance(item, CustomArray):
            return None
        return [item._x, item._y, item._z], NormalizationMetadata.CustomNormalizerMeta()

    def denormalize(self, item, norm_meta):
        return CustomArray(*item)


class CustomDict(dict):
    pass


class CustomDictNormalizer(CustomNormalizer):
    NESTED_STRUCTURE = True

    def normalize(self, item, **kwargs):
        if not isinstance(item, CustomDict):
            return None
        return dict(item), NormalizationMetadata.CustomNormalizerMeta()

    def denormalize(self, item, norm_meta):
        return CustomDict(item)


def sample_dataframe(size=1000, seed=0):
    return get_sample_dataframe(size, seed)


def sample_dataframe_only_strings(size=1000, seed=0, num_cols=1):
    return get_sample_dataframe_only_strings(size, seed, num_cols)


def sample_dataframe_without_strings(size=1000, seed=0):
    return get_sample_dataframe_no_strings(size, seed)


def populate_db(version_store):
    df = sample_dataframe()
    version_store.write("symbol", df)
    version_store.write("pickled", {"a": 1}, pickle_on_failure=True)
    version_store.snapshot("mysnap")
    version_store.write("rec_norm", data={"a": np.arange(5), "b": np.arange(8), "c": None}, recursive_normalizers=True)


def random_integers(size, dtype, min_value: int = None, max_value: int = None):
    # We do not generate integers outside the int64 range
    iinfo = np.iinfo(dtype)
    platform_int_info = iinfo
    if min_value is None:
        min_value = max(iinfo.min, platform_int_info.min)
    if max_value is None:
        max_value = min(iinfo.max, platform_int_info.max)
    return np.random.randint(min_value, max_value, size=size, dtype=dtype)


def get_wide_dataframe(size=10000, seed=0):
    np.random.seed(seed)
    return pd.DataFrame(
        {
            "uint8": random_integers(size, np.uint8),
            "strings": [random_string(100) for _ in range(size)],
            "uint16": random_integers(size, np.uint16),
            "uint32": random_integers(size, np.uint32),
            "uint64": random_integers(size, np.uint64),
            "int8": random_integers(size, np.int8),
            "int16": random_integers(size, np.int16),
            "int32": random_integers(size, np.int32),
            "int64": random_integers(size, np.int64),
            "float32": np.random.randn(size).astype(np.float32),
            "float64": np.arange(size, dtype=np.float64),
            "bool": np.random.randn(size) > 0,
        }
    )


def get_pickle():
    return (
        list(random_integers(10000, np.uint32)),
        str(random_string(100)),
        {"a": list(random_integers(100000, np.int32))},
    )[np.random.randint(0, 2)]


def random_floats(num):
    return np.random.uniform(low=0.5, high=20.0, size=(num,))


def random_dates(num):
    base_date = np.datetime64("2017-01-01")
    offsets = np.random.randint(low=0, high=100, size=num)
    return base_date + offsets


def dataframe_for_date(dt, identifiers):
    length = len(identifiers)
    index = pd.MultiIndex.from_arrays([[dt] * length, identifiers])
    return pd.DataFrame(random_floats(length), index=index)


def get_symbols(lib, all_symbols=True):
    return sorted(lib.list_symbols(all_symbols=all_symbols))


def get_versions(lib, all_symbols=True):
    symbols = get_symbols(lib, all_symbols)
    versions_dict = dict()
    for sym in symbols:
        versions_list = lib.list_versions(sym)
        symbol_versions_dict = dict()
        for version in versions_list:
            symbol_versions_dict[version["version"]] = {k: version[k] for k in ["deleted", "snapshots"]}
        versions_dict[sym] = symbol_versions_dict
    return versions_dict


def get_snapshots(lib):
    return lib.list_snapshots()


def get_snapshot_versions(lib):
    snapshots = get_snapshots(lib)
    versions_dict = dict()
    for snapshot in snapshots.keys():
        snapshot_versions_list = lib.list_versions(snapshot=snapshot)
        snapshot_versions_dict = dict()
        for snapshot_version in snapshot_versions_list:
            snapshot_versions_dict[snapshot_version["symbol"]] = {
                k: snapshot_version[k] for k in ["version", "snapshots"]
            }
        versions_dict[snapshot] = snapshot_versions_dict
    return versions_dict


_WriteOpts = VersionStoreConfig.WriteOptions.DESCRIPTOR


def _calc_write_opt_one_ofs():
    for oneof in _WriteOpts.oneofs:
        for option in oneof.fields:
            if set(option.message_type.fields_by_name.keys()) == {"enabled"}:
                yield option.name


_WRITE_OPTION_ONE_OFS = tuple(_calc_write_opt_one_ofs())


def apply_lib_cfg(lib_cfg: LibraryDescriptor, cfg_dict: Mapping[str, Any]):
    """Used by library factory functions to apply configuration supplied as kwargs"""
    write_opts = lib_cfg.version.write_options
    for k, v in cfg_dict.items():
        if k in _WRITE_OPTION_ONE_OFS:
            setattr(getattr(write_opts, k), "enabled", v)
        elif k in _WriteOpts.fields_by_name:
            setattr(write_opts, k, v)
        elif k in VersionStoreConfig.DESCRIPTOR.fields_by_name:
            setattr(lib_cfg.version, k, v)
        elif k in VersionStoreConfig.MsgPack.DESCRIPTOR.fields_by_name:
            setattr(lib_cfg.version.msg_pack, k, v)
        elif k in LibraryDescriptor.DESCRIPTOR.fields_by_name:
            setattr(lib_cfg, k, v)
        else:
            raise NotImplementedError(k + " is not in the protobuf definitions")


def compare_version_data(source_lib, target_libs, versions):
    for symbol, symbol_versions in versions.items():
        for version, version_info in symbol_versions.items():
            source_vit = source_lib.read(symbol, as_of=version)
            for target_lib in target_libs:
                target_vit = target_lib.read(symbol, as_of=version)
                try:
                    compare_data(
                        source_vit.data,
                        source_vit.metadata,
                        target_vit.data,
                        target_vit.metadata,
                    )
                except AssertionError as e:
                    print("Version {} of symbol {} differs".format(version, symbol))
                    print("Source:\n{}".format(source_vit.data))
                    print("Target:\n{}".format(target_vit.data))
                    raise e


def compare_snapshot_data(source_lib, target_libs, snapshot_versions):
    for snapshot, symbol_versions in snapshot_versions.items():
        for symbol, version_info in symbol_versions.items():
            source_vit = source_lib.read(symbol, as_of=snapshot)
            for target_lib in target_libs:
                target_vit = target_lib.read(symbol, as_of=snapshot)
                try:
                    compare_data(
                        source_vit.data,
                        source_vit.metadata,
                        target_vit.data,
                        target_vit.metadata,
                    )
                except AssertionError as e:
                    print("Snapshot {} of symbol {} differs".format(snapshot, symbol))
                    print("Source:\n{}".format(source_vit.data))
                    print("Target:\n{}".format(target_vit.data))
                    raise e


def compare_data(source_data, source_metadata, target_data, target_metadata):
    if isinstance(source_data, pd.DataFrame):
        assert_frame_equal(source_data, target_data)
    else:
        # Recursive normalised symbol is a tuple of ndarrays
        assert len(source_data) == len(target_data)
        for idx in range(len(source_data)):
            assert np.allclose(source_data[idx], target_data[idx])
    assert source_metadata == target_metadata


def libraries_identical(source_lib, target_libs):
    # Assume if target_libs is not a list then it is a single library
    if not isinstance(target_libs, list):
        target_libs = [target_libs]
    with config_context("VersionMap.ReloadInterval", 0):
        symbols_source = get_symbols(source_lib)
        versions_source = get_versions(source_lib)
        snapshots_source = get_snapshots(source_lib)
        snapshot_versions_source = get_snapshot_versions(source_lib)

        for target_lib in target_libs:
            symbols_target = get_symbols(target_lib)
            if symbols_source != symbols_target:
                print("symbols_source != symbols_target")
                print("symbols_source {} : {}".format(source_lib, symbols_source))
                print("symbols_target {} : {}".format(target_lib, symbols_target))
                return False

            versions_target = get_versions(target_lib)
            if versions_source != versions_target:
                print("versions_source != versions_target")
                print("versions_source {} : {}".format(source_lib, versions_source))
                print("versions_target {} : {}".format(target_lib, versions_target))
                return False

            snapshots_target = get_snapshots(target_lib)
            if snapshots_source != snapshots_target:
                print("snapshots_source != snapshots_target")
                print("snapshots_source {} : {}".format(source_lib, snapshots_source))
                print("snapshots_target {} : {}".format(target_lib, snapshots_target))
                return False

            snapshot_versions_target = get_snapshot_versions(target_lib)
            if snapshot_versions_source != snapshot_versions_target:
                print("snapshot_versions_source != snapshots_target")
                print("snapshot_versions_source {} : {}".format(source_lib, snapshot_versions_source))
                print("snapshot_versions_target {} : {}".format(target_lib, snapshot_versions_target))
                return False

        compare_version_data(source_lib, target_libs, versions_source)
        compare_snapshot_data(source_lib, target_libs, snapshot_versions_source)
        return True


def make_dynamic(df, num_slices=10):
    cols = df.columns
    num_cols = len(cols)
    num_rows = len(df)
    rows_per_slice = int(num_rows / num_slices)
    rows_per_slice = 1 if rows_per_slice == 0 else rows_per_slice

    slices = []
    column_index = 0

    for step in range(0, num_rows, rows_per_slice):
        df_slice = df.iloc[step : step + rows_per_slice]
        col_to_drop_i = (column_index + 1) % num_cols
        if col_to_drop_i != 0:
            col_to_drop = cols[col_to_drop_i]
            df_slice = df_slice.drop(columns=[col_to_drop])
        column_index += 1
        slices.append(df_slice)

    expected = pd.concat(slices)
    return expected, slices


def regularize_dataframe(df):
    output = df.copy(deep=True)
    # Include "string" so the arrow-backed str dtype (future.infer_string) is filled with "" here, not
    # with 0 by the numeric fillna below (which raises for a str column).
    for col in output.select_dtypes(include=["object", "string"]).columns:
        output[col] = output[col].fillna("")

    # TODO remove this when filtering code returns NaN
    output.fillna(0, inplace=True)
    output = output.reindex(sorted(output.columns), axis=1)
    output = output.reset_index(drop=True)
    output = output.astype("float", errors="ignore")
    return output


@attr.s(slots=True, auto_attribs=True)
class BeforeAfterTimestamp:
    before: pd.Timestamp
    after: Optional[pd.Timestamp]


@contextmanager
def distinct_timestamps(lib: NativeVersionStore):
    """Ensures the timestamp used by ArcticDB operations before, during and leaving the context are all different.

    Yields
    ------
    BeforeAfterTimestamp
    """
    get_ts = lib.version_store.get_store_current_timestamp_for_tests
    before = get_ts()
    while get_ts() == before:
        time.sleep(0.000001)  # 1us - The worst resolution in our clock implementations
    out = BeforeAfterTimestamp(pd.Timestamp(before, unit="ns"), None)
    try:
        yield out
    finally:
        right_after = get_ts()
        while get_ts() == right_after:
            time.sleep(0.000001)
        out.after = pd.Timestamp(get_ts(), unit="ns")


@contextmanager
def random_seed_context():
    seed = os.getenv("ARCTICDB_RAND_SEED")
    state = random.getstate()
    if seed is not None:
        random.seed(int(seed))
    try:
        yield
    finally:
        random.setstate(state)


DYNAMIC_STRINGS_SUFFIX = "dynamic_strings"
FIXED_STRINGS_SUFFIX = "fixed_strings"


def read_modify_write_data(lib, symbol, query, date_range=None):
    dest_symbol = f"{symbol}_modified"
    lib._read_modify_write(symbol, query, dest_symbol, date_range=date_range)
    return lib.read(dest_symbol).data


def get_query_processing_functions(lib, symbol, arctic_query, date_range=None):
    """
    This added to ease testing of read_modify_write. It returns a list of functions which perform processing
    One is the standard read with a query builder, the other is a read_modify_write followed by a read of the newly
    created symbol. Functions that test the QueryBuilder such as generic_filter_test, generic_aggregation_test, etc...
    can iterate on the result array and test both methods for processing.
    """
    test_read_modify_write = os.getenv("ARCTICDB_TEST_READ_MODIFY_WRITE", "0") == "1"
    processing_functions = [lambda: lib.read(symbol, query_builder=arctic_query, date_range=date_range).data]
    if test_read_modify_write:
        processing_functions.append(lambda: read_modify_write_data(lib, symbol, arctic_query, date_range=date_range))
    return processing_functions


def generic_filter_test(lib, symbol, arctic_query, expected, read_string_dtype=False):
    query_processing_functions = get_query_processing_functions(lib, symbol, arctic_query)
    for processing in query_processing_functions:
        with arrow_string_read(read_string_dtype):
            received = processing()
        if not np.array_equal(expected, received):
            original_df = lib.read(symbol).data
            print(
                f"""Original df:\n{original_df}\nwith dtypes:\n{original_df.dtypes}\nquery:\n{arctic_query}"""
                f"""\nPandas result:\n{expected}\nArcticDB result:\n{received}"""
            )
            assert False


# For string queries, test both with and without dynamic strings, and with the query both optimised for speed and memory
def generic_filter_test_strings(lib, base_symbol, arctic_query, expected, read_string_dtype=False):
    for symbol in [f"{base_symbol}_{DYNAMIC_STRINGS_SUFFIX}", f"{base_symbol}_{FIXED_STRINGS_SUFFIX}"]:
        arctic_query.optimise_for_speed()
        generic_filter_test(lib, symbol, arctic_query, expected, read_string_dtype)
        arctic_query.optimise_for_memory()
        generic_filter_test(lib, symbol, arctic_query, expected, read_string_dtype)


def generic_filter_test_dynamic(lib, symbol, arctic_query, queried_slices):
    query_processing_functions = get_query_processing_functions(lib, symbol, arctic_query)
    for proccessing_function in query_processing_functions:
        received = proccessing_function()
        assert len(received) == sum([len(queried_slice) for queried_slice in queried_slices])
        start_row = 0
        arrays_equal = True
        for queried_slice in queried_slices:
            for col_name in queried_slice.columns:
                if not np.array_equal(
                    queried_slice[col_name], received[col_name].iloc[start_row : start_row + len(queried_slice)]
                ):
                    arrays_equal = False
            start_row += len(queried_slice)
        if not arrays_equal:
            original_df = lib.read(symbol).data
            print(
                f"""Original df (in ArcticDB, backfilled):\n{original_df}\nwith dtypes:\n{original_df.dtypes}\nquery:\n{arctic_query}"""
                f"""\nPandas result:\n{queried_slices}\nArcticDB result:\n{received}"""
            )
            assert False


# For string queries, test both with and without dynamic strings, and with the query both optimised for speed and memory
def generic_filter_test_strings_dynamic(lib, base_symbol, slices, arctic_query, pandas_query):
    queried_slices = []
    for slice in slices:
        try:
            queried_slices.append(slice.query(pandas_query))
        except UndefinedVariableError:
            # Might have edited out the query columns entirely
            pass
    for symbol in [f"{base_symbol}_{DYNAMIC_STRINGS_SUFFIX}", f"{base_symbol}_{FIXED_STRINGS_SUFFIX}"]:
        arctic_query.optimise_for_speed()
        generic_filter_test_dynamic(lib, symbol, arctic_query, queried_slices)
        arctic_query.optimise_for_memory()
        generic_filter_test_dynamic(lib, symbol, arctic_query, queried_slices)


# TODO: Replace with np.array_equal with equal_nan argument (added in 1.19.0)
def generic_filter_test_nans(lib, symbol, arctic_query, expected, output_format=OutputFormat.PANDAS):
    query_processing_functions = get_query_processing_functions(lib, symbol, arctic_query)
    for proccessing_function in query_processing_functions:
        received = proccessing_function()
        assert expected.shape == received.shape
        for col in expected.columns:
            expected_col = expected.loc[:, col]
            received_col = received.loc[:, col]
            for idx, expected_val in expected_col.items():
                received_val = received_col[idx]
                received_is_str_dtype = str(received_col.dtype) == "str"
                if isinstance(expected_val, str):
                    assert isinstance(received_val, str) and expected_val == received_val
                elif expected_val is None:
                    assert_null_string(received_val, received_is_str_dtype)
                elif np.isnan(expected_val):
                    # When reading as arrow `None` vs `NaN` information is lost. It's all stored as arrow `null`s
                    # which then is converted to pandas `None`s
                    assert_null_string(received_val, output_format == OutputFormat.PANDAS or received_is_str_dtype)


def generic_aggregation_test(lib, symbol, df, grouping_column, aggs_dict):
    expected = df.groupby(grouping_column).agg(aggs_dict)
    expected = expected.reindex(columns=sorted(expected.columns))
    q = QueryBuilder().groupby(grouping_column).agg(aggs_dict)
    query_processing_functions = get_query_processing_functions(lib, symbol, q)
    for proccessing_function in query_processing_functions:
        received = proccessing_function()
        received = received.reindex(columns=sorted(received.columns))
        received.sort_index(inplace=True)
        assert_frame_equal(expected, received, check_dtype=False)


def generic_named_aggregation_test(lib, symbol, df, grouping_column, aggs_dict, agg_dtypes=None):
    expected = df.groupby(grouping_column).agg(None, **aggs_dict)
    expected = expected.reindex(columns=sorted(expected.columns))
    if agg_dtypes is not None:
        assert expected.index.name == "grouping_column"
        expected.index = expected.index.astype(agg_dtypes["grouping_column"])
        del agg_dtypes["grouping_column"]
        for name, dtype in agg_dtypes.items():
            if pd.api.types.is_integer_dtype(dtype):
                expected[name] = expected[name].fillna(0)
        expected = expected.astype(agg_dtypes)
    q = QueryBuilder().groupby(grouping_column).agg(aggs_dict)
    query_processing_functions = get_query_processing_functions(lib, symbol, q)
    for proccessing_function in query_processing_functions:
        received = proccessing_function()
        received = received.reindex(columns=sorted(received.columns))
        received.sort_index(inplace=True)
        try:
            assert_frame_equal(expected, received, check_dtype=agg_dtypes is not None)
        except AssertionError as e:
            print(
                f"""Original df:\n{df}\nwith dtypes:\n{df.dtypes}\naggs dict:\n{aggs_dict}"""
                f"""\nPandas result:\n{expected}\n"ArcticDB result:\n{received}"""
                f"""\n{df.dtypes}"""
                f"""\n{expected.dtypes}"""
                f"""\n{received.dtypes}"""
                f"""\n{agg_dtypes}"""
            )
            raise e


def drop_inf_and_nan(df: pd.DataFrame) -> pd.DataFrame:
    return df[~df.isin([np.nan, np.inf, -np.inf]).any(axis=1)]


def drop_inf(df):
    return df[~df.isin([np.inf, -np.inf]).any(axis=1)]


def assert_dfs_approximate(left: pd.DataFrame, right: pd.DataFrame, check_dtype=False):
    """
    Checks if integer columns are exactly the same. For float columns checks if they are approximately the same.
    We can't guarantee the same order of operations for the floats thus numerical errors might appear.
    """
    message = f"{left.shape} != {right.shape}  ----  Left.index=[{left.index}], Right.index=[{right.index}]"
    assert left.shape == right.shape, message
    message = f"left.columns({left.columns}) != right.columns({right.columns})"
    assert left.columns.equals(right.columns), message
    # To avoid checking the freq member of the index as arctic does not fill it in
    message = f"left.index({left.index}) != right.index({right.index})"
    assert left.index.equals(right.index), message

    # Drop NaN an inf values because. Pandas uses Kahan summation algorithm to improve numerical stability.
    # Thus they don't consistently overflow to infinity. Discussion: https://github.com/pandas-dev/pandas/issues/60303
    left_no_inf = drop_inf(left)
    right_no_inf = drop_inf(right)

    check_equals_flags = {"check_dtype": check_dtype}
    if PANDAS_VERSION >= Version("1.1"):
        check_equals_flags["check_freq"] = False
    if PANDAS_VERSION >= Version("1.2"):
        check_equals_flags["check_flags"] = False
    for col in left_no_inf.columns:
        if pd.api.types.is_integer_dtype(left_no_inf[col].dtype) and pd.api.types.is_integer_dtype(
            right_no_inf[col].dtype
        ):
            pd.testing.assert_series_equal(left_no_inf[col], right_no_inf[col], **check_equals_flags)
        else:
            if PANDAS_VERSION >= Version("1.1"):
                check_equals_flags["rtol"] = 3e-4
                check_equals_flags["atol"] = 1e-6
            pd.testing.assert_series_equal(left_no_inf[col], right_no_inf[col], **check_equals_flags)


def create_resampler(data, rule, closed, label, offset=None, origin=None):
    if PANDAS_VERSION >= Version("1.1.0"):
        resample_args = {}
        if origin:
            resample_args["origin"] = origin
        if offset:
            resample_args["offset"] = offset
        return data.resample(rule, closed=closed, label=label, **resample_args)
    else:
        return data.resample(rule, closed=closed, label=label)


def expected_pandas_resample_generic(
    original_data,
    rule,
    aggregations,
    closed=None,
    label=None,
    offset=None,
    origin=None,
    drop_empty_buckets_for=None,
    expected_types=None,
):
    pandas_aggregations = (
        {**aggregations, "_bucket_size_": (drop_empty_buckets_for, "count")} if drop_empty_buckets_for else aggregations
    )

    resampler = create_resampler(original_data, rule, closed, label, offset, origin)
    try:
        expected = resampler.agg(None, **pandas_aggregations)
    except ValueError:
        bins = resampler.groups.keys()
        if len(bins) == 0:
            # This is due to a bug in Pandas https://github.com/pandas-dev/pandas/issues/44957
            # When none of the values fall in any bucket Pandas, the groups in the resampler are empty, and Pandas
            # throws ValueError. ArcticDB behaves reasonably and returns an empty DataFrame.
            # This seems possible only if the origin is end_day
            if expected_types is not None:
                _expected_types = copy.deepcopy(expected_types)
                _expected_types["_bucket_size_"] = np.uint64
            else:
                _expected_types = None
            expected = pd.DataFrame(
                {
                    col_name: np.array([], dtype=_expected_types[col_name] if _expected_types else None)
                    for col_name in pandas_aggregations
                },
                index=pd.DatetimeIndex([], name=original_data.index.name),
            )
        else:
            raise

    if drop_empty_buckets_for:
        expected = expected[expected["_bucket_size_"] > 0]
        expected.drop(columns=["_bucket_size_"], inplace=True)
    expected = expected.reindex(columns=sorted(expected.columns))

    if expected_types:
        for name, dtype in expected_types.items():
            if pd.api.types.is_integer_dtype(dtype):
                expected[name] = expected[name].fillna(0)
        expected = expected.astype(expected_types)
    return expected


def assert_resampled_dataframes_are_equal(resampled_by_arcticdb, resampled_by_pandas, check_dtype=False):
    has_float_column = any(pd.api.types.is_float_dtype(col_type) for col_type in list(resampled_by_pandas.dtypes))
    if has_float_column:
        assert_dfs_approximate(resampled_by_pandas, resampled_by_arcticdb, check_dtype=check_dtype)
    else:
        assert_frame_equal(resampled_by_pandas, resampled_by_arcticdb, check_dtype=check_dtype)


def generic_resample_test(
    lib,
    sym,
    rule,
    aggregations,
    data,
    date_range=None,
    closed=None,
    label=None,
    offset=None,
    origin=None,
    drop_empty_buckets_for=None,
    expected_types=None,
):
    """
    Perform a resampling in ArcticDB and compare it against the same query in Pandas.

    :param drop_empty_buckets_for: Will add additional aggregation column using the count aggregator. At the end of the
    aggregation query will remove all rows for which this newly added count aggregation is 0. Works only for int/uint
    columns. There is a similar function generic_resample_test_with_empty_buckets in
    python/tests/unit/arcticdb/version_store/test_resample.py which can drop empty buckets for all types of columns,
    but it cannot take parameters such as origin and offset.
    """
    # Pandas doesn't have a good date_range equivalent in resample, so just use read for that
    original_data = data if date_range is None else data.loc[date_range[0] : date_range[-1]]
    # Pandas 1.X needs None as the first argument to agg with named aggregators

    q = QueryBuilder()
    if origin:
        q = q.resample(rule, closed=closed, label=label, offset=offset, origin=origin).agg(aggregations)
    else:
        q = q.resample(rule, closed=closed, label=label, offset=offset).agg(aggregations)

    expected = expected_pandas_resample_generic(
        original_data, rule, aggregations, closed, label, offset, origin, drop_empty_buckets_for, expected_types
    )

    check_dtype = expected_types is not None

    query_processing_functions = get_query_processing_functions(lib, sym, q, date_range=date_range)
    for proccessing_function in query_processing_functions:
        received = proccessing_function()
        received = received.reindex(columns=sorted(received.columns))
        try:
            assert_resampled_dataframes_are_equal(received, expected, check_dtype=check_dtype)
        except AssertionError:
            if origin in ["end_day", "end"] and closed == "right":
                # Pandas has a bug https://github.com/pandas-dev/pandas/issues/62154
                # When end_day or end is used with right closed, and the first rows lie on the bucket, Pandas includes them in the
                # bucket, which is wrong since closed is right. We remove the first rows from the dataframe and run the
                # resampling again.

                resampler = create_resampler(original_data, rule, closed, "left", offset, origin)
                bins = list(resampler.groups.keys())
                if not bins:
                    # Pandas put nothing in any bucket, so this is not the boundary bug below.
                    raise
                first_bin = bins[0]
                rows_to_pop = 0
                while rows_to_pop < len(original_data) and original_data.index[rows_to_pop] == first_bin:
                    rows_to_pop += 1
                if rows_to_pop == 0:
                    # If there are no rows to be removed, then this is not the same issue.
                    raise
                original_data = original_data.tail(len(original_data) - rows_to_pop)
                expected = expected_pandas_resample_generic(
                    original_data,
                    rule,
                    aggregations,
                    closed,
                    label,
                    offset,
                    origin,
                    drop_empty_buckets_for,
                    expected_types,
                )
                assert_resampled_dataframes_are_equal(received, expected, check_dtype=check_dtype)
            else:
                raise


def equals(x, y):
    if isinstance(x, tuple) or isinstance(x, list):
        assert len(x) == len(y)
        for vx, vy in zip(x, y):
            equals(vx, vy)
    elif isinstance(x, dict):
        assert isinstance(y, dict)
        assert set(x.keys()) == set(y.keys())
        for k in x.keys():
            equals(x[k], y[k])
    elif isinstance(x, np.ndarray):
        assert isinstance(y, np.ndarray)
        assert np.allclose(x, y)
    elif isinstance(x, pd.DataFrame):
        assert isinstance(y, pd.DataFrame)
        assert_frame_equal(x, y)
    else:
        assert x == y


def is_pytest_running():
    """Check if code is currently running as part of a pytest test."""
    return "PYTEST_CURRENT_TEST" in os.environ


def common_sum_aggregation_dtype(left, right):
    if pd.api.types.is_signed_integer_dtype(left) and pd.api.types.is_signed_integer_dtype(right):
        return np.int64
    elif pd.api.types.is_unsigned_integer_dtype(left) and pd.api.types.is_unsigned_integer_dtype(right):
        return np.uint64
    elif (pd.api.types.is_signed_integer_dtype(left) and pd.api.types.is_unsigned_integer_dtype(right)) or (
        pd.api.types.is_unsigned_integer_dtype(left) and pd.api.types.is_signed_integer_dtype(right)
    ):
        return np.int64
    elif pd.api.types.is_bool_dtype(left) and pd.api.types.is_bool_dtype(right):
        return np.uint64
    else:
        return np.float64


def largest_numeric_type(dtype):
    """
    Given a dtype return a dtype of the same category (signed int, unsigned int, float) with the maximum supported by
    ArcticDB byte size.
    """
    if pd.api.types.is_float_dtype(dtype):
        return np.float64
    elif pd.api.types.is_signed_integer_dtype(dtype):
        return np.int64
    elif pd.api.types.is_unsigned_integer_dtype(dtype):
        return np.uint64
    return dtype


def is_numeric_type(dtype):
    return pd.api.types.is_integer_dtype(dtype) or pd.api.types.is_float_dtype(dtype)


def valid_common_type(left, right):
    """
    This is created to mimic the C++ has_valid_common_type function. It takes two numpy dtypes and returns a type able
    to represent both or None otherwise.

    This works only with numeric types (int, uint, float)
    """
    if left is None or right is None:
        return None
    left = np.dtype(left)
    right = np.dtype(right)
    if left == right:
        return left

    if pd.api.types.is_bool_dtype(left):
        if pd.api.types.is_bool_dtype(right):
            return left
        elif pd.api.types.is_integer_dtype(right) or pd.api.types.is_float_dtype(right):
            return None
        raise Exception(f"Unexpected right dtype: {right}")
    if pd.api.types.is_float_dtype(left):
        if pd.api.types.is_float_dtype(right) or pd.api.types.is_integer_dtype(right):
            return np.promote_types(left, right)
        elif pd.api.types.is_bool_dtype(right):
            return None
        raise Exception(f"Unexpected right dtype: {right}")
    elif pd.api.types.is_signed_integer_dtype(left):
        if pd.api.types.is_float_dtype(right) or pd.api.types.is_signed_integer_dtype(right):
            return np.promote_types(left, right)
        elif pd.api.types.is_unsigned_integer_dtype(right):
            # Numpy promotes int* and uint64 to float64. ArcticDB does not allow such promotion
            return None if right.itemsize >= 8 else np.promote_types(left, right)
        elif pd.api.types.is_bool_dtype(right):
            return None
        raise Exception(f"Unexpected right dtype: {right}")
    elif pd.api.types.is_unsigned_integer_dtype(left):
        if pd.api.types.is_float_dtype(right) or pd.api.types.is_unsigned_integer_dtype(right):
            return np.promote_types(left, right)
        elif pd.api.types.is_signed_integer_dtype(right):
            # Numpy promotes int* and uint64 to float64. ArcticDB does not allow such promotion
            return None if left.itemsize >= 8 else np.promote_types(left, right)
        elif pd.api.types.is_bool_dtype(right):
            return None
        raise Exception(f"Unexpected right dtype: {right}")
    elif pd.api.types.is_datetime64_any_dtype(left):
        if pd.api.types.is_datetime64_any_dtype(right):
            return np.promote_types(left, right)
        elif is_numeric_type(right) or pd.api.types.is_bool_dtype(right):
            return None
        raise Exception(f"Unexpected right dtype: {right}")
    raise Exception(f"Unexpected left dtype: {left}")


def expected_aggregation_type(aggregation, df_list, column_name):
    common_types = compute_common_type_for_columns_in_df_list(df_list)
    if aggregation == "count":
        return np.uint64
    elif aggregation == "mean":
        return np.float64
    elif aggregation == "sum":
        sum_column_types = [df[column_name].dtype for df in df_list if column_name in df.columns]
        return reduce(common_sum_aggregation_dtype, sum_column_types, sum_column_types[0])
    elif aggregation in ["min", "max", "first", "last"]:
        return common_types[column_name]
    else:
        raise Exception(f"Unknown aggregation type: {aggregation}.")


def compute_common_type_for_columns_in_df_list(df_list):
    common_types = {}
    for df in df_list:
        for col in df.columns:
            if col not in common_types:
                common_types[col] = np.dtype(df[col].dtype)
            else:
                common_types[col] = valid_common_type(common_types[col], np.dtype(df[col].dtype))
    return common_types


def compute_common_type_for_columns(segment_columns: List[dict]):
    """
    Takes a list of column/dtype dictionaries where each element of the list is a dictionary describing a segment. The
    keys of the dictionary are column names and the values are dtypes. A column is allowed to be missing from some
    segments. Returns a dictionary where the keys are column names and values are combined dtype. If a value is none
    this means that there are two segments holding a column with incompatible dtypes.
    """
    common_types = {}
    for columns in segment_columns:
        for name, dtype in columns.items():
            if name not in common_types:
                common_types[name] = np.dtype(dtype)
            else:
                common_types[name] = valid_common_type(common_types[name], np.dtype(dtype))
    return common_types


def assert_vit_equals_except_data(left, right):
    """
    Checks if two VersionedItem objects are equal disregarding differences in the data field. This is because when a
    write is performed the returned VersionedItem does not contain a data field.
    """
    assert left.symbol == right.symbol
    assert left.library == right.library
    assert left.version == right.version
    assert left.metadata == right.metadata
    assert left.host == right.host
    assert left.timestamp == right.timestamp


def assert_schema_match(left: pd.DataFrame, right: pd.DataFrame):
    assert left.index.name == right.index.name
    assert left.index.dtype == right.index.dtype
    assert left.columns.equals(right.columns)
    assert left.dtypes.equals(right.dtypes)


def _validate_merge_update_inputs(target: pd.DataFrame, source: pd.DataFrame, on: Optional[List[str]]) -> List[str]:
    """Validate inputs for merge_update and return the normalized `on` list."""
    if isinstance(target.index, pd.MultiIndex):
        is_datetime = isinstance(target.index.get_level_values(0), pd.DatetimeIndex)
    else:
        is_datetime = isinstance(target.index, pd.DatetimeIndex)

    # Row-range indexed DataFrames must specify at least one column to match on, since there's no meaningful index to
    # join on.
    if not is_datetime:
        assert on is not None and len(on) > 0, "Row range index requires at least one on column"

    if on is None:
        on = []

    # Verify all requested match columns exist in both DataFrames. For MultiIndex, on columns may also reference index
    # level names (since ArcticDB stores non-datetime index levels as regular columns internally).
    on_set = set(on)
    target_available = set(target.columns)
    source_available = set(source.columns)
    if isinstance(target.index, pd.MultiIndex):
        target_available |= set(target.index.names)
    if isinstance(source.index, pd.MultiIndex):
        source_available |= set(source.index.names)
    missing_target = on_set - target_available
    if missing_target:
        raise ValueError(f"Missing columns in target: {missing_target}")
    missing_source = on_set - source_available
    if missing_source:
        raise ValueError(f"Missing columns in source: {missing_source}")

    return on


def _prepare_merge_frames(
    target: pd.DataFrame, source: pd.DataFrame, merge_on: List[str], match_on_index: bool
) -> tuple:
    """Prepare copies of target and source for pd.merge.

    Promotes the datetime index into a regular column if match_on_index is True. Replaces None/NaN with a sentinel in
    object-typed key columns so pd.merge treats them as equal.

    Returns (target_merge, source_merge, merge_on).
    """
    # Work on copies so we can add helper columns without mutating the originals.
    target_merge = target.copy(deep=True)
    source_merge = source.copy(deep=True)

    # For datetime indexes, promote the index into a regular column so it can participate in pd.merge alongside any
    # user-specified match columns.
    if match_on_index:
        idx_col = "__merge_index__"
        # Pandas can change the resolution but arcticdb always works with ns
        target_merge[idx_col] = target.index.values.astype("datetime64[ns]")
        source_merge[idx_col] = source.index.values.astype("datetime64[ns]")
        merge_on = [idx_col] + merge_on

    # pd.merge treats NaN != NaN by default, so rows with None/NaN in key columns would never match. Replace them with
    # a unique sentinel object so they compare as equal. The sentinel can never collide with real data values.
    _na_sentinel = object()
    for c in merge_on:
        if target_merge[c].dtype == object:
            target_merge[c] = target_merge[c].fillna(_na_sentinel)
        if source_merge[c].dtype == object:
            source_merge[c] = source_merge[c].fillna(_na_sentinel)

    return target_merge, source_merge, merge_on


def _find_matching_rows(target_merge: pd.DataFrame, source_merge: pd.DataFrame, on: List[str]) -> pd.DataFrame:
    """Find matching row pairs between target and source via an inner join.

    Tags each frame with positional indices (__target_idx__, __source_idx__), then performs an inner merge on the
    columns in "on". Only key + position columns are included to avoid suffixed duplicates for shared value column
    names.

    Returns the merged DataFrame with __target_idx__ and __source_idx__ columns.
    """
    # Store original positional indices so we can trace back which rows matched after the merge reindexes the result.
    target_merge["__target_idx__"] = np.arange(len(target_merge))
    source_merge["__source_idx__"] = np.arange(len(source_merge))

    # Inner join on the columns in "on". Only rows present in both DataFrames are kept. We select only the columns in
    # "on" and position trackers to avoid creating suffixed duplicates for value columns that share names across target
    # and source.
    return pd.merge(target_merge[on + ["__target_idx__"]], source_merge[on + ["__source_idx__"]], on=on)


def _apply_updates(
    target: pd.DataFrame,
    source: pd.DataFrame,
    matching_rows: pd.DataFrame,
    update_columns: List[str],
) -> pd.DataFrame:
    """Apply source values to target at matched positions and restore dtypes.

    Validates that no target row is matched by multiple source rows, then overwrites each column not in "on" at matched
    positions.
    """
    result = target.copy(deep=True)

    if not matching_rows.empty:
        # Guard against ambiguous updates: if multiple source rows match the same target row, we can't decide which
        # source values to use.
        dup_targets = matching_rows.groupby("__target_idx__")["__source_idx__"].nunique()
        multi = dup_targets[dup_targets > 1]
        if not multi.empty:
            raise ValueError(f"Multiple source rows match the same target row. Target row is {multi.index[0]}")

        # Extract the parallel arrays of matched positions. target_indices[i] and source_indices[i] form a matched pair.
        target_indices = matching_rows["__target_idx__"].values
        source_indices = matching_rows["__source_idx__"].values

        # Overwrite each column not in "on" column in result at the matched target positions with the corresponding
        # source values.
        for col in update_columns:
            col_loc = result.columns.get_loc(col)
            result.iloc[target_indices, col_loc] = source.iloc[source_indices][col].values

    # Assignments via iloc can silently upcast dtypes (e.g. int -> float when NaN
    # is involved). Cast back to the original target dtypes to keep schema stable.
    for col in target.columns:
        result[col] = result[col].astype(target[col].dtype)

    return result


def _merge_update_multiindex(target: pd.DataFrame, source: pd.DataFrame, on: List[str]) -> pd.DataFrame:
    """Flatten MultiIndex, delegate to merge_update, reconstruct MultiIndex."""
    index_names = list(target.index.names)
    data_columns = list(target.columns)
    overlap = [col for col in data_columns if col and col in index_names]
    if len(overlap) > 0 and any(col in on for col in overlap):
        raise ValueError(
            f"Cannot perform merge_update on a DataFrame with MultiIndex columns that overlap with index. Overlap: {overlap}"
        )
    is_datetime_level0 = isinstance(target.index.get_level_values(0), pd.DatetimeIndex)

    # Save original dtypes for index levels being flattened.
    original_index_dtypes = {i: target.index.get_level_values(i).dtype for i in range(len(index_names))}

    # Flatten: keep level 0 as index if DatetimeIndex, reset the rest to regular columns.
    levels_to_reset = list(range(1, len(index_names))) if is_datetime_level0 else list(range(len(index_names)))
    flat_target = target.reset_index(level=levels_to_reset)
    flat_source = source.reset_index(level=levels_to_reset)
    flattened_cols = [c for c in flat_target.columns if c not in data_columns]

    # Restore dtypes that reset_index may have changed.
    for col, level in zip(flattened_cols, levels_to_reset):
        expected = original_index_dtypes[level]
        if flat_target[col].dtype != expected:
            flat_target[col] = flat_target[col].astype(expected)
        if flat_source[col].dtype != expected:
            flat_source[col] = flat_source[col].astype(expected)

    result = merge_update(flat_target, flat_source, on=on)

    # Reconstruct MultiIndex, restoring dtypes that set_index may change.
    result = result.set_index(flattened_cols, append=is_datetime_level0)
    levels = []
    for i in range(result.index.nlevels):
        values = result.index.get_level_values(i)
        if values.dtype != original_index_dtypes[i]:
            values = values.astype(original_index_dtypes[i])
        levels.append(values)
    result.index = pd.MultiIndex.from_arrays(levels, names=index_names)

    if len(result.columns) == 0:
        result.columns = target.columns

    return result


def merge_update(target: pd.DataFrame, source: pd.DataFrame, on: Optional[List[str]] = None) -> pd.DataFrame:
    """
    Special case of merge when the strategy is MergeStrategy(matched=update, not_matched_by_target=do_nothing)

    Source and target are expected to have the same set of columns.

    Parameters
    ----------
    target : pd.DataFrame
        The target DataFrame to merge into.
    source : pd.DataFrame
        The source DataFrame containing the new values.
    on : `Optional[List[str]]`, default=None
        A list of columns to match on. For datetime indexes, the index is always implicitly included regardless if the
        parameter is None or contains values. For row range indexes, at least one column must be specified and matching
        is done purely on column values using pd.merge (the row range index is not used for matching). When a row in
        source matches a row in target on all these columns, the row in target is updated with the values from source.
        For object dtype columns, None and np.nan are treated as equal for matching purposes.
        The original values in target are preserved (e.g., if target has None and source has np.nan, target keeps None).

    Returns
    -------
    Pandas DataFrame representing the target updated with the values from source.
    """
    on = _validate_merge_update_inputs(target, source, on)

    if isinstance(target.index, pd.MultiIndex):
        return _merge_update_multiindex(target, source, on)

    row_range_index_name = None
    if isinstance(target.index, pd.RangeIndex):
        row_range_index_name = target.index.name
        target = target.reset_index(drop=True)
        source = source.reset_index(drop=True)

    on_set = set(on)

    # Columns not in "on" are the ones we'll overwrite with source values.
    update_columns = [col for col in target.columns if col not in on_set]

    # If every column is in "on", there's nothing to update.
    if not update_columns:
        result = target.copy(deep=True)
        if row_range_index_name is not None:
            result.index.name = row_range_index_name
        return result

    # If `on` contains duplicates (e.g. ["city", "city", "state"]), pd.merge would treat them as separate join keys and
    # create suffixed columns (city_x, city_y). dict.fromkeys preserves order while removing duplicates.
    merge_on = list(dict.fromkeys(on))
    target_merge, source_merge, merge_on = _prepare_merge_frames(
        target, source, merge_on, match_on_index=isinstance(target.index, pd.DatetimeIndex)
    )

    matching_rows = _find_matching_rows(target_merge, source_merge, merge_on)

    result = _apply_updates(target, source, matching_rows, update_columns)
    if row_range_index_name is not None:
        result.index.name = row_range_index_name
    return result


def merge(
    target: pd.DataFrame,
    source: pd.DataFrame,
    strategy: MergeStrategy,
    on: Optional[List[str]] = None,
) -> pd.DataFrame:
    assert_schema_match(target, source)
    assert normalize_merge_strategy(strategy) == normalize_merge_strategy(
        MergeStrategy(matched="update", not_matched_by_target="do_nothing")
    ), f"Only update on matched is implemented but {strategy} was given"

    if normalize_merge_strategy(strategy) == normalize_merge_strategy(
        MergeStrategy(matched="update", not_matched_by_target="do_nothing")
    ):
        return merge_update(target, source, on)
    # TODO: Implement other merge strategies
    raise Exception(f"Merge strategy {strategy} not implemented")


def query_stats_operation_count(stats, operation, key_type):
    return stats.get("storage_operations", {}).get(operation, {}).get(key_type, {}).get("count", 0)


def min_rows_per_segment(rows_per_segment: int) -> int:
    """Lower bound on the number of rows the C++ ColumnReslicer can put in a single row slice when resegmenting,
    given a target of `rows_per_segment`. Mirrors cpp/arcticdb/column_store/column_reslicer.cpp."""
    return max((2 * rows_per_segment) // 3, 1)


def max_rows_per_segment(rows_per_segment: int) -> int:
    """Upper bound on the number of rows the C++ ColumnReslicer can put in a single row slice when resegmenting,
    given a target of `rows_per_segment`. Mirrors cpp/arcticdb/column_store/column_reslicer.cpp."""
    return max((4 * rows_per_segment) // 3, rows_per_segment + 1)


def assert_index_key_structure_static_schema(index_df: pd.DataFrame, rows_per_segment: int) -> None:
    max_slice = max_rows_per_segment(rows_per_segment)
    row_ranges = {}
    prev_col_range = None

    is_continuous_range = lambda lst: all(lst[i][0] == lst[i - 1][1] for i in range(1, len(lst)))
    is_row_range_size_within_bounds = lambda rr: 1 <= rr[1] - rr[0] <= max_slice

    for start_col, end_col, start_row, end_row in zip(
        index_df["start_col"], index_df["end_col"], index_df["start_row"], index_df["end_row"]
    ):
        col_range, row_range = (start_col, end_col), (start_row, end_row)
        row_ranges.setdefault(row_range, []).append(col_range)
        if col_range != prev_col_range:
            if prev_col_range is not None:
                # Non decreasing column major order
                assert col_range[0] == prev_col_range[1]
            prev_col_range = col_range

    if not row_ranges:
        return

    reference_col_slices = next(iter(row_ranges.values()))
    assert is_continuous_range(reference_col_slices)
    assert is_continuous_range(list(row_ranges.keys()))
    assert all(is_row_range_size_within_bounds(row_range) for row_range in row_ranges.keys())
    assert all(col_slices == reference_col_slices for col_slices in row_ranges.values())
