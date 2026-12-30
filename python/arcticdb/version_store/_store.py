"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import collections
import copy
from dataclasses import dataclass
import datetime
import inspect
import os
import sys
from warnings import warn
from collections import namedtuple

import pandas as pd
import numpy as np
import pytz
import re
import attr
import warnings
from datetime import datetime

from arcticdb.exceptions import NormalizationException

from numpy import datetime64
from pandas import Timestamp, Timedelta
from typing import Any, Optional, Union, List, Sequence, Tuple, Dict, Set, NamedTuple
import time

from arcticdb.dependencies import pyarrow as pa
from arcticdb.dependencies import polars as pl
from arcticdb.dependencies import _POLARS_AVAILABLE
from arcticc.pb2.descriptors_pb2 import IndexDescriptor, TypeDescriptor
from arcticdb_ext.version_store import (
    ArrowOutputConfig,
    CompactDataInfo,
    InternalPandasStringFormat,
    InternalArrowOutputFormat,
    PandasOutputConfig,
    RecordBatchData,
    AutoOutputConfig,
    SortedValue,
    StageResult,
)
from arcticc.pb2.storage_pb2 import LibraryConfig, EnvironmentConfigsMap
from arcticdb.preconditions import check
from arcticdb.supported_types import DateRangeInput, ExplicitlySupportedDates
from arcticdb.toolbox.library_tool import LibraryTool
from arcticdb.version_store.processing import QueryBuilder
from arcticdb.encoding_version import EncodingVersion
from arcticdb_ext import (
    get_config_int,
    get_all_config_int,
    set_all_config_int,
    get_all_config_string,
    set_all_config_string,
    get_all_config_double,
    set_all_config_double,
)
from arcticdb_ext.storage import (
    create_mem_config_resolver as _create_mem_config_resolver,
    LibraryIndex as _LibraryIndex,
    Library as _Library,
    OpenMode as _OpenMode,
    KeyType as _KeyType,
)
from arcticdb_ext.types import IndexKind
from arcticdb.version_store.read_result import ReadResult
from arcticdb_ext.version_store import IndexRange as _IndexRange
from arcticdb_ext.version_store import RowRange as _RowRange
from arcticdb_ext.version_store import PythonVersionStore as _PythonVersionStore
from arcticdb_ext.version_store import PythonVersionStoreReadQuery as _PythonVersionStoreReadQuery
from arcticdb_ext.version_store import PythonVersionStoreUpdateQuery as _PythonVersionStoreUpdateQuery
from arcticdb_ext.version_store import PythonVersionStoreReadOptions as _PythonVersionStoreReadOptions
from arcticdb_ext.version_store import PythonVersionStoreBatchReadOptions as _PythonVersionStoreBatchReadOptions
from arcticdb_ext.version_store import PythonVersionStoreVersionQuery as _PythonVersionStoreVersionQuery
from arcticdb_ext.version_store import DataError, KeyNotFoundInStageResultInfo
from arcticdb_ext.version_store import sorted_value_name, PreloadedIndexQuery as _PreloadedIndexQuery
from arcticdb_ext.version_store import ArrowOutputFrame, FloatMatching, MergeAction, TypePromotion, _modify_schema
from arcticdb.options import (
    RuntimeOptions,
    OutputFormat,
    resolve_output_format,
    ArrowOutputStringFormat,
    arrow_output_string_format_to_internal,
)
from arcticdb_ext.log import LogLevel as _LogLevel
from arcticdb.authorization.permissions import OpenMode
from arcticdb.exceptions import (
    ArcticDbNotYetImplemented,
    ArcticNativeException,
    MissingKeysInStageResultsError,
    ArcticDuplicateSymbolsInBatchException,
    SchemaException,
    UserInputException,
)
from arcticdb.flattener import Flattener
from arcticdb.log import version as log
from arcticdb.version_store._custom_normalizers import get_custom_normalizer, CompositeCustomNormalizer
from arcticdb.version_store._string_dtype import (
    _is_arrow_column,
    _use_pyarrow_strings_in_pandas,
    _use_python_strings_in_pandas,
)
from arcticdb.version_store._normalization import (
    PandasData,
    normalize_metadata,
    normalize_recursive_metastruct,
    denormalize_user_metadata,
    denormalize_dataframe,
    MsgPackNormalizer,
    CompositeNormalizer,
    FrameData,
    _IDX_PREFIX_LEN,
    get_timezone_from_metadata,
    _from_tz_timestamp,
    restrict_data_to_date_range_only,
    normalize_dt_range_to_ts,
    polars_series_name,
    _denormalize_columns_names,
    daterange_to_tuple,
)

TimeSeriesType = Union[pd.DataFrame, pd.Series]
from arcticdb.util._versions import PANDAS_VERSION
from packaging.version import Version
import arcticdb_ext as ae

from arcticdb.util.arrow import (
    convert_arrow_to_pandas_for_tests,
    NORMALIZABLE_PYARROW_TYPES,
    NORMALIZABLE_POLARS_TYPES,
)

IS_WINDOWS = sys.platform == "win32"

FlattenResult = namedtuple("FlattenResult", ["is_recursive_normalize_preferred", "metastruct", "to_write"])


class MergeStrategy(NamedTuple):
    matched: Union[MergeAction, str] = MergeAction.UPDATE
    not_matched_by_target: Union[MergeAction, str] = MergeAction.INSERT


def normalize_merge_action(action: Union[MergeAction, str]) -> MergeAction:
    if isinstance(action, MergeAction):
        return action
    check(isinstance(action, str), "Merge action must be either a string or a member of the MergeAction enum")

    action = action.lower()
    if action == "update":
        return MergeAction.UPDATE
    elif action == "insert":
        return MergeAction.INSERT
    elif action == "do_nothing":
        return MergeAction.DO_NOTHING
    else:
        raise ArcticNativeException(f"Invalid MergeAction: {action}. Must be one of: update, insert, do_nothing.")


def normalize_merge_strategy(strategy: MergeStrategy) -> MergeStrategy:
    return MergeStrategy(
        normalize_merge_action(strategy.matched), normalize_merge_action(strategy.not_matched_by_target)
    )


def normalize_float_matching(float_matching: str) -> FloatMatching:
    check(isinstance(float_matching, str), "float_matching must be a string")

    float_matching = float_matching.lower()
    if float_matching == "strict":
        return FloatMatching.STRICT
    elif float_matching == "permissive":
        return FloatMatching.PERMISSIVE
    else:
        raise ArcticNativeException(f"Invalid float_matching: {float_matching}. Must be one of: strict, permissive.")


def normalize_type_promotion(type_promotion: str) -> TypePromotion:
    check(isinstance(type_promotion, str), "type_promotion must be a string")

    type_promotion = type_promotion.lower()
    if type_promotion == "strict":
        return TypePromotion.STRICT
    elif type_promotion == "permissive":
        return TypePromotion.PERMISSIVE
    else:
        raise ArcticNativeException(f"Invalid type_promotion: {type_promotion}. Must be one of: strict, permissive.")


def resolve_defaults(
    param_name, proto_cfg, global_default, existing_value=None, uppercase=True, runtime_options=None, **kwargs
):
    """
    Precedence: existing_value > kwargs > runtime_defaults > env > proto_cfg > global_default

    Parameters
    ----------
    param_name: str
    proto_cfg
        Gets the param_name attribute of this object
        Most often is `self._write_options()` for the Protobuf write_options.
    global_default
        FUTURE: store this in a central location
    existing_value:
        The value already supplied to the caller
    uppercase
        If true (default), will look for `param_name.upper()` in OS environment variables; otherwise, the original
        case.
    runtime_options:
        The RuntimeOptions to use for the library.
        Uses the param_name attribute of runtime_options.
    kwargs
        For passing through the caller's kwargs in which we look for `param_name`
        *Deprecating: use `existing_value`*
    """

    if existing_value is not None:
        return existing_value

    param_value = kwargs.get(param_name)
    if param_value is not None:
        return param_value

    try:
        if runtime_options is not None:
            option_value = getattr(runtime_options, param_name)
            if option_value is not None:
                return option_value
    except AttributeError:
        pass

    env_name = param_name.upper() if uppercase else param_name
    env_value = os.getenv(env_name)
    if env_value is not None:
        return env_value not in ("", "0") and not env_value.lower().startswith("f")

    try:
        if proto_cfg is not None:
            config_value = getattr(proto_cfg, param_name)
            if config_value is not None:
                return config_value

    except AttributeError:
        pass

    return global_default


# auto_attribs=True breaks Cython-ising this code. As a result must manually create attr.ib instances.
@attr.s(slots=True, auto_attribs=False)
class VersionedItem:
    """
    Return value for many operations that captures the result and associated information.

    Attributes
    ----------
    library: str
        Library this result relates to.
    symbol: str
        Read or modified symbol.
    data: Any
        For data retrieval (read) operations, contains the data read.
        For data modification operations, the value might not be populated.
    version: int
        For data retrieval operations, the version the `as_of` argument resolved to. In the special case where no
        versions have been written yet, but data is being read exclusively from incomplete segments, this will be
        2^64-1.
        For data modification operations, the version the data has been written under.
    metadata: Any
        The metadata saved alongside `data`.
        Availability depends on the method used and may be different from that of `data`.
    host: Optional[str]
        Informational / for backwards compatibility.
    timestamp: Optional[int]
        The time in nanoseconds since epoch that this version was written. In the special case where no versions have
        been written yet, but data is being read exclusively from incomplete segments, this will be 0.
    """

    symbol: str = attr.ib()
    library: str = attr.ib()
    data: Any = attr.ib(repr=lambda d: "n/a" if d is None else str(type(d)))
    version: int = attr.ib()
    metadata: Any = attr.ib(default=None)
    host: Optional[str] = attr.ib(default=None)
    timestamp: Optional[int] = attr.ib(default=0)

    def __iter__(self):  # Backwards compatible with the old NamedTuple implementation
        warnings.warn("Don't iterate VersionedItem. Use attrs.astuple() explicitly", SyntaxWarning, stacklevel=2)
        return iter(attr.astuple(self))


@dataclass
class VersionedItemWithJoin:
    """
    Return type for operations that join multiple symbols together to produce a single output DataFrame.

    Attributes
    ----------
    versions: List[VersionedItem]
        The individual version information about the symbols that were joined together.
        The data field of these versioned items will be None.
    data: Any
        The joined together data.
    """

    versions: List[VersionedItem]
    data: Any


class ArcticReadGenerator:
    # TODO 13346982120: Is this pattern Pythonic? Or should a different object be returned by __iter__? The current
    # implementation is destructive, but is reusing an object of this class useful?
    # Also consider implementing __len__
    # This also only works with "range-based" for loops, not indexing, although this is probably for the best with the
    # read-ahead strategy
    # Add a docstring once form is finalized
    # TODO 13346982120: Consider returning pa.RecordBatchReader/pl.LazyFrame directly. See PR comments:
    # https://github.com/man-group/ArcticDB/pull/3540/files#r4827924236
    # https://github.com/man-group/ArcticDB/pull/3540/files#r4828034545
    # https://github.com/man-group/ArcticDB/pull/3540/files#r4828088452
    def __init__(self, nvs, generator_impl):
        self._nvs = nvs
        self._generator_impl = generator_impl
        self._read_result = None
        self._versioned_item = None

    def _ensure_read_result(self):
        if self._read_result is None:
            self._read_result = ReadResult(*self._generator_impl.read_result())
            self._versioned_item = VersionedItem(
                symbol=self._read_result.version.symbol,
                library=self._nvs._library.library_path,
                data=None,
                version=self._read_result.version.version,
                metadata=denormalize_user_metadata(self._read_result.udm, self._nvs._normalizer),
                host=self._nvs.env,
                timestamp=self._read_result.version.timestamp,
            )

    def versioned_item(self):
        self._ensure_read_result()
        return self._versioned_item

    def in_flight_rows(self):
        return self._generator_impl.in_flight_rows()

    def __iter__(self):
        return self

    def __next__(self):
        self._ensure_read_result()
        res = self._generator_impl.next()
        if res is None:
            raise StopIteration
        # TODO 13346982120: Generate the norm metadata once and reuse it across row-slices
        data, norm = res
        return self._nvs._adapt_frame_data(data, norm, self._read_result.sort_order)


def _env_config_from_lib_config(lib_cfg, env):
    cfg = EnvironmentConfigsMap()
    e = cfg.env_by_id[env]
    e.lib_by_path[lib_cfg.lib_desc.name].CopyFrom(lib_cfg.lib_desc)
    for sid in lib_cfg.lib_desc.storage_ids:
        e.storage_by_id[sid].CopyFrom(lib_cfg.storage_by_id[sid])
    return cfg


VersionQueryInput = Union[int, str, ExplicitlySupportedDates, None, _PreloadedIndexQuery]


def _normalize_dt_range(dtr: DateRangeInput) -> _IndexRange:
    start, end = normalize_dt_range_to_ts(dtr)
    return _IndexRange(start.value, end.value)


def _handle_categorical_columns(symbol, data, throw=True, operation_supports_categoricals=False):
    if isinstance(data, (pd.DataFrame, pd.Series)):
        categorical_columns = []
        if isinstance(data, pd.DataFrame):
            for column_name, dtype in data.dtypes.items():
                if dtype.name == "category":
                    categorical_columns.append(column_name)
        else:
            # Series
            if data.dtype.name == "category":
                categorical_columns.append(data.name)
        if len(categorical_columns) > 0:
            message = (
                "Symbol: {}\nDataFrame/Series contains categorical data, cannot append or update\nCategorical"
                " columns: {}".format(symbol, categorical_columns)
            )
            if throw and not operation_supports_categoricals:
                raise ArcticDbNotYetImplemented(message)
            elif not throw and not operation_supports_categoricals:
                log.warn(message)


_BATCH_BAD_ARGS: Dict[Any, Sequence[str]] = {}


def _check_batch_kwargs(batch_fun, non_batch_fun, kwargs: Dict):
    cached = _BATCH_BAD_ARGS.get(batch_fun, None)
    if not cached:
        batch_args = set(batch_fun.__code__.co_varnames[: batch_fun.__code__.co_argcount])
        none_args = set(non_batch_fun.__code__.co_varnames[: non_batch_fun.__code__.co_argcount])
        cached = _BATCH_BAD_ARGS[batch_fun] = none_args - batch_args
    union = cached & kwargs.keys()
    if union:
        log.warning("Using non-batch arguments {} with {}", union, batch_fun.__name__)


def _assume_true(name, kwargs):
    if name in kwargs and kwargs.get(name) is False:
        return False
    else:
        return True


def _assume_false(name, kwargs):
    if name not in kwargs or kwargs.get(name) is False:
        return False
    else:
        return True


def _has_physically_stored_index(norm):
    input_type = norm.WhichOneof("input_type")
    if input_type == "arrow":
        return norm.arrow.has_index
    if input_type in ("df", "series"):
        common = norm.df.common if input_type == "df" else norm.series.common
        index_type = common.WhichOneof("index_type")
        if index_type == "index":
            return common.index.is_physically_stored
        if index_type == "multi_index":
            return True
    return False


class NativeVersionStore:
    """
    NativeVersionStore objects provide access to ArcticDB libraries, enabling fundamental library operations
    such as list, reading and writing symbols (tables).
    """

    _warned_about_list_version_latest_only_and_snapshot: bool = False
    norm_failure_options_msg_write = (
        "Setting the pickle_on_failure parameter to True will allow the object to be written. However, many "
        "operations (such as date_range filtering and column selection) will not work on pickled data."
    )
    norm_failure_options_msg_append = "Data must be normalizable to be appended to existing data."
    norm_failure_options_msg_update = "Data must be normalizable to be used to update existing data."
    _valid_read_kwargs = frozenset(
        {
            "iterate_snapshots_if_tombstoned",
            "force_string_to_object",
            "output_format",
            "dynamic_schema",
            "set_tz",
            "allow_sparse",
            "incomplete",
            "arrow_string_format_default",
            "arrow_string_format_per_column",
        }
    )

    def __init__(self, library, env, lib_cfg=None, open_mode=OpenMode.DELETE, native_cfg=None, runtime_options=None):
        # type: (_Library, Optional[str], Optional[LibraryConfig], OpenMode)->None
        fail_on_missing = library.config.fail_on_missing_custom_normalizer if library.config is not None else False
        custom_normalizer = get_custom_normalizer(fail_on_missing)
        self._initialize(library, env, lib_cfg, custom_normalizer, open_mode, native_cfg, runtime_options)

    def _init_norm_failure_handler(self):
        self._normalizer = CompositeNormalizer(self._get_normalization_failure_handler())

    def _get_normalization_failure_handler(self):
        selected_normalization_failure_handler_id = (
            self._cfg.WhichOneof("norm_failure_handler") if self._cfg is not None else None
        )
        if not NativeVersionStore._is_normalization_failure_handler_allowed(selected_normalization_failure_handler_id):
            raise ArcticDbNotYetImplemented("No other normalization failure handler")
        normalization_failure_handler_options = (
            None
            if selected_normalization_failure_handler_id is None
            else getattr(self._cfg, selected_normalization_failure_handler_id, None)
        )
        return MsgPackNormalizer(normalization_failure_handler_options)

    @staticmethod
    def _is_normalization_failure_handler_allowed(normalization_failure_handler_id):
        allowed_normalization_failure_handlers = ["msg_pack"]
        return (
            normalization_failure_handler_id is None
            or normalization_failure_handler_id in allowed_normalization_failure_handlers
        )

    def _initialize(self, library, env, lib_cfg, custom_normalizer, open_mode, native_cfg=None, runtime_options=None):
        self._library = library
        self._cfg = library.config
        self.version_store = _PythonVersionStore(self._library)
        self.env = env or "local"
        self._lib_cfg = lib_cfg
        self._custom_normalizer = custom_normalizer
        self._init_norm_failure_handler()
        self._open_mode = open_mode
        self._native_cfg = native_cfg
        self._runtime_options = runtime_options
        # Testing configuration to read as ARROW but directly convert back to PANDAS.
        # This is useful to mass enable ARROW testing on existing PANDAS tests without much code changes
        self._test_convert_arrow_back_to_pandas = False

    def set_output_format(self, output_format: Union[OutputFormat, str]):
        if self._runtime_options is None:
            self._runtime_options = RuntimeOptions()
        self._runtime_options.set_output_format(output_format)

    def set_arrow_string_format_default(
        self, arrow_string_format_default: Union[ArrowOutputStringFormat, "pa.DataType"]
    ):
        if self._runtime_options is None:
            self._runtime_options = RuntimeOptions()
        self._runtime_options.set_arrow_string_format_default(arrow_string_format_default)

    def _set_output_format_for_pipeline_tests(self, output_format):
        self.set_output_format(output_format)
        if output_format == OutputFormat.PYARROW:
            self._test_convert_arrow_back_to_pandas = True

    @classmethod
    def create_store_from_lib_config(cls, lib_cfg, env, open_mode=OpenMode.DELETE, native_cfg=None):
        lib = cls.create_lib_from_lib_config(lib_cfg, env, open_mode, native_cfg)
        return cls(library=lib, lib_cfg=lib_cfg, env=env, open_mode=open_mode)

    @staticmethod
    def create_library_config(cfg, env, lib_name, encoding_version=EncodingVersion.V1):
        from arcticdb.version_store.helper import extract_lib_config

        lib_cfg = extract_lib_config(cfg.env_by_id[env], lib_name)
        lib_cfg.lib_desc.version.encoding_version = encoding_version
        return lib_cfg

    @classmethod
    def create_store_from_config(
        cls, cfg, env, lib_name, open_mode=OpenMode.DELETE, encoding_version=EncodingVersion.V1
    ):
        protobuf_cfg, native_cfg = NativeVersionStore.get_environment_cfg_and_native_cfg_from_tuple(cfg)
        lib_cfg = NativeVersionStore.create_library_config(
            protobuf_cfg, env, lib_name, encoding_version=encoding_version
        )
        lib = cls.create_lib_from_config((protobuf_cfg, native_cfg), env, lib_cfg.lib_desc.name, open_mode)
        return cls(library=lib, lib_cfg=lib_cfg, env=env, open_mode=open_mode, native_cfg=native_cfg)

    @staticmethod
    def create_lib_from_lib_config(lib_cfg, env, open_mode, native_cfg=None):
        envs_cfg = _env_config_from_lib_config(lib_cfg, env)
        cfg_resolver = _create_mem_config_resolver(envs_cfg)
        lib_idx = _LibraryIndex.create_from_resolver(env, cfg_resolver)
        return lib_idx.get_library(lib_cfg.lib_desc.name, _OpenMode(open_mode), native_cfg)

    @staticmethod
    def create_lib_from_config(cfg, env, lib_name, open_mode=OpenMode.DELETE):
        protobuf_cfg, native_cfg = NativeVersionStore.get_environment_cfg_and_native_cfg_from_tuple(cfg)
        cfg_resolver = _create_mem_config_resolver(protobuf_cfg)
        lib_idx = _LibraryIndex.create_from_resolver(env, cfg_resolver)
        return lib_idx.get_library(lib_name, _OpenMode(open_mode), native_cfg)

    @staticmethod
    def get_environment_cfg_and_native_cfg_from_tuple(cfgs):
        if isinstance(cfgs, tuple):
            return cfgs
        else:
            return cfgs, None

    def __setstate__(self, state):
        # Restore ConfigsMap before any library creation so that
        # settings like AWS.LogLevel are available when S3ApiInstance initializes.
        # Note: this merges into the process-wide ConfigsMap singleton rather than
        # replacing it. In spawn/forkserver children the singleton already has
        # values from env vars (set_config_from_env_vars runs on import), so the
        # merge adds back any values that were set via set_config_* in the parent.
        # Values from the pickle payload take precedence over existing entries.
        configs = state.get("configs_map")
        if configs:
            set_all_config_int(configs.get("int", {}))
            set_all_config_string(configs.get("string", {}))
            set_all_config_double(configs.get("double", {}))

        lib_cfg = LibraryConfig()
        lib_cfg.ParseFromString(state["lib_cfg"])
        custom_norm = CompositeCustomNormalizer([], False)
        custom_norm.__setstate__(state["custom_norm"])
        env = state["env"]
        open_mode = state["open_mode"]
        native_cfg = state["native_cfg"]
        self._initialize(
            library=NativeVersionStore.create_lib_from_lib_config(lib_cfg, env, open_mode, native_cfg),
            env=env,
            lib_cfg=lib_cfg,
            custom_normalizer=custom_norm,
            open_mode=open_mode,
            native_cfg=native_cfg,
        )
        if state.get("skip_df_consolidation"):
            self._normalizer.df.set_skip_df_consolidation()

    def __getstate__(self):
        return {
            "env": self.env,
            "lib_cfg": self._lib_cfg.SerializeToString(),
            "custom_norm": self._custom_normalizer.__getstate__() if self._custom_normalizer is not None else "",
            "open_mode": self._open_mode,
            "native_cfg": self._native_cfg,
            "configs_map": {
                "int": get_all_config_int(),
                "string": get_all_config_string(),
                "double": get_all_config_double(),
            },
            "skip_df_consolidation": getattr(self._normalizer.df, "_skip_df_consolidation", False),
        }

    def __repr__(self):
        return self.__str__()

    def __str__(self):
        return "{}: Library: {}, Primary Storage: {}.".format(
            self.__class__.__name__, self._lib_cfg.lib_desc.name, self.get_backing_store()
        )

    def get_backing_store(self):
        backing_store = ""
        try:
            primary_storage_id = self._lib_cfg.lib_desc.storage_ids[0]
            primary_backing_url = self._lib_cfg.storage_by_id[primary_storage_id].config.type_url
            storage_val = re.search("cxx.arctic.org/arcticc.pb2.(.*)_pb2.Config", primary_backing_url)
            backing_store = storage_val.group(1)
        except Exception as e:
            log.error("Could not get primary backing store for lib due to: {}".format(e))
        return backing_store

    @staticmethod
    def _raise_if_duplicate_symbols_in_batch(symbols: List[str]):
        symbol_counts = collections.defaultdict(int)
        for sym in symbols:
            symbol_counts[sym] += 1
        duplicated_symbols = [sym for sym, count in symbol_counts.items() if count > 1]
        if len(duplicated_symbols):
            raise ArcticDuplicateSymbolsInBatchException(
                f"Batch modification method received duplicate symbols {duplicated_symbols}"
            )

    def _try_normalize(
        self,
        symbol,
        dataframe,
        metadata,
        pickle_on_failure,
        dynamic_strings,
        coerce_columns,
        norm_failure_options_msg="",
        index_column=False,
        enable_python_native_pickling=None,
        **kwargs,
    ):
        dynamic_schema = resolve_defaults(
            "dynamic_schema", self._lib_cfg.lib_desc.version.write_options, False, **kwargs
        )
        empty_types = resolve_defaults("empty_types", self._lib_cfg.lib_desc.version.write_options, False)
        try:
            udm = normalize_metadata(metadata)
            opt_custom = self._custom_normalizer.normalize(dataframe)
            if opt_custom is not None:
                item, custom_norm_meta = opt_custom
                item, norm_meta = self._normalizer.normalize(
                    item,
                    pickle_on_failure=pickle_on_failure,
                    enable_python_native_pickling=enable_python_native_pickling,
                )
                norm_meta.custom.CopyFrom(custom_norm_meta)
            else:
                item, norm_meta = self._normalizer.normalize(
                    dataframe,
                    pickle_on_failure=pickle_on_failure,
                    dynamic_strings=dynamic_strings,
                    coerce_columns=coerce_columns,
                    dynamic_schema=dynamic_schema,
                    empty_types=empty_types,
                    index_column=index_column,
                    enable_python_native_pickling=enable_python_native_pickling,
                    **kwargs,
                )
        except ArcticDbNotYetImplemented as ex:
            log.debug(f"ArcticDbNotYetImplemented: data: \n{dataframe}, metadata: {metadata}")
            raise ArcticDbNotYetImplemented(
                f"Not supported: normalizing, symbol: {symbol}, Reason: {ex}, {norm_failure_options_msg}"
            )
        except Exception as ex:
            log.debug(f"ArcticNativeException: data: \n{dataframe}, metadata: {metadata}")
            raise ArcticNativeException(f"Error while normalizing symbol={symbol}, {ex}")

        if norm_meta is None:
            raise ArcticNativeException(f"Cannot normalize input {symbol}")

        return udm, item, norm_meta

    def _try_flatten(self, data, symbol):
        fl = Flattener()
        if fl.can_flatten(data):
            # Collect all normalized items and metadata for normalization to write.
            # No items to write can happen if the entire structure is msgpack serializable. eg: [1,2] doesn't
            # need to go through a multi key process as the msgpack normalizer can handle it as is.
            metastruct, to_write = fl.create_meta_structure(data, symbol)
            is_recursive_normalize_preferred = len(to_write) > 0
            return FlattenResult(is_recursive_normalize_preferred, metastruct, to_write)
        else:
            return FlattenResult(False, None, None)

    def _try_flatten_and_write_composite_object(
        self,
        symbol,
        data,
        metadata,
        pickle_on_failure,
        dynamic_strings,
        prune_previous,
        enable_python_native_pickling,
    ):
        is_recursive_normalize_preferred, metastruct, to_write = self._try_flatten(data, symbol)
        if is_recursive_normalize_preferred:
            items = []
            norm_metas = []
            for k, v in to_write.items():
                _, item, norm_meta = self._try_normalize(
                    k,
                    v,
                    None,
                    pickle_on_failure,
                    dynamic_strings,
                    None,
                    enable_python_native_pickling=enable_python_native_pickling,
                )
                items.append(item)
                norm_metas.append(norm_meta)
            normalized_udm = normalize_metadata(metadata)
            normalized_metastruct = normalize_recursive_metastruct(metastruct)
            vit_composite = self.version_store.write_versioned_composite_data(
                symbol,
                normalized_metastruct,
                list(to_write.keys()),
                items,
                norm_metas,
                normalized_udm,
                prune_previous,
            )
            return VersionedItem(
                symbol=vit_composite.symbol,
                library=self._library.library_path,
                version=vit_composite.version,
                metadata=metadata,
                data=None,
                host=self.env,
                timestamp=vit_composite.timestamp,
            )

    @staticmethod
    def _valid_item_type(item):
        return isinstance(item, PandasData) or (
            isinstance(item, list) and all(isinstance(el, RecordBatchData) for el in item)
        )

    @staticmethod
    def resolve_defaults(param_name, proto_cfg, global_default, existing_value=None, uppercase=True, **kwargs):
        return resolve_defaults(param_name, proto_cfg, global_default, existing_value, uppercase, **kwargs)

    def resolve_runtime_defaults(
        self, param_name, proto_cfg, global_default, existing_value=None, uppercase=True, **kwargs
    ):
        return resolve_defaults(
            param_name,
            proto_cfg,
            global_default,
            existing_value,
            uppercase,
            runtime_options=self._runtime_options,
            **kwargs,
        )

    def _write_options(self):
        return self._lib_cfg.lib_desc.version.write_options

    @staticmethod
    def _validate_kwargs(method, valid_kwargs, kwargs):
        if "dynamic_schema" in kwargs and "dynamic_schema" in valid_kwargs:
            log.warning(
                f"{method}() received 'dynamic_schema' parameter which overrides the library setting. "
                "Per-call dynamic_schema override is planned to be removed."
            )
        invalid_args = []
        for arg in kwargs.keys():
            if arg not in valid_kwargs:
                invalid_args.append(arg)
        if invalid_args:
            # Log formatting gets confused by curly braces in input string, hence the conversion to a list
            msg = f"{method} received invalid kwargs {invalid_args}. Supported kwargs are {sorted(list(valid_kwargs))}"
            if os.environ.get("ARCTICDB_DISABLE_KWARG_VALIDATION", None) == "1":
                log.warning(msg)
            else:
                raise ArcticNativeException(msg)

    def stage(
        self,
        symbol: str,
        data: Any,
        validate_index: bool = False,
        sort_on_index: bool = False,
        sort_columns: List[str] = None,
        index_column: bool = False,
        **kwargs,
    ):
        self._validate_kwargs("stage", {"norm_failure_options_msg"}, kwargs)
        norm_failure_options_msg = kwargs.get("norm_failure_options_msg", self.norm_failure_options_msg_write)
        _handle_categorical_columns(symbol, data, True, operation_supports_categoricals=True)
        udm, item, norm_meta = self._try_normalize(
            symbol,
            data,
            None,
            pickle_on_failure=False,
            dynamic_strings=True,
            coerce_columns=None,
            norm_failure_options_msg=norm_failure_options_msg,
            index_column=index_column,
        )
        if self._valid_item_type(item):
            return self.version_store.write_parallel(
                symbol, item, norm_meta, validate_index, sort_on_index, sort_columns
            )
        else:
            log.warning("The data could not be normalized to an ArcticDB format and has not been written")
            return None

    def _is_recursive_normalizers_enabled(self, **kwargs):
        return resolve_defaults(
            "recursive_normalizers",
            self._lib_cfg.lib_desc.version.write_options,
            global_default=False,
            uppercase=False,
            **kwargs,
        )

    def write(
        self,
        symbol: str,
        data: Any,
        metadata: Optional[Any] = None,
        prune_previous_version: Optional[bool] = None,
        pickle_on_failure: Optional[bool] = None,
        validate_index: bool = False,
        index_column: bool = False,
        **kwargs,
    ) -> Optional[VersionedItem]:
        """
        Write `data` to the specified `symbol`. If `symbol` already exists then a new version will be created to
        reference the newly written data. For more information on versions see the documentation for the `read`
        primitive.

        Pandas DataFrames, Pandas Series and Numpy NDArrays will be normalised into a common structure suitable for
        storage. Data that cannot be normalised can be written by pickling the data, however pickled data
        consumes more storage space, is less performant for reads and writes and does not support advanced query
        features. Pickling is therefore only supported via the `pickle_on_failure` flag.

        Normalised data will be divided into segments that are deduplicated against storage prior to write. As a result,
        if `data` contains only slight changes compared to pre-existing versions only the delta will be written.

        Note that `write` is not designed for multiple concurrent writers over a single symbol.

        Note: ArcticDB will use the 0-th level index of the Pandas DataFrame for its on-disk index.

        Any non-`DatetimeIndex` will converted into an internal `RowCount` index. That is, ArcticDB will assign each
        row a monotonically increasing integer identifier and that will be used for the index.

        Parameters
        ----------
        symbol : `str`
            Symbol name. Limited to 255 characters. The following characters are not supported in symbols:
            "*", "&", "<", ">"
        data : `Union[pd.DataFrame, pd.Series, np.array]`
            Data to be written.
        metadata : `Optional[Any]`, default=None
            Optional metadata to persist along with the symbol.
        prune_previous_version : `bool`, default=True
            Removes previous (non-snapshotted) versions from the database.
        pickle_on_failure: `bool`, default=False
            Pickle `data` if it can't be normalized.
        validate_index: bool, default=False
            If True, will verify that the index of `data` supports date range searches and update operations. This in effect tests that the data is sorted in ascending order.
            ArcticDB relies on Pandas to detect if data is sorted - you can call DataFrame.index.is_monotonic_increasing on your input DataFrame to see if Pandas believes the
            data to be sorted. For Arrow input data, ArcticDB checks the index column directly.
        index_column: bool, default=False
            Only applicable when data is a PyArrow Table or Polars DataFrame. If True, the first column
            is treated as the timeseries index.
        kwargs :
            passed through to the write handler

        Returns
        -------
        Optional[VersionedItem]
            Structure containing metadata and version number of the written symbol in the store.
            The data attribute will not be populated.

        Raises
        ------
        UnsortedDataException
            If data is unsorted, when validate_index is set to True.

        Examples
        --------

        >>> df = pd.DataFrame({'column': [5,6,7]})
        >>> lib.write("symbol", df, metadata={'my_dictionary': 'is_great'})
        >>> lib.read("symbol").data
           column
        0       5
        1       6
        2       7
        """
        self._validate_kwargs(
            "write",
            {
                "dynamic_strings",
                "parallel",
                "incomplete",
                "recursive_normalizers",
                "enable_python_native_pickling",
                "coerce_columns",
                "sparsify_floats",
                "norm_failure_options_msg",
            },
            kwargs,
        )
        proto_cfg = self._lib_cfg.lib_desc.version.write_options

        dynamic_strings = self._resolve_dynamic_strings(kwargs)

        pickle_on_failure = self._resolve_pickle_on_failure(
            self._cfg, global_default=False, existing_value=pickle_on_failure, **kwargs
        )
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version, **kwargs
        )
        parallel = resolve_defaults("parallel", proto_cfg, global_default=False, uppercase=False, **kwargs)
        incomplete = resolve_defaults("incomplete", proto_cfg, global_default=False, uppercase=False, **kwargs)
        recursive_normalizers = self._is_recursive_normalizers_enabled(**kwargs)
        enable_python_native_pickling = kwargs.get("enable_python_native_pickling", None)

        # TODO remove me when dynamic strings is the default everywhere
        if parallel:
            dynamic_strings = True

        coerce_columns = kwargs.get("coerce_columns", None)
        sparsify_floats = kwargs.get("sparsify_floats", False)
        norm_failure_options_msg = kwargs.get("norm_failure_options_msg", self.norm_failure_options_msg_write)

        _handle_categorical_columns(symbol, data, False, operation_supports_categoricals=True)

        log.debug(
            "Writing with pickle_on_failure={}, prune_previous_version={}, recursive_normalizers={}",
            pickle_on_failure,
            prune_previous_version,
            recursive_normalizers,
        )

        # Do a multi_key write if the structured is nested and is not trivially normalizable via msgpack.
        if recursive_normalizers:
            vit = self._try_flatten_and_write_composite_object(
                symbol,
                data,
                metadata,
                pickle_on_failure,
                dynamic_strings,
                prune_previous_version,
                enable_python_native_pickling,
            )
            if isinstance(vit, VersionedItem):
                return vit

        udm, item, norm_meta = self._try_normalize(
            symbol,
            data,
            metadata,
            pickle_on_failure,
            dynamic_strings,
            coerce_columns,
            norm_failure_options_msg,
            index_column,
            enable_python_native_pickling,
        )
        if self._valid_item_type(item):
            if parallel or incomplete:
                stacklevel = 3 if inspect.stack()[1].filename.endswith("arcticdb/version_store/library.py") else 2
                warn(
                    "Staging data with write() is deprecated. Use stage() instead.",
                    DeprecationWarning,
                    stacklevel=stacklevel,
                )
                self.version_store.write_parallel(symbol, item, norm_meta, validate_index, False, None)
                return None
            else:
                _log_warning_on_writing_empty_dataframe(data, symbol)
                vit = self.version_store.write_versioned_dataframe(
                    symbol, item, norm_meta, udm, prune_previous_version, sparsify_floats, validate_index
                )

            return self._convert_thin_cxx_item_to_python(vit, metadata)
        else:
            log.warning("The data could not be normalized to an ArcticDB format and has not been written")

    @staticmethod
    def _resolve_pickle_on_failure(proto_cfg, global_default, existing_value=None, uppercase=True, **kwargs):
        if existing_value is not None:
            return existing_value

        param_value = kwargs.get("pickle_on_failure")
        if param_value is not None:
            return param_value

        env_value = os.getenv("PICKLE_ON_FAILURE" if uppercase else "pickle_on_failure")
        if env_value is not None:
            return env_value not in ("", "0") and not env_value.lower().startswith("f")

        # For legacy reasons there were two protobuf fields with different names. use_norm_failure_handler_known_types
        # has a public API, so it is the correct one to check.
        if proto_cfg is not None:
            return proto_cfg.use_norm_failure_handler_known_types

        return global_default

    def _resolve_dynamic_strings(self, kwargs):
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        dynamic_strings = resolve_defaults("dynamic_strings", proto_cfg, global_default=True, **kwargs)
        if IS_WINDOWS:
            # Fixed size strings not implemented yet for Windows as Py_UNICODE_SIZE is 2 whereas on Linux it is 4
            if not dynamic_strings:
                log.debug(
                    "Windows only supports dynamic_strings=True, using dynamic strings despite configuration or kwarg"
                )
            dynamic_strings = True
        if self._test_convert_arrow_back_to_pandas:
            # Arrow output format doesn't support fixed width strings, so if we're testing arrow by converting to
            # pandas, we always use dynamic strings
            dynamic_strings = True
        return dynamic_strings

    def append(
        self,
        symbol: str,
        dataframe: TimeSeriesType,
        metadata: Optional[Any] = None,
        incomplete: bool = False,
        prune_previous_version: Optional[bool] = None,
        validate_index: bool = False,
        index_column: bool = False,
        compact_data: bool = False,
        **kwargs,
    ) -> Optional[VersionedItem]:
        # FUTURE: use @overload and Literal for the existence of the return value once we ditch Python 3.6
        """
        Appends the given data to the existing, stored data. Appends always appends along the index. A new version will
        be created to reference the newly-appended data. Append only accepts data for which the index of the first row
        is equal to or greater than the index of the last row in the existing data.

        Appends containing differing column sets to the existing data are only possible if the library has been
        configured to support dynamic schema.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        dataframe : `TimeSeriesType`
            Data to be appended.
        metadata : `Optional[Any]`, default=None
            Optional metadata to persist along with the new symbol version. Note that the metadata is
            not combined in any way with the metadata stored in the previous version. Additionally, metadata is not stored when incomplete=True
        prune_previous_version
            Removes previous (non-snapshotted) versions from the database.
        validate_index: bool, default=False
            If True, will verify that resulting symbol will support date range searches and update operations. This in effect tests that the previous version of the
            data and `data` are both sorted in ascending order. ArcticDB relies on Pandas to detect if data is sorted - you can call DataFrame.index.is_monotonic_increasing
            on your input DataFrame to see if Pandas believes the data to be sorted.  For Arrow input data, ArcticDB checks the index column directly.
        index_column: bool, default=False
            Only applicable when data is a PyArrow Table or Polars DataFrame. If True, the first column
            is treated as the timeseries index.
        compact_data: bool, default=False
            If False, the data being appended will be sliced and written to disk without consideration for how
            fragmented this may make the data.
            If True, the data will also be compacted at the same time (see the `compact_data` method for more details).
            Note that this will usually involve reading some data segments from disk and doing some in-memory
            processing, and so will generally be slower than when this argument is False. However, subsequent reads of
            the data will generally be faster.
        kwargs :
            passed through to the write handler

        Returns
        -------
        Optional[VersionedItem]
            Structure containing metadata and version number of the written symbol in the store.
            The data attribute will not be populated.

            Nothing is returned if `incomplete` is set because no new version will be written.

        Raises
        ------
        UnsortedDataException
            If data is unsorted, when validate_index is set to True.

        Examples
        --------

        >>> df = pd.DataFrame({'column': [1,2,3]}, index=pd.date_range(start='1/1/2018', end='1/3/2018'))
        >>> df
                    column
        2018-01-01       1
        2018-01-02       2
        2018-01-03       3
        >>> lib.write("symbol", df)
        >>> to_append_df = pd.DataFrame({'column': [4,5,6]}, index=pd.date_range(start='1/4/2018', end='1/6/2018'))
        >>> to_append_df
                    column
        2018-01-04       4
        2018-01-05       5
        2018-01-06       6
        >>> lib.append("symbol", to_append_df)
        >>> lib.read("symbol").data
                    column
        2018-01-01       1
        2018-01-02       2
        2018-01-03       3
        2018-01-04       4
        2018-01-05       5
        2018-01-06       6
        """
        self._validate_kwargs(
            "append",
            {
                "dynamic_strings",
                "coerce_columns",
                "write_if_missing",
            },
            kwargs,
        )

        dynamic_strings = self._resolve_dynamic_strings(kwargs)
        coerce_columns = kwargs.get("coerce_columns", None)

        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version, **kwargs
        )

        _handle_categorical_columns(symbol, dataframe)

        udm, item, norm_meta = self._try_normalize(
            symbol,
            dataframe,
            metadata,
            False,
            dynamic_strings,
            coerce_columns,
            self.norm_failure_options_msg_append,
            index_column=index_column,
        )

        write_if_missing = kwargs.get("write_if_missing", True)

        if self._valid_item_type(item):
            if incomplete:
                # Note that the V2 API has never called append with the incomplete kwarg, so we don't need the
                # stacklevel switching behaviour
                warn(
                    "Staging data with append() is deprecated. Use stage() instead.",
                    DeprecationWarning,
                    stacklevel=2,
                )
                self.version_store.write_parallel(symbol, item, norm_meta, validate_index, False, None)
            else:
                call_time = time.time_ns()
                vit = self.version_store.append(
                    symbol,
                    item,
                    norm_meta,
                    udm,
                    write_if_missing,
                    prune_previous_version,
                    validate_index,
                    compact_data,
                )
                # This is a heuristic to check for the case of using append call to write an empty dataframe in that
                # case we want to warn users that the processing pipeline might not work as expected. There are two
                # cases when the version is 0 either a new symbol was created by this call or there was an existing
                # symbol with version 0 and the input dataframe was empty, which makes the append a noop. That is
                # why the call_time is used to check if the symbol creation time was after the call to append in the
                # C++ layer.
                if vit.version == 0 and write_if_missing and vit.timestamp >= call_time:
                    _log_warning_on_writing_empty_dataframe(dataframe, symbol)
                return self._convert_thin_cxx_item_to_python(vit, metadata)

    def update(
        self,
        symbol: str,
        data: TimeSeriesType,
        metadata: Any = None,
        date_range: Optional[DateRangeInput] = None,
        upsert: bool = False,
        prune_previous_version: Optional[bool] = None,
        **kwargs,
    ) -> VersionedItem:
        """
        Overwrites existing symbol data with the contents of `data`. The entire range between the first and last index
        entry in `data` is replaced in its entirety with the contents of `data`, adding additional index entries if
        required. `update` only operates over the outermost index level - this means secondary index rows will be
        removed if not contained in `data`.

        Both the existing symbol version and `data` must be timeseries-indexed. The first column of PyArrow or Polars
        `data` is used as its timeseries index.

        Update is idempotent.

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        data: `TimeSeriesType`
            Timeseries indexed data to use for the update.
        metadata: `Any`, default=None
            Optional metadata to persist along with the new symbol version. Note that the metadata is
            not combined in any way with the metadata stored in the previous version.
        date_range: None, or one of the types in DateRangeInput
            If a range is specified, the existing data within that range is cleared and overwritten by data. This allows
            the user to update a subset of the original data. Note that date_range is end-inclusive, and if either the
            start or end is None, the range becomes open-ended on that side. If date_range is narrower than data, rows
            of data outside date_range are ignored. If date_range is wider than data, index entries within date_range
            not covered by data are removed as well. date_range and data must both be timezone-aware or both
            timezone-naive; they can use different zones, since the comparison is against the underlying instants
            rather than local time.
        upsert: bool, default=False
            If True, will write the data even if the symbol does not exist.
        prune_previous_version
            Removes previous (non-snapshotted) versions from the database.

        Returns
        -------
        VersionedItem
            Structure containing metadata and version number of the written symbol in the store.
            The data attribute will be None.

        Examples
        --------

        >>> df = pd.DataFrame({'column': [1,2,3,4]}, index=pd.date_range(start='1/1/2018', end='1/4/2018'))
        >>> df
                    column
        2018-01-01       1
        2018-01-02       2
        2018-01-03       3
        2018-01-04       4
        >>> lib.write("symbol", df)
        >>> update_df = pd.DataFrame({'column': [400, 50]}, index=pd.date_range(start='1/1/2018', end='1/3/2018', freq='2D'))
        >>> update_df
                    column
        2018-01-01     400
        2018-01-03      40
        >>> lib.update("symbol", update_df)
        >>> lib.read("symbol").data  # Note that 2018-01-02 is removed despite not being part of `update_df`
                    column
        2018-01-01     400
        2018-01-03      40
        2018-01-04       4
        """
        self._validate_kwargs(
            "update",
            {
                "dynamic_strings",
                "dynamic_schema",
                "coerce_columns",
            },
            kwargs,
        )

        update_query = _PythonVersionStoreUpdateQuery()
        dynamic_strings = self._resolve_dynamic_strings(kwargs)
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        dynamic_schema = resolve_defaults("dynamic_schema", proto_cfg, False, **kwargs)
        coerce_columns = kwargs.get("coerce_columns", None)

        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version, **kwargs
        )

        data = self._apply_date_range_to_update_query(data, date_range, update_query)
        _handle_categorical_columns(symbol, data)

        udm, item, norm_meta = self._try_normalize(
            symbol,
            data,
            metadata,
            False,
            dynamic_strings,
            coerce_columns,
            self.norm_failure_options_msg_update,
            index_column=True,
        )

        if self._valid_item_type(item):
            call_time = time.time_ns()
            vit = self.version_store.update(
                symbol, update_query, item, norm_meta, udm, upsert, dynamic_schema, prune_previous_version
            )
            # This is a heuristic to check for using update to write an empty dataframe in that case we want to warn
            # users that the processing pipeline might not work as expected. There are two cases when the version is
            # 0 either a new symbol was created by this call or there was an existing symbol with version 0 and the
            # input dataframe was empty, which makes the update a noop. That is why the call_time is used to check
            # if the symbol creation time was after the call to append in the C++ layer.
            if vit.version == 0 and upsert and vit.timestamp >= call_time:
                _log_warning_on_writing_empty_dataframe(data, symbol)
            return self._convert_thin_cxx_item_to_python(vit, metadata)

    def _apply_date_range_to_update_query(
        self,
        data: TimeSeriesType,
        date_range: Optional[DateRangeInput],
        update_query: _PythonVersionStoreUpdateQuery,
    ) -> TimeSeriesType:
        """
        Parameters
        ----------
        data: `TimeSeriesType`
            Time series to filter by date range
        date_range: `Optional[DateRangeInput]`
            The interval used to filter data
        update_query: `_PythonVersionStoreUpdateQuery`
            The query passed to the update function. Will be modified if date_range is not None

        Returns
        -------
        Data filtered by date_range if date_range is not None or unmodified data otherwise
        """
        if date_range is not None:
            is_index_timezone_aware = is_dataframe_index_tz_aware(data)
            start, end = daterange_to_tuple(date_range)
            is_date_range_timezone_aware = False
            if start and getattr(start, "tzinfo", None) is not None:
                is_date_range_timezone_aware = True
                if end and getattr(end, "tzinfo", None) is None:
                    raise SchemaException(
                        "Both date_range members must be timezone aware or both must be timezone naive."
                    )
            if end and getattr(end, "tzinfo", None) is not None:
                is_date_range_timezone_aware = True
                if start and getattr(start, "tzinfo", None) is None:
                    raise SchemaException(
                        "Both date_range members must be timezone aware or both must be timezone naive."
                    )
            if (start is not None or end is not None) and is_date_range_timezone_aware != is_index_timezone_aware:
                raise SchemaException(
                    "When passing date_range parameter to update either both the date_range and the index of the data must be timezone aware or both must be timezone naive."
                )
            normalized_start, normalized_end = normalize_dt_range_to_ts(date_range)
            update_query.row_filter = _IndexRange(normalized_start.value, normalized_end.value)
            return restrict_data_to_date_range_only(data, start=normalized_start, end=normalized_end)
        return data

    def _batch_update_internal(
        self,
        symbols: List[str],
        data_vector: List[TimeSeriesType],
        metadata_vector: List[Any],
        date_range_vector: List[Optional[Tuple[Optional[Timestamp], Optional[Timestamp]]]],
        prune_previous_version: bool = None,
        upsert: bool = False,
    ):
        self._raise_if_duplicate_symbols_in_batch(symbols)
        update_queries = [_PythonVersionStoreUpdateQuery() for _ in range(len(symbols))]
        for i in range(len(data_vector)):
            data_vector[i] = self._apply_date_range_to_update_query(
                data_vector[i], date_range_vector[i], update_queries[i]
            )
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version
        )
        # Batch update is available only via V2 Library API. Dynamic Strings are always on in it
        dynamic_strings = True
        udms, items, norm_metas, metadata_vector = self._generate_batch_vectors_for_modifying_operations(
            symbols,
            data_vector,
            metadata_vector,
            dynamic_strings,
            False,
            self.norm_failure_options_msg_update,
            index_column_vector=len(symbols) * [True],
        )
        call_time = time.time_ns()
        cxx_versioned_items = self.version_store.batch_update(
            symbols, items, norm_metas, udms, update_queries, prune_previous_version, upsert
        )
        result = self._convert_cxx_batch_results_to_python(cxx_versioned_items, metadata_vector)
        for idx, item in enumerate(result):
            # This is a heuristic to check for the case of using update call to write an empty dataframe in that case we
            # want to warn users that the processing pipeline might not work as expected. Calling update with an empty
            # dataframe might create a new version if upsert is true and there is no live version on disk. If the input
            # is empty and there's a live version or write_if_missing is False the update is a noop. Since there's no
            # cheap way of checking if there's a live version, call_time is used to check if the symbol creation time
            # was after the call to update in the C++ layer.
            if isinstance(item, VersionedItem) and upsert and item.timestamp >= call_time:
                _log_warning_on_writing_empty_dataframe(data_vector[idx], symbols[idx])
        return result

    def create_column_stats_experimental(
        self,
        symbol: str,
        as_of: Optional[VersionQueryInput] = None,
        date_range: Optional[DateRangeInput] = None,
        row_range: Optional[Tuple[Optional[int], Optional[int]]] = None,
    ) -> None:
        """
        Calculates MINMAX column statistics for each row-slice for the given symbol. In the future, these
        statistics will be used by `QueryBuilder` filtering operations to reduce the number of data segments read out
        of storage.

        MINMAX stats are built for every column whose dtype is numeric (uint/int/float/bool) or a UTC nanosecond
        timestamp. This covers data columns, the primary index and every inner multiindex index level.

        Stats for row slices that fall entirely outside `date_range`/`row_range` are preserved. Every row slice the
        range intersects is recomputed. Omitting both `date_range` and `row_range` recomputes stats for the whole symbol.

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.
        date_range: `Optional[DateRangeInput]`, default=None
            Only recompute stats for row slices intersecting this range. Requires a sorted timestamp index.
            Only one of `date_range` or `row_range` can be provided.
        row_range : `Optional[Tuple[Optional[int], Optional[int]]]`, default=None
            Only recompute stats for row slices intersecting this range. Accepts negative indices, with the same
            semantics as the `row_range` argument to `read`. Either end may be `None`, meaning the start or the end
            of the symbol. Only one of `date_range` or `row_range` can be provided.

        Returns
        -------
        None
        """
        version_query = self._get_version_query(as_of)
        read_query = self._get_read_query(date_range=date_range, row_range=row_range, columns=None, query_builder=None)
        self.version_store.create_column_stats_version(symbol, version_query, read_query)

    def drop_column_stats_experimental(self, symbol: str, as_of: Optional[VersionQueryInput] = None) -> None:
        """
        Deletes all column statistics for the given symbol.

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        None
        """
        version_query = self._get_version_query(as_of)
        self.version_store.drop_column_stats_version(symbol, version_query)

    def read_column_stats_experimental(
        self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs
    ) -> "pa.Table":
        """
        Read all the column statistics data that has been generated for the given symbol.

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `pyarrow.Table`
            Table representing the stored column statistics for each row-slice in a human-readable format.
        """
        version_query = self._get_version_query(as_of, **kwargs)
        read_result = ReadResult(*self.version_store.read_column_stats_version(symbol, version_query))
        return self._arrow_output_frame_to_table(read_result.frame_data)

    def get_column_stats_info_experimental(
        self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs
    ) -> Dict[str, Set[str]]:
        """
        Read the column statistics dictionary for the given symbol.

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `Dict[str, Set[str]]`
            A dict from column names to sets of column stats that have been generated for that column.
        """
        version_query = self._get_version_query(as_of, **kwargs)
        return self.version_store.get_column_stats_info_version(symbol, version_query).to_map()

    def trim(self) -> None:
        """
        Calls trim on the allocator of the underlying version_store
        Should be called after gc.collect() to remove any reference cycles
        """
        self.version_store.trim()

    def batch_read(
        self,
        symbols: List[str],
        as_ofs: Optional[List[VersionQueryInput]] = None,
        date_ranges: Optional[List[Optional[DateRangeInput]]] = None,
        row_ranges: Optional[List[Optional[Tuple[int, int]]]] = None,
        query_builder: Optional[Union[QueryBuilder, List[QueryBuilder]]] = None,
        columns: Optional[List[List[str]]] = None,
        arrow_string_format_default: Optional[Union[ArrowOutputStringFormat, "pa.DataType"]] = None,
        arrow_string_format_per_column: Optional[Dict[str, Union[ArrowOutputStringFormat, "pa.DataType"]]] = None,
        per_symbol_arrow_string_format_default: Optional[
            List[Optional[Union[ArrowOutputStringFormat, "pa.DataType"]]]
        ] = None,
        per_symbol_arrow_string_format_per_column: Optional[
            List[Optional[Dict[str, Union[ArrowOutputStringFormat, "pa.DataType"]]]]
        ] = None,
        **kwargs,
    ) -> Dict[str, VersionedItem]:
        """
        Reads multiple symbols in a batch fashion. This is more efficient than making multiple `read` calls in succession
        as some constant-time operations can be executed only once rather than once for each element of `symbols`.

        Parameters
        ----------
        symbols: `List[str]`
            List of symbols to read
        as_ofs: `Optional[List[VersionQueryInput]]`, default=None
            List of version queries. See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.
        date_ranges: `Optional[List[Optional[DateRangeInput]]]`, default=None
            List of date ranges to filter the symbols.
            i-th entry corresponds to i-th element of `symbols`.
        row_ranges : `Optional[List[Tuple[Optional[int], Optional[int]]]]`, default=None
            Row range to read data for. Inclusive of the lower bound, exclusive of the upper bound.
            Leaving either element as None leaves that side of the range open-ended. For example (5, None) would
            include everything from the 5th row onwards.
            i-th entry corresponds to i-th element of `symbols`.
        columns: `List[List[str]]`, default=None
            Which columns to return for a dataframe.
            i-th entry restricts columns for the i-th element in `symbols`.
        query_builder: `Optional[Union[QueryBuilder, List[QueryBuilder]]]`, default=None
            Either a single QueryBuilder object to apply to all of the dataframes before they are
            returned, or a list of QueryBuilder objects of the same length as the symbols list.
            For more information see the documentation for the QueryBuilder class.
            i-th entry corresponds to i-th element of `symbols`.
        arrow_string_format_default: Optional[Union[ArrowOutputStringFormat, "pa.DataType"]], default=None
            String column format when using `PYARROW` or `POLARS` output formats. Serves as the default for the entire batch.
            See `ArrowOutputStringFormat` documentation for details on available string formats.
        arrow_string_format_per_column: Optional[Dict[str, Union[ArrowOutputStringFormat, "pa.DataType"]]], default=None
            Per-column overrides for `arrow_string_format_default`. Keys are column names.
            Applied to all symbols without a `per_symbol_arrow_string_format_per_column` set.
        per_symbol_arrow_string_format_default: Optional[List[Optional[Union[ArrowOutputStringFormat, "pa.DataType"]]]], default=None
            Per-symbol override for `arrow_string_format_default`. Overrides the batch-level default.
            i-th entry corresponds to i-th element of `symbols`.
        per_symbol_arrow_string_format_per_column: Optional[List[Optional[Dict[str, Union[ArrowOutputStringFormat, "pa.DataType"]]]]], default=None
            Per-symbol, per-column overrides. Takes precedence over all other string format settings.
            i-th entry corresponds to i-th element of `symbols`.

        Examples
        --------

        >>> lib.batch_read(
                ['1', '2', '3'],  # Three symbols to read in batch mode
                date_ranges=[
                    (pd.Timestamp('2000-01-01 00:00:00'), pd.Timestamp('2000-02-01 00:00:00'))
                ]*3  # Note that number of date ranges must match number of symbols
            )

        Returns
        -------
        Dict
            Dictionary of symbol mapping with the versioned items
        """
        self._validate_kwargs("batch_read", self._valid_read_kwargs.union({"implement_read_index"}), kwargs)

        _check_batch_kwargs(NativeVersionStore.batch_read, NativeVersionStore.read, kwargs)
        throw_on_error = True
        versioned_items = self._batch_read_to_versioned_items(
            symbols=symbols,
            as_ofs=as_ofs,
            date_ranges=date_ranges,
            row_ranges=row_ranges,
            columns=columns,
            query_builder=query_builder,
            throw_on_error=throw_on_error,
            arrow_string_format_default=arrow_string_format_default,
            arrow_string_format_per_column=arrow_string_format_per_column,
            per_symbol_arrow_string_format_default=per_symbol_arrow_string_format_default,
            per_symbol_arrow_string_format_per_column=per_symbol_arrow_string_format_per_column,
            **kwargs,
        )
        check(
            all(v is not None for v in versioned_items),
            "Null value from _batch_read_to_versioned_items. NoDataFoundException should have been thrown instead.",
        )
        return {v.symbol: v for v in versioned_items}

    def _batch_read_to_versioned_items(
        self,
        symbols,
        as_ofs,
        date_ranges,
        row_ranges,
        columns,
        query_builder,
        throw_on_error,
        arrow_string_format_default,
        arrow_string_format_per_column,
        per_symbol_arrow_string_format_default,
        per_symbol_arrow_string_format_per_column,
        **kwargs,
    ):
        implement_read_index = kwargs.get("implement_read_index", False)
        if columns:
            columns = [self._resolve_empty_columns(c, implement_read_index) for c in columns]
        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        # Take a copy as _get_read_queries can modify the input argument, which makes reusing the input counter-intuitive
        query_builder = copy.deepcopy(query_builder)
        read_queries = self._get_read_queries(len(symbols), date_ranges, row_ranges, columns, query_builder)
        batch_read_options = self._get_batch_read_options(
            len(symbols),
            throw_on_error,
            arrow_string_format_default,
            arrow_string_format_per_column,
            per_symbol_arrow_string_format_default,
            per_symbol_arrow_string_format_per_column,
            **kwargs,
        )
        read_results = self.version_store.batch_read(symbols, version_queries, read_queries, batch_read_options)
        versioned_items = []
        for i in range(len(read_results)):
            if isinstance(read_results[i], DataError):
                versioned_items.append(read_results[i])
            else:
                read_result = ReadResult(*read_results[i])
                read_query = read_queries[i]
                vitem = self._post_process_dataframe(read_result, read_query, implement_read_index)
                versioned_items.append(vitem)
        return versioned_items

    def batch_read_and_join(
        self,
        symbols: List[str],
        query_builder: QueryBuilder,
        as_ofs: Optional[List[VersionQueryInput]] = None,
        date_ranges: Optional[List[Optional[DateRangeInput]]] = None,
        row_ranges: Optional[List[Optional[Tuple[int, int]]]] = None,
        columns: Optional[List[List[str]]] = None,
        per_symbol_query_builders: Optional[Union[QueryBuilder, List[QueryBuilder]]] = None,
        **kwargs,
    ) -> VersionedItemWithJoin:
        """
        Reads multiple symbols in a batch fashion, and then joins them together using the first clause in the
        `query_builder` argument. If there are subsequent clauses in the `query_builder` argument, then these are
        applied to the joined data.

        Parameters
        ----------
        symbols: `List[str]`
            List of symbols to read
        query_builder: `QueryBuilder`
            The first clause must be a multi-symbol join, such as `concat`. Any subsequent clauses must work on
            individual dataframes, and will be applied to the joined data.
        as_ofs: `Optional[List[VersionQueryInput]]`, default=None
            List of version queries. See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.
        date_ranges: `Optional[List[Optional[DateRangeInput]]]`, default=None
            List of date ranges to filter the symbols.
            i-th entry corresponds to i-th element of `symbols`.
        row_ranges: `Optional[List[Optional[Tuple[int, int]]]]`, default=None
            List of row ranges to filter the symbols.
            i-th entry corresponds to i-th element of `symbols`.
        columns: `List[List[str]]`, default=None
            Which columns to return for a dataframe.
            i-th entry restricts columns for the i-th element in `symbols`.
        per_symbol_query_builders: `Optional[Union[QueryBuilder, List[QueryBuilder]]]`, default=None
            Either a single QueryBuilder object to apply to all the symbols before they are joined, or a list of
            QueryBuilder objects of the same length as the symbols list.
            For more information see the documentation for the QueryBuilder class.
            i-th entry corresponds to i-th element of `symbols`.

        Examples
        --------

        Join 2 symbols together without any pre or post processing.

        >>> df0 = pd.DataFrame(
            {
                "col1": [0.5],
                "col2": [1],
            },
            index=[pd.Timestamp("2025-01-01")],
        )
        >>> df1 = pd.DataFrame(
            {
                "col3": ["hello"],
                "col2": [2],
            },
            index=[pd.Timestamp("2025-01-02")],
        )
        >>> q = adb.QueryBuilder()
        >>> q = q.concat("outer")
        >>> lib.write("symbol0", df0)
        >>> lib.write("symbol1", df1)
        >>> lib.batch_read_and_join(["symbol0", "symbol1"], query_builder=q).data

                                   col1     col2     col3
            2025-01-01 00:00:00     0.5        1     None
            2025-01-02 00:00:00     NaN        2  "hello"

        >>> q = adb.QueryBuilder()
        >>> q = q.concat("inner")
        >>> lib.batch_read_and_join(["symbol0", "symbol1"], query_builder=q).data

                                   col2
            2025-01-01 00:00:00       1
            2025-01-02 00:00:00       2

        Returns
        -------
        VersionedItemWithJoin
            Contains a .data field with the joined together data, and a list of VersionedItem objects describing the
            version number, metadata, etc., of the symbols that were joined together.

        Raises
        -------
        UserInputException
            * If the first clause in `query_builder` is not a multi-symbol join
            * If any subsequent clauses in `query_builder` are not single-symbol clauses
            * If any of the specified symbols are recursively normalized
        NoSuchVersionException
            * If a symbol or the version of symbol specified in as_ofs does not exist or has been deleted
        SchemaException
            * If the schema of symbols to be joined are incompatible. Examples of incompatible schemas include:
                * Trying to join a Series to a DataFrame
                * Different index types, including MultiIndexes with different numbers of levels
                * Incompatible column types e.g. joining a string column to an integer column
        """
        self._validate_kwargs("batch_read_and_join", self._valid_read_kwargs.union({"implement_read_index"}), kwargs)

        implement_read_index = kwargs.get("implement_read_index", False)
        if columns:
            columns = [self._resolve_empty_columns(c, implement_read_index) for c in columns]
        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        # Take a copy as _get_read_queries can modify the input argument, which makes reusing the input counter-intuitive
        per_symbol_query_builders = copy.deepcopy(per_symbol_query_builders)
        # Needed to force date_range and row_range arguments to go through the read_and_process path rather than the
        # direct read path if no explicit query is provided for a symbol
        force_ranges_to_queries = True
        read_queries = self._get_read_queries(
            len(symbols), date_ranges, row_ranges, columns, per_symbol_query_builders, force_ranges_to_queries
        )
        read_options = self._get_read_options(**kwargs)
        return self._adapt_read_res(
            ReadResult(
                *self.version_store.batch_read_and_join(
                    symbols, version_queries, read_queries, read_options, query_builder.clauses
                )
            )
        )

    def batch_read_metadata(
        self, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None, **kwargs
    ) -> Dict[str, VersionedItem]:
        """
        Reads the metadata for multiple symbols in a batch fashion. This is more efficient than making multiple
        `read_metadata` calls in succession as some constant-time operations can be executed only once rather than once
        for each element of `symbols`.

        If a `symbol` or its `as_of` in the query does not exist then the symbol will not be present in the resulting dict.
        Consider using `Library#read_metadata_batch` instead, which has improved error handling behaviour.

        Parameters
        ----------
        symbols: `List[str]`
            List of symbols to read the metadata for. Elements should not be duplicated.
        as_ofs: `Optional[List[VersionQueryInput]]`, default=None
            List of version queries. See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.

        Examples
        --------

        >>> lib.batch_read_metadata(
                ['1', '2', '3'],  # Three symbols to read in batch mode
                as_ofs=[32, 33, 34]  # Note that number of as_ofs must match number of symbols
            )

        Returns
        -------
        Dict
            Dictionary of symbol mapping with the versioned items. The data attribute will be None.
        """
        self._validate_kwargs("batch_read_metadata", self._valid_read_kwargs, kwargs)

        _check_batch_kwargs(NativeVersionStore.batch_read_metadata, NativeVersionStore.read_metadata, kwargs)
        include_errors_and_none_meta = False
        meta_items = self._batch_read_metadata_to_versioned_items(
            symbols, as_ofs, include_errors_and_none_meta, **kwargs
        )
        return {v.symbol: v for v in meta_items}

    def _batch_read_metadata_to_versioned_items(self, symbols, as_ofs, include_errors_and_none_meta, **kwargs):
        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        # For historical reasons, NativeVersionStore.batch_read_metadata returns None if the requested version does not
        # exist, but should throw an exception for other errors. Library.read_metadata_batch should get DataError
        # objects if exceptions are thrown.
        batch_read_options = self._get_batch_read_options(len(symbols), not include_errors_and_none_meta, **kwargs)
        metadatas_or_errors = self.version_store.batch_read_metadata(symbols, version_queries, batch_read_options)
        meta_items = []
        for metadata in metadatas_or_errors:
            if isinstance(metadata, DataError) and include_errors_and_none_meta:
                meta_items.append(metadata)
            if not isinstance(metadata, DataError):
                vitem, udm = metadata
                if udm is not None or include_errors_and_none_meta:
                    meta = denormalize_user_metadata(udm, self._normalizer) if udm is not None else None
                    meta_items.append(
                        VersionedItem(
                            symbol=vitem.symbol,
                            library=self._library.library_path,
                            data=None,
                            version=vitem.version,
                            metadata=meta,
                            host=self.env,
                            timestamp=vitem.timestamp,
                        )
                    )
        return meta_items

    def batch_read_metadata_multi(
        self, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None, **kwargs
    ) -> Dict[str, Dict[int, VersionedItem]]:
        """
        Reads the metadata for multiple symbols in a batch fashion. This is more efficient than making multiple
        `read_metadata` calls in succession as some constant-time operations can be executed only once rather than once
        for each element of `symbols`.
        Will raise if any of the symbols do not exist.
        Behaviour is the same as batch_read_metadata, but allows the metadata for multiple versions of the same symbol
        to be read in one call.

        Parameters
        ----------
        symbols: `List[str]`
            List of symbols to read the metadata for. Elements can be duplicated.
        as_ofs: `Optional[List[VersionQueryInput]]`, default=None
            List of version queries. See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.

        Examples
        --------

        >>> lib.batch_read_metadata_multi(
                ['1', '1', '2'],  # Three symbols to read in batch mode
                as_ofs=[32, 33, 34]  # Note that number of as_ofs must match number of symbols
            )

        Returns
        -------
        Dict
            Dictionary of symbol mapped to dictionary of [int, VersionedItem], where the int represents the version for
            each VersionedItem for each symbol. The data attribute will be None.
        """
        self._validate_kwargs("batch_read_metadata_multi", self._valid_read_kwargs, kwargs)
        _check_batch_kwargs(NativeVersionStore.batch_read_metadata, NativeVersionStore.read_metadata, kwargs)
        results_dict = {}
        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        batch_read_options = self._get_batch_read_options(len(symbols), True, **kwargs)
        for result in self.version_store.batch_read_metadata(symbols, version_queries, batch_read_options):
            vitem, udm = result
            meta = denormalize_user_metadata(udm, self._normalizer) if udm else None
            if vitem.symbol not in results_dict:
                results_dict[vitem.symbol] = {}

            results_dict[vitem.symbol][vitem.version] = VersionedItem(
                symbol=vitem.symbol,
                library=self._library.library_path,
                data=None,
                version=vitem.version,
                metadata=meta,
                host=self.env,
                timestamp=vitem.timestamp,
            )

        return results_dict

    def _convert_thin_cxx_item_to_python(self, cxx_versioned_item, metadata) -> VersionedItem:
        """Convert a cxx versioned item that does not contain data or metadata to a Python equivalent."""
        return VersionedItem(
            symbol=cxx_versioned_item.symbol,
            library=self._library.library_path,
            data=None,
            version=cxx_versioned_item.version,
            metadata=metadata,
            host=self.env,
            timestamp=cxx_versioned_item.timestamp,
        )

    def batch_write(
        self,
        symbols: List[str],
        data_vector: List[Any],
        metadata_vector: Optional[List[Any]] = None,
        prune_previous_version=None,
        pickle_on_failure=None,
        validate_index: bool = False,
        index_column_vector: Optional[List[bool]] = None,
        **kwargs,
    ) -> List[VersionedItem]:
        """
        Write data to multiple symbols in a batch fashion. This is more efficient than making multiple `write` calls in
        succession as some constant-time operations can be executed only once rather than once for each element of
        `symbols`.
        Note that this isn't an atomic operation - it's possible for one symbol to be fully written and readable before
        another symbol.

        Parameters
        ----------
        symbols : `List[str]`
            List of symbols to be written in batch. Elements should not be duplicated.
        data_vector : `List[Any]`
            Data to be written.
            i-th entry corresponds to i-th element of `symbols`.
        metadata_vector : `Optional[List[Any]]`, default=None
            Metadata to be written.
            i-th entry corresponds to i-th element of `symbols`.
        prune_previous_version : `Optional[bool]`, default=None
            Remove previous versions from version list. Uses library default if left as None.
        pickle_on_failure : `Optional[bool]`, default=None
            Pickle results if normalization fails. Uses library default if left as None.
        validate_index: bool, default=False
            If set to True, it will verify for each entry in the batch whether the index of the data supports date range searches and update operations.
            This in effect tests that the data is sorted in ascending order. ArcticDB relies on Pandas to detect if data is sorted -
            you can call DataFrame.index.is_monotonic_increasing on your input DataFrame to see if Pandas believes the data to be sorted.
            For Arrow input data, ArcticDB checks the index column directly.
        index_column_vector: Optional[List[bool]], default=None
            Only applicable when data is a PyArrow Table or Polars DataFrame. If True for a given entry,
            the first column is treated as the timeseries index.
            i-th entry corresponds to i-th element of `symbols`.
        kwargs :
            passed through to the write handler

        Examples
        --------

        >>> lib.batch_write(
                ['1', '2', '3'],  # Three symbols to write in one call
                [df1, df2, df3],  # Three dataframes
            )

        Returns
        -------
        List
            List of versioned items. The data attribute will be None for each versioned item.
            i-th entry corresponds to i-th element of `symbols`.

        Raises
        ------
        UnsortedDataException
            If data is unsorted, when validate_index is set to True.
        """
        self._validate_kwargs(
            "batch_write",
            {"dynamic_strings", "norm_failure_options_msg"},
            kwargs,
        )

        _check_batch_kwargs(NativeVersionStore.batch_write, NativeVersionStore.write, kwargs)
        throw_on_error = True
        return self._batch_write_internal(
            symbols,
            data_vector,
            metadata_vector,
            prune_previous_version,
            pickle_on_failure,
            validate_index,
            throw_on_error,
            index_column_vector,
            **kwargs,
        )

    def _generate_batch_vectors_for_modifying_operations(
        self,
        symbols: List[str],
        data_vector: List[Any],
        metadata_vector: Optional[List[Any]],
        dynamic_strings: bool,
        pickle_on_failure: bool,
        norm_failure_msg: str,
        operation_supports_categoricals: bool = False,
        index_column_vector: Optional[List[bool]] = None,
    ) -> Tuple[List, List, List, List]:
        # metadata_vector used to be type-hinted as an Iterable, so handle this case in case anyone is relying on it
        if metadata_vector is None:
            metadata_vector = len(symbols) * [None]
        else:
            metadata_vector = list(metadata_vector)

        if index_column_vector is None:
            index_column_vector = len(symbols) * [False]

        for idx in range(len(symbols)):
            _handle_categorical_columns(
                symbols[idx], data_vector[idx], operation_supports_categoricals=operation_supports_categoricals
            )

        udms = []
        items = []
        norm_metas = []
        for idx in range(len(symbols)):
            udm, item, norm_meta = self._try_normalize(
                symbols[idx],
                data_vector[idx],
                metadata_vector[idx],
                pickle_on_failure,
                dynamic_strings,
                None,
                norm_failure_msg,
                index_column_vector[idx],
            )
            udms.append(udm)
            items.append(item)
            norm_metas.append(norm_meta)
        return udms, items, norm_metas, metadata_vector

    def _batch_write_internal(
        self,
        symbols: List[str],
        data_vector: List[Any],
        metadata_vector: Optional[List[Any]] = None,
        prune_previous_version=None,
        pickle_on_failure=None,
        validate_index: bool = False,
        throw_on_error: bool = True,
        index_column_vector: Optional[List[bool]] = None,
        **kwargs,
    ) -> List[VersionedItem]:
        self._raise_if_duplicate_symbols_in_batch(symbols)
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version
        )
        dynamic_strings = self._resolve_dynamic_strings(kwargs)
        pickle_on_failure = self._resolve_pickle_on_failure(
            self._cfg, global_default=False, existing_value=pickle_on_failure, **kwargs
        )
        norm_failure_options_msg = kwargs.get("norm_failure_options_msg", self.norm_failure_options_msg_write)

        udms, items, norm_metas, metadata_vector = self._generate_batch_vectors_for_modifying_operations(
            symbols,
            data_vector,
            metadata_vector,
            dynamic_strings,
            pickle_on_failure,
            norm_failure_options_msg,
            operation_supports_categoricals=True,
            index_column_vector=index_column_vector,
        )
        for idx, dataframe in enumerate(data_vector):
            _log_warning_on_writing_empty_dataframe(dataframe, symbols[idx])
        cxx_versioned_items = self.version_store.batch_write(
            symbols, items, norm_metas, udms, prune_previous_version, validate_index, throw_on_error
        )
        return self._convert_cxx_batch_results_to_python(cxx_versioned_items, metadata_vector)

    def _batch_write_metadata_to_versioned_items(
        self, symbols: List[str], metadata_vector: List[Any], prune_previous_version, throw_on_error
    ):
        self._raise_if_duplicate_symbols_in_batch(symbols)
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version
        )
        normalized_meta = [normalize_metadata(metadata_vector[idx]) for idx in range(len(symbols))]
        cxx_versioned_items = self.version_store.batch_write_metadata(
            symbols, normalized_meta, prune_previous_version, throw_on_error
        )
        write_metadata_results = []
        for idx, result in enumerate(cxx_versioned_items):
            if isinstance(result, DataError):
                write_metadata_results.append(result)
            else:
                write_metadata_results.append(self._convert_thin_cxx_item_to_python(result, metadata_vector[idx]))
        return write_metadata_results

    def batch_write_metadata(
        self, symbols: List[str], metadata_vector: List[Any], prune_previous_version=None
    ) -> List[Union[VersionedItem, DataError]]:
        """
        Write metadata to multiple symbols in a batch fashion. This is more efficient than making multiple `write` calls
        in succession as some constant-time operations can be executed only once rather than once for each element of
        `symbols`.
        Note that this isn't an atomic operation - it's possible for the metadata for one symbol to be fully written and
        readable before another symbol.
        Parameters
        ----------
        symbols : `List[str]`
            List of symbols to be written in batch. Elements should not be duplicated.
        metadata_vector : `List[Any]`
            Metadata to be written.
            i-th entry corresponds to i-th element of `symbols`.
        prune_previous_version : `Optional[bool]`, default=None
            Remove previous versions from version list. Uses library default if left as None.

        Returns
        -------
        List[Union[VersionedItem, DataError]]
            List of versioned items. The data attribute will be None for each versioned item.
            i-th entry corresponds to i-th element of `symbols`. Each result correspond to
            a structure containing metadata and version number of the affected symbol in the store.
            If any internal exception is raised, a DataError object is returned, with symbol,
            error_code, error_category, and exception_string properties.
        """
        throw_on_error = True
        return self._batch_write_metadata_to_versioned_items(
            symbols, metadata_vector, prune_previous_version, throw_on_error
        )

    def batch_append(
        self,
        symbols: List[str],
        data_vector: List[TimeSeriesType],
        metadata_vector: Optional[List[Any]] = None,
        prune_previous_version=None,
        validate_index: bool = False,
        index_column_vector: Optional[List[bool]] = None,
        compact_data: bool = False,
        **kwargs,
    ) -> List[VersionedItem]:
        """
        Append data to multiple symbols in a batch fashion. This is more efficient than making multiple `append` calls in
        succession as some constant-time operations can be executed only once rather than once for each element of
        `symbols`.
        Note that this isn't an atomic operation - it's possible for one symbol to be fully written and readable before
        another symbol.
        Parameters
        ----------
        symbols : `List[str]`
            List of symbols to be appended-to in batch. Elements should not be duplicated.
        data_vector : `List[TimeSeriesType]`
            Data to be appended.
            i-th entry corresponds to i-th element of `symbols`.
        metadata_vector : `Optional[List[Any]]`, default=None
            Metadata to be written. Note that the metadata is not combined in any way with the metadata stored in the
            previous version.
            i-th entry corresponds to i-th element of `symbols`.
        prune_previous_version : `Optional[bool]`, default=None
            Remove previous versions from version list. Uses library default if left as None.
        validate_index: bool, default=False
            If set to True, it will verify for each entry in the batch whether the index of the data supports date range searches and update operations.
            This in effect tests that the data is sorted in ascending order. ArcticDB relies on Pandas to detect if data is sorted -
            you can call DataFrame.index.is_monotonic_increasing on your input DataFrame to see if Pandas believes the data to be sorted.
            For Arrow input data, ArcticDB checks the index column directly.
        index_column_vector: Optional[List[bool]], default=None
            Only applicable when data is a PyArrow Table or Polars DataFrame. If True for a given entry,
            the first column is treated as the timeseries index.
            i-th entry corresponds to i-th element of `symbols`.
        compact_data: bool, default=False
            If False, the data being appended will be sliced and written to disk without consideration for how
            fragmented this may make the data.
            If True, the data will also be compacted at the same time (see the `compact_data` method for more details).
            Note that this will usually involve reading some data segments from disk and doing some in-memory
            processing, and so will generally be slower than when this argument is False. However, subsequent reads of
            the data will generally be faster.
        kwargs :
            passed through to the write handler

        Returns
        -------
        List
            List of versioned items. The data attribute will be None for each versioned item.
            i-th entry corresponds to i-th element of `symbols`.

        Raises
        ------
        UnsortedDataException
            If data is unsorted, when validate_index is set to True.
        """
        self._validate_kwargs(
            "batch_append",
            {"dynamic_strings", "write_if_missing"},
            kwargs,
        )

        throw_on_error = True
        _check_batch_kwargs(NativeVersionStore.batch_append, NativeVersionStore.append, kwargs)
        return self._batch_append_to_versioned_items(
            symbols,
            data_vector,
            metadata_vector,
            prune_previous_version,
            validate_index,
            throw_on_error,
            index_column_vector,
            compact_data,
            **kwargs,
        )

    def _batch_append_to_versioned_items(
        self,
        symbols,
        data_vector,
        metadata_vector,
        prune_previous_version,
        validate_index,
        throw_on_error,
        index_column_vector,
        compact_data,
        **kwargs,
    ):
        self._raise_if_duplicate_symbols_in_batch(symbols)
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version
        )
        dynamic_strings = self._resolve_dynamic_strings(kwargs)
        udms, items, norm_metas, metadata_vector = self._generate_batch_vectors_for_modifying_operations(
            symbols,
            data_vector,
            metadata_vector,
            dynamic_strings,
            False,
            self.norm_failure_options_msg_append,
            index_column_vector=index_column_vector,
        )
        write_if_missing = kwargs.get("write_if_missing", True)
        call_time = time.time_ns()
        cxx_versioned_items = self.version_store.batch_append(
            symbols,
            items,
            norm_metas,
            udms,
            prune_previous_version,
            validate_index,
            write_if_missing,
            throw_on_error,
            compact_data,
        )
        converted = self._convert_cxx_batch_results_to_python(cxx_versioned_items, metadata_vector)
        for idx, result in enumerate(converted):
            # This is a heuristic to check for the case of using append call to write an empty dataframe in that case we
            # want to warn users that the processing pipeline might not work as expected. Calling append with an empty
            # dataframe might create a new version if write_if_missing is true and there is no live version on disk. If
            # the input is empty and there's a live version or write_if_missing is False the append is a noop. Since
            # there's no cheap way of checking if there's a live version, call_time is used to check if the symbol
            # creation time was after the call to append in the C++ layer.
            if isinstance(result, VersionedItem) and write_if_missing and result.timestamp >= call_time:
                _log_warning_on_writing_empty_dataframe(data_vector[idx], symbols[idx])
        return converted

    def _convert_cxx_batch_results_to_python(self, cxx_versioned_items, metadata_vector):
        results = []
        for idx, result in enumerate(cxx_versioned_items):
            if isinstance(result, DataError):
                results.append(result)
            else:
                results.append(self._convert_thin_cxx_item_to_python(result, metadata_vector[idx]))
        return results

    def batch_restore_version(
        self, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None, **kwargs
    ) -> List[VersionedItem]:
        """
        Makes the latest version of the symbols equal to the as_of specified versions.

        Parameters
        ----------
        symbols : `List[str]`
            Symbol names.
        as_ofs : `Optional[List[VersionQueryInput]]`, default=None
            See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.

        Returns
        -------
        List[VersionedItem]
            Includes the version number that was just written.
            i-th entry corresponds to i-th element of `symbols`.
        """
        self._validate_kwargs("batch_restore_version", self._valid_read_kwargs, kwargs)
        self._raise_if_duplicate_symbols_in_batch(symbols)
        _check_batch_kwargs(NativeVersionStore.batch_restore_version, NativeVersionStore.restore_version, kwargs)
        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        raw_results = self.version_store.batch_restore_version(symbols, version_queries)
        read_results = [ReadResult(*r) for r in raw_results]
        metadatas = [denormalize_user_metadata(read_result.udm, self._normalizer) for read_result in read_results]

        return [
            VersionedItem(
                symbol=result.version.symbol,
                library=self._library.library_path,
                data=None,
                version=result.version.version,
                metadata=meta,
                host=self.env,
                timestamp=result.version.timestamp,
            )
            for result, meta in zip(read_results, metadatas)
        ]

    def _get_version_query(self, as_of: VersionQueryInput, **kwargs):
        version_query = _PythonVersionStoreVersionQuery()
        iterate_snapshots_if_tombstoned = _assume_true("iterate_snapshots_if_tombstoned", kwargs)

        if isinstance(as_of, str):
            version_query.set_snap_name(as_of)
        elif isinstance(as_of, int):
            version_query.set_version(as_of, iterate_snapshots_if_tombstoned)
        elif isinstance(as_of, (datetime, Timestamp)):
            version_query.set_timestamp(Timestamp(as_of).value, iterate_snapshots_if_tombstoned)
        elif isinstance(as_of, _PreloadedIndexQuery):
            version_query.set_preloaded_index(as_of)
        elif as_of is not None:
            raise ArcticNativeException("Unexpected combination of read parameters")

        return version_query

    def _get_version_queries(self, num_symbols: int, as_ofs: Optional[List[VersionQueryInput]], **kwargs):
        if as_ofs is not None:
            check(
                len(as_ofs) == num_symbols,
                "Mismatched number of symbols ({}) and as_ofs ({}) supplied to batch read",
                num_symbols,
                len(as_ofs),
            )
            return [self._get_version_query(as_of, **kwargs) for as_of in as_ofs]
        else:
            return [self._get_version_query(None, **kwargs) for _ in range(num_symbols)]

    def _get_read_query(
        self,
        date_range: Optional[DateRangeInput],
        row_range: Tuple[int, int],
        columns: Optional[List[str]],
        query_builder: Optional[QueryBuilder],
        streaming_read: bool = False,
    ):
        check(date_range is None or row_range is None, "Date range and row range both specified")
        read_query = _PythonVersionStoreReadQuery()

        if date_range is not None and query_builder is not None:
            query_builder.prepend(QueryBuilder().date_range(date_range))

        if row_range is not None and query_builder is not None:
            query_builder.prepend(QueryBuilder().row_range(row_range))

        if query_builder is not None:
            read_query.add_clauses(query_builder.clauses, streaming_read)

        if row_range is not None:
            read_query.set_row_range(row_range[0], row_range[1])

        if date_range is not None:
            read_query.set_index_range(_normalize_dt_range(date_range))

        read_query.columns = columns

        return read_query

    def _get_read_queries(
        self,
        num_symbols: int,
        date_ranges: Optional[List[Optional[DateRangeInput]]],
        row_ranges: Optional[List[Optional[Tuple[int, int]]]],
        columns: Optional[List[List[str]]],
        query_builder: Optional[Union[QueryBuilder, List[QueryBuilder]]],
        force_ranges_to_queries: bool = False,
    ):
        read_queries = []

        if date_ranges is not None:
            check(
                len(date_ranges) == num_symbols,
                "Mismatched number of symbols ({}) and date ranges ({}) supplied to batch read",
                num_symbols,
                len(date_ranges),
            )
        if row_ranges is not None:
            check(
                len(row_ranges) == num_symbols,
                "Mismatched number of symbols ({}) and row ranges ({}) supplied to batch read",
                num_symbols,
                len(row_ranges),
            )
        if query_builder is not None and not isinstance(query_builder, QueryBuilder):
            check(
                len(query_builder) == num_symbols,
                "Mismatched number of symbols ({}) and query builders ({}) supplied to batch read",
                num_symbols,
                len(query_builder),
            )
        if columns is not None:
            check(
                len(columns) == num_symbols,
                "Mismatched number of symbols ({}) and columns ({}) supplied to batch read",
                num_symbols,
                len(columns),
            )

        for idx in range(num_symbols):
            date_range = None
            row_range = None
            these_columns = None
            query = None
            if date_ranges is not None:
                date_range = date_ranges[idx]
            if row_ranges is not None:
                row_range = row_ranges[idx]
            if columns is not None:
                these_columns = columns[idx]
            if query_builder is not None:
                query = copy.deepcopy(query_builder) if isinstance(query_builder, QueryBuilder) else query_builder[idx]

            if query is None and force_ranges_to_queries:
                query = QueryBuilder()

            read_query = self._get_read_query(
                date_range=date_range,
                row_range=row_range,
                columns=these_columns,
                query_builder=query,
            )

            read_queries.append(read_query)

        return read_queries

    def _get_read_options(self, streaming_read=False, **kwargs) -> _PythonVersionStoreReadOptions:
        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        read_options = _PythonVersionStoreReadOptions()
        read_options.set_force_strings_to_object(_assume_false("force_string_to_object", kwargs))
        output_format = self._resolve_output_format(streaming_read, **kwargs)
        read_options.set_dynamic_schema(resolve_defaults("dynamic_schema", proto_cfg, global_default=False, **kwargs))
        read_options.set_set_tz(resolve_defaults("set_tz", proto_cfg, global_default=False, **kwargs))
        read_options.set_allow_sparse(resolve_defaults("allow_sparse", proto_cfg, global_default=False, **kwargs))
        read_options.set_incompletes(resolve_defaults("incomplete", proto_cfg, global_default=False, **kwargs))
        if output_format == OutputFormat.PANDAS:
            output_config = self._pandas_output_config()
        elif output_format == OutputFormat.AUTO:
            output_config = AutoOutputConfig(
                pandas=self._pandas_output_config(), arrow=self._arrow_output_config(output_format, proto_cfg, **kwargs)
            )
        else:
            output_config = self._arrow_output_config(output_format, proto_cfg, **kwargs)
        read_options.set_output_config(output_config)
        return read_options

    def _arrow_output_config(self, resolved_format: OutputFormat, proto_cfg, **kwargs) -> ArrowOutputConfig:
        return ArrowOutputConfig(
            (
                InternalArrowOutputFormat.POLARS
                if resolved_format == OutputFormat.POLARS
                else InternalArrowOutputFormat.PYARROW
            ),
            arrow_output_string_format_to_internal(
                self.resolve_runtime_defaults(
                    "arrow_string_format_default",
                    proto_cfg,
                    global_default=ArrowOutputStringFormat.UNSPECIFIED,
                    **kwargs,
                ),
                resolved_format,
            ),
            {
                key: arrow_output_string_format_to_internal(value, resolved_format)
                for key, value in resolve_defaults(
                    "arrow_string_format_per_column", proto_cfg, global_default={}, **kwargs
                ).items()
            },
        )

    @staticmethod
    def _pandas_output_config() -> PandasOutputConfig:
        if _use_pyarrow_strings_in_pandas():
            string_format = InternalPandasStringFormat.ARROW_LARGE_STRING
        elif _use_python_strings_in_pandas():
            string_format = InternalPandasStringFormat.OBJECT_WITH_NANS_ONLY
        else:
            string_format = InternalPandasStringFormat.OBJECT
        return PandasOutputConfig(default_string_format=string_format)

    def _resolve_output_format(self, streaming_read=False, **kwargs) -> OutputFormat:
        library_output_format = None if self._runtime_options is None else self._runtime_options.output_format
        output_format = resolve_output_format(kwargs.get("output_format"), library_output_format)
        if streaming_read and output_format == OutputFormat.PANDAS:
            output_format = OutputFormat.POLARS
            log.info(f"read_streaming does not support Pandas output, defaulting to {output_format}")
        return output_format

    def _get_batch_read_options(
        self,
        num_symbols,
        batch_throw_on_error,
        global_arrow_string_format_default=None,
        global_arrow_string_format_per_column=None,
        per_symbol_arrow_string_format_default=None,
        per_symbol_arrow_string_format_per_column=None,
        **kwargs,
    ):
        read_options_per_symbol = []

        if per_symbol_arrow_string_format_default is not None:
            check(
                len(per_symbol_arrow_string_format_default) == num_symbols,
                "Mismatched number of symbols ({}) and per_symbol_arrow_string_format_default ({}) supplied to batch read",
                num_symbols,
                len(per_symbol_arrow_string_format_default),
            )

        if per_symbol_arrow_string_format_per_column is not None:
            check(
                len(per_symbol_arrow_string_format_per_column) == num_symbols,
                "Mismatched number of symbols ({}) and per_symbol_arrow_string_format_per_column ({}) supplied to batch read",
                num_symbols,
                len(per_symbol_arrow_string_format_per_column),
            )
        for idx in range(num_symbols):
            arrow_string_format_default = global_arrow_string_format_default
            arrow_string_format_per_column = global_arrow_string_format_per_column

            if per_symbol_arrow_string_format_default is not None:
                arrow_string_format_default = (
                    per_symbol_arrow_string_format_default[idx] or global_arrow_string_format_default
                )

            if per_symbol_arrow_string_format_per_column is not None:
                arrow_string_format_per_column = (
                    per_symbol_arrow_string_format_per_column[idx] or global_arrow_string_format_per_column
                )

            read_options = self._get_read_options(
                arrow_string_format_default=arrow_string_format_default,
                arrow_string_format_per_column=arrow_string_format_per_column,
                **kwargs,
            )
            read_options_per_symbol.append(read_options)

        batch_read_options = _PythonVersionStoreBatchReadOptions(batch_throw_on_error)
        batch_read_options.set_read_options(read_options_per_symbol)
        return batch_read_options

    def _get_queries(
        self, as_of, date_range, row_range, columns=None, query_builder=None, streaming_read=False, **kwargs
    ):
        version_query = self._get_version_query(as_of, **kwargs)
        read_options = self._get_read_options(streaming_read, **kwargs)
        read_query = self._get_read_query(
            date_range=date_range,
            row_range=row_range,
            columns=columns,
            query_builder=query_builder,
            streaming_read=streaming_read,
        )
        return version_query, read_options, read_query

    def _postprocess_df_with_only_rowcount_idx(self, read_result, row_range):
        index_meta = read_result.norm.df.common.index
        if read_result.frame_data.row_count > 0:
            step = index_meta.step if index_meta.step != 0 else 1
            stop = index_meta.start + read_result.frame_data.row_count * step
            index = pd.RangeIndex(start=index_meta.start, stop=stop, step=step)
            if row_range:
                index = index[row_range[0] : row_range[1]]
        elif PANDAS_VERSION < Version("2.0.0"):
            index = pd.RangeIndex(start=0, stop=0, step=1)
        else:
            index = pd.DatetimeIndex([])
        meta = denormalize_user_metadata(read_result.udm, self._normalizer)

        return VersionedItem(
            symbol=read_result.version.symbol,
            library=self._library.library_path,
            data=pd.DataFrame({}, index=index),
            version=read_result.version.version,
            metadata=meta,
            host=self.env,
            timestamp=read_result.version.timestamp,
        )

    def _resolve_empty_columns(self, columns, implement_read_index):
        is_columns_empty = (
            columns is None
            or (isinstance(columns, list) and len(columns) == 0)
            or (isinstance(columns, np.ndarray) and columns.size == 0)
        )
        if not implement_read_index and is_columns_empty:
            columns = None
        return columns

    def _read_preamble(
        self,
        as_of: Optional[VersionQueryInput] = None,
        date_range: Optional[DateRangeInput] = None,
        row_range: Optional[Tuple[int, int]] = None,
        columns: Optional[List[str]] = None,
        query_builder: Optional[QueryBuilder] = None,
        streaming_read: bool = False,
        **kwargs,
    ):
        implement_read_index = kwargs.get("implement_read_index", False)
        columns = self._resolve_empty_columns(columns, implement_read_index)
        # Take a copy as _get_queries can modify the input argument, which makes reusing the input counter-intuitive
        query_builder = copy.deepcopy(query_builder)
        return (implement_read_index,) + self._get_queries(
            as_of=as_of,
            date_range=date_range,
            row_range=row_range,
            columns=columns,
            query_builder=query_builder,
            streaming_read=streaming_read,
            **kwargs,
        )

    def read(
        self,
        symbol: str,
        as_of: Optional[VersionQueryInput] = None,
        date_range: Optional[DateRangeInput] = None,
        row_range: Optional[Tuple[int, int]] = None,
        columns: Optional[List[str]] = None,
        query_builder: Optional[QueryBuilder] = None,
        **kwargs,
    ) -> VersionedItem:
        """
        Read data for the named symbol.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            Return the data as it was as_of the point in time. Defaults to getting the latest version.
            `int` : specific version number. Negative indexing is supported, with -1 representing the latest version, -2 the version before that, etc.
            `str` : snapshot name which contains the version
            `datetime.datetime` : the version of the data that existed as_of the requested point in time
        date_range: `Optional[DateRangeInput]`, default=None
            DateRange to read data for. Inclusive both for lower and upper bounds. Applicable only for dataframes with
            a DateTime index. Returns only the part of the data that falls within the given range.
            The same effect can  be achieved by using the date_range clause of the QueryBuilder class, which will be
            slower, but return data with a smaller memory footprint. See the QueryBuilder.date_range docstring for more
            details.
            Only one of date_range or row_range can be provided.
        row_range : `Optional[Tuple[Optional[int], Optional[int]]]`, default=None
            Row range to read data for. Inclusive of the lower bound, exclusive of the upper bound.
            lib.read(symbol, row_range=(start, end)).data should behave the same as df.iloc[start:end], including in
            the handling of negative start/end values.
            Leaving either element as None leaves that side of the range open-ended. For example (5, None) would
            include everything from the 5th row onwards.
            Only one of date_range or row_range can be provided.
        columns: `Optional[List[str]]`, default=None
            Applicable only for dataframes. Determines which columns to return data for.
        query_builder: 'Optional[QueryBuilder]', default=None
            A QueryBuilder object to apply to the dataframe before it is returned.
            For more information see the documentation for the QueryBuilder class.


        Returns
        -------
        VersionedItem
        """
        # allow_secondary does not do anything with arcticdb (and never has), but it was a valid argument to read with
        # Arctic Python. Some users have code that is agnostic to whether ArcticDB or Arctic Python is the backend, so
        # do not raise/log for this specific kwarg
        self._validate_kwargs(
            "read", self._valid_read_kwargs.union({"implement_read_index", "allow_secondary"}), kwargs
        )
        implement_read_index, version_query, read_options, read_query = self._read_preamble(
            as_of, date_range, row_range, columns, query_builder, streaming_read=False, **kwargs
        )

        read_result = self._read_dataframe(symbol, version_query, read_query, read_options)
        return self._post_process_dataframe(read_result, read_query, implement_read_index)

    def read_streaming_experimental(
        self,
        symbol: str,
        as_of: Optional[VersionQueryInput] = None,
        date_range: Optional[DateRangeInput] = None,
        row_range: Optional[Tuple[int, int]] = None,
        columns: Optional[List[str]] = None,
        query_builder: Optional[QueryBuilder] = None,
        prefetch_rows: Optional[int] = None,
        **kwargs,
    ) -> ArcticReadGenerator:
        """
        Return a generator for iterating through the row-slices of a symbol.

        This API is experimental, and subject to change at any time, not following semver. There is a major known issue
        that if the loop over the returned generator does not complete (either due to an exception, or due to an
        explicit `break` in calling code) then the memory of the row-slices that have been prefetched will leak. In
        addition, if the exception from a `ArcticReadGenerator.__next__()` call is caught, and
        `ArcticReadGenerator.__next__()` is called again, then the process could crash.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            Return the data as it was as_of the point in time. Defaults to getting the latest version.
            `int` : specific version number. Negative indexing is supported, with -1 representing the latest version, -2
                    the version before that, etc.
            `str` : snapshot name which contains the version
            `datetime.datetime` : the version of the data that existed as_of the requested point in time
        date_range: `Optional[DateRangeInput]`, default=None
            DateRange to read data for. Inclusive both for lower and upper bounds. Applicable only for dataframes with
            a DateTime index. Returns only the part of the data that falls within the given range.
            Only one of date_range or row_range can be provided.
        row_range : `Optional[Tuple[Optional[int], Optional[int]]]`, default=None
            Row range to read data for. Inclusive of the lower bound, exclusive of the upper bound.
            lib.read(symbol, row_range=(start, end)).data should behave the same as df.iloc[start:end], including in
            the handling of negative start/end values.
            Leaving either element as None leaves that side of the range open-ended. For example (5, None) would
            include everything from the 5th row onwards.
            Only one of date_range or row_range can be provided.
        columns: `Optional[List[str]]`, default=None
            Applicable only for dataframes. Determines which columns to return data for.
        query_builder: 'Optional[QueryBuilder]', default=None
            A QueryBuilder object to apply to the dataframe before it is returned.
            For more information see the documentation for the QueryBuilder class.
        prefetch_rows: `Optional[int]`, default=None
            How many rows to read-ahead from disk

        Returns
        -------
        ArcticReadGenerator
            An object that can be iterated through to retrieve row-slices of the whole data.

        Raises
        ------
        ArcticNativeException
            If Pandas output format is explicitly requested. This API only supports the Polars and PyArrow output
            formats.
            If invalid kwargs are provided.
        MissingDataException
            If the symbol does not exist.
        SchemaException
            If the symbol is recursively normalized, pickled, or a numpy array.
            If a date_range filter is provided, but the data is not a timeseries, or is an unsorted timeseries.
        UserInputException
            If prefetch_rows is negative.
            If a QueryBuilder is provided with invalid clauses. Supported operations are filters, projections,
            date_range, row_range, head, and tail.

        Examples
        --------

        >>> df = pl.DataFrame({"col": pl.Series(values=list(range(50)), dtype=pl.Int64)})
        >>> for idx in range(5):
        >>>     lib.append("sym", df.slice(idx * 10, 10))
        >>> gen = lib.read_streaming_experimental("sym")
        >>> for idx, row_slice in enumerate(gen):
        >>>     assert row_slice.equals(df.slice(idx * 10, 10))
        >>> print(idx)
        4
        >>> gen.versioned_item().version
        4
        """

        # The kwargs allowed by read but disallowed here are either legacy and scheduled for deprecation,
        # Pandas-specific, or not supported with streaming reads (incomplete)
        # Explicitly use self._valid_read_kwargs.union(...).difference(...) to future-proof against more kwargs being
        # added to read that ARE needed here as well
        self._validate_kwargs(
            "read_streaming",
            self._valid_read_kwargs.union({"implement_read_index"}).difference(
                {"force_string_to_object", "dynamic_schema", "set_tz", "allow_sparse", "incomplete"}
            ),
            kwargs,
        )
        output_format_kwarg = kwargs.get("output_format", None)
        if output_format_kwarg is not None:
            check(
                output_format_kwarg.lower() != OutputFormat.PANDAS.lower(),
                "read_streaming does not support Pandas output format",
            )
        if (prefetch_rows is None) or prefetch_rows >= 0:
            _, version_query, read_options, read_query = self._read_preamble(
                as_of, date_range, row_range, columns, query_builder, streaming_read=True, **kwargs
            )
            generator = self.version_store._read_streaming(
                symbol, version_query, read_query, read_options, prefetch_rows
            )
            return ArcticReadGenerator(self, generator)
        else:
            raise UserInputException(f"prefetch_rows must be None or a positive integer, received {prefetch_rows}")

    def rename_columns_arrow_compat(
        self,
        symbol: str,
        index_columns: Optional[Union[str, List[str]]] = None,
        prune_previous_version: Optional[bool] = None,
    ) -> VersionedItem:
        """
        Rename the index and column names of a symbol to be Arrow compatible.

        After calling this method, all index and column names will be unique, non-empty strings, with no overlap allowed
        between the index and column names. Note that the Arrow spec itself only requires that column names are strings.
        However, libraries such as Polars and PyArrow require uniqueness, and many downstream processing engines do not
        gracefully handle empty strings as column names.

        This operation creates a new version, unless the index and column names are already unique, non-empty strings,
        in which case it is a no-op.

        The metadata from the version being renamed is maintained with the newly created version.

        The renaming follows these principles:
        - Integer index/column names `i` will be renamed to `str(i)`.
        - Empty string `""` index/column names will be renamed to `"__empty__"`.
        - Unnamed (i.e. `None`) index/column names behave differently depending on where they are encountered:
            - Single level (i.e. non-MultiIndex) timeseries index: renamed to `"__index__"`.
            - MultiIndex: renamed to `"__index_level_i__"`, where `i` is the index level.
            - Remaining columns: renamed to the string `"None"`.
        - If the columns were named using a `RangeIndex` (e.g. by `df = pd.DataFrame(np.zeros((10, 4)))`), then these
          will be renamed to string representations of the integers corresponding to the column position (e.g.
          `["0", "1", "2", "3"]` in the previous example).
        - Duplicated column names, and clashes caused by renaming to existing column names, are handled by prepending
          and appending `"_"` characters. e.g. `pd.DataFrame(np.zeros((10, 2)), columns=["col", "col"])` would become
          `pd.DataFrame(np.zeros((10, 2)), columns=["col", "_col_"])`.
        - If the `index_columns` argument is provided, the index column(s) will be renamed to these provided name(s).
        - Rules about column names specified above apply to the `name` field of `pd.Series`.

        Parameters
        ----------
        symbol : str
            The symbol to perform the renaming on.
        index_columns : Optional[Union[str, List[str]]], default=None
            Explicit names for the index columns. If None, uses defaults specified above. If a `str`, the existing data
            must have a single-level (non-MultiIndex) timeseries index. If `List[str]`, the length of the list must
            equal the number of indexes of the existing data.
        prune_previous_version : Optional[bool], default=None
            If True, removes previous versions from the version list. If None, the value is taken from the
            library configuration.

        Returns
        -------
        VersionedItem
            Structure containing information including the version number of the written symbol in the store. The data
            and metadata attributes will not be populated. If no renaming occurs because the data is already
            Arrow-compatible, the version field will be that of the latest live version for the symbol.

        Raises
        ------
        NoSuchVersionException
            If the symbol does not exist or has been deleted.
        UserInputException
            If the number of `index_columns` provided does not match the data on-disk.
            If `index_columns` is specified, but there is an existing column name that clashes with at least one of the
            specified index columns.
        SchemaException
            If the existing data is recursively normalized, pickled, or a numpy array.
        InternalException
            If the existing data contains multiple identical integer index/column names. This data is already corrupted
            and cannot be read, and should be deleted and re-created without duplicate integer column names.

        Examples
        --------

        >>> input_df = pd.DataFrame({None: [0], "": [1], 10: [2], "10": [3]}, index=pd.date_range("2026-06-06", periods=1))
        >>> lib.write("sym", input_df)
        >>> lib.rename_columns_arrow_compat("sym")
        >>> output_df = lib.read("sym").data
        >>> output_df.index.name
        "__index__"
        >>> output_df.columns.to_list()
        ["None", "__empty__", "10", "_10_"]
        >>> input_df = pd.DataFrame({"col": [0]}, index=pd.MultiIndex.from_arrays([[pd.Timestamp(0)], ["AAPL"]]))
        >>> list(input_df.index.names)
        [None, None]
        >>> lib.write("sym", input_df)
        >>> lib.rename_columns_arrow_compat("sym", index_columns=["ts", "ticker"])
        >>> output_df = lib.read("sym").data
        >>> list(output_df.index.names)
        ["ts", "ticker"]
        """
        explicit_index_names = None
        if isinstance(index_columns, str) and len(index_columns):
            explicit_index_names = [index_columns]
        elif (
            isinstance(index_columns, list)
            and len(index_columns) > 0
            and all(isinstance(elem, str) for elem in index_columns)
            and len(index_columns) == len(set(index_columns))
            and "" not in index_columns
        ):
            explicit_index_names = index_columns
        elif index_columns is not None:
            raise UserInputException(
                f"index_columns arg to rename_columns_arrow_compat must be a non-empty str or list of unique, non-empty str, received {index_columns!r}"
            )

        prune_previous_version = resolve_defaults(
            "prune_previous_version",
            self._lib_cfg.lib_desc.version.write_options,
            global_default=False,
            existing_value=prune_previous_version,
        )

        cxx_versioned_item = self.version_store._rename_columns_arrow_compat(
            symbol, explicit_index_names, prune_previous_version
        )
        return self._convert_thin_cxx_item_to_python(cxx_versioned_item, None)

    def head(
        self,
        symbol: str,
        n: Optional[int] = 5,
        as_of: Optional[VersionQueryInput] = None,
        columns: Optional[List[str]] = None,
        **kwargs,
    ) -> VersionedItem:
        """
        Read the first n rows of data for the named symbol.
        If n is negative, return all rows EXCEPT the last n rows.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        n : 'Optional[int]', default=5
            number of rows to select
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.
        columns: `list`
            Which columns to return for a dataframe.

        Returns
        -------
        VersionedItem
        """
        self._validate_kwargs("head", self._valid_read_kwargs.union({"implement_read_index"}), kwargs)
        implement_read_index, version_query, read_options, read_query = self._read_preamble(
            as_of,
            date_range=None,
            row_range=None,
            columns=columns,
            query_builder=QueryBuilder().head(n),
            streaming_read=False,
            **kwargs,
        )
        read_result = self._read_dataframe(symbol, version_query, read_query, read_options)
        return self._post_process_dataframe(read_result, read_query, implement_read_index, head=n)

    def tail(
        self, symbol: str, n: int = 5, as_of: VersionQueryInput = None, columns: Optional[List[str]] = None, **kwargs
    ) -> VersionedItem:
        """
        Read the last n rows of data for the named symbol.
        If n is negative, return all rows EXCEPT the first n rows.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        n : 'Optional[int]', default=5
            number of rows to select
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.
        columns: `list`
            Which columns to return for a dataframe.

        Returns
        -------
        VersionedItem
        """
        self._validate_kwargs("tail", self._valid_read_kwargs.union({"implement_read_index"}), kwargs)
        implement_read_index, version_query, read_options, read_query = self._read_preamble(
            as_of,
            date_range=None,
            row_range=None,
            columns=columns,
            query_builder=QueryBuilder().tail(n),
            streaming_read=False,
            **kwargs,
        )
        read_result = self._read_dataframe(symbol, version_query, read_query, read_options)
        return self._post_process_dataframe(read_result, read_query, implement_read_index, tail=n)

    def _read_dataframe(self, symbol, version_query, read_query, read_options):
        return ReadResult(*self.version_store.read_dataframe_version(symbol, version_query, read_query, read_options))

    def _read_modify_write(
        self,
        source_symbol: str,
        query_builder: QueryBuilder,
        target_symbol: Optional[str] = None,
        as_of: Optional[VersionQueryInput] = None,
        date_range: Optional[DateRangeInput] = None,
        row_range: Optional[Tuple[int, int]] = None,
        columns: Optional[List[str]] = None,
        metadata: Optional[Any] = None,
        prune_previous_versions: bool = False,
        **kwargs,
    ):
        if target_symbol is None:
            target_symbol = source_symbol
        udm = normalize_metadata(metadata)
        query_builder = copy.deepcopy(query_builder)
        version_query, read_options, read_query = self._get_queries(
            as_of=as_of,
            date_range=date_range,
            row_range=row_range,
            columns=columns,
            query_builder=query_builder,
            **kwargs,
        )
        return self.version_store._read_modify_write(
            source_symbol, target_symbol, udm, version_query, read_query, read_options, prune_previous_versions
        )

    def _post_process_dataframe(self, read_result, read_query, implement_read_index=False, head=None, tail=None):
        # Range filters for arrow are processed inside C++ layer. So we skip the post-processing in this case.
        if not isinstance(read_result.frame_data, ArrowOutputFrame):
            index_type = read_result.norm.df.common.WhichOneof("index_type")
            index_is_rowcount = (
                index_type == "index"
                and not read_result.norm.df.common.index.is_physically_stored
                and len(read_result.frame_data.index_columns) == 0
            )
            if implement_read_index and read_query.columns == [] and index_is_rowcount:
                row_range = None
                if head:
                    row_range = (0, head)
                elif tail:
                    row_range = (-tail, None)
                else:
                    post_processing_filter = read_query.post_processing_filter()
                    if isinstance(post_processing_filter, _RowRange):
                        # Compute n_rows from the filter, clamped to the total symbol row count.
                        # This helps us to match _denormalize_single_index.
                        total_rows = read_result.frame_data.row_count
                        n_rows = max(0, min(post_processing_filter.end, total_rows) - post_processing_filter.start)
                        row_range = (0, n_rows)
                return self._postprocess_df_with_only_rowcount_idx(read_result, row_range)

            if read_query.post_processing_filter() is not None and read_query.needs_post_processing:
                # post filter
                start_idx, end_idx = self._compute_filter_start_end_row(read_result, read_query)
                row_count = end_idx - start_idx
                data = []
                for c in read_result.frame_data.data:
                    # Arrow string columns are a list of RecordBatchData already truncated in C++ so only numpy columns are trimmed here.
                    data.append(c if _is_arrow_column(c) else c[start_idx:end_idx])
                read_result.frame_data = FrameData(
                    data,
                    read_result.frame_data.names,
                    read_result.frame_data.index_columns,
                    row_count,
                    read_result.frame_data.offset,
                )

        vitem = self._adapt_read_res(read_result)

        # Handle custom normalized data
        if len(read_result.node_read_results) > 0:
            meta_struct = denormalize_user_metadata(read_result.mmeta)
            key_map = {
                v.sym: self._adapt_frame_data(v.frame_data, v.norm, v.sort_order) for v in read_result.node_read_results
            }
            original_data = Flattener().create_original_obj_from_metastruct(meta_struct, key_map)

            return VersionedItem(
                symbol=meta_struct["symbol"],
                library=vitem.library,
                data=original_data,
                version=vitem.version,
                metadata=vitem.metadata,
                host=vitem.host,
                timestamp=vitem.timestamp,
            )

        return vitem

    def _compute_filter_start_end_row(self, read_result, read_query):
        start_idx = end_idx = None
        row_filter = read_query.post_processing_filter()
        if isinstance(row_filter, _RowRange):
            start_idx = row_filter.start - read_result.frame_data.offset
            end_idx = row_filter.end - read_result.frame_data.offset
        elif isinstance(row_filter, _IndexRange):
            index = read_result.frame_data.data[0]
            if len(index) != 0:
                start_idx = index.searchsorted(datetime64(row_filter.start_ts, "ns"), side="left")
                end_idx = index.searchsorted(datetime64(row_filter.end_ts, "ns"), side="right")
        elif row_filter is not None:
            raise ArcticNativeException(f"Unrecognised index_range type: {type(row_filter)}")
        # Resolve start_idx/end_idx (may be negative or beyond row_count) into valid bounds within [0, row_count].
        start, stop, _ = slice(start_idx, end_idx).indices(read_result.frame_data.row_count)
        return (start, stop)

    def _find_version(
        self, symbol: str, as_of: Optional[VersionQueryInput] = None, raise_on_missing: Optional[bool] = False, **kwargs
    ) -> Optional[VersionedItem]:
        version_query = self._get_version_query(as_of, **kwargs)
        version_handle = self.version_store.find_version(symbol, version_query)

        if version_handle is None and raise_on_missing:
            raise KeyError(f"Cannot find version for symbol={symbol},as_of={as_of}")

        return version_handle

    def read_index(self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs) -> pd.DataFrame:
        """
        Read the index key for the named symbol.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        Pandas DataFrame representing the index key in a human-readable format.
        """
        self._validate_kwargs(
            "read_index",
            {
                "iterate_snapshots_if_tombstoned",
            },
            kwargs,
        )

        version_query = self._get_version_query(as_of, **kwargs)
        data = denormalize_dataframe(self.version_store.read_index(symbol, version_query))
        return data

    def restore_version(self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs) -> VersionedItem:
        """
        Makes the latest version of the symbol equal to the as_of specified version.
        lib.restore_version(sym, as_of) is semantically equivalent o lib.write(sym, lib.read(sym, as_of).data)

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        VersionedItem
            Includes the version number that was just written.
        """
        self._validate_kwargs("restore_version", self._valid_read_kwargs, kwargs)

        version_query = self._get_version_query(as_of, **kwargs)
        read_result = ReadResult(*self.version_store.restore_version(symbol, version_query))
        meta = denormalize_user_metadata(read_result.udm, self._normalizer)

        return VersionedItem(
            symbol=read_result.version.symbol,
            library=self._library.library_path,
            data=None,
            version=read_result.version.version,
            metadata=meta,
            host=self.env,
            timestamp=read_result.version.timestamp,
        )

    def list_symbols_with_incomplete_data(self) -> List[str]:
        """
        List all symbols with previously written un-indexed chunks of data, produced by a tick collector or parallel
        writes/appends.

        Returns
        -------
        List[str]
            A list of the symbols with incomplete data segments.
        """
        return list(self.version_store.get_incomplete_symbols())

    def remove_incomplete(self, symbol: Union[str, StageResult, List[StageResult]]) -> None:
        """
        Remove previously written un-indexed chunks of data, produced by a tick collector or parallel
        writes/appends.

        Parameters
        ----------
        symbol : `str`, `StageResult`, or `List[StageResult]`
            If a symbol name (`str`), removes all incomplete segments for that symbol.
            If a `StageResult` or list of them, removes only the APPEND_DATA keys named by
            those stage result(s). Missing keys are ignored.
        """
        if isinstance(symbol, StageResult):
            symbol = [symbol]
        self.version_store.remove_incomplete(symbol)

    def compact_incomplete(
        self,
        symbol: str,
        append: bool,
        convert_int_to_float: bool,
        via_iteration: Optional[bool] = True,
        metadata: Optional[Any] = None,
        prune_previous_version: Optional[bool] = None,
        validate_index: bool = False,
        delete_staged_data_on_failure: bool = False,
        stage_results: Optional[List[StageResult]] = None,
    ) -> VersionedItem:
        """
        Compact previously written un-indexed chunks of data, produced by a tick collector or parallel
        writes/appends.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        append : `bool`
            Whether the un-indexed chunks of data should be appended to the previous version, or treated like a `write`
            operation.
        convert_int_to_float : `bool`
            Convert integers to floating point type.
        via_iteration: `Optional[bool]`, default=True
            Tick collectors can always write data in the correct order, so don't
            need to iterate the keys, which is faster. Everything else needs to
            set this to True.
        metadata : `Optional[Any]`, default=None
            Add user-defined metadata in the same way as write etc
        prune_previous_version
            Removes previous (non-snapshotted) versions from the database.
        validate_index: bool, default=False
            If True, will verify that the index of the symbol after this operation supports date range searches and
            update operations. This requires that the indexes of the incomplete segments are non-overlapping with each
            other, and, in the case of append=True, fall after the last index value in the previous version.
            For Arrow input data, ArcticDB checks the index column directly.
        delete_staged_data_on_failure : bool, default=False
            Determines the handling of staged data when an exception occurs during the execution of the
            ``compact_incomplete`` function.

            - If set to True, all staged data for the specified symbol will be deleted if an exception occurs.
            - If set to False, the staged data will be retained and will be used in subsequent calls to
              ``compact_incomplete``.

            To manually delete staged data, use the ``remove_incomplete`` function.
        stage_results: Optional[List[StageResult]], default=None
            If specified, only the data corresponding to the provided ``StageResult``s will be finalized. See ``stage``.
        Returns
        -------
        VersionedItem
            The data attribute will be None.
        """
        prune_previous_version = resolve_defaults(
            "prune_previous_version", self._write_options(), global_default=False, existing_value=prune_previous_version
        )
        udm = normalize_metadata(metadata)

        compaction_result = self.version_store.compact_incomplete(
            symbol,
            append,
            convert_int_to_float,
            via_iteration,
            udm,
            prune_previous_version,
            validate_index,
            delete_staged_data_on_failure,
            stage_results=stage_results,
        )

        if isinstance(compaction_result, ae.version_store.VersionedItem):
            return self._convert_thin_cxx_item_to_python(compaction_result, metadata)
        elif isinstance(compaction_result, List):
            # We expect this to be a list of errors
            check(compaction_result, "List of errors in compaction result should never be empty")
            check(
                all(isinstance(c, KeyNotFoundInStageResultInfo) for c in compaction_result),
                "Compaction errors should always be KeyNotFoundInStageResultInfo",
            )
            raise MissingKeysInStageResultsError(
                "Missing keys during compaction", tokens_with_missing_keys=compaction_result
            )
        else:
            raise RuntimeError(
                f"Unexpected type for compaction_result {type(compaction_result)}. This indicates a bug in ArcticDB."
            )

    @staticmethod
    def _get_index_columns_from_descriptor(descriptor):
        norm_info = descriptor.normalization
        stream_descriptor = descriptor.stream_descriptor
        # For explicit integer indexes, the index is actually present in the first column even though the field_count
        # is 0.
        idx_type = norm_info.df.common.WhichOneof("index_type")
        if idx_type == "index":
            last_index_column_idx = 1 if norm_info.df.common.index.is_physically_stored else 0
        else:
            # The value of field_count is len(index) - 1
            last_index_column_idx = 1 + norm_info.df.common.multi_index.field_count

        index_columns = []
        for field_idx in range(last_index_column_idx):
            index_columns.append(stream_descriptor.fields[field_idx].name)

        return index_columns

    @staticmethod
    def _arrow_output_frame_to_table(frame_data: ArrowOutputFrame) -> "pa.Table":
        record_batches = [
            pa.RecordBatch._import_from_c(rb.array(), rb.schema()) for rb in frame_data.extract_record_batches()
        ]
        if len(record_batches) == 0:
            # We get an empty list of record batches when output has no columns
            return pa.Table.from_arrays([])
        return pa.Table.from_batches(record_batches)

    def _adapt_frame_data(self, frame_data, norm, sort_order):
        if isinstance(frame_data, ArrowOutputFrame):
            table = self._arrow_output_frame_to_table(frame_data)
            data = self._normalizer.denormalize(table, norm)
            if norm.HasField("custom"):
                raise ArcticDbNotYetImplemented(
                    "Denormalizing custom normalized data is not supported with Arrow output_format"
                )
            if self._test_convert_arrow_back_to_pandas:
                data = convert_arrow_to_pandas_for_tests(data)
            # Without polars installed, data written by Polars is returned as PyArrow
            if (
                frame_data.output_format == InternalArrowOutputFormat.POLARS
                and _POLARS_AVAILABLE
                and not norm.WhichOneof("input_type") == "msg_pack_frame"
            ):
                data = pl.from_arrow(data, rechunk=False)
                if isinstance(data, pl.Series):
                    data = data.rename(polars_series_name(norm))
                data = self._apply_polars_sorted_flag_to_index(data, sort_order, norm)
        else:
            data = self._normalizer.denormalize(frame_data, norm)
            if norm.HasField("custom"):
                data = self._custom_normalizer.denormalize(data, norm.custom)

        return data

    @staticmethod
    def _apply_polars_sorted_flag_to_index(data, sort_order, norm):
        # Only ASCENDING / DESCENDING are verified. UNKNOWN covers symbols written by paths that do not check
        # monotonicity (e.g. Arrow writes) or by ArcticDB versions before sortedness was tracked, so we cannot
        # safely tell Polars the column is sorted.
        if sort_order not in (SortedValue.ASCENDING, SortedValue.DESCENDING):
            return data
        if not _has_physically_stored_index(norm):
            return data
        if isinstance(data, pl.DataFrame):
            if len(data.columns) == 0:
                return data
            # The index column is always the first column.
            index_col = data.columns[0]
            return data.with_columns(pl.col(index_col).set_sorted(descending=(sort_order == SortedValue.DESCENDING)))
        else:  # Series
            return data.set_sorted(descending=(sort_order == SortedValue.DESCENDING))

    def _adapt_read_res(self, read_result: ReadResult) -> VersionedItem:
        data = self._adapt_frame_data(read_result.frame_data, read_result.norm, read_result.sort_order)

        if isinstance(read_result.version, list):
            versions = []
            for idx in range(len(read_result.version)):
                versions.append(
                    VersionedItem(
                        symbol=read_result.version[idx].symbol,
                        library=self._library.library_path,
                        data=None,
                        version=read_result.version[idx].version,
                        metadata=denormalize_user_metadata(read_result.udm[idx], self._normalizer),
                        host=self.env,
                        timestamp=read_result.version[idx].timestamp,
                    )
                )
            return VersionedItemWithJoin(
                versions=versions,
                data=data,
            )
        else:
            return VersionedItem(
                symbol=read_result.version.symbol,
                library=self._library.library_path,
                data=data,
                version=read_result.version.version,
                metadata=denormalize_user_metadata(read_result.udm, self._normalizer),
                host=self.env,
                timestamp=read_result.version.timestamp,
            )

    def list_versions(
        self,
        symbol: Optional[str] = None,
        snapshot: Optional[str] = None,
        latest_only: Optional[bool] = False,
        iterate_on_failure: Optional[bool] = False,
        skip_snapshots: Optional[bool] = False,
    ) -> List[Dict]:
        """
        Return a list of versions filtered by the passed in parameters.

        Parameters
        ----------
        symbol : `Optional[str]`, default=None,
            Symbol to return versions for.  If None, returns versions for all of the symbols in the library.
        snapshot : `Optional[str]`, default=None,
            Return the versions contained in the named snapshot.

            Limitation: If this is specified then every element in the returned list will have `'deleted'=False`. This may
            change in future.
        latest_only : `bool`
            Only include the latest version for each returned symbol. Has no effect if `snapshot` argument is also
            specified.
        iterate_on_failure: `bool`
            DEPRECATED: Passing this doesn't change behavior
        skip_snapshots: `bool`
            Don't populate version list with snapshot information.
            Can improve performance significantly if there are many snapshots.

        Examples
        --------

        >>> lib.list_versions()
        >>>
        [{'symbol': '100m',
          'version': 0,
          'date': Timestamp('2021-09-23 11:48:18.053074428+0000', tz='UTC'),
          'deleted': False,
          'snapshots': []},
         {'symbol': '50m',
          'version': 0,
          'date': Timestamp('2021-09-23 11:34:33.560910368+0000', tz='UTC'),
          'deleted': True,
          'snapshots': ["my_snapshot"]},
        ...

        Returns
        -------
        `List[Dict]`
            List of dictionaries describing the discovered versions in the library.
        """
        if iterate_on_failure:
            log.warning(
                "The iterate_on_failure argument is deprecated and will soon be removed. It's safe to remove since it doesn't change behavior."
            )

        if latest_only and snapshot and not NativeVersionStore._warned_about_list_version_latest_only_and_snapshot:
            log.warning("latest_only has no effect when snapshot is specified")
            NativeVersionStore._warned_about_list_version_latest_only_and_snapshot = True

        result = self.version_store.list_versions(symbol, snapshot, latest_only, skip_snapshots)
        # Scalar pd.to_datetime builds a throwaway one-element DatetimeIndex per call, so convert the whole
        # column of epoch-nanosecond creation timestamps in one go instead of once per version.
        dates = pd.DatetimeIndex(
            np.fromiter((version_result[2] for version_result in result), dtype=np.int64, count=len(result)).view(
                "M8[ns]"
            ),
            tz="UTC",
        )
        return [
            {
                "symbol": version_result[0],
                "version": version_result[1],
                "date": date,
                "deleted": version_result[4],
                "snapshots": version_result[3],
            }
            for version_result, date in zip(result, dates)
        ]

    def list_symbols(
        self,
        all_symbols: Optional[bool] = False,
        snapshot: Optional[str] = None,
        regex: Optional[str] = None,
        prefix: Optional[str] = None,
        use_symbol_list: Optional[bool] = None,
    ) -> List[str]:
        """
        Return the symbols in this library.

        Parameters
        ----------
        all_symbols : `Optional[bool]`, default=False
            If True returns all symbols under all snapshots, even if the symbol has been deleted
            in the current version (i.e. it exists under a snapshot... Default: False
        snapshot : `Optional[str]`, default=None
            Return the symbols available under the specified snapshot.
        regex : `Optional[str]`, default=None
            filter symbols by the passed in regular expression
        prefix : `Optional[str]`, default=None
            filter symbols by the given prefix. Only supported by S3 backend for now.
        use_symbol_list: `Optional[bool]`, default=None
            If False, ignore the symbol list cache and get all symbols using iteration.
            ignored if all_symbols=True. If None, uses the library config (which is True by default)

        Examples
        --------

        >>> lib.list_symbols()
        ['test_symbol', 'symbol', '50m']

        Returns
        -------
        `List[str]`
            String list of symbols in the library.
        """
        if all_symbols:
            if use_symbol_list:
                log.warning("Cannot use symbol list with all_symbols=True as it only stores undeleted symbols")
            use_symbol_list = False
        return list(self.version_store.list_streams(snapshot, regex, prefix, use_symbol_list, all_symbols))

    def compact_symbol_list(self) -> int:
        """
        Compact the symbol list cache into a single key in the storage

        Returns
        -------
        The number of symbol list keys prior to compaction


        Raises
        ------
        PermissionException
            Library has been opened in read-only mode
        InternalException
            Storage lock required to compact the symbol list could not be acquired
        """
        return self.version_store.compact_symbol_list()

    def list_snapshots(self, load_metadata: Optional[bool] = True) -> Dict[str, Any]:
        """
        List the snapshots in the library.

        Parameters
        ----------
        load_metadata : `Optional[bool]`, default=True
            Load the snapshot metadata. May be slow so opt for false if you don't need it.

        Returns
        -------
        `Dict[str, Any]`
            Dictionary mapping snapshot names to their associated metadata, or to Nones if load_metadata is False.
        """
        snap_data = self.version_store.list_snapshots(load_metadata)
        denormalized_snap_data = {}
        for snap_name, normalized_metadata in snap_data:
            metadata = denormalize_user_metadata(normalized_metadata) if normalized_metadata else None
            denormalized_snap_data[snap_name] = metadata

        return denormalized_snap_data

    def snapshot(
        self,
        snap_name: str,
        metadata: Optional[Any] = None,
        skip_symbols: Optional[List[str]] = None,
        versions: Optional[Dict[str, int]] = None,
        allow_partial_snapshot: Optional[bool] = False,
    ):
        """
        Create a named snapshot of the data within a library.

        By default, the latest version of each active symbol at the time of snapshot creation will be contained within
        the snapshot. The symbols and versions contained within the snapshot will persist regardless of new symbols
        and versions written to the library post snapshot creation.

        ``NoSuchVersionException`` will be thrown if no symbol exist in the library

        Parameters
        ----------
        snap_name : `str`
            Name of the snapshot.
        metadata : `Optional[Any]`, default=None
            Optional metadata to persist along with the snapshot.
        skip_symbols : `Optional[List[str]]`, default=None
            Optional list of symbols to be excluded from the snapshot.
        versions: `Optional[Dict[str, int]]`, default=None
            Optional dictionary of versions of the symbols to include in the snapshot.
        allow_partial_snapshot: Optional[bool], default=False
            Changes the behaviour if either a symbol or the version of symbol specified in versions does not exist or has been deleted in the library:
            - True: the snapshot will be created with all of the symbol-version pairs that do exist from the versions dict
                    If none of the symbol-verison pairs exists, ``NoSuchVersionException`` will be thrown
            - False: ``NoSuchVersionException`` will be thrown
        """
        if not skip_symbols:
            skip_symbols = []
        if not versions:
            versions = {}
        metadata = normalize_metadata(metadata)

        self.version_store.snapshot(snap_name, metadata, skip_symbols, versions, allow_partial_snapshot)

    def delete_snapshot(self, snap_name: str):
        """
        Delete a named snapshot. This may be slow if the given snapshot is the last reference to the underlying
        symbol(s) as the associated data will have to be removed as well.

        Parameters
        ----------
        snap_name : `str`
            The snapshot name to delete.
        """
        self.version_store.delete_snapshot(snap_name)

    def add_to_snapshot(
        self, snap_name: str, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None, **kwargs
    ):
        """
        Add items to a snapshot. Will replace if the snapshot already contains an entry for a particular symbol.

        Note: attempt to add non-existing symbol or version to a snapshot will not fail, but will have no effect
              on the snapshot.

        Parameters
        ----------
        snap_name : `str`
            The snapshot name to modify.
        symbols : `List[str]`
            The symbols to add/modify entries for.
        as_ofs : `Optional[List[VersionQueryInput]]`, default=None
            List of version queries. See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.
        """
        self._validate_kwargs(
            "add_to_snapshot",
            {
                "iterate_snapshots_if_tombstoned",
            },
            kwargs,
        )

        version_queries = self._get_version_queries(len(symbols), as_ofs, **kwargs)
        self.version_store.add_to_snapshot(snap_name, symbols, version_queries)

    def remove_from_snapshot(self, snap_name: str, symbols: List[str], versions: List[int]):
        """
        Remove items from a snapshot

        Note: attempt to remove non-existing symbol or version from a snapshot will not fail, but will have no effect
              on the snapshot.

        Parameters
        ----------
        snap_name : `str`
            The snapshot name to modify.
        symbols : List[str]
            The symbols to remove entries for.
        versions : List[int]
            The versions to remove entries for.
            i-th entry corresponds to i-th element of `symbols`.
        """
        self.version_store.remove_from_snapshot(snap_name, symbols, versions)

    def delete(self, symbol: str, date_range: Optional[DateRangeInput] = None, **kwargs):
        """
        Delete all versions of the item from the library which aren't part of at least one snapshot.

        Note that this requires data to be removed from the underlying storage which can be slow if the underlying
        delete primitives offered by the storage are slow.

        This method does not remove any ``incomplete`` data, i.e. data written with ``append(..., incomplete=True)`` or
        ``write(..., incomplete=True)``, use ``remove_incomplete`` for that.

        Parameters
        ----------
        symbol : `str`
            Symbol name to delete
        date_range: `Optional[DateRangeInput]`, default=None
            If provided, deletes rows that fall within the given range from the latest live version. Note this is
            end-inclusive.
            If not provided then all versions of the symbol will be removed in their entirety (unless accessible via at
            least one snapshot).
        prune_previous_versions : `Optional[bool]`, default=False
            Remove previous versions from version list. Uses library default if left as None.
        """
        self._validate_kwargs(
            "delete",
            {"dynamic_schema", "prune_previous_versions", "prune_previous_version"},
            kwargs,
        )

        if date_range is not None:
            proto_cfg = self._lib_cfg.lib_desc.version.write_options
            dynamic_schema = resolve_defaults("dynamic_schema", proto_cfg, False, **kwargs)
            # All other methods use prune_previous_version, but also support prune_previous_versions here in case
            # anyone is relying on it
            prune_previous_versions = _assume_false("prune_previous_versions", kwargs)
            if prune_previous_versions:
                prune_previous_version = True
            else:
                prune_previous_version = resolve_defaults(
                    "prune_previous_version", proto_cfg, global_default=False, **kwargs
                )
            update_query = _PythonVersionStoreUpdateQuery()
            update_query.row_filter = _normalize_dt_range(date_range)
            self.version_store.delete_range(symbol, update_query, dynamic_schema, prune_previous_version)

        else:
            self.version_store.delete(symbol)

    def delete_version(self, symbol: str, version_num: int, *_):
        """
        Delete the given version of this symbol.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        version_num : `int`
            Version to be deleted.
        """
        self.version_store.delete_version(symbol, version_num)

    def delete_versions(self, symbol: str, versions: List[int]):
        """
        Delete the given versions of this symbol.

        Parameters
        ----------
        symbol : `str`
            Symbol name.
        versions : `List[int]`
            Versions to be deleted.
        """
        self.version_store.delete_versions(symbol, versions)

    def batch_delete_versions(self, symbols: List[str], versions: List[List[int]]) -> List[Optional[DataError]]:
        """
        Delete the given versions of the given symbols.
        Batch equivalent of `delete_version` and `delete_versions`.

        see `delete_version` and `delete_versions` for more details.

        Parameters
        ----------
        symbols : `List[str]`
            Symbols to delete versions for.
        versions : `List[List[int]]`
            Versions to delete for each symbol.
            If there are no versions left for the symbol, the symbol will be deleted.

        Returns
        -------
        `List[DataError]`
            List of DataError objects, one for each symbol that was not deleted due to an error.
            If the symbol was already deleted, there will be no error, just a warning.

        Raises
        ------
        ValueError
            If versions is empty for any symbol.
        """
        # make sure that the versions are not empty
        for symbol, version_ids in zip(symbols, versions):
            if not version_ids:
                raise ValueError(f"version_ids cannot be empty for symbol '{symbol}'")
        return self.version_store.batch_delete(symbols, versions)

    def batch_delete_symbols(self, symbols: List[str]) -> List[Optional[DataError]]:
        """
        Delete all versions of the given symbols.

        Batch equivalent of `delete`.

        see `delete` for more details.

        Parameters
        ----------
        symbols : `List[str]`
            Symbols to delete all versions for.

        Returns
        -------
        `List[DataError]`
            List of DataError objects, one for each symbol that was not deleted due to an error.
            If the symbol was already deleted, there will be no error, just a warning.
        """
        return self.version_store.batch_delete(symbols, [[] for _ in symbols])

    def prune_previous_versions(self, symbol: str):
        """
        Removes all (non-snapshotted) versions from the database for the given symbol, except the latest.

        Parameters
        ----------
        symbol : `str`
            Symbol name to prune.
        """
        self.version_store.prune_previous_versions(symbol)

    def _prune_previous_versions(
        self, symbol: str, keep_mins: Optional[int] = 120, keep_version: Optional[int] = None, *_
    ):
        """
        Removes all (non-snapshotted) versions older than keep_mins from the database for the given symbol, except the
        latest.

        Parameters
        ----------
        symbol : `str`
            symbol name to prune
        keep_mins : 'Optional[int]', default=120
            Delete versions older than keep_mins
        keep_version:  `Optional[int]`, default=None
            Version number not to be deleted
        """

        versions = [ver for ver in self.list_versions(symbol) if ver["deleted"] is False]
        # We never prune the latest version
        if len(versions) < 2:
            return
        if not all(versions[i]["version"] > versions[i + 1]["version"] for i in range(len(versions) - 1)):
            log.error("Unexpected version list received, not sorted. Aborting prune previous")
            return
        versions = versions[1:]
        versions = filter(lambda v: v["version"] != keep_version, versions)
        keep_date = Timestamp.utcnow() - Timedelta(minutes=keep_mins)
        delete_versions = list(map(lambda v: v["version"], filter(lambda v: v["date"] < keep_date, versions)))

        log.info(f"Start deleting versions: {delete_versions} for symbol {symbol}")
        self.delete_versions(symbol, delete_versions)
        log.info(f"Done deleting versions: {delete_versions} for symbol {symbol}")

    def has_symbol(
        self, symbol: str, as_of: Optional[VersionQueryInput] = None, iterate_on_failure: Optional[bool] = False
    ) -> bool:
        """
        Return True if the 'symbol' exists in this library AND the symbol isn't deleted in the specified as_of.
        It's possible for a deleted symbol to exist in snapshots.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.
        iterate_on_failure: `Optional[bool]`, default=False
            DEPRECATED: Passing this doesn't change behavior

        Returns
        -------
        `bool`
            True if the symbol exists as_of the specified revision, False otherwise.
        """
        if iterate_on_failure:
            log.warning(
                "The iterate_on_failure argument is deprecated and will soon be removed. It's safe to remove since it doesn't change behavior."
            )

        return self._find_version(symbol, as_of=as_of, raise_on_missing=False) is not None

    def column_names(self, symbol: str, as_of: Optional[VersionQueryInput] = None) -> List[str]:
        """
        Get the column names of the data for a given symbol.

        Parameters
        ----------
        symbol : `str`
            Symbol name
        as_of : `Optional[VersionQueryInput]`, default=None,
            See documentation of `read` method for more details.

        Returns
        -------
        `List[str]`
            A list of column names associated with the symbol as of the specified revision.
        """
        return self.get_info(symbol, version=as_of)["col_names"]["columns"]

    def update_time(self, symbol: str, as_of: Optional[VersionQueryInput] = None) -> datetime64:
        """
        Get the time of the most recent update for a symbol in a given version.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `datetime64`
            The time that the specified revision of the symbol was updated.
        """
        version_query = self._get_version_query(as_of)
        return datetime64(self.version_store.get_update_time(symbol, version_query), "ns")

    def update_times(self, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None) -> List[datetime64]:
        """
        Get the time of the most recent update for a list of symbols in given versions.

        Parameters
        ----------
        symbols : `List[str]`
            symbol names
        as_ofs: `Optional[List[VersionQueryInput]]`, default=None
            See documentation of `read` method for more details.
            i-th entry corresponds to i-th element of `symbols`.

        Returns
        -------
        `List[datetime64]`
            List of the times that the specified revisions of the symbols were updated.
        """
        version_queries = self._get_version_queries(len(symbols), as_ofs)
        return [datetime64(t, "ns") for t in self.version_store.get_update_times(symbols, version_queries)]

    def read_metadata(self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs) -> VersionedItem:
        """
        Return the metadata saved for a symbol.  This method is fast as it doesn't actually load the data.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `VersionedItem`
            Structure including the metadata read from the store.
            The data attribute will not be populated.
        """
        self._validate_kwargs(
            "read_metadata",
            {
                "iterate_snapshots_if_tombstoned",
            },
            kwargs,
        )

        version_query = self._get_version_query(as_of, **kwargs)
        version_item, udm = self.version_store.read_metadata(symbol, version_query)
        meta = denormalize_user_metadata(udm, self._normalizer) if udm else None

        return VersionedItem(
            symbol=symbol,
            library=self._library.library_path,
            data=None,
            version=version_item.version,
            metadata=meta,
            host=self.env,
            timestamp=version_item.timestamp,
        )

    def get_type(self) -> str:
        return self._lib_cfg.lib_desc.WhichOneof("store_type")

    def get_normalizer_for_item(self, item):
        """
        Useful util to get the normalizer that will be used for any given item.
        """
        return self._normalizer.get_normalizer_for_type(item)

    def will_item_be_pickled(self, item, recursive_normalizers: Optional[bool] = None):
        """
        Check if the data will be pickled.

        Parameters
        ----------
        item : `Any`
            Data to be checked.
        recursive_normalizers : `Optional[bool]`, default=None
            Whether recursive normalizer is enabled.
            This should be provided if `recursive_normalizers` is also provided to `write`.
            Otherwise, the fallback logic for environment variables, library config
            options, etc will be used, as in `write`.
            This parameter WILL NOT affect the behavior of this method, for the reason stated
            in below `Notes` section, but rather giving better warning messages for
            recursive normalizable data.

        Notes
        ----------
        There is disparity between `will_item_be_pickled` and `is_symbol_pickled`.
        For recursively normalized data, regardless of whether it's partially pickled or not,
        `is_symbol_pickled` returns False and `will_item_be_pickled` returns True

        Returns
        -------
        `bool`
            True if the item will be pickled, False otherwise.
            Note that for the sake of backward compatibility, even if item can be
            recursively normalized, it is considered `pickled` as well.
        """
        result = False
        try:
            _udm, _item, norm_meta = self._try_normalize(
                symbol="",
                dataframe=item,
                metadata=None,
                pickle_on_failure=False,
                dynamic_strings=False,  # TODO: Enable it when on by default.
                coerce_columns=None,
            )
            result = norm_meta.WhichOneof("input_type") == "msg_pack_frame"
        except Exception:
            # This will also log the exception inside composite normalizer's normalize
            result = True

        log_warning_message = get_config_int("VersionStore.WillItemBePickledWarningMsg") != 0 and log.is_active(
            _LogLevel.WARN
        )
        if result and log_warning_message:
            proto_cfg = self._lib_cfg.lib_desc.version.write_options
            resolved_recursive_normalizers = self._is_recursive_normalizers_enabled(
                **{"recursive_normalizers": recursive_normalizers}
            )
            warning_msg = ""
            is_recursive_normalize_preferred, _, _ = self._try_flatten(item, "")
            if resolved_recursive_normalizers and is_recursive_normalize_preferred:
                warning_msg = (
                    "As recursive_normalizers is enabled, the item will be "
                    "recursively normalized in `write`. However, this API will "
                    "still return True for historical reason, such as recursively "
                    "normalized data not being data_range searchable like "
                    "pickled data. "
                )
                fl = Flattener()
                if fl.will_obj_be_partially_pickled(item):
                    warning_msg += "Please note the item will still be partially pickled."
            elif not is_recursive_normalize_preferred:
                warning_msg = (
                    "The item will be msgpack normalized in `write`. "
                    "Msgpack normalization is considered `pickled` in ArcticDB, "
                    "therefore this API will return True. "
                )
            log.warning(warning_msg)

        return result

    @staticmethod
    def get_arctic_style_type_info(dit):
        # Arctic used to have a type field in get_info which had info about the underlying store being used.
        # This is to provide some sort of compatibility to that notation
        # eg: https://github.com/manahl/arctic/blob/master/arctic/store/_pandas_ndarray_store.py#L177

        # Recursively normalized data has no input_type of its own (it is stored as a tree of independently
        # normalized sub-objects under a single MULTI_KEY), so it is detected from the key type instead.
        if dit.key.type == _KeyType.MULTI_KEY:
            return "recursive_normalized"

        input_type = dit.timeseries_descriptor.normalization.WhichOneof("input_type")
        if input_type == "df":
            return "pandasdf"
        elif input_type == "series":
            return "pandasseries"
        elif input_type == "np":
            return "ndarray"
        elif input_type == "msg_pack_frame":
            return "pickled"
        elif input_type == "ts":
            return "normalized_timeseries"
        elif input_type == "arrow":
            # Arrow data does not distinguish DataFrame-like and Series-like inputs the way the other input
            # types do, so the one_dimensional flag on the normalization metadata is used instead.
            one_dimensional = dit.timeseries_descriptor.normalization.arrow.one_dimensional
            return "arrow_series" if one_dimensional else "arrow_dataframe"
        else:
            return "missing_type_info"

    @staticmethod
    def is_pickled_descriptor(desc):
        return desc.normalization.WhichOneof("input_type") == "msg_pack_frame"

    def is_symbol_pickled(self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs) -> bool:
        """
        Query if the symbol as of the specified revision is pickled.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Notes
        ----------
        There is disparity between `will_item_be_pickled` and `is_symbol_pickled`.
        For recursively normalized data, regardless of whether it's partially pickled or not,
        `is_symbol_pickled` returns False and `will_item_be_pickled` returns True

        Returns
        -------
        `bool`
            True if the symbol is pickled, False otherwise.
        """
        self._validate_kwargs(
            "is_symbol_pickled",
            {
                "iterate_snapshots_if_tombstoned",
                "include_index_segment",
            },
            kwargs,
        )
        dit = self._get_info(symbol, as_of, **kwargs)
        return self.is_pickled_descriptor(dit.timeseries_descriptor)

    @staticmethod
    def _does_not_have_date_range(desc, min_ts, max_ts):
        if desc.index.kind() != IndexKind.TIMESTAMP:
            return True
        if desc.sorted == SortedValue.UNSORTED:
            return True
        if min_ts is None:
            return True
        if max_ts is None:
            return True

        return False

    def _get_time_range_from_ts(self, desc, min_ts, max_ts, date_range_ns_precision):
        if self._does_not_have_date_range(desc, min_ts, max_ts):
            return datetime64("nat"), datetime64("nat")
        input_type = desc.normalization.WhichOneof("input_type")
        tz = None
        if input_type == "df":
            index_metadata = desc.normalization.df.common
            tz = get_timezone_from_metadata(index_metadata)
        elif input_type == "arrow":
            index_column_name = desc.fields[0].name
            index_column_meta = desc.normalization.arrow.columns.get(index_column_name, None)
            if index_column_meta is not None:
                tz = index_column_meta.timezone
        if date_range_ns_precision:
            # V2 API expects pandas timestamps with nanosecond precision
            min_ts_pd = pd.Timestamp(min_ts)
            max_ts_pd = pd.Timestamp(max_ts)
            if tz:
                # If tz is provided, it is stored in UTC - hence needs to be localized to UTC before converting to the
                # given tz
                min_ts_pd = min_ts_pd.tz_localize("UTC").tz_convert(tz)
                max_ts_pd = max_ts_pd.tz_localize("UTC").tz_convert(tz)
            return min_ts_pd, max_ts_pd
        else:
            # V1 API expects datetime.datetime with microsecond precision
            if tz:
                # If tz is provided, it is stored in UTC - hence needs to be localized to UTC before converting to the
                # given tz
                return (
                    _from_tz_timestamp(min_ts, "UTC").astimezone(pytz.timezone(tz)),
                    _from_tz_timestamp(max_ts, "UTC").astimezone(pytz.timezone(tz)),
                )
            else:
                return _from_tz_timestamp(min_ts, None), _from_tz_timestamp(max_ts, None)

    def get_timerange_for_symbol(
        self, symbol: str, version: Optional[VersionQueryInput] = None, **kwargs
    ) -> Tuple[datetime, datetime]:
        """
        Query the earliest and latest timestamp in the index of the specified revision of the symbol.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `Tuple[datetime, datetime]`
            The earliest and latest timestamps in the index.
        """
        self._validate_kwargs("get_timerange_for_symbol", set(), kwargs)

        given_version = max([v["version"] for v in self.list_versions(symbol)]) if version is None else version
        version_query = self._get_version_query(given_version)

        index_data = ReadResult(*self.version_store.read_index(symbol, version_query)).frame_data.data
        if len(index_data[0]) == 0:
            return datetime64("nat"), datetime64("nat")

        start_indices, end_indices = index_data[0], index_data[1]
        min_ts, max_ts = min(start_indices), max(end_indices)
        # to get timezone info
        dit = self.version_store.read_descriptor(symbol, version_query)
        date_range_ns_precision = False
        return self._get_time_range_from_ts(dit.timeseries_descriptor, min_ts, max_ts, date_range_ns_precision)

    def name(self):
        return self._lib_cfg.lib_desc.name

    def get_num_rows(self, symbol: str, as_of: Optional[VersionQueryInput] = None, **kwargs) -> Optional[int]:
        """
        Query the number of rows in the specified revision of the symbol.

        Parameters
        ----------
        symbol : `str`
            symbol name
        as_of : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `Optional[int]`
            The number of rows in the specified revision of the symbol, or `None` if the symbol is pickled.
        """
        self._validate_kwargs("get_num_rows", {"iterate_snapshots_if_tombstoned", "include_index_segment"}, kwargs)
        dit = self._get_info(symbol, as_of, **kwargs)
        return None if self.is_pickled_descriptor(dit.timeseries_descriptor) else dit.timeseries_descriptor.total_rows

    def lib_cfg(self):
        return self._lib_cfg

    def lib_native_cfg(self):
        return self._native_cfg

    def open_mode(self):
        return self._open_mode

    def _process_info(
        self,
        dit,
        date_range_ns_precision: bool,
    ) -> Dict[str, Any]:
        timeseries_descriptor = dit.timeseries_descriptor
        columns = [f.name for f in timeseries_descriptor.fields]
        dtypes = [f.type for f in timeseries_descriptor.fields]
        index = []
        index_dtype = []
        input_type = timeseries_descriptor.normalization.WhichOneof("input_type")
        index_type = "NA"
        if input_type == "series":
            _denormalize_columns_names(columns, timeseries_descriptor.normalization.series)
        elif input_type == "ts":
            _denormalize_columns_names(columns, timeseries_descriptor.normalization.ts)
        elif input_type == "df":
            _denormalize_columns_names(columns, timeseries_descriptor.normalization.df)
            index_type = timeseries_descriptor.normalization.df.common.WhichOneof("index_type")
            if index_type == "index":
                index_metadata = timeseries_descriptor.normalization.df.common.index
            else:
                index_metadata = timeseries_descriptor.normalization.df.common.multi_index

            if index_type == "multi_index" or (
                index_type == "index"
                and (index_metadata.is_physically_stored or timeseries_descriptor.index.kind() == IndexKind.TIMESTAMP)
            ):
                index_name_from_store = columns.pop(0)
                has_fake_name = (
                    0 in index_metadata.fake_field_pos if index_type == "multi_index" else index_metadata.fake_name
                )
                if has_fake_name:
                    index = [None]
                elif index_name_from_store is not None:
                    index = [index_name_from_store]
                elif index_metadata.name:
                    index = [index_metadata.name]
                else:
                    index = [None]
                index_dtype = [dtypes.pop(0)]
            else:
                # RangeIndex
                index = [index_metadata.name if index_metadata.name else None]
                dtype_desc = TypeDescriptor()
                dtype_desc.value_type = TypeDescriptor.ValueType.INT
                index_dtype = [dtype_desc]

            if index_type == "multi_index":
                for i in range(1, index_metadata.field_count + 1):
                    index_name = columns.pop(0)
                    if i in index_metadata.fake_field_pos:
                        index_name = None
                    else:
                        index_name = index_name[_IDX_PREFIX_LEN:]
                    index.append(index_name)
                    index_dtype.append(dtypes.pop(0))
            if timeseries_descriptor.normalization.df.has_synthetic_columns:
                columns = pd.RangeIndex(0, len(columns))
        elif input_type == "arrow":
            arrow_meta = timeseries_descriptor.normalization.arrow
            if arrow_meta.one_dimensional:
                # This correctly gives an empty string for Array/ChunkedArray written data as well as Series with empty
                # names
                columns[0] = arrow_meta.polars_series_name
            if arrow_meta.has_index:
                index = [columns.pop(0)]
                index_dtype = [dtypes.pop(0)]

        date_range = self._get_time_range_from_ts(
            timeseries_descriptor, dit.start_index, dit.end_index, date_range_ns_precision
        )
        last_update = datetime64(dit.creation_ts, "ns")
        return {
            "col_names": {"columns": columns, "index": index, "index_dtype": index_dtype},
            "dtype": dtypes,
            "rows": None if self.is_pickled_descriptor(timeseries_descriptor) else timeseries_descriptor.total_rows,
            "last_update": last_update,
            "input_type": input_type,
            "index_type": index_type,
            "normalization_metadata": timeseries_descriptor.normalization,
            "type": self.get_arctic_style_type_info(dit),
            "date_range": date_range,
            "sorted": sorted_value_name(timeseries_descriptor.sorted),
        }

    def _modify_schema(
        self,
        preloaded_index: _PreloadedIndexQuery,
        columns: Optional[List[str]] = None,
        query_builder: Optional[QueryBuilder] = None,
        **kwargs,
    ):
        read_options = self._get_read_options(output_format=OutputFormat.POLARS, **kwargs)
        # Take a copy as _get_read_query can modify the input argument, which makes reusing the input counter-intuitive
        query_builder = copy.deepcopy(query_builder)
        read_query = self._get_read_query(date_range=None, row_range=None, columns=columns, query_builder=query_builder)
        record_batch, norm = _modify_schema(preloaded_index, read_query, read_options)
        record_batch = pa.RecordBatch._import_from_c(record_batch.array(), record_batch.schema())
        data = pl.from_arrow(self._normalizer.denormalize(pa.Table.from_batches([record_batch]), norm))
        if isinstance(data, pl.DataFrame):
            return data.schema
        else:  # Series
            return pl.Schema({polars_series_name(norm): data.dtype})

    def _get_info(self, symbol: str, version: Optional[VersionQueryInput] = None, **kwargs):
        version_query = self._get_version_query(version, **kwargs)
        include_index_segment = kwargs.get("include_index_segment", False)
        return self.version_store.read_descriptor(symbol, version_query, include_index_segment)

    def get_info(self, symbol: str, version: Optional[VersionQueryInput] = None, **kwargs) -> Dict[str, Any]:
        """
        Returns descriptive data for `symbol`.

        Parameters
        ----------
        symbol : `str`
            symbol name
        version : `Optional[VersionQueryInput]`, default=None
            See documentation of `read` method for more details.

        Returns
        -------
        `Dict[str, Any]`
            Dictionary containing the following fields:

            - col_names, `Dict`
            - dtype, `List`
            - rows, `Optional[int]`
            - last_update, `datetime`
            - input_type, `str`
            - index_type, `index_type`
            - normalization_metadata,
            - type, `str`
            - date_range, `tuple`
            - sorted, `str`
        """
        self._validate_kwargs(
            "get_info",
            {"iterate_snapshots_if_tombstoned", "include_index_segment", "date_range_ns_precision"},
            kwargs,
        )
        dit = self._get_info(symbol, version, **kwargs)
        date_range_ns_precision = kwargs.get("date_range_ns_precision", False)
        return self._process_info(dit, date_range_ns_precision)

    def batch_get_info(
        self, symbols: List[str], as_ofs: Optional[List[VersionQueryInput]] = None
    ) -> List[Dict[str, Any]]:
        """
        Returns descriptive data for a list of `symbols`.

        Parameters
        ----------
        symbols : `str`
            symbols: `List[str]`
                List of symbols to read the descriptor info for.
            as_ofs: `Optional[List[VersionQueryInput]]`, default=None
                List of version queries. See documentation of `read` method for more details.
                i-th entry corresponds to i-th element of `symbols`.

        Returns
        -------
        `List[Dict[str, Any]]`
            List of Dictionaries containing the following fields:

            - col_names, `Dict`
            - dtype, `List`
            - rows, `Optional[int]`
            - last_update, `datetime`
            - input_type, `str`
            - index_type, `index_type`
            - normalization_metadata,
            - type, `str`
            - date_range, `tuple`
            - sorted, `str`
        """
        throw_on_error = True
        date_range_ns_precision = False
        return self._batch_read_descriptor(symbols, as_ofs, throw_on_error, date_range_ns_precision)

    def _batch_read_descriptor(self, symbols, as_ofs, throw_on_error, date_range_ns_precision):
        as_ofs_lists = []
        if as_ofs == None:
            as_ofs_lists = [None] * len(symbols)
        else:
            as_ofs_lists = as_ofs

        version_queries = []
        for as_of in as_ofs_lists:
            version_queries.append(self._get_version_query(as_of))

        batch_read_options = _PythonVersionStoreBatchReadOptions(throw_on_error)
        descriptions_or_errors = self.version_store.batch_read_descriptor(symbols, version_queries, batch_read_options)
        args_list = list(zip(descriptions_or_errors, symbols, version_queries, as_ofs_lists))
        description_results = []
        for dit, symbol, version_query, as_of in args_list:
            if isinstance(dit, DataError):
                description_results.append(dit)
            else:
                description_results.append(self._process_info(dit, date_range_ns_precision))
        return description_results

    def write_metadata(
        self, symbol: str, metadata: Any, prune_previous_version: Optional[bool] = None
    ) -> VersionedItem:
        """
        Write 'metadata' under the specified 'symbol' name to this library.
        The data will remain unchanged. A new version will be created.
        If the symbol is missing, it causes a write with empty data (pickled, can't append) and the supplied metadata.
        Returns a VersionedItem object with only a metadata element.
        This operation is fast as there are zero data segment read/write operations.

        Parameters
        ----------
        symbol : `str`
            symbol name
        metadata : `Any`
            metadata to persist along with the symbol data
        prune_previous_version : `Optional[bool]`, default=None
            Removes previous (non-snapshotted) versions from the database.

        Returns
        -------
        `VersionedItem`
            VersionedItem containing the metadata of the written symbol's version in the store.
            The data attribute will not be populated.
        """
        proto_cfg = self._lib_cfg.lib_desc.version.write_options

        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_version
        )
        udm = normalize_metadata(metadata)
        v = self.version_store.write_metadata(symbol, udm, prune_previous_version)
        return self._convert_thin_cxx_item_to_python(v, metadata)

    def compact_data_explain_plan(
        self,
        symbol: str,
        rows_per_segment: Optional[int] = None,
    ) -> CompactDataInfo:
        """
        Do a dry run of compact_data, demonstrating what the impact would be of calling compact_data without actually
        modifying any data on disk.

        Parameters
        ----------
        symbol : str
            The symbol to perform the dry run on.
        rows_per_segment : Optional[int], default=None
            The target number of rows for each segment after the compaction. If None, uses the library configuration
            setting.

        Returns
        -------
        CompactDataInfo
            Structure containing information about what the fragmentation of the symbol looks like currently, and what
            it would look like after a call to compact_data.

        Raises
        ------
        StorageException
            If symbol doesn't exist
        ArcticNativeException
            If invalid rows_per_segment is provided
        SchemaException
            If the existing data is recursively normalized

        Examples
        --------

        >>> df = pd.DataFrame({"col": np.arange(100_000)})
        >>> for idx in range(100):
        >>>     lib.append("sym", df[idx * 1_000: (idx + 1) * 1_000])
        >>> compact_data_info = lib.compact_data_explain_plan("sym")
        >>> compact_data_info.row_slices_before
        [0, 1000, 2000, ..., 99000, 100000]
        >>> compact_data_info.row_slices_after
        [0, 100000]
        >>> compact_data_info.num_row_slices_before
        100
        >>> compact_data_info.num_row_slices_after
        1
        >>> compact_data_info.version_id_before
        99
        >>> compact_data_info.version_id_after
        100
        >>> compact_data_info.will_do_work
        True
        """
        check(
            rows_per_segment is None or rows_per_segment > 0,
            f"rows_per_segment must be >0, received {rows_per_segment}",
        )
        res = self.version_store._compact_data_explain_plan(symbol, rows_per_segment)
        return res

    def compact_data(
        self,
        symbol: str,
        rows_per_segment: Optional[int] = None,
        prune_previous_version: Optional[bool] = None,
    ) -> VersionedItem:
        """
        Compact the data keys associated with the latest version of a symbol such that the number of rows in each
        segment is close to rows_per_segment. After compaction, all segments will have a row count within 33% of
        rows_per_segment.

        This operation creates a new version, unless the data is already compacted.

        The metadata from the version being compacted is maintained with the newly created version.

        Note that any fixed-width string columns that are compacted by this method will be coerced to dynamic UTF-8.

        Parameters
        ----------
        symbol : str
            The symbol to compact the data keys of.
        rows_per_segment : Optional[int], default=None
            The target number of rows for each segment after the compaction. If None, uses the library configuration
            setting. Note that subsequent calls to write, append, and update will continue to use the library
            configuration setting.
        prune_previous_version : bool, default=None
            Remove previous versions from version list. Uses library default if left as None.

        Returns
        -------
        VersionedItem
            Structure containing information including the version number of the written symbol in the store. The data
            and metadata attributes will not be populated.

        Raises
        ------
        StorageException
            If symbol doesn't exist
        ArcticNativeException
            If invalid rows_per_segment is provided
        SchemaException
            If the existing data is recursively normalized

        Examples
        --------

        >>> df = pd.DataFrame({"col": np.arange(100_000)})
        >>> for idx in range(100):
        >>>     lib.append("sym", df[idx * 1_000: (idx + 1) * 1_000])
        >>> len(lib.read_index("sym"))
        100
        >>> lib.compact_data("sym")
        >>> len(lib.read_index("sym"))
        1
        """
        check(
            rows_per_segment is None or rows_per_segment > 0,
            f"rows_per_segment must be >0, received {rows_per_segment}",
        )
        prune_previous_version = resolve_defaults(
            "prune_previous_version",
            self._lib_cfg.lib_desc.version.write_options,
            global_default=False,
            existing_value=prune_previous_version,
        )
        cxx_versioned_item = self.version_store._compact_data(symbol, rows_per_segment, prune_previous_version)
        return self._convert_thin_cxx_item_to_python(cxx_versioned_item, None)

    def batch_compact_data(
        self,
        symbols: List[str],
        rows_per_segment: Optional[int] = None,
        prune_previous_version: Optional[bool] = None,
    ) -> List[VersionedItem]:
        """
        Compact the data keys associated with the latest versions of a collection of symbols such that the number of
        rows in each segment is close to rows_per_segment. After compaction, all segments will have a row count within
        33% of rows_per_segment.

        For each symbol, this operation creates a new version, unless the data for that symbol is already compacted.

        The metadata from the versions being compacted are maintained with the newly created versions.

        Note that any fixed-width string columns that are compacted by this method will be coerced to dynamic UTF-8.

        Parameters
        ----------
        symbols : List[str]
            The symbols to compact the data keys of.
        rows_per_segment : Optional[int], default=None
            The target number of rows for each segment after the compaction. If None, uses the library configuration
            setting. Note that subsequent calls to write, append, and update will continue to use the library
            configuration setting.
        prune_previous_version : bool, default=None
            Remove previous versions from version list. Uses library default if left as None.

        Returns
        -------
        List[VersionedItem]
            The i-th element of the returned list corresponds to the i-th entry of the input symbols argument. List of
            structures containing information including the version number of the written symbol in the store. The data
            and metadata attributes will not be populated.  If no compaction occurs because the data is already
            compacted, the version field will be that of the latest live version for the symbol.

        Raises
        ------
        StorageException
            If any of the symbols don't exist
        ArcticNativeException
            If invalid rows_per_segment is provided
        SchemaException
            If the existing data for any of the symbols is recursively normalized

        Examples
        --------

        >>> df1 = pd.DataFrame({"col": np.arange(100_000)})
        >>> df2 = pd.DataFrame({"col": np.arange(200_000)})
        >>> for i in range(100):
        >>>     lib.batch_append(["sym1", "sym2"], [df1[i * 1_000: (i + 1) * 1_000], df2[i * 2_000: (i + 1) * 2_000]])
        >>> len(lib.read_index("sym1"))
        100
        >>> len(lib.read_index("sym2"))
        100
        >>> lib.batch_compact_data(["sym1", "sym2"])
        >>> len(lib.read_index("sym1"))
        1
        >>> len(lib.read_index("sym2"))
        2
        """
        return self._batch_compact_data_internal(symbols, rows_per_segment, prune_previous_version, throw_on_error=True)

    def _batch_compact_data_internal(
        self,
        symbols: List[str],
        rows_per_segment: Optional[int],
        prune_previous_version: Optional[bool],
        throw_on_error: bool,
    ) -> List[Union[VersionedItem, DataError]]:
        self._raise_if_duplicate_symbols_in_batch(symbols)
        check(
            rows_per_segment is None or rows_per_segment > 0,
            f"rows_per_segment must be >0, received {rows_per_segment}",
        )
        prune_previous_version = resolve_defaults(
            "prune_previous_version",
            self._lib_cfg.lib_desc.version.write_options,
            global_default=False,
            existing_value=prune_previous_version,
        )
        cxx_versioned_items = self.version_store._batch_compact_data(
            symbols, rows_per_segment, prune_previous_version, throw_on_error
        )
        return self._convert_cxx_batch_results_to_python(cxx_versioned_items, len(cxx_versioned_items) * [None])

    def is_symbol_fragmented(self, symbol: str, segment_size: Optional[int] = None) -> bool:
        """
        This method has been deprecated and will be removed in a future release. Please use compact_data_explain_plan
        instead.

        Check whether the number of segments that would be reduced by compaction is more than or equal to the
        value specified by the configuration option "SymbolDataCompact.SegmentCount" (defaults to 100).

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        segment_size: `int`
            Target for maximum no. of rows per segment, after compaction.
            If parameter is not provided, library option for segments's maximum row size will be used

        Notes
        ----------
        Config map setting - SymbolDataCompact.SegmentCount will be replaced by a library setting
        in the future. This API will allow overriding the setting as well.

        Returns
        -------
        bool
        """
        stacklevel = 3 if inspect.stack()[1].filename.endswith("arcticdb/version_store/library.py") else 2
        warn(
            "is_symbol_fragmented is deprecated and will be removed in a future release. Please use compact_data_explain_plan instead.",
            DeprecationWarning,
            stacklevel=stacklevel,
        )
        return self.version_store.is_symbol_fragmented(symbol, segment_size)

    def defragment_symbol_data(
        self,
        symbol: str,
        segment_size: Optional[int] = None,
        prune_previous_versions: Optional[bool] = None,
        **kwargs,
    ) -> VersionedItem:
        """
        This method has been deprecated and will be removed in a future release. Please use compact_data instead.

        Compacts fragmented segments by merging row-sliced segments (https://docs.arcticdb.io/technical/on_disk_storage/#data-layer).
        This method calls `is_symbol_fragmented` to determine whether to proceed with the defragmentation operation.

        CAUTION - Please note that a major restriction of this method at present is that any column slicing present on the data will be
        removed in the new version created as a result of this method.
        As a result, if the impacted symbol has more than 127 columns (default value), the performance of selecting individual columns of
        the symbol (by using the `columns` parameter) may be negatively impacted in the defragmented version.
        If your symbol has less than 127 columns this caveat does not apply.
        For more information, please see `columns_per_segment` here:

        https://docs.arcticdb.io/api/arcticdb/arcticdb.LibraryOptions

        Parameters
        ----------
        symbol: `str`
            Symbol name.
        segment_size: `int`
            Target for maximum no. of rows per segment, after compaction.
            If parameter is not provided, library option - "segment_row_size" will be used
            Note that no. of rows per segment, after compaction, may exceed the target.
            It is for achieving smallest no. of segment after compaction. Please refer to below example for further explantion.
        prune_previous_versions : `Optional[bool]`, default=False
            Remove previous versions from version list. Uses library default if left as None.

        Returns
        -------
        VersionedItem
            Structure containing metadata and version number of the defragmented symbol in the store.

        Raises
        ------
        1002 ErrorCategory.INTERNAL:E_ASSERTION_FAILURE
            If `is_symbol_fragmented` returns false.
        2001 ErrorCategory.NORMALIZATION:E_UNIMPLEMENTED_INPUT_TYPE
            If library option - "bucketize_dynamic" is ON.

        Examples
        --------
        >>> lib.write("symbol", pd.DataFrame({"A": [0]}, index=[pd.Timestamp(0)]))
        >>> lib.append("symbol", pd.DataFrame({"A": [1, 2]}, index=[pd.Timestamp(1), pd.Timestamp(2)]))
        >>> lib.append("symbol", pd.DataFrame({"A": [3]}, index=[pd.Timestamp(3)]))
        >>> lib.read_index(sym)
                            start_index                     end_index  version_id stream_id          creation_ts          content_hash  index_type  key_type  start_col  end_col  start_row  end_row
        1970-01-01 00:00:00.000000000 1970-01-01 00:00:00.000000001          20    b'sym'  1678974096622685727   6872717287607530038          84         2          1        2          0        1
        1970-01-01 00:00:00.000000001 1970-01-01 00:00:00.000000003          21    b'sym'  1678974096931527858  12345256156783683504          84         2          1        2          1        3
        1970-01-01 00:00:00.000000003 1970-01-01 00:00:00.000000004          22    b'sym'  1678974096970045987   7952936283266921920          84         2          1        2          3        4
        >>> lib.version_store.defragment_symbol_data("symbol", 2)
        >>> lib.read_index(sym)  # Returns two segments rather than three as a result of the defragmentation operation
                            start_index                     end_index  version_id stream_id          creation_ts         content_hash  index_type  key_type  start_col  end_col  start_row  end_row
        1970-01-01 00:00:00.000000000 1970-01-01 00:00:00.000000003          23    b'sym'  1678974097067271451  5576804837479525884          84         2          1        2          0        3
        1970-01-01 00:00:00.000000003 1970-01-01 00:00:00.000000004          23    b'sym'  1678974097067427062  7952936283266921920          84         2          1        2          3        4

        Notes
        ----------
        Config map setting - SymbolDataCompact.SegmentCount will be replaced by a library setting
        in the future. This API will allow overriding the setting as well.
        """
        stacklevel = 3 if inspect.stack()[1].filename.endswith("arcticdb/version_store/library.py") else 2
        warn(
            "defragment_symbol_data is deprecated and will be removed in a future release. Please use compact_data instead.",
            DeprecationWarning,
            stacklevel=stacklevel,
        )
        self._validate_kwargs("defragment_symbol_data", {"prune_previous_version"}, kwargs)

        proto_cfg = self._lib_cfg.lib_desc.version.write_options
        if proto_cfg.bucketize_dynamic:
            raise ArcticDbNotYetImplemented(f"Support for library with 'bucketize_dynamic' ON is not implemented yet")

        # All other methods use prune_previous_version, but also support prune_previous_versions here in case
        # anyone is relying on it
        prune_previous_version = resolve_defaults(
            "prune_previous_version", proto_cfg, global_default=False, existing_value=prune_previous_versions, **kwargs
        )

        result = self.version_store.defragment_symbol_data(symbol, segment_size, prune_previous_version)
        return VersionedItem(
            symbol=result.symbol,
            library=self._library.library_path,
            version=result.version,
            metadata=None,
            data=None,
            host=self.env,
            timestamp=result.timestamp,
        )

    def library(self):
        return self._library

    def library_tool(self) -> LibraryTool:
        return LibraryTool(self._library, self)

    def merge(
        self,
        symbol: str,
        source: Any,
        strategy: MergeStrategy = MergeStrategy(),
        on: Optional[List[str]] = None,
        metadata: Any = None,
        prune_previous_versions: Optional[bool] = None,
        upsert: bool = False,
        match_na: bool = False,
        index_column: bool = False,
        float_matching: str = "strict",
        type_promotion: str = "strict",
    ):
        """
        Merge new data into an existing symbol's DataFrame according to a specified strategy.

        See [Merge Notebook](../notebooks/ArcticDB_merge.ipynb) for usage examples.

        !!! warning
            Dynamic schema is supported only for datetime-indexed data. With dynamic schema, an int64 or uint64 column
            can be merged with a floating point column only with `type_promotion="permissive"`. An int64 column cannot
            be merged with a uint64 column, and a uint64 column cannot be merged with any signed integer column.
            Fortran styled data is not supported.

        Parameters
        ----------
        symbol : str
            The symbol to merge data into.
        source : Union[pandas.DataFrame, pandas.Series, pyarrow.Table, polars.DataFrame]
            The new data to merge. In the case of timeseries, the index must be sorted.
        strategy : Optional[MergeStrategy], default=MergeStrategy(matched="update", not_matched_by_target="insert")
            Determines how to handle matched and unmatched rows. Accepted strategies are:
                - MergeStrategy(matched="update", not_matched_by_target="do_nothing"): Update matched rows, leave others unchanged.
                - MergeStrategy(matched="do_nothing", not_matched_by_target="insert"): Insert unmatched rows from source.
                - MergeStrategy(matched="update", not_matched_by_target="insert"): Update matched rows and insert unmatched rows.
            Note: If the strategy includes "update" on matched, a row in the target cannot be matched by multiple rows in the source.

            The elements of `MergeStrategy` can be either values of the `MergeAction` enum or case-insensitive strings
            representing the enum values.
        on : Optional[List[str]]
            Columns which are used to determine row equality between source and target. A row is considered matched when
            all specified columns have equal values in both source and target.

            IMPORTANT: For date-time indexed data, the index is always included in matching and cannot be excluded.

            With static schema every column in `on` must be in both the source and the target. With dynamic schema a
            column can be in only one of them. It then counts as a column of missing values on the other side. An
            int64 or uint64 column cannot be matched against a floating point column. A float32 column can be matched
            against a float64 column only with `float_matching="permissive"`.

            Note on equality semantics:
                By default (`match_na=False`), missing values (float NaN, string None/NaN, NaT in a datetime64
                column, or a PyArrow/Polars null of any type) in an `on` column match nothing. Non-missing values
                are compared by plain equality.

                Set `match_na=True` for missing values to match each other instead:
                - In float columns, NaN is considered equal to NaN.
                - In string columns, None and NaN are indistinguishable. NaN == None, NaN == NaN, None == None,
                  and None == NaN all evaluate to True.
                - In datetime64 `on` columns, NaT is considered equal to NaT.
                - PyArrow/Polars nulls of any type, including integer and boolean columns, match each other and
                  match NaN, None or NaT in the column.

            If a column name appears more than once in the source or the target it must not be added in the on
            parameter.

            In the case of a datetime-indexed DataFrame the on parameter must not contain the name of the datetime
            index.
        metadata : Any, optional
            Metadata to save alongside the new version.
        prune_previous_versions : bool, default=None
            If True, removes previous versions from the version list. Uses library default if left as None.
        upsert : bool, default False
            If True and the symbol does not exist, create it by writing `source` to the store. Requires a strategy
            with `not_matched_by_target="insert"`; combining it with an update-only strategy raises
            `UserInputException` as the newly created symbol would be empty.
        match_na : bool, default False
            Controls whether a missing value (float NaN, string None/NaN, NaT in a datetime64 `on` column, or a
            PyArrow/Polars null of any type) can match another missing value in the `on` columns. See "Note on
            equality semantics" above. With dynamic schema, an `on` column which is in only one of the source and the
            target counts as missing values on the other side, so with `match_na=False` no row matches.

            PyArrow and Polars nulls are stored as missing values. A merge that writes a null into a column whose
            values are all present makes the column sparse. Reading it back as pandas returns missing values as NaN
            in float columns, None in string columns, 0 in integer columns and False in boolean columns.
        index_column : bool, default False
            Only applicable when source is a PyArrow Table or Polars DataFrame. If True, the first column
            is treated as the timeseries index.
        float_matching : str, default "strict"
            Controls whether a float32 column can be matched against a float64 column in `on`. Applies only to dynamic
            schema and has no effect with static schema. Accepted values, case-insensitive, are:
                - "strict": Raise `UserInputException` if an `on` column is float32 on one side and float64 on the
                  other. The same number can be stored as a different value in the two types, for example float32(0.1)
                  is not equal to float64(0.1). The target type is checked both for the whole symbol and for each row
                  slice the source is compared with. The type for the whole symbol is the common type of all row slices,
                  so it can be float64 while the row slices the source is compared with store float32.
                - "permissive": Convert both sides to float64 and compare the results. float32(0.5) matches
                  float64(0.5), float32(0.1) does not match float64(0.1).
        type_promotion : str, default "strict"
            Controls whether int64 and uint64 values can be stored as float64 when a merge combines them with floating
            point values. Applies only to dynamic schema and has no effect with static schema. It does not change which
            columns can be matched in `on`. Accepted values, case-insensitive, are:
                - "strict": Raise `SchemaException` if a merge would store int64 or uint64 values as a floating point
                  type. float64 cannot hold every 64 bit integer, for example `2**53 + 1` becomes `2**53`. The target
                  type is checked both for the whole symbol and for each row slice the merge rewrites. The type for the
                  whole symbol is the common type of all row slices, so it can be float64 while the row slices the merge
                  rewrites store int64 or uint64.
                - "permissive": Store the values as float64. Integers with an absolute value above `2**53` can change.
                  This applies to all values of the column in the row slices the merge rewrites, including rows which
                  are not matched.

        Returns
        -------
        VersionedItem
            Structure containing metadata and version number of the written symbol in the store. The data attribute will
            not be populated.

        Raises
        ------
        StorageException
            If symbol doesn't exist and `upsert=False`
        UserInputException
            If strategy is not one of the supported strategies listed above or if `upsert=True` is used with an
            update-only strategy and the symbol doesn't exist. With dynamic schema, also if an `on` column is int64
            or uint64 on one side and floating point on the other, or if an `on` column is float32 on one side and
            float64 on the other and `float_matching="strict"`
        UnsortedDataException
            If date-time index is used and source or target are not sorted
        SchemaException
            If source's schema is incompatible with target's schema. With dynamic schema, also if an int64 or uint64
            column would be merged with a floating point column and `type_promotion="strict"`, or if an int64 column
            would be merged with a uint64 column, or a uint64 column with any signed integer column
        InternalException
            With dynamic schema, if merge would work on row range indexed data (data that is not datetime-indexed),
            because this is not implemented yet. This is raised if the target is row range indexed, with or without
            rows, or if `source` is row range indexed and the symbol has no rows or, with `upsert=True`, does not exist

        Examples
        --------

        >>> lib.write("symbol", pd.DataFrame({'a': [1, 2, 3]}, index=pd.DatetimeIndex([pd.Timestamp(1), pd.Timestamp(2), pd.Timestamp(3)])))
        >>> lib.merge("symbol", pd.DataFrame({"a": [100, 200]}, index=pd.DatetimeIndex([pd.Timestamp(2), pd.Timestamp(4)])), strategy=MergeStrategy(matched="update", not_matched_by_target="do_nothing"))))
        >>> lib.read("symbol").data
                                       a
        1970-01-01 00:00:00.000000001  1
        1970-01-01 00:00:00.000000002  100
        1970-01-01 00:00:00.000000003  3
        """

        strategy = normalize_merge_strategy(strategy)
        float_matching = normalize_float_matching(float_matching)
        type_promotion = normalize_type_promotion(type_promotion)
        udm, item, norm_meta = self._try_normalize(
            symbol,
            source,
            metadata,
            pickle_on_failure=False,
            dynamic_strings=True,
            coerce_columns=None,
            norm_failure_options_msg="Source data must be normalizable in order to merge it into existing dataframe",
            index_column=index_column,
        )
        on = [] if on is None else on
        prune_previous_versions = resolve_defaults(
            "prune_previous_version",
            self._write_options(),
            global_default=False,
            existing_value=prune_previous_versions,
        )
        vit = self.version_store.merge(
            symbol,
            item,
            norm_meta,
            udm,
            prune_previous_versions,
            upsert,
            strategy,
            on,
            match_na,
            float_matching,
            type_promotion,
        )
        return self._convert_thin_cxx_item_to_python(vit, metadata)


def resolve_dynamic_strings(kwargs):
    dynamic_strings = resolve_defaults("dynamic_strings", None, global_default=True, **kwargs)
    if IS_WINDOWS:
        # Fixed size strings not implemented yet for Windows as Py_UNICODE_SIZE is 2 whereas on Linux it is 4
        if not dynamic_strings:
            log.debug(
                "Windows only supports dynamic_strings=True, using dynamic strings despite configuration or kwarg"
            )
        dynamic_strings = True

    return dynamic_strings


def _log_warning_on_writing_empty_dataframe(dataframe, symbol):
    # We allow passing other things to write such as integers and strings and python arrays but we care only about
    # dataframes and series
    is_dataframe = isinstance(dataframe, pd.DataFrame)
    is_series = isinstance(dataframe, pd.Series)
    if (
        (is_series or is_dataframe)
        and dataframe.empty
        and os.getenv("ARCTICDB_WARN_ON_WRITING_EMPTY_DATAFRAME", "1") == "1"
    ):
        empty_column_type = pd.DataFrame({"a": []}).dtypes["a"] if is_dataframe else pd.Series([]).dtype
        current_dtypes = list(dataframe.dtypes.items()) if is_dataframe else [(dataframe.name, dataframe.dtype)]
        log.warning(
            'Writing empty dataframe to ArcticDB for symbol "{}". The dtypes of empty columns depend on the '
            "Pandas version being used. This can lead to unexpected behavior when using the QueryBuilder. For "
            "example, if the empty columns are of object dtype they cannot be part of numeric computations "
            "such as filtering `qb = qb[qb['empty_column'] < 5]` or projection "
            "`qb = qb.apply('new', qb['empty_column'] + 5)`. Pandas version is: {}, the default dtype for empty "
            'column is: {}. Column types in the original input: {}. Parameter "coerce_columns" can be used '
            "to explicitly set the types of dataframe columns",
            symbol,
            PANDAS_VERSION,
            empty_column_type,
            current_dtypes,
        )


def is_dataframe_index_tz_aware(data):
    if hasattr(data, "loc"):
        index = data.index.get_level_values(0)
        return isinstance(index, pd.DatetimeIndex) and index.tz is not None
    elif isinstance(data, NORMALIZABLE_POLARS_TYPES):
        if isinstance(data, pl.Series):
            dtype = data.dtype
        elif isinstance(data, pl.DataFrame):
            dtype = data.dtypes[0]
        else:
            raise ValueError(f"Unknown polars data type: {type(data)}")
        return isinstance(dtype, pl.Datetime) and dtype.time_zone is not None
    elif isinstance(data, NORMALIZABLE_PYARROW_TYPES):
        if isinstance(data, (pa.Table, pa.RecordBatch)):
            dtype = data.columns[0].type
        elif isinstance(data, (pa.ChunkedArray, pa.Array)):
            dtype = data.type
        else:
            raise ValueError(f"Unknown pyarrow data type: {type(data)}")
        return pa.types.is_timestamp(dtype) and dtype.tz is not None
    # This matches the tests in python/tests/integration/arcticdb/version_store/test_update_with_date_range.py which
    # simulate timeseries classes that are not Pandas/Polars/Pyarrow but are custom and occasionally used inside Man.
    # Data with no timezone attribute is timezone naive. Truthiness rather than "is not None" so that this agrees with
    # restrict_data_to_date_range_only, which strips the timezone from the bounds on the same condition.
    return bool(getattr(data, "timezone", None))
