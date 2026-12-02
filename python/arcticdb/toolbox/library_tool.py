"""
Copyright 2026 Man Group Operations Limited
Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import pandas as pd
from arcticdb_ext.codec import decode_segment
from arcticdb_ext.storage import KeyType
from arcticdb_ext.stream import SegmentInMemory
from arcticdb_ext.tools import LibraryTool as LibraryToolImpl
from arcticdb_ext.version_store import AtomKey, DataError, RefKey, Slicing

from arcticdb.supported_types import ExplicitlySupportedDates
from arcticdb.toolbox.storage_lock import StorageLock
from arcticdb.version_store._normalization import (
    denormalize_dataframe,
    denormalize_user_metadata,
    normalize_dataframe,
)

VariantKey = Union[AtomKey, RefKey]
VersionQueryInput = Union[int, str, ExplicitlySupportedDates, None]

_KEY_PROPERTIES = {
    key_type: {k: v for k, v in vars(key_type).items() if isinstance(v, property)} for key_type in (AtomKey, RefKey)
}


def key_to_props_dict(key: VariantKey) -> Dict[str, Any]:
    return {k: v.fget(key) for k, v in _KEY_PROPERTIES[type(key)].items()}


def props_dict_to_atom_key(d: Dict[str, Any]) -> AtomKey:
    args = tuple(d[k] for k in _KEY_PROPERTIES[AtomKey])
    return AtomKey(*args)


class LibraryTool(LibraryToolImpl):
    def __init__(self, library, nvs):
        super().__init__(library)
        self._nvs = nvs

    @staticmethod
    def key_types() -> List[KeyType]:
        return list(KeyType.__members__.values())

    @staticmethod
    def dataframe_to_keys(
        df: pd.DataFrame, id: Union[str, int], filter_key_type: Optional[KeyType] = None
    ) -> List[AtomKey]:
        keys = []
        for index, row in df.iterrows():
            key_type = KeyType(row["key_type"])
            if filter_key_type is None or key_type == filter_key_type:
                keys.append(
                    AtomKey(
                        id,
                        int(row.version_id),
                        int(row.creation_ts),
                        int(row.content_hash),
                        index.value,
                        row.end_index.value,
                        key_type,
                    )
                )

        return keys

    def find_keys_for_symbol(self, key_type: KeyType, id: Union[str, int]) -> Union[List[AtomKey], List[RefKey]]:
        return self.find_keys_for_id(key_type, id)

    def get_storage_lock(self, name: str):
        """Return a :class:`~arcticdb.toolbox.storage_lock.StorageLock` for the given lock name."""
        return StorageLock(self._nvs.version_store.get_storage_lock(name))

    def list_storage_locks(self) -> List[Dict[str, Any]]:
        """List the (unreliable) ``StorageLock`` locks in the library, with their metadata denormalised.

        Does not cover ``ReliableStorageLock``, which is stored separately and is not returned here.

        Each entry has ``name``, ``timestamp`` (nanoseconds), ``active`` (within the lock TTL), and ``metadata``
        (any msgpack-able object, or None).
        """
        locks = super().list_storage_locks()
        for lock in locks:
            meta = lock.get("metadata")
            lock["metadata"] = denormalize_user_metadata(meta) if meta is not None else None
        return locks

    def read_to_segment_in_memory(self, key: VariantKey) -> SegmentInMemory:
        return decode_segment(self.read_to_segment(key))

    def segment_in_memory_to_dataframe(self, segment: SegmentInMemory) -> pd.DataFrame:
        return denormalize_dataframe(self.segment_in_memory_to_read_result(segment))

    def read_to_dataframe(self, key: VariantKey) -> pd.DataFrame:
        """
        Reads the segment associated with the provided key into a Pandas DataFrame format. Any strings in the segment
        are replaced with Nones.

        Parameters
        ----------
        key : VariantKey
           The key in storage to read.

        Returns
        -------
        pandas.DataFrame
            Pandas DataFrame representing the information contained in the segment associated with the given key.

        Examples
        -------
        >>> lib.write("test_symbol", pd.DataFrame({'column': [1, 2]}, index=pd.date_range("2023-01-01", periods=2)))
        >>> lib_tool = lib.library_tool()
        >>> lib_tool.read_to_dataframe(lib_tool.find_keys(KeyType.VERSION)[0])
          start_index                     end_index  version_id stream_id          creation_ts         content_hash  index_type  key_type
        0  2023-01-01 2023-01-02 00:00:00.000000001           0      None  1681399019580103187  3563433649738173789          84         3
        """
        return self.segment_in_memory_to_dataframe(self.read_to_segment_in_memory(key))

    def read_to_keys(
        self, key: VariantKey, id: Optional[Union[str, int]] = None, filter_key_type: Optional[KeyType] = None
    ) -> List[AtomKey]:
        """
        Reads the segment associated with the provided key into a Pandas DataFrame format, and then converts each row in
        this DataFrame into an AtomKey if all the necessary columns are present.

        Parameters
        ----------
        key : VariantKey
           The key in storage to read.

        id: Optional[Union[str, int]], default=None
            As string symbol names are not read into the DataFrame format, they cannot be processed automaticallyv from
            the stream_id column, and must be provided. If omitted, the id from the key argument will be used.

        filter_key_type: Optional[KeyType], default=None
            Only include keys in the returned list with the specified type. By default, all key types are included.

        Returns
        -------
        List[AtomKey]
            A list of the AtomKeys contained in the rows of the segment read from the provided key.

        Examples
        -------
        >>> lib.write("test_symbol", pd.DataFrame({'column': [1, 2]}, index=pd.date_range("2023-01-01", periods=2)))
        >>> lib_tool = lib.library_tool()
        >>> index_key = lib_tool.read_to_keys(lib_tool.find_keys(KeyType.VERSION)[0])[0]
        >>> index_key
        i:test_symbol:0:0x9f50cbe48ce5c223@1681399944743766831[1672531200000000000,1672617600000000001]
        >>> index_key.type
        KeyType.TABLE_INDEX
        >>> index_key.id
        test_symbol
        >>> index_key.version_id
        0
        >>> pd.Timestamp(index_key.creation_ts, unit="ns")
        2023-04-13 15:39:39.694442004
        >>> pd.Timestamp(index_key.start_index, unit="ns")
        2023-01-01 00:00:00
        >>> pd.Timestamp(index_key.end_index, unit="ns")
        2023-01-02 00:00:00.000000001
        >>> index_key.content_hash
        8243267225673136445
        """
        df = self.read_to_dataframe(key)
        return self.dataframe_to_keys(df, id if id is not None else key.id, filter_key_type)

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
        return self._nvs.read_index(symbol, as_of, **kwargs)

    def normalize_dataframe_with_nvs_defaults(self, df: pd.DataFrame):
        # TODO: Have a unified place where we resolve all the normalization parameters and use that here.

        from arcticdb.version_store._store import resolve_defaults

        # Currently all these parameters are resolved in various places throughout the _store.py. This can result in
        # different defaults for different operations which is not desirable.
        write_options = self._nvs._lib_cfg.lib_desc.version.write_options
        dynamic_schema = resolve_defaults("dynamic_schema", write_options, False)
        empty_types = resolve_defaults("empty_types", write_options, False)
        dynamic_strings = self._nvs._resolve_dynamic_strings({})
        return normalize_dataframe(
            df, dynamic_schema=dynamic_schema, empty_types=empty_types, dynamic_strings=dynamic_strings
        )

    def dataframe_to_segment_in_memory(self, sym, df: pd.DataFrame) -> SegmentInMemory:
        item, norm_meta = self.normalize_dataframe_with_nvs_defaults(df)
        return self.item_to_segment_in_memory(sym, item, norm_meta, None, None)

    def overwrite_append_data_with_dataframe(self, key: VariantKey, df: pd.DataFrame) -> SegmentInMemory:
        """
        Overwrites the append data key with the provided dataframe. Use with extreme caution as overwriting with
        inappropriate data can render the symbol unreadable.

        Returns
        -------
        SegmentInMemory backup of what was stored in the key before it was overwritten. Can be used with
        lib_tool.overwrite_segment_in_memory to back out the change caused by this in case data ends up corrupted.
        """
        item, norm_meta = self.normalize_dataframe_with_nvs_defaults(df)
        return self.overwrite_append_data(key, item, norm_meta, None)

    def update_append_data_column_type(self, key: VariantKey, column: str, to_type: type) -> SegmentInMemory:
        old_df = self.read_to_dataframe(key)
        assert column in old_df.columns
        new_df = old_df.astype({column: to_type})
        return self.overwrite_append_data_with_dataframe(key, new_df)

    def append_incomplete(
        self,
        symbol: str,
        df: Union[pd.DataFrame, "pa.Table", "pl.DataFrame"],
        validate_index: bool = False,
        index_column: bool = False,
    ):
        """
        Appends the given dataframe to the APPEND_DATA key linked list. Useful for testing, as staging segments through
        either the V1 or V2 API only creates APPEND_DATA keys, not the APPEND_REF key or the linked-list structure that
        # streaming data does.

        Parameters
        ----------
        validate_index : bool, default=False
            If True, raise if the timeseries index is not sorted in ascending order.
        index_column : bool, default=False
            Only applicable when df is a PyArrow Table or Polars DataFrame. If True, the first column is treated as the
            timeseries index.
        """
        dynamic_strings = self._nvs._resolve_dynamic_strings({})
        _, item, norm_meta = self._nvs._try_normalize(
            symbol, df, None, False, dynamic_strings, None, index_column=index_column
        )
        self._nvs.version_store.append_incomplete(symbol, item, norm_meta, None, validate_index)

    def write_segment_in_memory(self, symbol: str, segment: SegmentInMemory, slicing: Slicing):
        self._nvs.version_store._test_write_versioned_segment(symbol, segment, False, slicing)

    def batch_dedup_ratios(self, symbols: Sequence[str]) -> List[Union[List[Tuple[int, float]], DataError]]:
        """
        For each (symbol, version) pair, report amount of cells in the dataframe, which is shared with
        earlier versions. The amounts are floats in the range 0 to 1. 0 indicates no data segments are
        shared, 1 indicates the version consists entirely of segments shared with earlier versions.
        Versions, which are deleted but kept alive by snapshots, are included in the calculation.

        The calculation uses the segments' row and column sizes as a proxy for size on disk, which does
        not take into account compression or variable-length encodings such as strings.

        Examples
        --------

        >>> ac = Arctic(...)
        >>> lib = ac.create_library(
        >>>     "user.dedup_test",
        >>>     library_options=arcticdb.options.LibraryOptions(dedup=True, rows_per_segment=10)
        >>> )
        >>> lib.write("symbol", pd.Series(np.arange(10), index=pd.date_range("2020-01-01", periods=10)))
        >>> lib.write("symbol", pd.Series(np.arange(20), index=pd.date_range("2020-01-01", periods=20)))
        >>> lib._dev_tools.library_tool().batch_dedup_ratios(["symbol"])

        Outputs: [[(0, 0.0), (1, 0.5)]]

        Parameters
        ----------
        symbols : Sequence[str]
            The symbols to measure.

        Returns
        -------
        list[list[tuple[int, float]] | DataError]
            Same length as `symbols` argument. Each element is either a propagated exception or a list
            of tuples (version_number, de-duplication measurement).
        """
        return self._nvs.version_store.batch_dedup_ratios(symbols)
