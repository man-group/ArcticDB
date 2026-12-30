"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import random

import numpy as np

import arcticdb
from datetime import datetime, timezone, timedelta
from arcticdb.dependencies import polars as pl
from arcticdb.util.test import random_strings_of_length


def pl_date_range(start: datetime, step: timedelta, n: int, name: str):
    end = start + step * (n - 1)
    return pl.datetime_range(start, end, interval=step, time_unit="ns", eager=True).alias(name)


def pl_indexed_df(index, columns):
    return pl.DataFrame({index.name: index, **columns})


class StreamingReadsLongThinNumeric:
    LIB_NAME = "streaming_reads_long_thin_numeric"
    CONNECTION_STRING = "lmdb://streaming_reads_long_thin_numeric"
    SYMBOL = "streaming_reads_long_thin_numeric"
    NUM_ROWS = 10_000_000
    NUM_COLS = 10
    ROWS_PER_SEGMENT = 100_000
    INDEX_STEP = timedelta(seconds=1)

    params = [[10_000_000, 1_000_000, 100_000, 0]]
    param_names = ["prefetch_rows"]

    @staticmethod
    def start_date():
        return datetime(2026, 1, 1, tzinfo=timezone.utc)

    def setup_cache(self):
        ac = arcticdb.Arctic(self.CONNECTION_STRING)
        lib = ac.create_library(self.LIB_NAME, arcticdb.LibraryOptions(rows_per_segment=self.ROWS_PER_SEGMENT))
        index = pl_date_range(
            self.start_date(),
            self.INDEX_STEP,
            self.NUM_ROWS,
            "index",
        )
        columns = {
            "row_slice_parity": (np.arange(self.NUM_ROWS, dtype=np.int64) // self.ROWS_PER_SEGMENT) % 2,
        }
        columns.update(
            {
                f"col_{col}": np.arange(col * self.NUM_ROWS, (col + 1) * self.NUM_ROWS, dtype=np.int64)
                for col in range(1, self.NUM_COLS)
            }
        )
        df = pl_indexed_df(index, columns)
        lib.write("streaming_reads_long_thin_numeric", df, index_column=True)

    def setup(self, prefetch_rows):
        self.lib = arcticdb.Arctic(self.CONNECTION_STRING).get_library(self.LIB_NAME)

    def time_read_streaming(self, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(self.SYMBOL, prefetch_rows=prefetch_rows):
            assert len(row_slice) > 0

    def time_read_streaming_column_selection(self, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, columns=["col_1", "col_3"]
        ):
            assert len(row_slice) > 0

    def time_read_streaming_date_range(self, prefetch_rows):
        # Discard half of the rows
        num_segments = self.NUM_ROWS // self.ROWS_PER_SEGMENT
        discarded_rows_per_end = (num_segments // 4) * self.ROWS_PER_SEGMENT
        date_range = (
            self.start_date() + discarded_rows_per_end * self.INDEX_STEP,
            self.start_date() + (self.NUM_ROWS - discarded_rows_per_end - 1) * self.INDEX_STEP,
        )
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, date_range=date_range
        ):
            assert len(row_slice) == 0 or (
                row_slice["index"][0] >= date_range[0] and row_slice["index"][-1] <= date_range[1]
            )

    def time_read_streaming_row_range(self, prefetch_rows):
        discarded_rows_per_end = self.NUM_ROWS // 4
        row_range = (discarded_rows_per_end, self.NUM_ROWS - discarded_rows_per_end)
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, row_range=row_range
        ):
            assert len(row_slice) > 0

    def time_read_streaming_projection(self, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q.apply("projected", q["col_1"] * 2)
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, query_builder=q
        ):
            assert "projected" in row_slice.columns

    def time_read_streaming_filter(self, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q[q["row_slice_parity"] == 0]
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, query_builder=q
        ):
            assert len(row_slice) == 0 or (
                row_slice["row_slice_parity"][0] == 0 and row_slice["row_slice_parity"][-1] == 0
            )


class StreamingReadsLongThinString:
    LIB_NAME = "streaming_reads_long_thin_string"
    CONNECTION_STRING = "lmdb://streaming_reads_long_thin_string"
    SYMBOL = "streaming_reads_long_thin_string"
    NUM_ROWS = 10_000_000
    NUM_COLS = 10
    NUM_UNIQUE_STRINGS = 100
    STRING_LENGTH = 10
    ROWS_PER_SEGMENT = 100_000
    INDEX_STEP = timedelta(seconds=1)

    params = [
        [arcticdb.ArrowOutputStringFormat.LARGE_STRING, arcticdb.ArrowOutputStringFormat.CATEGORICAL],
        [10_000_000, 1_000_000, 100_000, 0],
    ]
    param_names = ["arrow_string_format", "prefetch_rows"]

    @staticmethod
    def start_date():
        return datetime(2026, 1, 1, tzinfo=timezone.utc)

    def setup_cache(self):
        ac = arcticdb.Arctic(self.CONNECTION_STRING)
        lib = ac.create_library(self.LIB_NAME, arcticdb.LibraryOptions(rows_per_segment=self.ROWS_PER_SEGMENT))
        index = pl_date_range(
            self.start_date(),
            self.INDEX_STEP,
            self.NUM_ROWS,
            "index",
        )
        random.seed(0)
        strings = pl.Series(
            sorted(random_strings_of_length(self.NUM_UNIQUE_STRINGS, self.STRING_LENGTH, unique=True, kind="ascii"))
        )
        rng = np.random.default_rng(0)
        row_slice_parity = (np.arange(self.NUM_ROWS, dtype=np.int64) // self.ROWS_PER_SEGMENT) % 2
        columns = {
            "row_slice_parity": pl.Series(["even", "odd"]).gather(row_slice_parity),
        }
        columns.update(
            {
                f"col_{col}": strings.gather(rng.integers(0, len(strings), self.NUM_ROWS))
                for col in range(1, self.NUM_COLS)
            }
        )
        df = pl_indexed_df(index, columns)
        lib.write(self.SYMBOL, df, index_column=True)

    def setup(self, arrow_string_format, prefetch_rows):
        self.lib = arcticdb.Arctic(self.CONNECTION_STRING).get_library(self.LIB_NAME)

    def time_read_streaming(self, arrow_string_format, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, arrow_string_format_default=arrow_string_format
        ):
            assert len(row_slice) > 0

    def time_read_streaming_column_selection(self, arrow_string_format, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL,
            prefetch_rows=prefetch_rows,
            arrow_string_format_default=arrow_string_format,
            columns=["col_1", "col_3"],
        ):
            assert len(row_slice) > 0

    def time_read_streaming_date_range(self, arrow_string_format, prefetch_rows):
        # Discard half of the rows
        num_segments = self.NUM_ROWS // self.ROWS_PER_SEGMENT
        discarded_rows_per_end = (num_segments // 4) * self.ROWS_PER_SEGMENT
        date_range = (
            self.start_date() + discarded_rows_per_end * self.INDEX_STEP,
            self.start_date() + (self.NUM_ROWS - discarded_rows_per_end - 1) * self.INDEX_STEP,
        )
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL,
            prefetch_rows=prefetch_rows,
            arrow_string_format_default=arrow_string_format,
            date_range=date_range,
        ):
            assert len(row_slice) == 0 or (
                row_slice["index"][0] >= date_range[0] and row_slice["index"][-1] <= date_range[1]
            )

    def time_read_streaming_row_range(self, arrow_string_format, prefetch_rows):
        discarded_rows_per_end = self.NUM_ROWS // 4
        row_range = (discarded_rows_per_end, self.NUM_ROWS - discarded_rows_per_end)
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL,
            prefetch_rows=prefetch_rows,
            arrow_string_format_default=arrow_string_format,
            row_range=row_range,
        ):
            assert len(row_slice) > 0

    def time_read_streaming_projection(self, arrow_string_format, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q.apply("projected", arcticdb.where(q["row_slice_parity"] == "even", 1, 0))
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, arrow_string_format_default=arrow_string_format, query_builder=q
        ):
            assert "projected" in row_slice.columns

    def time_read_streaming_filter(self, arrow_string_format, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q[q["row_slice_parity"] == "even"]
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, arrow_string_format_default=arrow_string_format, query_builder=q
        ):
            assert len(row_slice) == 0 or (
                row_slice["row_slice_parity"][0] == "even" and row_slice["row_slice_parity"][-1] == "even"
            )


class StreamingReadsShortWideNumeric:
    LIB_NAME = "streaming_reads_short_wide_numeric"
    CONNECTION_STRING = "lmdb://streaming_reads_short_wide_numeric"
    SYMBOL = "streaming_reads_short_wide_numeric"
    NUM_SEGMENTS = 100
    ROWS_PER_SEGMENT = 100
    NUM_ROWS = NUM_SEGMENTS * ROWS_PER_SEGMENT
    BONDS_PER_SEGMENT = 1_000
    BONDS_ISSUED_PER_SEGMENT = 100
    INDEX_STEP = timedelta(days=1)

    timeout = 600
    warmup_time = 0
    params = [[10_000, 0]]
    param_names = ["prefetch_rows"]

    @staticmethod
    def start_date():
        return datetime(2026, 1, 1, tzinfo=timezone.utc)

    def setup_cache(self):
        ac = arcticdb.Arctic(self.CONNECTION_STRING)
        lib = ac.create_library(
            self.LIB_NAME, arcticdb.LibraryOptions(dynamic_schema=True, rows_per_segment=self.ROWS_PER_SEGMENT)
        )
        index = pl_date_range(
            self.start_date(),
            self.INDEX_STEP,
            self.NUM_ROWS,
            "index",
        )
        for segment in range(self.NUM_SEGMENTS):
            first_row = segment * self.ROWS_PER_SEGMENT
            rows = np.arange(first_row, first_row + self.ROWS_PER_SEGMENT, dtype=np.int64)
            first_bond = segment * self.BONDS_ISSUED_PER_SEGMENT
            columns = {
                "row_slice_parity": np.full(self.ROWS_PER_SEGMENT, segment % 2, dtype=np.int64),
                "nav": rows,
            }
            columns.update(
                {
                    f"bond_{bond}": bond * self.NUM_ROWS + rows
                    for bond in range(first_bond, first_bond + self.BONDS_PER_SEGMENT)
                }
            )
            df = pl_indexed_df(index.slice(first_row, self.ROWS_PER_SEGMENT), columns)
            if segment == 0:
                lib.write(self.SYMBOL, df, index_column=True)
            else:
                lib.append(self.SYMBOL, df, index_column=True)

    def setup(self, prefetch_rows):
        self.lib = arcticdb.Arctic(self.CONNECTION_STRING).get_library(self.LIB_NAME)

    def time_read_streaming(self, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(self.SYMBOL, prefetch_rows=prefetch_rows):
            assert len(row_slice) > 0

    def time_read_streaming_column_selection(self, prefetch_rows):
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, columns=["bond_1000", "bond_5000"]
        ):
            assert len(row_slice) > 0

    def time_read_streaming_date_range(self, prefetch_rows):
        # Discard half of the rows
        discarded_rows_per_end = (self.NUM_SEGMENTS // 4) * self.ROWS_PER_SEGMENT
        date_range = (
            self.start_date() + discarded_rows_per_end * self.INDEX_STEP,
            self.start_date() + (self.NUM_ROWS - discarded_rows_per_end - 1) * self.INDEX_STEP,
        )
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, date_range=date_range
        ):
            assert len(row_slice) == 0 or (
                row_slice["index"][0] >= date_range[0] and row_slice["index"][-1] <= date_range[1]
            )

    def time_read_streaming_row_range(self, prefetch_rows):
        discarded_rows_per_end = self.NUM_ROWS // 4
        row_range = (discarded_rows_per_end, self.NUM_ROWS - discarded_rows_per_end)
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, row_range=row_range
        ):
            assert len(row_slice) > 0

    def time_read_streaming_projection(self, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q.apply("projected", q["nav"] * 2)
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, query_builder=q
        ):
            assert "projected" in row_slice.columns

    def time_read_streaming_filter(self, prefetch_rows):
        q = arcticdb.QueryBuilder()
        q = q[q["row_slice_parity"] == 0]
        for row_slice in self.lib.read_streaming_experimental(
            self.SYMBOL, prefetch_rows=prefetch_rows, query_builder=q
        ):
            assert len(row_slice) == 0 or (
                row_slice["row_slice_parity"][0] == 0 and row_slice["row_slice_parity"][-1] == 0
            )
