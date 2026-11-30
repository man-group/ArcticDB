# Pipeline Module

The pipeline module (`cpp/arcticdb/pipeline/`) handles the read and write data pipelines for ArcticDB.

## Overview

This module is responsible for:
- Writing DataFrames to storage (serialization)
- Reading DataFrames from storage (deserialization)
- Slicing data into segments
- Pipeline context management

## Write Pipeline

### Location

`cpp/arcticdb/pipeline/write_frame.cpp`

### Flow

```
Python DataFrame
       │
       ▼
┌─────────────────────────┐
│   Normalization         │  ← Convert to internal format
│   (Python layer)        │     (NormalizationMetadata)
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   write_frame()         │  ← Entry point in C++
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   slice_and_write()     │  ← Split into row/column slices
│                         │     Default: 100K rows, all columns
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Parallel encoding     │  ← Compress each slice
│   (codec layer)         │     LZ4/ZSTD per segment
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Storage write         │  1. Write TABLE_DATA keys
│                         │  2. Write TABLE_INDEX key
│                         │  3. Write VERSION key
│                         │  4. Update VERSION_REF
└─────────────────────────┘
```

### Key Functions

In `cpp/arcticdb/pipeline/write_frame.hpp`:
- `write_frame()` - Main entry point, returns `folly::Future<AtomKey>` for the index key
- `slice_and_write()` - Slices and writes, returns futures for slice keys

`WriteOptions` struct configures write behavior including `prune_previous_version` and `validate_index`.

## Read Pipeline

### Location

`cpp/arcticdb/pipeline/read_frame.cpp`

### Flow

```
Read Request
       │
       ▼
┌─────────────────────────┐
│   Version Resolution    │  ← Find VERSION key
│   (version_map)         │     Via cache or storage
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   read_frame()          │  ← Entry point
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Index lookup          │  ← Read TABLE_INDEX
│                         │     Get list of TABLE_DATA keys
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Segment filtering     │  ← Determine required segments
│                         │     Based on row range, columns
│                         │     + column stats pruning
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Parallel fetch        │  ← Retrieve TABLE_DATA keys
│   (async I/O)           │     Decompress in parallel
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────┐
│   Frame reconstruction  │  ← Assemble segments
│                         │     Build output DataFrame
└─────────────────────────┘
```

### Key Functions

In `cpp/arcticdb/pipeline/read_frame.hpp`:
- `read_frame()` - Main entry point taking stream_id, version_query, and read_query
- `fetch_data()` - Fetch and decode data from keys
- `decode_into_frame()` - Decode segment into SegmentInMemory

### Direct read vs processing pipeline

`do_direct_read_or_process()` in `version_core.cpp` branches on whether the `ReadQuery` has clauses. With
none it takes the direct path above (`fetch_data()`); with clauses it goes through
`read_process_and_collect()` and the clause pipeline, whose reads are gated by
`ProcessingUnitAdmissionHandler` (see [PROCESSING.md](PROCESSING.md#read-admission-control)). The two paths
have separate read-concurrency controls — `VersionStore.SegmentReadWindow` and
`VersionStore.NumProcessingUnitsLive` apply only to the clause pipeline.

### Read options

Three types (`pipeline/read_options.hpp`), each built from the previous one:

| Type | Holds | Built by | Used by |
|------|-------|----------|---------|
| `ReadOptions` | What a read overrides, as optionals: `dynamic_schema`, `incompletes`, `force_strings_to_*`, plus `RequestedOutputFormat`, a `PandasOutputConfig` and an `ArrowOutputConfig` whose string formats may be unset | Python | Python bindings, `version_store_api` |
| `ReadSettings` | The same with concrete flags | `resolve_read_settings`, at each `LocalVersionedEngine` read entry point, taking unset flags from `cfg().write_options()` | Version resolution, pipeline setup, incompletes, clause processing |
| `DecodeOptions` | `segment_schemas_vary` and a concrete `variant<PandasOutputConfig, ResolvedArrowOutputConfig>` | `resolve_decode_options`, against the output normalization metadata and descriptor | Frame allocation, decoding, `reduce_and_fix_columns`, the `ITypeHandler` interface |

- `DecodeOptions` lives on the `PipelineContext` (`decode_options()`). It is resolved at the end of
  `setup_pipeline_context`, and again by `set_output_schema(FrameSchema&&, const ReadSettings&)` once processing knows
  the output schema. Contexts that do not come from a read decode as pandas.
- `segment_schemas_vary` is the library's dynamic schema setting, and is always true for a join
  (`setup_join_pipeline_context`), whose symbols' row slices lack the columns only other symbols have. Row slices are
  then decoded by name with promotion, and absent columns are backfilled.
- `resolve_arrow_output_config` resolves each output field's Arrow string format once:
  1. A per-column request format, if set. A per-column entry left unset takes the written format, else the default.
  2. Otherwise the request default, if set.
  3. Otherwise the written format in `NormalizationMetadata.Arrow.columns`, else `LARGE_STRING`.
  4. A field named `__idx__x` that matches none of these is looked up again as `x`.
- ndarray data read as pandas forces object strings.
- `arrow_output_format(requested_output_format, norm_meta)` decides pandas, PyArrow or Polars output. For
  `SAME_AS_WRITE` it reads `NormalizationMetadata.Arrow.source_format`. It is used by `resolve_decode_options` and by
  `create_python_read_result` on each result and multi-key node, so a batch read can return a different format per
  symbol.
- `DecodeOptions` shares immutable data, so copying it into each decoding task is cheap.

## Column Stats Filtering

### Location

`cpp/arcticdb/pipeline/column_stats_filter.hpp`, `column_stats_filter.cpp`, `column_stats_dispatch.hpp`, `column_stats_dispatch.cpp`

### Purpose

Column stats store per-segment min/max values for selected columns. At read time, if a `FilterClause` is present, the column stats are evaluated against the filter expression to prune segments that cannot contain matching rows. This avoids fetching data segments from storage unnecessarily.

Stats are built for every column whose type is numeric or bool (`is_col_eligible_for_stats()` in `column_stats.cpp`), which includes the primary index column at field offset 0. Index stats are what allow row slices of an out-of-order symbol to be pruned: the index key records each row slice's *first and last* index value rather than its minimum and maximum, so it cannot prune unsorted data. They also prune `QueryBuilder` filters on the index column, which `read(date_range=...)` does not cover — `plan_query()` never rewrites an index-column `FilterClause` into a `DateRangeClause`.

### Gating

Controlled by the `ColumnStats.UseForQueries` config flag (checked in `is_column_stats_enabled()`). The function `should_try_column_stats_read()` returns true only when the flag is on and the query's first non-range clause is a `FilterClause`.

### Data Model

Column stats are stored as a separate `COLUMN_STATS` key derived from the index key's version id, creation timestamp and content hash (see `index_key_to_column_stats_key()` in `version_core.cpp`). A new index key therefore has no stats, so writing or appending to a symbol leaves the new version unstatted until stats are recreated.

The stats segment has `start_row` and `end_row` columns identifying each row-slice, plus columns like `v1_MIN(col)` and `v1_MAX(col)` for each tracked column. The `ColumnStatsHeader` protobuf in the segment metadata maps each `data_col_offset` (an offset into the index key's `TimeseriesDescriptor` fields, so offset 0 is the primary index) to its stat entries.

Key types:

| Type | Location | Purpose |
|------|----------|---------|
| `ColumnStatsData` | `column_stats_filter.hpp` | Parsed stats segment, indexed by `RowRange` |
| `ColumnStatsRow` | `column_stats_filter.hpp` | Stats for a single row-slice: start/end row + per-column min/max |
| `ColumnStatsValues` | `column_stats_filter.hpp` | Min/max `Value` pair for one column in one row-slice, plus `column_absent` flag marking segments where the column was not present |
| `ColumnStatElement` | `column_stats.hpp` | `MIN` or `MAX` — the individual stat within a `MINMAX` stat type |

`StatsVariantData` is a `std::variant` over `std::vector<StatsComparison>`, `std::shared_ptr<Value>`, `std::vector<ColumnStatsValues>`, and `std::shared_ptr<ValueSet>`. The `ValueSet` alternative is used by `isin`/`isnotin` expressions.

### Evaluation

The filter expression AST is walked by `compute_stats()` / `evaluate_ast_node_against_stats()` in `column_stats_filter.cpp`. Leaf `ColumnName` nodes produce `ColumnStatsValues` vectors; leaf `ValueName` nodes produce `Value` pointers; leaf `ValueSetName` nodes produce `ValueSet` pointers. Binary comparison operators (in `column_stats_dispatch.hpp`) apply three-valued logic (`StatsComparison`: `ALL_MATCH`, `NONE_MATCH`, `UNKNOWN`) using `ValueRange<T>` overloads on the existing comparison operator structs. Column-to-column predicates (`col1 < col2`, etc.) dispatch via the `(ColumnStatsValues, ColumnStatsValues)` overload of `stats_comparator`, which requires the left and right stats vectors to match in length. Boolean operators (`AND`, `OR`, `XOR`, `NOT`) compose these results. Membership operators (`ISIN`, `ISNOTIN`) are handled by `visit_binary_membership_stats()`, which delegates to `stats_membership_comparator()` for each row-slice.

If all filter clauses AND together to `NONE_MATCH` for a row-slice, that slice is excluded from the read via `create_column_stats_filter()`, which returns a `FilterQuery` lambda passed to `filter_index()`.

Time-column stats follow Pandas NaT semantics. The MinMax aggregator skips NaT values and only writes `(NaT, NaT)` for a slice when every row is NaT, so a stats min of NaT in a time column is read as "this slice is entirely NaT". `stats_comparator` (both the `(stats, value)` and `(stats, stats)` overloads) and `stats_membership_comparator` short-circuit on that signal: `ALL_MATCH` for `!=` and `NONE_MATCH` for every other operator. See [PROCESSING.md - Column-to-Column Comparisons](PROCESSING.md#column-to-column-comparisons) for details.

### Integration with Read Path

In `version_core.cpp`, `fetch_index_and_column_stats()` issues parallel async reads for the index key and the column stats key. The result is bundled into `IndexInformation` (index segment + optional stats segment). `read_indexed_keys_to_pipeline()` then calls `create_column_stats_filter()` if stats are present, adding the filter to the index query list before `filter_index()`.

When multiple filter clauses exist, their `ExpressionContext` objects are combined with `and_filter_expression_contexts()` (in `query_planner.cpp`).

## Slicing

### Location

`cpp/arcticdb/pipeline/slicing.cpp`

### Purpose

Splits large DataFrames into manageable segments for storage.

### Row Slicing

```
Original DataFrame (500K rows)
┌─────────────────────────────────┐
│  Rows 0 - 499,999               │
└─────────────────────────────────┘
            │
            ▼ slice by rows (100K default)
┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐
│ 0-100K  │ │100K-200K│ │200K-300K│ │300K-400K│ │400K-500K│
└─────────┘ └─────────┘ └─────────┘ └─────────┘ └─────────┘
```

### Column Slicing

```
Original DataFrame (100 columns)
┌──────────────────────────────────────────┐
│  Columns A, B, C, ... , CV               │
└──────────────────────────────────────────┘
            │
            ▼ slice by columns (if column_group_size set)
┌──────────────────┐ ┌──────────────────┐
│  Columns A-AZ    │ │  Columns BA-CV   │
└──────────────────┘ └──────────────────┘
```

### Slicing Policy

`SlicingPolicy` (in `cpp/arcticdb/pipeline/slicing.hpp`) is a `std::variant<NoSlicing, FixedSlicer, HashedSlicer>`:
- `NoSlicing` - Single segment, no slicing
- `FixedSlicer` - Fixed row/column counts (default: 100,000 rows)
- `HashedSlicer` - Hash-based slicing for partitioning

Use `get_slicing_policy(WriteOptions, InputFrame)` to create the appropriate policy.

## Pipeline Context

### Location

`cpp/arcticdb/pipeline/pipeline_context.hpp`

### Purpose

Holds state shared across pipeline operations.

### Structure

`PipelineContext` holds: `descriptor_` (schema), `slices_` (slice metadata), optional `filter_`, and requested `columns_`.

## Query Types

### Location

`cpp/arcticdb/pipeline/query.hpp`

### VersionQuery

`VersionQuery` (in `cpp/arcticdb/pipeline/query.hpp`) is a `std::variant` of:
- `std::monostate` - Latest version
- `SpecificVersionQuery` - By version ID (as_of=5)
- `TimestampVersionQuery` - By timestamp
- `SnapshotVersionQuery` - By snapshot name

### ReadQuery

`ReadQuery` (in `cpp/arcticdb/pipeline/read_query.hpp`) contains:
- `columns` - `std::nullopt` for all columns, empty vector for index only
- `row_range` - Optional row range filter
- `row_filter` - Date/row range filter
- `clauses_` - Processing clauses (filter, aggregate, etc.)

## Append and Update

### Append

`cpp/arcticdb/pipeline/write_frame.cpp`

Appends rows to the latest version. The main append logic is in the version store layer (`local_versioned_engine.cpp`), which uses the pipeline functions internally.

Append creates a new version that references both old and new data segments.

### Update

Updates rows within an index range. Like append, the main logic is in the version store layer.

## Parallel Processing

Multiple segments are fetched and decoded in parallel using Folly futures. Encoding during writes is also parallelized across slices.

## Key Files

| File | Purpose |
|------|---------|
| `write_frame.cpp` | Write pipeline implementation |
| `write_frame.hpp` | Write interface |
| `read_frame.cpp` | Read pipeline implementation |
| `read_frame.hpp` | Read interface |
| `slicing.cpp` | Data slicing logic |
| `slicing.hpp` | Slicing interface |
| `pipeline_context.hpp` | Pipeline state |
| `query.hpp` | Query types |
| `frame_slice.hpp` | Slice data structures |
| `input_frame.hpp` | Input data format |
| `column_stats.hpp` | Column stats creation and segment column name parsing |
| `column_stats_filter.hpp` | Column stats read-time filter construction |
| `column_stats_dispatch.hpp` | Three-valued logic evaluation of expressions against stats |

## Usage

Write using `write_frame(IndexPartialKey, frame, slicing, store)`. Read using `read_frame(stream_id, VersionQuery, ReadQuery)`. Configure column selection via `ReadQuery.columns` and filtering via `ReadQuery.clauses`. See `cpp/arcticdb/version/version_store_api.cpp` for integration examples.

## Performance Considerations

### Segment Size

- Larger segments = better compression, more memory during read
- Smaller segments = faster random access, more overhead
- Default 100K rows is a good balance

### Column Selection

- Always specify needed columns to avoid reading unnecessary data
- Column pruning happens at segment fetch time

### Parallel I/O

- Multiple segments fetched concurrently
- Decompression parallelized across threads
- Network latency hidden by pipelining

## Related Documentation

- [CODEC.md](CODEC.md) - Compression details
- [COLUMN_STORE.md](COLUMN_STORE.md) - In-memory format
- [PROCESSING.md](PROCESSING.md) - Query execution
- [VERSIONING.md](VERSIONING.md) - Version chain structure
