# Async Module

The async module (`cpp/arcticdb/async/`) manages asynchronous task execution and thread pools for storage I/O operations.

## Overview

This module provides:
- Task scheduler singleton
- CPU and I/O thread pool management
- Async storage operations

## Task Scheduler

### Location

`cpp/arcticdb/async/task_scheduler.hpp`

### Purpose

Central singleton managing all async task execution.

### Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     TaskScheduler                            │
│                                                              │
│  ┌─────────────────────────┐  ┌──────────────────────────┐  │
│  │     CPU Thread Pool     │  │     I/O Thread Pool      │  │
│  │                         │  │                          │  │
│  │  ┌───┐ ┌───┐ ┌───┐     │  │  ┌───┐ ┌───┐ ┌───┐      │  │
│  │  │ T │ │ T │ │ T │ ... │  │  │ T │ │ T │ │ T │ ...  │  │
│  │  └───┘ └───┘ └───┘     │  │  └───┘ └───┘ └───┘      │  │
│  │                         │  │                          │  │
│  │  Compute-bound tasks    │  │  Storage I/O tasks       │  │
│  └─────────────────────────┘  └──────────────────────────┘  │
│                                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Task Queue                         │    │
│  │   [task1] [task2] [task3] [task4] ...               │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### Key Methods

All tasks submitted must derive from `BaseTask`. See `cpp/arcticdb/async/base_task.hpp` for the task base class and `cpp/arcticdb/async/tasks.hpp` for task type definitions.

## Thread Pools

### CPU Thread Pool

For compute-intensive operations:
- Data compression/decompression
- Expression evaluation
- Aggregation calculations

### I/O Thread Pool

For storage backend operations:
- Storage reads/writes (S3, Azure, LMDB, MongoDB, Memory backends)
- Version map reload operations (`CheckReloadTask`)

## Async Store

### Location

`cpp/arcticdb/async/async_store.hpp`

### Purpose

Async wrapper around storage operations using Folly futures.

### Decode Error Retry

`continue_with_decode_retries` runs a decode continuation on a key read from storage. The async reads (`read`, `read_metadata*`, `read_timeseries_descriptor`, `batch_read_compressed`, the uncompressed reader) call it through `read_and_continue`, inline on the IO thread that completed the read. `read_sync` and `read_timeseries_descriptor_sync`, which serve version ref keys, the version chain, index readers, snapshots and the symbol list, call it directly. On a `CodecException` it:

1. Logs the key and body byte count as an error.
2. If `retry_decode_errors` is true and fewer than `VersionStore.PandasDecodeErrorMaxRetries` (default 0, read only on error) retries have been made, re-reads the key with `read_sync_dispatch` and runs the continuation again on the new segment. Otherwise it rethrows.

The sync re-read submits no task, so it cannot deadlock the IO pool.

A continuation must tolerate being run again after throwing part way:

| Continuation | Safe to re-run |
|---|---|
| `DecodeSegmentTask`, metadata/descriptor tasks, `DecodeSliceTask` | Yes, they decode into fresh output |
| `fetch_data` (`read_frame.cpp`), pandas output | Yes, columns are overwritten in place. Python strings created by the failed attempt leak |
| `fetch_data`, Arrow output or pandas Arrow strings | No, Arrow handlers call `create_extra_buffer` once per offset. `fetch_data` sets `BatchReadArgs::retry_decode_errors_` to false |

Not covered, as they decode segments from `read_compressed`/`read_compressed_sync` themselves: `read_index_impl`, column stats reads, staged-data descriptors read without data (`incompletes.cpp`), `LibraryTool` and the mapped file storage.

Tests: `async/test/test_async.cpp` (`ReadAndContinue.*`) and `version/test/test_decode_error_retry.cpp`, which corrupts the next read of a chosen key type (data, index, version ref) through a delegating storage.

## Configuration

### Thread Counts

| Pool | Default Count | Config Override |
|------|---------------|-----------------|
| CPU | `hardware_concurrency()` (cgroup-aware) | `VersionStore.NumCPUThreads` |
| I/O | `CPU threads × 1.5` | `VersionStore.NumIOThreads` |

The CPU count respects cgroup CPU limits (v1 and v2) for containerized environments.

## Key Files

| File | Purpose |
|------|---------|
| `task_scheduler.hpp` | TaskScheduler singleton |
| `task_scheduler.cpp` | Implementation |
| `async_store.hpp` | Async storage wrapper |
| `tasks.hpp` | Task type definitions |
| `base_task.hpp` | Task base class |

## Performance Considerations

### Thread Pool Sizing

- CPU pool: Match physical cores for compute tasks
- I/O pool: Over-provision (1.5x CPU) to hide storage latency
- Monitor thread utilization to tune

### Task Granularity

- Too fine-grained: Scheduling overhead dominates
- Too coarse-grained: Poor parallelism

## Related Documentation

- [PIPELINE.md](PIPELINE.md) - Uses async for parallel I/O
- [STORAGE_BACKENDS.md](STORAGE_BACKENDS.md) - Storage being accessed
