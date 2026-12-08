# PR notes

Suggested split into three independent PRs:

1. Bad request retry: `s3_retry_strategy.*`, `s3_storage.hpp`, `test_s3_retry_strategy.cpp`, docs.
2. Use-after-fork error log: `s3_client_impl.*`, `test_fork.py`, docs.
3. Per-key decode error retry and logging: `async_store.hpp`, `batch_read_args.hpp`, `read_frame.cpp`,
   `test_async.cpp`, `test_decode_error_retry.cpp`, `CMakeLists.txt`, docs.

## For reviewers

- The decode retry is off by default (`VersionStore.PandasDecodeErrorMaxRetries=0`). Equities opt in with
  `ARCTICDB_VersionStore_PandasDecodeErrorMaxRetries_int=1`.
- Only the key that failed is read from storage again, so a read of many segments is not restarted, and `batch_read` /
  `read_batch` are covered.
- The re-read is synchronous on the IO thread already running the continuation. It submits no task, so it cannot
  deadlock the pool.
- Re-running a continuation after it threw part way:
  - `DecodeSegmentTask`, `DecodeSliceTask` and the metadata tasks build fresh output, so are safe.
  - `fetch_data` with pandas output overwrites the frame columns in place. Python strings created by the failed attempt,
    and the None/NaN refcounts it added, leak.
  - `fetch_data` with Arrow handlers is not safe: `create_extra_buffer` asserts each offset is new, and `set_buffer`
    would keep the stale buffer. `fetch_data` therefore disables the retry for Arrow output and for pandas with Arrow
    strings.
- A corruption that still decodes is not detected, with or without the retry.
- The bad request retry defaults to 1 retry. It leaves 400s the SDK already retries (e.g. `RequestTimeout`) to the
  wrapped strategy. `ChecksumMismatchRetryStrategy` keeps its name to keep the diff small.
- `Fork.WarnOnFork` only exists on Python 3.12+. The affected jobs run 3.11, so the per-client check is their only fork
  signal. It costs one `getpid()` per S3 request.
- Coverage: the retry is in `continue_with_decode_retries`, called by `read_and_continue` (async reads) and by
  `read_sync` / `read_timeseries_descriptor_sync` (version ref keys, version chain, index readers, snapshots, symbol
  list). Not covered: `read_index`, column stats, staged-data descriptors read without data, `LibraryTool`. These
  decode `read_compressed` output themselves.
- A version ref key that fails to decode already falls back to iterating version keys. With retries on, it is re-read
  first.
- An index key that fails to decode surfaces as `NoDataFoundException` (existing wrapping), not `CodecException`.
- Follow-up: let `fetch_data` undo its own writes on failure so the Arrow exclusion and the string leak can go.
  Blockers: Arrow truncation replaces blocks and can't be undone (defer it until the segment has decoded), extra
  buffers need an erase method, and the shared string map would hold freed objects if they were released naively.
