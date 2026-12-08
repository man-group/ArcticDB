# Branch work log: retry-network-related-errors

Context: PRB0045863, intermittent `E_DECODE_ERROR` on reads and 400 Bad Request on writes from S3, concentrated on
hosts with Broadcom NICs. Short-term mitigation while the network cause is investigated.

## 2026-12-08

- `ChecksumMismatchRetryStrategy` retries a 400 Bad Request the SDK would not retry, up to
  `S3Storage.BadRequestMaxRetries` (default 1). C++ unit tests in `test_s3_retry_strategy.cpp`.
- `S3ClientImpl` logs an error, once per client per process, when used in a process other than the one that created
  it. Test `test_fork.py::test_s3_client_used_after_fork_is_logged`.
- `read_and_continue` logs the key and byte count of any segment that fails to decode with a `CodecException`.
- `NativeVersionStore._read_dataframe` retries the whole read on `CodecException`, up to
  `VersionStore.DecodeErrorMaxRetries` (default 1). Tests in `test_decode_error_retry.py`.
- Checked by hand against moto: a corrupted `TABLE_DATA` object logs the key, retries once, then raises.
- Docs: `runtime_config.md`, `STORAGE_BACKENDS.md`, `NATIVE_VERSION_STORE.md`.

## 2026-12-08 (later)

- Replaced the Python whole-read retry with a per-key retry in `read_and_continue`: the failed key is read again with
  `read_sync_dispatch` and the continuation re-run. Config renamed to `VersionStore.PandasDecodeErrorMaxRetries`,
  default 0 (opt-in).
- `fetch_data` disables it for Arrow output and pandas Arrow strings via `BatchReadArgs::retry_decode_errors_`.
- Tests: `ReadAndContinue.*` in `test_async.cpp`; `test_decode_error_retry.cpp` corrupts the first data key read through
  a delegating storage and checks the re-read decodes into the same frame, and that Arrow output is not retried.
- Checked by hand against moto with a persistently corrupted segment with a string column: pandas retries, Arrow does
  not, no crash from re-creating Python strings.

## 2026-12-08 (coverage check)

- Checked every decode site. `AsyncStore::read_sync` and `read_timeseries_descriptor_sync` decoded outside
  `read_and_continue`; they serve version ref keys, the version chain, index readers, snapshots and the symbol list.
  Moved the retry loop into `continue_with_decode_retries` and call it from both.
- Not covered: `read_index_impl`, column stats, staged-data descriptors read without data, `LibraryTool`, mapped file
  storage. They decode `read_compressed` output themselves.
- Engine tests now corrupt the next read of a chosen key type: data, index and version ref keys.
- Python: `test_basic_version_store.py`, `test_fork.py`, `test_arrow_read.py`, `test_arrow_sparse.py` pass
  (3170 passed).
