# ArcticDB Storage Backends

This document describes the storage backend architecture in ArcticDB, including supported backends and how to work with them.

## Overview

ArcticDB abstracts storage through a common interface, allowing data to be stored on various backends:

- **S3** - Amazon S3 and compatible object stores (MinIO, etc.)
- **Azure Blob Storage** - Microsoft Azure blob storage
- **File Backed Storage** - Keys are mapped to files on a mounted file system
- **LMDB** - Embedded key-value store (local disk)
- **MongoDB** - Document database (legacy, for Arctic v1 migration)
- **Memory** - In-memory storage (testing)

## Architecture

### Storage Abstraction Layer

```
┌─────────────────────────────────────────────────────────────────┐
│                      Version Store API                           │
│              (local_versioned_engine.cpp)                        │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                         Store Interface                          │
│                       (store.hpp)                                │
│                                                                  │
│   read() / write() / remove() / iterate_type() / key_exists()   │
└───────────────────────────┬─────────────────────────────────────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
        ▼                   ▼                   ▼
┌───────────────┐   ┌───────────────┐   ┌───────────────┐
│  S3 Storage   │   │ Azure Storage │   │ LMDB Storage  │
│  (s3/)        │   │ (azure/)      │   │ (lmdb/)       │
└───────────────┘   └───────────────┘   └───────────────┘
```

### Key Interface

The storage layer has two main abstractions:

1. **Store** (`cpp/arcticdb/storage/store.hpp`) - High-level interface inheriting from `StreamSink` and `StreamSource`
2. **Storage** (`cpp/arcticdb/storage/storage.hpp`) - Base class for backend implementations

Backends inherit from `Storage` and implement: `do_write()`, `do_read()`, `do_remove()`, `do_key_exists()`, and `do_iterate_type()`.

## S3 Storage

### URI Format

```
s3://endpoint:bucket?access=key_id&secret=secret_key&region=us-east-1
s3s://endpoint:bucket?...   # HTTPS variant
```

The format is `s3://endpoint:bucket` where:
- `endpoint` is the S3 endpoint (e.g., `s3.amazonaws.com`, `s3.us-west-2.amazonaws.com`)
- `bucket` is the bucket name (separated by colon, not slash)

### Configuration

```python
from arcticdb import Arctic

# AWS S3 with default credentials (uses AWS credential provider chain)
ac = Arctic("s3://s3.us-east-1.amazonaws.com:my-bucket?aws_auth=true")

# With explicit credentials
ac = Arctic("s3://s3.us-east-1.amazonaws.com:my-bucket?access=AKID&secret=SECRET")

# With path prefix (data stored under prefix in bucket)
ac = Arctic("s3://s3.us-east-1.amazonaws.com:my-bucket?path_prefix=arcticdb/data")

# S3-compatible (MinIO, etc.)
ac = Arctic("s3://localhost:9000:my-bucket?access=minioadmin&secret=minioadmin")
```

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/s3/s3_storage.cpp` | S3 storage implementation |
| `cpp/arcticdb/storage/s3/s3_api.cpp` | AWS SDK wrapper |
| `cpp/arcticdb/storage/s3/s3_client_wrapper.cpp` | Client management |

### Features

- **Multipart uploads**: Large segments are uploaded in parts
- **Batch operations**: Multiple keys read/written in parallel
- **Retry logic**: Automatic retry on transient failures
- **Response checksum mismatch retry**: When the SDK validates a response checksum (`x-amz-checksum-*` header) against the body and they differ, its `ChecksumInterceptor` returns a `VALIDATION` error marked not retryable, so no built-in SDK strategy retries it. `s3_retry_strategy.hpp:ChecksumMismatchRetryStrategy` wraps the strategy the SDK is configured with, which it gets from `configFactories.retryStrategyCreateFn()`, so `AWS_RETRY_MODE` (default/standard/adaptive) and `AWS_MAX_ATTEMPTS`, or the equivalent AWS profile settings, still govern every other error. A request is retried after a mismatch while `attempted_retries < S3Storage.ChecksumMismatchMaxRetries` (default 1; read when the client is built) and the wrapped strategy, asked with the error marked retryable, also agrees. **Limitation:** `attempted_retries` is the SDK's single per-request counter (the `retries` loop variable in `AWSClient::AttemptExhaustively`), incremented on every failed attempt whatever the error, and the SDK passes the strategy nothing that identifies the request. One strategy object is shared by every request on a client, so a per-request mismatch count cannot be kept on it. So `ChecksumMismatchMaxRetries` counts every retry of the request, not only mismatches: retries for other errors use it up, and mismatch retries count towards `AWS_MAX_ATTEMPTS`. A request that only hits mismatches gets `min(ChecksumMismatchMaxRetries, AWS max attempts - 1)` retries. The wrapped strategy's backoff (`CalculateDelayBeforeNextRetry`), retry quota and adaptive rate limiting (`HasSendToken`/`RequestBookkeeping`) still apply. It logs a warning with the server IP and attempt number on each mismatch. It is installed in `s3_storage.hpp:get_s3_config_and_set_env_var`. The error is identified by its message (`Response checksums mismatch`), since the SDK gives it no exception name. Once retries are exhausted, `detail-inl.hpp:raise_s3_exception` raises `E_S3_RETRYABLE`. `retry-strategy-interface-guard.patch` in the aws-sdk-cpp vcpkg overlay is a no-op patch whose context is the whole `RetryStrategy` class, so a vcpkg build fails when an SDK upgrade changes that interface, as a reminder to update the forwarding. Conda builds use an unpatched SDK and get no such check.
- **Batch delete retry**: `DeleteObjects` can succeed overall but reject individual objects. `detail-inl.hpp:delete_objects_with_retry` (used by both S3 and NFS-backed storage) retries objects rejected with `InternalError`, `SlowDown`, `ServiceUnavailable` or `RequestTimeout`. It makes at most `DELETE_OBJECTS_MAX_ATTEMPTS` (5) `DeleteObjects` calls per batch, with jittered exponential backoff (100ms base, 2s cap) between them. If any per-object failure is not retryable, it raises straight away without retrying. The backoff sleeps on the calling IO thread.
- **Path prefix**: Organize data under a prefix within the bucket
- **AWS SDK logging**: AWS SDK logs are routed into the `s3` spdlog stream via `s3_api.cpp:SpdlogLogSystem` (per-message severity mapped to spdlog levels, AWS tag preserved as a `[tag]` prefix), so they interleave with ArcticDB's own logs. The effective level is reconciled in Python (`tools.py:_reconcile_aws_log_level`): the more verbose of `ARCTICDB_s3_loglevel` and the deprecated `ARCTICDB_AWS_LogLevel_int` drives both the AWS SDK emission (`AWS.LogLevel` config, read in `S3ApiInstance::init`) and the `s3` stream level. The `s3` stream is opt-in: defaults to `CRITICAL`, ignores `ARCTICDB_all_loglevel`. Set `AWS.LogToFile` to write to a file in the cwd via `DefaultLogSystem` instead.
- **Connection-lifetime jitter**: To stop a long-lived client's curl connection pool from locking onto a skewed subset of backend IPs behind a single DNS name (seen against multi-node S3-compatible clusters), `s3_api.cpp:ArcticCurlHttpClient` overrides `CURLOPT_MAXLIFETIME_CONN` with a freshly randomized threshold on every request (base `S3Storage.ConnectionMaxLifetimeSeconds`, default 60s, `<=0` disables it; jittered by `S3Storage.ConnectionMaxLifetimeJitterFraction`, default 0.5). Registered via `Aws::Http::SetHttpClientFactory` before `Aws::InitAPI`; not available on Windows.

## Azure Blob Storage

### URI Format

```
azure://Container=container_name;AccountName=account;AccountKey=key
azure://Container=container_name;AccountName=account;SharedAccessSignature=SAS
```

The format is `azure://key=value;key=value;...` with semicolon-separated parameters.

### Configuration

```python
# With account key
ac = Arctic("azure://Container=mycontainer;AccountName=myaccount;AccountKey=BASE64KEY")

# With SAS token
ac = Arctic("azure://Container=mycontainer;AccountName=myaccount;SharedAccessSignature=TOKEN")

# With path prefix
ac = Arctic("azure://Container=mycontainer;AccountName=myaccount;AccountKey=KEY;Path_prefix=arcticdb/data")

# With CA certificate (Linux only)
ac = Arctic("azure://Container=mycontainer;AccountName=myaccount;AccountKey=KEY;CA_cert_path=/etc/ssl/certs/ca-certificates.crt")
```

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/azure/azure_storage.cpp` | Azure storage implementation |
| `cpp/arcticdb/storage/azure/azure_client_impl.cpp` | Azure SDK wrapper |

## File Backed Storage

### URI Format

```
experimental_file://path/to/database
experimental_file:///absolute/path/to/database
```

### Configuration

No config options available.

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/file_backed/file_backed_storage.cpp` | FileBackedStorage implementation |
| `cpp/arcticdb/storage/file_backed/posix_interface.hpp` | Abstract class hiding POSIX system calls |
| `cpp/arcticdb/storage/file_backed/real_posix.hpp` | Concrete implementation of POSIX system calls |
| `cpp/arcticdb/storage/test/faulty_posix.hpp` | Concrete implementation of POSIX system calls |

The posix interface serves as a hook to inject file system faults in unit tests. The backend should be
resilient to known file system failure modes. Some errors can be retried, while others are fatal. In all
circumstances, the implementation should guarantee the data on disk is not corrupted.

### Limitations

The current implementation is experimental and on-disk format is subject to change. It should not be used
in production.

* Only Linux is supported.
* File and directory permissions have not been given due consideration. Data will be written as `0644`.
* Symbol names are a substring of the names of files, which store the symbol's keys. As a result,
  symbol names' lengths are subject to the file system's path limits. Precise character limits are
  still not set in stone.
* Symbol names are overly restrictive. "/" is interpreted by the implementation as a subdirectory
  separator leading to file not found errors. While Windows is not yet supported, a future implementation
  would be even more restrictive of the symbol names, since additional characters are forbidden there:
  '?', '!', '*', '\\', ':', '"', '|', '/'. A mangling scheme may be introduced by which this restriction
  is relaxed, which would cause existing written data to be unreadable by future client versions.

## LMDB Storage

### URI Format

```
lmdb://path/to/database
lmdb:///absolute/path/to/database
```

### Configuration

```python
# Relative path
ac = Arctic("lmdb://./my_arctic_db")

# Absolute path
ac = Arctic("lmdb:///home/user/arcticdb")

# With map size (max database size)
lib = ac.create_library("mylib", library_options=LibraryOptions(
    lmdb_config={"map_size": 10 * 1024**3}  # 10 GB
))
```

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/lmdb/lmdb_storage.cpp` | LMDB storage implementation |
| `cpp/third_party/lmdbxx/` | LMDB C++ wrapper |

### Runtime configuration

- `LMDBStorage.ExtraFlags` (env `ARCTICDB_LMDBStorage_ExtraFlags_int`): extra `MDB_*` flags passed to `mdb_env_open`
  for every LMDB env opened by the process (`lmdb_extra_env_flags()` in `lmdb_storage.cpp`). Opt-in, default 0.
  CI sets `MDB_NOSYNC | MDB_NOMETASYNC` on Windows test jobs (~3x faster unit jobs). `MDB_WRITEMAP` makes Windows allocate the
  full `map_size` per library on disk, so it is not usable on the CI runners. The `MDB_MAP_RESIZED`/`MDB_BAD_TXN`
  flakes seen with `MDB_NOSYNC` (and rarely on master) were log lines being written into `data.mdb` on Windows
  (static CRT fd table vs pytest's `dup2` through Python's CRT); see
  `cpp/arcticdb/log/console_sink.hpp`.
- `LMDBStorage.Diagnostics` (env `ARCTICDB_LMDBStorage_Diagnostics_int`, default 0): attach `LmdbEnvDiagnostics`
  (`lmdb_error_handling.cpp`) to corruption-type errors. Off by default because it decodes `MDB_meta` at fixed byte
  offsets; CI sets it to 1.
- `LMDBStorage.WarnIfOpened`: see `warn_if_lmdb_already_open()`.

### Azure runtime configuration

- `AzureStorage.HttpKeepAlive` (env `ARCTICDB_AzureStorage_HttpKeepAlive_int`, default 1): passed to
  `CurlTransportOptions::HttpKeepAlive` on Linux/macOS. The Azure C++ SDK (azure-core-cpp 1.12.0) pools connections
  and reusing one the server has already closed blocks the request for seconds before it is retried — ~2 minutes when
  several batch deletes are in flight. Azurite closes idle connections after 5s, so AzuriteStorageFixtureFactory sets this to 0 for as long as
  an azurite is up (`python/arcticdb/storage_fixtures/azure.py`), in CI and locally alike. Real
  Azure keeps connections alive much longer, so the default is unchanged. Regression test:
  `test_keep_alive_disabled_avoids_stale_connection_stall`.

### Limitations

- **Single process**: LMDB doesn't support multiple processes writing simultaneously
- **Map size**: Must be set at creation time, difficult to resize
- **Memory-mapped**: Database size affects virtual memory usage

## MongoDB Storage

### URI Format

```
mongodb://host:port/database
```

### Purpose

MongoDB storage is primarily for migration from Arctic v1:

```python
# For Arctic v1 migration
ac = Arctic("mongodb://localhost:27017/arctic")
```

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/mongo/mongo_storage.cpp` | MongoDB storage implementation |

## Memory Storage

### URI Format

```
mem://
```

### Purpose

In-memory storage for testing:

```python
ac = Arctic("mem://")
lib = ac.create_library("test")
# Data is lost when process exits
```

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/memory/memory_storage.cpp` | In-memory storage implementation |

## File-backed Storage

Stores keys as files in a plain directory tree, which is what makes local and NFS-backed libraries possible.

### Implementation Details

| File | Purpose |
|------|---------|
| `cpp/arcticdb/storage/file_backed/file_backed_storage.{hpp,cpp}` | `Storage` implementation over POSIX calls |
| `cpp/arcticdb/storage/fs_layout.{hpp,cpp}` | Shard components and file-name encoding |
| `cpp/arcticdb/storage/file_backed/posix_interface.hpp` | Syscall seam, so tests can inject faults |

### On-disk layout

`fs_layout` defines the path of every key:

| Key class | Path |
|---|---|
| Atom | `<library>/<key type>/<id shard>/<hash shard>/<file>` |
| Ref | `<library>/<key type>/<id shard>/<file>` |

Each shard is one of 1000 directories. The id shard is `murmur3_32(symbol) % 1000` for string ids, and the
numeric id itself for numeric ones. The hash shard is `content_hash % 1000`, to match what
`s3/nfs_backed_storage.cpp` does. `SYMBOL_LIST` shards like any other atom key.

The two levels exist because NFS rate-limits creates per directory per client. One directory can only take a few
hundred creates a second, so a single writer can only go faster by writing into many directories.

Deleting a key removes the shard directories it leaves empty, walking up to but never past the key-type
directory. A shard whose removal fails is not an error, since another writer may have just put a key in it.

### File names

Names are the tokenized key, escaped in two passes:

1. Every byte outside `[A-Za-z0-9._-]` becomes `~` plus two uppercase hex digits, so the name has no `/` and
   does not begin with `.`.
2. Every `*`, the token separator, becomes `%2A`. Layer 1 can never emit `%`, so a single pass over the name
   splits it back into tokens.

The leading byte of every name is the key descriptor's identifier, which is itself `*`, so every name begins
with `%2A`. `key_from_file_name` reverses the two passes and hands the result to
`entity::variant_key_from_bytes`. Names beginning with anything else are not keys and are skipped by iteration.

`util::safe_encode` does something similar and is not used here: it leaves `~` unescaped and does not pad its
hex digits, so `a~2Fb` and `a/b` collide. `util/test/test_string_utils.cpp` pins those defects.

## Storage Factory

`create_storage()` in `cpp/arcticdb/storage/storage_factory.cpp` creates the appropriate backend based on `StorageType` (S3, AZURE, LMDB, etc.).

### URI Parsing

URI parsing is handled by Python storage adapters in `python/arcticdb/adapters/`:
- `s3_library_adapter.py` → s3://, s3s://
- `azure_library_adapter.py` → azure://
- `lmdb_library_adapter.py` → lmdb://
- `mongo_library_adapter.py` → mongodb://

## Adding a New Storage Backend

### Steps

1. **Create storage class** in `cpp/arcticdb/storage/<backend>/`
   - Inherit from `Storage` base class
   - Implement required methods

2. **Add protobuf config** in `cpp/proto/arcticc/pb2/<backend>_storage.proto`

3. **Update storage factory** in `cpp/arcticdb/storage/storage_factory.cpp`

4. **Add URI adapter** in `python/arcticdb/adapters/`

5. **Add tests** in `python/tests/` and `cpp/arcticdb/storage/<backend>/test/`

### Required Methods

New backends must implement: `do_write()`, `do_read()`, `do_remove()`, `do_key_exists()`, and `do_iterate_type()`. See `cpp/arcticdb/storage/storage.hpp` for the interface.

## Backend-Specific Considerations

### S3

- **Consistency**: S3 provides strong read-after-write consistency
- **Costs**: Consider request costs for high-frequency operations
- **Multipart**: Large objects use multipart upload (default threshold: 5MB)

### Azure

- **Throttling**: Azure may throttle high-frequency requests
- **Tiers**: Consider hot/cool/archive tiers for cost optimization

### LMDB

- **Single writer**: Only one process can write at a time
- **Memory mapping**: Large databases require significant virtual address space
- **Resize**: Cannot easily resize the database after creation

### Testing

Use fixtures in `python/arcticdb/storage_fixtures/` and `python/tests/conftest.py`. LMDB tests use `LmdbStorageFixture`, S3 tests use `S3StorageFixture` (with moto mock).
