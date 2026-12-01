# Branch work log: gslavov/bucketize-file-storage

## 2026-11-30: implement sharding and file-name encoding

Implements `sharding-and-file-names.md`.

- New `cpp/arcticdb/storage/fs_layout.{hpp,cpp}` holds the shard math and the two-layer encoder, so the file
  backend and any future backend share one definition. `nfs_backed_storage.cpp` is untouched as the plan
  requires.
- Sharding is one level for ref keys and two for atom keys, 1000 shards per level, `murmur3_32` for string ids
  and the id used directly for numeric ones. `SYMBOL_LIST` shards like any other atom key.
- File names escape everything outside `[A-Za-z0-9._-]` as `~` plus two uppercase hex digits, then every `*` as
  `%2A`. `%` is a safe second marker because layer 1 can never emit it.
- `Directory::reopen()` now recreates a missing shard level, `create_directories` walks up to the storage root
  creating each missing level, and both `do_remove` overloads remove the shard directories a delete emptied,
  stopping at the key-type directory.
- `PosixInterface` gained `rmdir`, `FaultyPosix` gained `SyscallId::RMDIR` and `SyscallId::OPENAT` so the
  shard-vanishing case can be injected.
- `do_unsupported_symbol_chars` now returns only `GLOBALLY_UNSUPPORTED_CHARS`, and
  `ForwardSlashAllowedInSymbol` is unskipped.
- `util::safe_encode` is unchanged; its four observable defects are pinned by skipping tests in
  `test_string_utils.cpp`.

Notes for review:

- Five hex-digit alignment: the plan named five xfail tests including `SafeDecodeHighBytesIsDefined`. That test
  passes on this platform (`char` is signed here), so it is left as a live test rather than skipped — it fails
  wherever `char` is unsigned, which is the defect it pins.
- `KeysDoNotCollide` moved its segments out of a function-local `static`. Freeing a segment logs through the
  logger singleton, which is destroyed before function-local statics are, so the process crashed on exit once
  the new translation unit changed the destruction order. The test passed; only the exit segfaulted.

Results: full `test_unit_arcticdb` run, 2084 tests, 2076 passed, 8 skipped, exit 0. `make lint` clean.
