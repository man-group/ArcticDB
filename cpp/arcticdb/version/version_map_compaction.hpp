/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include <folly/futures/Future.h>

#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/storage/store.hpp>

namespace arcticdb {

// Half-open [start, end) range of 0-based row positions (index and tombstone rows, oldest first) stored in a chunk.
struct ChunkRange {
    int64_t start;
    int64_t end;

    int64_t size() const { return end - start; }
    bool operator==(const ChunkRange&) const = default;
};

// Binary-compacted VERSION keys store their ChunkRange in start_index and end_index as NumericIndex; uncompacted
// VERSION keys store [0, 0).
inline bool is_version_chunk(const entity::AtomKey& key) {
    return key.type() == entity::KeyType::VERSION && key.end_time() > 0;
}
inline bool is_version_chunk(const entity::AtomKeyPacked& key) {
    return key.type() == entity::KeyType::VERSION && key.end_index() > 0;
}
inline ChunkRange version_chunk_range(const entity::AtomKey& key) { return {key.start_time(), key.end_time()}; }

// Partitions [0, total_rows) into chunk ranges, newest first.
// Preconditions: total_rows >= 0, base_rows > 0, top_level >= 0, total_rows % base_rows == 0.
// - Levels 0 to `top_level-1` hold 1 or 2 chunks of `base_rows * 2^level` rows, matching the bijective base-2 digits of
//   total_rows / base_rows.
// - Older rows form top chunks of base_rows * 2^top_level rows, which never merge.
// Example (base_rows=1000, top_level=3, top chunk=8000):
// - total_rows=7000 (7 pieces): [6000,7000), [4000,6000), [0,4000)                (sizes 1k, 2k, 4k)
// - total_rows=8000 (8 pieces): [7000,8000), [6000,7000), [4000,6000), [0,4000)   (sizes 1k, 1k, 2k, 4k)
// - total_rows=9000 (9 pieces): [8000,9000), [6000,8000), [4000,6000), [0,4000)   (sizes 1k, 2k, 2k, 4k)
std::vector<ChunkRange> binary_chunk_ranges(int64_t total_rows, int64_t base_rows, int64_t top_level);

// Aggregate counts only (no per-symbol lists) so memory stays bounded on libraries with millions of symbols.
struct VersionCompactionResult {
    size_t num_symbols_compacted = 0;
    size_t num_symbols_not_compacted = 0;
    size_t num_symbols_failed = 0;
    size_t num_keys_deleted = 0;
    size_t num_keys_failed_to_delete = 0;

    VersionCompactionResult& operator+=(const VersionCompactionResult& other);
};

// Stateless binary-level version chain compactor operating directly on Store with no VersionMap caching.
class VersionMapCompactor {
  public:
    explicit VersionMapCompactor(
            std::shared_ptr<Store> store, std::optional<size_t> batch_size = std::nullopt,
            std::optional<size_t> max_version_blocks = std::nullopt
    );

    static size_t default_batch_size();

    // Compacts the given symbols, or streams all VERSION_REF keys in the store when stream_ids is nullopt.
    VersionCompactionResult run(const std::optional<std::vector<StreamId>>& stream_ids = std::nullopt);

    // Returns true if the symbol has at least max_version_blocks uncompacted VERSION pointers below head.
    // Walks only uncompacted keys, stopping at the first chunk or once the threshold is reached.
    // Not called by run() or compact_symbol(), which check the threshold inline while reading; intended only for
    // standalone checks.
    bool is_compaction_needed(const StreamId& stream_id) const;

    // Compacts a single symbol on the calling thread (chunk writes run in parallel).
    // Propagates storage read/write errors; delete cleanup errors are recorded in num_keys_failed_to_delete.
    VersionCompactionResult compact_symbol(const StreamId& stream_id);

    // Compacts a single symbol asynchronously without blocking any pool thread.
    // Converts per-symbol errors into num_symbols_failed = 1 so callers can fold results directly.
    folly::Future<VersionCompactionResult> compact_symbol_async(const StreamId& stream_id);

  private:
    std::shared_ptr<Store> store_;
    size_t batch_size_;
    size_t max_version_blocks_;

    VersionCompactionResult process_batch(std::vector<StreamId>&& stream_ids);
    VersionCompactionResult run_with_stream_ids(const std::vector<StreamId>& stream_ids);
    VersionCompactionResult run_streaming();
};

} // namespace arcticdb
