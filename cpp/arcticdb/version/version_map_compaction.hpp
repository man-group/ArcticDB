/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <optional>
#include <vector>

#include <arcticdb/entity/data_error.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/version/version_map.hpp>

#include <folly/futures/Future.h>

namespace arcticdb {

// Only counts are kept, not the ids or keys themselves. On a library with
// millions of symbols, accumulating per-symbol detail would defeat the
// batching and can OOM. Failed symbols are logged as they fail.
struct VersionCompactionResult {
    size_t num_symbols_compacted = 0;
    size_t num_symbols_not_compacted = 0;
    size_t num_symbols_failed = 0;
    size_t num_keys_deleted = 0;
    size_t num_keys_failed_to_delete = 0;

    VersionCompactionResult& operator+=(const VersionCompactionResult& other);
};

// Per-symbol output of compact_version_chain. keys_to_delete is consumed by
// remove_keys and never accumulated into the aggregate result.
struct SymbolCompactionResult {
    VersionCompactionResult result;
    std::vector<VariantKey> keys_to_delete;
};

class VersionMapCompactor {
  public:
    explicit VersionMapCompactor(
            const std::shared_ptr<Store>& store, std::optional<size_t> batch_size = std::nullopt,
            std::optional<size_t> max_version_blocks = std::nullopt
    );

    VersionCompactionResult run(const std::optional<std::vector<StreamId>>& stream_ids = std::nullopt);

    bool is_compaction_needed(const StreamId& stream_id) const;

  private:
    std::shared_ptr<Store> store_;
    size_t batch_size_{0};
    size_t max_version_blocks_{0};

    bool requires_compaction(const std::shared_ptr<VersionMapEntry>& entry) const;

    folly::Future<VersionCompactionResult> compact_symbol(const StreamId& stream_id);

    VersionCompactionResult process_batch(std::vector<StreamId>&& stream_ids);

    VersionCompactionResult run_with_stream_ids(const std::vector<StreamId>& stream_ids);

    VersionCompactionResult run_streaming();

    SymbolCompactionResult compact_version_chain(
            const std::shared_ptr<Store>& store, const StreamId& stream_id, std::shared_ptr<VersionMapEntry> entry
    );
};

} // namespace arcticdb
