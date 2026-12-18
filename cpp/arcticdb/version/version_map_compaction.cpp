/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_map_compaction.hpp>

#include <algorithm>
#include <ranges>
#include <unordered_set>
#include <utility>

#include <folly/executors/InlineExecutor.h>
#include <folly/synchronization/NativeSemaphore.h>

#include <arcticdb/async/base_task.hpp>
#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/stream/index_aggregator.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/version/version_map_entry.hpp>
#include <arcticdb/version/version_utils.hpp>

namespace arcticdb {

using namespace arcticdb::entity;
using namespace arcticdb::stream;

namespace {

struct CompactionPlan {
    AtomKey parent;
    SegmentInMemory parent_segment;
    std::vector<std::pair<AtomKey, SegmentInMemory>> chunks;
    std::vector<VariantKey> to_delete;
};

// Reads only uncompacted keys and compacted chunks that require merging, then builds the CompactionPlan.
// Returns std::nullopt if the symbol does not require compaction.
// - Head is never modified so concurrent writers are unaffected.
// - `parent` (the second VERSION key) is rewritten in place with the 1 to base_rows newest rows from the uncompacted
//   pool; older multiples of base_rows are packed into chunks.
// - Only compacted chunks that are read are the ones that will require reslicing.
// - New chunks inherit parent's creation_ts so creation_ts stays non-increasing down the chain.
//
// Example (base_rows=1000, top_level=2 -> top chunk=4000; 1300 uncompacted rows above 4000 chunked rows):
//   Before: VERSION_REF -> head -> parent -> K1 -> K2 -> [3000,4000) -> [2000,3000) -> [0,2000)
//                                  |<-- 1300 rows -->|
//   Plan:   parent keeps newest 300 rows; 1000 rows move into chunks (target_chunked_rows = 5000).
//           target_ranges(5000) = [4000,5000), [2000,4000), [0,2000).
//           Walk chunks: [3000,4000) and [2000,3000) merge; [0,2000) matches target -> stop and keep it as is.
//   After:  VERSION_REF -> head -> parent (300) -> [4000,5000) -> [2000,4000) -> [0,2000) (untouched)
std::optional<CompactionPlan> prepare_compaction(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, size_t max_version_blocks
) {
    // 1. Read VERSION_REF to locate head (the newest VERSION key, never modified by compaction).
    VersionMapEntry ref_entry(stream_id);
    read_symbol_ref(store, stream_id, ref_entry);
    if (ref_entry.empty())
        return std::nullopt;

    // 2. Read head to find parent (the second VERSION key, rewritten in place by compaction).
    VersionMapEntry head_entry(stream_id);
    LoadProgress load_progress;
    auto cursor = read_version_segment(store, *ref_entry.head_, head_entry, load_progress);
    if (!cursor || is_version_chunk(*cursor))
        return std::nullopt;
    const AtomKey parent = *cursor;

    // 3. Walk parent and all uncompacted keys below it, stopping at the first existing chunk (or end of chain).
    VersionMapEntry rows_entry(stream_id);
    auto& rows = rows_entry.keys_;
    auto read_rows = [&](const AtomKey& key) {
        auto next = read_version_segment(store, key, rows_entry, load_progress);
        // Drop the trailing VERSION pointer so `rows` holds only index and tombstone rows.
        if (next)
            rows.pop_back();
        return next;
    };

    std::vector<VariantKey> to_delete;
    auto read_and_mark_for_deletion = [&](const AtomKey& key) {
        to_delete.emplace_back(key);
        return read_rows(key);
    };

    // parent is rewritten in place (not deleted); every uncompacted key below it will be deleted.
    for (cursor = read_rows(parent); cursor && !is_version_chunk(*cursor);
         cursor = read_and_mark_for_deletion(*cursor)) {
    }

    const size_t num_uncompacted_keys = 1 + to_delete.size();
    if (num_uncompacted_keys < max_version_blocks) {
        ARCTICDB_DEBUG(
                log::version(),
                "Not compacting {} as number of uncompacted keys {} is less than the permitted {}",
                stream_id,
                num_uncompacted_keys,
                max_version_blocks
        );
        return std::nullopt;
    }

    // 4. Plan the target chunk layout.
    const auto uncompacted_rows = static_cast<int64_t>(rows.size());
    const int64_t base_rows = ConfigsMap::instance()->get_int("VersionMap.ChunkMinimalRows", 1000);
    if (cursor) {
        const int64_t existing_base_rows = version_chunk_range(*cursor).size();
        if (base_rows != existing_base_rows) {
            log::version().warn(
                    "Binary compaction of {} found existing chunk minimal size {} differing from "
                    "VersionMap.ChunkMinimalRows={}; using configured size will likely rewrite entire version chain. "
                    "This requires that no concurrent compactions run at the same time.",
                    stream_id,
                    existing_base_rows,
                    base_rows
            );
        }
    }
    util::check(base_rows > 0, "Invalid configuration of VersionMap.ChunkMinimalRows {}", base_rows);

    // cursor's end_index is the cumulative row count of all existing chunks, so total_rows is all rows below head.
    const int64_t existing_chunked_rows = cursor ? version_chunk_range(*cursor).end : 0;
    const int64_t total_rows = uncompacted_rows + existing_chunked_rows;
    const int64_t total_pieces = total_rows == 0 ? 0 : (total_rows - 1) / base_rows;
    const int64_t target_chunked_rows = total_pieces * base_rows;
    const int64_t parent_rows = total_rows - target_chunked_rows;

    const int64_t top_level = ConfigsMap::instance()->get_int("VersionMap.ChunkExponentialLevels", 10);
    util::check(top_level >= 0, "Invalid configuration of VersionMap.ChunkExponentialLevels {}", top_level);
    const auto target_ranges = binary_chunk_ranges(target_chunked_rows, base_rows, top_level);

    // 5. Walk existing chunks newest-first until one matches target_ranges; that chunk and all older ones are kept as
    // is.
    auto target_it = target_ranges.begin();
    auto matches_target = [&](const AtomKey& key) {
        const auto existing = version_chunk_range(key);
        while (target_it != target_ranges.end() && target_it->end > existing.end)
            ++target_it;
        return target_it != target_ranges.end() && *target_it == existing;
    };
    for (; cursor && !matches_target(*cursor); cursor = read_and_mark_for_deletion(*cursor)) {
    }
    const auto first_kept_it = cursor ? target_it : target_ranges.end();

    const int64_t kept_rows = cursor ? version_chunk_range(*cursor).end : 0;
    util::check(
            static_cast<int64_t>(rows.size()) == total_rows - kept_rows,
            "Binary compaction of {} read {} rows, expected {}",
            stream_id,
            rows.size(),
            total_rows - kept_rows
    );

    // 6. Build new chunk segments (oldest to newest so each links to the next older chunk) and the rewritten parent.
    auto build_segment = [&](size_t row_begin, size_t row_end, const std::optional<AtomKey>& next_key) {
        std::optional<SegmentInMemory> built;
        IndexAggregator<RowCountIndex> agg(stream_id, [&](SegmentInMemory&& segment) {
            built.emplace(std::move(segment));
        });
        for (size_t i = row_begin; i < row_end; ++i)
            agg.add_key(rows[i].to_atom_key(stream_id));
        if (next_key)
            agg.add_key(*next_key);
        agg.commit();
        util::check(built.has_value(), "Binary compaction of {} built empty version segment", stream_id);
        return std::move(*built);
    };

    std::vector<std::pair<AtomKey, SegmentInMemory>> chunks;
    chunks.reserve(static_cast<size_t>(first_kept_it - target_ranges.begin()));
    auto link_target = cursor;
    for (const auto& range : std::ranges::subrange(target_ranges.begin(), first_kept_it) | std::views::reverse) {
        // `rows` is ordered newest-first, so 0-based row number r sits at index total_rows - 1 - r.
        const auto row_begin = static_cast<size_t>(total_rows - range.end);
        const auto row_end = static_cast<size_t>(total_rows - range.start);
        auto chunk =
                atom_key_builder()
                        .version_id(rows[row_begin].version_id()) // rows[row_begin] might be a tombstone so chunks'
                                                                  // version_ids may not be monotonic. This is not new.
                        .creation_ts(parent.creation_ts())
                        .content_hash(0)
                        .start_index(NumericIndex{range.start})
                        .end_index(NumericIndex{range.end})
                        .build(stream_id, KeyType::VERSION);
        auto segment = build_segment(row_begin, row_end, link_target);
        link_target = chunk;
        chunks.emplace_back(std::move(chunk), std::move(segment));
    }

    auto parent_segment = build_segment(0, static_cast<size_t>(parent_rows), link_target);
    for (const auto& [chunk_key, _] : chunks) {
        util::check(
                std::ranges::find(to_delete, VariantKey{chunk_key}) == to_delete.end(),
                "Binary compaction of {} scheduled chunk key {} for both write and delete",
                stream_id,
                chunk_key
        );
    }
    return CompactionPlan{parent, std::move(parent_segment), std::move(chunks), std::move(to_delete)};
}

// Crash-safe async write order:
// 1. commit all new chunks in parallel
// 2. rewrite `parent` to link to them
// 3. delete keys marked for deletion
// A crash at any point leaves at worst orphaned keys, never a broken chain.
folly::Future<VersionCompactionResult> apply_compaction_async(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, CompactionPlan&& plan
) {
    std::vector<folly::Future<VariantKey>> chunk_writes;
    chunk_writes.reserve(plan.chunks.size());
    for (auto& [key, segment] : plan.chunks) {
        chunk_writes.emplace_back(store->update(key, std::move(segment), storage::UpdateOpts{.upsert_ = true}));
    }
    // TODO(PR #3668): reuse collect_all_then_rethrow once it is moved to a shared header.
    return folly::collectAll(std::move(chunk_writes))
            .via(&folly::InlineExecutor::instance())
            .thenValue([store, parent = std::move(plan.parent), parent_segment = std::move(plan.parent_segment)](
                               std::vector<folly::Try<VariantKey>>&& results
                       ) mutable {
                for (auto& result : results)
                    result.throwUnlessValue();
                return store->update(parent, std::move(parent_segment), storage::UpdateOpts{});
            })
            .thenValue([store, stream_id, to_delete = std::move(plan.to_delete)](VariantKey&&) mutable {
                const size_t num_keys = to_delete.size();
                return store->remove_keys(std::move(to_delete))
                        .thenTry([stream_id, num_keys](folly::Try<folly::Unit>&& remove_result) {
                            VersionCompactionResult res{.num_symbols_compacted = 1};
                            if (remove_result.hasException()) {
                                log::version().warn(
                                        "Failed removing old version keys for symbol {}: {}",
                                        stream_id,
                                        remove_result.exception().what()
                                );
                                res.num_keys_failed_to_delete = num_keys;
                            } else {
                                res.num_keys_deleted = num_keys;
                            }
                            return res;
                        });
            });
}

struct PrepareCompactionTask : async::BaseTask {
    std::shared_ptr<Store> store_;
    StreamId stream_id_;
    size_t max_version_blocks_;

    std::optional<CompactionPlan> operator()() const {
        return prepare_compaction(store_, stream_id_, max_version_blocks_);
    }
};

} // namespace

std::vector<ChunkRange> binary_chunk_ranges(int64_t total_rows, int64_t base_rows, int64_t top_level) {
    util::check(
            total_rows >= 0 && base_rows > 0 && top_level >= 0 && total_rows % base_rows == 0,
            "Invalid binary_chunk_ranges arguments: total_rows={}, base_rows={}, top_level={}",
            total_rows,
            base_rows,
            top_level
    );
    std::vector<ChunkRange> ranges;
    int64_t end = total_rows;
    auto emit = [&](int64_t count, int64_t level) {
        if (count <= 0)
            return;
        const int64_t chunk_rows = base_rows << level;
        for (; count > 0; --count) {
            ranges.push_back({end - chunk_rows, end});
            end -= chunk_rows;
        }
    };
    int64_t pieces = total_rows / base_rows;
    for (int64_t level = 0; pieces > 0 && level < top_level; ++level) {
        const int64_t digit = 2 - pieces % 2;
        emit(digit, level);
        pieces = (pieces - digit) / 2;
    }
    emit(pieces, top_level);
    return ranges;
}

VersionCompactionResult& VersionCompactionResult::operator+=(const VersionCompactionResult& other) {
    num_symbols_compacted += other.num_symbols_compacted;
    num_symbols_not_compacted += other.num_symbols_not_compacted;
    num_symbols_failed += other.num_symbols_failed;
    num_keys_deleted += other.num_keys_deleted;
    num_keys_failed_to_delete += other.num_keys_failed_to_delete;
    return *this;
}

size_t VersionMapCompactor::default_batch_size() { return async::get_default_cpu_count() * 2; }

VersionMapCompactor::VersionMapCompactor(
        std::shared_ptr<Store> store, std::optional<size_t> batch_size, std::optional<size_t> max_version_blocks
) :
    store_(std::move(store)),
    batch_size_(batch_size.value_or(default_batch_size())),
    max_version_blocks_(max_version_blocks.value_or(
            static_cast<size_t>(std::max<int64_t>(0, ConfigsMap::instance()->get_int("VersionMap.MaxVersionBlocks", 5)))
    )) {
    util::check(batch_size_ > 0, "VersionMapCompactor batch_size must be positive");
    util::check(
            batch_size_ <= folly::NativeSemaphore::value_max_v,
            "VersionMapCompactor batch_size {} exceeds semaphore maximum {}",
            batch_size_,
            folly::NativeSemaphore::value_max_v
    );
}

bool VersionMapCompactor::is_compaction_needed(const StreamId& stream_id) const {
    VersionMapEntry ref_entry(stream_id);
    read_symbol_ref(store_, stream_id, ref_entry);
    if (ref_entry.empty())
        return false;

    size_t uncompacted_pointers = 0;
    for (auto cursor = ref_entry.head_; cursor;) {
        VersionMapEntry key_entry(stream_id);
        LoadProgress load_progress;
        cursor = read_version_segment(store_, *cursor, key_entry, load_progress);
        if (!cursor || is_version_chunk(*cursor))
            return false;
        if (++uncompacted_pointers >= max_version_blocks_)
            return true;
    }
    return false;
}

VersionCompactionResult VersionMapCompactor::compact_symbol(const StreamId& stream_id) {
    auto plan = prepare_compaction(store_, stream_id, max_version_blocks_);
    if (!plan)
        return VersionCompactionResult{.num_symbols_not_compacted = 1};
    return apply_compaction_async(store_, stream_id, std::move(*plan)).get();
}

folly::Future<VersionCompactionResult> VersionMapCompactor::compact_symbol_async(const StreamId& stream_id) {
    auto store = store_;
    return async::submit_io_task(PrepareCompactionTask{{}, store, stream_id, max_version_blocks_})
            .thenValueInline([store, stream_id](std::optional<CompactionPlan>&& plan) {
                if (!plan)
                    return folly::makeFuture(VersionCompactionResult{.num_symbols_not_compacted = 1});
                return apply_compaction_async(store, stream_id, std::move(*plan));
            })
            .thenTry([stream_id](folly::Try<VersionCompactionResult>&& t) {
                if (t.hasValue())
                    return std::move(t.value());
                log::version().error(
                        "Failed to compact version map for stream {}, error: {}", stream_id, t.exception().what()
                );
                return VersionCompactionResult{.num_symbols_failed = 1};
            });
}

VersionCompactionResult VersionMapCompactor::process_batch(std::vector<StreamId>&& stream_ids) {
    auto futures = folly::window(
            std::move(stream_ids),
            [this](const StreamId& stream_id) { return compact_symbol_async(stream_id); },
            batch_size_
    );

    auto results = folly::collectAll(futures).get();

    VersionCompactionResult batch_result;
    for (auto& try_result : results) {
        batch_result += try_result.value();
    }

    return batch_result;
}

VersionCompactionResult VersionMapCompactor::run_with_stream_ids(const std::vector<StreamId>& stream_ids) {
    std::vector<StreamId> stream_ids_to_compact;
    std::vector<StreamId> duplicate_stream_ids;

    std::unordered_set<StreamId> seen;
    for (const auto& stream_id : stream_ids) {
        if (seen.insert(stream_id).second) {
            stream_ids_to_compact.push_back(stream_id);
        } else {
            duplicate_stream_ids.push_back(stream_id);
        }
    }

    if (!duplicate_stream_ids.empty()) {
        log::version().warn(
                "The following stream ids were duplicated in the input and will be compacted only once: {}",
                fmt::join(duplicate_stream_ids, ", ")
        );
    }

    log::version().debug("Checking {} streams for compaction", stream_ids_to_compact.size());

    auto total_result = process_batch(std::move(stream_ids_to_compact));
    total_result.num_symbols_not_compacted += duplicate_stream_ids.size();
    return total_result;
}

VersionCompactionResult VersionMapCompactor::run_streaming() {
    // Backpressure via semaphore, as in finalize_staged_data: the iterate_type
    // callback takes a permit before submitting a symbol and each symbol's
    // completion releases it, so at most batch_size_ symbols are in flight,
    // the full stream id listing is never materialized, and the next symbol is
    // submitted as soon as any slot frees rather than at a batch boundary.
    auto semaphore = std::make_shared<folly::NativeSemaphore>(batch_size_);
    auto acc = folly::makeFuture(VersionCompactionResult{});
    size_t num_streams = 0;

    // We want to compact symbols that might have been deleted
    // so we can not rely on the symbol list
    store_->iterate_type(KeyType::VERSION_REF, [&](const auto& key) {
        auto stream_id = variant_key_id(key);
        semaphore->wait();
        ++num_streams;
        // compact_symbol_async converts failures into counts itself, so its future is
        // never exceptional and the fold below can use value() directly
        auto fut = compact_symbol_async(stream_id).ensure([semaphore] { semaphore->post(); });

        // The variadic collectAll returns a SemiFuture, which has no then*
        // methods until an executor is attached; the fold is a trivial += so run
        // it inline on the completing thread rather than hopping executors
        acc = folly::collectAll(std::move(acc), std::move(fut))
                      .via(&folly::InlineExecutor::instance())
                      .thenValue([](auto&& results) {
                          auto total = std::move(std::get<0>(results).value());
                          total += std::get<1>(results).value();
                          return total;
                      });
    });

    auto total_result = std::move(acc).get();

    log::version().debug("Checked {} streams for compaction", num_streams);

    return total_result;
}

VersionCompactionResult VersionMapCompactor::run(const std::optional<std::vector<StreamId>>& stream_ids) {
    auto total_result = stream_ids.has_value() ? run_with_stream_ids(stream_ids.value()) : run_streaming();

    log::version().debug(
            "Compaction completed, compacted {} symbols, {} symbols not compacted, {} symbols failed",
            total_result.num_symbols_compacted,
            total_result.num_symbols_not_compacted,
            total_result.num_symbols_failed
    );

    return total_result;
}

} // namespace arcticdb
