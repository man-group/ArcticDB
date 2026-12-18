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
    std::vector<VariantKey> replaced;
};

// Reads only uncompacted keys and merged chunks, then builds the segments to write for a single symbol.
// Returns std::nullopt if the symbol does not require compaction.
// - Head is never modified so concurrent writers are unaffected.
// - `parent` (the second VERSION key) is rewritten in place with the 1 to base_rows newest rows from the uncompacted
//   pool; older multiples of base_rows are packed into chunks.
// - Existing chunks are read newest-first until one matches a target range; that chunk and all older ones stay
//   untouched.
// - New chunks inherit parent's creation_ts so creation_ts stays non-increasing down the chain.
std::optional<CompactionPlan> prepare_compaction(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, size_t max_version_blocks
) {
    VersionMapEntry ref_entry(stream_id);
    read_symbol_ref(store, stream_id, ref_entry);
    if (ref_entry.empty())
        return std::nullopt;

    VersionMapEntry head_entry(stream_id);
    LoadProgress load_progress;
    auto cursor = read_segment_with_keys(store->read_sync(*ref_entry.head_).second, head_entry, load_progress);
    if (!cursor || is_version_chunk(*cursor))
        return std::nullopt;
    const AtomKey parent = *cursor;

    VersionMapEntry rows_entry(stream_id);
    auto& rows = rows_entry.keys_;
    auto read_rows = [&](const AtomKey& key) {
        auto next = read_segment_with_keys(store->read_sync(key).second, rows_entry, load_progress);
        // Drop the trailing VERSION pointer so `rows` holds only index and tombstone rows.
        if (next)
            rows.pop_back();
        return next;
    };

    std::vector<VariantKey> replaced;
    for (cursor = read_rows(parent); cursor && !is_version_chunk(*cursor); cursor = read_rows(*cursor))
        replaced.emplace_back(*cursor);

    const size_t num_blocks = 1 + replaced.size();
    if (num_blocks < max_version_blocks) {
        ARCTICDB_DEBUG(
                log::version(),
                "Not compacting {} as number of blocks {} is less than the permitted {}",
                stream_id,
                num_blocks,
                max_version_blocks
        );
        return std::nullopt;
    }

    const auto pool_rows = static_cast<int64_t>(rows.size());
    const int64_t base_rows = cursor ? version_chunk_range(*cursor).size()
                                     : ConfigsMap::instance()->get_int("VersionMap.ChunkRows", 1000);
    util::check(base_rows > 0, "Binary compaction of {} found chunk size {}", stream_id, base_rows);

    const int64_t pieces = pool_rows == 0 ? 0 : (pool_rows - 1) / base_rows;
    const int64_t parent_rows = pool_rows - pieces * base_rows;
    const int64_t existing_chunked_rows = cursor ? version_chunk_range(*cursor).end : 0;
    const int64_t target_chunked_rows = existing_chunked_rows + pieces * base_rows;

    // WARNING: All concurrent compactors of a library must use the same VersionMap.ChunkLevels.
    // - With equal values, chunks only merge as rows grow, so a compaction seeing more rows keeps a subset of the
    //   chunks an earlier one keeps; neither deletes a chunk the other links to.
    // - With different values, a later compaction with a smaller value can keep a chunk that an earlier compaction
    //   with a larger value merges and deletes, leaving a dangling pointer in the chain.
    const int64_t top_level = ConfigsMap::instance()->get_int("VersionMap.ChunkLevels", 10);
    util::check(top_level >= 0, "Binary compaction of {} found negative ChunkLevels {}", stream_id, top_level);
    const auto target_ranges = binary_chunk_ranges(target_chunked_rows, base_rows, top_level);

    auto first_kept_it = target_ranges.end();
    for (; cursor; cursor = read_rows(*cursor)) {
        first_kept_it = std::ranges::find(target_ranges, version_chunk_range(*cursor));
        if (first_kept_it != target_ranges.end())
            break;
        replaced.emplace_back(*cursor);
    }

    const int64_t kept_rows = cursor ? version_chunk_range(*cursor).end : 0;
    const int64_t total_rows = parent_rows + target_chunked_rows;
    util::check(
            static_cast<int64_t>(rows.size()) == total_rows - kept_rows,
            "Binary compaction of {} read {} rows, expected {}",
            stream_id,
            rows.size(),
            total_rows - kept_rows
    );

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
        auto chunk = atom_key_builder()
                             .version_id(rows[row_begin].version_id())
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
    return CompactionPlan{parent, std::move(parent_segment), std::move(chunks), std::move(replaced)};
}

// Crash-safe async write order: commit all new chunks in parallel before rewriting `parent` to link to them, then
// delete replaced keys. A crash at any point leaves at worst orphaned keys, never a broken chain.
folly::Future<VersionCompactionResult> apply_compaction_async(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, CompactionPlan&& plan
) {
    auto write_parent_and_delete = [store,
                                    stream_id,
                                    parent = std::move(plan.parent),
                                    parent_segment = std::move(plan.parent_segment),
                                    replaced = std::move(plan.replaced)]() mutable {
        return store->update(parent, std::move(parent_segment), storage::UpdateOpts{})
                .thenValue([store, stream_id, replaced = std::move(replaced)](VariantKey&&) mutable {
                    const size_t num_keys = replaced.size();
                    return store->remove_keys(std::move(replaced))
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
    };

    if (plan.chunks.empty())
        return write_parent_and_delete();

    std::vector<folly::Future<VariantKey>> chunk_writes;
    chunk_writes.reserve(plan.chunks.size());
    for (auto& [key, segment] : plan.chunks) {
        chunk_writes.emplace_back(store->update(key, std::move(segment), storage::UpdateOpts{.upsert_ = true}));
    }
    return folly::collectAll(std::move(chunk_writes))
            .via(&folly::InlineExecutor::instance())
            .thenValue([write_parent_and_delete = std::move(write_parent_and_delete
                        )](std::vector<folly::Try<VariantKey>>&& results) mutable {
                for (auto& result : results)
                    result.throwUnlessValue();
                return write_parent_and_delete();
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

VersionMapCompactor::VersionMapCompactor(
        std::shared_ptr<Store> store, std::optional<size_t> batch_size, std::optional<size_t> max_version_blocks
) :
    store_(std::move(store)),
    batch_size_(batch_size.value_or(async::get_default_cpu_count() * 2)),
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
        cursor = read_segment_with_keys(store_->read_sync(*cursor).second, key_entry, load_progress);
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
