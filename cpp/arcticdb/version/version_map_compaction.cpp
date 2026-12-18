/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_map_compaction.hpp>
#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/version/symbol_list.hpp>
#include <arcticdb/version/version_tasks.hpp>

#include <folly/executors/InlineExecutor.h>
#include <folly/synchronization/NativeSemaphore.h>

namespace arcticdb {

VersionMapCompactor::VersionMapCompactor(
        const std::shared_ptr<Store>& store, std::optional<size_t> batch_size, std::optional<size_t> max_version_blocks
) :
    store_(store) {
    batch_size_ = batch_size.value_or(async::get_default_cpu_count() * 2);
    max_version_blocks_ = max_version_blocks.value_or(5);
}

VersionCompactionResult& VersionCompactionResult::operator+=(const VersionCompactionResult& other) {
    num_symbols_compacted += other.num_symbols_compacted;
    num_symbols_not_compacted += other.num_symbols_not_compacted;
    num_symbols_failed += other.num_symbols_failed;
    num_keys_deleted += other.num_keys_deleted;
    num_keys_failed_to_delete += other.num_keys_failed_to_delete;
    return *this;
}

bool VersionMapCompactor::requires_compaction(const std::shared_ptr<VersionMapEntry>& entry) const {
    if (entry->empty()) {
        log::version().warn("Entry is empty in compact");
        return false;
    }

    if (entry->keys_.size() < 3) {
        ARCTICDB_DEBUG(log::version(), "Not compacting as number of keys {} is less than 3", entry->keys_.size());
        return false;
    }

    size_t num_blocks = std::count_if(entry->keys_.cbegin(), entry->keys_.cend(), [](const AtomKeyPacked& key) {
        return key.type() == KeyType::VERSION;
    });

    if (num_blocks < max_version_blocks_) {
        ARCTICDB_DEBUG(
                log::version(),
                "Not compacting {} as number of blocks {} is less than the permitted {}",
                entry->stream_id_,
                num_blocks,
                max_version_blocks_
        );
        return false;
    }

    return true;
}

bool VersionMapCompactor::is_compaction_needed(const StreamId& stream_id) const {
    std::shared_ptr<VersionMap> version_map = std::make_shared<VersionMap>();

    const LoadStrategy load_strategy{LoadType::ALL, LoadObjective::INCLUDE_DELETED};
    const auto entry = version_map->check_reload(store_, stream_id, load_strategy, __FUNCTION__);
    return requires_compaction(entry);
}

folly::Future<VersionCompactionResult> VersionMapCompactor::compact_symbol(const StreamId& stream_id) {
    // Use a throwaway VersionMap per symbol rather than one shared across
    // all symbols. VersionMap caches every loaded (deleted-inclusive)
    // entry and never evicts, so a shared instance grows without bound and
    // can OOM on large libraries. A per-task map is destroyed when this
    // symbol's future chain completes, bounding resident memory to the
    // batch window. There is no cross-symbol cache reuse, so nothing is
    // lost.
    log::version().debug("Loading version chain for symbol {} to check for compaction", stream_id);
    auto version_map = std::make_shared<VersionMap>();
    return async::submit_io_task(
                   CheckReloadTask{
                           store_, version_map, stream_id, LoadStrategy{LoadType::ALL, LoadObjective::INCLUDE_DELETED}
                   }
    )
            .thenValueInline([this, stream_id](auto&& entry) {
                return compact_version_chain(store_, stream_id, std::move(entry));
            })
            .thenValue([this, stream_id](SymbolCompactionResult&& outcome) {
                auto num_keys = outcome.keys_to_delete.size();
                auto result = std::move(outcome.result);
                return store_->remove_keys(std::move(outcome.keys_to_delete))
                        .thenTry([stream_id, result = std::move(result), num_keys](auto&& remove_result) mutable {
                            if (remove_result.hasException()) {
                                log::version().warn(
                                        "Failed removing old version keys for symbol {}: {}",
                                        stream_id,
                                        remove_result.exception().what()
                                );
                                result.num_keys_failed_to_delete += num_keys;
                            } else {
                                result.num_keys_deleted += num_keys;
                            }
                            return std::move(result);
                        });
            })
            .thenTry([stream_id](folly::Try<VersionCompactionResult>&& t) {
                // Turn a failed chain into a num_symbols_failed count here, where the
                // id is at hand for logging, so callers never see an exceptional
                // future and need no bookkeeping to attribute failures
                if (t.hasValue()) {
                    return std::move(t.value());
                }
                log::version().error(
                        "Failed to compact version map for stream {}, error: {}", stream_id, t.exception().what()
                );
                VersionCompactionResult failed;
                failed.num_symbols_failed = 1;
                return failed;
            });
}

VersionCompactionResult VersionMapCompactor::process_batch(std::vector<StreamId>&& stream_ids) {
    auto futures = folly::window(
            std::move(stream_ids), [this](const StreamId& stream_id) { return compact_symbol(stream_id); }, batch_size_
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
        // compact_symbol converts failures into counts itself, so its future is
        // never exceptional and the fold below can use value() directly
        auto fut = compact_symbol(stream_id).ensure([semaphore] { semaphore->post(); });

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

SymbolCompactionResult VersionMapCompactor::compact_version_chain(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, std::shared_ptr<VersionMapEntry> entry
) {
    if (!requires_compaction(entry)) {
        log::version().debug("Skipping compaction of version chain for stream {}", stream_id);
        return {VersionCompactionResult{.num_symbols_not_compacted = 1}, {}};
    }

    log::version().info("Compacting version map for stream {}", stream_id);

    util::check(entry->head_.value().type() == KeyType::VERSION, "Type of head must be version");

    // Find penultimate version key - it will be the first version key in
    // entry->keys_ The latest version is entry->head_
    auto parent = std::find_if(std::begin(entry->keys_), std::end(entry->keys_), [](const auto& k) {
        return k.type() == KeyType::VERSION;
    });

    // sanity check - this should never happen because requires_compaction checks
    // that there are at least 2 version keys, but we want to be sure before we
    // dereference the iterator
    util::check(
            parent != std::end(entry->keys_),
            "There should be at least 2 version keys in the version chain for compaction to be needed"
    );

    // Copy version keys to be removed
    std::vector<VariantKey> version_keys_compacted;
    for (auto key = parent + 1; key != std::end(entry->keys_); ++key) {
        if (key->type() == KeyType::VERSION) {
            version_keys_compacted.emplace_back(key->to_atom_key(stream_id));
        }
    }

    // Copy index keys to be compacted
    std::vector<AtomKeyPacked> index_keys_compacted;
    std::copy_if(parent + 1, std::end(entry->keys_), std::back_inserter(index_keys_compacted), [](const auto& k) {
        return is_index_or_tombstone(k.type());
    });

    IndexAggregator<RowCountIndex> version_agg(stream_id, [&store, &parent, &stream_id](auto&& segment) {
        return store->update_sync(parent->to_atom_key(stream_id), std::forward<decltype(segment)>(segment));
    });

    for (const auto& key : index_keys_compacted) {
        version_agg.add_key(key.to_atom_key(stream_id));
    }

    try {
        version_agg.finalize();
    } catch (const std::exception& e) {
        log::version().warn("Error compacting version map for stream {}: {}", stream_id, e.what());
        return {VersionCompactionResult{.num_symbols_failed = 1}, {}};
    }

    log::version().info(
            "Compaction of version map for stream {} completed successfully, removing old version keys", stream_id
    );

    return {VersionCompactionResult{.num_symbols_compacted = 1}, std::move(version_keys_compacted)};
}

} // namespace arcticdb
