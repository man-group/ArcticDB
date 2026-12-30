/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <future>
#include <numeric>
#include <set>
#include <thread>

#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/util/test/test_utils.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/version/version_map.hpp>
#include <arcticdb/version/version_map_compaction.hpp>

namespace arcticdb {

namespace {

AtomKey index_key_with_version(const StreamId& id, VersionId version_id) {
    return atom_key_builder()
            .version_id(version_id)
            .creation_ts(PilotedClock::nanos_since_epoch())
            .content_hash(3)
            .start_index(4)
            .end_index(5)
            .build(id, KeyType::TABLE_INDEX);
}

// Reference simulation: append one piece at a time, merging the two oldest chunks whenever a level below top_level
// reaches three.
std::vector<ChunkRange> simulate_binary_chunk_ranges(int64_t pieces, int64_t base_rows, int64_t top_level) {
    std::vector<int64_t> sizes; // In pieces, oldest first
    for (int64_t piece = 0; piece < pieces; ++piece) {
        sizes.push_back(1);
        for (int64_t size = 1; size < (int64_t{1} << top_level) && std::ranges::count(sizes, size) == 3; size *= 2) {
            auto oldest = std::ranges::find(sizes, size);
            *oldest = 2 * size;
            sizes.erase(std::next(oldest));
        }
    }
    std::vector<ChunkRange> ranges;
    int64_t start = 0;
    for (const auto size : sizes) {
        const int64_t end = start + size * base_rows;
        ranges.push_back({start, end});
        start = end;
    }
    std::ranges::reverse(ranges);
    return ranges;
}

struct ReadCountingStore : InMemoryStore {
    std::pair<VariantKey, SegmentInMemory> read_sync(const VariantKey& key, storage::ReadKeyOpts opts) override {
        ++reads_;
        return InMemoryStore::read_sync(key, opts);
    }
    size_t reads_ = 0;
};

struct ChainKey {
    AtomKey key;
    size_t rows;
};

std::vector<ChainKey> version_chain(const std::shared_ptr<Store>& store, const StreamId& id) {
    VersionMapEntry ref_entry(id);
    read_symbol_ref(store, id, ref_entry);
    std::vector<ChainKey> chain;
    for (auto key = ref_entry.head_; key;) {
        VersionMapEntry entry(id);
        LoadProgress load_progress;
        auto next = read_segment_with_keys(store->read_sync(*key).second, entry, load_progress);
        chain.push_back({*key, entry.keys_.size() - (next ? 1 : 0)});
        key = next;
    }
    return chain;
}

std::set<AtomKey> version_keys(const std::shared_ptr<Store>& store, const std::optional<StreamId>& id = std::nullopt) {
    std::set<AtomKey> keys;
    store->iterate_type(KeyType::VERSION, [&](VariantKey&& key) {
        if (!id || variant_key_id(key) == *id)
            keys.insert(to_atom(std::move(key)));
    });
    return keys;
}

// Verifies head -> parent (1..base_rows rows) -> binary_chunk_ranges chunks, with no orphaned VERSION keys.
void check_binary_layout(
        const std::shared_ptr<Store>& store, const StreamId& id, int64_t base_rows, int64_t top_level
) {
    const auto chain = version_chain(store, id);
    ASSERT_GE(chain.size(), 2);
    ASSERT_FALSE(is_version_chunk(chain[0].key));
    ASSERT_FALSE(is_version_chunk(chain[1].key));
    ASSERT_GE(static_cast<int64_t>(chain[1].rows), 1);
    ASSERT_LE(static_cast<int64_t>(chain[1].rows), base_rows);
    std::vector<ChunkRange> ranges;
    for (size_t i = 2; i < chain.size(); ++i) {
        ASSERT_TRUE(is_version_chunk(chain[i].key));
        ASSERT_LE(chain[i].key.creation_ts(), chain[i - 1].key.creation_ts());
        const auto range = version_chunk_range(chain[i].key);
        ASSERT_EQ(static_cast<int64_t>(chain[i].rows), range.size());
        ranges.push_back(range);
    }
    const int64_t chunked_rows = ranges.empty() ? 0 : ranges.front().end;
    ASSERT_EQ(ranges, binary_chunk_ranges(chunked_rows, base_rows, top_level));
    ASSERT_EQ(version_keys(store, id).size(), chain.size());
}

std::vector<VersionId> live_versions(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& id
) {
    std::vector<VersionId> versions;
    for (const auto& key : get_all_versions(store, version_map, id))
        versions.push_back(key.version_id());
    return versions;
}

// Folds all versions below head into parent (legacy full-compacted layout: head -> parent with [0, 0) range).
void fold_into_legacy_parent(const std::shared_ptr<Store>& store, const StreamId& id) {
    VersionMapEntry ref_entry(id);
    read_symbol_ref(store, id, ref_entry);
    VersionMapEntry entry(id);
    LoadProgress load_progress;
    auto next = read_segment_with_keys(store->read_sync(*ref_entry.head_).second, entry, load_progress);
    ASSERT_TRUE(next.has_value());
    const AtomKey parent = *next;
    const size_t below_head = entry.keys_.size();
    std::vector<VariantKey> removed;
    for (; next; next = read_segment_with_keys(store->read_sync(*next).second, entry, load_progress)) {
        if (*next != parent)
            removed.emplace_back(*next);
    }
    IndexAggregator<RowCountIndex> agg(id, [&](SegmentInMemory&& segment) {
        store->update(parent, std::move(segment), storage::UpdateOpts{}).get();
    });
    for (size_t i = below_head; i < entry.keys_.size(); ++i) {
        if (entry.keys_[i].type() != KeyType::VERSION)
            agg.add_key(entry.keys_[i].to_atom_key(id));
    }
    agg.commit();
    store->remove_keys(std::move(removed)).get();
}

// Delays each update so concurrent writes overlap, and records update start/end and remove events.
struct DelayedStore : InMemoryStore {
    using InMemoryStore::remove_keys;

    struct Event {
        std::string kind;
        AtomKey key;
        bool operator==(const Event&) const = default;
    };

    folly::Future<VariantKey> update(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts)
            override {
        {
            std::lock_guard lock(mutex_);
            events_.push_back({"start", to_atom(key)});
            max_in_flight_ = std::max(max_in_flight_, ++in_flight_);
        }
        return folly::futures::sleep(std::chrono::milliseconds(10))
                .via(&folly::InlineExecutor::instance())
                .thenValue([this, key, segment = std::move(segment), opts](auto&&) mutable {
                    auto written = InMemoryStore::update(key, std::move(segment), opts).get();
                    std::lock_guard lock(mutex_);
                    --in_flight_;
                    events_.push_back({"end", to_atom(key)});
                    return written;
                });
    }

    folly::Future<folly::Unit> remove_keys(std::vector<VariantKey>&& keys, storage::RemoveOpts opts) override {
        {
            std::lock_guard lock(mutex_);
            for (const auto& key : keys)
                events_.push_back({"remove", to_atom(key)});
        }
        return InMemoryStore::remove_keys(std::move(keys), opts);
    }

    size_t position(const std::string& kind, const AtomKey& key) const {
        const auto it = std::ranges::find(events_, Event{kind, key});
        util::check(it != events_.end(), "No {} event for {}", kind, key);
        return static_cast<size_t>(it - events_.begin());
    }

    std::mutex mutex_;
    std::vector<Event> events_;
    int in_flight_ = 0;
    int max_in_flight_ = 0;
};

// Returns the row count covered by chunks kept when compacting from `from` rows to `to` rows.
int64_t kept_rows(int64_t from, int64_t to, int64_t base_rows, int64_t top_level) {
    const auto new_ranges = binary_chunk_ranges(to, base_rows, top_level);
    for (const auto& range : binary_chunk_ranges(from, base_rows, top_level)) {
        if (std::ranges::find(new_ranges, range) != new_ranges.end())
            return range.end;
    }
    return 0;
}

// Fires a one-shot hook before the read_at_-th read or before the first update. Uses S3 semantics: updates upsert
// missing keys, and deletes ignore missing keys.
struct InterleavingStore : InMemoryStore {
    using InMemoryStore::remove_keys;

    folly::Future<folly::Unit> remove_keys(std::vector<VariantKey>&& keys, storage::RemoveOpts opts) override {
        opts.ignores_missing_key_ = true;
        return InMemoryStore::remove_keys(std::move(keys), opts);
    }

    std::pair<VariantKey, SegmentInMemory> read_sync(const VariantKey& key, storage::ReadKeyOpts opts) override {
        if (on_read_ && reads_++ == read_at_)
            std::exchange(on_read_, {})();
        return InMemoryStore::read_sync(key, opts);
    }

    folly::Future<VariantKey> update(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts)
            override {
        if (on_update_)
            std::exchange(on_update_, {})();
        opts.upsert_ = true;
        return InMemoryStore::update(key, std::move(segment), opts);
    }

    std::function<void()> on_read_;
    std::function<void()> on_update_;
    size_t reads_ = 0;
    size_t read_at_ = 0;
};

struct FailingDeleteStore : InMemoryStore {
    using InMemoryStore::remove_keys;

    folly::Future<folly::Unit> remove_keys(std::vector<VariantKey>&&, storage::RemoveOpts) override {
        return folly::makeFuture<folly::Unit>(std::runtime_error("simulated delete failure"));
    }
};

} // namespace

TEST(VersionMapCompaction, ChunkRangesMatchMergeSimulation) {
    for (int64_t top_level = 0; top_level <= 6; ++top_level) {
        for (int64_t pieces = 0; pieces <= 1000; ++pieces) {
            ASSERT_EQ(binary_chunk_ranges(pieces * 3, 3, top_level), simulate_binary_chunk_ranges(pieces, 3, top_level))
                    << "pieces=" << pieces << " top_level=" << top_level;
        }
    }
}

TEST(VersionMapCompaction, CompactionKeepsBinaryLayoutAndReadsOnlyWhatMerges) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 3);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    ScopedConfig max_blocks("VersionMap.MaxVersionBlocks", 1);
    for (VersionId every : {3, 5, 8, 40}) {
        auto store = std::make_shared<ReadCountingStore>();
        auto version_map = std::make_shared<VersionMap>();
        version_map->set_validate(true);
        StreamId id{"binary"};
        std::vector<AtomKeyPacked> expected;
        std::optional<AtomKey> previous;
        for (VersionId v = 0; v < 300; ++v) {
            auto key = index_key_with_version(id, v);
            version_map->write_version(store, key, previous);
            previous = key;
            expected.insert(expected.begin(), key);
            if (v % every != every - 1)
                continue;
            const auto before = version_keys(store);
            store->reads_ = 0;
            version_map->compact(store, id);
            const auto after = version_keys(store);
            const auto removed = std::ranges::count_if(before, [&](const auto& k) { return !after.contains(k); });
            // Expect reads for ref key, head, parent, and each replaced key.
            ASSERT_EQ(store->reads_, 3 + static_cast<size_t>(removed)) << "v=" << v << " every=" << every;
            check_binary_layout(store, id, 2, 3);
            ASSERT_EQ(get_all_versions(store, version_map, id), expected);
        }
        for (VersionId v = 0; v < 300; v += 7)
            ASSERT_EQ(get_specific_version(store, version_map, id, v)->version_id(), v);
    }
}

TEST(VersionMapCompaction, TombstonesInChunks) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 2);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    ScopedConfig max_blocks("VersionMap.MaxVersionBlocks", 1);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    version_map->set_validate(true);
    StreamId id{"binary"};
    std::set<VersionId, std::greater<>> live;
    for (VersionId v = 0; v < 100; ++v) {
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);
        live.insert(v);
        if (v % 9 == 8) {
            tombstone_versions(store, version_map, id, {v / 2});
            live.erase(v / 2);
        }
        if (v % 5 == 4) {
            version_map->compact(store, id);
            check_binary_layout(store, id, 2, 2);
            ASSERT_EQ(live_versions(store, version_map, id), std::vector<VersionId>(live.begin(), live.end()));
        }
    }
    version_map->write_and_prune_previous(store, index_key_with_version(id, 100), std::nullopt);
    for (VersionId v = 101; v < 110; ++v)
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);
    version_map->compact(store, id);
    check_binary_layout(store, id, 2, 2);
    std::vector<VersionId> expected(10);
    std::iota(expected.rbegin(), expected.rend(), 100);
    ASSERT_EQ(live_versions(store, version_map, id), expected);
    ASSERT_FALSE(get_specific_version(store, version_map, id, 3));
    const auto entry = version_map->check_reload(
            store, id, LoadStrategy{LoadType::ALL, LoadObjective::INCLUDE_DELETED}, __FUNCTION__
    );
    ASSERT_EQ(entry->get_indexes(true).size(), 110);
}

TEST(VersionMapCompaction, MigratesFromLegacyFullCompaction) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 3);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 2);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId id{"binary"};
    std::vector<AtomKeyPacked> expected;
    auto write = [&](VersionId count) {
        for (VersionId i = 0; i < count; ++i) {
            auto key = index_key_with_version(id, expected.size());
            version_map->write_version(store, key, std::nullopt);
            expected.insert(expected.begin(), key);
        }
    };
    write(50);
    fold_into_legacy_parent(store, id);
    ASSERT_EQ(version_chain(store, id).size(), 2);

    write(6);
    VersionMapCompactor(store).compact_symbol(id);
    check_binary_layout(store, id, 3, 2);
    ASSERT_EQ(get_all_versions(store, version_map, id), expected);
}

TEST(VersionMapCompaction, ChangingParametersKeepsTheChainValid) {
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    version_map->set_validate(true);
    StreamId id{"binary"};
    std::vector<AtomKeyPacked> expected;
    for (VersionId v = 0; v < 400; ++v) {
        auto key = index_key_with_version(id, v);
        version_map->write_version(store, key, std::nullopt);
        expected.insert(expected.begin(), key);
        if (v % 6 != 5)
            continue;
        ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", v < 200 ? 2 : 5);
        ScopedConfig top_level("VersionMap.ChunkExponentialLevels", v < 100 ? 1 : (v < 300 ? 4 : 2));
        version_map->compact(store, id);
        const auto chain = version_chain(store, id);
        size_t rows = 0;
        for (const auto& [key, key_rows] : chain)
            rows += key_rows;
        ASSERT_EQ(rows, v + 1);
        ASSERT_EQ(version_keys(store).size(), chain.size());
        ASSERT_EQ(get_all_versions(store, version_map, id), expected);
        // Switching from ChunkMinimalRows=2 to 5 restructures the chain into exact base=5 binary layout.
        if (v >= 200 && v < 300)
            check_binary_layout(store, id, 5, 4);
    }

    // Raising ChunkMinimalRows above total_rows folds all existing chunks back into parent.
    for (VersionId v = 400; v < 406; ++v) {
        auto key = index_key_with_version(id, v);
        version_map->write_version(store, key, std::nullopt);
        expected.insert(expected.begin(), key);
    }
    ScopedConfig large_base("VersionMap.ChunkMinimalRows", 1000);
    version_map->compact(store, id);
    ASSERT_EQ(version_chain(store, id).size(), 2);
    ASSERT_EQ(version_keys(store).size(), 2);
    ASSERT_EQ(get_all_versions(store, version_map, id), expected);
}

TEST(VersionMapCompaction, WritesChunksInParallelThenRewritesParentThenDeletes) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 3);
    auto store = std::make_shared<DelayedStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId id{"binary"};
    for (VersionId v = 0; v < 40; ++v)
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);
    store->events_.clear();
    VersionMapCompactor(store).compact_symbol(id);

    const auto chain = version_chain(store, id);
    ASSERT_GE(chain.size(), 4);
    ASSERT_GE(store->max_in_flight_, 2);
    const auto& parent = chain[1].key;
    const auto parent_start = store->position("start", parent);
    for (size_t i = 2; i < chain.size(); ++i)
        ASSERT_LT(store->position("end", chain[i].key), parent_start);
    const auto parent_end = store->position("end", parent);
    const auto removes = std::ranges::count(store->events_, std::string{"remove"}, &DelayedStore::Event::kind);
    ASSERT_EQ(removes, 38);
    for (size_t i = 0; i < store->events_.size(); ++i) {
        if (store->events_[i].kind == "remove") {
            ASSERT_GT(i, parent_end);
        }
    }
    ASSERT_EQ(version_keys(store).size(), chain.size());
}

// Verifies the concurrency invariant: from the same base `from`, a compaction seeing `more` rows never keeps a chunk
// that a compaction seeing `fewer` rows merges and deletes.
TEST(VersionMapCompaction, CompactionWithMoreRowsKeepsOnlyChunksOneWithFewerKeeps) {
    for (int64_t top_level = 0; top_level <= 4; ++top_level) {
        for (int64_t from = 0; from <= 100; ++from) {
            for (int64_t fewer = from; fewer <= from + 40; ++fewer) {
                for (int64_t more = fewer; more <= fewer + 40; ++more) {
                    ASSERT_LE(kept_rows(from, more, 1, top_level), kept_rows(from, fewer, 1, top_level))
                            << "from=" << from << " fewer=" << fewer << " more=" << more << " top=" << top_level;
                }
            }
        }
    }
}

// Tests two concurrent compactions of one symbol with writes between their ref-key reads. X starts before the writes
// and Y after them; either may throw KeyNotFoundException on a key the other deleted, but no version may be lost.
// - YDuringXReads: writes and Y run to completion before X's read_at-th read (or after all of X's reads).
// - XWritesDuringYReads: X finishes reading and pauses before its first write, writes happen, then X finishes its
//   writes and deletes before Y's read_at-th read (or after all of Y's reads).
TEST(VersionMapCompaction, OverlappingCompactionsWithWritesBetweenLoseNoVersions) {
    enum class Interleaving { YDuringXReads, XWritesDuringYReads };
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 3);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    StreamId id{"binary"};
    for (VersionId compacted = 0; compacted <= 40; compacted += 3) {
        for (VersionId uncompacted : {1, 2, 3, 5}) {
            for (const auto interleaving : {Interleaving::YDuringXReads, Interleaving::XWritesDuringYReads}) {
                for (const VersionId writes_between : {1, 3}) {
                    for (size_t read_at = 0;; ++read_at) {
                        auto store = std::make_shared<InterleavingStore>();
                        std::vector<AtomKeyPacked> expected;
                        auto write = [&](VersionId count) {
                            auto writer = std::make_shared<VersionMap>();
                            for (VersionId i = 0; i < count; ++i) {
                                auto key = index_key_with_version(id, expected.size());
                                writer->write_version(store, key, std::nullopt);
                                expected.insert(expected.begin(), key);
                            }
                        };
                        write(compacted);
                        if (compacted > 0)
                            VersionMapCompactor(store, 1, 1).compact_symbol(id);
                        write(uncompacted);

                        auto try_compact = [&] {
                            try {
                                VersionMapCompactor(store, 1, 1).compact_symbol(id);
                            } catch (const storage::KeyNotFoundException&) {
                            }
                        };

                        bool hook_fired = false;
                        if (interleaving == Interleaving::YDuringXReads) {
                            store->read_at_ = read_at;
                            store->on_read_ = [&] {
                                write(writes_between);
                                try_compact();
                            };
                            try_compact();
                            hook_fired = !store->on_read_;
                            if (!hook_fired) {
                                store->on_read_ = {};
                                write(writes_between);
                                try_compact();
                            }
                        } else {
                            std::promise<bool> x_has_writes;
                            std::promise<void> allow_x_writes;
                            auto allow_x_writes_future = allow_x_writes.get_future().share();
                            store->on_update_ = [&] {
                                x_has_writes.set_value(true);
                                allow_x_writes_future.wait();
                            };
                            std::thread x([&] {
                                try_compact();
                                if (store->on_update_) {
                                    store->on_update_ = {};
                                    x_has_writes.set_value(false);
                                }
                            });
                            if (!x_has_writes.get_future().get()) {
                                x.join();
                                break;
                            }
                            write(writes_between);
                            store->reads_ = 0;
                            store->read_at_ = read_at;
                            store->on_read_ = [&] {
                                allow_x_writes.set_value();
                                x.join();
                            };
                            try_compact();
                            hook_fired = !store->on_read_;
                            if (!hook_fired) {
                                store->on_read_ = {};
                                allow_x_writes.set_value();
                                x.join();
                            }
                        }
                        ASSERT_EQ(get_all_versions(store, std::make_shared<VersionMap>(), id), expected)
                                << "compacted=" << compacted << " uncompacted=" << uncompacted << " read_at=" << read_at
                                << " interleaving=" << static_cast<int>(interleaving)
                                << " writes_between=" << writes_between;
                        if (!hook_fired)
                            break;
                    }
                }
            }
        }
    }
}

TEST(VersionMapCompaction, TriggerCyclesUncompactedKeysBetweenTwoAndMaxBlocks) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig max_blocks("VersionMap.MaxVersionBlocks", 5);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId id{"binary"};
    for (VersionId v = 0; v < 40; ++v) {
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);
        VersionMapCompactor(store).compact_symbol(id);
        const auto chain = version_chain(store, id);
        const auto uncompacted = static_cast<size_t>(std::ranges::count_if(chain, [](const auto& key) {
            return !is_version_chunk(key.key);
        }));
        const size_t expected = v < 5 ? (v + 1) : (2 + (v - 5) % 4);
        ASSERT_EQ(uncompacted, expected) << "v=" << v;
    }
}

TEST(VersionMapCompaction, IsCompactionNeededStopsAtFirstChunkAndAtThreshold) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 3);
    auto store = std::make_shared<ReadCountingStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId id{"sym"};
    for (VersionId v = 0; v < 30; ++v)
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);

    VersionMapCompactor compactor(store, 2, 3);
    ASSERT_TRUE(compactor.is_compaction_needed(id));
    // Stops as soon as max_version_blocks pointers are seen: ref + 3 VERSION keys (4 reads, not all 30 keys).
    store->reads_ = 0;
    ASSERT_TRUE(compactor.is_compaction_needed(id));
    ASSERT_EQ(store->reads_, 4);

    compactor.compact_symbol(id);
    ASSERT_GT(version_chain(store, id).size(), 4);

    // Already compacted: reads only ref, head, and parent (stops at first chunk without reading any chunk).
    store->reads_ = 0;
    ASSERT_FALSE(compactor.is_compaction_needed(id));
    ASSERT_EQ(store->reads_, 3);
}

TEST(VersionMapCompaction, RunStreamingCompactsAllSymbolsAndReportsCounts) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 2);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();

    // sym_big and sym_deleted exceed max_version_blocks=3; sym_small does not.
    for (VersionId v = 0; v < 12; ++v)
        version_map->write_version(store, index_key_with_version(StreamId{"sym_big"}, v), std::nullopt);
    for (VersionId v = 0; v < 3; ++v)
        version_map->write_version(store, index_key_with_version(StreamId{"sym_small"}, v), std::nullopt);
    for (VersionId v = 0; v < 5; ++v)
        version_map->write_version(store, index_key_with_version(StreamId{"sym_deleted"}, v), std::nullopt);
    version_map->delete_all_versions(store, StreamId{"sym_deleted"});

    VersionMapCompactor compactor(store, 2, 3);
    const auto first = compactor.run();
    ASSERT_EQ(first.num_symbols_compacted, 2);
    ASSERT_EQ(first.num_symbols_not_compacted, 1);
    ASSERT_EQ(first.num_symbols_failed, 0);
    ASSERT_EQ(first.num_keys_deleted, 10 + 4);
    ASSERT_EQ(first.num_keys_failed_to_delete, 0);
    ASSERT_EQ(get_all_versions(store, version_map, StreamId{"sym_big"}).size(), 12);
    ASSERT_EQ(get_all_versions(store, version_map, StreamId{"sym_small"}).size(), 3);
    ASSERT_TRUE(get_all_versions(store, version_map, StreamId{"sym_deleted"}).empty());

    const auto second = compactor.run();
    ASSERT_EQ(second.num_symbols_compacted, 0);
    ASSERT_EQ(second.num_symbols_not_compacted, 3);
    ASSERT_EQ(second.num_symbols_failed, 0);
    ASSERT_EQ(second.num_keys_deleted, 0);
}

TEST(VersionMapCompaction, RunWithStreamIdsDeduplicatesAndHandlesBatchSizeOne) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 2);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId a{"a"};
    StreamId b{"b"};
    for (VersionId v = 0; v < 10; ++v) {
        version_map->write_version(store, index_key_with_version(a, v), std::nullopt);
        version_map->write_version(store, index_key_with_version(b, v), std::nullopt);
    }

    VersionMapCompactor compactor(store, 1, 3);
    const auto res = compactor.run(std::vector<StreamId>{a, a, b});
    ASSERT_EQ(res.num_symbols_compacted, 2);
    ASSERT_EQ(res.num_symbols_not_compacted, 1);
    ASSERT_EQ(res.num_symbols_failed, 0);
    ASSERT_EQ(res.num_keys_deleted, 16);
    ASSERT_EQ(res.num_keys_failed_to_delete, 0);
    check_binary_layout(store, a, 2, 2);
    check_binary_layout(store, b, 2, 2);
}

TEST(VersionMapCompaction, RecordsDeleteFailuresWithoutFailingSymbol) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig top_level("VersionMap.ChunkExponentialLevels", 2);
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<FailingDeleteStore>();
    auto version_map = std::make_shared<VersionMap>();
    StreamId id{"sym"};
    for (VersionId v = 0; v < 10; ++v)
        version_map->write_version(store, index_key_with_version(id, v), std::nullopt);

    const auto res = VersionMapCompactor(store, 1, 3).run(std::vector<StreamId>{id});
    ASSERT_EQ(res.num_symbols_compacted, 1);
    ASSERT_EQ(res.num_symbols_failed, 0);
    ASSERT_EQ(res.num_keys_deleted, 0);
    ASSERT_EQ(res.num_keys_failed_to_delete, 8);
    ASSERT_EQ(get_all_versions(store, version_map, id).size(), 10);
}

TEST(VersionMapCompaction, VersionMapCompactDoesNotCacheUncachedSymbols) {
    ScopedConfig piece_rows("VersionMap.ChunkMinimalRows", 2);
    ScopedConfig max_blocks("VersionMap.MaxVersionBlocks", 2);
    auto store = std::make_shared<InMemoryStore>();
    StreamId id{"uncached"};
    {
        auto writer = std::make_shared<VersionMap>();
        for (VersionId v = 0; v < 10; ++v)
            writer->write_version(store, index_key_with_version(id, v), std::nullopt);
    }

    auto compactor_map = std::make_shared<VersionMap>();
    compactor_map->compact(store, id);
    ASSERT_FALSE(compactor_map->has_cached_entry(id, LoadStrategy{LoadType::LATEST, LoadObjective::INCLUDE_DELETED}));
    ASSERT_FALSE(compactor_map->has_cached_entry(id, LoadStrategy{LoadType::NOT_LOADED, LoadObjective::INCLUDE_DELETED})
    );
}

} // namespace arcticdb
