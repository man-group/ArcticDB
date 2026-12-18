/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <benchmark/benchmark.h>

#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/version/version_map.hpp>
#include <arcticdb/version/version_map_compaction.hpp>

using namespace arcticdb;

namespace {

// Counts VERSION key reads and all key updates.
struct CountingStore : InMemoryStore {
    std::pair<VariantKey, SegmentInMemory> read_sync(const VariantKey& key, storage::ReadKeyOpts opts) override {
        auto result = InMemoryStore::read_sync(key, opts);
        if (variant_key_type(key) == KeyType::VERSION) {
            ++keys_read_;
            rows_read_ += result.second.row_count();
        }
        return result;
    }

    folly::Future<VariantKey> update(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts)
            override {
        ++keys_written_;
        rows_written_ += segment.row_count();
        return InMemoryStore::update(key, std::move(segment), opts);
    }

    void reset() { keys_read_ = rows_read_ = keys_written_ = rows_written_ = 0; }

    size_t keys_read_ = 0;
    size_t rows_read_ = 0;
    size_t keys_written_ = 0;
    size_t rows_written_ = 0;
};

const StreamId symbol{"sym"};

AtomKey index_key(VersionId version_id) {
    return atom_key_builder()
            .version_id(version_id)
            .creation_ts(PilotedClock::nanos_since_epoch())
            .content_hash(version_id * 0x9E3779B97F4A7C15ULL)
            .start_index(NumericIndex{0})
            .end_index(NumericIndex{100})
            .build(symbol, KeyType::TABLE_INDEX);
}

struct Stats {
    size_t compactions = 0;
    size_t rows_written = 0;
    size_t max_rows_written = 0;
    size_t keys_read = 0;
    size_t max_keys_read = 0;
    size_t keys_written = 0;
    size_t max_keys_written = 0;
    size_t max_rows_read = 0;
    double compaction_seconds = 0;
};

// Writes num_versions versions and compacts every `every` versions. Rows written exclude the pointer row of each key.
Stats write_and_compact(
        const std::shared_ptr<CountingStore>& store, VersionMap& version_map, size_t num_versions, size_t every
) {
    Stats stats;
    VersionMapCompactor compactor(store, 1, 1);
    std::optional<AtomKey> previous;
    for (VersionId v = 0; v < num_versions; ++v) {
        auto key = index_key(v);
        version_map.write_version(store, key, previous);
        previous = key;
        if (v % every != every - 1)
            continue;
        store->reset();
        const auto start = std::chrono::steady_clock::now();
        compactor.compact_symbol(symbol);
        stats.compaction_seconds += std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        const auto rows_written = store->rows_written_ - store->keys_written_;
        ++stats.compactions;
        stats.rows_written += rows_written;
        stats.max_rows_written = std::max(stats.max_rows_written, rows_written);
        stats.keys_read += store->keys_read_;
        stats.max_keys_read = std::max(stats.max_keys_read, store->keys_read_);
        stats.keys_written += store->keys_written_;
        stats.max_keys_written = std::max(stats.max_keys_written, store->keys_written_);
        stats.max_rows_read = std::max(stats.max_rows_read, store->rows_read_);
    }
    return stats;
}

void BM_compaction_steady_state(benchmark::State& state) {
    const auto num_versions = static_cast<size_t>(state.range(0));
    const auto every = static_cast<size_t>(state.range(1));
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    Stats stats;
    for (auto _ : state) {
        auto store = std::make_shared<CountingStore>();
        VersionMap version_map;
        stats = write_and_compact(store, version_map, num_versions, every);
    }
    const auto compactions = static_cast<double>(stats.compactions);
    state.counters["compaction_s"] = stats.compaction_seconds;
    state.counters["rows_rewritten_per_version"] = double(stats.rows_written) / double(num_versions);
    state.counters["max_rows_rewritten"] = double(stats.max_rows_written);
    state.counters["mean_keys_read"] = double(stats.keys_read) / compactions;
    state.counters["max_keys_read"] = double(stats.max_keys_read);
    state.counters["mean_keys_written"] = double(stats.keys_written) / compactions;
    state.counters["max_keys_written"] = double(stats.max_keys_written);
    state.counters["peak_rows_held"] = double(stats.max_rows_read);
}

// Args: {num_versions, compact_every}
BENCHMARK(BM_compaction_steady_state)
        ->Args({1'000'000, 5})
        ->Args({1'000'000, 1000})
        ->Args({3'000'000, 1000})
        ->Args({100'000, 5})
        ->Args({100'000, 1000})
        ->Iterations(1)
        ->Unit(benchmark::kSecond);

constexpr size_t read_chain_versions = 2'000'000;

// Builds a binary-compacted chain of read_chain_versions versions with 3 uncompacted keys on top.
std::shared_ptr<CountingStore> read_chain() {
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    auto store = std::make_shared<CountingStore>();
    VersionMap version_map;
    write_and_compact(store, version_map, read_chain_versions - 3, 1000);
    VersionMapCompactor(store, 1, 1).compact_symbol(symbol);
    for (VersionId v = read_chain_versions - 3; v < read_chain_versions; ++v)
        version_map.write_version(store, index_key(v), std::nullopt);
    return store;
}

void BM_as_of_read(benchmark::State& state) {
    static const auto store = read_chain();
    const auto version = static_cast<SignedVersionId>(read_chain_versions - 1 - state.range(0));
    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);
    for (auto _ : state) {
        store->reset();
        VersionMap version_map;
        auto entry = version_map.check_reload(
                store, symbol, LoadStrategy{LoadType::DOWNTO, LoadObjective::UNDELETED_ONLY, version}, __FUNCTION__
        );
        benchmark::DoNotOptimize(entry);
    }
    state.counters["version_keys_read"] = double(store->keys_read_);
    state.counters["rows_read"] = double(store->rows_read_);
}

// Args: {versions_back}
BENCHMARK(BM_as_of_read)
        ->Arg(100)
        ->Arg(10'000)
        ->Arg(1'000'000)
        ->Arg(read_chain_versions - 1)
        ->Unit(benchmark::kMillisecond);

} // namespace
