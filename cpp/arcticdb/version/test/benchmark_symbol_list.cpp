/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <benchmark/benchmark.h>
#include <atomic>
#include <thread>

#ifdef __linux__
#include <malloc.h>
#endif

#include <arcticdb/version/symbol_list.hpp>
#include <arcticdb/version/version_map.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/util/test/benchmark_smoke.hpp>

// The S3-mock benchmarks below are disabled (see the note above BM_symbol_list_load_s3). When
// re-enabling them, restore these includes:
// #include <arcticdb/storage/s3/s3_storage.hpp>
// #include <arcticdb/storage/s3/s3_api.hpp>
// #include <arcticdb/storage/storages.hpp>
// #include <arcticdb/storage/library.hpp>
// #include <arcticdb/async/async_store.hpp>
// #include <arcticdb/codec/default_codecs.hpp>

using namespace arcticdb;

// Disabled together with the S3-mock benchmarks below; see the note above BM_symbol_list_load_s3.
#if 0
std::shared_ptr<Store> create_s3_mock_store(const std::string& lib_name = "benchmark_sl") {
    storage::s3::S3ApiInstance::instance();
    arcticdb::proto::storage::VariantStorage vs;
    arcticdb::proto::s3_storage::Config cfg;
    cfg.set_bucket_name("test-bucket");
    cfg.set_use_mock_storage_for_testing(true);
    util::pack_to_any(cfg, *vs.mutable_config());

    storage::LibraryPath path{lib_name.c_str(), "store"};
    auto storages = storage::create_storages(path, storage::OpenMode::DELETE, {vs});
    auto library = std::make_shared<storage::Library>(path, std::move(storages));
    return std::make_shared<async::AsyncStore<>>(
            async::AsyncStore(library, codec::default_lz4_codec(), EncodingVersion::V1)
    );
}
#endif

// Tracks peak heap usage by polling mallinfo2 from a background thread.
// Only functional on Linux with glibc; on other platforms it reports zero.
struct PeakHeapTracker {
    std::atomic<bool> running_{false};
    std::atomic<size_t> peak_uordblks_{0};
    size_t baseline_{0};
    std::thread sampler_;

    static size_t current_heap_bytes() {
#ifdef __linux__
#if __GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33)
        return mallinfo2().uordblks;
#else
        return static_cast<size_t>(mallinfo().uordblks);
#endif
#else
        return 0;
#endif
    }

    void start() {
#ifdef __linux__
        malloc_trim(0);
#endif
        baseline_ = current_heap_bytes();
        peak_uordblks_ = baseline_;
        running_ = true;
        sampler_ = std::thread([this] {
            while (running_.load(std::memory_order_relaxed)) {
                auto current = current_heap_bytes();
                auto prev = peak_uordblks_.load(std::memory_order_relaxed);
                while (current > prev && !peak_uordblks_.compare_exchange_weak(prev, current, std::memory_order_relaxed)
                )
                    ;
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
        });
    }

    size_t stop() {
        running_ = false;
        if (sampler_.joinable())
            sampler_.join();
        auto current = current_heap_bytes();
        auto prev = peak_uordblks_.load(std::memory_order_relaxed);
        if (current > prev)
            peak_uordblks_.store(current, std::memory_order_relaxed);
        return peak_uordblks_.load() - baseline_;
    }
};

// Benchmarks peak memory usage of symbol list loading via the compaction path.
//
// Run with: --benchmark_time_unit=ms --benchmark_filter=BM_symbol_list_load

static void BM_symbol_list_load(benchmark::State& state) {
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    auto num_symbols = state.range(0);

    // Write journal entries for num_symbols symbols
    for (int64_t i = 0; i < num_symbols; ++i) {
        SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, 0);
    }

    {
        // Force compaction on first load to create the compacted segment
        ScopedConfig max_delta("SymbolList.MaxDelta", 0);
        {
            SymbolList sl{version_map};
            sl.load<std::set<StreamId>>(version_map, store, false);
        }

        // Add a few journal entries to exercise the merge path
        for (int64_t i = 0; i < 100; ++i) {
            SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, 1);
        }
    } // Compaction disabled again for the benchmark iterations below

    ScopedConfig::unset_int("SymbolList.MaxDelta");
    for (auto _ : state) {
        PeakHeapTracker tracker;
        tracker.start();

        SymbolList sl{version_map};
        auto result = sl.load<std::set<StreamId>>(version_map, store, true);

        auto peak_delta = tracker.stop();
        auto retained = PeakHeapTracker::current_heap_bytes() - tracker.baseline_;

        state.counters["PeakMB"] = benchmark::Counter(static_cast<double>(peak_delta) / (1024.0 * 1024.0));
        state.counters["RetainedMB"] = benchmark::Counter(static_cast<double>(retained) / (1024.0 * 1024.0));
        state.counters["NumSymbols"] = benchmark::Counter(static_cast<double>(result.size()));

        benchmark::DoNotOptimize(result);
    }
}

static void register_symbol_list_load(benchmark::internal::Benchmark* b) {
    if (arcticdb::test::is_ci_benchmark_smoke()) {
        b->Arg(1'000)->Arg(5'000)->Iterations(2);
    } else {
        b->Arg(100'000)->Arg(300'000)->Arg(1'000'000)->Iterations(3);
    }
}

BENCHMARK(BM_symbol_list_load)->Unit(benchmark::kMillisecond)->Apply(register_symbol_list_load);

// Benchmarks peak memory with many uncompacted journal entries per symbol.
// This is the scenario where the AtomKey vector elimination matters most.
//
// Setup: N_SYMBOLS symbols, each with ENTRIES_PER_SYMBOL journal entries.

static void BM_symbol_list_load_many_entries(benchmark::State& state) {
    auto store = std::make_shared<InMemoryStore>();
    auto version_map = std::make_shared<VersionMap>();
    auto num_symbols = state.range(0);
    auto entries_per_symbol = state.range(1);

    // Write journal entries: each symbol gets multiple versions
    for (int64_t i = 0; i < num_symbols; ++i) {
        for (int64_t v = 0; v < entries_per_symbol; ++v) {
            SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, v);
        }
    }

    {
        // Force compaction to create the compacted segment
        ScopedConfig max_delta("SymbolList.MaxDelta", 0);
        {
            SymbolList sl{version_map};
            sl.load<std::set<StreamId>>(version_map, store, false);
        }

        // Write more journal entries (uncompacted)
        for (int64_t i = 0; i < num_symbols; ++i) {
            for (int64_t v = 0; v < entries_per_symbol; ++v) {
                SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, entries_per_symbol + v);
            }
        }
    }

    ScopedConfig::unset_int("SymbolList.MaxDelta");
    for (auto _ : state) {
        PeakHeapTracker tracker;
        tracker.start();

        SymbolList sl{version_map};
        auto result = sl.load<std::set<StreamId>>(version_map, store, true);

        auto peak_delta = tracker.stop();
        auto retained = PeakHeapTracker::current_heap_bytes() - tracker.baseline_;

        state.counters["PeakMB"] = benchmark::Counter(static_cast<double>(peak_delta) / (1024.0 * 1024.0));
        state.counters["RetainedMB"] = benchmark::Counter(static_cast<double>(retained) / (1024.0 * 1024.0));
        state.counters["NumSymbols"] = benchmark::Counter(static_cast<double>(result.size()));
        state.counters["TotalEntries"] = benchmark::Counter(static_cast<double>(num_symbols * entries_per_symbol));

        benchmark::DoNotOptimize(result);
    }
}

static void register_symbol_list_load_many_entries(benchmark::internal::Benchmark* b) {
    if (arcticdb::test::is_ci_benchmark_smoke()) {
        b->Args({100, 20})->Args({500, 10})->Iterations(1);
    } else {
        b->Args({100, 100})->Args({1'000, 1'000})->Iterations(1);
    }
}

BENCHMARK(BM_symbol_list_load_many_entries)
        ->Unit(benchmark::kMillisecond)
        ->Apply(register_symbol_list_load_many_entries);
// Disabled in CI: 300K-symbol setup writes 600K journal entries (~25 s on CI hardware).
// Run locally: make bench-cpp FILTER=BM_symbol_list_load_many_entries/300000
// BENCHMARK(BM_symbol_list_load_many_entries)->Args({300'000, 1})->Unit(benchmark::kMillisecond)->Iterations(1);

// Benchmarks peak memory during a load that triggers compaction.
// This measures the compaction path where keys are collected for deletion.
//
// Setup: N_SYMBOLS symbols with ENTRIES_PER_SYMBOL uncompacted journal entries each.
// MaxDelta=0 forces compaction on every load.

static void BM_symbol_list_compaction(benchmark::State& state) {
    auto version_map = std::make_shared<VersionMap>();
    auto num_symbols = state.range(0);
    auto entries_per_symbol = state.range(1);

    // Setup outside the benchmark loop — write journal entries once
    auto store = std::make_shared<InMemoryStore>();
    for (int64_t i = 0; i < num_symbols; ++i) {
        for (int64_t v = 0; v < entries_per_symbol; ++v) {
            SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, v);
        }
    }

    ScopedConfig max_delta("SymbolList.MaxDelta", 0);

    for (auto _ : state) {
        PeakHeapTracker tracker;
        tracker.start();

        SymbolList sl{version_map};
        auto result = sl.load<std::set<StreamId>>(version_map, store, false);

        auto peak_delta = tracker.stop();

        state.counters["PeakMB"] = benchmark::Counter(static_cast<double>(peak_delta) / (1024.0 * 1024.0));
        state.counters["NumSymbols"] = benchmark::Counter(static_cast<double>(result.size()));
        state.counters["TotalEntries"] = benchmark::Counter(static_cast<double>(num_symbols * entries_per_symbol));

        benchmark::DoNotOptimize(result);
    }
}

static void register_symbol_list_compaction(benchmark::internal::Benchmark* b) {
    if (arcticdb::test::is_ci_benchmark_smoke()) {
        b->Args({100, 20})->Iterations(1);
    } else {
        b->Args({100, 100})
                // ->Args({10'000, 10})
                // ->Args({1'000, 100})
                // ->Args({1'000, 1'000})
                // ->Args({10'000, 100})
                ->Iterations(1);
    }
}

BENCHMARK(BM_symbol_list_compaction)->Unit(benchmark::kMillisecond)->Apply(register_symbol_list_compaction);

// ---- S3 mock variants: exercise the full S3 storage layer (serialization, key parsing) ----
//
// Disabled in CI: these init the AWS C++ SDK (S3ApiInstance -> Aws::InitAPI), which aborts the
// process during teardown on macOS (Aws::CleanupMonitoring; the SDK is deliberately never given a
// matching Aws::ShutdownAPI, see s3_api.cpp). The abort happens at process exit, after the
// benchmark has already run. They pass on Linux, so re-enable and run there:
//   make bench-cpp FILTER=BM_symbol_list_.*_s3
// Remember to restore the S3 includes at the top of this file when re-enabling.
#if 0
static void BM_symbol_list_load_s3(benchmark::State& state) {
    auto store = create_s3_mock_store();
    auto version_map = std::make_shared<VersionMap>();
    auto num_symbols = state.range(0);

    for (int64_t i = 0; i < num_symbols; ++i) {
        SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, 0);
    }

    {
        ScopedConfig max_delta("SymbolList.MaxDelta", 0);
        {
            SymbolList sl{version_map};
            sl.load<std::set<StreamId>>(version_map, store, false);
        }

        for (int64_t i = 0; i < 100; ++i) {
            SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, 1);
        }
    }

    ScopedConfig::unset_int("SymbolList.MaxDelta");
    for (auto _ : state) {
        PeakHeapTracker tracker;
        tracker.start();

        SymbolList sl{version_map};
        auto result = sl.load<std::set<StreamId>>(version_map, store, true);

        auto peak_delta = tracker.stop();

        state.counters["PeakMB"] = benchmark::Counter(static_cast<double>(peak_delta) / (1024.0 * 1024.0));
        state.counters["NumSymbols"] = benchmark::Counter(static_cast<double>(result.size()));

        benchmark::DoNotOptimize(result);
    }
}

BENCHMARK(BM_symbol_list_load_s3)->Arg(10'000)->Unit(benchmark::kMillisecond)->Iterations(1);

[[maybe_unused]] static void BM_symbol_list_compaction_s3(benchmark::State& state) {
    auto version_map = std::make_shared<VersionMap>();
    auto num_symbols = state.range(0);
    auto entries_per_symbol = state.range(1);

    auto store = create_s3_mock_store();
    for (int64_t i = 0; i < num_symbols; ++i) {
        for (int64_t v = 0; v < entries_per_symbol; ++v) {
            SymbolList::add_symbol(store, StreamId{fmt::format("symbol_{:06d}", i)}, v);
        }
    }

    ScopedConfig max_delta("SymbolList.MaxDelta", 0);

    for (auto _ : state) {
        PeakHeapTracker tracker;
        tracker.start();

        SymbolList sl{version_map};
        auto result = sl.load<std::set<StreamId>>(version_map, store, false);

        auto peak_delta = tracker.stop();

        state.counters["PeakMB"] = benchmark::Counter(static_cast<double>(peak_delta) / (1024.0 * 1024.0));
        state.counters["NumSymbols"] = benchmark::Counter(static_cast<double>(result.size()));
        state.counters["TotalEntries"] = benchmark::Counter(static_cast<double>(num_symbols * entries_per_symbol));

        benchmark::DoNotOptimize(result);
    }
}

BENCHMARK(BM_symbol_list_compaction_s3)->Args({1'000, 100})->Unit(benchmark::kMillisecond)->Iterations(1);
#endif // S3-mock benchmarks disabled (macOS AWS SDK teardown abort)
