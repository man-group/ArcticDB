/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <benchmark/benchmark.h>

#include <arcticdb/arrow/test/arrow_test_utils.hpp>
#include <arcticdb/arrow/arrow_utils.hpp>
#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/util/test/benchmark_smoke.hpp>

using namespace arcticdb;

// run like: --benchmark_time_unit=ms --benchmark_filter=.* --benchmark_min_time=5x

static void BM_arrow_convert_single_record_batch_to_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const auto num_columns = state.range(1);
    const bool has_index = state.range(2);
    const bool numeric_data = state.range(3);
    std::vector<std::pair<std::string, sparrow::array>> columns;
    columns.reserve(num_columns);
    for (auto idx = 0; idx < num_columns; ++idx) {
        if (numeric_data) {
            columns.emplace_back(fmt::format("col_{}", idx), create_array(std::vector<int32_t>(num_rows, idx)));
        } else {
            columns.emplace_back(
                    fmt::format("col_{}", idx), create_array(std::vector<std::string>(num_rows, "hi there"))
            );
        }
    }
    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(create_record_batch(columns));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    arrow_meta.set_has_index(has_index);
    for (auto _ : state) {
        record_batches_to_columns(record_batches, arrow_meta);
    }
}

static void BM_arrow_convert_multiple_record_batches_to_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const auto num_columns = state.range(1);
    const auto num_record_batches = state.range(2);
    const bool numeric_data = state.range(3);
    const auto rows_per_record_batch = num_rows / num_record_batches;
    std::vector<sparrow::record_batch> record_batches;
    for (auto idx = 0; idx < num_record_batches; ++idx) {
        std::vector<std::pair<std::string, sparrow::array>> columns;
        columns.reserve(num_columns);
        for (auto col_idx = 0; col_idx < num_columns; ++col_idx) {
            if (numeric_data) {
                columns.emplace_back(
                        fmt::format("col_{}", idx), create_array(std::vector<int32_t>(rows_per_record_batch, col_idx))
                );
            } else {
                columns.emplace_back(
                        fmt::format("col_{}", idx),
                        create_array(std::vector<std::string>(rows_per_record_batch, "hi there"))
                );
            }
        }
        record_batches.emplace_back(create_record_batch(columns));
    }
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    arrow_meta.set_has_index(false);
    for (auto _ : state) {
        record_batches_to_columns(record_batches, arrow_meta);
    }
}

static void register_single_record_batch_args(benchmark::internal::Benchmark* b) {
    if (arcticdb::test::is_ci_benchmark_smoke()) {
        // Exercise all regimes (numeric/string, wide/long, with/without index) without 100M-element setup.
        b->Args({10, 1'000, false, true})
                ->Args({10, 1'000, true, true})
                ->Args({100'000, 10, false, true})
                ->Args({100'000, 10, true, true})
                ->Args({10, 1'000, false, false})
                ->Args({10, 1'000, true, false})
#ifndef WIN32
                ->Args({100'000, 10, false, false})
                ->Args({100'000, 10, true, false})
#endif
                ;
        return;
    }
    b
            // Numeric data
            // Short and wide
            ->Args({10, 100'000, false, true})
            ->Args({10, 100'000, true, true})
            // Long and thin
            ->Args({10'000'000, 10, false, true})
            ->Args({10'000'000, 10, true, true})
            // String data
            // Short and wide
            ->Args({10, 100'000, false, false})
            ->Args({10, 100'000, true, false})
// Long and thin - Windows CI can't handle this
#ifndef WIN32
            ->Args({10'000'000, 10, false, false})
            ->Args({10'000'000, 10, true, false})
#endif
            ;
}

static void register_multiple_record_batches_args(benchmark::internal::Benchmark* b) {
    if (arcticdb::test::is_ci_benchmark_smoke()) {
        b->Args({10, 1'000, 10, true})
                ->Args({100'000, 10, 100, true})
                ->Args({100'000, 10, 1'000, true})
                ->Args({1'000, 10, 1'000, true})
                ->Args({10, 1'000, 10, false})
#ifndef WIN32
                ->Args({100'000, 10, 100, false})
                ->Args({100'000, 10, 1'000, false})
#endif
                ->Args({1'000, 10, 1'000, false});
        return;
    }
    b
            // Numeric data
            // Short and wide
            ->Args({10, 100'000, 10, true})
            // Long and thin
            ->Args({10'000'000, 10, 100, true})
            ->Args({10'000'000, 10, 10'000, true})
            // Highly fragmented
            ->Args({1'000, 10, 1'000, true})
            // String data
            // Short and wide
            ->Args({10, 100'000, 10, false})
// Long and thin - Windows CI can't handle this
#ifndef WIN32
            ->Args({10'000'000, 10, 100, false})
            ->Args({10'000'000, 10, 10'000, false})
#endif
            // Highly fragmented
            ->Args({1'000, 10, 1'000, false});
}

BENCHMARK(BM_arrow_convert_single_record_batch_to_segment)->Apply(register_single_record_batch_args);
BENCHMARK(BM_arrow_convert_multiple_record_batches_to_segment)->Apply(register_multiple_record_batches_args);
