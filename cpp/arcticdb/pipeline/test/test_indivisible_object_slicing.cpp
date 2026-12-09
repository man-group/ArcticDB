/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/util/configs_map.hpp>

using namespace arcticdb;
using namespace arcticdb::pipelines;

namespace {
constexpr size_t num_rows = 10'000'000'000;
constexpr size_t default_rows_per_segment = 100'000;
constexpr int64_t max_data_keys = 256;
constexpr size_t capped_rows_per_segment = num_rows / max_data_keys;

size_t rows_per_segment(std::optional<uint64_t> max_object_size) {
    ScopedConfig max_keys("VersionStore.IndivisibleObjectMaxDataKeys", max_data_keys);
    return indivisible_object_rows_per_segment(num_rows, default_rows_per_segment, max_object_size);
}
} // namespace

TEST(IndivisibleObjectSlicing, NoMaxObjectSize) { ASSERT_EQ(rows_per_segment(std::nullopt), capped_rows_per_segment); }

TEST(IndivisibleObjectSlicing, MaxObjectSize16MB) {
    ASSERT_EQ(rows_per_segment(16ULL << 20), default_rows_per_segment);
}

TEST(IndivisibleObjectSlicing, MaxObjectSize2GB) {
    // Simulating LMDB with a map size configured to 2GB
    ASSERT_EQ(rows_per_segment(2ULL << 30), default_rows_per_segment);
}

TEST(IndivisibleObjectSlicing, MaxObjectSizeLmdbDefault) {
    // Lmdb's max_object_size with the default map size
    ASSERT_EQ(rows_per_segment(0xffffffffULL), capped_rows_per_segment);
}

TEST(IndivisibleObjectSlicing, MaxObjectSize5GB) { ASSERT_EQ(rows_per_segment(5ULL << 30), capped_rows_per_segment); }

TEST(IndivisibleObjectSlicing, MaxObjectSize1TB) { ASSERT_EQ(rows_per_segment(1ULL << 40), capped_rows_per_segment); }
