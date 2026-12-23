/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/column_store/memory_segment_pretty_print.hpp>
#include <arcticdb/entity/ref_key.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/storage/failure_simulation.hpp>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <string>

namespace arcticdb {
namespace {

TEST(GTestCustomFormatters, FormatsAllCustomTypesViaPrintToString) {
    const entity::RefKey ref_key{StringId{"sym"}, entity::KeyType::VERSION_REF};
    const entity::AtomKeyImpl atom_key{StringId{"sym"}, 1, 2, 3, int64_t{10}, int64_t{20}, entity::KeyType::TABLE_DATA};
    const entity::VariantKey vk_ref{ref_key};
    const entity::VariantKey vk_atom{atom_key};
    entity::VariantKey vk_mut{ref_key};

    const VariantId vid_int{int64_t{42}};
    const VariantId vid_str{StringId{"abc"}};
    const VariantId vid_uint{uint64_t{99}};
    VariantId vid_mut{int64_t{7}};

    const SegmentInMemory seg{};
    const pipelines::RowRange row_range{1, 5};
    const pipelines::ColRange col_range{2, 8};

    EXPECT_EQ(::testing::PrintToString(ref_key), fmt::format("{}", ref_key));
    EXPECT_EQ(::testing::PrintToString(atom_key), fmt::format("{}", atom_key));
    EXPECT_EQ(::testing::PrintToString(vk_ref), fmt::format("VariantKey({})", vk_ref));
    EXPECT_EQ(::testing::PrintToString(vk_atom), fmt::format("VariantKey({})", vk_atom));
    EXPECT_EQ(::testing::PrintToString(vk_mut), fmt::format("VariantKey({})", vk_mut));
    EXPECT_EQ(::testing::PrintToString(vid_int), "VariantId(42)");
    EXPECT_EQ(::testing::PrintToString(vid_str), "VariantId(abc)");
    EXPECT_EQ(::testing::PrintToString(vid_uint), "VariantId(99)");
    EXPECT_EQ(::testing::PrintToString(vid_mut), "VariantId(7)");
    EXPECT_EQ(::testing::PrintToString(seg), fmt::format("{}", seg));
    EXPECT_EQ(::testing::PrintToString(row_range), "Range[1, 5]");
    EXPECT_EQ(::testing::PrintToString(col_range), "Range[2, 8]");
    EXPECT_EQ(::testing::PrintToString(FailureType::READ), "READ");
}

} // namespace
} // namespace arcticdb
