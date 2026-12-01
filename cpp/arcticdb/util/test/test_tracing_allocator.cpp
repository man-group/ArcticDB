/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/util/allocator.hpp>
#include <arcticdb/util/magic_num.hpp>
#include <arcticdb/util/memory_tracing.hpp>

#ifdef ARCTICDB_USE_MIMALLOC
#ifdef _MSC_VER
#pragma warning(push, 0)
#endif
#include <mimalloc.h>
#ifdef _MSC_VER
#pragma warning(pop)
#endif
#endif

TEST(Allocator, Tracing) {
    using AllocType = arcticdb::AllocatorImpl<arcticdb::InMemoryTracingPolicy>;
    AllocType::clear();
    std::vector<std::pair<uint8_t*, arcticdb::entity::timestamp>> blocks;

    ASSERT_EQ(AllocType::allocated_bytes(), 0);
    blocks.emplace_back(AllocType::alloc(10));
    ASSERT_EQ(AllocType::allocated_bytes(), 10);
    blocks.emplace_back(AllocType::alloc(10));
    ASSERT_EQ(AllocType::allocated_bytes(), 20);

    auto last = *blocks.rbegin();
    AllocType::free(last);
    ASSERT_EQ(AllocType::allocated_bytes(), 10);
    blocks.pop_back();

    blocks.emplace_back(AllocType::alloc(30));
    ASSERT_EQ(AllocType::allocated_bytes(), 40);

    auto new_ptr = AllocType::realloc(blocks[0], 100);
    blocks[0] = new_ptr;
    ASSERT_EQ(AllocType::allocated_bytes(), 130);

    for (auto block : blocks)
        AllocType::free(block);

    ASSERT_EQ(AllocType::allocated_bytes(), 0);
    ASSERT_TRUE(AllocType::empty());
}

TEST(Allocator, PrintMemUsage) {
    arcticdb::log::memory().set_level(spdlog::level::debug);
    arcticdb::util::print_total_mem_usage(__FILE__, __LINE__, __FUNCTION__);

    auto summary = arcticdb::util::get_memory_use_summary();
#if defined(_WIN32) || defined(__APPLE__)
    ASSERT_EQ(summary.size.value_, 0);
    ASSERT_EQ(summary.resident.value_, 0);
    ASSERT_EQ(summary.max_resident.value_, 0);
    ASSERT_EQ(summary.shared.value_, 0);
    ASSERT_EQ(summary.text.value_, 0);
    ASSERT_EQ(summary.data_stack.value_, 0);
#else
    ASSERT_GT(summary.size.value_, 0);
    ASSERT_GT(summary.resident.value_, 0);
    ASSERT_GT(summary.max_resident.value_, 0);
    ASSERT_GT(summary.shared.value_, 0);
    ASSERT_GT(summary.text.value_, 0);
    ASSERT_GT(summary.data_stack.value_, 0);
#endif
}

#ifdef ARCTICDB_USE_MIMALLOC
TEST(Allocator, UsesMimalloc) {
    // Conda builds leave operator new on the CRT heap
#ifdef ARCTICDB_MIMALLOC_NEW_DELETE
    constexpr bool new_delete_in_mimalloc = true;
#else
    constexpr bool new_delete_in_mimalloc = false;
#endif
    auto cpp_obj = std::make_unique<uint64_t>(42);
    EXPECT_EQ(mi_is_in_heap_region(cpp_obj.get()), new_delete_in_mimalloc);

    std::vector<uint8_t> vec(4096, 1);
    EXPECT_EQ(mi_is_in_heap_region(vec.data()), new_delete_in_mimalloc);

    uint8_t* detachable = arcticdb::allocate_detachable_memory(8192);
    EXPECT_TRUE(mi_is_in_heap_region(detachable));
    arcticdb::free_detachable_memory(detachable, 8192);

    auto block = arcticdb::Allocator::alloc(4096);
    EXPECT_TRUE(mi_is_in_heap_region(block.first));
    block = arcticdb::Allocator::realloc(block, 16384);
    EXPECT_TRUE(mi_is_in_heap_region(block.first));
    arcticdb::Allocator::free(block);
    arcticdb::Allocator::trim();
}
#endif
