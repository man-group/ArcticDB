/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <sparrow/record_batch.hpp>

#include <arcticdb/arrow/test/arrow_test_utils.hpp>
#include <arcticdb/arrow/arrow_utils.hpp>
#include <arcticdb/column_store/memory_segment.hpp>

using namespace arcticdb;

template<typename types>
class ArrowDataToSegmentNumeric : public testing::Test {};

using test_types =
        ::testing::Types<bool, uint8_t, uint16_t, uint32_t, uint64_t, int8_t, int16_t, int32_t, int64_t, float, double>;

TYPED_TEST_SUITE(ArrowDataToSegmentNumeric, test_types);

TYPED_TEST(ArrowDataToSegmentNumeric, Simple) {
    size_t num_rows = 10;
    std::vector<TypeParam> data(num_rows);
    if constexpr (std::is_same_v<TypeParam, bool>) {
        data[1] = true;
        data[2] = true;
        data[4] = true;
        data[7] = true;
    } else {
        std::iota(data.begin(), data.end(), 0UL);
    }
    auto array = create_array(data);
    auto record_batch = create_record_batch({{"col", array}});

    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(std::move(record_batch));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_EQ(desc.fields().size(), 1);
    ASSERT_EQ(cols.size(), 1);
    ASSERT_EQ(desc.field(0).name(), "col");
    const auto& col = cols[0];
    ASSERT_EQ(col.type(), make_scalar_type(data_type_from_raw_type<TypeParam>()));
    ASSERT_EQ(col.row_count(), num_rows);
    ASSERT_EQ(col.last_row(), num_rows - 1);
    ASSERT_FALSE(col.is_sparse());
    if constexpr (std::is_same_v<TypeParam, bool>) {
        const auto& blocks = col.data().buffer().blocks();
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_EQ(blocks[0]->get_type(), MemBlockType::EXTERNAL_PACKED);
    } else {
        for (size_t idx = 0; idx < num_rows; ++idx) {
            ASSERT_EQ(*col.scalar_at<TypeParam>(idx), data.at(idx));
        }
    }
}

TYPED_TEST(ArrowDataToSegmentNumeric, MultiColumn) {
    size_t num_rows = 10;
    size_t num_columns = 10;
    std::vector<std::pair<std::string, sparrow::array>> columns;
    for (size_t idx = 0; idx < num_columns; ++idx) {
        std::vector<TypeParam> data(num_rows);
        if constexpr (std::is_same_v<TypeParam, bool>) {
            data[1] = true;
            data[3] = true;
            data[5] = true;
            data[7] = true;
            data[9] = true;
        } else {
            std::iota(data.begin(), data.end(), num_rows * idx);
        }
        auto array = create_array(data);
        columns.emplace_back(fmt::format("col{}", idx), array);
    }
    auto record_batch = create_record_batch(columns);

    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(std::move(record_batch));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_EQ(desc.fields().size(), num_columns);
    ASSERT_EQ(cols.size(), num_columns);
    for (size_t idx = 0; idx < num_columns; ++idx) {
        ASSERT_EQ(desc.field(idx).name(), fmt::format("col{}", idx));
        const auto& col = cols[idx];
        ASSERT_EQ(col.type(), make_scalar_type(data_type_from_raw_type<TypeParam>()));
        ASSERT_EQ(col.row_count(), num_rows);
        ASSERT_EQ(col.last_row(), num_rows - 1);
        ASSERT_FALSE(col.is_sparse());
        if constexpr (std::is_same_v<TypeParam, bool>) {
            const auto& blocks = col.data().buffer().blocks();
            ASSERT_EQ(blocks.size(), 1);
            ASSERT_EQ(blocks[0]->get_type(), MemBlockType::EXTERNAL_PACKED);
        } else {
            for (size_t row = 0; row < num_rows; ++row) {
                ASSERT_EQ(*col.scalar_at<TypeParam>(row), (idx * num_rows) + row);
            }
        }
    }
}

TYPED_TEST(ArrowDataToSegmentNumeric, MultipleRecordBatches) {
    std::vector<sparrow::record_batch> record_batches;
    std::vector<size_t> rows_per_batch{1, 10, 100};
    size_t total_rows{0};
    for (auto num_rows : rows_per_batch) {
        std::vector<TypeParam> data(num_rows);
        if constexpr (std::is_same_v<TypeParam, bool>) {
            for (size_t idx = 0; idx < data.size(); ++idx) {
                data[idx] = (total_rows + idx) % 3 == 0;
            }
        } else {
            std::iota(data.begin(), data.end(), total_rows);
        }
        total_rows += num_rows;
        auto array = create_array(data);
        record_batches.emplace_back(create_record_batch({{"col", array}}));
    }
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_EQ(desc.fields().size(), 1);
    ASSERT_EQ(cols.size(), 1);
    ASSERT_EQ(desc.field(0).name(), "col");
    const auto& col = cols[0];
    ASSERT_EQ(col.type(), make_scalar_type(data_type_from_raw_type<TypeParam>()));
    ASSERT_EQ(col.row_count(), total_rows);
    ASSERT_EQ(col.last_row(), total_rows - 1);
    ASSERT_FALSE(col.is_sparse());
    if constexpr (!std::is_same_v<TypeParam, bool>) {
        for (size_t idx = 0; idx < total_rows; ++idx) {
            ASSERT_EQ(*col.scalar_at<TypeParam>(idx), idx);
        }
    }
    const auto& buffer = col.data().buffer();
    ASSERT_EQ(buffer.bytes(), total_rows * sizeof(TypeParam));
    ASSERT_EQ(buffer.blocks().size(), rows_per_batch.size());
    ASSERT_EQ(buffer.block_offsets().size(), rows_per_batch.size() + 1);
    size_t size{0};
    for (size_t idx = 0; idx < rows_per_batch.size(); ++idx) {
        if constexpr (std::is_same_v<TypeParam, bool>) {
            ASSERT_EQ(buffer.blocks()[idx]->get_type(), MemBlockType::EXTERNAL_PACKED);
        } else {
            ASSERT_EQ(buffer.blocks()[idx]->get_type(), MemBlockType::EXTERNAL_WITH_EXTRA_BYTES);
            ASSERT_EQ(buffer.blocks()[idx]->physical_bytes(), rows_per_batch[idx] * sizeof(TypeParam));
        }
        ASSERT_EQ(buffer.blocks()[idx]->logical_size(), rows_per_batch[idx] * sizeof(TypeParam));
        ASSERT_EQ(buffer.blocks()[idx]->offset(), size);
        ASSERT_EQ(buffer.block_offsets()[idx], size);
        size += buffer.blocks()[idx]->logical_size();
    }
    ASSERT_EQ(buffer.block_offsets().back(), size);
}
