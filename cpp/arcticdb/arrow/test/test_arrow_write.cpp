/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <folly/container/Enumerate.h>
#include <gtest/gtest.h>
#include <sparrow/record_batch.hpp>

#include <arcticdb/arrow/test/arrow_test_utils.hpp>
#include <arcticdb/arrow/arrow_c_interface.hpp>
#include <arcticdb/arrow/arrow_utils.hpp>
#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/util/allocator.hpp>

using namespace arcticdb;

// Duplicated from arrow_utils.cpp to keep build times down until sparrow array formatting is moved out of
// sparrow/array.hpp
static sparrow::array create_timestamp_array(
        timestamp* data_ptr, size_t data_size, std::optional<sparrow::validity_bitmap>&& validity_bitmap,
        const date::time_zone* tz = nullptr
) {
    static_assert(sizeof(timestamp) == sizeof(sparrow::zoned_time_without_timezone_nanoseconds));
    if (tz == nullptr) {
        // Timezone naive
        sparrow::u8_buffer<sparrow::zoned_time_without_timezone_nanoseconds> buffer(
                reinterpret_cast<sparrow::zoned_time_without_timezone_nanoseconds*>(data_ptr),
                data_size,
                get_detachable_allocator()
        );
        if (validity_bitmap) {
            return sparrow::array{sparrow::timestamp_without_timezone_nanoseconds_array{
                    std::move(buffer), data_size, std::move(*validity_bitmap)
            }};
        } else {
            return sparrow::array{sparrow::timestamp_without_timezone_nanoseconds_array{std::move(buffer), data_size}};
        }
    } else {
        // Timezone aware. Arrow stores the timestamp in UTC regardless of timezone, so no transformations are required
        // from our internal format
        sparrow::u8_buffer<timestamp> buffer(
                reinterpret_cast<timestamp*>(data_ptr), data_size, get_detachable_allocator()
        );
        if (validity_bitmap) {
            return sparrow::array{
                    sparrow::timestamp_nanoseconds_array{tz, std::move(buffer), std::move(*validity_bitmap)}
            };
        } else {
            return sparrow::array{sparrow::timestamp_nanoseconds_array{tz, std::move(buffer)}};
        }
    }
}

TEST(ArrowGenerateColumnMetadata, NonMetadataType) {
    std::vector<uint8_t> data(10);
    std::iota(data.begin(), data.end(), 0U);
    auto array = create_array(data);
    ASSERT_FALSE(generate_column_metadata(array, DataType::UINT8).has_value());
}

TEST(ArrowGenerateColumnMetadataTimestamp, TimezoneNaive) {
    size_t num_rows = 10;
    auto* data_ptr = reinterpret_cast<timestamp*>(allocate_detachable_memory(num_rows * sizeof(timestamp)));
    std::iota(data_ptr, data_ptr + num_rows, 0UL);
    auto array = create_timestamp_array(data_ptr, num_rows, std::optional<sparrow::validity_bitmap>());
    auto opt_column_metadata = generate_column_metadata(array, DataType::NANOSECONDS_UTC64);
    ASSERT_TRUE(opt_column_metadata.has_value());
    ASSERT_FALSE(opt_column_metadata->has_timezone());
    ASSERT_FALSE(opt_column_metadata->has_string_format());
}

TEST(ArrowGenerateColumnMetadataTimestamp, TimezoneAware) {
    size_t num_rows = 10;
    auto* data_ptr = reinterpret_cast<timestamp*>(allocate_detachable_memory(num_rows * sizeof(timestamp)));
    std::iota(data_ptr, data_ptr + num_rows, 0UL);
    std::string tz_str("Europe/Brussels");
    const auto* tz = date::locate_zone(tz_str);
    auto array = create_timestamp_array(data_ptr, num_rows, std::optional<sparrow::validity_bitmap>(), tz);
    auto opt_column_metadata = generate_column_metadata(array, DataType::NANOSECONDS_UTC64);
    ASSERT_TRUE(opt_column_metadata.has_value());
    ASSERT_TRUE(opt_column_metadata->has_timezone());
    ASSERT_EQ(opt_column_metadata->timezone(), tz_str);
    ASSERT_FALSE(opt_column_metadata->has_string_format());
}

TEST(ArrowGenerateColumnMetadataStrings, SmallString) {
    sparrow::array array{sparrow::string_array{std::vector<std::string>{}}};
    ASSERT_EQ(array.data_type(), sparrow::data_type::STRING);
    auto opt_column_metadata = generate_column_metadata(array, DataType::UTF_DYNAMIC32);
    ASSERT_TRUE(opt_column_metadata.has_value());
    ASSERT_TRUE(opt_column_metadata->has_string_format());
    ASSERT_EQ(opt_column_metadata->string_format(), proto::descriptors::ArrowStringFormat::SMALL_STRING);
    ASSERT_FALSE(opt_column_metadata->has_timezone());
}

TEST(ArrowGenerateColumnMetadataStrings, LargeString) {
    sparrow::array array{sparrow::big_string_array{std::vector<std::string>{}}};
    ASSERT_EQ(array.data_type(), sparrow::data_type::LARGE_STRING);
    auto opt_column_metadata = generate_column_metadata(array, DataType::UTF_DYNAMIC64);
    ASSERT_TRUE(opt_column_metadata.has_value());
    ASSERT_TRUE(opt_column_metadata->has_string_format());
    ASSERT_EQ(opt_column_metadata->string_format(), proto::descriptors::ArrowStringFormat::LARGE_STRING);
    ASSERT_FALSE(opt_column_metadata->has_timezone());
}

TEST(ArrowGenerateColumnMetadataStrings, Categorical) {
    sparrow::array array{sparrow::dictionary_encoded_array<int32_t>{
            typename sparrow::dictionary_encoded_array<int32_t>::keys_buffer_type(
                    sparrow::u8_buffer<int32_t>{nullptr, 0, get_detachable_allocator()}
            ),
            sparrow::array{sparrow::big_string_array(std::vector<std::string>{"a"})},
    }};
    ASSERT_TRUE(array.is_dictionary());
    auto opt_column_metadata = generate_column_metadata(array, DataType::UTF_DYNAMIC64);
    ASSERT_TRUE(opt_column_metadata.has_value());
    ASSERT_TRUE(opt_column_metadata->has_string_format());
    ASSERT_EQ(opt_column_metadata->string_format(), proto::descriptors::ArrowStringFormat::CATEGORICAL);
    ASSERT_FALSE(opt_column_metadata->has_timezone());
}

TEST(ArrowDataToSegmentTimestamp, TimezoneNaive) {
    size_t num_rows = 10;
    auto* data_ptr = reinterpret_cast<timestamp*>(allocate_detachable_memory(num_rows * sizeof(timestamp)));
    std::iota(data_ptr, data_ptr + num_rows, 0UL);
    auto array = create_timestamp_array(data_ptr, num_rows, std::nullopt);
    auto record_batch = create_record_batch({{"col", array}});

    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(std::move(record_batch));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_EQ(desc.fields().size(), 1);
    ASSERT_EQ(cols.size(), 1);
    ASSERT_EQ(desc.field(0).name(), "col");
    const auto& col = cols[0];
    ASSERT_EQ(col.type(), make_scalar_type(DataType::NANOSECONDS_UTC64));
    ASSERT_EQ(col.row_count(), num_rows);
    ASSERT_EQ(col.last_row(), num_rows - 1);
    ASSERT_FALSE(col.is_sparse());
    for (size_t idx = 0; idx < num_rows; ++idx) {
        ASSERT_EQ(*col.scalar_at<timestamp>(idx), idx);
    }
}

TEST(ArrowDataToSegmentTimestamp, TimezoneAware) {
    size_t num_rows = 10;
    auto* data_ptr = reinterpret_cast<timestamp*>(allocate_detachable_memory(num_rows * sizeof(timestamp)));
    std::iota(data_ptr, data_ptr + num_rows, 0UL);
    std::string tz_str("Europe/Brussels");
    const auto* tz = date::locate_zone(tz_str);
    auto array_with_tz = create_timestamp_array(data_ptr, num_rows, std::nullopt, tz);
    data_ptr = reinterpret_cast<timestamp*>(allocate_detachable_memory(num_rows * sizeof(timestamp)));
    std::iota(data_ptr, data_ptr + num_rows, 10UL);
    auto array_without_tz = create_timestamp_array(data_ptr, num_rows, std::nullopt);
    auto record_batch = create_record_batch({{"col_with_tz", array_with_tz}, {"col_without_tz", array_without_tz}});

    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(std::move(record_batch));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_TRUE(arrow_meta.columns().contains("col_without_tz"));
    ASSERT_FALSE(arrow_meta.columns().at("col_without_tz").has_timezone());
    ASSERT_TRUE(arrow_meta.columns().contains("col_with_tz"));
    const auto& col_meta = arrow_meta.columns().at("col_with_tz");
    ASSERT_TRUE(col_meta.has_timezone());
    ASSERT_EQ(col_meta.timezone(), tz_str);

    ASSERT_EQ(desc.fields().size(), 2);
    ASSERT_EQ(cols.size(), 2);
    ASSERT_EQ(desc.field(0).name(), "col_with_tz");
    const auto& col_with_tz = cols[0];
    ASSERT_EQ(col_with_tz.type(), make_scalar_type(DataType::NANOSECONDS_UTC64));
    ASSERT_EQ(col_with_tz.row_count(), num_rows);
    ASSERT_EQ(col_with_tz.last_row(), num_rows - 1);
    ASSERT_FALSE(col_with_tz.is_sparse());
    for (size_t idx = 0; idx < num_rows; ++idx) {
        ASSERT_EQ(*col_with_tz.scalar_at<timestamp>(idx), idx);
    }
    const auto& col_without_tz = cols[1];
    ASSERT_EQ(col_without_tz.type(), make_scalar_type(DataType::NANOSECONDS_UTC64));
    ASSERT_EQ(col_without_tz.row_count(), num_rows);
    ASSERT_EQ(col_without_tz.last_row(), num_rows - 1);
    ASSERT_FALSE(col_without_tz.is_sparse());
    for (size_t idx = 0; idx < num_rows; ++idx) {
        ASSERT_EQ(*col_without_tz.scalar_at<timestamp>(idx), idx + 10);
    }
}

TEST(ArrowDataToSegment, MultiColumnDifferentTypes) {
    size_t num_rows{10};
    std::vector<DataType> numeric_data_types{
            DataType::UINT8,
            DataType::UINT16,
            DataType::UINT32,
            DataType::UINT64,
            DataType::INT8,
            DataType::INT16,
            DataType::INT32,
            DataType::INT64,
            DataType::FLOAT32,
            DataType::FLOAT64
    };
    std::vector<std::pair<std::string, sparrow::array>> columns;
    for (auto data_type : numeric_data_types) {
        details::visit_type(data_type, [&](auto tag) {
            using type_info = ScalarTypeInfo<decltype(tag)>;
            std::vector<typename type_info::RawType> data(num_rows);
            std::iota(data.begin(), data.end(), 0);
            auto array = create_array(data);
            columns.emplace_back(fmt::format("{}", data_type), array);
        });
    }
    auto record_batch = create_record_batch(columns);

    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(std::move(record_batch));
    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    auto num_columns = numeric_data_types.size();
    ASSERT_EQ(desc.fields().size(), num_columns);
    ASSERT_EQ(cols.size(), num_columns);
    for (auto [idx, data_type] : folly::enumerate(numeric_data_types)) {
        ASSERT_EQ(desc.field(idx).name(), fmt::format("{}", data_type));
        const auto& col = cols[idx];
        ASSERT_EQ(col.type(), make_scalar_type(data_type));
        ASSERT_EQ(col.row_count(), num_rows);
        ASSERT_EQ(col.last_row(), num_rows - 1);
        ASSERT_FALSE(col.is_sparse());
        details::visit_type(data_type, [&](auto tag) {
            using type_info = ScalarTypeInfo<decltype(tag)>;
            for (size_t row = 0; row < num_rows; ++row) {
                ASSERT_EQ(*col.scalar_at<typename type_info::RawType>(row), row);
            }
        });
    }
}

TEST(ArrowDataToSegment, StringLeadingAndTrailingEmptyRecordBatch) {
    const std::vector<std::string> strings{"a", "b"};
    std::vector<sparrow::record_batch> record_batches;
    record_batches.emplace_back(create_record_batch({{"col", create_array(std::vector<std::string>{})}}));
    record_batches.emplace_back(create_record_batch({{"col", create_array(strings)}}));
    record_batches.emplace_back(create_record_batch({{"col", create_array(std::vector<std::string>{})}}));

    proto::descriptors::NormalizationMetadata::Arrow arrow_meta;
    auto [cols, desc] = record_batches_to_columns(record_batches, arrow_meta);

    ASSERT_EQ(cols.size(), 1);
    const auto& col = cols[0];
    ASSERT_EQ(col.row_count(), strings.size());
    ASSERT_EQ(col.last_row(), static_cast<ssize_t>(strings.size()) - 1);

    ASSERT_TRUE(col.has_extra_buffer(0, ExtraBufferType::STRING));
    auto& string_buffer = col.get_extra_buffer(0, ExtraBufferType::STRING);
    const std::string concatenated = std::accumulate(strings.cbegin(), strings.cend(), std::string{});
    ASSERT_EQ(string_buffer.bytes(), concatenated.size());
    ASSERT_EQ(string_buffer.num_blocks(), 1);
    ASSERT_EQ(
            std::string_view(reinterpret_cast<const char*>(string_buffer.block(0)->data()), concatenated.size()),
            concatenated
    );
}
