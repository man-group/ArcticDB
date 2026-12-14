/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <sparrow/record_batch.hpp>

#include <arcticdb/pipeline/column_mapping.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/arrow/test/arrow_test_utils.hpp>
#include <arcticdb/arrow/arrow_utils.hpp>
#include <arcticdb/arrow/arrow_handlers.hpp>
#include <arcticdb/arrow/arrow_c_interface.hpp>
#include <arcticdb/stream/aggregator.hpp>
#include <arcticdb/stream/schema.hpp>
#include <arcticdb/util/type_handler.hpp>
#include <arcticdb/util/allocator.hpp>
#include <arcticdb/util/constants.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/util/decode_path_data.hpp>
#include <arcticdb/version/test/store_fixture.hpp>

using namespace arcticdb;

static SegmentInMemory get_detachable_segment(
        std::span<const FieldRef> fields, size_t num_rows, size_t chunk_size, const ReadOptions& read_options
) {
    auto desc = get_test_descriptor<stream::TimeseriesIndex>("symbol", fields);
    auto& fields_with_index = desc.fields();
    auto num_columns = fields_with_index.size();
    auto handler = ArrowStringHandler();
    auto segment = SegmentInMemory();
    for (auto& field : fields_with_index) {
        DetachableBlockConfig block_config = detachable_block_config::Regular{0};
        if (is_sequence_type(field.type().data_type())) {
            auto [type, config] = handler.output_type_and_block_config(field.type(), field.name(), read_options);
            field.type_ = type;
            block_config = config;
        }
        segment.add_column(
                field,
                std::make_shared<Column>(
                        field.type(), 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED, block_config
                )
        );
    }

    for (auto i = 0u; i < num_columns; ++i) {
        auto& column = segment.column(i);
        details::visit_scalar(column.type(), [&column, &num_rows, &chunk_size](auto&& impl) {
            using TagType = std::decay_t<decltype(impl)>;
            using RawType = typename TagType::DataTypeTag::raw_type;
            allocate_and_fill_chunked_column<RawType>(column, num_rows, chunk_size);
        });
    }

    return segment;
}

namespace {
const auto kDynamicStringType = TypeDescriptor{DataType::UTF_DYNAMIC64, Dimension::Dim0};

// Converts a UTF_DYNAMIC64 source segment into dest's block starting at frame row first_row, as an Arrow read does
void convert_string_segment(
        const Column& source, Column& dest, std::string_view col_name, size_t first_row,
        const std::shared_ptr<StringPool>& string_pool, const ReadOptions& read_options, FrameTruncation truncate = {}
) {
    const auto dest_size = data_type_size(dest.type());
    const auto num_rows = source.row_count();
    auto field_wrapper = FieldWrapper(dest.type(), col_name);
    auto mapping = ColumnMapping(
            source.type(),
            dest.type(),
            field_wrapper.field(),
            dest_size,
            num_rows,
            first_row,
            dest_size * first_row,
            dest_size * num_rows,
            0
    );
    mapping.set_truncate(truncate);
    auto handler_data = std::any{};
    ArrowStringHandler().convert_type(source, dest, mapping, DecodePathData{}, handler_data, string_pool, read_options);
}

} // namespace

// Populates a column with strings as if using OutputFormat::ARROW. Assumes column is already allocated.
static void fill_chunked_string_column(
        Column& column, std::string_view col_name, size_t num_rows, size_t chunk_size,
        std::shared_ptr<StringPool> string_pool, const std::vector<std::string>& values, const ReadOptions& read_options
) {
    for (size_t first_row = 0; first_row < num_rows; first_row += chunk_size) {
        auto source = Column(kDynamicStringType, 0, AllocationType::DYNAMIC, Sparsity::NOT_PERMITTED);
        for (auto row = first_row; row < std::min(first_row + chunk_size, num_rows); ++row)
            source.push_back(string_pool->get(values[row]).offset());
        convert_string_segment(source, column, col_name, first_row, string_pool, read_options);
    }
}

TEST(ColumnMetadata, NonArrow) {
    proto::descriptors::NormalizationMetadata norm_meta;
    // Accessing like this sets the oneof to df
    norm_meta.mutable_df();
    ASSERT_FALSE(column_metadata(norm_meta, "col").has_value());
}

TEST(ColumnMetadata, MissingColumn) {
    proto::descriptors::NormalizationMetadata norm_meta;
    (*norm_meta.mutable_arrow()->mutable_columns())["col"] =
            proto::descriptors::NormalizationMetadata::Arrow::ColumnMeta();
    ASSERT_FALSE(column_metadata(norm_meta, "missing col").has_value());
}

TEST(ColumnMetadata, PresentColumn) {
    std::string tz{"Europe/Brussels"};
    proto::descriptors::NormalizationMetadata norm_meta;
    proto::descriptors::NormalizationMetadata::Arrow::ColumnMeta col_meta;
    col_meta.set_timezone(tz);
    (*norm_meta.mutable_arrow()->mutable_columns())["col"] = col_meta;
    auto new_col_meta = column_metadata(norm_meta, "col");
    ASSERT_TRUE(new_col_meta.has_value());
    ASSERT_TRUE(new_col_meta->has_timezone());
    ASSERT_EQ(new_col_meta->timezone(), tz);
}

TEST(ArrowRead, ZeroCopy) {
    size_t num_rows{10};
    uint8_t* data_ptr = get_detachable_allocator().allocate(sizeof(uint64_t) * num_rows);
    auto typed_ptr = reinterpret_cast<uint64_t*>(data_ptr);
    for (size_t idx = 0; idx < num_rows; ++idx) {
        typed_ptr[idx] = idx;
    }
    sparrow::u8_buffer<uint64_t> u8_buffer(typed_ptr, num_rows, get_detachable_allocator());
    sparrow::primitive_array<uint64_t> primitive_array(std::move(u8_buffer), num_rows);
    sparrow::array array{std::move(primitive_array)};
    auto arrow_structures = sparrow::get_arrow_structures(array);
    auto arrow_array_buffers = sparrow::get_arrow_array_buffers(*arrow_structures.first, *arrow_structures.second);
    const auto* roundtripped_ptr = reinterpret_cast<uint64_t*>(arrow_array_buffers.at(1).data<uint8_t>());
    // Verify zero-copy: the roundtripped pointer should be the same as the original
    ASSERT_EQ(roundtripped_ptr, typed_ptr);
    // Verify data integrity through the roundtripped pointer
    for (size_t idx = 0; idx < num_rows; ++idx) {
        ASSERT_EQ(roundtripped_ptr[idx], idx);
    }
}

TEST(ArrowRead, ColumnBasic) {
    const size_t num_rows = 100;
    const size_t chunk_size = 5;
    const size_t num_chunks = num_rows / chunk_size;
    auto column = Column(
            TypeDescriptor{DataType::FLOAT32, Dimension::Dim0}, 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED
    );
    allocate_and_fill_chunked_column<float>(column, num_rows, chunk_size);
    auto arrow_arrays = arrow_arrays_from_column(column, "col");
    EXPECT_EQ(arrow_arrays.size(), num_chunks);
    for (const auto& arr : arrow_arrays) {
        EXPECT_EQ(arr.name(), "col");
    }
    for (auto row = 0u; row < num_rows; ++row) {
        auto chunk = row / chunk_size;
        auto pos = row % chunk_size;
        EXPECT_EQ(std::get<sparrow::nullable<const float&>>(arrow_arrays[chunk][pos]).get(), static_cast<float>(row));
    }
}

class ArrowStringColumnRead : public testing::TestWithParam<ArrowOutputStringFormat> {
  public:
    ArrowOutputStringFormat output_string_format() { return GetParam(); }
};

TEST_P(ArrowStringColumnRead, Basic) {
    const size_t num_rows = 100;
    const size_t chunk_size = 5;
    const size_t num_chunks = num_rows / chunk_size;
    const std::vector<std::string> strings = {"test", "strings", "available", "!"};

    std::vector<std::string> column_values;
    column_values.reserve(num_rows);
    for (auto i = 0u; i < num_rows; ++i) {
        column_values.push_back(strings[i % strings.size()]);
    }

    // Populate string pool and column using arrow string handler
    auto pool = std::make_shared<StringPool>();
    auto handler = ArrowStringHandler();
    auto column_name = "col";
    auto read_options = ReadOptions();
    read_options.set_output_config(ArrowOutputConfig{.default_string_format_ = output_string_format()});
    auto [type_desc, block_config] = handler.output_type_and_block_config(
            TypeDescriptor{DataType::UTF_DYNAMIC64, Dimension::Dim0}, column_name, read_options
    );
    auto column = Column(type_desc, 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED, block_config);
    allocate_chunked_column(column, num_rows, chunk_size);
    fill_chunked_string_column(column, column_name, num_rows, chunk_size, pool, column_values, read_options);

    // Verify applying the string handler sets the correct external buffers
    for (auto chunk = 0u; chunk < num_chunks; ++chunk) {
        auto dest_size = data_type_size(type_desc);
        if (output_string_format() == ArrowOutputStringFormat::CATEGORICAL) {
            EXPECT_EQ(dest_size, 4); // We should be using 32-bit integer keys for categorical arrow

            // We should have attached offsets and string buffers to the corresponding offsets.
            auto offset = chunk * chunk_size * dest_size;
            EXPECT_TRUE(column.has_extra_buffer(offset, ExtraBufferType::OFFSET));
            EXPECT_TRUE(column.has_extra_buffer(offset, ExtraBufferType::STRING));
            auto& column_buffer = column.buffer();
            auto& offset_buffer = column.get_extra_buffer(offset, ExtraBufferType::OFFSET);
            auto& string_buffer = column.get_extra_buffer(offset, ExtraBufferType::STRING);

            for (auto row_in_chunk = 0u; row_in_chunk < chunk_size; ++row_in_chunk) {
                auto global_row = chunk * chunk_size + row_in_chunk;
                auto id = column_buffer.cast<int32_t>(global_row);
                auto offset_begin = offset_buffer.cast<int64_t>(id);
                auto str_size = offset_buffer.cast<int64_t>(id + 1) - offset_begin;
                auto str_in_column = std::string_view(
                        reinterpret_cast<char*>(string_buffer.bytes_at(offset_begin, str_size)), str_size
                );
                EXPECT_EQ(str_in_column, column_values[global_row]);
            }
        } else {
            // We should be using 64-bit offsets for LARGE_STRING and 32-bit offsets for SMALL_STRING
            details::visit_scalar(column.type(), [&](auto&& impl) {
                using TagType = std::decay_t<decltype(impl)>;
                if constexpr (is_sequence_type(TagType::DataTypeTag::data_type)) {
                    using RawType = typename TagType::DataTypeTag::raw_type;
                    auto expected_dest_size = output_string_format() == ArrowOutputStringFormat::LARGE_STRING ? 8 : 4;
                    EXPECT_EQ(dest_size, expected_dest_size);
                    EXPECT_EQ(sizeof(RawType), expected_dest_size);

                    // We should have attached only a string buffer to the corresponding offset because we're storing
                    // the offsets in the column buffer.
                    auto offset = chunk * chunk_size * dest_size;
                    EXPECT_FALSE(column.has_extra_buffer(offset, ExtraBufferType::OFFSET));
                    EXPECT_TRUE(column.has_extra_buffer(offset, ExtraBufferType::STRING));
                    auto& column_buffer = column.buffer();
                    auto column_chunk_ptr = reinterpret_cast<RawType*>(
                            column_buffer.bytes_at(chunk * chunk_size * dest_size, chunk_size * dest_size)
                    );
                    auto& string_buffer = column.get_extra_buffer(offset, ExtraBufferType::STRING);

                    for (auto row_in_chunk = 0u; row_in_chunk < chunk_size; ++row_in_chunk) {
                        auto global_row = chunk * chunk_size + row_in_chunk;
                        auto offset_begin = column_chunk_ptr[row_in_chunk];
                        auto str_size = column_chunk_ptr[row_in_chunk + 1] - offset_begin;
                        auto str_in_column = std::string_view(
                                reinterpret_cast<char*>(string_buffer.bytes_at(offset_begin, str_size)), str_size
                        );
                        EXPECT_EQ(str_in_column, column_values[global_row]);
                    }
                } else {
                    util::raise_rte("Unexpected non-string type");
                }
            });
        }
    }

    // Convert to arrow arrays
    auto arrow_arrays = arrow_arrays_from_column(column, column_name);

    // Verify the dict arrays
    EXPECT_EQ(arrow_arrays.size(), num_chunks);
    for (const auto& arr : arrow_arrays) {
        EXPECT_EQ(arr.name(), column_name);
    }
    for (auto row = 0u; row < num_rows; ++row) {
        auto chunk = row / chunk_size;
        auto pos = row % chunk_size;
        auto value = arrow_arrays[chunk][pos];
        EXPECT_TRUE(value.has_value());
        EXPECT_EQ(std::get<sparrow::nullable<std::string_view>>(value).get(), column_values[row]);
    }
}

namespace {
// Row `row` of a test string column; every third row is missing when sparse
std::optional<std::string> test_string(size_t row, bool sparse) {
    if (sparse && row % 3 == 1)
        return std::nullopt;
    return fmt::format("s{}", row % 211);
}

Column test_string_source_column(StringPool& pool, size_t num_rows, bool sparse) {
    auto column = Column(
            kDynamicStringType, 0, AllocationType::DYNAMIC, sparse ? Sparsity::PERMITTED : Sparsity::NOT_PERMITTED
    );
    for (size_t row = 0; row < num_rows; ++row) {
        if (auto value = test_string(row, sparse))
            column.set_scalar(static_cast<ssize_t>(row), pool.get(*value).offset());
    }
    column.set_row_data(static_cast<ssize_t>(num_rows) - 1);
    return column;
}

} // namespace

TEST_P(ArrowStringColumnRead, EndTruncatedSecondSegment) {
    // The read ends kRowsRead rows into the second segment. The truncation is in frame rows, but the second segment's
    // validity bitmap must cover only kRowsRead rows.
    constexpr size_t kFirstSegmentRows = 40'000;
    constexpr size_t kSecondSegmentRows = 30'000;
    // Not a multiple of 8, so the bitmap ends in a partial byte
    constexpr size_t kRowsRead = 10'003;
    const auto read_ends_in_second_segment = FrameTruncation{std::nullopt, kFirstSegmentRows + kRowsRead};
    auto read_options = ReadOptions();
    read_options.set_output_config(ArrowOutputConfig{.default_string_format_ = output_string_format()});
    auto [dest_type, block_config] =
            ArrowStringHandler().output_type_and_block_config(kDynamicStringType, "col", read_options);
    for (bool sparse : {false, true}) {
        SCOPED_TRACE(fmt::format("sparse {}", sparse));
        auto pool = std::make_shared<StringPool>();
        auto dest = Column(dest_type, 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED, block_config);
        allocate_chunked_column(dest, kFirstSegmentRows + kSecondSegmentRows, kFirstSegmentRows);
        auto first = test_string_source_column(*pool, kFirstSegmentRows, false);
        auto second = test_string_source_column(*pool, kSecondSegmentRows, sparse);
        convert_string_segment(first, dest, "col", 0, pool, read_options);
        convert_string_segment(second, dest, "col", kFirstSegmentRows, pool, read_options, read_ends_in_second_segment);

        const auto bitmap_offset = kFirstSegmentRows * data_type_size(dest_type);
        if (sparse) {
            ASSERT_TRUE(dest.has_extra_buffer(bitmap_offset, ExtraBufferType::BITMAP));
            EXPECT_EQ(
                    dest.get_extra_buffer(bitmap_offset, ExtraBufferType::BITMAP).bytes(),
                    bitset_packed_size_bytes(kRowsRead)
            );
        } else {
            EXPECT_FALSE(dest.has_extra_buffer(bitmap_offset, ExtraBufferType::BITMAP));
        }
        auto arrays = arrow_arrays_from_column(dest, "col");
        ASSERT_EQ(arrays.size(), 2);
        ASSERT_EQ(arrays[1].size(), kRowsRead);
        for (size_t row = 0; row < kRowsRead; ++row) {
            const auto expected = test_string(row, sparse);
            const auto value = arrays[1][row];
            ASSERT_EQ(value.has_value(), expected.has_value()) << "row " << row;
            if (expected)
                ASSERT_EQ(std::get<sparrow::nullable<std::string_view>>(value).get(), *expected) << "row " << row;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
        AllStringFormats, ArrowStringColumnRead,
        testing::Values(
                ArrowOutputStringFormat::CATEGORICAL, ArrowOutputStringFormat::LARGE_STRING,
                ArrowOutputStringFormat::SMALL_STRING
        )
);

namespace {
struct ArrowReadStore : TestStore {
  protected:
    std::string get_name() override { return "test.arrow_read"; }
};

// Few enough rows that each column of the written segment fits in one block before write_segment splits it
constexpr size_t kRowsPerSegment = 80;
constexpr size_t kNumSegments = 6;
constexpr size_t kNumRows = kRowsPerSegment * kNumSegments;
constexpr size_t kLastSegmentStart = kNumRows - kRowsPerSegment;

// Missing on every 7th row, except in the last segment, where only rows after the reads' end are missing
bool sparse_col_has_value(size_t row, size_t last_row_read) {
    return row < kLastSegmentStart ? row % 7 != 3 : row <= last_row_read || row % 2 == 0;
}

void write_segmented_symbol(version_store::PythonVersionStore& store, const StreamId& symbol, size_t last_row_read) {
    using SparseAggregator = stream::
            Aggregator<TimeseriesIndex, stream::DynamicSchema, stream::NeverSegmentPolicy, stream::SparseColumnPolicy>;
    const auto index = TimeseriesIndex::default_index();
    std::optional<SegmentInMemory> written;
    SparseAggregator aggregator(
            stream::DynamicSchema{index.create_stream_descriptor(symbol, {}), index},
            [&written](SegmentInMemory&& segment) { written = std::move(segment); }
    );
    for (size_t row = 0; row < kNumRows; ++row) {
        aggregator.start_row(timestamp(row))([&](auto& rb) {
            rb.set_scalar_by_name(std::string_view{"int_col"}, static_cast<int64_t>(row), DataType::INT64);
            if (sparse_col_has_value(row, last_row_read))
                rb.set_scalar_by_name(std::string_view{"sparse_col"}, static_cast<double>(row), DataType::FLOAT64);
        });
    }
    aggregator.commit();
    auto cfg = store.cfg();
    cfg.mutable_write_options()->set_segment_row_size(kRowsPerSegment);
    store.configure(std::move(cfg));
    store.write_segment(symbol, std::move(*written), false, version_store::Slicing::RowSlicing);
}
} // namespace

// Reads starting inside the first of 6 segments and ending inside the last, and checks every batch's values and
// validity bitmap
TEST_F(ArrowReadStore, ReadTruncatedAtBothEndsAcrossSegments) {
    constexpr size_t kFirstRow = 17;
    constexpr size_t kLastRow = kNumRows - 23;
    const StreamId symbol{"truncated_at_both_ends"};
    write_segmented_symbol(*test_store_, symbol, kLastRow);
    register_arrow_handler_data_factory();
    register_arrow_timestamp_type();
    ReadOptions read_options;
    read_options.set_dynamic_schema(true);
    read_options.set_output_config(ArrowOutputConfig{});
    for (bool use_date_range : {true, false}) {
        SCOPED_TRACE(fmt::format("use_date_range {}", use_date_range));
        auto read_query = std::make_shared<pipelines::ReadQuery>();
        if (use_date_range)
            read_query->index_range = IndexRange(timestamp(kFirstRow), timestamp(kLastRow));
        else
            read_query->row_range = pipelines::RowRange(kFirstRow, kLastRow + 1);
        auto handler_data =
                std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::ARROW));
        auto read_result = test_store_->read_dataframe_version(
                symbol, pipelines::VersionQuery{}, read_query, read_options, handler_data
        );
        const auto& batches = std::get<ArrowOutputFrame>(read_result.frame_data).data_;
        ASSERT_EQ(batches.size(), kNumSegments);
        size_t row = kFirstRow;
        for (size_t batch_idx = 0; batch_idx < batches.size(); ++batch_idx) {
            const auto& batch = batches[batch_idx];
            const auto& int_col = batch.get_column("int_col");
            const auto& sparse_col = batch.get_column("sparse_col");
            const auto rows_in_batch = int_col.size();
            ASSERT_EQ(sparse_col.size(), rows_in_batch);
            for (size_t pos = 0; pos < rows_in_batch; ++pos, ++row) {
                ASSERT_EQ(std::get<sparrow::nullable<const int64_t&>>(int_col[pos]).get(), static_cast<int64_t>(row));
                const auto value = std::get<sparrow::nullable<const double&>>(sparse_col[pos]);
                ASSERT_EQ(value.has_value(), sparse_col_has_value(row, kLastRow)) << "row " << row;
                if (value.has_value())
                    ASSERT_EQ(value.get(), static_cast<double>(row)) << "row " << row;
            }
        }
        ASSERT_EQ(row, kLastRow + 1);
        const auto& last_sparse_col = batches.back().get_column("sparse_col");
        EXPECT_EQ(sparrow::detail::array_access::get_arrow_proxy(last_sparse_col).array().buffers[0], nullptr);
    }
}

TEST(ArrowRead, ConvertSegmentBasic) {
    const auto num_rows = 100u;
    const auto chunk_size = 10u;
    const auto num_chunks = num_rows / chunk_size;
    const auto fields = std::array{
            scalar_field(DataType::UINT8, "smallints"),
            scalar_field(DataType::INT64, "bigints"),
            scalar_field(DataType::FLOAT64, "floats"),
    };
    auto segment = get_detachable_segment(fields, num_rows, chunk_size, ReadOptions{});
    // Verify the index column has the expected number of chunks
    EXPECT_EQ(segment.column(0u).num_blocks(), num_chunks);

    proto::descriptors::NormalizationMetadata norm_meta;
    auto arrow_data = segment_to_arrow_data(segment, norm_meta);
    // We expect to see num_chunks record batches
    EXPECT_EQ(arrow_data.size(), num_chunks);
    for (const auto& record_batch : arrow_data) {
        auto names = record_batch.names();
        auto columns = record_batch.columns();
        // Each record batch should have all columns for the row range (including the index)
        EXPECT_EQ(names.size(), fields.size() + 1);
        EXPECT_EQ(columns.size(), fields.size() + 1);
        EXPECT_EQ(names[0], "time");
        EXPECT_EQ(columns[0].data_type(), sparrow::data_type::TIMESTAMP_NANOSECONDS);
        EXPECT_EQ(names[1], "smallints");
        EXPECT_EQ(columns[1].data_type(), sparrow::data_type::UINT8);
        EXPECT_EQ(names[2], "bigints");
        EXPECT_EQ(columns[2].data_type(), sparrow::data_type::INT64);
        EXPECT_EQ(names[3], "floats");
        EXPECT_EQ(columns[3].data_type(), sparrow::data_type::DOUBLE);
        for (const auto& col : columns) {
            EXPECT_EQ(col.size(), chunk_size);
        }
    }
}

TEST(ArrowRead, ConvertSegmentWithTimezones) {
    const auto num_rows = 100u;
    const auto chunk_size = 10u;
    const auto num_chunks = num_rows / chunk_size;
    const auto fields = std::array{
            scalar_field(DataType::NANOSECONDS_UTC64, "col_with_tz"),
            scalar_field(DataType::NANOSECONDS_UTC64, "col_without_tz"),
    };
    auto segment = get_detachable_segment(fields, num_rows, chunk_size, ReadOptions{});
    // Verify the index column has the expected number of chunks
    EXPECT_EQ(segment.column(0u).num_blocks(), num_chunks);

    std::string tz_str{"Europe/Amsterdam"};
    proto::descriptors::NormalizationMetadata norm_meta;
    proto::descriptors::NormalizationMetadata::Arrow::ColumnMeta column_meta;
    column_meta.set_timezone(tz_str);
    (*norm_meta.mutable_arrow()->mutable_columns())["col_with_tz"] = column_meta;
    auto arrow_data = segment_to_arrow_data(segment, norm_meta);
    // We expect to see num_chunks record batches
    EXPECT_EQ(arrow_data.size(), num_chunks);
    for (const auto& record_batch : arrow_data) {
        auto names = record_batch.names();
        auto columns = record_batch.columns();
        // Each record batch should have all columns for the row range (including the index)
        EXPECT_EQ(names.size(), fields.size() + 1);
        EXPECT_EQ(columns.size(), fields.size() + 1);
        EXPECT_EQ(names[0], "time");
        EXPECT_EQ(columns[0].data_type(), sparrow::data_type::TIMESTAMP_NANOSECONDS);
        const date::time_zone* dtz = sparrow::get_timezone(sparrow::detail::array_access::get_arrow_proxy(columns[0]));
        ASSERT_TRUE(dtz == nullptr);
        EXPECT_EQ(names[1], "col_with_tz");
        EXPECT_EQ(columns[1].data_type(), sparrow::data_type::TIMESTAMP_NANOSECONDS);
        const auto& proxy = sparrow::detail::array_access::get_arrow_proxy(columns[1]);
        EXPECT_EQ(std::string{proxy.format()}, std::string{"tsn:"} + tz_str);
        dtz = sparrow::get_timezone(proxy);
        ASSERT_FALSE(dtz == nullptr);
        // The zone's name is OS-dependent for a link like Amsterdam, so check its offsets instead
        const date::sys_days summer{date::year{2025} / 7 / 15};
        EXPECT_EQ(dtz->get_info(summer).offset, std::chrono::hours{2});
        // conda-forge's date ignores the POSIX TZ footer of conda-forge's slim tzdata files, so offsets after the last
        // explicit transition (1996 for Amsterdam) are wrong. ArcticDB stores only the zone name, so Python output
        // read through pyarrow, polars or pandas is unaffected.
#ifndef ARCTICDB_USING_CONDA
        const date::sys_days winter{date::year{2025} / 1 / 15};
        EXPECT_EQ(dtz->get_info(winter).offset, std::chrono::hours{1});
#endif
        EXPECT_EQ(names[2], "col_without_tz");
        EXPECT_EQ(columns[2].data_type(), sparrow::data_type::TIMESTAMP_NANOSECONDS);
        dtz = sparrow::get_timezone(sparrow::detail::array_access::get_arrow_proxy(columns[2]));
        ASSERT_TRUE(dtz == nullptr);
        for (const auto& col : columns) {
            EXPECT_EQ(col.size(), chunk_size);
        }
    }
}

static void assert_arrow_string_array_as_expected(const sparrow::array& arr, const std::span<std::string>& expected) {
    EXPECT_EQ(arr.size(), expected.size());
    for (auto i = 0u; i < arr.size(); i++) {
        const auto value = std::get<sparrow::nullable<std::string_view>>(arr[i]);
        EXPECT_TRUE(value.has_value());
        EXPECT_EQ(value.get(), std::string_view(expected[i]));
    }
}

TEST(ArrowRead, ConvertSegmentMultipleStringColumns) {
    const auto num_rows = 100u;
    const size_t chunk_size = 19u;
    const auto num_chunks = num_rows / chunk_size + (num_rows % chunk_size != 0);
    const auto fields = std::array{
            scalar_field(DataType::FLOAT64, "floats"),
            scalar_field(DataType::UTF_DYNAMIC64, "str_1"),
            scalar_field(DataType::UTF_DYNAMIC64, "str_2"),
    };
    // We populate string columns so they have 30 different and 70 common strings.
    const auto str_id_offset = 30u;
    std::vector<std::vector<std::string>> string_values(2);
    for (auto row = 0u; row < num_rows; ++row) {
        string_values[0].emplace_back(fmt::format("string_{}", row));
        string_values[1].emplace_back(fmt::format("string_{}", str_id_offset + row));
    }
    auto read_options = ReadOptions();
    auto per_column_string_format =
            std::unordered_map<std::string, ArrowOutputStringFormat>{{"str_2", ArrowOutputStringFormat::LARGE_STRING}};
    read_options.set_output_config(ArrowOutputConfig{
            .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
            .per_column_string_format_ = per_column_string_format
    });
    auto segment = get_detachable_segment(fields, num_rows, chunk_size, read_options);
    auto string_pool = std::make_shared<StringPool>();
    fill_chunked_string_column(
            segment.column(2u), "str_1", num_rows, chunk_size, string_pool, string_values[0], read_options
    );
    fill_chunked_string_column(
            segment.column(3u), "str_2", num_rows, chunk_size, string_pool, string_values[1], read_options
    );
    segment.set_string_pool(string_pool);

    // Convert to arrow
    proto::descriptors::NormalizationMetadata norm_meta;
    auto arrow_data = segment_to_arrow_data(segment, norm_meta);
    EXPECT_EQ(arrow_data.size(), num_chunks);
    for (auto i = 0u; i < num_chunks; ++i) {
        auto row_count = std::min(chunk_size, num_rows - i * chunk_size);
        const auto& record_batch = (arrow_data)[i];
        auto names = record_batch.names();
        auto columns = record_batch.columns();
        // Each record batch should have all columns for the row range (including the index)
        EXPECT_EQ(names.size(), fields.size() + 1);
        EXPECT_EQ(columns.size(), fields.size() + 1);
        EXPECT_EQ(names[0], "time");
        EXPECT_EQ(columns[0].data_type(), sparrow::data_type::TIMESTAMP_NANOSECONDS);
        EXPECT_EQ(names[1], "floats");
        EXPECT_EQ(columns[1].data_type(), sparrow::data_type::DOUBLE);
        EXPECT_EQ(names[2], "str_1");
        EXPECT_EQ(columns[2].data_type(), sparrow::data_type::INT32); // The dict array keys are INT32s
        assert_arrow_string_array_as_expected(
                columns[2], std::span(string_values[0]).subspan(i * chunk_size, row_count)
        );
        EXPECT_EQ(names[3], "str_2");
        EXPECT_EQ(columns[3].data_type(), sparrow::data_type::LARGE_STRING); // The offset values are INT64s
        assert_arrow_string_array_as_expected(
                columns[3], std::span(string_values[1]).subspan(i * chunk_size, row_count)
        );
        for (const auto& col : columns) {
            EXPECT_EQ(col.size(), row_count);
        }
    }
}

struct TimestampConvertParam {
    std::string name;
    bool sparse;
    bool has_nats;
    size_t source_chunk_size; // 0 = single block, >0 = multi-block with this chunk size
};

class ArrowTimestampConvert : public testing::TestWithParam<TimestampConvertParam> {
  public:
    static constexpr size_t num_rows = 100;
    ArrowTimestampHandler handler;
    TypeDescriptor source_type = make_scalar_type(DataType::NANOSECONDS_UTC64);
    TypeDescriptor dest_type;
    DetachableBlockConfig block_config;
    size_t dest_size;
    ReadOptions read_options;

    ArrowTimestampConvert() {
        read_options.set_output_config(ArrowOutputConfig{});
        std::tie(dest_type, block_config) = handler.output_type_and_block_config(source_type, "ts", read_options);
        dest_size = data_type_size(dest_type);
    }
};

TEST_P(ArrowTimestampConvert, NullPositions) {
    const auto& p = GetParam();
    auto sparsity = p.sparse ? Sparsity::PERMITTED : Sparsity::NOT_PERMITTED;
    bool multi_block = p.source_chunk_size > 0;

    // Build values and expected validity
    std::vector<timestamp> values(num_rows);
    std::vector<bool> expected_valid(num_rows, !p.sparse);
    for (size_t i = 0; i < num_rows; ++i) {
        if (p.sparse && i % 3 != 0)
            continue;
        bool is_nat = p.has_nats && (i % 10 == 0);
        values[i] = is_nat ? NaT : static_cast<timestamp>(i);
        expected_valid[i] = !is_nat;
    }

    // Build source column
    auto source = [&]() {
        if (multi_block) {
            auto col = Column(source_type, 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED);
            allocate_and_fill_chunked_column<timestamp>(
                    col, num_rows, p.source_chunk_size, std::span<timestamp>(values)
            );
            return col;
        }
        auto col = Column(source_type, num_rows, AllocationType::DYNAMIC, sparsity);
        for (size_t i = 0; i < num_rows; ++i) {
            if (p.sparse && i % 3 != 0)
                continue;
            col.set_scalar(i, values[i]);
        }
        return col;
    }();
    if (multi_block) {
        ASSERT_GT(source.num_blocks(), 1u);
    }

    // Run convert_type
    auto dest = Column(dest_type, 0, AllocationType::DETACHABLE, Sparsity::NOT_PERMITTED, block_config);
    allocate_chunked_column(dest, num_rows, num_rows);
    auto field_wrapper = FieldWrapper(dest_type, "ts");
    auto mapping = ColumnMapping(
            source_type, dest_type, field_wrapper.field(), dest_size, num_rows, 0, 0, dest_size * num_rows, 0
    );
    auto handler_data = std::any{};
    auto string_pool = std::make_shared<StringPool>();
    handler.convert_type(source, dest, mapping, DecodePathData{}, handler_data, string_pool, read_options);

    // Verify
    bool has_any_nulls = std::ranges::any_of(expected_valid, [](bool v) { return !v; });
    EXPECT_EQ(dest.has_extra_buffer(0, ExtraBufferType::BITMAP), has_any_nulls);
    auto arrays = arrow_arrays_from_column(dest, "ts");
    ASSERT_EQ(arrays.size(), 1);
    for (size_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(arrays[0][i].has_value(), expected_valid[i]);
    }
}

INSTANTIATE_TEST_SUITE_P(
        AllCases, ArrowTimestampConvert,
        testing::Values(
                TimestampConvertParam{"DenseNoNats", false, false, 0},
                TimestampConvertParam{"DenseWithNats", false, true, 0},
                TimestampConvertParam{"SparseWithNats", true, true, 0},
                TimestampConvertParam{"MultiBlockDenseNoNats", false, false, 25},
                TimestampConvertParam{"MultiBlockDenseWithNats", false, true, 25}
        ),
        [](const auto& info) { return info.param.name; }
);

TEST(ModifyArrowOutputConfigFromNormMeta, NonArrowNormMeta) {
    proto::descriptors::NormalizationMetadata norm_meta;
    // Accessing like this sets the oneof to df
    norm_meta.mutable_df();

    // Unspecified -> large string
    ArrowOutputConfig arrow_output_config{.per_column_string_format_ = {{"col", ArrowOutputStringFormat::UNSPECIFIED}}};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("col"), ArrowOutputStringFormat::LARGE_STRING);

    // Specified default/unspecified per-column makes per-column match the default
    arrow_output_config = ArrowOutputConfig{
            .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
            .per_column_string_format_ = {{"col", ArrowOutputStringFormat::UNSPECIFIED}}
    };
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::CATEGORICAL);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("col"), ArrowOutputStringFormat::CATEGORICAL);

    // Unspecified default/specified per-column makes the default large string, doesn't change the per-column
    arrow_output_config =
            ArrowOutputConfig{.per_column_string_format_ = {{"col", ArrowOutputStringFormat::CATEGORICAL}}};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("col"), ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ModifyArrowOutputConfigFromNormMeta, ArrowNormMeta) {
    proto::descriptors::NormalizationMetadata norm_meta;
    proto::descriptors::NormalizationMetadata::Arrow::ColumnMeta column_meta;
    column_meta.set_string_format(proto::descriptors::LARGE_STRING);
    (*norm_meta.mutable_arrow()->mutable_columns())["large string"] = column_meta;
    column_meta.set_string_format(proto::descriptors::SMALL_STRING);
    (*norm_meta.mutable_arrow()->mutable_columns())["small string"] = column_meta;
    column_meta.set_string_format(proto::descriptors::CATEGORICAL);
    (*norm_meta.mutable_arrow()->mutable_columns())["categorical"] = column_meta;

    // Default unspecified takes all values from norm meta and sets default to large string
    ArrowOutputConfig arrow_output_config{};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("large string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::SMALL_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // With Polars, default unspecified takes all values from norm meta but mapping small string to large string and
    // sets default to large string
    arrow_output_config = ArrowOutputConfig{.output_format = ArrowOutputFormat::POLARS};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("large string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // Default unspecified and a per-column unspecified takes all values from norm meta and sets default to large string
    arrow_output_config =
            ArrowOutputConfig{.per_column_string_format_ = {{"small string", ArrowOutputStringFormat::UNSPECIFIED}}};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("large string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::SMALL_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // Default unspecified and a per-column override takes all values from norm meta except per-column overrides and
    // sets default to large string
    arrow_output_config =
            ArrowOutputConfig{.per_column_string_format_ = {{"small string", ArrowOutputStringFormat::CATEGORICAL}}};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("large string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::CATEGORICAL);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // Default specified and a per-column override leave arrow output config unchanged
    arrow_output_config = ArrowOutputConfig{
            .default_string_format_ = ArrowOutputStringFormat::SMALL_STRING,
            .per_column_string_format_ = {{"small string", ArrowOutputStringFormat::CATEGORICAL}}
    };
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::SMALL_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::CATEGORICAL);

    // Default specified and a per-column override to unspecified sets the per-column unspecified from the norm meta
    arrow_output_config = ArrowOutputConfig{
            .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
            .per_column_string_format_ = {{"small string", ArrowOutputStringFormat::UNSPECIFIED}}
    };
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::CATEGORICAL);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::SMALL_STRING);

    // Default unspecified and a per-column override of a column not in norm meta maintains the override
    arrow_output_config =
            ArrowOutputConfig{.per_column_string_format_ = {{"new", ArrowOutputStringFormat::CATEGORICAL}}};
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("large string"), ArrowOutputStringFormat::LARGE_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("small string"), ArrowOutputStringFormat::SMALL_STRING);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("categorical"), ArrowOutputStringFormat::CATEGORICAL);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("new"), ArrowOutputStringFormat::CATEGORICAL);

    // Default specified and a per-column override to unspecified of a column not in norm meta uses the default
    arrow_output_config = ArrowOutputConfig{
            .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
            .per_column_string_format_ = {{"new", ArrowOutputStringFormat::UNSPECIFIED}}
    };
    modify_arrow_output_config_from_norm_meta(norm_meta, arrow_output_config);
    ASSERT_EQ(arrow_output_config.default_string_format_, ArrowOutputStringFormat::CATEGORICAL);
    ASSERT_EQ(arrow_output_config.per_column_string_format_.at("new"), ArrowOutputStringFormat::CATEGORICAL);
}

namespace {

ReadOptions auto_read_options() {
    ReadOptions read_options;
    read_options.set_output_config(AutoOutputConfig{
            PandasOutputConfig{PandasStringFormat::OBJECT_WITH_NANS_ONLY},
            ArrowOutputConfig{.default_string_format_ = ArrowOutputStringFormat::CATEGORICAL}
    });
    return read_options;
}

ArrowOutputFormat output_library(
        const ReadOptions& read_options, const proto::descriptors::NormalizationMetadata& norm
) {
    return std::get<ArrowOutputConfig>(read_options.output_config_for_frame(norm)).output_format;
}

} // namespace

TEST(ModifyReadOptionsFromNormMeta, AutoFormat) {
    const auto read_options = auto_read_options();

    proto::descriptors::NormalizationMetadata arrow_norm_meta;
    arrow_norm_meta.mutable_arrow()->set_source_format(proto::descriptors::NormalizationMetadata::Arrow::PYARROW);
    ASSERT_TRUE(std::holds_alternative<ArrowOutputConfig>(read_options.output_config_for_frame(arrow_norm_meta)));
    const auto arrow_read_options = version_store::modify_read_options_from_norm_meta(arrow_norm_meta, read_options);
    EXPECT_EQ(arrow_read_options.arrow_output_config().output_format, ArrowOutputFormat::PYARROW);
    EXPECT_EQ(arrow_read_options.arrow_output_config().default_string_format_, ArrowOutputStringFormat::CATEGORICAL);

    proto::descriptors::NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    ASSERT_TRUE(std::holds_alternative<PandasOutputConfig>(read_options.output_config_for_frame(pandas_norm_meta)));
    const auto pandas_read_options = version_store::modify_read_options_from_norm_meta(pandas_norm_meta, read_options);
    ASSERT_TRUE(std::holds_alternative<PandasOutputConfig>(pandas_read_options.output_config()));
    EXPECT_EQ(
            std::get<PandasOutputConfig>(pandas_read_options.output_config()).default_string_format_,
            PandasStringFormat::OBJECT_WITH_NANS_ONLY
    );
}

TEST(ArrowOutputConfigForFrame, AutoOutputsPandasDataAsPolars) {
    using Arrow = proto::descriptors::NormalizationMetadata::Arrow;
    const auto read_options = auto_read_options();
    proto::descriptors::NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    const auto pandas_config =
            std::get<ArrowOutputConfig>(read_options.arrow_output_config_for_frame(pandas_norm_meta));
    EXPECT_EQ(pandas_config.output_format, ArrowOutputFormat::POLARS);
    EXPECT_EQ(pandas_config.default_string_format_, ArrowOutputStringFormat::CATEGORICAL);

    proto::descriptors::NormalizationMetadata pyarrow_norm_meta;
    pyarrow_norm_meta.mutable_arrow()->set_source_format(Arrow::PYARROW);
    EXPECT_EQ(
            std::get<ArrowOutputConfig>(read_options.arrow_output_config_for_frame(pyarrow_norm_meta)).output_format,
            ArrowOutputFormat::PYARROW
    );
}

TEST(ModifyReadOptionsFromNormMeta, CallerOptionsUnchanged) {
    proto::descriptors::NormalizationMetadata norm_meta;
    auto& arrow = *norm_meta.mutable_arrow();
    arrow.set_source_format(proto::descriptors::NormalizationMetadata::Arrow::PYARROW);
    (*arrow.mutable_columns())["col"].set_string_format(proto::descriptors::SMALL_STRING);

    ReadOptions explicit_arrow;
    explicit_arrow.set_output_config(ArrowOutputConfig{});
    const auto resolved_explicit = version_store::modify_read_options_from_norm_meta(norm_meta, explicit_arrow);
    EXPECT_EQ(resolved_explicit.arrow_output_config().default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(explicit_arrow.arrow_output_config().default_string_format_, ArrowOutputStringFormat::UNSPECIFIED);
    EXPECT_TRUE(explicit_arrow.arrow_output_config().per_column_string_format_.empty());

    const auto auto_options = auto_read_options();
    const auto resolved_auto = version_store::modify_read_options_from_norm_meta(norm_meta, auto_options);
    EXPECT_TRUE(std::holds_alternative<ArrowOutputConfig>(resolved_auto.output_config()));
    EXPECT_TRUE(std::holds_alternative<AutoOutputConfig>(auto_options.output_config()));
    EXPECT_TRUE(std::get<AutoOutputConfig>(auto_options.output_config()).arrow_.per_column_string_format_.empty());
}

TEST(OutputConfigForFrame, AutoLibraryFromSourceFormat) {
    using Arrow = proto::descriptors::NormalizationMetadata::Arrow;
    const auto read_options = auto_read_options();
    proto::descriptors::NormalizationMetadata norm_meta;
    auto& arrow = *norm_meta.mutable_arrow();

    arrow.set_source_format(Arrow::POLARS);
    EXPECT_EQ(output_library(read_options, norm_meta), ArrowOutputFormat::POLARS);
    arrow.set_source_format(Arrow::PYARROW);
    EXPECT_EQ(output_library(read_options, norm_meta), ArrowOutputFormat::PYARROW);

    arrow.set_source_format(Arrow::UNKNOWN_SOURCE_FORMAT);
    EXPECT_EQ(output_library(read_options, norm_meta), ArrowOutputFormat::POLARS);
    arrow.set_one_dimensional(true);
    EXPECT_EQ(output_library(read_options, norm_meta), ArrowOutputFormat::POLARS);
}

TEST(OutputConfigForFrame, AutoPromotesSmallStringForPolars) {
    using Arrow = proto::descriptors::NormalizationMetadata::Arrow;
    ReadOptions read_options;
    read_options.set_output_config(AutoOutputConfig{
            PandasOutputConfig{},
            ArrowOutputConfig{
                    .default_string_format_ = ArrowOutputStringFormat::SMALL_STRING,
                    .per_column_string_format_ = {{"col", ArrowOutputStringFormat::SMALL_STRING}}
            }
    });
    proto::descriptors::NormalizationMetadata norm_meta;

    norm_meta.mutable_arrow()->set_source_format(Arrow::POLARS);
    const auto polars = std::get<ArrowOutputConfig>(read_options.output_config_for_frame(norm_meta));
    EXPECT_EQ(polars.default_string_format_, ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(polars.per_column_string_format_.at("col"), ArrowOutputStringFormat::LARGE_STRING);

    norm_meta.mutable_arrow()->set_source_format(Arrow::PYARROW);
    const auto pyarrow = std::get<ArrowOutputConfig>(read_options.output_config_for_frame(norm_meta));
    EXPECT_EQ(pyarrow.default_string_format_, ArrowOutputStringFormat::SMALL_STRING);
    EXPECT_EQ(pyarrow.per_column_string_format_.at("col"), ArrowOutputStringFormat::SMALL_STRING);
}

TEST(OutputConfigForFrame, ExplicitFormatIsUnchanged) {
    ReadOptions read_options;
    read_options.set_output_config(ArrowOutputConfig{.output_format = ArrowOutputFormat::PYARROW});
    proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_arrow()->set_source_format(proto::descriptors::NormalizationMetadata::Arrow::POLARS);
    EXPECT_EQ(output_library(read_options, norm_meta), ArrowOutputFormat::PYARROW);
}

TEST(OutputConfigForFrame, UnresolvedAutoRaisesWhenDecoding) {
    const auto read_options = auto_read_options();
    EXPECT_THROW(
            std::ignore = read_options.output_format_for_column_type(make_scalar_type(DataType::UTF_DYNAMIC64)),
            ArcticException
    );
}
