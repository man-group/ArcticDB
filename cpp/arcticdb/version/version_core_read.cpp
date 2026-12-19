/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_core_internal.hpp>

#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/async/tasks.hpp>
#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/pipeline/column_mapping.hpp>
#include <arcticdb/pipeline/column_stats_filter.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/read_frame.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/read_pipeline.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/stream/incompletes.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/bitset.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/util/decode_path_data.hpp>
#include <arcticdb/version/version_utils.hpp>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;
namespace ranges = std::ranges;

namespace {

void add_index_columns_to_query(const ReadQuery& read_query, const FrameSchema& schema) {
    if (read_query.columns.has_value()) {
        auto index_columns = stream::get_index_columns_from_descriptor(schema);
        if (index_columns.empty())
            return;

        std::vector<std::string> index_columns_to_add;
        for (const auto& index_column : index_columns) {
            if (ranges::find(*read_query.columns, index_column) == std::end(*read_query.columns))
                index_columns_to_add.emplace_back(index_column);
        }
        read_query.columns->insert(
                std::begin(*read_query.columns), std::begin(index_columns_to_add), std::end(index_columns_to_add)
        );
    }
}

} // namespace

static folly::Future<ReadVersionOutput> read_multi_key(
        const std::shared_ptr<Store>& store, const ReadOptions& read_options, const SegmentInMemory& index_key_seg,
        std::shared_ptr<std::any> handler_data, AtomKey&& key
) {
    std::vector<AtomKey> keys;
    keys.reserve(index_key_seg.row_count());
    for (size_t idx = 0; idx < index_key_seg.row_count(); idx++) {
        keys.emplace_back(read_key_row(index_key_seg, static_cast<ssize_t>(idx)));
    }

    AtomKey dup{keys[0]};
    VersionedItem versioned_item{std::move(dup)};
    TimeseriesDescriptor multi_key_desc{index_key_seg.index_descriptor()};

    return read_frame_for_version(
                   store, versioned_item, std::make_shared<ReadQuery>(), read_options, std::move(handler_data)
    )
            .thenValue([multi_key_desc = std::move(multi_key_desc),
                        keys = std::move(keys),
                        key = std::move(key)](ReadVersionOutput&& read_version_output) mutable {
                multi_key_desc.mutable_proto().mutable_normalization()->CopyFrom(
                        read_version_output.frame_and_descriptor_.desc_.proto().normalization()
                );
                read_version_output.frame_and_descriptor_.desc_ = std::move(multi_key_desc);
                read_version_output.frame_and_descriptor_.keys_ = std::move(keys);
                read_version_output.versioned_item_ = VersionedItem(std::move(key));
                return std::move(read_version_output);
            });
}

void add_index_columns_to_query(const ReadQuery& read_query, const TimeseriesDescriptor& desc) {
    return add_index_columns_to_query(read_query, schema_from_tsd(desc));
}

static FrameAndDescriptor read_segment_impl(const std::shared_ptr<Store>& store, const VariantKey& key) {
    auto seg = store->read_compressed_sync(key).segment_ptr();
    return frame_and_descriptor_from_segment(decode_segment(*seg, AllocationType::DETACHABLE));
}

FrameAndDescriptor read_index_impl(const std::shared_ptr<Store>& store, const VersionedItem& version) {
    return read_segment_impl(store, version.key_);
}

static std::optional<index::IndexSegmentReader> get_index_segment_reader(
        const std::shared_ptr<PipelineContext>& pipeline_context, std::pair<VariantKey, SegmentInMemory>&& index_key_seg
) {
    if (variant_key_type(index_key_seg.first) == KeyType::MULTI_KEY) {
        pipeline_context->multi_key_ = std::move(index_key_seg.second);
        return std::nullopt;
    }
    return std::make_optional<index::IndexSegmentReader>(std::move(index_key_seg.second));
}

static void check_can_read_index_only_if_required(
        const index::IndexSegmentReader& index_segment_reader, const ReadQuery& read_query
) {
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !(index_segment_reader.tsd().proto().normalization().has_custom() && read_query.columns &&
              read_query.columns->empty()),
            "Reading the index column is not supported when recursive or custom normalizers are used."
    );
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !(index_segment_reader.is_pickled() && read_query.columns && read_query.columns->empty()),
            "Reading index columns is not supported with pickled data."
    );
}

static void check_multi_key_is_not_index_only(const PipelineContext& pipeline_context, const ReadQuery& read_query) {
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !read_query.columns || (!pipeline_context.only_index_columns_selected() && !read_query.columns->empty()),
            "Reading the index column is not supported when recursive or custom normalizers are used."
    );
}

static void check_can_perform_processing(
        const std::shared_ptr<PipelineContext>& pipeline_context, const ReadQuery& read_query
) {
    if (pipeline_context->multi_key_) {
        check_multi_key_is_not_index_only(*pipeline_context, read_query);
    }

    const bool is_query_empty = (!read_query.columns && !read_query.has_row_filtering() && read_query.clauses_.empty());
    const bool is_pickled = pipeline_context->has_normalization() && pipeline_context->is_pickled();
    const bool is_numpy_array = pipeline_context->has_normalization() && pipeline_context->is_numpy_array();
    // We do not support processing over numpy arrays in general, but compact_data (either directly, or via the
    // compact_data argument to append) must work with numpy arrays as well as Series/DataFrames
    const bool is_compaction =
            !read_query.clauses_.empty() && folly::poly_type(*read_query.clauses_.front()) == typeid(CompactDataClause);
    // Reject any filtering of unfilterable data before validating the query itself, so the caller always gets the
    // dedicated error code rather than an incidental complaint (e.g. a non-timestamp index for a date_range read).
    if (!is_query_empty) {
        if (pipeline_context->multi_key_) {
            schema::raise<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
                    "Cannot perform processing such as row/column filtering, projection, aggregation, resampling, "
                    "etc.. on recursively normalized data"
            );
        } else if (is_numpy_array && !is_compaction) {
            schema::raise<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_NUMPY_ARRAY>(
                    "Cannot perform processing such as row/column filtering, projection, aggregation, resampling, "
                    "etc.. on numpy array"
            );
        } else if (is_pickled && !is_compaction) {
            schema::raise<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA>(
                    "Cannot perform processing such as row/column filtering, projection, aggregation, resampling, "
                    "etc.. on pickled data"
            );
        }
    }

    if (pipeline_context->has_on_disk_descriptor()) {
        schema::check<ErrorCode::E_UNSUPPORTED_INDEX_TYPE>(
                pipeline_context->on_disk_descriptor().index().type() == IndexDescriptor::Type::TIMESTAMP ||
                        !read_query.index_range.has_value(),
                "Cannot apply date range filter to symbol with non-timestamp index"
        );
        const auto sorted_value = pipeline_context->on_disk_descriptor().sorted();
        sorting::check<ErrorCode::E_UNSORTED_DATA>(
                sorted_value == SortedValue::UNKNOWN || sorted_value == SortedValue::ASCENDING ||
                        !read_query.index_range.has_value(),
                "When filtering data using date_range, the symbol must be sorted in ascending order. ArcticDB believes "
                "it is not sorted in ascending order and cannot therefore filter the data using date_range."
        );
    }
}

namespace detail {

void read_indexed_keys_to_pipeline(
        const std::shared_ptr<PipelineContext>& pipeline_context, ReadQuery& read_query,
        const ReadOptions& read_options, IndexInformation& index_information
) {
    auto maybe_reader = get_index_segment_reader(pipeline_context, std::move(index_information.index_));
    if (!maybe_reader) {
        check_can_perform_processing(pipeline_context, read_query);
        return;
    }

    auto index_segment_reader = std::move(*maybe_reader);
    ARCTICDB_DEBUG(log::version(), "Read index segment with {} keys", index_segment_reader.size());
    check_can_read_index_only_if_required(index_segment_reader, read_query);
    add_index_columns_to_query(read_query, index_segment_reader.tsd());

    const auto& tsd = index_segment_reader.tsd();
    read_query.convert_to_unsigned_row_range(static_cast<int64_t>(tsd.total_rows()));
    const bool bucketize_dynamic = index_segment_reader.bucketize_dynamic();
    pipeline_context->set_on_disk_descriptor(tsd.as_stream_descriptor());

    const bool dynamic_schema = opt_false(read_options.dynamic_schema());
    auto queries =
            get_column_bitset_and_query_functions(read_query, pipeline_context, dynamic_schema, bucketize_dynamic);

    if (index_information.column_stats_.has_value()) {
        auto& [data, query_metadata] = *index_information.column_stats_;
        queries.push_back(create_column_stats_filter(std::move(data), tsd, std::move(query_metadata)));
    }

    pipeline_context->slice_and_keys_ = filter_index(index_segment_reader, combine_filter_functions(queries));
    pipeline_context->total_rows_ = pipeline_context->calc_rows();
    pipeline_context->rows_ = index_segment_reader.tsd().total_rows();
    pipeline_context->bucketize_dynamic_ = bucketize_dynamic;
    // Capture the end index of the last existing row-slice before discarding the reader. This is needed by
    // prepare_append on the inline-compaction path, and avoids retaining the whole index segment in the context.
    if (!index_segment_reader.empty()) {
        pipeline_context->last_existing_index_value_ = index_segment_reader.last()->key().end_index();
    }
    // tsd_ carries the existing version's normalization and user metadata (and, for the compact path, its descriptor,
    // total rows and sorted state). The normalization metadata is read back via pipeline_context->normalization().
    pipeline_context->set_tsd(std::move(index_segment_reader.mutable_tsd()));
    check_can_perform_processing(pipeline_context, read_query);
    ARCTICDB_DEBUG(
            log::version(),
            "read_indexed_keys_to_pipeline: Symbol {} found {} keys with {} total rows",
            pipeline_context->stream_id_,
            pipeline_context->slice_and_keys_.size(),
            pipeline_context->total_rows_
    );
}

// Returns true if there are staged segments
// When stage_results is present, only read keys represented by them.
std::variant<bool, CompactionError> read_incompletes_to_pipeline(
        const std::shared_ptr<Store>& store, std::shared_ptr<PipelineContext>& pipeline_context,
        const std::optional<std::vector<StageResult>>& stage_results, const ReadQuery& read_query,
        const ReadOptions& read_options, const ReadIncompletesFlags& flags
) {

    std::vector<AppendMapEntry> incompletes;
    bool load_data{false};
    if (stage_results) {
        auto res = get_incomplete_segments_using_stage_results(
                store, pipeline_context, *stage_results, read_query, flags, load_data
        );
        if (std::holds_alternative<CompactionError>(res)) {
            return std::get<CompactionError>(res);
        } else {
            incompletes = std::move(std::get<std::vector<AppendMapEntry>>(res));
        }
    } else {
        incompletes = get_incomplete(
                store,
                pipeline_context->stream_id_,
                read_query.index_range,
                pipeline_context->last_row(),
                flags.via_iteration,
                false
        );
    }

    ARCTICDB_DEBUG(
            log::version(), "Symbol {}: Found {} incomplete segments", pipeline_context->stream_id_, incompletes.size()
    );
    if (incompletes.empty()) {
        return false;
    }

    std::optional<FrameSchema> existing;
    if (pipeline_context->has_on_disk_descriptor()) {
        arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
        if (pipeline_context->has_normalization()) {
            norm_meta.CopyFrom(pipeline_context->normalization());
        }
        ensure_timeseries_norm_meta(norm_meta, pipeline_context->stream_id_);
        if (flags.sparsify) {
            // Reaching a timezone decision through the sparsify flag is a bug. Monday ref 11198274752.
            label_index_utc_if_unlabelled(norm_meta, pipeline_context->on_disk_descriptor().index().type());
        }
        existing.emplace(pipeline_context->on_disk_descriptor(), std::move(norm_meta), pipeline_context->rows_ == 0);
    }

    // Compaction needs both schemas the combine produces:
    // - `staged_`: the incomplete segments combined with each other. Describes the new data keys.
    // - `combined_`: `staged_` combined with what is on disk. Describes the index key's timeseries descriptor.
    auto schemas = combine_incomplete_schemas(
            existing, pipeline_context->rows_, incompletes, flags, pipeline_context->stream_id_
    );
    auto combined_norm = schemas.combined_.norm_metadata_;
    pipeline_context->set_normalization(std::move(combined_norm));
    pipeline_context->staged_descriptor_ = schemas.staged_.stream_descriptor();
    pipeline_context->set_on_disk_descriptor(schemas.combined_.stream_descriptor());

    // Mark the start point of the incompletes, so we know that there is no column slicing after this point
    pipeline_context->incompletes_after_ = pipeline_context->slice_and_keys_.size();

    if (!flags.has_active_version) {
        // If there are only incompletes we need to do the following (typically done when reading the index key):
        // - add the index columns to query
        // - in case of static schema: populate the column bitset
        add_index_columns_to_query(read_query, schemas.combined_);
        if (!flags.dynamic_schema) {
            get_column_bitset_in_context(read_query, pipeline_context);
        }
    }
    for (auto& entry : incompletes) {
        pipeline_context->slice_and_keys_.emplace_back(std::move(entry.slice_and_key_));
    }

    pipeline_context->generate_string_coerced_descriptor(read_options);
    pipeline_context->generate_filtered_field_descriptors(read_query.columns);
    pipeline_context->total_rows_ = pipeline_context->calc_rows();
    return true;
}

} // namespace detail

static void init_sparse_dst_column_before_copy(
        Column& dst_column, size_t offset, size_t num_rows, size_t dst_rawtype_size, OutputFormat output_format,
        const std::optional<util::BitSet>& src_sparse_map, const std::optional<Value>& default_value
) {
    if (output_format != OutputFormat::ARROW || default_value.has_value()) {
        auto total_size = dst_rawtype_size * num_rows;
        auto dst_ptr = dst_column.bytes_at(offset, total_size);
        dst_column.type().visit_tag([&](auto dst_desc_tag) {
            util::initialize<decltype(dst_desc_tag)>(dst_ptr, total_size, default_value);
        });
    } else {
        if (src_sparse_map.has_value()) {
            create_dense_bitmap(offset, src_sparse_map.value(), dst_column, AllocationType::DETACHABLE);
        } else {
            create_dense_bitmap_all_zeros(offset, num_rows, dst_column, AllocationType::DETACHABLE);
        }
    }
}

static void copy_frame_data_to_buffer(
        SegmentInMemory& destination, size_t target_index, SegmentInMemory& source, size_t source_index,
        const RowRange& row_range, const DecodePathData& shared_data, std::any& handler_data,
        const ReadOptions& read_options, const std::optional<Value>& default_value
) {
    const auto num_rows = row_range.diff();
    if (num_rows == 0) {
        return;
    }
    auto& src_column = source.column(source_index);
    auto& dst_column = destination.column(target_index);
    auto dst_rawtype_size = data_type_size(dst_column.type());
    auto offset = dst_rawtype_size * (row_range.first - destination.offset());
    const auto total_size = dst_rawtype_size * num_rows;
    dst_column.assert_size(offset + total_size);

    auto type_promotion_error_msg = fmt::format(
            "Can't promote type {} to type {} in field {}",
            src_column.type(),
            dst_column.type(),
            destination.field(target_index).name()
    );
    auto output_format_for_column = read_options.output_format_for_column_type(dst_column.type());
    if (auto handler = get_type_handler(output_format_for_column, src_column.type(), dst_column.type()); handler) {
        const auto type_size = data_type_size(dst_column.type());
        const ColumnMapping mapping{
                src_column.type(),
                dst_column.type(),
                destination.field(target_index),
                type_size,
                num_rows,
                row_range.first,
                offset,
                total_size,
                target_index
        };
        handler->convert_type(
                src_column, dst_column, mapping, shared_data, handler_data, source.string_pool_ptr(), read_options
        );
    } else {
        auto src_data = src_column.data();
        auto dst_ptr = dst_column.bytes_at(offset, total_size);

        if (is_empty_type(src_column.type().data_type())) {
            init_sparse_dst_column_before_copy(
                    dst_column,
                    offset,
                    num_rows,
                    dst_rawtype_size,
                    output_format_for_column,
                    std::nullopt,
                    default_value
            );
            // Do not use src_column.is_sparse() here, as that misses columns that are dense, but have fewer than
            // num_rows values
        } else if (src_column.opt_sparse_map().has_value() &&
                   is_valid_type_promotion_to_target(
                           src_column.type(), dst_column.type(), IntToFloatConversion::PERMISSIVE
                   )) {
            details::visit_type(dst_column.type().data_type(), [&](auto dst_tag) {
                using dst_type_info = ScalarTypeInfo<decltype(dst_tag)>;
                typename dst_type_info::RawType* typed_dst_ptr =
                        reinterpret_cast<typename dst_type_info::RawType*>(dst_ptr);
                init_sparse_dst_column_before_copy(
                        dst_column,
                        offset,
                        num_rows,
                        dst_rawtype_size,
                        output_format_for_column,
                        src_column.opt_sparse_map(),
                        default_value
                );
                details::visit_type(src_column.type().data_type(), [&](auto src_tag) {
                    using src_type_info = ScalarTypeInfo<decltype(src_tag)>;
                    arcticdb::for_each_enumerated<typename src_type_info::TDT>(
                            src_column,
                            [typed_dst_ptr] ARCTICDB_LAMBDA_INLINE(auto enumerating_it) {
                                // NOLINTBEGIN(bugprone-signed-char-misuse)
                                typed_dst_ptr[enumerating_it.idx()] =
                                        static_cast<typename dst_type_info::RawType>(enumerating_it.value());
                                // NOLINTEND(bugprone-signed-char-misuse)
                            }
                    );
                });
            });
        } else if (trivially_compatible_types(src_column.type(), dst_column.type())) {
            details::visit_type(src_column.type().data_type(), [&](auto src_desc_tag) {
                using SourceTDT = ScalarTagType<decltype(src_desc_tag)>;
                using SourceType = typename decltype(src_desc_tag)::DataTypeTag::raw_type;
                if (!src_column.is_sparse()) {
                    while (auto block = src_data.next<SourceTDT>()) {
                        const auto row_count = block->row_count();
                        memcpy(dst_ptr, block->data(), row_count * sizeof(SourceType));
                        dst_ptr += row_count * sizeof(SourceType);
                    }
                } else {
                    init_sparse_dst_column_before_copy(
                            dst_column,
                            offset,
                            num_rows,
                            dst_rawtype_size,
                            output_format_for_column,
                            src_column.opt_sparse_map(),
                            default_value
                    );
                    SourceType* typed_dst_ptr = reinterpret_cast<SourceType*>(dst_ptr);
                    arcticdb::for_each_enumerated<SourceTDT>(src_column, [&] ARCTICDB_LAMBDA_INLINE(const auto& row) {
                        typed_dst_ptr[row.idx()] = row.value();
                    });
                }
            });
        } else if (is_valid_type_promotion_to_target(
                           src_column.type(), dst_column.type(), IntToFloatConversion::PERMISSIVE
                   ) ||
                   (src_column.type().data_type() == DataType::UINT64 &&
                    dst_column.type().data_type() == DataType::INT64) ||
                   (src_column.type().data_type() == DataType::FLOAT64 &&
                    dst_column.type().data_type() == DataType::FLOAT32)) {
            // Arctic cannot contain both uint64 and int64 columns in the dataframe because there is no common type
            // between these types. This means that the second condition cannot happen during a regular read. The
            // processing pipeline, however, can produce a set of segments where some are int64 and other uint64. This
            // can happen in the sum aggregation (both for unsorted aggregations and resampling). Because we promote the
            // sum type to the largest type of the respective category. E.g., we have int8 and uint8. Dynamic schema
            // will allow this, and the global type descriptor will be int16. However, when segments are processed on
            // their own int8 -> int64 and uint8 -> int64. We have decided to allow this and assign a common type of
            // int64 (done in the modify_schema procedure). This is what pyarrow does as well. Because of the above, we
            // allow here copying uint64 buffer in an int64 buffer.
            //
            // Having float64 as a source and float32 as a destination should not appear during a regular read however
            // it can happen in the processing pipeline. E.g., performing a first/last/min/max aggregations in
            // resampling or groupby. There might be 4 segments float32, uint16, int8 and float32, if the first segment
            // is in a separate group/bucket and the second 3 segments are in the same group the processing pipeline
            // will output two segments one with float32 dtype and one with dtype: common_type(common_type(uint16,
            // int8), float32) = common_type(int32, float32) = float64
            details::visit_type(dst_column.type().data_type(), [&](auto dest_desc_tag) {
                using DestinationRawType = typename decltype(dest_desc_tag)::DataTypeTag::raw_type;
                auto typed_dst_ptr = reinterpret_cast<DestinationRawType*>(dst_ptr);
                details::visit_type(src_column.type().data_type(), [&](auto src_desc_tag) {
                    using source_type_info = ScalarTypeInfo<decltype(src_desc_tag)>;
                    if constexpr (std::is_arithmetic_v<typename source_type_info::RawType> &&
                                  std::is_arithmetic_v<DestinationRawType>) {
                        if (src_column.is_sparse()) {
                            init_sparse_dst_column_before_copy(
                                    dst_column,
                                    offset,
                                    num_rows,
                                    dst_rawtype_size,
                                    output_format_for_column,
                                    src_column.opt_sparse_map(),
                                    default_value
                            );
                            arcticdb::for_each_enumerated<typename source_type_info::TDT>(
                                    src_column,
                                    [&] ARCTICDB_LAMBDA_INLINE(const auto& row) {
                                        typed_dst_ptr[row.idx()] = row.value(); // NOLINT(bugprone-signed-char-misuse)
                                    }
                            );
                        } else {
                            arcticdb::for_each<typename source_type_info::TDT>(src_column, [&](const auto& value) {
                                *typed_dst_ptr = value; // NOLINT(bugprone-signed-char-misuse)
                                ++typed_dst_ptr;
                            });
                        }

                    } else {
                        util::raise_rte(type_promotion_error_msg.c_str());
                    }
                });
            });
        } else {
            util::raise_rte(type_promotion_error_msg.c_str());
        }
    }
}

struct CopyToBufferTask : async::BaseTask {
    SegmentInMemory source_segment_;
    SegmentInMemory target_segment_;
    FrameSlice frame_slice_;
    size_t required_fields_count_;
    DecodePathData shared_data_;
    std::shared_ptr<std::any> handler_data_;
    const ReadOptions read_options_;
    std::shared_ptr<PipelineContext> pipeline_context_;

    CopyToBufferTask(
            SegmentInMemory&& source_segment, SegmentInMemory target_segment, FrameSlice frame_slice,
            size_t required_fields_count, DecodePathData shared_data, std::shared_ptr<std::any> handler_data,
            const ReadOptions& read_options, std::shared_ptr<PipelineContext> pipeline_context
    ) :
        source_segment_(std::move(source_segment)),
        target_segment_(std::move(target_segment)),
        frame_slice_(std::move(frame_slice)),
        required_fields_count_(required_fields_count),
        shared_data_(std::move(shared_data)),
        handler_data_(std::move(handler_data)),
        read_options_(read_options),
        pipeline_context_(std::move(pipeline_context)) {}

    folly::Unit operator()() {
        const size_t first_col = frame_slice_.columns().first;
        const bool first_col_slice = first_col == 0;
        const auto& fields = source_segment_.descriptor().fields();
        // Skip the "true" index fields (i.e. those stored in every column slice) if we are not in the first column
        // slice
        for (size_t idx = first_col_slice ? 0 : get_index_field_count(source_segment_); idx < fields.size(); ++idx) {
            // First condition required to avoid underflow when subtracting one unsigned value from another
            if (required_fields_count_ >= first_col && idx < required_fields_count_ - first_col) {
                // This is a required column in the output. The name in source_segment_ may not match that in
                // target_segment_ e.g. If 2 timeseries are joined that had differently named indexes
                copy_frame_data_to_buffer(
                        target_segment_,
                        idx + first_col,
                        source_segment_,
                        idx,
                        frame_slice_.row_range,
                        shared_data_,
                        *handler_data_,
                        read_options_,
                        {}
                );
            } else {
                // All other columns use names to match the source with the destination
                const auto& field = fields.at(idx);
                const auto& field_name = field.name();
                auto frame_loc_opt = target_segment_.column_index(field_name);
                if (!frame_loc_opt) {
                    continue;
                }
                const std::optional<Value>& default_value = [&]() -> std::optional<Value> {
                    const auto& default_values = pipeline_context_->output_default_values();
                    const auto it = default_values.find(std::string{field_name});
                    if (it != default_values.end()) {
                        return it->second;
                    }
                    return {};
                }();
                copy_frame_data_to_buffer(
                        target_segment_,
                        *frame_loc_opt,
                        source_segment_,
                        idx,
                        frame_slice_.row_range,
                        shared_data_,
                        *handler_data_,
                        read_options_,
                        default_value
                );
            }
        }
        return folly::Unit{};
    }
};

static folly::Future<folly::Unit> copy_segments_to_frame(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const SegmentInMemory& frame, std::shared_ptr<std::any>&& handler_data, const ReadOptions& read_options
) {
    const auto required_fields_count =
            pipelines::index::required_fields_info(
                    pipeline_context->output_descriptor(), pipeline_context->output_normalization()
            )
                    .num_physical_required_columns();
    std::vector<folly::Future<folly::Unit>> copy_tasks;
    DecodePathData shared_data;
    for (auto context_row : folly::enumerate(*pipeline_context)) {
        auto& slice_and_key = context_row->slice_and_key();

        copy_tasks.emplace_back(async::submit_cpu_task(CopyToBufferTask{
                slice_and_key.release_segment(store),
                frame,
                context_row->slice_and_key().slice(),
                required_fields_count,
                shared_data,
                handler_data,
                read_options,
                pipeline_context
        }));
    }
    return folly::collect(copy_tasks).via(&async::cpu_executor()).unit();
}

folly::Future<SegmentInMemory> prepare_output_frame(
        std::vector<SliceAndKey>&& items, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<Store>& store, const ReadOptions& read_options, std::shared_ptr<std::any> handler_data
) {
    pipeline_context->clear_vectors();
    pipeline_context->slice_and_keys_ = std::move(items);
    adjust_slice_ranges(pipeline_context);
    mark_index_slices(pipeline_context);
    pipeline_context->ensure_vectors();

    for (auto row : *pipeline_context) {
        row.set_compacted(false);
        row.set_descriptor(row.slice_and_key().segment(store).descriptor_ptr());
        row.set_string_pool(row.slice_and_key().segment(store).string_pool_ptr());
    }

    auto frame = allocate_frame(pipeline_context, read_options);
    return copy_segments_to_frame(store, pipeline_context, frame, std::move(handler_data), read_options)
            .thenValue([frame](auto&&) { return frame; });
}

// This future will complete on an IO thread
folly::Future<IndexInformation> read_index_key_without_column_stats(
        const std::shared_ptr<Store>& store, const AtomKey& key
) {
    return store->read(key).thenTryInline([key = key](auto&& key_seg_pair_try) {
        if (key_seg_pair_try.hasValue()) {
            auto column_stats = std::nullopt;
            return IndexInformation{std::move(key_seg_pair_try.value()), column_stats};
        } else {
            throw storage::NoDataFoundException(fmt::format(
                    "When trying to read version {} of symbol `{}`, failed to read key {}: {}",
                    key.version_id(),
                    key.id(),
                    key,
                    key_seg_pair_try.exception().what()
            ));
        }
    });
}

namespace detail {

IndexInformation read_index_key_without_column_stats_sync(const std::shared_ptr<Store>& store, const AtomKey& key) {
    try {
        auto column_stats = std::nullopt;
        return IndexInformation{store->read_sync(key), column_stats};
    } catch (const std::exception& ex) {
        throw storage::NoDataFoundException(fmt::format(
                "When trying to read version {} of symbol `{}`, failed to read key {}: {}",
                key.version_id(),
                key.id(),
                key,
                ex.what()
        ));
    }
}

} // namespace detail

static folly::Future<SegmentInMemory> do_direct_read_or_process(
        const std::shared_ptr<Store>& store, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, const std::shared_ptr<PipelineContext>& pipeline_context,
        const DecodePathData& shared_data, const std::shared_ptr<std::any>& handler_data
) {
    const bool direct_read = read_query->clauses_.empty();
    if (!direct_read) {
        ARCTICDB_SAMPLE(RunPipelineAndOutput, 0)
        return read_process_and_collect(store, pipeline_context, read_query, read_options)
                .thenValue([store, pipeline_context, read_options, handler_data](std::vector<SliceAndKey>&& segs) {
                    return prepare_output_frame(std::move(segs), pipeline_context, store, read_options, handler_data);
                });
    } else {
        ARCTICDB_SAMPLE(MarkAndReadDirect, 0)
        mark_index_slices(pipeline_context);
        auto frame = allocate_frame(pipeline_context, read_options);
        util::print_total_mem_usage(__FILE__, __LINE__, __FUNCTION__);
        ARCTICDB_DEBUG(log::version(), "Fetching frame data");
        return fetch_data(
                std::move(frame), pipeline_context, store, *read_query, read_options, shared_data, handler_data
        );
    }
}

folly::Future<std::shared_ptr<IndexInformation>> fetch_index_and_column_stats(
        const std::shared_ptr<Store>& store, const VersionedItem& versioned_item, const ReadQuery& read_query
) {
    auto index_future = store->read(versioned_item.key_);

    using OptionalColumnStatsSource = std::optional<ColumnStatsSource>;
    ColumnStatsQueryMetadata query_metadata(read_query.clauses_);
    folly::Future<OptionalColumnStatsSource> column_stats_future =
            folly::makeFuture<OptionalColumnStatsSource>(std::nullopt);
    if (query_metadata.should_try_column_stats_read()) {
        auto column_stats_key = index_key_to_column_stats_key(versioned_item.key_);
        storage::ReadKeyOpts stats_read_opts{.dont_warn_about_missing_key = true};
        column_stats_future =
                store->read_compressed(column_stats_key, stats_read_opts)
                        .thenValueInline(
                                [qm = std::move(query_metadata)](storage::KeySegmentPair&& key_seg
                                ) -> OptionalColumnStatsSource { return ColumnStatsSource{key_seg.segment_ptr(), qm}; }
                        );
    }

    return folly::collectAll(std::move(index_future), std::move(column_stats_future))
            .via(&async::io_executor())
            .thenValue([vi = versioned_item](auto&& results) -> std::shared_ptr<IndexInformation> {
                auto& [index_try, column_stats_try] = results;

                if (index_try.hasException()) {
                    ARCTICDB_DEBUG(
                            log::version(),
                            "Key not found from versioned item {}: {}",
                            vi.key_,
                            index_try.exception().what()
                    );
                    throw storage::NoDataFoundException(fmt::format(
                            "When trying to read version {} of symbol `{}`, failed to read key {}: {}",
                            vi.version(),
                            vi.symbol(),
                            vi.key_,
                            index_try.exception().what()
                    ));
                }

                if (column_stats_try.hasException()) {
                    log::version().debug("Column stats key not found");
                    return std::make_shared<IndexInformation>(std::move(index_try).value(), std::nullopt);
                }

                return std::make_shared<IndexInformation>(
                        std::move(index_try).value(), std::move(column_stats_try).value()
                );
            });
}

static void set_row_id_if_index_only(
        const PipelineContext& pipeline_context, SegmentInMemory& frame, const ReadQuery& read_query
) {
    if (read_query.columns && read_query.columns->empty() &&
        pipeline_context.output_descriptor().index().type() == IndexDescriptor::Type::ROWCOUNT) {
        frame.set_row_id(static_cast<ssize_t>(pipeline_context.rows_ - 1));
    }
}

std::shared_ptr<PipelineContext> setup_pipeline_context(
        const std::shared_ptr<Store>& store, VersionIdentifier version_info, ReadQuery& read_query,
        const ReadOptions& read_options
) {
    using namespace arcticdb::pipelines;
    auto pipeline_context = std::make_shared<PipelineContext>();

    const bool has_active_version = !std::holds_alternative<StreamId>(version_info);
    util::variant_match(
            version_info,
            [&](const StreamId& stream_id) { pipeline_context->stream_id_ = stream_id; },
            [&](const VersionedItem&) {
                util::raise_rte("setup_pipeline_context should not receive a bare VersionedItem; "
                                "callers must resolve to IndexInformation first");
            },
            [&](const std::shared_ptr<IndexInformation>& index_info) {
                pipeline_context->stream_id_ = to_atom(index_info->index_.first).id();
                read_indexed_keys_to_pipeline(pipeline_context, read_query, read_options, *index_info);
            }
    );

    if (pipeline_context->multi_key_) {
        return pipeline_context;
    }

    if (read_options.get_incompletes()) {
        util::check(read_query.index_range.has_value(), "Streaming read requires date range filter");
        const auto& query_range = *read_query.index_range;
        const auto existing_range = pipeline_context->index_range();
        if (!existing_range.specified_ || query_range.end_ > existing_range.end_) {
            const ReadIncompletesFlags read_incompletes_flags{
                    .dynamic_schema = opt_false(read_options.dynamic_schema()), .has_active_version = has_active_version
            };
            read_incompletes_to_pipeline(
                    store, pipeline_context, std::nullopt, read_query, read_options, read_incompletes_flags
            );
        }
    }

    if (std::holds_alternative<StreamId>(version_info) && !pipeline_context->incompletes_after_) {
        missing_data::raise<ErrorCode::E_NO_SYMBOL_DATA>(
                "read_dataframe_impl: read returned no data for symbol {} (found no versions or append data)",
                pipeline_context->stream_id_
        );
    }

    pipeline_context->generate_string_coerced_descriptor(read_options);
    pipeline_context->generate_filtered_field_descriptors(read_query.columns);
    return pipeline_context;
}

namespace detail {

VersionedItem generate_result_versioned_item(const VersionIdentifier& version_info) {
    return util::variant_match(
            version_info,
            [](const StreamId& stream_id) {
                // This isn't ideal. It would be better if the version() and timestamp() methods on the C++
                // VersionedItem class returned optionals, but this change would bubble up to the Python VersionedItem
                // class defined in _store.py. This class is very hard to change at this point, as users do things like
                // pickling them to pass them around. This at least gets the symbol attribute of VersionedItem correct.
                // The creation timestamp will be zero, which corresponds to 1970, and so with this obviously ridiculous
                // version ID, it should be clear to users that these values are meaningless before an indexed version
                // exists.
                return VersionedItem(AtomKeyBuilder()
                                             .version_id(std::numeric_limits<VersionId>::max())
                                             .build<KeyType::TABLE_INDEX>(stream_id));
            },
            [](const VersionedItem& versioned_item) { return versioned_item; },
            [](const std::shared_ptr<IndexInformation>& index_info) {
                return VersionedItem(to_atom(index_info->index_.first));
            }
    );
}

} // namespace detail

// TODO 12841500984: Maybe move these to schema_combine.cpp?
ReadOptions modify_read_options_from_norm_meta(
        const proto::descriptors::NormalizationMetadata& norm_meta, const ReadOptions& read_options
) {
    if (std::holds_alternative<PandasOutputConfig>(read_options.output_config()) && !norm_meta.has_np()) {
        // ReadOptions is pimpl, so ReadOptions copy is shallow and this is cheap
        return read_options;
    }
    // A copy, so that resolving it doesn't change the caller's ReadOptions
    auto output_config = read_options.output_config_for_frame(norm_meta);
    if (auto* arrow_output_config = std::get_if<ArrowOutputConfig>(&output_config)) {
        modify_arrow_output_config_from_norm_meta(norm_meta, *arrow_output_config);
    } else if (norm_meta.has_np()) {
        // TODO: Handle ndarray data when requesting ARROW output
        // We can't have arrow strings for ndarray data (that is not a dataframe), so we force it as object
        output_config = PandasOutputConfig{PandasStringFormat::OBJECT};
    }
    auto modified_read_options = read_options.clone();
    modified_read_options.set_output_config(std::move(output_config));
    return modified_read_options;
}

static ReadOptions modify_read_options_from_norm_meta(const PipelineContext& context, const ReadOptions& read_options) {
    if (context.has_normalization()) {
        return modify_read_options_from_norm_meta(context.normalization(), read_options);
    } else {
        // ReadOptions is pimpl, so ReadOptions copy is shallow and this is cheap
        return read_options;
    }
}

folly::Future<ReadVersionOutput> read_frame_for_version(
        const std::shared_ptr<Store>& store, const VersionIdentifier& version_info,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<std::any> handler_data
) {
    auto start_pipeline = [store, read_query, read_options, handler_data](VersionIdentifier&& resolved_version) {
        auto res_versioned_item = generate_result_versioned_item(resolved_version);
        return async::submit_io_task(
                       SetupPipelineContextTask{store, std::move(resolved_version), read_query, read_options}
        )
                .via(&async::cpu_executor())
                .thenValue([store,
                            read_query,
                            read_options,
                            res_versioned_item = std::move(res_versioned_item),
                            handler_data](auto&& pipeline_context) mutable {
                    if (pipeline_context->multi_key_) {
                        return read_multi_key(
                                store,
                                read_options,
                                *pipeline_context->multi_key_,
                                handler_data,
                                std::move(res_versioned_item.key_)
                        );
                    }
                    auto modified_read_options = modify_read_options_from_norm_meta(*pipeline_context, read_options);
                    ARCTICDB_DEBUG(log::version(), "Fetching data to frame");
                    DecodePathData shared_data;
                    return do_direct_read_or_process(
                                   store, read_query, modified_read_options, pipeline_context, shared_data, handler_data
                    )
                            .thenValue([res_versioned_item = std::move(res_versioned_item),
                                        pipeline_context,
                                        modified_read_options,
                                        handler_data,
                                        read_query,
                                        shared_data](auto&& frame) mutable {
                                ARCTICDB_DEBUG(log::version(), "Reduce and fix columns");
                                return reduce_and_fix_columns(
                                               pipeline_context, frame, modified_read_options, handler_data
                                )
                                        .via(&async::cpu_executor())
                                        .thenValue([res_versioned_item,
                                                    pipeline_context,
                                                    frame,
                                                    read_query,
                                                    shared_data](auto&&) mutable {
                                            set_row_id_if_index_only(*pipeline_context, frame, *read_query);
                                            return ReadVersionOutput{
                                                    std::move(res_versioned_item),
                                                    {frame,
                                                     timeseries_descriptor_from_pipeline_context(
                                                             pipeline_context, {}, pipeline_context->bucketize_dynamic_
                                                     ),
                                                     {}}
                                            };
                                        });
                            });
                });
    };

    if (std::holds_alternative<VersionedItem>(version_info)) {
        const auto& vi = std::get<VersionedItem>(version_info);
        return fetch_index_and_column_stats(store, vi, *read_query).thenValue(std::move(start_pipeline));
    }

    return start_pipeline(VersionIdentifier{version_info});
}

} // namespace arcticdb::version_store
