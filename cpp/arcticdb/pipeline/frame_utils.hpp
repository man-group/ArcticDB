/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/column_store/chunked_buffer.hpp>
#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/string_pool_utils.hpp>
#include <arcticdb/util/offset_string.hpp>
#include <arcticdb/entity/timeseries_descriptor.hpp>
#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/util/flatten_utils.hpp>

#include <string_view>

namespace arcticdb {

namespace pipelines::index {
struct IndexSegmentReader;
}

inline size_t get_first_string_size(
        const pipelines::PipelineContextRow& context_row, ChunkedBuffer& src, std::size_t first_row_in_frame
) {
    auto offset = first_context_row(context_row.slice_and_key(), first_row_in_frame);
    auto num_rows = context_row.slice_and_key().slice_.row_range.diff();
    util::check(context_row.has_string_pool(), "String pool not found for context row {}", context_row.index());
    return get_first_string_size(num_rows, src, offset, context_row.string_pool());
}

inline size_t get_max_string_size(
        const pipelines::PipelineContextRow& context_row, ChunkedBuffer& src, std::size_t first_row_in_frame
) {
    auto offset = first_context_row(context_row.slice_and_key(), first_row_in_frame);
    auto num_rows = context_row.slice_and_key().slice_.row_range.diff();
    size_t max_length{0u};

    for (auto row = 0u; row < num_rows; ++row) {
        auto offset_val = get_offset_string_at(offset + row, src);
        if (offset_val == nan_placeholder() || offset_val == not_a_string())
            continue;

        max_length = std::max(max_length, get_string_from_pool(offset_val, context_row.string_pool()).size());
    }
    return max_length;
}

// The returned TSD shares a std::shared_ptr<FieldCollection> with the input StreamDescriptor, which is error-prone.
// However, it is sometimes the desired behaviour.
TimeseriesDescriptor make_timeseries_descriptor(
        size_t total_rows, const StreamDescriptor& desc,
        const arcticdb::proto::descriptors::NormalizationMetadata& norm_meta,
        std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>&& um, std::optional<AtomKey>&& next_key,
        bool bucketize_dynamic
);

TimeseriesDescriptor timseries_descriptor_from_index_segment(
        size_t total_rows, pipelines::index::IndexSegmentReader&& index_segment_reader,
        std::optional<AtomKey>&& prev_key, bool bucketize_dynamic
);

TimeseriesDescriptor timeseries_descriptor_from_pipeline_context(
        const std::shared_ptr<pipelines::PipelineContext>& pipeline_context, std::optional<AtomKey>&& next_key,
        bool bucketize_dynamic
);

TimeseriesDescriptor index_descriptor_from_frame(
        const std::shared_ptr<pipelines::InputFrame>& frame, size_t existing_rows,
        std::optional<entity::AtomKey>&& next_key = {}
);

struct ObjectTensorWriteRequest {
    const TypeDescriptor& type_desc;
    const entity::NativeTensor& tensor;
    SegmentInMemory& seg;
    size_t col;
    size_t rows_to_write;
    size_t row;
    std::string_view column_name;
};

using ObjectTensorWriterFn = void (*)(const ObjectTensorWriteRequest&);

ObjectTensorWriterFn register_object_tensor_writer(ObjectTensorWriterFn writer) noexcept;
void write_object_tensor(const ObjectTensorWriteRequest& request);

inline void set_fixed_sequence_type(
        SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col, size_t rows_to_write, size_t row
) {
    ARCTICDB_SAMPLE_DEFAULT(SetDataString)
    const auto data = const_cast<void*>(tensor.data());
    auto str_stride = tensor.strides(0);
    auto char_data = static_cast<char*>(data) + row * str_stride;
    auto str_len = tensor.elsize();

    for (size_t s = 0; s < rows_to_write; ++s, char_data += str_stride) {
        seg.set_string_at(col, static_cast<position_t>(s), char_data, str_len);
    }
}

template<typename TagType, typename RawType>
void set_integral_scalar_type(
        SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col, size_t rows_to_write, size_t row,
        bool sparsify_floats, CopyMode copy_mode
) {
    constexpr auto dt = TagType::DataTypeTag::data_type;
    auto ptr = tensor.template ptr_cast<RawType>(row);
    if (sparsify_floats) {
        if constexpr (is_floating_point_type(dt)) {
            seg.set_sparse_block(col, ptr, rows_to_write);
        } else {
            util::raise_rte("sparse currently supported for floating point columns only.");
        }
    } else {
        const auto c_style = util::is_cstyle_array<RawType>(tensor);
        if (c_style) {
            ARCTICDB_SAMPLE_DEFAULT(SetDataZeroCopy)
            seg.set_dense_block(col, ptr, rows_to_write, copy_mode);
        } else {
            ARCTICDB_SAMPLE_DEFAULT(SetDataFlatten)
            ARCTICDB_DEBUG(
                    log::version(),
                    "Data contains non-contiguous columns, writing will be inefficient, consider coercing to c_style "
                    "ndarray (shape={}, data_size={})",
                    tensor.strides(0),
                    sizeof(RawType)
            );

            TypedTensor<RawType> t(tensor, row, rows_to_write);
            seg.set_array(col, t);
        }
    }
}

inline void segment_set_data(
        const TypeDescriptor& type_desc, const entity::NativeTensor& tensor, SegmentInMemory& seg, size_t col,
        size_t rows_to_write, size_t row, bool sparsify_floats, CopyMode copy_mode = CopyMode::IF_NEEDED,
        std::string_view column_name = {}
) {
    type_desc.visit_tag([&](auto tag) {
        using TagType = std::decay_t<decltype(tag)>;
        using RawType = typename TagType::DataTypeTag::raw_type;
        constexpr auto dt = std::decay_t<decltype(tag)>::DataTypeTag::data_type;

        util::check(
                type_desc.data_type() == tensor.data_type(),
                "Type desc {} != {} tensor type",
                type_desc.data_type(),
                tensor.data_type()
        );
        util::check(type_desc.data_type() == dt, "Type desc {} != {} static type", type_desc.data_type(), dt);

        if constexpr (is_sequence_type(dt)) {
            normalization::check<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    tag.dimension() == Dimension::Dim0, "Multidimensional string types are not supported."
            );
            if constexpr (is_fixed_string_type(dt)) {
                set_fixed_sequence_type(seg, tensor, col, rows_to_write, row);
            } else {
                write_object_tensor({type_desc, tensor, seg, col, rows_to_write, row, column_name});
            }
        } else if constexpr ((is_numeric_type(dt) || is_bool_type(dt)) && tag.dimension() == Dimension::Dim0) {
            set_integral_scalar_type<TagType, RawType>(
                    seg, tensor, col, rows_to_write, row, sparsify_floats, copy_mode
            );
        } else if constexpr (is_bool_object_type(dt)) {
            normalization::check<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    tag.dimension() == Dimension::Dim0, "Multidimensional nullable booleans are not supported"
            );
            write_object_tensor({type_desc, tensor, seg, col, rows_to_write, row, column_name});
        } else if constexpr (is_array_type(TypeDescriptor(tag))) {
            write_object_tensor({type_desc, tensor, seg, col, rows_to_write, row, column_name});
        } else if constexpr (tag.dimension() == Dimension::Dim2) {
            normalization::raise<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    "Trying to add matrix of base type {}. Matrix types are not supported.",
                    datatype_to_str(tag.data_type())
            );
        } else if constexpr (!is_empty_type(dt)) {
            static_assert(!sizeof(dt), "Unknown data type");
        }
    });
}

size_t adjust_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys);

size_t adjust_slice_ranges(std::span<pipelines::SliceAndKey> slice_and_keys);
void adjust_slice_ranges(const std::shared_ptr<pipelines::PipelineContext>& pipeline_context);

size_t get_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys);

std::pair<size_t, size_t> offset_and_row_count(const std::shared_ptr<pipelines::PipelineContext>& context);

std::vector<size_t> output_block_row_counts(const std::shared_ptr<pipelines::PipelineContext>& context);

bool index_is_not_timeseries_or_is_sorted_ascending(const pipelines::InputFrame& frame);

} // namespace arcticdb
