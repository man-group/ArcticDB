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
#include <arcticdb/python/string_encoding_error.hpp>
#include <arcticdb/util/offset_string.hpp>
#include <arcticdb/entity/timeseries_descriptor.hpp>
#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/util/flatten_utils.hpp>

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

std::optional<convert::StringEncodingError> segment_set_data(
        const TypeDescriptor& type_desc, const entity::NativeTensor& tensor, SegmentInMemory& seg, size_t col,
        size_t rows_to_write, size_t row, bool sparsify_floats, CopyMode copy_mode = CopyMode::IF_NEEDED
);

size_t adjust_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys);

size_t adjust_slice_ranges(std::span<pipelines::SliceAndKey> slice_and_keys);
void adjust_slice_ranges(const std::shared_ptr<pipelines::PipelineContext>& pipeline_context);

size_t get_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys);

std::pair<size_t, size_t> offset_and_row_count(const std::shared_ptr<pipelines::PipelineContext>& context);

std::vector<size_t> output_block_row_counts(const std::shared_ptr<pipelines::PipelineContext>& context);

bool index_is_not_timeseries_or_is_sorted_ascending(const pipelines::InputFrame& frame);

} // namespace arcticdb
