/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/types.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/stream/stream_sink.hpp>
#include <arcticdb/pipeline/pipeline_common.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <optional>
#include <vector>
#include <cstddef>

namespace arcticdb::pipelines {

class FixedSlicer {
  public:
    explicit FixedSlicer(std::size_t col_per_slice = 127, std::size_t row_per_slice = 100'000) :
        col_per_slice_(col_per_slice),
        row_per_slice_(row_per_slice) {}

    std::vector<FrameSlice> operator()(const InputFrame& frame) const;

  private:
    size_t col_per_slice_;
    size_t row_per_slice_;
};

// Note that the input row_ranges and col_ranges are expected to cover contiguous row/col ranges
// i.e. *_ranges[i].second == *_ranges[i+1].first
class SpecificSlicer {
  public:
    SpecificSlicer(std::vector<RowRange>&& row_ranges, std::vector<ColRange>&& col_ranges);

    std::vector<FrameSlice> operator()(const InputFrame& frame) const;

  private:
    std::vector<RowRange> row_ranges_;
    std::vector<ColRange> col_ranges_;
};

class HashedSlicer {
  public:
    explicit HashedSlicer(std::size_t num_buckets, std::size_t row_per_slice) :
        num_buckets_(num_buckets),
        row_per_slice_(row_per_slice) {}

    std::vector<FrameSlice> operator()(const InputFrame& frame) const;

    size_t num_buckets() const { return num_buckets_; }

  private:
    size_t num_buckets_;
    size_t row_per_slice_;
};

class NoSlicing {};

using SlicingPolicy = std::variant<NoSlicing, FixedSlicer, SpecificSlicer, HashedSlicer>;

size_t indivisible_object_rows_per_segment(
        size_t num_rows, size_t rows_per_segment, std::optional<uint64_t> max_object_size
);

size_t slicing_rows_per_segment(
        const proto::descriptors::NormalizationMetadata& norm, size_t total_rows, size_t default_rows_per_segment,
        std::optional<uint64_t> max_object_size
);

SlicingPolicy get_slicing_policy(
        const WriteOptions& options, const arcticdb::pipelines::InputFrame& frame,
        std::optional<uint64_t> max_object_size
);

std::vector<FrameSlice> slice(InputFrame& frame, const SlicingPolicy& slicer);

inline auto slice_begin_pos(const FrameSlice& slice, const InputFrame& frame) {
    return slice.row_range.first - frame.offset;
}

inline auto slice_end_pos(const FrameSlice& slice, const InputFrame& frame) {
    return (slice.row_range.second - 1) - frame.offset;
}

template<typename T>
inline auto end_index_generator(T end_index) { // works for both rawtype and rawtype encapsulated in variant
    if constexpr (std::is_same_v<T, stream::IndexValue>) {
        std::visit(
                [](auto& index) {
                    if constexpr (std::is_same_v<std::remove_reference_t<decltype(index)>, entity::NumericIndex>) {
                        index += timestamp(1);
                    }
                },
                end_index
        );
        return end_index;
    } else if constexpr (std::is_same_v<T, timestamp>) {
        return end_index + timestamp(1);
    } else {
        return end_index;
    }
}

inline stream::PartialKey get_partial_key_for_segment_slice(
        const IndexDescriptorImpl& index, const TypedStreamVersion& key, const SegmentInMemory& slice
) {
    using PartialKey = stream::PartialKey;

    if (index.field_count() != 0) {
        util::check(
                static_cast<bool>(index.type() == IndexDescriptor::Type::TIMESTAMP),
                "Got unexpected index type in get_partial_key_for_segment_slice"
        );
        auto& idx = slice.column(0u);
        util::check(
                idx.scalar_at<timestamp>(0).has_value(),
                "First element of index column of slice does not contain a value"
        );
        util::check(
                idx.scalar_at<timestamp>(slice.row_count() - 1).has_value(),
                "Last element of index column of slice does not contain a value"
        );
        auto start = idx.scalar_at<timestamp>(0).value();
        auto end = idx.scalar_at<timestamp>(slice.row_count() - 1).value();
        return PartialKey{key.type, key.version_id, key.id, start, end_index_generator(end)};
    } else {
        return PartialKey{
                key.type,
                key.version_id,
                key.id,
                entity::safe_convert_to_numeric_index(slice.offset(), "Rows"),
                entity::safe_convert_to_numeric_index(slice.offset() + slice.row_count(), "Rows")
        };
    }
}

} // namespace arcticdb::pipelines
