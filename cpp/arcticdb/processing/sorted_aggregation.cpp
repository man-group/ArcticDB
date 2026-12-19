/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/processing/aggregation_utils.hpp>
#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/processing/sorted_aggregation.hpp>
#include <folly/container/Enumerate.h>

#include <algorithm>
#include <iterator>
#include <numeric>

namespace arcticdb {

template<ResampleBoundary closed_boundary>
std::pair<std::shared_ptr<Column>, ResampleMapping> generate_output_index_column(
        const std::vector<std::shared_ptr<Column>>& input_index_columns,
        const std::vector<timestamp>& bucket_boundaries, const TimestampRange& date_range,
        const ResampleBoundary label_boundary
) {
    constexpr auto data_type = DataType::NANOSECONDS_UTC64;
    using IndexTDT = ScalarTagType<DataTypeTag<data_type>>;

    // The output row count is bounded by both the number of buckets and the number of input rows
    const size_t total_input_rows = std::accumulate(
            input_index_columns.begin(),
            input_index_columns.end(),
            size_t{0},
            [](size_t acc, const auto& col) { return acc + col->row_count(); }
    );
    const auto max_output_rows = std::min(bucket_boundaries.size() - 1, total_input_rows);
    // Below this rows/bucket threshold, element-by-element iteration benchmarked to beat galloping search.
    // The threshold assumes rows are distributed uniformly across buckets; the less uniform the distribution, the more
    // galloping search wins, so this is a conservative threshold.
    constexpr size_t linear_scan_threshold = 32;
    const size_t num_buckets = bucket_boundaries.size() - 1;
    // Equivalent to `total_input_rows / num_buckets < linear_scan_threshold` and avoids potential division by zero.
    const bool use_linear_scan = total_input_rows < linear_scan_threshold * num_buckets;
    const auto max_index_column_bytes = max_output_rows * get_type_size(data_type);
    auto output_index_column = std::make_shared<Column>(
            TypeDescriptor(data_type, Dimension::Dim0),
            Sparsity::NOT_PERMITTED,
            ChunkedBuffer::presized_in_blocks(max_index_column_bytes)
    );
    auto output_index_column_data = output_index_column->data();
    auto output_index_column_it = output_index_column_data.template begin<IndexTDT>();
    size_t output_index_column_row_count{0};

    ResampleMapping mapping;
    mapping.reserve(max_output_rows + 1);

    // Largest value contained in the bucket that ends at `bucket_end_value`.
    // LEFT-closed [_, end) → end - 1; RIGHT-closed (_, end] → end.
    constexpr auto inclusive_bucket_end = [](timestamp bucket_end_value) {
        if constexpr (closed_boundary == ResampleBoundary::LEFT) {
            return bucket_end_value - 1;
        } else {
            return bucket_end_value;
        }
    };

    auto bucket_end_it = std::next(bucket_boundaries.cbegin());
    Bucket<closed_boundary> current_bucket{*std::prev(bucket_end_it), *bucket_end_it};
    bool current_bucket_added_to_index{false};
    bool reached_end_of_buckets{false};
    ResampleInputCursor close_cursor{input_index_columns.size(), 0};
    for (auto&& [col_idx, input_index_column] : folly::enumerate(input_index_columns)) {
        if (reached_end_of_buckets) {
            break;
        }
        auto index_column_data = input_index_column->data();
        const auto cend = index_column_data.template cend<IndexTDT, IteratorType::ENUMERATED>();
        auto it = index_column_data.template cbegin<IndexTDT, IteratorType::ENUMERATED>();
        // Skip rows before the date range start and rows before the current bucket
        it = exponential_upper_bound(
                it, cend, std::max(date_range.first - 1, inclusive_bucket_end(*std::prev(bucket_end_it)))
        );

        auto advance_it = [&]() {
            const auto advance_until = std::min(date_range.second, inclusive_bucket_end(*bucket_end_it));
            if (use_linear_scan) {
                while (ARCTICDB_LIKELY(it != cend && it->value() <= advance_until)) {
                    ++it;
                }
            } else {
                ++it;
                it = exponential_upper_bound(it, cend, advance_until);
            }
        };
        for (; it != cend && it->value() <= date_range.second; advance_it()) {
            if (ARCTICDB_LIKELY(!current_bucket.contains(it->value()))) {
                advance_boundary_past_value<closed_boundary>(bucket_boundaries, bucket_end_it, it->value());

                if (bucket_end_it == bucket_boundaries.end()) {
                    close_cursor = {col_idx, static_cast<size_t>(it->idx())};
                    reached_end_of_buckets = true;
                    break;
                }

                current_bucket.set_boundaries(*std::prev(bucket_end_it), *bucket_end_it);
                current_bucket_added_to_index = false;
            }

            if (ARCTICDB_LIKELY(!current_bucket_added_to_index)) {
                *output_index_column_it++ =
                        label_boundary == ResampleBoundary::LEFT ? *std::prev(bucket_end_it) : *bucket_end_it;
                ++output_index_column_row_count;
                mapping.push_back({col_idx, static_cast<size_t>(it->idx())});
                current_bucket_added_to_index = true;
            }
        }
        if (!reached_end_of_buckets && it != cend) {
            // Stopped because *it > date_range.second
            close_cursor = {col_idx, static_cast<size_t>(it->idx())};
            reached_end_of_buckets = true;
        }
    }
    mapping.push_back(close_cursor);
    const auto actual_index_column_bytes = output_index_column_row_count * get_type_size(data_type);
    output_index_column->buffer().trim(actual_index_column_bytes);
    output_index_column->set_row_data(output_index_column_row_count - 1);
    return {std::move(output_index_column), std::move(mapping)};
}

template std::pair<std::shared_ptr<Column>, ResampleMapping> generate_output_index_column<ResampleBoundary::LEFT>(
        const std::vector<std::shared_ptr<Column>>&, const std::vector<timestamp>&, const TimestampRange&,
        ResampleBoundary
);
template std::pair<std::shared_ptr<Column>, ResampleMapping> generate_output_index_column<ResampleBoundary::RIGHT>(
        const std::vector<std::shared_ptr<Column>>&, const std::vector<timestamp>&, const TimestampRange&,
        ResampleBoundary
);

} // namespace arcticdb
