/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/bitset.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/query_builders.hpp>
#include <arcticdb/pipeline/read_query.hpp>
#include <arcticdb/pipeline/index_segment_reader.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>

#include <algorithm>
#include <span>

namespace arcticdb::pipelines {

void build_row_read_query_filters(
        const ReadQuery& query, bool dynamic_schema, bool column_groups, std::vector<FilterQuery>& queries
);

std::vector<FilterQuery> build_update_query_filters(
        const std::optional<IndexRange>& range, const stream::Index& index, const IndexRange& index_range,
        bool dynamic_schema, bool column_groups
);

std::optional<CombinedQuery> combine_filter_functions(std::vector<FilterQuery>& filters);

std::vector<SliceAndKey> filter_index(
        const index::IndexSegmentReader& index_segment_reader, std::optional<CombinedQuery>&& query
);

std::optional<util::BitSet> requested_column_bitset_including_index(
        const StreamDescriptor& desc, const std::optional<std::vector<std::string>>& columns
);

void get_column_bitset_in_context(const ReadQuery& query, const std::shared_ptr<PipelineContext>& pipeline_context);

std::vector<FilterQuery> get_column_bitset_and_query_functions(
        const ReadQuery& query, const std::shared_ptr<PipelineContext>& pipeline_context, bool dynamic_schema,
        bool column_groups
);

inline std::vector<SliceAndKey> strictly_before(const IndexRange& range, std::span<const SliceAndKey> input) {
    std::vector<SliceAndKey> output;
    std::ranges::copy_if(input, std::back_inserter(output), [&](const auto& sk) {
        // Key's index ranges are end exclusive
        return sk.key().index_range().end_ <= range.start_;
    });
    return output;
}

inline std::vector<SliceAndKey> strictly_after(const IndexRange& range, std::span<const SliceAndKey> input) {
    std::vector<SliceAndKey> output;
    std::ranges::copy_if(input, std::back_inserter(output), [&](const auto& sk) {
        // Index range filters are end inclusive
        return sk.key().index_range().start_ > range.end_;
    });
    return output;
}

} // namespace arcticdb::pipelines
