/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/processing/clause_utils.hpp>

namespace arcticdb {

namespace pipelines {
struct InputFrame;
}

struct CompactDataClause {
    /*
     * The algorithm chosen identifies collections of row slices that can be combined and/or split such that the
     * resulting segments on disk all have rows_per_segment rows to within a tolerance of 33%. An algorithm that only
     * combines segments was considered as it would be simpler to both reason about and implement. However, there will
     * always be pathological cases of updating single row dataframes between existing segments that could make some
     * row slices grow in an unbounded manner. A dynamic programming model was also considered, which would find an
     * optimal distribution of rows in each slice for a given input distribution. However, this was rejected on the
     * grounds that small changes to the input distribution could cause large changes to the optimal output
     * distribution, resulting in all of the data being resliced after a small append, for instance.
     */
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    uint64_t rows_per_segment_;
    std::shared_ptr<pipelines::InputFrame> frame_;
    uint64_t min_rows_per_segment_;
    uint64_t max_rows_per_segment_;
    bool dynamic_schema_;

    CompactDataClause(
            uint64_t rows_per_segment,
            std::shared_ptr<pipelines::InputFrame> frame = std::shared_ptr<pipelines::InputFrame>()
    );
    ARCTICDB_MOVE_COPY_DEFAULT(CompactDataClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>& ranges_and_keys);

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const;

    void set_processing_config(const ProcessingConfig& processing_config);

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager);

    FrameSchema modify_schema(FrameSchema&& schema) const;

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const;

    [[nodiscard]] std::string to_string() const;

    [[nodiscard]] bool row_ranges_all_acceptable_lengths(const std::set<pipelines::RowRange>& row_ranges) const;

    [[nodiscard]] std::set<pipelines::RowRange> structure_row_ranges(const std::set<pipelines::RowRange>& row_ranges
    ) const;

  private:
    void add_segment_from_frame(
            const ProcessingUnit& proc, size_t col_range_start, std::vector<SegmentInMemory>& segments
    ) const;
};

} // namespace arcticdb
