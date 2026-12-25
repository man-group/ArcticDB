/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/version/merge_options.hpp>
#include <arcticdb/util/string_utils.hpp>

#include <optional>
#include <vector>
#include <string>
#include <memory>

namespace arcticdb {

struct HashedSource;

/// Used only by the MergeUpdateClause. Do not use in other clauses. The merge update clause expects it's the only
/// clause adding this entity and then after read_modify_write it reads it in order to compute the correct row ranges
/// accounting for insertion. If any other piece of code adds this entity to the component manager the merge updates
/// will iterate over them as well, producing wrong results. See merge_update_impl and Monday 12618296803
struct MergeUpdateRowSlicingInfoComponent {
    MergeUpdateRowSlicingInfoComponent() = default;
    MergeUpdateRowSlicingInfoComponent(int num_segments, int segment_index, size_t num_rows) :
        num_segments_(num_segments),
        segment_index_(segment_index),
        num_rows_(num_rows) {}
    int num_segments_ = 1;
    int segment_index_ = 0;
    size_t num_rows_ = 0;
};

/// Used only by the MergeUpdateClause, and only for row-count indexed targets. After the pipeline finishes,
/// write_inserted_row_range_data (via source_rows_to_insert_for_row_range_merge_update) intersects this component
/// across *all* entities that carry it to decide which source rows to append. If any other piece of code adds this
/// component the intersection will silently drop bits and rows will not be inserted. All instances added within a
/// single merge must have the same size.
struct MergeUpdateNotMatchedSourceRowsComponent {
    MergeUpdateNotMatchedSourceRowsComponent() = default;
    MergeUpdateNotMatchedSourceRowsComponent(std::shared_ptr<util::BitSet> unmatched_source_rows) :
        unmatched_source_rows(std::move(unmatched_source_rows)) {}
    operator util::BitSet&() { return *unmatched_source_rows; }
    std::shared_ptr<util::BitSet> unmatched_source_rows;
};

/// This clause will perform update values or insert values based on strategy_ in a segment. The source of new
/// values is the source_ member. Source and target must have the same index type. There are two actions:
///
/// UPDATE: For a particular row in the segment if there's a row in source_ for which all values in the columns listed
/// in on and the index (only in case if timeseries) match update will be performed.
///
/// INSERT: Each row in source_ not matched by the target will be inserted
struct MergeUpdateClause {
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    /// Defines the order in which the columns will be iterated. Currently, it's the same as the order in which the user
    /// passed it via the API. In future query optimization can reoder it. Does not contain duplicates.
    std::vector<std::string> on_;
    /// Used to check if a column is in on_ without performing a linear search.
    ankerl::unordered_dense::set<std::string, util::TransparentStringHash, std::equal_to<>> on_set_;
    MergeStrategy strategy_;

    /// The source converted to a segment by WriteToSegmentTask
    SegmentInMemory source_;
    bool fake_index_name_ = false;
    MergeUpdateClause(
            std::vector<std::string>&& on, MergeStrategy strategy, FrameSchema source_output_schema,
            size_t rows_per_segment
    );
    ARCTICDB_MOVE_COPY_DEFAULT(MergeUpdateClause)

    void set_source(SegmentInMemory source, bool fake_index_name);

    /// Row range indexes require full table scan
    /// In case of timestamp index this will filter out only the ranges and keys whose index span contains at least one
    /// value from the source index. This does not mean that there's a match only that a match is possible. A crucial
    /// assumption is that the source is ordered. This means that after ranges_and_keys are ordered by row slice we can
    /// perform only forward iteration over the source index to find matches (except the edge of one segment starting
    /// with the same value as the previous ends, see below)
    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>&);

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const;

    void set_processing_config(const ProcessingConfig&);

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager);

    FrameSchema modify_schema(FrameSchema&& schema) const;

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const;

    [[nodiscard]] std::string to_string() const;

    class MatchRecord {
      public:
        MatchRecord(
                std::span<ProcessingUnit> row_slices, const HashedSource& hashed_source,
                std::span<const size_t> on_field_indices, const MergeStrategy& strategy,
                std::optional<std::span<const timestamp>> source_index
        );
        [[nodiscard]] size_t total_unmatched_source_rows() const;
        [[nodiscard]] const ankerl::unordered_dense::map<size_t, size_t>& matched_rows(size_t target_row_slice) const;
        [[nodiscard]] bool has_matched_target_rows() const;
        [[nodiscard]] std::optional<size_t> source_row_to_update_target(size_t row_slice, size_t target_row) const;
        [[nodiscard]] const util::BitSet& unmatched_source_rows() const;
        [[nodiscard]] const util::BitSet& matched_source_rows() const;

      private:
        /// For each row slice, for each target row, keep the source row to update this row. Source rows are relative
        /// to the first source row of the processing unit.
        std::vector<ankerl::unordered_dense::map<size_t, size_t>> source_row_to_update_target_;
        /// Used to mark which source rows of the processing unit are matched. If the i-th source row is not matched
        /// the bitmap value will be 0. And that row must be inserted (in case the strategy requires insert)
        util::BitSet matched_source_rows_;
        util::BitSet unmatched_source_rows_;
    };

  private:
    std::vector<ProcessingUnit> update_and_insert(
            const MatchRecord& match_record, const StreamDescriptor& target_descriptor,
            std::vector<ProcessingUnit>&& row_slices, std::pair<size_t, size_t> source_start_end
    ) const;

    std::vector<ProcessingUnit> update(
            const MatchRecord& match_record, std::vector<ProcessingUnit>&& row_slices,
            std::pair<size_t, size_t> source_start_end
    ) const;

    /// Filter segments which will be affected by the merge. The complexity is O(m * log(n)) where n is the number
    /// of rows in the source data and m is the number of row slices in the library
    std::vector<std::vector<size_t>> structure_for_processing_log(std::vector<RangesAndKey>& ranges_and_keys);

    /// For each processing group, identified by its row range, stores the first and last row in the source that
    /// overlaps with it. The interval is closed in the start and open in the end: [start, end). The key is the row
    /// range rather than the timestamp range because overlapping-window groups can share a timestamp range when
    /// boundary index values repeat.
    ankerl::unordered_dense::map<pipelines::RowRange, std::pair<size_t, size_t>> source_start_end_for_row_range_;
    std::pair<size_t, size_t> get_source_start_end(std::span<const ProcessingUnit> row_slice) const;

    [[nodiscard]] bool must_structure_by_time_slice() const;

    /// The whole source column at field_index. Rows are absolute positions in the source.
    [[nodiscard]] ColumnWithStrings get_source_column(size_t field_index) const;
    /// The source index, which is always dense. If range is given, only the rows in [range.first, range.second).
    [[nodiscard]] std::span<const timestamp> get_source_index(
            std::optional<std::pair<size_t, size_t>> range = std::nullopt
    ) const;
    [[nodiscard]] bool is_source_datetime() const;
    [[nodiscard]] size_t source_row_count() const;
    [[nodiscard]] const StreamDescriptor* get_source_descriptor() const;

    FrameSchema source_output_schema_;

    size_t rows_per_segment_;

    /// Field index in the source of each column to match: the timestamp index, if any, followed by the columns in on_.
    /// Set by set_source.
    std::vector<size_t> on_field_indices_;
    /// The whole source hashed on the columns to match, shared by all processing units. Only for row range indexed
    /// data, set by structure_for_processing.
    std::shared_ptr<const HashedSource> row_range_hashed_source_;
};

} // namespace arcticdb
