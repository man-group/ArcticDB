/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once
#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/version/merge_options.hpp>

#include <optional>
#include <vector>
#include <string>
#include <memory>

namespace arcticdb {

struct HashedSource;
struct UpsertContext;

struct MergeOnColumn {
    std::string name;
    std::optional<size_t> source_field;
    std::optional<TypeDescriptor> source_type;
    bool in_target = true;
    TypeDescriptor match_type;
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
            size_t rows_per_segment, bool dynamic_schema
    );
    ARCTICDB_MOVE_COPY_DEFAULT(MergeUpdateClause)

    void set_source(SegmentInMemory source, bool fake_index_name);

    void set_target_schema(FrameSchema target_schema);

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
                std::span<const MergeOnColumn> on_columns, bool dynamic_schema, size_t num_index_fields,
                const MergeStrategy& strategy, std::optional<std::span<const timestamp>> source_index
        );
        MatchRecord(size_t row_slice_count, size_t source_row_count);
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

    [[nodiscard]] MatchRecord match(std::span<ProcessingUnit> row_slices, std::pair<size_t, size_t> source_start_end)
            const;

  private:
    std::vector<ProcessingUnit> update_and_insert(
            const MatchRecord& match_record, const StreamDescriptor& target_descriptor,
            std::vector<ProcessingUnit>&& row_slices, std::pair<size_t, size_t> source_start_end
    ) const;

    void merge_dynamic_schema_columns(
            const MatchRecord& match_record, std::span<const ProcessingUnit> row_slices, const UpsertContext& context,
            std::span<ProcessingUnit> result
    ) const;

    [[nodiscard]] size_t output_column_index(const StreamDescriptor& descriptor, size_t field_index) const;

    [[nodiscard]] std::vector<size_t> columns_to_emit(
            std::span<const ProcessingUnit> row_slices, bool writes_source_rows
    ) const;

    std::vector<ProcessingUnit> update(
            const MatchRecord& match_record, std::vector<ProcessingUnit>&& row_slices,
            std::pair<size_t, size_t> source_start_end
    ) const;

    std::vector<ProcessingUnit> update_dynamic_schema(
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
    ankerl::unordered_dense::map<RowRange, std::pair<size_t, size_t>> source_start_end_for_row_range_;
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
    bool dynamic_schema_;

    /// The columns to match: the timestamp index, if any, followed by the columns in on_. Set by set_source under
    /// static schema and by set_target_schema under dynamic schema.
    std::vector<MergeOnColumn> on_columns_;
    std::optional<StreamDescriptor> output_descriptor_;
    size_t num_index_fields_ = 0;
    bool no_match_possible_ = false;

    struct OutputColumn {
        std::string name;
        TypeDescriptor type;
        std::optional<size_t> source_field = std::nullopt;
        bool on = false;
    };
    std::vector<OutputColumn> output_columns_;
    ankerl::unordered_dense::map<std::string, size_t, util::TransparentStringHash, std::equal_to<>>
            output_column_by_name_;

    /// The whole source hashed on the columns to match, shared by all processing units. Only for row range indexed
    /// data, set by structure_for_processing.
    std::shared_ptr<const HashedSource> row_range_hashed_source_;
};

} // namespace arcticdb
