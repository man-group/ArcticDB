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

// Used by head and tail to discard rows not requested by the user
struct RowRangeClause {
    enum class RowRangeType : uint8_t { HEAD, TAIL, RANGE };

    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    RowRangeType row_range_type_;
    // As passed into head or tail
    int64_t n_{0};

    // User provided values, which are used to calculate start and end.
    // Both can be provided with negative values to wrap indices.
    int64_t user_provided_start_{0};
    int64_t user_provided_end_{0};

    // Row range to keep. Zero-indexed, inclusive of start, exclusive of end.
    // If the RowRangeType is `HEAD` or `TAIL`, this is calculated from `n` and
    // the total rows as passed in by `set_processing_config`.
    // If the RowRangeType is `RANGE`, then start and end are set using the
    // user-provided values as passed in by `set_processing_config`.
    uint64_t start_{0};
    uint64_t end_{0};

    explicit RowRangeClause(RowRangeType row_range_type, int64_t n) : row_range_type_(row_range_type), n_(n) {
        clause_info_.input_structure_ = ProcessingStructure::ALL;
    }

    explicit RowRangeClause(std::optional<int64_t> start, std::optional<int64_t> end) {
        // start and end both absent is a no-op, the Python layer just skips the clause in this case
        util::check(start || end, "Expect at least one of start and end to be present");
        if (start && end) {
            row_range_type_ = RowRangeType::RANGE;
            user_provided_start_ = *start;
            user_provided_end_ = *end;
        } else if (start) {
            // start=0 and end absent is a no-op, the Python layer just skips the clause in this case
            util::check(start != 0, "Did not expect end=nullopt and start==0");
            row_range_type_ = RowRangeType::TAIL;
            n_ = -1 * start.value();
        } else if (end) {
            row_range_type_ = RowRangeType::HEAD;
            n_ = end.value();
        }
        clause_info_.input_structure_ = ProcessingStructure::ALL;
    }

    RowRangeClause() = delete;

    ARCTICDB_MOVE_COPY_DEFAULT(RowRangeClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>& ranges_and_keys);

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const { return clause_info_; }

    void set_processing_config(const ProcessingConfig& processing_config);

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager) {
        component_manager_ = component_manager;
    }

    FrameSchema modify_schema(FrameSchema&& schema) const { return schema; }

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const {
        util::raise_rte("RowRangeClause::join_schemas should never be called");
    }

    [[nodiscard]] std::string to_string() const;

    void calculate_start_and_end(size_t total_rows);
};

} // namespace arcticdb
