/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_set>

#include <arcticdb/entity/stream_descriptor.hpp>
#include <arcticdb/pipeline/ranges_and_key.hpp>
#include <arcticdb/processing/component_manager.hpp>
#include <arcticdb/processing/processing_unit.hpp>
#include <arcticdb/entity/frame_schema.hpp> // every Clause class requires this.

namespace arcticdb {

using RangesAndKey = pipelines::RangesAndKey;

enum class ProcessingStructure {
    ROW_SLICE,
    TIME_BUCKETED,
    HASH_BUCKETED,
    ALL,
    MULTI_SYMBOL,
    ONE_COL_SLICE_MULTIPLE_ROW_SLICES
};

struct KeepCurrentIndex {};
struct KeepCurrentTopLevelIndex {};
using NewIndex = std::string;

// Contains constant data about the clause identifiable at construction time
struct ClauseInfo {
    // The arrangement of segments this clause needs in order for processing to be done correctly
    ProcessingStructure input_structure_{ProcessingStructure::ROW_SLICE};
    // The arrangement of segment this clause produces
    ProcessingStructure output_structure_{ProcessingStructure::ROW_SLICE};
    // Whether it makes sense to combine this clause with specifying which columns to view in a call to read or similar
    bool can_combine_with_column_selection_{true};
    // The names of the columns that are needed for this clause to make sense
    // Could either be on disk, or columns created by earlier clauses in the processing pipeline
    // Empty if this clause does not have specific input columns (e.g. it operates on all columns)
    std::unordered_set<std::string> input_columns_;
    // KeepCurrentIndex if this clause does not modify the index in any way
    // KeepCurrentTopLevelIndex if this clause requires multi-index levels>0 to be dropped, but otherwise does not
    // modify it NewIndex if this clause has changed the index to a new (supplied) name
    std::variant<KeepCurrentIndex, KeepCurrentTopLevelIndex, NewIndex> index_{KeepCurrentIndex()};
    // Whether this clause operates on one or multiple symbols
    bool multi_symbol_{false};
};

// Changes how the clause behaves based on information only available after it is constructed
struct ProcessingConfig {
    bool dynamic_schema_{false};
    uint64_t total_rows_{0};
    IndexDescriptor::Type index_type_{IndexDescriptor::Type::UNKNOWN};
};

// Used when restructuring segments inbetween clauses with differing ProcessingStructures
struct RangesAndEntity {
    explicit RangesAndEntity(
            EntityId id, std::shared_ptr<pipelines::RowRange> row_range, std::shared_ptr<pipelines::ColRange> col_range,
            std::optional<TimestampRange>&& timestamp_range = std::nullopt
    ) :
        id_(id),
        row_range_(std::move(row_range)),
        col_range_(std::move(col_range)),
        timestamp_range_(std::move(timestamp_range)) {}
    ARCTICDB_MOVE_COPY_DEFAULT(RangesAndEntity)

    [[nodiscard]] const pipelines::RowRange& row_range() const { return *row_range_; }

    [[nodiscard]] const pipelines::ColRange& col_range() const { return *col_range_; }

    [[nodiscard]] timestamp start_time() const { return timestamp_range_->first; }

    [[nodiscard]] timestamp end_time() const { return timestamp_range_->second; }

    friend bool operator==(const RangesAndEntity& left, const RangesAndEntity& right) {
        return *left.row_range_ == *right.row_range_ && *left.col_range_ == *right.col_range_ &&
               left.timestamp_range_ == right.timestamp_range_;
    }

    bool operator!=(const RangesAndEntity& right) const { return !(*this == right); }

    EntityId id_;
    std::shared_ptr<pipelines::RowRange> row_range_;
    std::shared_ptr<pipelines::ColRange> col_range_;
    std::optional<TimestampRange> timestamp_range_;
};

template<typename T>
requires util::any_of<T, RangesAndKey, RangesAndEntity>
std::vector<std::vector<size_t>> structure_by_row_slice(std::vector<T>& ranges);

std::vector<std::vector<size_t>> structure_by_time_slice(std::span<RangesAndKey> ranges);

std::vector<std::vector<EntityId>> structure_by_row_slice(
        ComponentManager& component_manager, std::vector<std::vector<EntityId>>&& entity_ids_vec
);

std::vector<std::vector<EntityId>> structure_by_row_slice(
        ComponentManager& component_manager, std::vector<EntityId>&& entity_ids_vec
);

std::vector<std::vector<EntityId>> offsets_to_entity_ids(
        const std::vector<std::vector<size_t>>& offsets, const std::vector<RangesAndEntity>& ranges_and_entities
);

/*
 * On entry to a clause, construct ProcessingUnits from the input entity IDs. These will be provided by the
 * structure_for_processing method for the first clause in the pipeline and for clauses whose expected input structure
 * differs from the previous clause's output structure. Otherwise, these come directly from the previous clause.
 */
template<class... Args>
ProcessingUnit gather_entities(ComponentManager& component_manager, const std::vector<EntityId>& entity_ids) {
    ProcessingUnit res;
    auto components = component_manager.get_components_and_decrement_refcount<Args...>(entity_ids);
    (
            [&] {
                auto component = std::move(std::get<std::vector<Args>>(components));
                if constexpr (std::is_same_v<Args, std::shared_ptr<SegmentInMemory>>) {
                    res.set_segments(std::move(component));
                } else if constexpr (std::is_same_v<Args, std::shared_ptr<pipelines::RowRange>>) {
                    res.set_row_ranges(std::move(component));
                } else if constexpr (std::is_same_v<Args, std::shared_ptr<pipelines::ColRange>>) {
                    res.set_col_ranges(std::move(component));
                } else if constexpr (std::is_same_v<Args, std::shared_ptr<AtomKey>>) {
                    res.set_atom_keys(std::move(component));
                } else if constexpr (std::is_same_v<Args, EntityFetchCount>) {
                    res.set_entity_fetch_count(std::move(component));
                } else {
                    static_assert(sizeof(Args) == 0, "Unexpected component type provided in gather_entities");
                }
            }(),
            ...
    );
    return res;
}

std::vector<EntityId> push_entities(
        ComponentManager& component_manager, ProcessingUnit&& proc, EntityFetchCount entity_fetch_count = 1
);

std::shared_ptr<std::vector<EntityFetchCount>> generate_segment_fetch_counts(
        std::span<const std::vector<size_t>> processing_unit_indexes, size_t num_segments
);

void check_column_presence(
        FrameSchema& schema, const std::unordered_set<std::string>& required_columns, std::string_view clause_name
);

void check_is_timeseries(const StreamDescriptor& stream_descriptor, std::string_view clause_name);

} // namespace arcticdb
