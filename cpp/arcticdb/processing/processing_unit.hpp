/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/processing/component_manager.hpp>
#include <arcticdb/processing/expression_context.hpp>
#include <arcticdb/processing/expression_node.hpp>
#include <arcticdb/pipeline/ranges_and_key.hpp>
#include <unordered_map>
#include <vector>

namespace arcticdb {
enum class PipelineOptimisation : uint8_t { SPEED, MEMORY };

namespace pipelines {
struct SliceAndKey;
}

/*
 * A processing unit is designed to be used in conjunction with the clause processing framework.
 * At the start of each clause's process method ProcessingUnits are constructed from the provided entity IDs.
 * All clauses at time of writing need segments, row ranges, and column ranges. Some also require atom keys and
 * the partitioning bucket. In this case the previous clause must have populated these fields in the component
 * manager for the specified entity IDs, otherwise an assertion will fail.
 * At the end of the clause process method, any of these optional fields that are present will be pushed to the
 * component manager.
 * For the components stored in vectors, the vectors must be the same length, and the segment, row range, column
 * range, and atom key that share an index in their respective vectors are associated.
 *
 * In addition, the expression context is a constant, representing the AST for computing expressions in filter and
 * projection clauses.
 */
struct ProcessingUnit {
    std::optional<std::vector<std::shared_ptr<SegmentInMemory>>> segments_;
    std::optional<std::vector<std::shared_ptr<pipelines::RowRange>>> row_ranges_;
    std::optional<std::vector<std::shared_ptr<pipelines::ColRange>>> col_ranges_;
    std::optional<std::vector<std::shared_ptr<AtomKey>>> atom_keys_;
    std::optional<bucket_id> bucket_;
    std::optional<std::vector<uint64_t>> entity_fetch_count_;

    std::shared_ptr<ExpressionContext> expression_context_;

    /*
     * Memoization of results after applying an ExpressionNode to this processing unit. Keyed on the node's label_ with
     * a deep comparison on hits. One slot per label, colliding writes are dropped.
     *
     * The raw ExpressionNode pointers are owned by expression_context_, declared above so it outlives this map, and
     * the tree is not mutated while computing, so the pointers stay valid for the map's lifetime.
     */
    std::unordered_map<std::string, std::pair<const ExpressionNode*, VariantData>> computed_data_;

    ProcessingUnit() = default;

    ProcessingUnit(
            SegmentInMemory&& seg, std::optional<pipelines::RowRange>&& row_range = std::nullopt,
            std::optional<pipelines::ColRange>&& col_range = std::nullopt
    ) {
        auto segment_in_memory = std::move(seg);
        auto rows = row_range.value_or(pipelines::RowRange(0, segment_in_memory.row_count()));
        auto cols = col_range.value_or(pipelines::ColRange(
                0,
                segment_in_memory.is_null() ? 0
                                            : segment_in_memory.descriptor().field_count() -
                                                      segment_in_memory.descriptor().index().field_count()
        ));
        segments_.emplace({std::make_shared<SegmentInMemory>(std::move(segment_in_memory))});
        row_ranges_.emplace({std::make_shared<pipelines::RowRange>(std::move(rows))});
        col_ranges_.emplace({std::make_shared<pipelines::ColRange>(std::move(cols))});
    }

    void set_segments(std::vector<std::shared_ptr<SegmentInMemory>>&& segments) {
        segments_.emplace(std::move(segments));
    }

    void set_row_ranges(std::vector<std::shared_ptr<pipelines::RowRange>>&& row_ranges) {
        row_ranges_.emplace(std::move(row_ranges));
    }

    void set_col_ranges(std::vector<std::shared_ptr<pipelines::ColRange>>&& col_ranges) {
        col_ranges_.emplace(std::move(col_ranges));
    }

    void set_atom_keys(std::vector<std::shared_ptr<AtomKey>>&& atom_keys) { atom_keys_.emplace(std::move(atom_keys)); }

    void set_bucket(bucket_id bucket) { bucket_.emplace(bucket); }

    void set_entity_fetch_count(std::vector<uint64_t>&& entity_fetch_count) {
        entity_fetch_count_.emplace(entity_fetch_count);
    }

    void apply_filter(util::BitSet&& bitset, PipelineOptimisation optimisation);

    void truncate(size_t start_row, size_t end_row);

    void set_expression_context(const std::shared_ptr<ExpressionContext>& expression_context) {
        expression_context_ = expression_context;
    }

    // Resolve a data column against the segments in this processing unit.
    VariantData get(const ColumnName& column_name);
};

std::vector<ProcessingUnit> split_by_row_slice(ProcessingUnit&& proc);

std::vector<pipelines::SliceAndKey> collect_segments(ProcessingUnit&& proc);

} // namespace arcticdb
