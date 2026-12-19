/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/processing/clauses/stats_generation.hpp>

namespace arcticdb {

using namespace pipelines;

std::vector<EntityId> ColumnStatsGenerationClause::process(std::vector<EntityId>&& entity_ids) const {
    internal::check<ErrorCode::E_INVALID_ARGUMENT>(
            !entity_ids.empty(), "ColumnStatsGenerationClause::process does not make sense with no processing units"
    );
    auto proc = gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
            *component_manager_, std::move(entity_ids)
    );
    std::vector<ColumnStatsAggregatorData> aggregators_data;
    internal::check<ErrorCode::E_INVALID_ARGUMENT>(
            static_cast<bool>(column_stats_aggregators_),
            "ColumnStatsGenerationClause::process does not make sense with no aggregators"
    );
    for (const auto& agg : *column_stats_aggregators_) {
        aggregators_data.emplace_back(agg.get_aggregator_data());
    }

    for (auto agg_data : folly::enumerate(aggregators_data)) {
        auto input_column_name = column_stats_aggregators_->at(agg_data.index).get_input_column_name();
        auto input_column = proc.get(input_column_name);
        if (std::holds_alternative<ColumnWithStrings>(input_column)) {
            auto input_column_with_strings = std::get<ColumnWithStrings>(input_column);
            agg_data->aggregate(input_column_with_strings);
        } else {
            if (!processing_config_.dynamic_schema_)
                internal::raise<ErrorCode::E_ASSERTION_FAILURE>(
                        "Unable to resolve column denoted by aggregation operator: '{}'", input_column_name
                );
        }
    }

    const auto& row_ranges = proc.row_ranges_.value();
    const auto& row_range = *row_ranges.at(0);
    for (const auto& other : row_ranges) {
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                other->first == row_range.first && other->second == row_range.second,
                "Expected all data segments in one processing unit to have the same row range"
        );
    }
    ColumnStatsRow column_stats_row{.row_range = row_range, .stats = {}};
    for (const auto& agg_data : folly::enumerate(aggregators_data)) {
        auto finalized = agg_data->finalize();
        column_stats_row.stats.insert(
                column_stats_row.stats.end(),
                std::make_move_iterator(finalized.begin()),
                std::make_move_iterator(finalized.end())
        );
    }
    return component_manager_->add_entities(std::vector{std::move(column_stats_row)});
}

} // namespace arcticdb
