/* Copyright 2025 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */
#pragma once

#include <gtest/gtest.h>
#include <arcticdb/processing/clause_merge_update.hpp>
#include <arcticdb/processing/schema_combine.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/util/test/segment_generation_utils.hpp>
#include <arcticdb/util/test/input_frame_utils.hpp>
#include <arcticdb/pipeline/write_frame.hpp>

namespace arcticdb::merge_update_test {

using namespace arcticdb;
using namespace std::ranges;

inline constexpr size_t rows_per_segment = 100'000;

inline constexpr MergeStrategy update_only_strategy{.matched = MergeAction::UPDATE};
inline constexpr MergeStrategy update_and_insert_strategy{
        .matched = MergeAction::UPDATE,
        .not_matched_by_target = MergeAction::INSERT
};

inline constexpr std::array non_string_fields = {
        FieldRef(TypeDescriptor(DataType::INT8, Dimension::Dim0), "int8"),
        FieldRef(TypeDescriptor(DataType::UINT32, Dimension::Dim0), "uint32"),
        FieldRef(TypeDescriptor(DataType::BOOL8, Dimension::Dim0), "bool8"),
        FieldRef(TypeDescriptor(DataType::FLOAT32, Dimension::Dim0), "float32"),
        FieldRef(TypeDescriptor(DataType::NANOSECONDS_UTC64, Dimension::Dim0), "timestamp")
};

inline StreamDescriptor non_string_fields_ts_index_descriptor() {
    return TimeseriesIndex::default_index().create_stream_descriptor("Source", non_string_fields);
}

inline StreamDescriptor non_string_fields_rowcount_index_descriptor() {
    return RowCountIndex::default_index().create_stream_descriptor("Source", non_string_fields);
}

template<typename T>
std::vector<std::shared_ptr<T>> wrap_in_shared_ptr(std::vector<T>&& v) {
    std::vector<std::shared_ptr<T>> res;
    res.reserve(v.size());
    std::ranges::transform(v, std::back_inserter(res), [](T& x) { return std::make_shared<T>(std::move(x)); });
    return res;
}

inline std::vector<RangesAndKey> generate_ranges_and_keys(
        const StreamDescriptor& source_descriptor, const std::span<const SegmentInMemory> segments,
        const std::span<const ColRange> col_ranges, const std::span<const RowRange> row_ranges
) {
    std::vector<RangesAndKey> ranges_and_keys;
    ranges_and_keys.reserve(segments.size());
    for (size_t i = 0; i < segments.size(); ++i) {
        const auto [start_ts, end_ts] = [&]() -> std::pair<timestamp, timestamp> {
            if (source_descriptor.index().type() == IndexDescriptor::Type::ROWCOUNT) {
                return {0, 0};
            }
            return {*segments[i].scalar_at<timestamp>(0, 0u),
                    *segments[i].scalar_at<timestamp>(static_cast<position_t>(segments[i].row_count() - 1), 0u)};
        }();
        ranges_and_keys.emplace_back(
                row_ranges[i],
                col_ranges[i],
                AtomKeyBuilder()
                        .start_index(start_ts)
                        .end_index(end_ts + 1)
                        .build<KeyType::TABLE_DATA>(source_descriptor.id())
        );
    }
    return ranges_and_keys;
}

template<std::ranges::random_access_range... Other>
void sort_by_rowslice(std::span<RowRange> rows, std::span<ColRange> cols, Other&... other) {
    std::vector<size_t> correct_positions(rows.size());
    std::iota(correct_positions.begin(), correct_positions.end(), 0);
    std::ranges::sort(correct_positions, [&](const size_t i, const size_t j) {
        return std::tie(rows[i], cols[i]) < std::tie(rows[j], cols[j]);
    });
    []<std::ranges::random_access_range... T>(const std::span<const size_t> positions, T&... ts) {
        util::BitSet used;
        used.resize(positions.size());
        for (size_t i = 0; i < positions.size(); ++i) {
            if (used[i] || positions[i] == i) {
                continue;
            }
            auto temp = std::tuple{std::move(ts[i])...};
            size_t current = i;
            while (positions[current] != i) {
                size_t next = positions[current];
                ((ts[current] = std::move(ts[next])), ...);
                used[current] = true;
                current = next;
            }
            [&]<size_t... Is>(std::index_sequence<Is...>) {
                ((ts[current] = std::move(std::get<Is>(temp))), ...);
            }(std::make_index_sequence<sizeof...(T)>{});
            used[current] = true;
        }
    }(correct_positions, rows, cols, other...);
}

inline MergeUpdateClause create_clause(
        const MergeStrategy strategy, std::shared_ptr<ComponentManager> component_manager, InputFrame&& input_frame,
        std::vector<std::string> on = {}, bool match_na = false
) {
    auto strat = strategy;
    strat.match_na = match_na;
    FrameSchema source_output_schema = schema_from_input_frame(input_frame);
    auto frame = std::make_shared<InputFrame>(std::move(input_frame));
    // Same conversion as merge_update_impl. WriteToSegmentTask adds the index column itself.
    FrameSlice full_slice{
            std::make_shared<StreamDescriptor>(frame->desc().clone()),
            ColRange{frame->desc().index().field_count(), frame->desc().field_count()},
            RowRange{0, frame->num_rows}
    };
    MergeUpdateClause clause(std::move(on), strat, std::move(source_output_schema), rows_per_segment);
    clause.set_source(std::get<1>(WriteToSegmentTask(frame, std::move(full_slice))()), false);
    clause.set_component_manager(std::move(component_manager));
    return clause;
}

inline std::vector<EntityId> push_selected_entities(
        ComponentManager& component_manager, const std::span<const std::vector<size_t>> structure_indices,
        std::vector<SegmentInMemory>&& segments_in, std::vector<ColRange>&& col_ranges_in,
        std::vector<RowRange>&& row_ranges_in, std::vector<RangesAndKey>&& ranges_and_keys
) {
    std::vector<std::shared_ptr<SegmentInMemory>> segments;
    std::vector<std::shared_ptr<ColRange>> col_ranges;
    std::vector<std::shared_ptr<RowRange>> row_ranges;
    std::vector<std::shared_ptr<AtomKey>> atom_keys;

    util::BitSet used(segments_in.size());
    for (const size_t i : structure_indices | std::views::join) {
        if (used[i]) {
            continue;
        }
        used[i] = true;
        RangesAndKey& range_and_key = ranges_and_keys[i];
        size_t segment_to_add = 0;
        while (segment_to_add < segments_in.size() && (col_ranges_in[segment_to_add] != range_and_key.col_range() ||
                                                       row_ranges_in[segment_to_add] != range_and_key.row_range())) {
            ++segment_to_add;
        }
        util::check(
                segment_to_add < segments_in.size(),
                "Could not find segment for row range {} and col range {}",
                range_and_key.row_range(),
                range_and_key.col_range()
        );
        segments.push_back(std::make_shared<SegmentInMemory>(std::move(segments_in[segment_to_add])));
        col_ranges.push_back(std::make_shared<ColRange>(range_and_key.col_range()));
        row_ranges.push_back(std::make_shared<RowRange>(range_and_key.row_range()));
        atom_keys.push_back(std::make_shared<AtomKey>(std::move(range_and_key.key_)));
    }
    const size_t num_entities = used.count();
    std::vector<EntityFetchCount> fetch_counts = *generate_segment_fetch_counts(structure_indices, num_entities);
    return component_manager.add_entities(
            std::move(segments),
            std::move(col_ranges),
            std::move(row_ranges),
            std::move(atom_keys),
            std::move(fetch_counts)
    );
}

inline std::vector<SegmentInMemory> clone_segments(std::span<const SegmentInMemory> segments) {
    std::vector<SegmentInMemory> result;
    result.reserve(segments.size());
    std::ranges::transform(segments, std::back_inserter(result), [](const auto& segment) { return segment.clone(); });
    return result;
}

struct MergeUpdateClauseUpdateStrategyTestBase {
    MergeUpdateClauseUpdateStrategyTestBase(
            const StreamDescriptor& desc, MergeStrategy strategy,
            std::tuple<std::vector<SegmentInMemory>, std::vector<ColRange>, std::vector<RowRange>>&& data
    ) :
        descriptor_(desc),
        strategy_(strategy) {
        auto [segments, col_ranges, row_ranges] = std::move(data);
        sort_by_rowslice(row_ranges, col_ranges, segments);
        ranges_and_keys_ = generate_ranges_and_keys(descriptor_, segments, col_ranges, row_ranges);
        row_ranges_ = std::move(row_ranges);
        col_ranges_ = std::move(col_ranges);
        segments_ = std::move(segments);
    }

    MergeUpdateClause create_clause(InputFrame&& input_frame, std::vector<std::string> on = {}) const {
        return merge_update_test::create_clause(strategy_, component_manager_, std::move(input_frame), std::move(on));
    }

    std::vector<EntityId> push_entities(const std::span<const std::vector<size_t>> structure_indices) {
        return push_selected_entities(
                *component_manager_,
                structure_indices,
                std::move(segments_),
                std::move(col_ranges_),
                std::move(row_ranges_),
                std::move(ranges_and_keys_)
        );
    }

    StreamDescriptor descriptor_;
    std::vector<RangesAndKey> ranges_and_keys_;
    std::shared_ptr<ComponentManager> component_manager_ = std::make_shared<ComponentManager>();
    MergeStrategy strategy_;
    std::vector<SegmentInMemory> segments_;
    std::vector<RowRange> row_ranges_;
    std::vector<ColRange> col_ranges_;
};

inline std::vector<std::vector<EntityId>> structure_entities(
        const std::span<const std::vector<size_t>> structure_indices, const std::vector<EntityId>& entities
) {
    std::vector<std::vector<EntityId>> structured_entities;
    structured_entities.reserve(structure_indices.size());
    std::ranges::transform(
            structure_indices,
            std::back_inserter(structured_entities),
            [&](std::span<const size_t> indices) {
                std::vector<EntityId> result;
                result.reserve(indices.size());
                std::ranges::transform(indices, std::back_inserter(result), [&](const size_t idx) {
                    return entities[idx];
                });
                return result;
            }
    );
    return structured_entities;
}

} // namespace arcticdb::merge_update_test
