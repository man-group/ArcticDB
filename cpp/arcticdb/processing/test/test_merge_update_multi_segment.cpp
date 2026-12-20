/* Copyright 2025 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/processing/test/test_merge_update_common.hpp>

using namespace arcticdb;
using namespace arcticdb::merge_update_test;
using namespace std::ranges;

TEST(MergeUpdateInsertIndexSpansMultipleSegments, LastIndexValueSameAsNextSegmentFirstTwoOverlapingSegments) {
    constexpr static std::array fields{
            FieldRef{{DataType::INT64, Dimension::Dim0}, "a"}, FieldRef{{DataType::INT32, Dimension::Dim0}, "b"}
    };
    constexpr static int rows_per_segment = 5;
    constexpr static int cols_per_segment = 1;
    constexpr static int num_rows = 27;
    constexpr static int num_row_slices = (num_rows + rows_per_segment - 1) / rows_per_segment;
    ASSERT_EQ(num_row_slices, 6);
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
    // Assuming segment indexing starts from 0, segment 1 ends with 9 and segment 2 starts with 9
    auto [segments, col_ranges, row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, num_rows>{1,  2,  3,  4,  5,  6,  7,  8,  9,  9,  9,  9,  10, 11,
                                            12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24},
            iota_view{int64_t{0}, int64_t{num_rows}},
            iota_view{0, int{num_rows}}
    );
    ASSERT_EQ(segments.size(), 12);
    // Will be inserted in segment 2
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array<timestamp, 3>{9, 9, 9}, std::array<int64_t, 3>{10, 8, 120}, std::array{100, 200, 300}
    );
    std::vector<RangesAndKey> ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    ASSERT_EQ(ranges_and_keys.size(), 12);
    auto component_manager = std::make_shared<ComponentManager>();
    constexpr static MergeStrategy strategy{
            .matched = MergeAction::UPDATE, .not_matched_by_target = MergeAction::INSERT
    };
    MergeUpdateClause clause = create_clause(strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_EQ(structure_indices.size(), 2);
    ASSERT_EQ(structure_indices[0].size(), 4);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{5, 10}, RowRange{5, 10}, RowRange{10, 15}, RowRange{10, 15}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{6, 10}, TimestampRange{6, 10}, TimestampRange{9, 13}, TimestampRange{9, 13}}
    ));
    ASSERT_EQ(structure_indices[1].size(), 2);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{10, 15}, RowRange{10, 15}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{9, 13}, TimestampRange{9, 13}}
    ));
    std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 2);

    {
        ASSERT_EQ(entities.size(), 4);
        ASSERT_EQ(structured_entities[0].size(), 4);
        const ProcessingUnit& processing_unit =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager, clause.process(std::move(structured_entities[0]))
                );
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(processing_unit.row_ranges_->size(), 2);
        ASSERT_EQ(processing_unit.col_ranges_->size(), 2);
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                std::numeric_limits<size_t>::max(),
                cols_per_segment,
                std::array<timestamp, 8>{6, 7, 8, 9, 9, 9, 9, 9},
                std::array<int64_t, 8>{5, 6, 7, 8, 9, 10, 11, 120},
                std::array{5, 6, 7, 200, 9, 100, 11, 300}
        );
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
    {
        ASSERT_EQ(structured_entities[1].size(), 2);
        const ProcessingUnit& processing_unit =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager, clause.process(std::move(structured_entities[1]))
                );
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(processing_unit.row_ranges_->size(), 2);
        ASSERT_EQ(processing_unit.col_ranges_->size(), 2);
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                std::numeric_limits<size_t>::max(),
                cols_per_segment,
                std::array<timestamp, 3>{10, 11, 12},
                std::array<int64_t, 3>{12, 13, 14},
                std::array{12, 13, 14}
        );
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
}

TEST(MergeUpdateInsertIndexSpansMultipleSegments, LastIndexValueSameAsNextSegmentFirstThreeOverlappingSegments) {
    constexpr static std::array fields{
            FieldRef{{DataType::INT64, Dimension::Dim0}, "a"}, FieldRef{{DataType::INT32, Dimension::Dim0}, "b"}
    };
    constexpr static int rows_per_segment = 5;
    constexpr static int cols_per_segment = 1;
    constexpr static int num_rows = 27;
    constexpr static int num_row_slices = (num_rows + rows_per_segment - 1) / rows_per_segment;
    ASSERT_EQ(num_row_slices, 6);
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
    // Assuming segment indexing starts from 0, segment 1 ends with 9 and segment 2 starts with 9
    auto [segments, col_ranges, row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, num_rows>{1, 2, 3, 4,  5,  6,  7,  8,  9,  9,  9,  9,  9, 9,
                                            9, 9, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19},
            iota_view{int64_t{0}, int64_t{num_rows}},
            iota_view{0, int{num_rows}}
    );
    ASSERT_EQ(segments.size(), 12);
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc,
            std::array<timestamp, 7>{8, 9, 9, 9, 9, 10, 11},
            std::array<int64_t, 7>{100, 10, 8, 120, 15, 17, 100},
            std::array{100, 200, 300, 400, 500, 600, 700}
    );
    std::vector<RangesAndKey> ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    ASSERT_EQ(ranges_and_keys.size(), 12);
    auto component_manager = std::make_shared<ComponentManager>();
    constexpr static MergeStrategy strategy{
            .matched = MergeAction::UPDATE, .not_matched_by_target = MergeAction::INSERT
    };
    MergeUpdateClause clause = create_clause(strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_EQ(structure_indices.size(), 2);
    ASSERT_EQ(structure_indices[0].size(), 6);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{
                    RowRange{5, 10},
                    RowRange{5, 10},
                    RowRange{10, 15},
                    RowRange{10, 15},
                    RowRange{15, 20},
                    RowRange{15, 20}
            }
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{
                    TimestampRange{6, 10},
                    TimestampRange{6, 10},
                    TimestampRange{9, 10},
                    TimestampRange{9, 10},
                    TimestampRange{9, 13},
                    TimestampRange{9, 13}
            }
    ));
    ASSERT_EQ(structure_indices[1].size(), 2);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{15, 20}, RowRange{15, 20}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{9, 13}, TimestampRange{9, 13}}
    ));
    std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 6);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 2);

    {
        ASSERT_EQ(structured_entities[0].size(), 6);
        const ProcessingUnit& processing_unit =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager, clause.process(std::move(structured_entities[0]))
                );
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(processing_unit.row_ranges_->size(), 2);
        ASSERT_EQ(processing_unit.col_ranges_->size(), 2);
        const auto expected = slice_data_into_segments<TimeseriesIndex>(
                desc,
                std::numeric_limits<size_t>::max(), // Slicing is not implemented for insertion
                cols_per_segment,
                std::array<timestamp, 14>{6, 7, 8, 8, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9},
                std::array<int64_t, 14>{5, 6, 7, 100, 8, 9, 10, 11, 12, 13, 14, 15, 16, 120},
                std::array{5, 6, 7, 100, 300, 9, 200, 11, 12, 13, 14, 500, 16, 400}
        );
        for (size_t i = 0; i < std::get<0>(expected).size(); ++i) {
            ASSERT_EQ(*(processing_unit.segments_->at(i)), std::get<0>(expected)[i]);
        }
    }
    {
        const ProcessingUnit& processing_unit =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager, clause.process(std::move(structured_entities[1]))
                );
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(processing_unit.row_ranges_->size(), 2);
        ASSERT_EQ(processing_unit.col_ranges_->size(), 2);
        const auto expected = slice_data_into_segments<TimeseriesIndex>(
                desc,
                std::numeric_limits<size_t>::max(), // Slicing is not implemented for insertion
                cols_per_segment,
                std::array<timestamp, 4>{10, 11, 11, 12},
                std::array<int64_t, 4>{17, 18, 100, 19},
                std::array{600, 18, 700, 19}
        );
        for (size_t i = 0; i < std::get<0>(expected).size(); ++i) {
            ASSERT_EQ(*(processing_unit.segments_->at(i)), std::get<0>(expected)[i]);
        }
    }
}

TEST(MergeUpdateInsertIndexSpansMultipleSegments, TwoGroupsOfSegmentsWithMatchingLastIndexValue) {
    constexpr static std::array fields{
            FieldRef{{DataType::INT64, Dimension::Dim0}, "a"}, FieldRef{{DataType::INT32, Dimension::Dim0}, "b"}
    };
    constexpr static int rows_per_segment = 5;
    constexpr static int cols_per_segment = 1;
    constexpr static int num_rows = 27;
    constexpr static int num_row_slices = (num_rows + rows_per_segment - 1) / rows_per_segment;
    ASSERT_EQ(num_row_slices, 6);
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
    // [1, 2, 3, 4, 5],      -> [1;6)
    // [6, 7, 8, 9, 9],      -> [6;10)
    // [9, 9, 9, 9, 9],      -> [9;10)
    // [9, 9, 10, 10, 10],   -> [9;11)
    // [10, 10, 10, 11, 12], -> [10;13)
    // [13, 14]              -> [13;15)
    auto [segments, col_ranges, row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, num_rows>{1, 2, 3, 4,  5,  6,  7,  8,  9,  9,  9,  9,  9, 9,
                                            9, 9, 9, 10, 10, 10, 10, 10, 10, 11, 12, 13, 14},
            iota_view{int64_t{0}, int64_t{num_rows}},
            iota_view{0, int{num_rows}}
    );
    ASSERT_EQ(segments.size(), 12);
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc,
            std::array<timestamp, 15>{8, 9, 9, 9, 9, 9, 9, 10, 10, 10, 10, 10, 11, 11, 13},
            std::array<int64_t, 15>{100, 11, 16, 13, 100, 8, 200, 19, 100, 17, 20, 300, 400, 23, 500},
            iota_view{0, 15} | std::views::transform([](const auto x) { return x * 100; })
    );
    std::vector<RangesAndKey> ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    ASSERT_EQ(ranges_and_keys.size(), 12);
    auto component_manager = std::make_shared<ComponentManager>();
    constexpr static MergeStrategy strategy{
            .matched = MergeAction::UPDATE, .not_matched_by_target = MergeAction::INSERT
    };
    MergeUpdateClause clause = create_clause(strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_EQ(structure_indices.size(), 4);
    ASSERT_EQ(structure_indices[0].size(), 6);
    ASSERT_TRUE(std::ranges::equal(structure_indices[0], std::array{0, 1, 2, 3, 4, 5}));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{
                    RowRange{5, 10},
                    RowRange{5, 10},
                    RowRange{10, 15},
                    RowRange{10, 15},
                    RowRange{15, 20},
                    RowRange{15, 20}
            }
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[0] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{
                    TimestampRange{6, 10},
                    TimestampRange{6, 10},
                    TimestampRange{9, 10},
                    TimestampRange{9, 10},
                    TimestampRange{9, 11},
                    TimestampRange{9, 11}
            }
    ));
    ASSERT_EQ(structure_indices[1].size(), 4);
    ASSERT_TRUE(std::ranges::equal(structure_indices[1], std::array{4, 5, 6, 7}));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{15, 20}, RowRange{15, 20}, RowRange{20, 25}, RowRange{20, 25}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[1] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{9, 11}, TimestampRange{9, 11}, TimestampRange{10, 13}, TimestampRange{10, 13}}
    ));
    ASSERT_EQ(structure_indices[2].size(), 2);
    ASSERT_TRUE(std::ranges::equal(structure_indices[2], std::array{6, 7}));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[2] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{20, 25}, RowRange{20, 25}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[2] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[2] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{10, 13}, TimestampRange{10, 13}}
    ));
    ASSERT_EQ(structure_indices[3].size(), 2);
    ASSERT_TRUE(std::ranges::equal(structure_indices[3], std::array{8, 9}));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[3] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].row_range(); }),
            std::array{RowRange{25, 27}, RowRange{25, 27}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[3] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            structure_indices[3] |
                    std::views::transform([&](const size_t idx) { return ranges_and_keys[idx].key_.time_range(); }),
            std::array{TimestampRange{13, 15}, TimestampRange{13, 15}}
    ));

    std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 10);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 4);

    {
        ASSERT_EQ(structured_entities[0].size(), 6);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])),
                std::array{1, 1, 1, 1, 2, 2}
        ));
        const ProcessingUnit& processing_unit = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured_entities[0])));
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 15>{6, 7, 8, 8, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9},
                std::array<int64_t, 15>{5, 6, 7, 100, 8, 9, 10, 11, 12, 13, 14, 15, 16, 100, 200},
                std::array{5, 6, 7, 0, 500, 9, 10, 100, 12, 300, 14, 15, 200, 400, 600}
        );
        ASSERT_EQ(processing_unit.segments_->size(), expected_segments.size());
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
    {
        ASSERT_EQ(structured_entities[1].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[1])),
                std::array{2, 2, 2, 2}
        ));
        const ProcessingUnit& processing_unit = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured_entities[1])));
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 8>{10, 10, 10, 10, 10, 10, 10, 10},
                std::array<int64_t, 8>{17, 18, 19, 20, 21, 22, 100, 300},
                std::array{900, 18, 700, 1000, 21, 22, 800, 1100}
        );
        ASSERT_EQ(processing_unit.segments_->size(), expected_segments.size());
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
    {
        ASSERT_EQ(structured_entities[2].size(), 2);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[2])),
                std::array{2, 2}
        ));
        const ProcessingUnit& processing_unit = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured_entities[2])));
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 3>{11, 11, 12},
                std::array<int64_t, 3>{23, 400, 24},
                std::array{1300, 1200, 24}
        );
        ASSERT_EQ(processing_unit.segments_->size(), expected_segments.size());
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
    {
        ASSERT_EQ(structured_entities[3].size(), 2);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[3])),
                std::array{1, 1}
        ));
        const ProcessingUnit& processing_unit = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured_entities[3])));
        auto [expected_segments, _c, _r] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 3>{13, 13, 14},
                std::array<int64_t, 3>{25, 500, 26},
                std::array{25, 1400, 26}
        );
        ASSERT_EQ(processing_unit.segments_->size(), expected_segments.size());
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
    }
}

struct MergeUpdateInsertIndexSpansMultipleSegmentsChain : testing::Test {
    MergeUpdateInsertIndexSpansMultipleSegmentsChain() {
        std::tie(segments, col_ranges, row_ranges) = slice_data_into_segments<TimeseriesIndex>(
                desc,
                rows_per_segment,
                cols_per_segment,
                std::array<timestamp, num_rows>{0,  1,  2,  4,  5,  6,  6,  6,  6,  6, 10,
                                                11, 11, 13, 15, 15, 16, 17, 17, 19, 20},
                iota_view{int64_t{0}, int64_t{num_rows}},
                iota_view{0, int{num_rows}}
        );
        ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    }

    void assert_processing_result(
            const MergeUpdateClause& clause, std::vector<EntityId>&& entities,
            const std::span<const SegmentInMemory> expected_segments, const std::span<const RowRange> row_ranges
    ) const {
        const ProcessingUnit& processing_unit = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(entities)));
        ASSERT_EQ(processing_unit.segments_->size(), expected_segments.size());
        ASSERT_EQ(processing_unit.segments_->size(), 2);
        ASSERT_EQ(*processing_unit.segments_->at(0), expected_segments[0]);
        ASSERT_EQ(*processing_unit.segments_->at(1), expected_segments[1]);
        ASSERT_TRUE(std::ranges::equal(
                (*processing_unit.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), row_ranges
        ));
    }

    constexpr static int rows_per_segment = 3;
    constexpr static int cols_per_segment = 1;
    constexpr static int num_rows = 21;
    constexpr static int num_row_slices = (num_rows + rows_per_segment - 1) / rows_per_segment;
    static_assert(num_row_slices == 7, "Number of row slices should be 7");
    constexpr static std::array fields{
            FieldRef{{DataType::INT64, Dimension::Dim0}, "a"},
            FieldRef{{DataType::INT32, Dimension::Dim0}, "b"}
    };
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
    std::shared_ptr<ComponentManager> component_manager = std::make_shared<ComponentManager>();
    std::vector<SegmentInMemory> segments;
    std::vector<RowRange> row_ranges;
    std::vector<ColRange> col_ranges;
    std::vector<RangesAndKey> ranges_and_keys;
};

TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain, SourceInRowSlice0) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array<timestamp, 2>{0, 2}, std::array<int64_t, 2>{0, 10}, std::array{100, 200}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1}}));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{RowRange{0, 3}, RowRange{0, 3}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 2);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 1);
    ASSERT_EQ(structured_entities[0].size(), 2);
    ASSERT_TRUE(std::ranges::equal(
            std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])), std::array{1, 1}
    ));
    auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            100'000,
            cols_per_segment,
            std::array<timestamp, 4>{0, 1, 2, 2},
            std::array<int64_t, 4>{0, 1, 2, 10},
            std::array{100, 1, 2, 200}
    );
    constexpr static std::array expected_row_ranges{RowRange{0, 3}, RowRange{0, 3}};
    assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
}

// Even when the source value does not span multiple segments structure by processing will structure by time slice and
// load all segments in the time slice of the segment containing the value. This is because the strategy for slicing is
// selected globally based on the merge strategy. It can be refined so that structure by time slice is used only on
// subset of the segments, though this will result in more complicated logic for the structuring and processing.
// Related to Monday 12379148034
TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain, SourceInRowSlice1ValueIsNotInMultipleSegments) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array{timestamp{5}}, std::array{int64_t{4}}, std::array{100}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1, 2, 3, 4, 5}}));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{RowRange{3, 6}, RowRange{3, 6}, RowRange{6, 9}, RowRange{6, 9}, RowRange{9, 12}, RowRange{9, 12}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}, ColRange{1, 2}, ColRange{2, 3}}
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 6);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 1);
    ASSERT_EQ(structured_entities[0].size(), 6);
    ASSERT_TRUE(std::ranges::equal(
            std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])),
            std::array{1, 1, 1, 1, 1, 1}
    ));
    auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            100'000,
            cols_per_segment,
            std::array<timestamp, 9>{4, 5, 6, 6, 6, 6, 6, 10, 11},
            std::array<int64_t, 9>{3, 4, 5, 6, 7, 8, 9, 10, 11},
            std::array{3, 100, 5, 6, 7, 8, 9, 10, 11}
    );
    constexpr static std::array expected_row_ranges{RowRange{3, 12}, RowRange{3, 12}};
    assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
}

TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain, SourceInRowSlice1ValueIsInMultipleSegments) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc,
            std::array<timestamp, 4>{6, 6, 6, 6},
            std::array<int64_t, 4>{9, 5, 6, 100},
            std::array{100, 200, 300, 400}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(
            std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1, 2, 3, 4, 5}, {4, 5, 6, 7}})
    );
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{
                    RowRange{3, 6},
                    RowRange{3, 6},
                    RowRange{6, 9},
                    RowRange{6, 9},
                    RowRange{9, 12},
                    RowRange{9, 12},
                    RowRange{12, 15},
                    RowRange{12, 15}
            }
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3}
            }
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 8);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 2);
    {
        ASSERT_EQ(structured_entities[0].size(), 6);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])),
                std::array{1, 1, 1, 1, 2, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 8>{4, 5, 6, 6, 6, 6, 6, 6},
                std::array<int64_t, 8>{3, 4, 5, 6, 7, 8, 9, 100},
                std::array{3, 4, 200, 300, 7, 8, 100, 400}
        );
        constexpr static std::array expected_row_ranges{RowRange{3, 10}, RowRange{3, 10}};
        assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
    }
    {
        ASSERT_EQ(structured_entities[1].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[1])),
                std::array{2, 2, 1, 1}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 5>{10, 11, 11, 13, 15},
                std::array<int64_t, 5>{10, 11, 12, 13, 14},
                std::array{10, 11, 12, 13, 14}
        );
        constexpr static std::array expected_row_ranges{RowRange{10, 15}, RowRange{10, 15}};
        assert_processing_result(clause, std::move(structured_entities[1]), expected_segments, expected_row_ranges);
    }
}

// This exhibits suboptimal behavior. This is because structure for processing structures by time slice and selects time
// slices that contain the source value. In this case the source value is contained in 3 time slices and time slices can
// overlap. So all segments for the first time slice are loaded even though there's nothing to process. Strategy for
// fixing this is laid out in Monday 12379148034.
// Note: In the worst case this will load 3 time slices and all segments in those time slices.
TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain, SourceInRowSlice3) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array{timestamp{11}}, std::array{int64_t{100}}, std::array{100}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices, std::vector<std::vector<size_t>>{{0, 1, 2, 3, 4, 5}, {4, 5, 6, 7}, {6, 7, 8, 9}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{
                    RowRange{3, 6},
                    RowRange{3, 6},
                    RowRange{6, 9},
                    RowRange{6, 9},
                    RowRange{9, 12},
                    RowRange{9, 12},
                    RowRange{12, 15},
                    RowRange{12, 15},
                    RowRange{15, 18},
                    RowRange{15, 18}
            }
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3}
            }
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 10);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 3);

    {
        ASSERT_EQ(structured_entities[0].size(), 6);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])),
                std::array{1, 1, 1, 1, 2, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 7>{4, 5, 6, 6, 6, 6, 6},
                std::array<int64_t, 7>{3, 4, 5, 6, 7, 8, 9},
                std::array{3, 4, 5, 6, 7, 8, 9}
        );
        constexpr static std::array expected_row_ranges{RowRange{3, 10}, RowRange{3, 10}};
        assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
    }
    {
        ASSERT_EQ(structured_entities[1].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[1])),
                std::array{2, 2, 2, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 4>{10, 11, 11, 11},
                std::array<int64_t, 4>{10, 11, 12, 100},
                std::array{10, 11, 12, 100}
        );
        constexpr static std::array expected_row_ranges{RowRange{10, 13}, RowRange{10, 13}};
        assert_processing_result(clause, std::move(structured_entities[1]), expected_segments, expected_row_ranges);
    }
    {
        ASSERT_EQ(structured_entities[2].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[2])),
                std::array{2, 2, 1, 1}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 5>{13, 15, 15, 16, 17},
                std::array<int64_t, 5>{13, 14, 15, 16, 17},
                std::array{13, 14, 15, 16, 17}
        );
        constexpr static std::array expected_row_ranges{RowRange{13, 18}, RowRange{13, 18}};
        assert_processing_result(clause, std::move(structured_entities[2]), expected_segments, expected_row_ranges);
    }
}

TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain, SourceInRowSlice5) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array{timestamp{15}}, std::array{int64_t{100}}, std::array{100}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(
            structure_indices, std::vector<std::vector<size_t>>{{0, 1, 2, 3}, {2, 3, 4, 5}, {4, 5, 6, 7}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{
                    RowRange{9, 12},
                    RowRange{9, 12},
                    RowRange{12, 15},
                    RowRange{12, 15},
                    RowRange{15, 18},
                    RowRange{15, 18},
                    RowRange{18, 21},
                    RowRange{18, 21}
            }
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3},
                    ColRange{1, 2},
                    ColRange{2, 3}
            }
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 8);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 3);
    {
        ASSERT_EQ(structured_entities[0].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])),
                std::array{1, 1, 2, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 4>{6, 10, 11, 11},
                std::array<int64_t, 4>{9, 10, 11, 12},
                std::array{9, 10, 11, 12}
        );
        constexpr static std::array expected_row_ranges{RowRange{9, 13}, RowRange{9, 13}};
        assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
    }
    {
        ASSERT_EQ(structured_entities[1].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[1])),
                std::array{2, 2, 2, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 4>{13, 15, 15, 15},
                std::array<int64_t, 4>{13, 14, 15, 100},
                std::array{13, 14, 15, 100}
        );
        constexpr static std::array expected_row_ranges{RowRange{13, 16}, RowRange{13, 16}};
        assert_processing_result(clause, std::move(structured_entities[1]), expected_segments, expected_row_ranges);
    }
    {
        ASSERT_EQ(structured_entities[2].size(), 4);
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[2])),
                std::array{2, 2, 1, 1}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc,
                100'000,
                cols_per_segment,
                std::array<timestamp, 5>{16, 17, 17, 19, 20},
                std::array<int64_t, 5>{16, 17, 18, 19, 20},
                std::array{16, 17, 18, 19, 20}
        );
        constexpr static std::array expected_row_ranges{RowRange{16, 21}, RowRange{16, 21}};
        assert_processing_result(clause, std::move(structured_entities[2]), expected_segments, expected_row_ranges);
    }
}

TEST_F(MergeUpdateInsertIndexSpansMultipleSegmentsChain,
       InsertInRowSlice3WithoutColumnMatchingDoesNotTriggerGroupingByTimeSlice) {
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array{timestamp{7}}, std::array{int64_t{100}}, std::array{100}
    );
    MergeUpdateClause clause = create_clause(update_and_insert_strategy, component_manager, std::move(input_frame));
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1}}));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.row_range(); }),
            std::array{RowRange{9, 12}, RowRange{9, 12}}
    ));
    ASSERT_TRUE(std::ranges::equal(
            ranges_and_keys | std::views::transform([](const auto& rk) { return rk.col_range(); }),
            std::array{ColRange{1, 2}, ColRange{2, 3}}
    ));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    ASSERT_EQ(entities.size(), 2);
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 1);
    ASSERT_EQ(structured_entities[0].size(), 2);
    ASSERT_TRUE(std::ranges::equal(
            std::get<0>(component_manager->get_components<EntityFetchCount>(structured_entities[0])), std::array{1, 1}
    ));
    auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            100'000,
            cols_per_segment,
            std::array<timestamp, 4>{6, 7, 10, 11},
            std::array<int64_t, 4>{9, 100, 10, 11},
            std::array{9, 100, 10, 11}
    );
    constexpr static std::array expected_row_ranges{RowRange{9, 12}, RowRange{9, 12}};
    assert_processing_result(clause, std::move(structured_entities[0]), expected_segments, expected_row_ranges);
}
TEST(MergeUpdateInsertBackSharedGroup, InsertsIntoBackSharedMiddleGroup) {
    auto component_manager = std::make_shared<ComponentManager>();
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor(
            "s", std::array{FieldRef{{DataType::INT64, Dimension::Dim0}, "a"}}
    );
    auto [segments, col_ranges, row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            2,
            1,
            std::array<timestamp, 8>{10, 20, 20, 30, 30, 40, 40, 50},
            std::array<int64_t, 8>{0, 1, 2, 3, 4, 5, 6, 7}
    );
    auto ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    auto [input_frame, input_frame_owner] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array<timestamp, 3>{15, 25, 35}, std::array<int64_t, 3>{1000, 1001, 1002}
    );
    MergeUpdateClause clause =
            create_clause(update_and_insert_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1}, {1, 2}, {2, 3}}));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured.size(), 3);
    {
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc, 100'000, 1, std::array<timestamp, 4>{10, 15, 20, 20}, std::array<int64_t, 4>{0, 1000, 1, 2}
        );
        constexpr static std::array expected_row_ranges{RowRange{0, 3}};
        const ProcessingUnit proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured[0])));
        ASSERT_EQ(proc.segments_->size(), 1);
        EXPECT_EQ(*proc.segments_->at(0), expected_segments[0]);
        ASSERT_TRUE(std::ranges::equal(
                (*proc.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), expected_row_ranges
        ));
    }
    {
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc, 100'000, 1, std::array<timestamp, 3>{25, 30, 30}, std::array<int64_t, 3>{1001, 3, 4}
        );
        constexpr static std::array expected_row_ranges{RowRange{3, 5}};
        const ProcessingUnit proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured[1])));
        ASSERT_EQ(proc.segments_->size(), 1);
        EXPECT_EQ(*proc.segments_->at(0), expected_segments[0]);
        ASSERT_TRUE(std::ranges::equal(
                (*proc.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), expected_row_ranges
        ));
    }
    {
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc, 100'000, 1, std::array<timestamp, 4>{35, 40, 40, 50}, std::array<int64_t, 4>{1002, 5, 6, 7}
        );
        constexpr static std::array expected_row_ranges{RowRange{5, 8}};
        const ProcessingUnit proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured[2])));
        ASSERT_EQ(proc.segments_->size(), 1);
        EXPECT_EQ(*proc.segments_->at(0), expected_segments[0]);
        ASSERT_TRUE(std::ranges::equal(
                (*proc.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), expected_row_ranges
        ));
    }
}

TEST(MergeUpdateInsertOnlySharedSlice, InsertsIntoChainWithSharedBoundaries) {
    constexpr MergeStrategy insert_only_strategy{.not_matched_by_target = MergeAction::INSERT};
    auto component_manager = std::make_shared<ComponentManager>();
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor(
            "s", std::array{FieldRef{{DataType::INT64, Dimension::Dim0}, "a"}}
    );
    auto [segments, col_ranges, row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            2,
            1,
            std::array<timestamp, 8>{10, 20, 20, 30, 30, 40, 40, 50},
            std::array<int64_t, 8>{0, 1, 2, 3, 4, 5, 6, 7}
    );
    auto ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    auto [input_frame, input_frame_owner] =
            input_frame_from_tensors<TimeseriesIndex>(desc, std::array<timestamp, 1>{25}, std::array<int64_t, 1>{1000});
    MergeUpdateClause clause = create_clause(insert_only_strategy, component_manager, std::move(input_frame), {"a"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_TRUE(std::ranges::equal(structure_indices, std::vector<std::vector<size_t>>{{0, 1}, {1, 2}}));
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::vector{col_ranges},
            std::vector{row_ranges},
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured.size(), 2);
    {
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured[0])), std::array{1, 2}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc, 100'000, 1, std::array<timestamp, 3>{10, 20, 20}, std::array<int64_t, 3>{0, 1, 2}
        );
        constexpr static std::array expected_row_ranges{RowRange{0, 3}};
        const ProcessingUnit proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured[0])));
        ASSERT_EQ(proc.segments_->size(), 1);
        EXPECT_EQ(*proc.segments_->at(0), expected_segments[0]);
        ASSERT_TRUE(std::ranges::equal(
                (*proc.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), expected_row_ranges
        ));
    }
    {
        ASSERT_TRUE(std::ranges::equal(
                std::get<0>(component_manager->get_components<EntityFetchCount>(structured[1])), std::array{2, 1}
        ));
        auto [expected_segments, _r, _c] = slice_data_into_segments<TimeseriesIndex>(
                desc, 100'000, 1, std::array<timestamp, 4>{25, 30, 30, 40}, std::array<int64_t, 4>{1000, 3, 4, 5}
        );
        constexpr static std::array expected_row_ranges{RowRange{3, 6}};
        const ProcessingUnit proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<RowRange>,
                std::shared_ptr<ColRange>,
                EntityFetchCount>(*component_manager, clause.process(std::move(structured[1])));
        ASSERT_EQ(proc.segments_->size(), 1);
        EXPECT_EQ(*proc.segments_->at(0), expected_segments[0]);
        ASSERT_TRUE(std::ranges::equal(
                (*proc.row_ranges_) | std::views::transform([](const auto& rr) { return *rr; }), expected_row_ranges
        ));
    }
}
