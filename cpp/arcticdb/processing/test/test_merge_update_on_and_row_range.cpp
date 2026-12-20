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

// ===========================================================================
// Tests for the on_ parameter of MergeUpdateClause
// ===========================================================================

/// Target: 10 rows, ts=[0..9], int8=[0..9], uint32=[0..9], bool8=[all zeros],
/// float32=[0.f..9.f], timestamp col=[0..9].
/// 2 row slices of 5 rows each; 2 col slices per row slice:
///   col slice 0 → ColRange(1, 4) covering "int8", "uint32", "bool8"
///   col slice 1 → ColRange(4, 6) covering "float32", "timestamp"
struct MergeUpdateClauseOnParameterTest : MergeUpdateClauseUpdateStrategyTestBase, testing::Test {
    MergeUpdateClauseOnParameterTest() :
        MergeUpdateClauseUpdateStrategyTestBase(
                non_string_fields_ts_index_descriptor(), update_only_strategy,
                slice_data_into_segments<TimeseriesIndex>(
                        non_string_fields_ts_index_descriptor(), rows_per_segment_, cols_per_segment_,
                        std::array<timestamp, num_rows_>{0, 1, 1, 1, 3, 3, 3, 3, 4, 5},
                        iota_view(static_cast<int8_t>(0), static_cast<int8_t>(num_rows_)),
                        iota_view(static_cast<unsigned>(0), static_cast<unsigned>(num_rows_)),
                        iota_view(0, num_rows_) | views::transform([](auto x) -> bool { return x % 2 == 1; }),
                        iota_view(0, num_rows_) | views::transform([](auto x) { return static_cast<float>(x); }),
                        iota_view(timestamp{0}, timestamp{num_rows_})
                )
        ) {
        constexpr static size_t rand_seed = 0;
        std::mt19937 g(rand_seed);
        shuffle(ranges_and_keys_, g);
    }

    constexpr static int num_rows_ = 10;
    constexpr static int rows_per_segment_ = 5;
    constexpr static int cols_per_segment_ = 3;

    [[nodiscard]] size_t column_slices_per_row_slice() const {
        return (descriptor_.field_count() + cols_per_segment_ - 1) / cols_per_segment_;
    }
};

/// The source index matches ts=3 in the first segment, but "int8"=99 != target int8=3.
TEST_F(MergeUpdateClauseOnParameterTest, OneOnColumn_IndexMatchesButColumnDiffers) {
    auto [input_frame, source_data] = input_frame_from_tensors<TimeseriesIndex>(
            descriptor_,
            std::array{timestamp{1}},
            std::array<int8_t, 1>{99},
            std::array{0u},
            std::array{false},
            std::array{0.f},
            std::array{timestamp{0}}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    // The first row range is matched. It contains two column slices.
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 1);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(ranges_and_keys_.size(), segments_to_process);
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].row_range(), RowRange(0, 5));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].row_range(), RowRange(0, 5));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].col_range(), ColRange(1, 4));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].col_range(), ColRange(4, 6));

    std::vector<EntityId> entities = push_entities(structure_indices);
    auto structured = structure_entities(structure_indices, entities);
    const std::vector<EntityId> result = clause.process(std::move(structured[0]));
    ASSERT_TRUE(result.empty());
}

/// Both the index and the single on_ column ("int8") match at ts=3.
/// "uint32", "bool8", "float32", "timestamp" (not in on_) are overwritten from source;
TEST_F(MergeUpdateClauseOnParameterTest, OneOnColumn_BothIndexAndColumnMatch) {
    auto [input_frame, source_data] = input_frame_from_tensors<TimeseriesIndex>(
            descriptor_,
            std::array<timestamp, 1>{0},
            std::array<int8_t, 1>{0}, // int8=3 matches target int8=3 at ts=3
            std::array{99u},
            std::array{true},
            std::array{99.f},
            std::array{timestamp{999}}
    );

    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);

    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(structure_indices.size(), row_slices_to_process);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(ranges_and_keys_.size(), segments_to_process);

    std::vector<EntityId> entities = push_entities(structure_indices);
    auto structured = structure_entities(structure_indices, entities);
    const auto result = clause.process(std::move(structured[0]));
    auto proc = gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
            *component_manager_, result
    );

    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            descriptor_,
            rows_per_segment_,
            cols_per_segment_,
            std::array<timestamp, rows_per_segment_>{0, 1, 1, 1, 3},
            std::array<int8_t, rows_per_segment_>{0, 1, 2, 3, 4},
            std::array<uint32_t, rows_per_segment_>{99, 1, 2, 3, 4},
            std::array<bool, rows_per_segment_>{true, true, false, true, false},
            std::array<float, rows_per_segment_>{99.f, 1.f, 2.f, 3.f, 4.f},
            std::array<timestamp, rows_per_segment_>{999, 1, 2, 3, 4}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);

    ASSERT_EQ(proc.segments_->size(), 2);
    ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
    ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
    ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
    ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(1, 4));
    ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(4, 6));
}

/// ts=1 is repeated 3 times. Both columns match on the third repetition but differ on the previous. Only the one where
/// all columns are matching is updated
TEST_F(MergeUpdateClauseOnParameterTest, TwoOnColumns_BothMatch) {
    auto [input_frame, source_data] = input_frame_from_tensors<TimeseriesIndex>(
            descriptor_,
            std::array<timestamp, 3>{1, 1, 1},
            std::array<int8_t, 3>{1, 100, 3},
            std::array<unsigned, 3>{100, 2, 3},
            std::array{false, false, false},
            std::array{1000.f, 1001.f, 1002.f},
            std::array<timestamp, 3>{100, 101, 102}
    );

    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8", "uint32"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 1);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 2);

    std::vector<EntityId> entities = push_entities(structure_indices);
    ASSERT_EQ(entities.size(), 2);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured.size(), 1);
    ASSERT_EQ(structured.front().size(), 2);
    const auto result = clause.process(std::move(structured[0]));
    ASSERT_EQ(result.size(), 2);
    auto proc = gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
            *component_manager_, result
    );

    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            descriptor_,
            rows_per_segment_,
            cols_per_segment_,
            std::array<timestamp, rows_per_segment_>{0, 1, 1, 1, 3},
            std::array<int8_t, rows_per_segment_>{0, 1, 2, 3, 4},
            std::array<uint32_t, rows_per_segment_>{0, 1, 2, 3, 4},
            std::array<bool, rows_per_segment_>{false, true, false, false, false},
            std::array<float, rows_per_segment_>{0, 1.f, 2.f, 1002.f, 4.f},
            std::array<timestamp, rows_per_segment_>{0, 1, 2, 102, 4}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);

    ASSERT_EQ(proc.segments_->size(), 2);
    ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
    ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
    ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
    ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(1, 4));
    ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(4, 6));
}

/// Source has two rows whose timestamps and "int8" values match entries in different row segments: ts=3 in [0,5) and
/// ts=7 in [5,10). Both segments are selected by structure_for_processing and each is independently updated by process.
TEST_F(MergeUpdateClauseOnParameterTest, OneOnColumn_SourceSpansBothRowSegments) {
    auto [input_frame, source_data] = input_frame_from_tensors<TimeseriesIndex>(
            descriptor_,
            std::array<timestamp, 3>{3, 3, 3},
            std::array<int8_t, 3>{4, 100, 6},
            std::array<unsigned, 3>{100, 200, 300},
            std::array{true, false, true},
            std::array{100.f, 200.f, 300.f},
            std::array<timestamp, 3>{1000, 2000, 3000}
    );

    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 2);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 4);
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].row_range(), RowRange(0, 5));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].row_range(), RowRange(0, 5));
    ASSERT_EQ(ranges_and_keys_[structure_indices[1][0]].row_range(), RowRange(5, 10));
    ASSERT_EQ(ranges_and_keys_[structure_indices[1][1]].row_range(), RowRange(5, 10));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].col_range(), ColRange(1, 4));
    ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].col_range(), ColRange(4, 6));
    ASSERT_EQ(ranges_and_keys_[structure_indices[1][0]].col_range(), ColRange(1, 4));
    ASSERT_EQ(ranges_and_keys_[structure_indices[1][1]].col_range(), ColRange(4, 6));

    std::vector<EntityId> entities = push_entities(structure_indices);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);

    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            non_string_fields_ts_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<timestamp, num_rows_>{0, 1, 1, 1, 3, 3, 3, 3, 4, 5},
            std::array<int8_t, num_rows_>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
            std::array<unsigned, num_rows_>{0, 1, 2, 3, 100, 5, 300, 7, 8, 9},
            std::array<bool, num_rows_>{false, true, false, true, true, true, true, true, false, true},
            std::array<float, num_rows_>{0, 1, 2, 3, 100, 5, 300, 7, 8, 9},
            std::array<timestamp, num_rows_>{0, 1, 2, 3, 1000, 5, 3000, 7, 8, 9}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const auto result = clause.process(std::move(structured[0]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );

        ASSERT_EQ(proc.segments_->size(), 2);

        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(1, 4));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(4, 6));
    }

    {
        const auto result = clause.process(std::move(structured[1]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );

        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[2]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[3]);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(5, 10));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(5, 10));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(1, 4));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(4, 6));
    }
}

struct MergeUpdateClauseUpdateStrategyRowRange : MergeUpdateClauseUpdateStrategyTestBase, testing::Test {
    MergeUpdateClauseUpdateStrategyRowRange() :
        MergeUpdateClauseUpdateStrategyTestBase(
                non_string_fields_rowcount_index_descriptor(), update_only_strategy,
                slice_data_into_segments<RowCountIndex>(
                        non_string_fields_rowcount_index_descriptor(), rows_per_segment_, cols_per_segment_,
                        std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 0},
                        iota_view(static_cast<unsigned>(0), static_cast<unsigned>(num_rows_)),
                        iota_view(0, num_rows_) | views::transform([](auto x) -> bool { return x % 2 == 1; }),
                        iota_view(0, num_rows_) | views::transform([](auto x) {
                            return x == num_rows_ - 1 ? std::numeric_limits<float>::quiet_NaN() : static_cast<float>(x);
                        }),
                        iota_view(timestamp{0}, timestamp{num_rows_})
                )
        ) {
        // Shuffle the input ranges and keys to ensure structure_for_processing sorts correctly
        constexpr static size_t rand_seed = 0;
        std::mt19937 g(rand_seed);
        shuffle(ranges_and_keys_, g);
    }
    [[nodiscard]] size_t column_slices_per_row_slice() const {
        return (descriptor_.field_count() + cols_per_segment_ - 1) / cols_per_segment_;
    }

    void assert_structure_for_processing_result(std::span<const std::vector<size_t>> structure_indices) const {
        ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].row_range(), RowRange(0, 5));
        ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].row_range(), RowRange(0, 5));
        ASSERT_EQ(ranges_and_keys_[structure_indices[1][0]].row_range(), RowRange(5, 10));
        ASSERT_EQ(ranges_and_keys_[structure_indices[1][1]].row_range(), RowRange(5, 10));
        ASSERT_EQ(ranges_and_keys_[structure_indices[2][0]].row_range(), RowRange(10, 14));
        ASSERT_EQ(ranges_and_keys_[structure_indices[2][1]].row_range(), RowRange(10, 14));
        ASSERT_EQ(ranges_and_keys_[structure_indices[0][0]].col_range(), ColRange(0, 3));
        ASSERT_EQ(ranges_and_keys_[structure_indices[0][1]].col_range(), ColRange(3, 5));
        ASSERT_EQ(ranges_and_keys_[structure_indices[1][0]].col_range(), ColRange(0, 3));
        ASSERT_EQ(ranges_and_keys_[structure_indices[1][1]].col_range(), ColRange(3, 5));
        ASSERT_EQ(ranges_and_keys_[structure_indices[2][0]].col_range(), ColRange(0, 3));
        ASSERT_EQ(ranges_and_keys_[structure_indices[2][1]].col_range(), ColRange(3, 5));
    }

    constexpr static int num_rows_ = 14;
    constexpr static int num_cols_ = non_string_fields.size();
    constexpr static int rows_per_segment_ = 5;
    constexpr static int cols_per_segment_ = 3;
};

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, RequireNonEmptyOn) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 1>{99},
            std::array{0u},
            std::array{false},
            std::array{0.f},
            std::array{timestamp{0}}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame));
    ASSERT_THROW((void)clause.structure_for_processing(ranges_and_keys_), UserInputException);
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, NonExistingOnThrows) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 2>{12, 9},
            std::array{100u, 101U},
            std::array{true, false},
            std::array{1000.f, 1001.f},
            std::array<timestamp, 2>{2000, 2001}
    );
    ASSERT_THROW((void)create_clause(std::move(input_frame), {"nonexisting"}), UserInputException);
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, MatchOneColumn_Segment1) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 2>{12, 9},
            std::array{100u, 101U},
            std::array{true, false},
            std::array{1000.f, 1001.f},
            std::array<timestamp, 2>{2000, 2001}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 3);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 6);
    assert_structure_for_processing_result(structure_indices);

    const std::vector<EntityId> entities = push_entities(structure_indices);
    ASSERT_EQ(entities.size(), segments_to_process);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured.size(), 3);
    ASSERT_TRUE(std::ranges::all_of(structured, [](const auto& vec) { return vec.size() == 2; }));
    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<RowCountIndex>(
            non_string_fields_rowcount_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 0},
            std::array<unsigned, num_rows_>{101, 1, 100, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13},
            std::array{false, true, true, true, false, true, false, true, false, true, false, true, false, true},
            std::array{
                    1001.f,
                    1.f,
                    1000.f,
                    3.f,
                    4.f,
                    5.f,
                    6.f,
                    7.f,
                    8.f,
                    9.f,
                    10.f,
                    11.f,
                    12.f,
                    std::numeric_limits<float>::quiet_NaN()
            },
            std::array<timestamp, num_rows_>{2001, 1, 2000, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const auto result = clause.process(std::move(structured[0]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[1]));
        ASSERT_TRUE(result.empty());
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[2]));
        ASSERT_TRUE(result.empty());
    }
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, MatchOneColumn_ValueInSourceMatchesMultipleRowsAcrossSegments) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 1>{33},
            std::array{100u},
            std::array{true},
            std::array{1000.f},
            std::array<timestamp, 1>{2000}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 3);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 6);
    assert_structure_for_processing_result(structure_indices);

    const std::vector<EntityId> entities = push_entities(structure_indices);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<RowCountIndex>(
            non_string_fields_rowcount_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 0},
            std::array<unsigned, num_rows_>{0, 1, 2, 100, 100, 100, 100, 100, 100, 100, 100, 11, 12, 13},
            std::array<bool, num_rows_>{
                    false, true, false, true, true, true, true, true, true, true, true, true, false, true
            },
            std::array<float, num_rows_>{
                    0.f,
                    1.,
                    2.f,
                    1000.,
                    1000.,
                    1000.,
                    1000.,
                    1000.,
                    1000.,
                    1000.,
                    1000.,
                    11.0,
                    12.0,
                    std::numeric_limits<float>::quiet_NaN()
            },
            std::array<timestamp, num_rows_>{0, 1, 2, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 11, 12, 13}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const auto result = clause.process(std::move(structured[0]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    }
    {
        const auto result = clause.process(std::move(structured[1]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(5, 10));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(5, 10));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[2]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[3]);
    }
    {
        const auto result = clause.process(std::move(structured[2]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(10, 14));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(10, 14));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[4]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[5]);
    }
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, MatchOneColumn_Segment1_Segment3) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 2>{-9, 12},
            std::array{100u, 101U},
            std::array{true, true},
            std::array{1000.f, 1001.f},
            std::array<timestamp, 2>{2000, 2001}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 3);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 6);
    assert_structure_for_processing_result(structure_indices);

    const std::vector<EntityId> entities = push_entities(structure_indices);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<RowCountIndex>(
            non_string_fields_rowcount_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 0},
            std::array<unsigned, num_rows_>{0, 1, 101, 3, 4, 5, 6, 7, 8, 9, 10, 11, 100, 13},
            std::array<bool, num_rows_>{
                    false, true, true, true, false, true, false, true, false, true, false, true, true, true
            },
            std::array<float, num_rows_>{
                    0, 1., 1001.f, 3., 4., 5., 6., 7., 8., 9., 10., 11., 1000., std::numeric_limits<float>::quiet_NaN()
            },
            std::array<timestamp, num_rows_>{0, 1, 2001, 3, 4, 5, 6, 7, 8, 9, 10, 11, 2000, 13}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[0]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[1]));
        ASSERT_TRUE(result.empty());
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[2]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(10, 14));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(10, 14));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[4]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[5]);
    }
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, MatchNaN) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 1>{100},
            std::array{200u},
            std::array{false},
            std::array{std::numeric_limits<float>::quiet_NaN()},
            std::array<timestamp, 1>{2000}
    );
    MergeUpdateClause clause =
            ::create_clause(strategy_, component_manager_, std::move(input_frame), {"float32"}, true);
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 3);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 6);
    assert_structure_for_processing_result(structure_indices);

    const std::vector<EntityId> entities = push_entities(structure_indices);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<RowCountIndex>(
            non_string_fields_rowcount_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 100},
            std::array<unsigned, num_rows_>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 200},
            std::array{false, true, false, true, false, true, false, true, false, true, false, true, false, false},
            std::array<float, num_rows_>{
                    0., 1., 2., 3., 4., 5., 6., 7., 8., 9., 10., 11., 12., std::numeric_limits<float>::quiet_NaN()
            },
            std::array<timestamp, num_rows_>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 2000}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[0]));
        ASSERT_TRUE(result.empty());
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[1]));
        ASSERT_TRUE(result.empty());
    }
    {
        const auto result = clause.process(std::move(structured[2]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(10, 14));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(10, 14));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[4]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[5]);
    }
}

TEST_F(MergeUpdateClauseUpdateStrategyRowRange, MergeOnTwoColumns_Segment1_Segment2) {
    auto [input_frame, source_data] = input_frame_from_tensors<RowCountIndex>(
            descriptor_,
            std::array<int8_t, 2>{33, 33},
            std::array{3u, 7u},
            std::array{false, false},
            std::array{1000.f, 1001.f},
            std::array<timestamp, 2>{2000, 2001}
    );
    MergeUpdateClause clause = create_clause(std::move(input_frame), {"int8", "uint32"});
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys_);
    const size_t row_slices_to_process = structure_indices.size();
    ASSERT_EQ(row_slices_to_process, 3);
    const size_t segments_to_process = row_slices_to_process * column_slices_per_row_slice();
    ASSERT_EQ(segments_to_process, 6);
    assert_structure_for_processing_result(structure_indices);

    const std::vector<EntityId> entities = push_entities(structure_indices);
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    auto [expected_segs, expected_col_ranges, expected_row_ranges] = slice_data_into_segments<RowCountIndex>(
            non_string_fields_rowcount_index_descriptor(),
            rows_per_segment_,
            cols_per_segment_,
            std::array<int8_t, num_rows_>{9, 2, 12, 33, 33, 33, 33, 33, 33, 33, 33, 6, -9, 0},
            std::array<unsigned, num_rows_>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13},
            std::array{false, true, false, false, false, true, false, false, false, true, false, true, false, true},
            std::array<float, num_rows_>{
                    0., 1., 2., 1000., 4., 5., 6., 1001., 8., 9., 10., 11., 12., std::numeric_limits<float>::quiet_NaN()
            },
            std::array<timestamp, num_rows_>{0, 1, 2, 2000, 4, 5, 6, 2001, 8, 9, 10, 11, 12, 13}
    );
    sort_by_rowslice(expected_row_ranges, expected_col_ranges, expected_segs);
    {
        const auto result = clause.process(std::move(structured[0]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(0, 5));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(0, 5));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[0]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[1]);
    }
    {
        const auto result = clause.process(std::move(structured[1]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager_, result
                );
        ASSERT_EQ(proc.segments_->size(), 2);
        ASSERT_EQ(*(*proc.row_ranges_)[0], RowRange(5, 10));
        ASSERT_EQ(*(*proc.row_ranges_)[1], RowRange(5, 10));
        ASSERT_EQ(*(*proc.col_ranges_)[0], ColRange(0, 3));
        ASSERT_EQ(*(*proc.col_ranges_)[1], ColRange(3, 5));
        ASSERT_EQ(*(*proc.segments_)[0], expected_segs[2]);
        ASSERT_EQ(*(*proc.segments_)[1], expected_segs[3]);
    }
    {
        const std::vector<EntityId> result = clause.process(std::move(structured[2]));
        ASSERT_TRUE(result.empty());
    }
}

TEST(IndexValueSpansMultipleSegments, SegmetStartsWithTheSameValueAsAnotherEnds) {
    constexpr static std::array fields{
            FieldRef({DataType::INT32, Dimension::Dim0}, "a"), FieldRef({DataType::INT32, Dimension::Dim0}, "b")
    };
    const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
    constexpr static MergeStrategy strategy = update_only_strategy;
    constexpr static size_t rows_per_segment = 3;
    constexpr static size_t cols_per_segment = 1;
    auto [target_segments, target_column_ranges, target_row_ranges] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, 6>{1, 2, 2, 2, 2, 3},
            iota_view{0, 6},
            iota_view{0, 6}
    );
    sort_by_rowslice(target_row_ranges, target_column_ranges, target_segments);

    std::vector<RangesAndKey> ranges_and_keys =
            generate_ranges_and_keys(desc, target_segments, target_column_ranges, target_row_ranges);
    auto component_manager = std::make_shared<ComponentManager>();
    auto [input_frame, source_data] = input_frame_from_tensors<TimeseriesIndex>(
            desc, std::array<timestamp, 3>{1, 2, 3}, std::array{100, 200, 300}, std::array{100, 200, 300}
    );
    MergeUpdateClause clause = create_clause(strategy, component_manager, std::move(input_frame));
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_EQ(structure_indices.size(), 2);
    std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            std::move(target_segments),
            std::move(target_column_ranges),
            std::move(target_row_ranges),
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    auto [expected_segments, expected_col_slices, expected_row_slices] = slice_data_into_segments<TimeseriesIndex>(
            desc,
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, 6>{1, 2, 2, 2, 2, 3},
            std::array{100, 200, 200, 200, 200, 300},
            std::array{100, 200, 200, 200, 200, 300}
    );
    sort_by_rowslice(expected_row_slices, expected_col_slices, expected_segments);
    for (size_t row_slice = 0; row_slice < structured_entities.size(); ++row_slice) {
        const std::vector<EntityId> result_entities = clause.process(std::move(structured_entities[row_slice]));
        auto proc =
                gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                        *component_manager, result_entities
                );
        constexpr static size_t column_slices = 2;
        ASSERT_EQ(proc.segments_->size(), column_slices);
        SCOPED_TRACE(testing::Message() << fmt::format("Row slice: {}", row_slice));
        for (size_t col_slice = 0; col_slice < proc.segments_->size(); ++col_slice) {
            SCOPED_TRACE(testing::Message() << fmt::format("Col slice: {}", col_slice));
            ASSERT_EQ(*proc.segments_->at(col_slice), expected_segments[col_slice + column_slices * row_slice]);
            ASSERT_EQ(*proc.col_ranges_->at(col_slice), expected_col_slices[col_slice + column_slices * row_slice]);
            ASSERT_EQ(*proc.row_ranges_->at(col_slice), expected_row_slices[col_slice + column_slices * row_slice]);
        }
    }
}

TEST(IndexValueSpansMultipleSegments, MultipleSegmentsConsistedOfTheSameValue) {
    for (timestamp source_index = 1; source_index < 4; ++source_index) {
        constexpr static std::array fields{
                FieldRef({DataType::INT32, Dimension::Dim0}, "a"), FieldRef({DataType::INT32, Dimension::Dim0}, "b")
        };
        constexpr static MergeStrategy strategy = update_only_strategy;
        const StreamDescriptor desc = TimeseriesIndex::default_index().create_stream_descriptor("TestStream", fields);
        auto [target_segments, target_column_ranges, target_row_ranges] = slice_data_into_segments<TimeseriesIndex>(
                desc, 2, 1, std::array<timestamp, 6>{2, 2, 2, 2, 2, 2}, iota_view{0, 6}, iota_view{0, 6}
        );
        sort_by_rowslice(target_row_ranges, target_column_ranges, target_segments);
        std::vector<RangesAndKey> ranges_and_keys =
                generate_ranges_and_keys(desc, target_segments, target_column_ranges, target_row_ranges);
        auto component_manager = std::make_shared<ComponentManager>();
        auto [input_frame, _] = input_frame_from_tensors<TimeseriesIndex>(
                desc, std::array{source_index}, std::array{100}, std::array{200}
        );
        MergeUpdateClause clause = create_clause(strategy, component_manager, std::move(input_frame));
        const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
        if (source_index != 2) {
            ASSERT_EQ(structure_indices.size(), 0);
        } else {
            ASSERT_EQ(structure_indices.size(), 3);
            std::vector<EntityId> entities = push_selected_entities(
                    *component_manager,
                    structure_indices,
                    std::move(target_segments),
                    std::move(target_column_ranges),
                    std::move(target_row_ranges),
                    std::move(ranges_and_keys)
            );
            std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
            ASSERT_EQ(structured_entities.size(), 3);
            auto [expected_segments, expected_col_slices, expected_row_slices] =
                    slice_data_into_segments<TimeseriesIndex>(
                            desc,
                            2,
                            1,
                            std::array<timestamp, 6>{2, 2, 2, 2, 2, 2},
                            iota_view{0, 6} | views::transform([](auto) { return 100; }),
                            iota_view{0, 6} | views::transform([](auto) { return 200; })
                    );
            sort_by_rowslice(expected_row_slices, expected_col_slices, expected_segments);
            for (size_t row_slice = 0; row_slice < structured_entities.size(); ++row_slice) {
                const std::vector<EntityId> result_entities = clause.process(std::move(structured_entities[row_slice]));
                auto proc = gather_entities<
                        std::shared_ptr<SegmentInMemory>,
                        std::shared_ptr<RowRange>,
                        std::shared_ptr<ColRange>>(*component_manager, result_entities);
                constexpr static size_t column_slices = 2;
                ASSERT_EQ(proc.segments_->size(), column_slices);
                SCOPED_TRACE(testing::Message() << fmt::format("Row slice: {}", row_slice));
                for (size_t col_slice = 0; col_slice < proc.segments_->size(); ++col_slice) {
                    SCOPED_TRACE(testing::Message() << fmt::format("Col slice: {}", col_slice));
                    ASSERT_EQ(*proc.segments_->at(col_slice), expected_segments[col_slice + column_slices * row_slice]);
                    ASSERT_EQ(
                            *proc.col_ranges_->at(col_slice), expected_col_slices[col_slice + column_slices * row_slice]
                    );
                    ASSERT_EQ(
                            *proc.row_ranges_->at(col_slice), expected_row_slices[col_slice + column_slices * row_slice]
                    );
                }
            }
        }
    }
}

TEST(MergeClauseDateRange, SourceMatchesAllIndexRangesButDoesNotMatchAnyRow) {
    constexpr static size_t rows_per_segment = 2;
    constexpr static size_t cols_per_segment = 3;
    constexpr static int num_rows = 6;
    const StreamDescriptor& descriptor = non_string_fields_ts_index_descriptor();
    auto [segments, cols, rows] = slice_data_into_segments<TimeseriesIndex>(
            non_string_fields_ts_index_descriptor(),
            rows_per_segment,
            cols_per_segment,
            std::array<timestamp, num_rows>{1, 10, 11, 20, 21, 30},
            iota_view(static_cast<int8_t>(0), static_cast<int8_t>(num_rows)),
            iota_view(static_cast<unsigned>(0), static_cast<unsigned>(num_rows)),
            iota_view(0, num_rows) | views::transform([](auto x) -> bool { return x % 2 == 1; }),
            iota_view(0, num_rows) | views::transform([](auto x) { return static_cast<float>(x); }),
            iota_view(timestamp{0}, timestamp{num_rows})
    );
    sort_by_rowslice(rows, cols, segments);
    std::vector<RangesAndKey> ranges_and_keys = generate_ranges_and_keys(descriptor, segments, cols, rows);

    auto [input_frame, input_frame_data_owner] = input_frame_from_tensors<TimeseriesIndex>(
            descriptor,
            std::array<timestamp, 3>{5, 12, 27},
            std::array<int8_t, 3>{100, 101, 102},
            std::array<unsigned, 3>{100, 101, 102},
            std::array<bool, 3>{true, false, true},
            std::array<float, 3>{100.f, 101.f, 102.f},
            std::array<timestamp, 3>{2000, 3000, 4000}
    );
    auto component_manager = std::make_shared<ComponentManager>();
    MergeUpdateClause clause = create_clause(update_only_strategy, component_manager, std::move(input_frame));
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    ASSERT_EQ(structure_indices.size(), 3);
    std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            clone_segments(segments),
            std::move(cols),
            std::move(rows),
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured_entities = structure_entities(structure_indices, entities);
    ASSERT_EQ(structured_entities.size(), 3);
    for (std::vector<EntityId>& structured_entity : structured_entities) {
        const std::vector<EntityId> result = clause.process(std::move(structured_entity));
        ASSERT_TRUE(result.empty());
    }
}

namespace {
/// Runs an update only merge on row range indexed data held in a single segment. Returns the segment emitted by the
/// clause or std::nullopt if nothing was updated.
std::optional<SegmentInMemory> merge_update_single_row_range_segment(
        const StreamDescriptor& desc,
        std::tuple<std::vector<SegmentInMemory>, std::vector<ColRange>, std::vector<RowRange>>&& target,
        InputFrame&& source, std::vector<std::string> on
) {
    auto [segments, col_ranges, row_ranges] = std::move(target);
    util::check(segments.size() == 1, "Expected a single target segment, got {}", segments.size());
    std::vector<RangesAndKey> ranges_and_keys = generate_ranges_and_keys(desc, segments, col_ranges, row_ranges);
    auto component_manager = std::make_shared<ComponentManager>();
    MergeUpdateClause clause = create_clause(update_only_strategy, component_manager, std::move(source), std::move(on));
    const std::vector<std::vector<size_t>> structure_indices = clause.structure_for_processing(ranges_and_keys);
    const std::vector<EntityId> entities = push_selected_entities(
            *component_manager,
            structure_indices,
            std::move(segments),
            std::move(col_ranges),
            std::move(row_ranges),
            std::move(ranges_and_keys)
    );
    std::vector<std::vector<EntityId>> structured = structure_entities(structure_indices, entities);
    const std::vector<EntityId> result = clause.process(std::move(structured.at(0)));
    if (result.empty()) {
        return std::nullopt;
    }
    auto proc = gather_entities<std::shared_ptr<SegmentInMemory>>(*component_manager, result);
    return std::move(*proc.segments_->at(0));
}
} // namespace

TEST(MergeUpdateRowRangeMatching, NegativeZeroMatchesPositiveZero) {
    constexpr static std::array fields{
            FieldRef{{DataType::FLOAT64, Dimension::Dim0}, "k"}, FieldRef{{DataType::INT64, Dimension::Dim0}, "v"}
    };
    const StreamDescriptor desc = RowCountIndex::default_index().create_stream_descriptor("TestStream", fields);
    auto [source, source_data] =
            input_frame_from_tensors<RowCountIndex>(desc, std::array{0.0}, std::array<int64_t, 1>{20});
    const std::optional<SegmentInMemory> result = merge_update_single_row_range_segment(
            desc,
            slice_data_into_segments<RowCountIndex>(
                    desc, 3, 2, std::array{1.0, -0.0, 3.0}, std::array<int64_t, 3>{1, 2, 3}
            ),
            std::move(source),
            {"k"}
    );
    ASSERT_TRUE(result.has_value());
    auto [expected, _c, _r] = slice_data_into_segments<RowCountIndex>(
            desc, 3, 2, std::array{1.0, -0.0, 3.0}, std::array<int64_t, 3>{1, 20, 3}
    );
    ASSERT_EQ(*result, expected[0]);
}
