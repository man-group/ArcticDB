/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <functional>
#include <arcticdb/util/test/test_utils.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/util/test/generators.hpp>
#include <arcticdb/util/bitset.hpp>
#include <arcticdb/column_store/column_algorithms.hpp>

#include <folly/container/Enumerate.h>

#include <cstdint>
#include <algorithm>
#include <limits>
#include <type_traits>

TEST(MemSegment, Empty) {
    using namespace arcticdb;

    SegmentInMemory s;
    ASSERT_EQ(s.row_count(), 0);
    ASSERT_EQ(s.num_columns(), 0);
    ASSERT_THROW(s.column(12u), ArcticCategorizedException<ErrorCategory::INTERNAL>);
    //  ASSERT_THROW(s.scalar_at<uint16_t>(3, 6), std::invalid_argument);
    ASSERT_NO_THROW(s.clear());
    // Even though this index is out of bounds it will not throw as there are no columns to visit
    //    ASSERT_NO_THROW(s.visit(5, [] (auto&& ) { std::cout << "testing" << std::endl;}));
}

TEST(MemSegment, ColumnIndexOutOfBounds) {
    using namespace arcticdb;

    auto frame_wrapper = get_test_timeseries_frame("test_column_index_out_of_bounds", 10, 0);
    auto& segment = frame_wrapper.segment_;
    ASSERT_GT(segment.num_columns(), 0u);
    ASSERT_NO_THROW(segment.column(segment.num_columns() - 1));
    ASSERT_THROW(segment.column(segment.num_columns()), ArcticCategorizedException<ErrorCategory::INTERNAL>);
    ASSERT_THROW(segment.column(std::numeric_limits<size_t>::max()), ArcticCategorizedException<ErrorCategory::INTERNAL>);
}

template<typename TDT>
static void test_segment_type(size_t num_values = 20, size_t num_tests = 50, size_t num_columns = 4) {
    using namespace arcticdb;
    using TypeDescriptorTag = TDT;
    using DTT = typename TypeDescriptorTag::DataTypeTag;
    using raw_type = typename DTT::raw_type;
    const Dimension dimensions = TDT::DimensionTag::value;

    TypeDescriptorTag typeDescriptorTag;
    auto tsd = create_tsd<DTT, Dimension::Dim0>();
    SegmentInMemory s(StreamDescriptor{std::move(tsd)});
    for (size_t i = 0; i < num_tests; ++i) {
        auto ts = timestamp(i);
        TestRow<decltype(typeDescriptorTag)> test_row{ts, num_columns, raw_type(i), num_values};
        s.set_scalar(0u, ts);
        for (size_t j = 1; j < num_columns; ++j) {
            if constexpr (dimensions == Dimension::Dim0) {
                auto v = test_row[j - 1].get_scalar();
                s.set_scalar(j, v);
            } else {
                auto t = test_row[j - 1].get_tensor();
                s.set_array(j, t);
            }
        }

        s.end_row();
        ASSERT_EQ(s.num_columns(), num_columns + 1); // i.e. including timestamp
    }

    for (size_t i = 0; i < num_tests; ++i) {
        auto ts = timestamp(i);
        TestRow<decltype(typeDescriptorTag)> test_row{ts, num_columns, raw_type(i)};
        ASSERT_EQ(s.scalar_at<timestamp>(i, 0u), i);
        for (size_t j = 1; j < num_columns; ++j) {
            if constexpr (dimensions == Dimension::Dim0) {
                auto v = s.scalar_at<raw_type>(i, j);
                ASSERT_FALSE(v == std::nullopt);
                ASSERT_EQ(v.value(), test_row[j - 1].get_scalar());
            } else {
                auto t = s.tensor_at<raw_type>(i, j);
                ASSERT_FALSE(t == std::nullopt);
                ASSERT_TRUE(test_row.check(j - 1, t.value()));
            }
        }
    }
}

TEST(MemSegment, Scalar) {
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::UINT8>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::UINT16>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::UINT32>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::UINT64>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::INT8>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::INT16>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::INT32>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::INT64>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::FLOAT32>, DimensionTag<Dimension::Dim0>>>();
    test_segment_type<TypeDescriptorTag<DataTypeTag<DataType::FLOAT64>, DimensionTag<Dimension::Dim0>>>();
}

TEST(MemSegment, Iteration) {
    auto frame_wrapper = get_test_timeseries_frame("test_iteration", 100, 0);
    auto& segment = frame_wrapper.segment_;

    auto count ARCTICDB_UNUSED = 0u;
    for (auto it = segment.begin(); it != segment.end(); ++it) {
        ASSERT_EQ(it->row_id_, count++);
    }
    ASSERT_EQ(count, 100);
}

TEST(MemSegment, ConstIterationVisitsAllRows) {
    auto frame_wrapper = get_test_timeseries_frame("test_const_iteration", 100, 0);
    const SegmentInMemory& segment = frame_wrapper.segment_;

    auto count = 0;
    ssize_t last_row = -1;
    for (auto it = segment.begin(); it != segment.end(); ++it) {
        last_row = it->row_id_;
        ++count;
    }
    ASSERT_EQ(count, 100);
    ASSERT_EQ(last_row, 99);
}

TEST(MemSegment, IterateAndGetValues) {
    auto frame_wrapper = get_test_timeseries_frame("test_get_values", 100, 0);
    auto& segment = frame_wrapper.segment_;

    for (auto row : folly::enumerate(segment)) {
        for (auto value : folly::enumerate(*row)) {
            value->visit([&](const auto& val) {
                using ValType = std::decay_t<decltype(val)>;
                if (value.index == 0) {
                    ASSERT_EQ(static_cast<ValType>(row.index), val);
                } else {
                    if constexpr (std::is_integral_v<ValType>) {
                        ASSERT_EQ(val, get_integral_value_for_offset<ValType>(0, row.index));
                    }
                    if constexpr (std::is_floating_point_v<ValType>) {
                        ASSERT_EQ(val, get_floating_point_value_for_offset<ValType>(0, row.index));
                    }
                }
            });
        }
    }
}

TEST(MemSegment, IterateWithEmptyTypeColumn) {
    SegmentInMemory seg;
    size_t num_rows = 10;
    auto int_column = std::make_shared<Column>(generate_int_column(num_rows));
    seg.add_column(scalar_field(int_column->type().data_type(), "int_column"), int_column);

    auto empty_column = std::make_shared<Column>(generate_empty_column());
    seg.add_column(scalar_field(empty_column->type().data_type(), "empty_column"), empty_column);
    seg.set_row_id(num_rows - 1);
    for (auto&& [idx, row] : folly::enumerate(seg)) {
        ASSERT_EQ(static_cast<int64_t>(idx), row.scalar_at<int64_t>(0));
        // Exception should be thrown regardless of the type requested for empty type columns
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<int64_t>(1).has_value(), InternalException);
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<float>(1).has_value(), InternalException);
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<uint8_t>(1).has_value(), InternalException);
    }
}

TEST(MemSegment, CopyViaIterator) {
    auto frame_wrapper = get_test_timeseries_frame("test_get_values", 100, 0);
    auto& source = frame_wrapper.segment_;
    auto target = get_test_empty_timeseries_segment("to_sort", 0u);
    std::ranges::copy(source, std::back_inserter(target));

    for (auto row : folly::enumerate(target)) {
        for (auto value : folly::enumerate(*row)) {
            value->visit([&](const auto& val) {
                using ValType = std::decay_t<decltype(val)>;
                if (value.index == 0) {
                    ASSERT_EQ(static_cast<ValType>(row.index), val);
                } else {
                    if constexpr (std::is_integral_v<ValType>) {
                        ASSERT_EQ(val, get_integral_value_for_offset<ValType>(0, row.index));
                    }
                    if constexpr (std::is_floating_point_v<ValType>) {
                        ASSERT_EQ(val, get_floating_point_value_for_offset<ValType>(0, row.index));
                    }
                }
            });
        }
    }
}

TEST(MemSegment, ModifyViaIterator) {
    auto num_rows = 100u;
    auto frame_wrapper = get_test_timeseries_frame("modify", num_rows, 0);
    auto& segment = frame_wrapper.segment_;
    for (auto& row : segment) {
        for (auto& value : row) {
            value.visit([](auto& v) {
                if constexpr (std::is_same_v<std::remove_cv_t<std::remove_reference_t<decltype(v)>>, bool>) {
                    v |= 1;
                } else {
                    v += 1;
                }
            });
        }
    }

    for (auto row : folly::enumerate(segment)) {
        for (auto value : folly::enumerate(*row)) {
            value->visit([&](const auto& val) {
                using ValType = std::decay_t<decltype(val)>;
                if (value.index == 0) {
                    ASSERT_EQ(static_cast<ValType>(row.index + 1), val);
                } else {
                    if constexpr (std::is_integral_v<ValType>) {
                        ASSERT_EQ(val, get_integral_value_for_offset<ValType>(0, row.index) + 1);
                    }
                    if constexpr (std::is_floating_point_v<ValType>) {
                        ASSERT_EQ(val, get_floating_point_value_for_offset<ValType>(0, row.index) + 1);
                    }
                }
            });
        }
    }
}

TEST(MemSegment, StdFindIf) {
    auto num_rows = 100u;
    auto frame_wrapper = get_test_timeseries_frame("modify", num_rows, 0);
    auto& segment = frame_wrapper.segment_;
    const auto it = std::ranges::find_if(segment, [](SegmentInMemory::Row& row) {
        return row.template index<TimeseriesIndex>() == 50;
    });
    auto val_it = it->begin();
    ASSERT_EQ(it->index<TimeseriesIndex>(), 50);
    std::advance(val_it, 1);
    ASSERT_EQ(val_it->value<uint8_t>(), get_integral_value_for_offset<uint8_t>(0, 50));
}

TEST(MemSegment, LowerBound) {
    auto num_rows = 100u;
    auto frame_wrapper = get_test_timeseries_frame("modify", num_rows, 0);
    auto& segment = frame_wrapper.segment_;
    auto odds_segment = SegmentInMemory{segment.descriptor(), num_rows / 2};
    std::ranges::copy_if(segment, std::back_inserter(odds_segment), [](SegmentInMemory::Row& row) {
        return row.template index<TimeseriesIndex>() & 1;
    });
    auto lb = std::ranges::lower_bound(odds_segment, timestamp(50), std::less{}, [](SegmentInMemory::Row& row) {
        return row.template index<TimeseriesIndex>();
    });
    ASSERT_EQ(lb->index<TimeseriesIndex>(), 51);
}

TEST(MemSegment, CloneAndCompare) {
    auto segment = get_standard_timeseries_segment("test_clone");
    auto copied = segment.clone();
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, CloneAndCompareWithEmptyTypeColumn) {
    SegmentInMemory seg;
    size_t num_rows = 10;
    auto int_column = std::make_shared<Column>(generate_int_column(num_rows));
    seg.add_column(scalar_field(int_column->type().data_type(), "int_column"), int_column);

    auto empty_column = std::make_shared<Column>(generate_empty_column());
    seg.add_column(scalar_field(empty_column->type().data_type(), "empty_column"), empty_column);
    seg.set_row_id(num_rows - 1);
    auto copied = seg.clone();
    bool equal = seg == copied;
    ASSERT_TRUE(equal);
}

TEST(MemSegment, SplitSegment) {
    auto segment = get_standard_timeseries_segment("test_clone", 100);
    auto split_segs = segment.split(10);

    for (const auto& split : split_segs)
        ASSERT_EQ(split.row_count(), 10);

    for (auto i = 0u; i < 100; ++i) {
        ASSERT_EQ(split_segs[i / 10].scalar_at<int8_t>(i % 10, 1u), segment.scalar_at<int8_t>(i, 1u));
        ASSERT_EQ(split_segs[i / 10].scalar_at<uint64_t>(i % 10, 2u), segment.scalar_at<uint64_t>(i, 2u));
        ASSERT_EQ(split_segs[i / 10].string_at(i % 10, 3u), segment.string_at(i, 3u));
    }
}

TEST(MemSegment, SplitSparseSegment) {
    using namespace arcticdb;
    using namespace arcticdb::stream;
    using DynamicAggregator =
            Aggregator<TimeseriesIndex, DynamicSchema, stream::RowCountSegmentPolicy, stream::SparseColumnPolicy>;

    const std::string stream_id("test_sparse");

    const auto index = TimeseriesIndex::default_index();
    DynamicSchema schema{index.create_stream_descriptor(stream_id, {}), index};
    SegmentInMemory sparse_segment;
    DynamicAggregator aggregator(
            std::move(schema),
            [&](SegmentInMemory&& segment) { sparse_segment = std::move(segment); },
            RowCountSegmentPolicy{}
    );

    constexpr timestamp num_rows = 100;

    for (timestamp i = 0; i < num_rows; i++) {
        aggregator.start_row(timestamp{i})([&](auto& rb) {
            rb.set_scalar_by_name("first", uint32_t(i * 2), DataType::UINT32);
            rb.set_scalar_by_name("third", uint64_t(i * 4), DataType::UINT64);
            if (i % 4 == 0) {
                rb.set_scalar_by_name("second", uint64_t(i * 3), DataType::UINT64);
            }
            if (i % 4 == 2) {
                rb.set_scalar_by_name(
                        "strings", std::string_view{"keep_me" + std::to_string(i)}, DataType::ASCII_DYNAMIC64
                );
            }
        });
    }

    aggregator.commit();

    auto split_segs = sparse_segment.split(10);

    for (const auto& split : split_segs)
        ASSERT_EQ(split.row_count(), 10);

    for (auto i = 0u; i < 100; ++i) {
        ASSERT_EQ(split_segs[i / 10].scalar_at<uint32_t>(i % 10, 1u), sparse_segment.scalar_at<uint32_t>(i, 1u));
        ASSERT_EQ(split_segs[i / 10].scalar_at<uint64_t>(i % 10, 2u), sparse_segment.scalar_at<uint64_t>(i, 2u));
        if (i % 4 == 0) {
            ASSERT_EQ(split_segs[i / 10].scalar_at<uint64_t>(i % 10, 3u), sparse_segment.scalar_at<uint64_t>(i, 3u));
        } else {
            ASSERT_FALSE(static_cast<bool>(split_segs[i / 10].scalar_at<uint64_t>(i % 10, 3u)));
        }
        if (i % 4 == 2) {
            ASSERT_EQ(split_segs[i / 10].string_at(i % 10, 4u), sparse_segment.string_at(i, 4u));
        } else {
            ASSERT_FALSE(static_cast<bool>(split_segs[i / 10].string_at(i % 10, 4u)));
        }
    }
}

TEST(MemSegment, ShuffleAndSort) {
    auto segment = get_standard_timeseries_segment("test_sort");
    std::random_device rng;
    std::mt19937 urng(rng());
    auto copied = segment.clone();
    std::shuffle(segment.begin(), segment.end(), urng);
    ASSERT_EQ(segment.is_index_sorted(), false);
    segment.sort("time");
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, ShuffleAndSortStress) {
    auto segment = get_standard_timeseries_segment("test_sort_stress", 100000);
    std::random_device rng;
    std::mt19937 urng(rng());
    auto copied = segment.clone();
    std::shuffle(segment.begin(), segment.end(), urng);
    ASSERT_EQ(segment.is_index_sorted(), false);
    segment.sort("time");
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, ShuffleAndMultiSort) {
    auto segment = get_seqnum_timeseries_segment("test_multi_sort", 10000);
    std::random_device rng;
    std::mt19937 urng(rng());
    auto copied = segment.clone();
    std::shuffle(segment.begin(), segment.end(), urng);
    ASSERT_EQ(segment.is_index_sorted(), false);
    segment.sort(std::vector<std::string>{"time", "seqnum"});
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, SortSorted) {
    auto segment = get_standard_timeseries_segment("test_clone");
    auto copied = segment.clone();
    segment.sort("time");
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, DoubleReverse) {
    auto segment = get_standard_timeseries_segment("test_clone");
    auto copied = segment.clone();
    ASSERT_EQ(segment.is_index_sorted(), true);
    std::ranges::reverse(segment);
    ASSERT_EQ(segment.is_index_sorted(), false);
    std::ranges::reverse(segment);
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, SortReversed) {
    auto segment = get_standard_timeseries_segment("test_clone");
    auto copied = segment.clone();
    std::ranges::reverse(segment);
    ASSERT_EQ(segment.is_index_sorted(), false);
    segment.sort("time");
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, SparsifyUnsparsify) {
    auto segment = get_sparse_timeseries_segment_floats("test_shuffle_sparse");
    auto copied = segment.clone();
    segment.unsparsify();
    segment.sparsify();
    bool equals = segment == copied;
    ASSERT_EQ(equals, true);
}

TEST(MemSegment, ShuffleSparse) {
    auto segment = get_sparse_timeseries_segment_floats("test_shuffle_sparse");
    auto copied = segment.clone();
    std::random_device rng;
    std::mt19937 urng(rng());
    segment.unsparsify();
    std::shuffle(std::begin(segment), std::end(segment), urng);
    segment.sparsify();
    ASSERT_EQ(segment.is_index_sorted(), false);
}

TEST(MemSegment, ShuffleAndSortSparse) {
    auto segment = get_sparse_timeseries_segment_floats("test_shuffle_sparse");
    auto copied = segment.clone();
    std::random_device rng;
    std::mt19937 urng(rng());
    segment.unsparsify();
    std::shuffle(std::begin(segment), std::end(segment), urng);
    segment.sparsify();
    ASSERT_FALSE(segment.is_index_sorted());
    segment.sort("time");
    bool equal = segment == copied;
    ASSERT_EQ(equal, true);
}

TEST(MemSegment, Append) {
    StreamDescriptor descriptor{stream_descriptor(
            StreamId("test"),
            TimeseriesIndex::default_index(),
            {scalar_field(DataType::UINT8, "thing2"), scalar_field(DataType::UINT32, "thing3")}
    )};
    SegmentInMemory s1(descriptor);
    for (int row = 0; row < 10; ++row) {
        for (int col = 0; col < 3; ++col) {
            switch (col) {
            case 0:
                s1.set_scalar<timestamp>(0u, row + col);
                break;
            case 1:
                s1.set_scalar<uint8_t>(1u, row + col);
                break;
            case 2:
                s1.set_scalar<uint32_t>(2u, row + col);
                break;
            default:
                break;
            }
        }
        s1.end_row();
    }

    SegmentInMemory s2(descriptor);
    for (int row = 10; row < 20; ++row) {
        for (int col = 0; col < 3; ++col) {
            switch (col) {
            case 0:
                s2.set_scalar<timestamp>(0u, row + col);
                break;
            case 1:
                s2.set_scalar<uint8_t>(1u, row + col);
                break;
            case 2:
                s2.set_scalar<uint32_t>(2u, row + col);
                break;
            default:
                break;
            }
        }
        s2.end_row();
    }

    s1.append(s2);
    for (int row = 0; row < 20; ++row) {
        ASSERT_EQ(s1.scalar_at<timestamp>(row, 0u).value(), row);
    }
    for (int row = 0; row < 20; ++row) {
        ASSERT_EQ(s1.scalar_at<uint8_t>(row, 1u).value(), row + 1);
    }
    for (int row = 0; row < 20; ++row) {
        ASSERT_EQ(s1.scalar_at<uint32_t>(row, 2u).value(), row + 2);
    }
}

TEST(MemSegment, Filter) {
    SegmentInMemory seg;
    size_t num_rows = 10;
    auto int_column = std::make_shared<Column>(generate_int_column(num_rows));
    seg.add_column(scalar_field(int_column->type().data_type(), "int_column"), int_column);

    auto empty_column = std::make_shared<Column>(generate_empty_column());
    seg.add_column(scalar_field(empty_column->type().data_type(), "empty_column"), empty_column);
    seg.set_row_id(num_rows - 1);

    util::BitSet filter_bitset(num_rows);
    std::array<size_t, 3> retained_rows{0, 4, num_rows - 1};
    for (auto retained_row : retained_rows) {
        filter_bitset.set_bit(retained_row);
    }

    auto filtered_seg = seg.filter(std::move(filter_bitset));

    for (auto&& [idx, row] : folly::enumerate(filtered_seg)) {
        ASSERT_EQ(static_cast<int64_t>(retained_rows[idx]), row.scalar_at<int64_t>(0));
        // Exception should be thrown regardless of the type requested for empty type columns
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<int64_t>(1).has_value(), InternalException);
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<float>(1).has_value(), InternalException);
        EXPECT_THROW([[maybe_unused]] auto v = row.scalar_at<uint8_t>(1).has_value(), InternalException);
    }
}

namespace {
// Checks one output column of partition in a single pass: every value must come from a present input row and match
// its expected value, and no present input row may be missing
template<typename TDT, typename Present, typename Expected>
void check_partitioned_column(
        const arcticdb::Column& column, const std::vector<size_t>& input_rows, Present present, Expected expected
) {
    size_t num_values = 0;
    arcticdb::for_each_enumerated<TDT>(column, [&](auto enumerating_it) {
        const auto input_row = input_rows.at(static_cast<size_t>(enumerating_it.idx()));
        ASSERT_TRUE(present(input_row)) << "unexpected value for input row " << input_row;
        ASSERT_EQ(enumerating_it.value(), expected(input_row)) << "input row " << input_row;
        ++num_values;
    });
    ASSERT_EQ(num_values, static_cast<size_t>(std::ranges::count_if(input_rows, present)));
}
} // namespace

TEST(MemSegment, PartitionSparseColumns) {
    using namespace arcticdb;
    // More rows than one BitMagic block (65536 bits)
    constexpr size_t num_rows = 70'000;
    constexpr size_t num_segments = 4;
    constexpr auto skip = std::numeric_limits<uint8_t>::max();
    SegmentInMemory segment{
            get_test_descriptor<stream::TimeseriesIndex>(
                    "test",
                    std::array{
                            scalar_field(DataType::FLOAT64, "mostly_present"),
                            scalar_field(DataType::INT64, "mostly_missing"),
                            scalar_field(DataType::UINT32, "missing_tail"),
                            scalar_field(DataType::FLOAT64, "all_missing")
                    }
            ),
            num_rows,
            AllocationType::DYNAMIC,
            Sparsity::PERMITTED
    };
    const auto always = [](size_t) { return true; };
    const auto never = [](size_t) { return false; };
    const auto has_mostly_present = [](size_t row) { return row % 50 != 0; };
    const auto has_mostly_missing = [](size_t row) { return row % 7 == 0; };
    const auto has_missing_tail = [](size_t row) { return row < num_rows / 2 && row % 3 != 0; };
    const auto index_value = [](size_t row) { return static_cast<timestamp>(row); };
    const auto mostly_present_value = [](size_t row) { return static_cast<double>(row) / 2; };
    const auto mostly_missing_value = [](size_t row) { return static_cast<int64_t>(row) * 3; };
    const auto missing_tail_value = [](size_t row) { return static_cast<uint32_t>(row); };
    for (size_t row = 0; row < num_rows; ++row) {
        const auto pos = static_cast<ssize_t>(row);
        segment.column(0).set_scalar(pos, index_value(row));
        if (has_mostly_present(row)) {
            segment.column(1).set_scalar(pos, mostly_present_value(row));
        }
        if (has_mostly_missing(row)) {
            segment.column(2).set_scalar(pos, mostly_missing_value(row));
        }
        if (has_missing_tail(row)) {
            segment.column(3).set_scalar(pos, missing_tail_value(row));
        }
    }
    segment.set_row_data(num_rows - 1);
    for (size_t col = 1; col < segment.num_columns(); ++col) {
        ASSERT_TRUE(segment.column(col).is_sparse());
    }

    std::vector<uint8_t> row_to_segment(num_rows);
    std::vector<uint64_t> segment_counts(num_segments, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        const auto bucket = row % 11 == 5 ? skip : static_cast<uint8_t>((row * 7919) % num_segments);
        row_to_segment[row] = bucket;
        if (bucket != skip) {
            ++segment_counts[bucket];
        }
    }

    const auto partitioned = segment.partition(row_to_segment, segment_counts);
    ASSERT_EQ(partitioned.size(), num_segments);
    for (size_t seg = 0; seg < num_segments; ++seg) {
        ASSERT_EQ(partitioned[seg].row_count(), segment_counts[seg]);
    }
    std::vector<std::vector<size_t>> input_rows(num_segments);
    for (size_t row = 0; row < num_rows; ++row) {
        if (const auto bucket = row_to_segment[row]; bucket != skip) {
            input_rows[bucket].push_back(row);
        }
    }
    using IndexTDT = ScalarTagType<DataTypeTag<DataType::NANOSECONDS_UTC64>>;
    using Float64TDT = ScalarTagType<DataTypeTag<DataType::FLOAT64>>;
    using Int64TDT = ScalarTagType<DataTypeTag<DataType::INT64>>;
    using UInt32TDT = ScalarTagType<DataTypeTag<DataType::UINT32>>;
    for (size_t seg = 0; seg < num_segments; ++seg) {
        const auto& out = partitioned[seg];
        const auto& rows = input_rows[seg];
        check_partitioned_column<IndexTDT>(out.column(0), rows, always, index_value);
        check_partitioned_column<Float64TDT>(out.column(1), rows, has_mostly_present, mostly_present_value);
        check_partitioned_column<Int64TDT>(out.column(2), rows, has_mostly_missing, mostly_missing_value);
        check_partitioned_column<UInt32TDT>(out.column(3), rows, has_missing_tail, missing_tail_value);
        check_partitioned_column<Float64TDT>(out.column(4), rows, never, mostly_present_value);
    }
}
