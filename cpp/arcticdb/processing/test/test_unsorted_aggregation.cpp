#include <gtest/gtest.h>
#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/processing/unsorted_aggregation.hpp>
#include <arcticdb/util/test/test_utils.hpp>

using namespace arcticdb;

class UnsortedAggregationDataTypeParametrizationFixture : public ::testing::TestWithParam<DataType> {};

TEST_P(UnsortedAggregationDataTypeParametrizationFixture, Sum) {
    SumAggregatorData aggregator_data;
    const DataType dt = GetParam();
    aggregator_data.add_data_type(dt);
    if (is_signed_type(dt)) {
        constexpr DataType expected_data_type = combine_data_type(ValueType::INT, SizeBits::S64);
        ASSERT_EQ(aggregator_data.get_output_data_type(), expected_data_type);
        ASSERT_EQ(aggregator_data.get_default_value(), std::optional{Value(int64_t{0}, expected_data_type)});
    } else if (is_unsigned_type(dt) || is_bool_type(dt)) {
        constexpr DataType expected_data_type = combine_data_type(ValueType::UINT, SizeBits::S64);
        ASSERT_EQ(aggregator_data.get_output_data_type(), expected_data_type);
        ASSERT_EQ(aggregator_data.get_default_value(), std::optional{Value(uint64_t{0}, expected_data_type)});
    } else if (is_floating_point_type(dt)) {
        constexpr DataType expected_data_type = combine_data_type(ValueType::FLOAT, SizeBits::S64);
        ASSERT_EQ(aggregator_data.get_output_data_type(), expected_data_type);
        ASSERT_EQ(aggregator_data.get_default_value(), std::optional{Value(double{0}, expected_data_type)});
    } else if (is_sequence_type(dt) || is_time_type(dt) || is_bool_object_type(dt)) {
        ASSERT_THROW(aggregator_data.get_output_data_type(), SchemaException);
    } else {
        ASSERT_TRUE(is_empty_type(dt));
        constexpr DataType expected_data_type = combine_data_type(ValueType::FLOAT, SizeBits::S64);
        ASSERT_EQ(aggregator_data.get_output_data_type(), expected_data_type);
        ASSERT_EQ(aggregator_data.get_default_value(), std::optional{Value(double{0}, expected_data_type)});
    }
}

TEST_P(UnsortedAggregationDataTypeParametrizationFixture, Mean) {
    MeanAggregatorData aggregator_data;
    const DataType dt = GetParam();
    if (!(is_numeric_type(dt) || is_bool_type(dt) || is_empty_type(dt))) {
        ASSERT_THROW(aggregator_data.add_data_type(dt), SchemaException);
    } else {
        aggregator_data.add_data_type(dt);
        if (is_time_type(dt)) {
            ASSERT_EQ(aggregator_data.get_output_data_type(), dt);
        } else {
            ASSERT_EQ(aggregator_data.get_output_data_type(), DataType::FLOAT64);
        }
    }
}
INSTANTIATE_TEST_SUITE_P(
        AllTypes, UnsortedAggregationDataTypeParametrizationFixture, ::testing::ValuesIn(all_data_types())
);

class AggregationResult : public ::testing::TestWithParam<DataType> {
  public:
    template<typename InputTypeTag>
    requires util::instantiation_of<InputTypeTag, TypeDescriptorTag>
    static constexpr auto get_input_mean() {
        constexpr DataType input_data_type = InputTypeTag::data_type();
        using InputRawType = typename InputTypeTag::DataTypeTag::raw_type;
        if constexpr (is_unsigned_type(input_data_type)) {
            return std::array<InputRawType, 7>{5, 0, 1, 10, 5, 6, 4};
        } else if constexpr (is_signed_type(input_data_type) || is_floating_point_type(input_data_type) ||
                             is_time_type(input_data_type)) {
            return std::array<InputRawType, 14>{0, -4, 5, 1, -6, 0, -5, 5, -1, 4, 6, -5, -10, 10};
        } else if constexpr (is_bool_type(InputTypeTag::data_type())) {
            return std::array<InputRawType, 12>{
                    true, false, true, false, false, false, true, true, true, true, false, false
            };
        } else if constexpr (is_empty_type(InputTypeTag::data_type())) {
            return std::array<InputRawType, 0>{};
        }
    }

    template<typename InputTypeTag>
    requires util::instantiation_of<InputTypeTag, TypeDescriptorTag>
    static constexpr auto get_expected_result_mean() {
        if constexpr (is_time_type(InputTypeTag::data_type())) {
            return std::array<typename InputTypeTag::DataTypeTag::raw_type, 6>{3, 3, -3, -3, 10, -10};
        } else if constexpr (is_signed_type(InputTypeTag::data_type()) ||
                             is_floating_point_type(InputTypeTag::data_type())) {
            return std::array{
                    (1 + 4 + 5) / 3.0, (0 + 5 + 6) / 3.0, -(1 + 4 + 5) / 3.0, -(0 + 5 + 6) / 3.0, 10.0, -10.0
            };
        } else if constexpr (is_unsigned_type(InputTypeTag::data_type())) {
            return std::array{(1 + 4 + 5) / 3.0, (0 + 5 + 6) / 3.0, 10.0};
        }
        if constexpr (is_bool_type(InputTypeTag::data_type())) {
            return std::array{2 / 3.0, 0.0, 1.0, 1 / 3.0};
        } else if constexpr (is_empty_type(InputTypeTag::data_type())) {
            return std::array<double, 0>{};
        }
    }

    template<typename InputTypeTag>
    requires util::instantiation_of<InputTypeTag, TypeDescriptorTag>
    static std::vector<size_t> get_groups_mean() {
        constexpr DataType input_data_type = InputTypeTag::data_type();
        if constexpr (is_unsigned_type(input_data_type)) {
            return std::vector<size_t>{0, 1, 0, 2, 1, 1, 0};
        } else if constexpr (is_signed_type(input_data_type) || is_floating_point_type(input_data_type) ||
                             is_time_type(input_data_type)) {
            return std::vector<size_t>{3, 2, 1, 0, 3, 1, 2, 0, 2, 0, 1, 3, 5, 4};
        } else if constexpr (is_bool_type(InputTypeTag::data_type())) {
            return std::vector<size_t>{0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3};
        } else if constexpr (is_empty_type(input_data_type)) {
            return std::vector<size_t>{0, 1, 0, 2, 2};
        }
    }

    template<typename InputTypeTag>
    requires util::instantiation_of<InputTypeTag, TypeDescriptorTag>
    static constexpr size_t get_group_count_mean() {
        constexpr DataType input_data_type = InputTypeTag::data_type();
        if constexpr (is_unsigned_type(input_data_type) || is_empty_type(input_data_type)) {
            return 3;
        } else if constexpr (is_signed_type(input_data_type) || is_floating_point_type(input_data_type) ||
                             is_time_type(input_data_type)) {
            return 6;
        } else if constexpr (is_bool_type(InputTypeTag::data_type())) {
            return 4;
        }
    }
};

TEST_P(AggregationResult, Mean) {
    details::visit_type(GetParam(), []<typename TypeTag>(TypeTag) {
        if constexpr (is_allowed_mean_input(TypeTag::data_type)) {
            using OutputDataTypeTag = std::conditional_t<
                    is_time_type(TypeTag::data_type),
                    ScalarTagType<TypeTag>,
                    ScalarTagType<DataTypeTag<DataType::FLOAT64>>>;
            using InputDataTypeTag = ScalarTagType<TypeTag>;
            MeanAggregatorData aggregator_data;
            aggregator_data.add_data_type(GetParam());
            const std::vector<size_t> groups = get_groups_mean<InputDataTypeTag>();
            constexpr size_t group_count = get_group_count_mean<InputDataTypeTag>();
            constexpr std::array data = get_input_mean<InputDataTypeTag>();
            if constexpr (!is_empty_type(TypeTag::data_type)) {
                ASSERT_EQ(groups.size(), data.size());
            } else {
                ASSERT_EQ(data.size(), 0);
            }
            const ColumnWithStrings input(create_dense_column<InputDataTypeTag>(data), nullptr, "input");
            aggregator_data.aggregate(input, groups, group_count);
            const SegmentInMemory result = aggregator_data.finalize(ColumnName{"output"}, false, group_count);
            ASSERT_EQ(result.field(0).type(), make_scalar_type(OutputDataTypeTag::data_type()));
            ASSERT_EQ(result.field(0).name(), "output");
            const Column& aggregated_column = result.column(0u);
            if constexpr (!is_empty_type(TypeTag::data_type)) {
                ASSERT_EQ(aggregated_column.row_count(), group_count);
            } else {
                ASSERT_EQ(aggregated_column.row_count(), 0);
            }
            constexpr static std::array expected = get_expected_result_mean<InputDataTypeTag>();
            arcticdb::for_each_enumerated<OutputDataTypeTag>(aggregated_column, [&](const auto& row) {
                ASSERT_EQ(row.value(), expected[row.idx()]);
            });
        }
    });
}

INSTANTIATE_TEST_SUITE_P(Mean, AggregationResult, ::testing::ValuesIn(allowed_mean_input_types()));

TEST(UnsortedAggregationTypeMatrix, ReachablePromotionsDoNotAssert) {
    const auto all_types = all_data_types();
    const std::vector<size_t> empty_groups{};
    auto make_empty_col = [](DataType dt) {
        return ColumnWithStrings{
                Column(make_scalar_type(dt), 0, AllocationType::PRESIZED, Sparsity::NOT_PERMITTED), nullptr, "input"
        };
    };

    auto exercise_aggregator = [&]<typename AggregatorData>(DataType dt1, DataType dt2) {
        AggregatorData agg;
        try {
            agg.add_data_type(dt1);
            agg.add_data_type(dt2);
            (void)agg.get_output_data_type();
        } catch (const SchemaException&) {
            return;
        }
        EXPECT_NO_THROW({
            (void)agg.get_default_value();
            agg.aggregate(make_empty_col(dt1), empty_groups, 1);
            agg.aggregate(make_empty_col(dt2), empty_groups, 1);
            (void)agg.finalize(ColumnName{"output"}, false, 1);
        }) << fmt::format("Failed for dt1={} dt2={}", dt1, dt2);
    };

    for (const DataType dt1 : all_types) {
        for (const DataType dt2 : all_types) {
            if (!promotable_type(make_scalar_type(dt1), make_scalar_type(dt2)).has_value()) {
                continue;
            }
            exercise_aggregator.template operator()<SumAggregatorData>(dt1, dt2);
            exercise_aggregator.template operator()<MinAggregatorData>(dt1, dt2);
            exercise_aggregator.template operator()<MaxAggregatorData>(dt1, dt2);
            exercise_aggregator.template operator()<MeanAggregatorData>(dt1, dt2);
            exercise_aggregator.template operator()<FirstAggregatorData>(dt1, dt2);
            exercise_aggregator.template operator()<LastAggregatorData>(dt1, dt2);
        }
    }
}
