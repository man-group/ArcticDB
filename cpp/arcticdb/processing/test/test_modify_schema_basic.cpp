/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <google/protobuf/util/message_differencer.h>

#include <gtest/gtest.h>
#include <arcticdb/processing/clauses/aggregation.hpp>
#include <arcticdb/processing/clauses/concat.hpp>
#include <arcticdb/processing/clauses/date_range.hpp>
#include <arcticdb/processing/clauses/filter.hpp>
#include <arcticdb/processing/clauses/merge.hpp>
#include <arcticdb/processing/clauses/partition.hpp>
#include <arcticdb/processing/clauses/passthrough.hpp>
#include <arcticdb/processing/clauses/project.hpp>
#include <arcticdb/processing/clauses/row_range.hpp>
#include <arcticdb/processing/clauses/remove_column.hpp>
#include <arcticdb/processing/clauses/split.hpp>
#include <arcticdb/processing/clauses/sort.hpp>
#include <arcticdb/processing/test/ast_test_helpers.hpp>
#include <arcticdb/processing/test/clause_generators.hpp>
#include <arcticdb/processing/grouper.hpp>

using namespace arcticdb;
using namespace arcticdb::pipelines;
using namespace google::protobuf::util;

TEST(FrameSchema, NonModifyingClauses) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::TIMESTAMP, 1});
    stream_desc.add_scalar_field(DataType::NANOSECONDS_UTC64, "timestamp");
    stream_desc.add_scalar_field(DataType::INT64, "col");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_name("timestamp");
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(true);

    PassthroughClause passthrough_clause;
    auto schema = passthrough_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    RowRangeClause row_range_clause{0, 5};
    schema = row_range_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    DateRangeClause date_range_clause{{}, {}};
    schema = date_range_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    RemoveColumnPartitioningClause remove_column_partitioning_clause;
    schema = remove_column_partitioning_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    SplitClause split_clause{{}};
    schema = split_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    SortClause sort_clause{{}, {}};
    schema = sort_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    MergeClause merge_clause{stream::EmptyIndex{}, {}, {}, {}, {}};
    schema = merge_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    ConcatClause concat_clause{{}};
    schema = concat_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));
}

TEST(FrameSchema, DateRangeClauseRequiresTimeseries) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "col");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    DateRangeClause date_range_clause{0, 5};
    ASSERT_THROW(date_range_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, MergeClauseRequiresTimeseries) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "col");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    MergeClause merge_clause{stream::EmptyIndex{}, {}, {}, {}, {}};
    ASSERT_THROW(merge_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, FilterClauseColumnPresence) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "col1");
    stream_desc.add_scalar_field(DataType::INT64, "col2");
    stream_desc.add_scalar_field(DataType::INT64, "col3");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    // All required columns present in StreamDescriptor
    ExpressionContext ec;
    ec.root_ = node(col("col1"), col("col3"), OperationType::EQ);
    FilterClause filter_clause{{"col1", "col3"}, ec, {}};
    auto schema = filter_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    // Some, but not all required columns present in StreamDescriptor
    ec = ExpressionContext();
    ec.root_ = node(col("col1"), col("col4"), OperationType::EQ);
    filter_clause = FilterClause{{"col1", "col4"}, ec, {}};
    ASSERT_THROW(filter_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);

    // No required columns present in StreamDescriptor
    ec = ExpressionContext();
    ec.root_ = node(col("col4"), col("col5"), OperationType::EQ);
    filter_clause = FilterClause{{"col4", "col5"}, ec, {}};
    ASSERT_THROW(filter_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, ProjectClauseColumnPresence) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "col1");
    stream_desc.add_scalar_field(DataType::INT64, "col2");
    stream_desc.add_scalar_field(DataType::INT64, "col3");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    // All required columns present in StreamDescriptor
    ExpressionContext ec;
    ec.root_ = node(col("col1"), col("col3"), OperationType::ADD);
    ProjectClause project_clause{{"col1", "col3"}, "root", ec};
    auto schema = project_clause.modify_schema({stream_desc.clone(), norm_meta});
    stream_desc.add_scalar_field(DataType::INT64, "root");
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    // Some, but not all required columns present in StreamDescriptor
    ec = ExpressionContext();
    ec.root_ = node(col("col1"), col("col4"), OperationType::ADD);
    project_clause = ProjectClause{{"col1", "col4"}, "root", ec};
    ASSERT_THROW(project_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);

    // No required columns present in StreamDescriptor
    ec = ExpressionContext();
    ec.root_ = node(col("col4"), col("col5"), OperationType::ADD);
    project_clause = ProjectClause{{"col4", "col5"}, "root", ec};
    ASSERT_THROW(project_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, PartitionClause) {
    using GroupByClause = PartitionClause<arcticdb::grouping::HashingGroupers, arcticdb::grouping::ModuloBucketizer>;
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "col");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    // Grouping column present in StreamDescriptor
    GroupByClause groupby_clause{"col"};
    auto schema = groupby_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor(), stream_desc);
    ASSERT_TRUE(MessageDifferencer::Equals(schema.norm_metadata_, norm_meta));

    // Grouping column not present in StreamDescriptor
    groupby_clause = GroupByClause{"col1"};
    ASSERT_THROW(groupby_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, AggregationClauseColumnPresence) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "to_group");
    stream_desc.add_scalar_field(DataType::INT64, "to_agg");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    // Grouping column not present in StreamDescriptor
    AggregationClause aggregation_clause{"dummy", {{"sum", "to_agg", "aggregated"}}};
    ASSERT_THROW(aggregation_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);

    // Aggregation column not present in StreamDescriptor
    aggregation_clause = AggregationClause{"to_group", {{"sum", "dummy", "aggregated"}}};
    ASSERT_THROW(aggregation_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);

    // Both columns present in StreamDescriptor
    aggregation_clause = AggregationClause{"to_group", {{"sum", "to_agg", "aggregated"}}};
    auto schema = aggregation_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor().field(0), stream_desc.field(0));
    ASSERT_EQ(schema.stream_descriptor().field(1).name(), "aggregated");
    ASSERT_EQ(schema.norm_metadata_.df().common().index().name(), "to_group");
    ASSERT_FALSE(schema.norm_metadata_.df().common().index().fake_name());
    ASSERT_TRUE(schema.norm_metadata_.df().common().index().is_physically_stored());
}

TEST(FrameSchema, ResampleClauseRequiresTimeseries) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::ROWCOUNT, 0});
    stream_desc.add_scalar_field(DataType::INT64, "to_agg");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(false);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_start(0);
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_step(1);

    auto resample_clause = generate_resample_clause({{"sum", "to_agg", "aggregated"}});
    ASSERT_THROW(resample_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);
}

TEST(FrameSchema, ResampleClauseColumnPresence) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::TIMESTAMP, 1});
    stream_desc.add_scalar_field(DataType::NANOSECONDS_UTC64, "timestamp");
    stream_desc.add_scalar_field(DataType::INT64, "to_agg");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_name("timestamp");
    norm_meta.mutable_df()->mutable_common()->mutable_index()->set_is_physically_stored(true);

    // Aggregation column not present in StreamDescriptor
    auto resample_clause = generate_resample_clause({{"sum", "dummy", "aggregated"}});
    ASSERT_THROW(resample_clause.modify_schema({stream_desc.clone(), norm_meta}), SchemaException);

    // Aggregation column present in StreamDescriptor
    resample_clause = generate_resample_clause({{"sum", "to_agg", "aggregated"}});
    auto schema = resample_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor().field(0), stream_desc.field(0));
    ASSERT_EQ(schema.stream_descriptor().field(1).name(), "aggregated");
    ASSERT_EQ(schema.norm_metadata_.df().common().index().name(), "timestamp");
    ASSERT_FALSE(schema.norm_metadata_.df().common().index().fake_name());
    ASSERT_TRUE(schema.norm_metadata_.df().common().index().is_physically_stored());
}

TEST(FrameSchema, ResampleClauseMultiindex) {
    StreamDescriptor stream_desc(StreamId("test symbol"));
    stream_desc.set_index({IndexDescriptor::Type::TIMESTAMP, 2});
    stream_desc.add_scalar_field(DataType::NANOSECONDS_UTC64, "timestamp");
    stream_desc.add_scalar_field(DataType::INT64, "second_level_index");
    stream_desc.add_scalar_field(DataType::INT64, "to_agg");

    arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
    norm_meta.mutable_df()->mutable_common()->mutable_multi_index()->set_name("timestamp");
    norm_meta.mutable_df()->mutable_common()->mutable_multi_index()->set_field_count(2);

    // Aggregating non-index column
    auto resample_clause = generate_resample_clause({{"sum", "to_agg", "aggregated"}});
    auto schema = resample_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor().index(), IndexDescriptorImpl(IndexDescriptor::Type::TIMESTAMP, 1));
    ASSERT_EQ(schema.stream_descriptor().field(0), stream_desc.field(0));
    ASSERT_EQ(schema.stream_descriptor().field(1).name(), "aggregated");
    ASSERT_TRUE(schema.norm_metadata_.df().common().has_index());
    ASSERT_EQ(schema.norm_metadata_.df().common().index().name(), "timestamp");
    ASSERT_FALSE(schema.norm_metadata_.df().common().index().fake_name());
    ASSERT_TRUE(schema.norm_metadata_.df().common().index().is_physically_stored());

    // Aggregating secondary index column
    resample_clause = generate_resample_clause({{"sum", "second_level_index", "aggregated"}});
    schema = resample_clause.modify_schema({stream_desc.clone(), norm_meta});
    ASSERT_EQ(schema.stream_descriptor().index(), IndexDescriptorImpl(IndexDescriptor::Type::TIMESTAMP, 1));
    ASSERT_EQ(schema.stream_descriptor().field(0), stream_desc.field(0));
    ASSERT_EQ(schema.stream_descriptor().field(1).name(), "aggregated");
    ASSERT_TRUE(schema.norm_metadata_.df().common().has_index());
    ASSERT_EQ(schema.norm_metadata_.df().common().index().name(), "timestamp");
    ASSERT_FALSE(schema.norm_metadata_.df().common().index().fake_name());
    ASSERT_TRUE(schema.norm_metadata_.df().common().index().is_physically_stored());
}
