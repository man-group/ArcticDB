/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/pipeline/read_options.hpp>

using namespace arcticdb;
using NormalizationMetadata = proto::descriptors::NormalizationMetadata;
using Arrow = NormalizationMetadata::Arrow;

namespace {

ReadOptions same_as_write_read_options() {
    ReadOptions read_options;
    read_options.set_output_config(PandasOutputConfig{PandasStringFormat::OBJECT_WITH_NANS_ONLY});
    read_options.set_same_as_write(ArrowOutputConfig{.default_string_format_ = ArrowOutputStringFormat::CATEGORICAL});
    return read_options;
}

ArrowOutputFormat resolved_arrow_output_format(const NormalizationMetadata& norm_meta) {
    const auto resolved = same_as_write_read_options().resolve_output_config(norm_meta);
    EXPECT_EQ(resolved.output_format_for_frame(), OutputFormat::ARROW);
    return resolved.arrow_output_config().output_format;
}

NormalizationMetadata arrow_norm_meta(Arrow::SourceFormat source_format) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_arrow()->set_source_format(source_format);
    return norm_meta;
}

} // namespace

TEST(ResolveOutputConfig, RecordedSourceFormat) {
    EXPECT_EQ(resolved_arrow_output_format(arrow_norm_meta(Arrow::PYARROW)), ArrowOutputFormat::PYARROW);
    EXPECT_EQ(resolved_arrow_output_format(arrow_norm_meta(Arrow::POLARS)), ArrowOutputFormat::POLARS);
}

TEST(ResolveOutputConfig, UnrecordedSourceFormat) {
    NormalizationMetadata norm_meta;
    auto& arrow = *norm_meta.mutable_arrow();
    EXPECT_EQ(resolved_arrow_output_format(norm_meta), ArrowOutputFormat::POLARS);
    arrow.set_one_dimensional(true);
    EXPECT_EQ(resolved_arrow_output_format(norm_meta), ArrowOutputFormat::PYARROW);
    arrow.set_polars_series_name("");
    EXPECT_EQ(resolved_arrow_output_format(norm_meta), ArrowOutputFormat::POLARS);
}

TEST(ResolveOutputConfig, ArrowWrittenDataUsesArrowConfig) {
    const auto resolved = same_as_write_read_options().resolve_output_config(arrow_norm_meta(Arrow::POLARS));
    ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::ARROW);
    EXPECT_EQ(resolved.arrow_output_config().default_string_format_, ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ResolveOutputConfig, OtherDataUsesPandasConfig) {
    NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    for (const auto& norm_meta : {pandas_norm_meta, NormalizationMetadata{}}) {
        const auto resolved = same_as_write_read_options().resolve_output_config(norm_meta);
        ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::PANDAS);
        EXPECT_EQ(
                resolved.pandas_none_value_for_type(make_scalar_type(DataType::UTF_DYNAMIC64)), PandasMissingValue::NaN
        );
    }
}

TEST(ResolveOutputConfig, WithoutSameAsWriteIsUnchanged) {
    ReadOptions read_options;
    read_options.set_output_config(ArrowOutputConfig{ArrowOutputFormat::PYARROW});
    const auto resolved = read_options.resolve_output_config(arrow_norm_meta(Arrow::POLARS));
    EXPECT_EQ(resolved.arrow_output_config().output_format, ArrowOutputFormat::PYARROW);
}
