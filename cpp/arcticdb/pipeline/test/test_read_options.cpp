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
    read_options.set_same_as_write_arrow_config(
            ArrowOutputConfig{.default_string_format_ = ArrowOutputStringFormat::CATEGORICAL}
    );
    return read_options;
}

NormalizationMetadata arrow_norm_meta(Arrow::SourceFormat source_format) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_arrow()->set_source_format(source_format);
    return norm_meta;
}

} // namespace

TEST(WrittenArrowOutputFormat, RecordedSourceFormat) {
    EXPECT_EQ(written_arrow_output_format(arrow_norm_meta(Arrow::PYARROW).arrow()), ArrowOutputFormat::PYARROW);
    EXPECT_EQ(written_arrow_output_format(arrow_norm_meta(Arrow::POLARS).arrow()), ArrowOutputFormat::POLARS);
}

TEST(WrittenArrowOutputFormat, UnrecordedSourceFormat) {
    Arrow arrow;
    EXPECT_EQ(written_arrow_output_format(arrow), ArrowOutputFormat::POLARS);
    arrow.set_one_dimensional(true);
    EXPECT_EQ(written_arrow_output_format(arrow), ArrowOutputFormat::PYARROW);
    arrow.set_polars_series_name("");
    EXPECT_EQ(written_arrow_output_format(arrow), ArrowOutputFormat::POLARS);
}

TEST(ReadOptionsForWrittenFormat, ArrowWrittenDataUsesArrowConfig) {
    const auto read_options = same_as_write_read_options().for_written_format(arrow_norm_meta(Arrow::POLARS));
    ASSERT_EQ(read_options.output_format_for_frame(), OutputFormat::ARROW);
    EXPECT_EQ(read_options.arrow_output_config().output_format, ArrowOutputFormat::POLARS);
    EXPECT_EQ(read_options.arrow_output_config().default_string_format_, ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ReadOptionsForWrittenFormat, OtherDataKeepsPandasConfig) {
    NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    for (const auto& norm_meta : {pandas_norm_meta, NormalizationMetadata{}}) {
        const auto read_options = same_as_write_read_options().for_written_format(norm_meta);
        ASSERT_EQ(read_options.output_format_for_frame(), OutputFormat::PANDAS);
        EXPECT_EQ(
                read_options.pandas_none_value_for_type(make_scalar_type(DataType::UTF_DYNAMIC64)),
                PandasMissingValue::NaN
        );
    }
}

TEST(ReadOptionsForWrittenFormat, ExplicitFormatIsUnchanged) {
    ReadOptions read_options;
    read_options.set_output_config(ArrowOutputConfig{.output_format = ArrowOutputFormat::PYARROW});
    const auto resolved = read_options.for_written_format(arrow_norm_meta(Arrow::POLARS));
    EXPECT_EQ(resolved.arrow_output_config().output_format, ArrowOutputFormat::PYARROW);
}
