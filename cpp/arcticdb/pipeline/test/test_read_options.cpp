/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>

using namespace arcticdb;
using NormalizationMetadata = proto::descriptors::NormalizationMetadata;

namespace {

StreamDescriptor string_fields_descriptor(const std::vector<std::string>& names) {
    StreamDescriptor desc{StreamId{"sym"}};
    for (const auto& name : names) {
        desc.add_scalar_field(DataType::UTF_DYNAMIC64, name);
    }
    return desc;
}

ArrowOutputStringFormat format_of(const ResolvedArrowOutputConfig& config, std::string_view name) {
    return DecodeOptions{false, config}.arrow_string_format_for_column(name);
}

NormalizationMetadata written_string_formats() {
    NormalizationMetadata norm_meta;
    auto& columns = *norm_meta.mutable_arrow()->mutable_columns();
    columns["large string"].set_string_format(proto::descriptors::LARGE_STRING);
    columns["small string"].set_string_format(proto::descriptors::SMALL_STRING);
    columns["categorical"].set_string_format(proto::descriptors::CATEGORICAL);
    return norm_meta;
}

} // namespace

TEST(ResolveArrowOutputConfig, NonArrowNormMeta) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_df();
    const auto desc = string_fields_descriptor({"col", "other"});
    constexpr auto pyarrow = ArrowOutputFormat::PYARROW;

    // Unset -> large string
    auto resolved = resolve_arrow_output_config(
            ArrowOutputConfig{.per_column_string_format_ = {{"col", std::nullopt}}}, pyarrow, norm_meta, desc
    );
    EXPECT_EQ(format_of(resolved, "col"), ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(format_of(resolved, "other"), ArrowOutputStringFormat::LARGE_STRING);

    // A set default and an unset per-column format make the column use the default
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{
                    .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
                    .per_column_string_format_ = {{"col", std::nullopt}}
            },
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "col"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "other"), ArrowOutputStringFormat::CATEGORICAL);

    // An unset default and a set per-column format
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{.per_column_string_format_ = {{"col", ArrowOutputStringFormat::CATEGORICAL}}},
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "col"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "other"), ArrowOutputStringFormat::LARGE_STRING);
}

TEST(ResolveArrowOutputConfig, ArrowNormMeta) {
    const auto norm_meta = written_string_formats();
    const auto desc = string_fields_descriptor({"large string", "small string", "categorical", "new"});
    constexpr auto pyarrow = ArrowOutputFormat::PYARROW;

    // An unset default takes every format from the norm meta, and is large string otherwise
    auto resolved = resolve_arrow_output_config(ArrowOutputConfig{}, pyarrow, norm_meta, desc);
    EXPECT_EQ(format_of(resolved, "large string"), ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::SMALL_STRING);
    EXPECT_EQ(format_of(resolved, "categorical"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "new"), ArrowOutputStringFormat::LARGE_STRING);

    // Polars maps small string to large string
    resolved = resolve_arrow_output_config(ArrowOutputConfig{}, ArrowOutputFormat::POLARS, norm_meta, desc);
    EXPECT_EQ(resolved.output_format_, ArrowOutputFormat::POLARS);
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(format_of(resolved, "categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // An unset per-column format takes the written format
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{.per_column_string_format_ = {{"small string", std::nullopt}}}, pyarrow, norm_meta, desc
    );
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::SMALL_STRING);

    // A per-column format overrides the written format
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{.per_column_string_format_ = {{"small string", ArrowOutputStringFormat::CATEGORICAL}}},
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "large string"), ArrowOutputStringFormat::LARGE_STRING);
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "categorical"), ArrowOutputStringFormat::CATEGORICAL);

    // A set default overrides the written formats
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{
                    .default_string_format_ = ArrowOutputStringFormat::SMALL_STRING,
                    .per_column_string_format_ = {{"small string", ArrowOutputStringFormat::CATEGORICAL}}
            },
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "large string"), ArrowOutputStringFormat::SMALL_STRING);
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::CATEGORICAL);

    // With a set default, an unset per-column format still takes the written format
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{
                    .default_string_format_ = ArrowOutputStringFormat::CATEGORICAL,
                    .per_column_string_format_ = {{"small string", std::nullopt}, {"new", std::nullopt}}
            },
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "large string"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::SMALL_STRING);
    EXPECT_EQ(format_of(resolved, "new"), ArrowOutputStringFormat::CATEGORICAL);

    // A per-column format for a column the norm meta does not know
    resolved = resolve_arrow_output_config(
            ArrowOutputConfig{.per_column_string_format_ = {{"new", ArrowOutputStringFormat::CATEGORICAL}}},
            pyarrow,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "small string"), ArrowOutputStringFormat::SMALL_STRING);
    EXPECT_EQ(format_of(resolved, "new"), ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ResolveArrowOutputConfig, IndexPrefixFallsBackToDemangledName) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_df();
    const auto desc = string_fields_descriptor({"__idx__level", "__idx__other"});
    const auto resolved = resolve_arrow_output_config(
            ArrowOutputConfig{
                    .per_column_string_format_ =
                            {{"level", ArrowOutputStringFormat::CATEGORICAL},
                             {"__idx__other", ArrowOutputStringFormat::SMALL_STRING},
                             {"other", ArrowOutputStringFormat::CATEGORICAL}}
            },
            ArrowOutputFormat::PYARROW,
            norm_meta,
            desc
    );
    EXPECT_EQ(format_of(resolved, "__idx__level"), ArrowOutputStringFormat::CATEGORICAL);
    EXPECT_EQ(format_of(resolved, "__idx__other"), ArrowOutputStringFormat::SMALL_STRING);
}

TEST(ResolveReadSettings, UnsetSettingsTakeLibraryConfiguration) {
    ReadOptions read_options;
    EXPECT_TRUE(resolve_read_settings(read_options, true).dynamic_schema_);
    EXPECT_FALSE(resolve_read_settings(read_options, false).dynamic_schema_);
    EXPECT_FALSE(resolve_read_settings(read_options, false).incompletes_);

    read_options.set_dynamic_schema(false);
    read_options.set_incompletes(true);
    const auto read_settings = resolve_read_settings(read_options, true);
    EXPECT_FALSE(read_settings.dynamic_schema_);
    EXPECT_TRUE(read_settings.incompletes_);
}

TEST(ResolveDecodeOptions, OutputFormat) {
    const auto desc = string_fields_descriptor({"categorical"});
    const auto norm_meta = written_string_formats();
    ReadSettings read_settings{.pandas_output_config_ = PandasOutputConfig{PandasStringFormat::OBJECT_WITH_NANS_ONLY}};

    auto resolved = resolve_decode_options(read_settings, norm_meta, desc, true);
    EXPECT_TRUE(resolved.segment_schemas_vary());
    ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::PANDAS);
    EXPECT_EQ(
            std::get<PandasOutputConfig>(resolved.output_config()).default_string_format_,
            PandasStringFormat::OBJECT_WITH_NANS_ONLY
    );

    read_settings.output_format_ = RequestedOutputFormat::POLARS;
    resolved = resolve_decode_options(read_settings, norm_meta, desc, false);
    EXPECT_FALSE(resolved.segment_schemas_vary());
    ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::ARROW);
    EXPECT_EQ(std::get<ResolvedArrowOutputConfig>(resolved.output_config()).output_format_, ArrowOutputFormat::POLARS);
    EXPECT_EQ(resolved.arrow_string_format_for_column("categorical"), ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ResolveDecodeOptions, NdArrayStringsAreObjects) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_np();
    const ReadSettings read_settings{
            .pandas_output_config_ = PandasOutputConfig{PandasStringFormat::ARROW_LARGE_STRING}
    };
    const auto resolved = resolve_decode_options(read_settings, norm_meta, string_fields_descriptor({}), false);
    EXPECT_EQ(
            std::get<PandasOutputConfig>(resolved.output_config()).default_string_format_, PandasStringFormat::OBJECT
    );
}

namespace {

using Arrow = NormalizationMetadata::Arrow;

NormalizationMetadata arrow_norm_meta(Arrow::SourceFormat source_format) {
    NormalizationMetadata norm_meta;
    norm_meta.mutable_arrow()->set_source_format(source_format);
    return norm_meta;
}

std::optional<ArrowOutputFormat> same_as_write(const NormalizationMetadata& norm_meta) {
    return arrow_output_format(RequestedOutputFormat::SAME_AS_WRITE, norm_meta);
}

ReadSettings same_as_write_read_settings() {
    return {.output_format_ = RequestedOutputFormat::SAME_AS_WRITE,
            .pandas_output_config_ = PandasOutputConfig{PandasStringFormat::OBJECT_WITH_NANS_ONLY},
            .arrow_output_config_ = ArrowOutputConfig{.default_string_format_ = ArrowOutputStringFormat::CATEGORICAL}};
}

} // namespace

TEST(ArrowOutputFormat, SameAsWriteRecordedSourceFormat) {
    EXPECT_EQ(same_as_write(arrow_norm_meta(Arrow::PYARROW)), ArrowOutputFormat::PYARROW);
    EXPECT_EQ(same_as_write(arrow_norm_meta(Arrow::POLARS)), ArrowOutputFormat::POLARS);
}

TEST(ArrowOutputFormat, SameAsWriteUnrecordedSourceFormat) {
    NormalizationMetadata norm_meta;
    auto& arrow = *norm_meta.mutable_arrow();
    EXPECT_EQ(same_as_write(norm_meta), ArrowOutputFormat::POLARS);
    arrow.set_one_dimensional(true);
    EXPECT_EQ(same_as_write(norm_meta), ArrowOutputFormat::PYARROW);
    arrow.set_polars_series_name("");
    EXPECT_EQ(same_as_write(norm_meta), ArrowOutputFormat::POLARS);
}

TEST(ArrowOutputFormat, SameAsWriteNonArrowDataIsPandas) {
    NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    EXPECT_EQ(same_as_write(pandas_norm_meta), std::nullopt);
    EXPECT_EQ(same_as_write(NormalizationMetadata{}), std::nullopt);
}

TEST(ArrowOutputFormat, ExplicitFormatIgnoresSourceFormat) {
    EXPECT_EQ(
            arrow_output_format(RequestedOutputFormat::PYARROW, arrow_norm_meta(Arrow::POLARS)),
            ArrowOutputFormat::PYARROW
    );
    EXPECT_EQ(arrow_output_format(RequestedOutputFormat::PANDAS, arrow_norm_meta(Arrow::POLARS)), std::nullopt);
}

TEST(ResolveDecodeOptions, SameAsWriteArrowWrittenDataUsesArrowConfig) {
    const auto resolved = resolve_decode_options(
            same_as_write_read_settings(), arrow_norm_meta(Arrow::POLARS), string_fields_descriptor({"col"}), false
    );
    ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::ARROW);
    EXPECT_EQ(std::get<ResolvedArrowOutputConfig>(resolved.output_config()).output_format_, ArrowOutputFormat::POLARS);
    EXPECT_EQ(resolved.arrow_string_format_for_column("col"), ArrowOutputStringFormat::CATEGORICAL);
}

TEST(ResolveDecodeOptions, SameAsWriteOtherDataUsesPandasConfig) {
    NormalizationMetadata pandas_norm_meta;
    pandas_norm_meta.mutable_df();
    for (const auto& norm_meta : {pandas_norm_meta, NormalizationMetadata{}}) {
        const auto resolved =
                resolve_decode_options(same_as_write_read_settings(), norm_meta, string_fields_descriptor({}), false);
        ASSERT_EQ(resolved.output_format_for_frame(), OutputFormat::PANDAS);
        EXPECT_EQ(
                std::get<PandasOutputConfig>(resolved.output_config()).default_string_format_,
                PandasStringFormat::OBJECT_WITH_NANS_ONLY
        );
    }
}
