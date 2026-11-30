/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/optional_defaults.hpp>

namespace arcticdb {

namespace {

ArrowOutputStringFormat convert_arrow_string_format_enum(
        const proto::descriptors::ArrowStringFormat& proto_enum, ArrowOutputFormat output_format
) {
    switch (proto_enum) {
    case proto::descriptors::ArrowStringFormat::CATEGORICAL:
        return ArrowOutputStringFormat::CATEGORICAL;
    case proto::descriptors::ArrowStringFormat::LARGE_STRING:
        return ArrowOutputStringFormat::LARGE_STRING;
    case proto::descriptors::ArrowStringFormat::SMALL_STRING:
        // Polars doesn't support small string, so map this to large string
        return output_format == ArrowOutputFormat::POLARS ? ArrowOutputStringFormat::LARGE_STRING
                                                          : ArrowOutputStringFormat::SMALL_STRING;
    default:
        log::version().warn("Unrecognised string format proto, defaulting to large string");
        return ArrowOutputStringFormat::LARGE_STRING;
    }
}

ArrowOutputFormat written_arrow_output_format(const proto::descriptors::NormalizationMetadata::Arrow& arrow) {
    using Arrow = proto::descriptors::NormalizationMetadata::Arrow;
    switch (arrow.source_format()) {
    case Arrow::PYARROW:
        return ArrowOutputFormat::PYARROW;
    case Arrow::POLARS:
        return ArrowOutputFormat::POLARS;
    default:
        // Every Polars Series records a name, so an unnamed one-dimensional structure was a PyArrow array
        if (arrow.one_dimensional() && !arrow.has_polars_series_name()) {
            return ArrowOutputFormat::PYARROW;
        }
        return ArrowOutputFormat::POLARS;
    }
}

} // namespace

ResolvedArrowOutputConfig resolve_arrow_output_config(
        const ArrowOutputConfig& requested, ArrowOutputFormat output_format,
        const proto::descriptors::NormalizationMetadata& norm_meta, const StreamDescriptor& output_desc
) {
    ResolvedArrowOutputConfig resolved{
            .output_format_ = output_format,
            .default_string_format_ = requested.default_string_format_.value_or(ArrowOutputStringFormat::LARGE_STRING)
    };
    const auto written_format = [&](const std::string& name) -> std::optional<ArrowOutputStringFormat> {
        if (!norm_meta.has_arrow()) {
            return std::nullopt;
        }
        const auto& columns = norm_meta.arrow().columns();
        const auto it = columns.find(name);
        if (it == columns.end() || !it->second.has_string_format()) {
            return std::nullopt;
        }
        return convert_arrow_string_format_enum(it->second.string_format(), output_format);
    };
    // The written format applies to a column the request names with an unset format, and to every column when the
    // request's default is unset
    const auto format_for = [&](const std::string& name) -> std::optional<ArrowOutputStringFormat> {
        if (const auto it = requested.per_column_string_format_.find(name);
            it != requested.per_column_string_format_.end()) {
            return it->second ? *it->second : written_format(name).value_or(resolved.default_string_format_);
        }
        return requested.default_string_format_ ? std::nullopt : written_format(name);
    };
    for (const auto& field : output_desc.fields()) {
        const std::string name{field.name()};
        auto string_format = format_for(name);
        // This could give the incorrect format if:
        //  - The user has explicitly named a column "__idx__blah"
        //  - The user has NOT specified a string format for column "__idx__blah"
        //  - The user HAS specified a string format for column "blah"
        // This seems vanishingly unlikely. See test_explicit_string_format__idx__prefix and issue 10679807500
        if (!string_format) {
            if (const auto demangled = stream::demangled_name(name)) {
                string_format = format_for(std::string{*demangled});
            }
        }
        if (string_format) {
            resolved.string_format_per_field_.emplace(name, *string_format);
        }
    }
    return resolved;
}

ReadSettings resolve_read_settings(const ReadOptions& read_options, bool library_dynamic_schema) {
    return {.dynamic_schema_ = read_options.dynamic_schema().value_or(library_dynamic_schema),
            .incompletes_ = opt_false(read_options.incompletes()),
            .force_strings_to_object_ = opt_false(read_options.force_strings_to_object()),
            .force_strings_to_fixed_ = opt_false(read_options.force_strings_to_fixed()),
            .output_format_ = read_options.output_format(),
            .pandas_output_config_ = read_options.pandas_output_config(),
            .arrow_output_config_ = read_options.arrow_output_config()};
}

std::optional<ArrowOutputFormat> arrow_output_format(
        RequestedOutputFormat requested_output_format, const proto::descriptors::NormalizationMetadata& norm_meta
) {
    switch (requested_output_format) {
    case RequestedOutputFormat::PANDAS:
        return std::nullopt;
    case RequestedOutputFormat::PYARROW:
        return ArrowOutputFormat::PYARROW;
    case RequestedOutputFormat::POLARS:
        return ArrowOutputFormat::POLARS;
    case RequestedOutputFormat::SAME_AS_WRITE:
        if (norm_meta.has_arrow()) {
            return written_arrow_output_format(norm_meta.arrow());
        }
        return std::nullopt;
    }
    util::raise_rte("Unknown requested output format {}", static_cast<int>(requested_output_format));
}

DecodeOptions resolve_decode_options(
        const ReadSettings& read_settings, const proto::descriptors::NormalizationMetadata& norm_meta,
        const StreamDescriptor& output_desc, bool segment_schemas_vary
) {
    if (const auto output_format = arrow_output_format(read_settings.output_format_, norm_meta)) {
        return {segment_schemas_vary,
                resolve_arrow_output_config(read_settings.arrow_output_config_, *output_format, norm_meta, output_desc)
        };
    }
    // TODO: Handle ndarray data when requesting ARROW output
    if (norm_meta.has_np()) {
        // We can't have arrow strings for ndarray data (that is not a dataframe), so we force it as object
        return {segment_schemas_vary, PandasOutputConfig{PandasStringFormat::OBJECT}};
    }
    return {segment_schemas_vary, read_settings.pandas_output_config_};
}

} // namespace arcticdb
