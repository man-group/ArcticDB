/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <util/preconditions.hpp>
#include <arcticdb/entity/output_format.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/pipeline/output_config.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/util/variant.hpp>
#include <string_view>

namespace arcticdb {

namespace entity {
struct StreamDescriptor;
} // namespace entity

struct ReadOptionsData {
    std::optional<bool> force_strings_to_fixed_;
    std::optional<bool> force_strings_to_object_;
    std::optional<bool> incompletes_;
    std::optional<bool> dynamic_schema_;
    RequestedOutputFormat output_format_ = RequestedOutputFormat::PANDAS;
    PandasOutputConfig pandas_output_config_;
    ArrowOutputConfig arrow_output_config_;
};

/// The settings a read overrides. An unset setting is taken from the library configuration by resolve_read_settings.
class ReadOptions {
  public:
    ReadOptions() = default;

    void set_force_strings_to_fixed(const std::optional<bool>& force_strings_to_fixed) {
        data_->force_strings_to_fixed_ = force_strings_to_fixed;
    }

    void set_force_strings_to_object(const std::optional<bool>& force_strings_to_object) {
        data_->force_strings_to_object_ = force_strings_to_object;
    }

    void set_incompletes(const std::optional<bool>& incompletes) { data_->incompletes_ = incompletes; }

    [[nodiscard]] bool get_incompletes() const { return opt_false(data_->incompletes_); }

    void set_dynamic_schema(const std::optional<bool>& dynamic_schema) { data_->dynamic_schema_ = dynamic_schema; }

    [[nodiscard]] const std::optional<bool>& dynamic_schema() const { return data_->dynamic_schema_; }

    [[nodiscard]] const std::optional<bool>& force_strings_to_object() const { return data_->force_strings_to_object_; }

    [[nodiscard]] const std::optional<bool>& force_strings_to_fixed() const { return data_->force_strings_to_fixed_; }

    [[nodiscard]] const std::optional<bool>& incompletes() const { return data_->incompletes_; }

    void set_output_format(RequestedOutputFormat output_format) { data_->output_format_ = output_format; }

    [[nodiscard]] RequestedOutputFormat output_format() const { return data_->output_format_; }

    void set_pandas_output_config(const PandasOutputConfig& config) { data_->pandas_output_config_ = config; }

    [[nodiscard]] const PandasOutputConfig& pandas_output_config() const { return data_->pandas_output_config_; }

    void set_arrow_output_config(ArrowOutputConfig config) { data_->arrow_output_config_ = std::move(config); }

    [[nodiscard]] const ArrowOutputConfig& arrow_output_config() const { return data_->arrow_output_config_; }

  private:
    std::shared_ptr<ReadOptionsData> data_ = std::make_shared<ReadOptionsData>();
};

/// A read resolved against the library configuration. The output request is resolved later, by
/// resolve_decode_options, as it depends on the data read.
struct ReadSettings {
    bool dynamic_schema_ = false;
    bool incompletes_ = false;
    bool force_strings_to_object_ = false;
    bool force_strings_to_fixed_ = false;
    RequestedOutputFormat output_format_ = RequestedOutputFormat::PANDAS;
    PandasOutputConfig pandas_output_config_ = {};
    ArrowOutputConfig arrow_output_config_ = {};
};

/// The options a frame is decoded with. Built by resolve_decode_options, or defaulted to pandas output for frames that
/// do not come from a read.
class DecodeOptions {
  public:
    DecodeOptions() = default;

    DecodeOptions(bool segment_schemas_vary, ResolvedOutputConfig output_config) :
        data_(std::make_shared<const Data>(segment_schemas_vary, std::move(output_config))) {}

    /// Whether row slices can have schemas that differ from the output schema, as with dynamic schema data or a join of
    /// several symbols. Their columns are then matched by name, promoted, and backfilled where absent.
    [[nodiscard]] bool segment_schemas_vary() const { return data_->segment_schemas_vary_; }

    [[nodiscard]] const ResolvedOutputConfig& output_config() const { return data_->output_config_; }

    [[nodiscard]] OutputFormat output_format_for_frame() const {
        return util::variant_match(
                output_config(),
                [](const PandasOutputConfig&) { return OutputFormat::PANDAS; },
                [](const ResolvedArrowOutputConfig&) { return OutputFormat::ARROW; }
        );
    }

    [[nodiscard]] OutputFormat output_format_for_column_type(const entity::TypeDescriptor& type) const {
        return util::variant_match(
                output_config(),
                [](const ResolvedArrowOutputConfig&) { return OutputFormat::ARROW; },
                [&](const PandasOutputConfig& pandas) {
                    if (entity::is_sequence_type(type.data_type()) &&
                        pandas.default_string_format_ == PandasStringFormat::ARROW_LARGE_STRING) {
                        return OutputFormat::ARROW;
                    }
                    return OutputFormat::PANDAS;
                }
        );
    }

    [[nodiscard]] ArrowOutputStringFormat arrow_string_format_for_column(std::string_view name) const {
        return util::variant_match(
                output_config(),
                [&](const ResolvedArrowOutputConfig& arrow) {
                    const auto it = arrow.string_format_per_field_.find(std::string{name});
                    return it != arrow.string_format_per_field_.end() ? it->second : arrow.default_string_format_;
                },
                [](const PandasOutputConfig& pandas) {
                    util::check(
                            pandas.default_string_format_ == PandasStringFormat::ARROW_LARGE_STRING,
                            "Arrow string format requested for a non-arrow column"
                    );
                    return ArrowOutputStringFormat::LARGE_STRING;
                }
        );
    }

    [[nodiscard]] PandasMissingValue pandas_none_value_for_type(const entity::TypeDescriptor& type) const {
        util::check(
                std::holds_alternative<PandasOutputConfig>(output_config()),
                "DecodeOptions::pandas_none_value_for_type called for non-Pandas config."
        );
        const auto format = std::get<PandasOutputConfig>(output_config()).default_string_format_;
        return format == PandasStringFormat::OBJECT_WITH_NANS_ONLY &&
                               type.data_type() == entity::DataType::UTF_DYNAMIC64
                       ? PandasMissingValue::NaN
                       : PandasMissingValue::None;
    }

  private:
    struct Data {
        bool segment_schemas_vary_ = false;
        ResolvedOutputConfig output_config_ = PandasOutputConfig{};
    };

    // Shared and immutable, so copies into each decoding task are cheap
    std::shared_ptr<const Data> data_ = std::make_shared<const Data>();
};

/// Takes each setting the request leaves unset from the library configuration
[[nodiscard]] ReadSettings resolve_read_settings(const ReadOptions& read_options, bool library_dynamic_schema);

/// The Arrow library a frame with norm_meta is output with, or nullopt for pandas output
[[nodiscard]] std::optional<ArrowOutputFormat> arrow_output_format(
        RequestedOutputFormat requested_output_format, const proto::descriptors::NormalizationMetadata& norm_meta
);

/// Combines a read with the normalization metadata and output descriptor of the data read
[[nodiscard]] DecodeOptions resolve_decode_options(
        const ReadSettings& read_settings, const proto::descriptors::NormalizationMetadata& norm_meta,
        const entity::StreamDescriptor& output_desc, bool segment_schemas_vary
);

/// Resolves the string format of each field of output_desc. A format the request leaves unset is taken from the Arrow
/// column metadata in norm_meta, and is LARGE_STRING when there is none.
[[nodiscard]] ResolvedArrowOutputConfig resolve_arrow_output_config(
        const ArrowOutputConfig& requested, ArrowOutputFormat output_format,
        const proto::descriptors::NormalizationMetadata& norm_meta, const entity::StreamDescriptor& output_desc
);

struct BatchReadOptionsData {
    std::vector<ReadOptions> read_options_per_symbol_;
    bool batch_throw_on_error_;

    BatchReadOptionsData(bool batch_throw_on_error) : batch_throw_on_error_(batch_throw_on_error) {}
};

class BatchReadOptions {
  public:
    explicit BatchReadOptions(bool batch_throw_on_error) {
        data_ = std::make_shared<BatchReadOptionsData>(batch_throw_on_error);
    }

    void set_read_options(const std::vector<ReadOptions>& read_options_per_symbol) {
        data_->read_options_per_symbol_ = read_options_per_symbol;
    }

    [[nodiscard]] ReadOptions at(size_t idx) const { return data_->read_options_per_symbol_.at(idx); }

    [[nodiscard]] const std::vector<ReadOptions>& read_options_per_symbol() const {
        return data_->read_options_per_symbol_;
    }

    void set_batch_throw_on_error(bool batch_throw_on_error) { data_->batch_throw_on_error_ = batch_throw_on_error; }

    [[nodiscard]] bool batch_throw_on_error() const { return data_->batch_throw_on_error_; }

  private:
    std::shared_ptr<BatchReadOptionsData> data_;
};

} // namespace arcticdb
