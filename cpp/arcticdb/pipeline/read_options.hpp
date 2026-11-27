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

namespace arcticdb::stream {
std::optional<std::string_view> demangled_name(std::string_view name);
}

namespace arcticdb {

struct ReadOptionsData {
    std::optional<bool> force_strings_to_fixed_;
    std::optional<bool> force_strings_to_object_;
    std::optional<bool> incompletes_;
    std::optional<bool> dynamic_schema_;
    std::optional<bool> allow_sparse_;
    std::optional<bool> set_tz_;
    OutputConfig output_config_;
};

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

    void set_allow_sparse(const std::optional<bool>& allow_sparse) { data_->allow_sparse_ = allow_sparse; }

    void set_set_tz(const std::optional<bool>& set_tz) { data_->set_tz_ = set_tz; }

    [[nodiscard]] const std::optional<bool>& dynamic_schema() const { return data_->dynamic_schema_; }

    [[nodiscard]] const std::optional<bool>& force_strings_to_object() const { return data_->force_strings_to_object_; }

    [[nodiscard]] const std::optional<bool>& force_strings_to_fixed() const { return data_->force_strings_to_fixed_; }

    [[nodiscard]] const std::optional<bool>& incompletes() const { return data_->incompletes_; }

    void set_output_config(OutputConfig&& output_config) { data_->output_config_ = std::move(output_config); }

    /// Before resolve_output_config, SAME_AS_WRITE reports PANDAS. That selects handler data which serves both formats.
    [[nodiscard]] OutputFormat output_format_for_frame() const {
        return data_->output_config_.format_ == OutputConfigFormat::ARROW ? OutputFormat::ARROW : OutputFormat::PANDAS;
    }

    /// Resolves SAME_AS_WRITE against the normalization metadata of the data read. Any other read is returned
    /// unchanged.
    [[nodiscard]] ReadOptions resolve_output_config(const proto::descriptors::NormalizationMetadata& norm_meta) const {
        if (data_->output_config_.format_ != OutputConfigFormat::SAME_AS_WRITE) {
            return *this;
        }
        auto resolved = clone();
        auto& config = resolved.data_->output_config_;
        if (norm_meta.has_arrow()) {
            config.format_ = OutputConfigFormat::ARROW;
            config.arrow_.output_format = written_arrow_output_format(norm_meta.arrow());
        } else {
            config.format_ = OutputConfigFormat::PANDAS;
        }
        return resolved;
    }

    [[nodiscard]] OutputFormat output_format_for_column_type(const entity::TypeDescriptor& type) const {
        const auto& config = resolved_output_config();
        if (config.format_ == OutputConfigFormat::ARROW ||
            (entity::is_sequence_type(type.data_type()) &&
             config.pandas_.default_string_format_ == PandasStringFormat::ARROW_LARGE_STRING)) {
            return OutputFormat::ARROW;
        }
        return OutputFormat::PANDAS;
    }

    [[nodiscard]] ArrowOutputStringFormat arrow_string_format_for_column(std::string_view name) const {
        const auto& config = resolved_output_config();
        if (config.format_ == OutputConfigFormat::PANDAS) {
            util::check(
                    config.pandas_.default_string_format_ == PandasStringFormat::ARROW_LARGE_STRING,
                    "Arrow string format requested for a non-arrow column"
            );
            return ArrowOutputStringFormat::LARGE_STRING;
        }
        const auto& arrow = config.arrow_;
        auto try_find = [&](std::string_view n) -> std::optional<ArrowOutputStringFormat> {
            auto it = arrow.per_column_string_format_.find(std::string{n});
            return it != arrow.per_column_string_format_.end() ? std::optional{it->second} : std::nullopt;
        };
        if (auto fmt = try_find(name))
            return *fmt;
        // This could give the incorrect return type if:
        //  - The user has explicitly named a column "__idx__blah"
        //  - The user has NOT specified a string return type for column "__idx__blah"
        //  - The user HAS specified a string return type for column "blah"
        // This seems vanishingly unlikely, and to fix would require pushing knowledge of Pandas multiindex
        // field counts and fake field positions deep into the decoding pipeline, which is architecturally
        // undesirable if it can be avoided. See test_explicit_string_format__idx__prefix and issue
        // 10679807500
        if (auto demangled = stream::demangled_name(name)) {
            if (auto fmt = try_find(*demangled))
                return *fmt;
        }
        return arrow.default_string_format_;
    }

    [[nodiscard]] ArrowOutputConfig& arrow_output_config() {
        util::check(
                resolved_output_config().format_ == OutputConfigFormat::ARROW,
                "ReadOptions::arrow_output_config called for non-Arrow config."
        );
        return data_->output_config_.arrow_;
    }

    [[nodiscard]] const ArrowOutputConfig& arrow_output_config() const {
        return const_cast<ReadOptions*>(this)->arrow_output_config();
    }

    [[nodiscard]] PandasMissingValue pandas_none_value_for_type(const entity::TypeDescriptor& type) const {
        const auto& config = resolved_output_config();
        util::check(
                config.format_ == OutputConfigFormat::PANDAS,
                "ReadOptions::pandas_none_value_for_type called for non-Pandas config."
        );
        return config.pandas_.default_string_format_ == PandasStringFormat::OBJECT_WITH_NANS_ONLY &&
                               type.data_type() == entity::DataType::UTF_DYNAMIC64
                       ? PandasMissingValue::NaN
                       : PandasMissingValue::None;
    }

    [[nodiscard]] ReadOptions clone() const { return ReadOptions(std::make_shared<ReadOptionsData>(*data_)); }

  private:
    /// The Arrow library SAME_AS_WRITE outputs data written as Arrow with
    static ArrowOutputFormat written_arrow_output_format(const proto::descriptors::NormalizationMetadata::Arrow& arrow
    ) {
        using Arrow = proto::descriptors::NormalizationMetadata::Arrow;
        switch (arrow.source_format()) {
        case Arrow::PYARROW:
            return ArrowOutputFormat::PYARROW;
        case Arrow::POLARS:
            return ArrowOutputFormat::POLARS;
        default:
            // Written before the source format was recorded. Every Polars Series records a name, so an unnamed
            // one-dimensional structure was a PyArrow array, and anything else is taken to be Polars.
            return arrow.one_dimensional() && !arrow.has_polars_series_name() ? ArrowOutputFormat::PYARROW
                                                                              : ArrowOutputFormat::POLARS;
        }
    }

    /// Decoding happens after resolve_output_config, so it never sees SAME_AS_WRITE
    [[nodiscard]] const OutputConfig& resolved_output_config() const {
        util::check(
                data_->output_config_.format_ != OutputConfigFormat::SAME_AS_WRITE,
                "SAME_AS_WRITE output config used before resolve_output_config"
        );
        return data_->output_config_;
    }

    explicit ReadOptions(std::shared_ptr<ReadOptionsData> data) : data_(std::move(data)) {}
    std::shared_ptr<ReadOptionsData> data_ = std::make_shared<ReadOptionsData>();
};

struct BatchReadOptionsData {
    std::vector<ReadOptions> read_options_per_symbol_;
    bool batch_throw_on_error_;
    OutputFormat output_format_ = OutputFormat::PANDAS;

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

    void set_batch_throw_on_error(bool batch_throw_on_error) { data_->batch_throw_on_error_ = batch_throw_on_error; }

    [[nodiscard]] bool batch_throw_on_error() const { return data_->batch_throw_on_error_; }

    void set_output_format(OutputFormat output_format) { data_->output_format_ = output_format; }

    [[nodiscard]] OutputFormat output_format() const { return data_->output_format_; }

  private:
    std::shared_ptr<BatchReadOptionsData> data_;
};

} // namespace arcticdb
