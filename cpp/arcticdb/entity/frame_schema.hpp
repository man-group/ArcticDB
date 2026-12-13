/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/field_collection.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>
#include <arcticdb/pipeline/value.hpp>
#include <arcticdb/entity/normalization_utils.hpp>

#include <ankerl/unordered_dense.h>

namespace arcticdb::entity {

struct FrameSchema {
    proto::descriptors::NormalizationMetadata norm_metadata_;

    FrameSchema() = default;

    FrameSchema(
            StreamDescriptor stream_descriptor, proto::descriptors::NormalizationMetadata norm_metadata,
            bool inferred_from_empty_frame = false
    ) :
        norm_metadata_(std::move(norm_metadata)),
        stream_descriptor_(std::move(stream_descriptor)),
        inferred_from_empty_frame_(inferred_from_empty_frame) {};

    const StreamDescriptor& stream_descriptor() const { return stream_descriptor_; }

    // Invalidates column_types(), as the caller may change the fields through the returned reference
    StreamDescriptor& mutable_stream_descriptor() {
        column_types_ = std::nullopt;
        return stream_descriptor_;
    }

    // Whether this schema came from a frame that had no rows in it when it was normalized, in which case pandas
    // index normalization metadata depends on pandas version. For example:
    // - pandas 2 normalizes an empty default range index into a DatetimeIndex
    // If `inferred_from_empty_frame` is True, pandas index metadata should be ignored.
    [[nodiscard]] bool inferred_from_empty_frame() const { return inferred_from_empty_frame_; }

    // Index metadata and column dtypes can be incorrect when inferred from an empty pandas dataframe. Arrow data that
    // carries pandas metadata is not affected: its own fields describe its shape.
    [[nodiscard]] bool is_inferred_from_empty_pandas() const {
        return inferred_from_empty_frame_ && is_pandas_input_type(norm_metadata_);
    }

    void set_inferred_from_empty_frame(bool inferred_from_empty_frame) {
        inferred_from_empty_frame_ = inferred_from_empty_frame;
    }

    void set_stream_descriptor(StreamDescriptor&& stream_descriptor) {
        stream_descriptor_ = std::move(stream_descriptor);
        column_types_ = std::nullopt;
    }

    ankerl::unordered_dense::map<std::string, DataType>& column_types() {
        if (!column_types_.has_value()) {
            column_types_ = ankerl::unordered_dense::map<std::string, DataType>();
            column_types_->reserve(stream_descriptor_.field_count());
            for (const auto& field : stream_descriptor_.fields()) {
                column_types_->emplace(field.name(), field.type().data_type());
            }
        }
        return *column_types_;
    }

    void add_field(std::string_view name, DataType data_type) {
        stream_descriptor_.add_scalar_field(data_type, name);
        column_types().emplace(name, data_type);
    }

    auto release() {
        column_types_.reset();
        return std::tuple{std::move(stream_descriptor_), std::move(norm_metadata_), std::move(default_values_)};
    }

    void clear_default_values() { default_values_.clear(); }

    void set_default_value_for_column(const std::string& name, const Value& value) {
        default_values_.emplace(name, value);
    }

    const ankerl::unordered_dense::map<std::string, Value>& default_values() const { return default_values_; }

  private:
    StreamDescriptor stream_descriptor_;
    std::optional<ankerl::unordered_dense::map<std::string, DataType>> column_types_;
    ankerl::unordered_dense::map<std::string, Value> default_values_;
    bool inferred_from_empty_frame_{false};
};

} // namespace arcticdb::entity
