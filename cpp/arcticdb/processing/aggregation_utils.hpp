/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <optional>

#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/pipeline/value.hpp>

namespace arcticdb {

void add_data_type_impl(entity::DataType data_type, std::optional<entity::DataType>& current_data_type);

[[nodiscard]] Value sum_default_value(entity::DataType output_type);

constexpr bool is_sum_output_type(const entity::DataType dt) {
    return dt == entity::DataType::FLOAT64 || dt == entity::DataType::UINT64 || dt == entity::DataType::INT64;
}

constexpr bool is_sum_input_allowed_for_output(const entity::DataType input, const entity::DataType output) {
    return is_sum_output_type(output) &&
           (is_valid_type_promotion_to_target(entity::make_scalar_type(input), entity::make_scalar_type(output)) ||
            (entity::is_bool_type(input) && output == entity::DataType::UINT64));
}

} // namespace arcticdb
