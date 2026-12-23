/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/processing/aggregation_utils.hpp>

namespace arcticdb {

void add_data_type_impl(entity::DataType data_type, std::optional<entity::DataType>& current_data_type) {
    if (current_data_type.has_value()) {
        const auto common_type = promotable_type(make_scalar_type(*current_data_type), make_scalar_type(data_type));
        schema::check<ErrorCode::E_UNSUPPORTED_COLUMN_TYPE>(
                common_type.has_value(),
                "Cannot perform aggregation on column, incompatible types present: {} and {}",
                entity::TypeDescriptor(*current_data_type, 0),
                entity::TypeDescriptor(data_type, 0)
        );
        current_data_type = common_type->data_type();
    } else {
        current_data_type = data_type;
    }
}

Value sum_default_value(const entity::DataType output_type) {
    switch (output_type) {
    case entity::DataType::FLOAT64:
        return Value{0.0, entity::DataType::FLOAT64};
    case entity::DataType::INT64:
        return Value{int64_t{0}, entity::DataType::INT64};
    case entity::DataType::UINT64:
        return Value{uint64_t{0}, entity::DataType::UINT64};
    default:
        internal::raise<ErrorCode::E_ASSERTION_FAILURE>("Unexpected sum default value output type {}", output_type);
    }
}

} // namespace arcticdb
