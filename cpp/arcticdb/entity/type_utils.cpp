/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/entity/types.hpp>

namespace arcticdb {
bool trivially_compatible_types(const entity::TypeDescriptor& left, const entity::TypeDescriptor& right) {
    if (left == right)
        return true;

    // Multidimensional types are pointers
    if (left.dimension() >= entity::Dimension::Dim1 && right.dimension() >= entity::Dimension::Dim1)
        return true;

    // Multidimensional types are pointers the empty type is pointer as well
    if (left.dimension() >= entity::Dimension::Dim1 && is_empty_type(right.data_type()))
        return true;

    // Multidimensional types are pointers the empty type is pointer as well
    if (right.dimension() >= entity::Dimension::Dim1 && is_empty_type(left.data_type()))
        return true;

    if (is_sequence_type(left.data_type()) && is_sequence_type(right.data_type())) {
        // TODO coercion of utf strings is not always safe, should allow safe conversion and reinstate the
        // stronger requirement for trivial conversion below.
        //        if(!is_utf_type(slice_value_type(left.data_type)) &&
        //        !is_utf_type(slice_value_type(right.data_type)))
        //            return true;

        return is_utf_type(slice_value_type(left.data_type())) == is_utf_type(slice_value_type(right.data_type()));
    }

    return false;
}

constexpr static bool is_mixed_float_and_integer(entity::DataType left, entity::DataType right) {
    return (is_integer_type(left) && is_floating_point_type(right)) ||
           (is_floating_point_type(left) && is_integer_type(right));
}

static std::optional<entity::TypeDescriptor> common_type_float_integer(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right
) {
    util::check(
            left.dimension() == right.dimension(),
            "Dimensions should match but were left={} right={}",
            left.dimension(),
            right.dimension()
    );
    auto dimension = left.dimension();
    auto left_type = left.data_type();
    auto right_type = right.data_type();
    auto left_size = slice_bit_size(left_type);
    auto right_size = slice_bit_size(right_type);
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            is_mixed_float_and_integer(left_type, right_type),
            "Expected one int and one float in common_type_floats_integer"
    );

    auto target_size = entity::SizeBits::UNKNOWN_SIZE_BITS;
    auto floating_size = is_floating_point_type(left_type) ? left_size : right_size;
    auto integral_size = is_integer_type(left_type) ? left_size : right_size;
    if (floating_size == entity::SizeBits::S64 || integral_size >= entity::SizeBits::S32) {
        // (u)int64 up to float64 will lose precision, we accept that
        target_size = entity::SizeBits::S64;
    } else {
        // (u)int(8/16) can fit in float32 since float32 has 24 precision bits
        target_size = entity::SizeBits::S32;
    }

    return std::make_optional<entity::TypeDescriptor>(
            combine_data_type(entity::ValueType::FLOAT, target_size), dimension
    );
}

static std::optional<entity::TypeDescriptor> common_type_mixed_sign_ints(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right
) {
    auto dimension = left.dimension();
    auto left_type = left.data_type();
    auto right_type = right.data_type();
    auto left_size = slice_bit_size(left_type);
    auto right_size = slice_bit_size(right_type);
    // To get here we must have one signed and one unsigned type, with the width of the signed type <= the width of the
    // unsigned type
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            is_signed_type(left_type) ^ is_signed_type(right_type),
            "Expected one signed and one unsigned int in has_valid_common_type"
    );
    if (is_signed_type(left_type)) {
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                left_size <= right_size, "Expected left_size <= right_size in has_valid_common_type"
        );
    } else {
        // is_signed_type(right_type)
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                right_size <= left_size, "Expected right_size <= left_size in has_valid_common_type"
        );
    }

    const auto target_size = static_cast<entity::SizeBits>(static_cast<uint8_t>(std::max(left_size, right_size)) + 1);
    if (target_size < entity::SizeBits::COUNT) {
        return std::make_optional<entity::TypeDescriptor>(
                combine_data_type(entity::ValueType::INT, target_size), dimension
        );
    } else {
        return std::nullopt;
    }
}

std::optional<entity::TypeDescriptor> has_valid_common_type(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right,
        IntToFloatConversion int_to_to_float_conversion
) {
    if (is_valid_type_promotion_to_target(left, right, int_to_to_float_conversion)) {
        return right;
    } else if (is_valid_type_promotion_to_target(right, left, int_to_to_float_conversion)) {
        return left;
    }

    if (left.dimension() != right.dimension()) {
        return std::nullopt;
    }

    if (is_integer_type(left.data_type()) && is_integer_type(right.data_type())) {
        // One must be signed and the other unsigned, since if they matched is_valid_type_promotion_to_target would have
        // handled them already
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                is_signed_type(left.data_type()) ^ is_signed_type(right.data_type()),
                "Expected one signed and one unsigned int in has_valid_common_type"
        );
        return common_type_mixed_sign_ints(left, right);
    } else if (is_mixed_float_and_integer(left.data_type(), right.data_type())) {
        return common_type_float_integer(left, right);
    } else {
        return std::nullopt;
    }
}

// has_valid_common_type requires that both types are exactly representable by one type
// This is more permissive, allowing (for example) a uint64_t to be combined with an int* with the result being a double
std::optional<entity::TypeDescriptor> promotable_type(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right
) {
    auto res = has_valid_common_type(left, right);
    if (!res.has_value() && is_valid_type_promotion_to_target(left, make_scalar_type(entity::DataType::FLOAT64)) &&
        is_valid_type_promotion_to_target(right, make_scalar_type(entity::DataType::FLOAT64))) {
        res = make_scalar_type(entity::DataType::FLOAT64);
    }
    return res;
}

std::string get_user_friendly_type_string(const entity::TypeDescriptor& type) {
    return is_sequence_type(type.data_type()) ? fmt::format("TD<type=STRING, dim={}>", type.dimension_)
                                              : fmt::format("{}", type);
}

std::string get_user_friendly_type_string(entity::DataType type) {
    return get_user_friendly_type_string(entity::TypeDescriptor{type, entity::Dimension::Dim0});
}

} // namespace arcticdb