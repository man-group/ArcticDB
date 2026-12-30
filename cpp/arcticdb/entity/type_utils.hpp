/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once
#include <optional>
#include <type_traits>
#include <fmt/format.h>
#include <arcticdb/entity/types.hpp>

namespace arcticdb {

/// Defines which static casts from int to float are permitted in is_valid_type_promotion_to_target
enum class IntToFloatConversion {
    /// Avoids lossy casting from int to float and tries to make sure that the integer can be represented exactly using
    /// the specified float, (u)int8, (u)int16 can be represented exactly using float 32, (u)int32 can be represented
    /// exactly via float64. Note this still allows casting (u)int64 to float64 even though it's a lossy cast.
    STRICT,
    /// Allow all type casts from int to float regardless of the byte size of the int and float type
    PERMISSIVE
};

/// Two types are trivially compatible if their byte representation is exactly the same i.e. you can memcpy
/// n elements of left type from one buffer to n elements of type right in another buffer and get the same result
[[nodiscard]] bool trivially_compatible_types(const entity::TypeDescriptor& left, const entity::TypeDescriptor& right);

namespace type_utils_detail {

constexpr bool is_valid_int_to_float_conversion(
        const entity::TypeDescriptor& source, const entity::TypeDescriptor& target,
        IntToFloatConversion int_to_to_float_conversion
) {
    if (!std::is_constant_evaluated()) {
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE,
                is_integer_type(source.data_type()) && is_floating_point_type(target.data_type()),
                "Expected source to be int and target to be float got: {} {}",
                source,
                target
        );
    }
    switch (int_to_to_float_conversion) {
    case IntToFloatConversion::STRICT:
        return target.get_size_bits() == entity::SizeBits::S64 || source.get_size_bits() < entity::SizeBits::S32;
    case IntToFloatConversion::PERMISSIVE:
        return true;
    default: {
        internal::raise<ErrorCode::E_ASSERTION_FAILURE>(
                "Unknown int to float conversion type {}",
                static_cast<std::underlying_type_t<IntToFloatConversion>>(int_to_to_float_conversion)
        );
    }
    }
}

} // namespace type_utils_detail

[[nodiscard]] constexpr bool is_valid_type_promotion_to_target(
        const entity::TypeDescriptor& source, const entity::TypeDescriptor& target,
        const IntToFloatConversion int_to_to_float_conversion = IntToFloatConversion::STRICT
) {
    if (source.dimension() != target.dimension()) {
        // Empty of dimension 0 means lack of any given type and can be promoted to anything (even if the dimensions
        // don't match), e.g. empty type can become int or array of ints. Empty type of higher dimension is used to
        // specify an empty array or an empty matrix, thus it cannot become any other type unless the dimensionality
        // matches
        return is_empty_type(source.data_type()) && source.dimension() == entity::Dimension::Dim0;
    }

    if (source == target)
        return true;

    // Empty type is coercible to any type
    if (is_empty_type(source.data_type())) {
        return true;
    }

    // Nothing is coercible to the empty type.
    if (is_empty_type(target.data_type())) {
        return false;
    }

    auto source_type = source.data_type();
    auto target_type = target.data_type();
    auto source_size = slice_bit_size(source_type);
    auto target_size = slice_bit_size(target_type);

    if (is_time_type(source_type)) {
        return is_time_type(target_type);
    } else if (is_unsigned_type(source_type)) {
        if (is_unsigned_type(target_type)) {
            // UINT->UINT
            return target_size >= source_size;
        } else if (is_signed_type(target_type)) {
            // UINT->INT
            return target_size > source_size;
        } else if (is_floating_point_type(target_type)) {
            // UINT->FLOAT
            return type_utils_detail::is_valid_int_to_float_conversion(source, target, int_to_to_float_conversion);
        } else {
            // Non-numeric target type
            return false;
        }
    } else if (is_signed_type(source_type)) {
        if (is_signed_type(target_type)) {
            // INT->INT
            return target_size >= source_size;
        } else if (is_floating_point_type(target_type)) {
            // INT->FLOAT
            return type_utils_detail::is_valid_int_to_float_conversion(source, target, int_to_to_float_conversion);
        } else {
            // INT->UINT never promotable, or non-numeric target type
            return false;
        }
    } else if (is_floating_point_type(source_type)) {
        if (is_floating_point_type(target_type)) {
            // FLOAT->FLOAT
            return target_size >= source_size;
        } else {
            // FLOAT->U/INT never promotable, or non-numeric target type
            return false;
        }
    } else if (is_sequence_type(source_type) && is_sequence_type(target_type)) {
        // Only allow promotion with UTF strings, and only to dynamic (never to fixed width)
        return is_utf_type(source_type) && is_utf_type(target_type) && is_dynamic_string_type(target_type);
    } else {
        // Bool object or non-numeric source type
        return false;
    }
}

[[nodiscard]] std::optional<entity::TypeDescriptor> has_valid_common_type(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right,
        IntToFloatConversion int_to_to_float_conversion = IntToFloatConversion::STRICT
);

[[nodiscard]] std::optional<entity::TypeDescriptor> promotable_type(
        const entity::TypeDescriptor& left, const entity::TypeDescriptor& right
);

std::string get_user_friendly_type_string(const entity::TypeDescriptor& type);

std::string get_user_friendly_type_string(entity::DataType type);

} // namespace arcticdb

template<>
struct fmt::formatter<arcticdb::IntToFloatConversion> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(const arcticdb::IntToFloatConversion conversion, FormatContext& ctx) const {
        switch (conversion) {
        case arcticdb::IntToFloatConversion::PERMISSIVE:
            return fmt::format_to(ctx.out(), "PERMISSIVE");
        case arcticdb::IntToFloatConversion::STRICT:
            return fmt::format_to(ctx.out(), "STRICT");
        default:
            arcticdb::util::raise_rte("Unrecognized int to float conversion type {}", int(conversion));
        }
    }
};