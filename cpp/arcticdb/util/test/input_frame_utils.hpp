/* Copyright 2023 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/util/collection_utils.hpp>
namespace arcticdb::pipelines {

template<std::ranges::contiguous_range T>
NativeTensor one_dimensional_tensor(const T& data, const DataType data_type) {
    using ValueType = std::decay_t<std::ranges::range_value_t<T>>;
    constexpr static size_t element_size = sizeof(ValueType);
    constexpr shape_t shapes = 1;
    const int64_t byte_size = data.size() * element_size;
    return NativeTensor{byte_size, 1, nullptr, &shapes, data_type, element_size, std::ranges::data(data), 1};
}

template<typename T>
concept RvalueOrConstRef = !std::is_lvalue_reference_v<T> || std::is_const_v<std::remove_reference_t<T>>;

template<typename R>
auto materialize_column(R&& range) {
    using Value = std::ranges::range_value_t<R>;
    using Stored = std::conditional_t<std::same_as<Value, bool>, uint8_t, Value>;
    if constexpr (std::is_lvalue_reference_v<R>) {
        return std::vector<Stored>(std::begin(range), std::end(range));
    } else if constexpr (std::same_as<std::remove_cvref_t<R>, std::vector<Stored>>) {
        return std::vector<Stored>(std::forward<R>(range));
    } else {
        return std::vector<Stored>(
                std::make_move_iterator(std::begin(range)), std::make_move_iterator(std::end(range))
        );
    }
}

/// Generate InputFrame from given descriptor and input data
/// @returns pair of the InputFrame and tuple of std::vector elements. Each element of the tuple is the owner of the
///     corresponding column in the InputFrame.
/// @note The InputFrame class does not own the data by design. The second element in the return value must be kept
///     alive as long as the InputFrame is used.
template<ValidIndex Index, RvalueOrConstRef... T>
requires(
        (Index::field_count() == 0 || Index::field_count() == 1) && (std::ranges::sized_range<T> && ...) &&
        // strings are not supported yet; to support them, we need to initialise python strings
        (!std::convertible_to<std::ranges::range_value_t<T>, std::string_view> && ...)
)
auto input_frame_from_tensors(const StreamDescriptor& desc, T&&... input) {
    constexpr static size_t data_columns = sizeof...(T) - Index::field_count();
    std::tuple materialized_input{materialize_column(std::forward<T>(input))...};
    [&]<size_t... Is>(std::index_sequence<Is...>) {
        const size_t first_row_count = std::get<0>(materialized_input).size();
        util::check(
                ((std::ranges::size(std::get<Is>(materialized_input)) == first_row_count) && ...),
                "All input data must have the same number of rows"
        );
        util::check(
                ((desc.field(Is).type().visit_tag([&](auto tag) {
                     using RawType = std::decay_t<decltype(tag)>::DataTypeTag::raw_type;
                     return sizeof(RawType);
                 }) == sizeof(std::ranges::range_value_t<std::tuple_element_t<Is, decltype(materialized_input)>>)) &&
                 ...),
                "Input data raw type sizes do not match descriptor field raw type sizes"
        );
    }(std::make_index_sequence<sizeof...(T)>{});
    auto tensors = util::reserve_vector<NativeTensor>(sizeof...(T));
    if constexpr (Index::field_count() == 1) {
        tensors.push_back(one_dimensional_tensor(std::get<0>(materialized_input), desc.field(0).type().data_type()));
    }
    [&]<size_t... Is>(std::index_sequence<Is...>) {
        (tensors.push_back(one_dimensional_tensor(
                 std::get<Is + Index::field_count()>(materialized_input),
                 desc.field(Is + Index::field_count()).type().data_type()
         )),
         ...);
    }(std::make_index_sequence<data_columns>{});
    const size_t num_rows = std::ranges::size(std::get<0>(materialized_input));
    auto desc_copy = desc;
    if constexpr (Index::field_count() == 1) {
        InputFrame result_frame(std::move(desc_copy), std::move(tensors), Index{desc.field(0).name()});
        result_frame.num_rows = num_rows;
        result_frame.set_index_range();
        return std::pair{std::move(result_frame), std::move(materialized_input)};
    } else {
        InputFrame result_frame(std::move(desc_copy), std::move(tensors), Index{});
        result_frame.num_rows = num_rows;
        result_frame.set_index_range();
        return std::pair{std::move(result_frame), std::move(materialized_input)};
    }
}
} // namespace arcticdb::pipelines
