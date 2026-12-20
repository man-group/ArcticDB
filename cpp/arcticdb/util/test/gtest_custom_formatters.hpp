/* Copyright 2023 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once
#ifndef ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP
#define ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP

#include <concepts>
#include <cstdint>
#include <iosfwd>
#include <string>
#include <variant>

namespace arcticdb {

class SegmentInMemory;

namespace entity {
class AtomKeyImpl;
class RefKey;
} // namespace entity

namespace pipelines {
struct ColRange;
struct RowRange;
} // namespace pipelines

namespace gtest_formatters_detail {
void print_ref_key(const entity::RefKey& val, ::std::ostream* os);
void print_atom_key(const entity::AtomKeyImpl& val, ::std::ostream* os);
void print_variant_key(const std::variant<entity::AtomKeyImpl, entity::RefKey>& val, ::std::ostream* os);
void print_variant_id(const std::variant<std::int64_t, std::string, std::uint64_t>& val, ::std::ostream* os);
void print_segment_in_memory(const SegmentInMemory& val, ::std::ostream* os);
void print_row_range(const pipelines::RowRange& val, ::std::ostream* os);
void print_col_range(const pipelines::ColRange& val, ::std::ostream* os);
} // namespace gtest_formatters_detail

template<typename T>
requires std::same_as<T, SegmentInMemory>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_segment_in_memory(val, os);
}

namespace entity {
template<typename T>
requires std::same_as<T, RefKey>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_ref_key(val, os);
}

template<typename T>
requires std::same_as<T, AtomKeyImpl>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_atom_key(val, os);
}

template<typename T>
requires std::same_as<T, std::variant<AtomKeyImpl, RefKey>>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_variant_key(val, os);
}
} // namespace entity

namespace pipelines {
template<typename T>
requires std::same_as<T, RowRange>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_row_range(val, os);
}

template<typename T>
requires std::same_as<T, ColRange>
inline void PrintTo(const T& val, ::std::ostream* os) {
    gtest_formatters_detail::print_col_range(val, os);
}
} // namespace pipelines

} // namespace arcticdb

namespace testing::internal {

template<typename T>
requires std::same_as<T, std::variant<std::int64_t, std::string, std::uint64_t>>
inline void PrintTo(const T& val, ::std::ostream* os) {
    ::arcticdb::gtest_formatters_detail::print_variant_id(val, os);
}

} // namespace testing::internal

// Callers using MAKE_GTEST_FMT directly must include <fmt/ostream.h>.
#define MAKE_GTEST_FMT(our_type, fstr)                                                                                 \
    namespace testing::internal {                                                                                      \
    inline void PrintTo(const our_type& val, ::std::ostream* os) { fmt::print(*os, fstr, val); }                       \
    }

// FUTURE (C++20): with capabilities, we can write a generic PrintTo that covers all fmt::format-able types that is
// not ambiguous with the built-in

#endif // ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP
