/* Copyright 2023 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once
// Classic include guard required alongside #pragma once: CI runs clang-tidy directly on this header
// while -include util/test/gtest_custom_formatters.hpp loads it a second time.
#ifndef ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP
#define ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP

#include <gtest/gtest-printers.h>

#include <cstdint>
#include <iosfwd>
#include <string>
#include <variant>

namespace arcticdb {

enum class FailureType : int;
class SegmentInMemory;

namespace entity {
class AtomKeyImpl;
class RefKey;
} // namespace entity

namespace pipelines {
struct ColRange;
struct RowRange;
} // namespace pipelines

} // namespace arcticdb

namespace testing::internal {

#define ARCTICDB_DECL_UNIVERSAL_PRINTER(...)                                                                           \
    template<>                                                                                                         \
    class UniversalPrinter<__VA_ARGS__> {                                                                              \
      public:                                                                                                          \
        static void Print(const __VA_ARGS__& val, ::std::ostream* os);                                                 \
    }

ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::entity::RefKey);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::entity::AtomKeyImpl);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::std::variant<::arcticdb::entity::AtomKeyImpl, ::arcticdb::entity::RefKey>);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::std::variant<::std::int64_t, ::std::string, ::std::uint64_t>);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::SegmentInMemory);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::pipelines::RowRange);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::pipelines::ColRange);
ARCTICDB_DECL_UNIVERSAL_PRINTER(::arcticdb::FailureType);

#undef ARCTICDB_DECL_UNIVERSAL_PRINTER

} // namespace testing::internal

#endif // ARCTICDB_UTIL_TEST_GTEST_CUSTOM_FORMATTERS_HPP
