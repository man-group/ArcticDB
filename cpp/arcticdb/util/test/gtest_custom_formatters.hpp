/* Copyright 2023 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <gtest/gtest-printers.h>

#include <iosfwd>
#include <string>
#include <variant>

#include <arcticdb/entity/primitive_types.hpp>

namespace arcticdb {
enum class FailureType : int;
class SegmentInMemory;

using StringId = std::string;
using VariantId = std::variant<NumericId, StringId, UnsignedId>;

namespace entity {
class AtomKeyImpl;
class RefKey;
using VariantKey = std::variant<AtomKeyImpl, RefKey>;
} // namespace entity

namespace pipelines {
struct RowRange;
struct ColRange;
} // namespace pipelines
} // namespace arcticdb

namespace testing::internal {

#define MAKE_GTEST_FMT_DECL(our_type)                                                                                  \
    namespace testing::internal {                                                                                      \
    template<>                                                                                                         \
    class UniversalPrinter<our_type> {                                                                                 \
      public:                                                                                                          \
        static void Print(const our_type& val, ::std::ostream* os);                                                    \
    };                                                                                                                 \
    }

#define MAKE_GTEST_FMT(our_type, fstr)                                                                                 \
    void testing::internal::UniversalPrinter<our_type>::Print(const our_type& val, ::std::ostream* os) {               \
        fmt::print(*os, fstr, val);                                                                                    \
    }

} // namespace testing::internal

MAKE_GTEST_FMT_DECL(arcticdb::entity::RefKey)
MAKE_GTEST_FMT_DECL(arcticdb::entity::AtomKeyImpl)
MAKE_GTEST_FMT_DECL(arcticdb::entity::VariantKey)
MAKE_GTEST_FMT_DECL(arcticdb::VariantId)
MAKE_GTEST_FMT_DECL(arcticdb::SegmentInMemory)
MAKE_GTEST_FMT_DECL(arcticdb::pipelines::RowRange)
MAKE_GTEST_FMT_DECL(arcticdb::pipelines::ColRange)
MAKE_GTEST_FMT_DECL(arcticdb::FailureType)

// FUTURE (C++20): with capabilities, we can write a generic PrintTo that covers all fmt::format-able types that is
// not ambiguous with the built-in
