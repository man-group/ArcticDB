/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/util/test/gtest_custom_formatters.hpp>

#include <arcticdb/column_store/memory_segment_pretty_print.hpp>
#include <arcticdb/entity/ref_key.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/storage/failure_simulation.hpp>
#include <fmt/ostream.h>

#include <cstdint>
#include <string>
#include <type_traits>
#include <variant>

static_assert(std::is_same_v<
              arcticdb::entity::VariantKey, std::variant<arcticdb::entity::AtomKeyImpl, arcticdb::entity::RefKey>>);
static_assert(std::is_same_v<arcticdb::VariantId, std::variant<std::int64_t, std::string, std::uint64_t>>);

#define ARCTICDB_DEF_UNIVERSAL_PRINTER(type, fstr)                                                                     \
    void testing::internal::UniversalPrinter<type>::Print(const type& val, std::ostream* os) {                         \
        fmt::print(*os, fstr, val);                                                                                    \
    }

ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::entity::RefKey, "{}")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::entity::AtomKeyImpl, "{}")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::entity::VariantKey, "VariantKey({})")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::VariantId, "VariantId({})")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::SegmentInMemory, "{}")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::pipelines::RowRange, "{}")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::pipelines::ColRange, "{}")
ARCTICDB_DEF_UNIVERSAL_PRINTER(arcticdb::FailureType, "{}")

#undef ARCTICDB_DEF_UNIVERSAL_PRINTER
