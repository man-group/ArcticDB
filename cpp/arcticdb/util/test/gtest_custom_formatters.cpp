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
#include <fmt/ostream.h>

#include <type_traits>

namespace arcticdb::gtest_formatters_detail {

static_assert(std::is_same_v<entity::VariantKey, std::variant<entity::AtomKeyImpl, entity::RefKey>>);
static_assert(std::is_same_v<VariantId, std::variant<int64_t, std::string, uint64_t>>);

void print_ref_key(const entity::RefKey& val, ::std::ostream* os) { fmt::print(*os, "{}", val); }

void print_atom_key(const entity::AtomKeyImpl& val, ::std::ostream* os) { fmt::print(*os, "{}", val); }

void print_variant_key(const std::variant<entity::AtomKeyImpl, entity::RefKey>& val, ::std::ostream* os) {
    fmt::print(*os, "VariantKey({})", val);
}

void print_variant_id(const std::variant<int64_t, std::string, uint64_t>& val, ::std::ostream* os) {
    fmt::print(*os, "VariantId({})", val);
}

void print_segment_in_memory(const SegmentInMemory& val, ::std::ostream* os) { fmt::print(*os, "{}", val); }

void print_row_range(const pipelines::RowRange& val, ::std::ostream* os) { fmt::print(*os, "{}", val); }

void print_col_range(const pipelines::ColRange& val, ::std::ostream* os) { fmt::print(*os, "{}", val); }

} // namespace arcticdb::gtest_formatters_detail
