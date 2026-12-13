/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/frame_schema.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>
#include <arcticdb/entity/timeseries_descriptor.hpp>

#include <span>
#include <string_view>

namespace arcticdb {

namespace pipelines {
struct InputFrame;
}

// How a column present in some schemas but missing from others is treated.
//   STRICT - every schema must carry the same non-index columns in the same order (static append/update).
//   DROP   - keep only the columns present in all of them (concat inner join).
//   KEEP   - keep the union of columns (dynamic append/update, concat outer join).
enum class MissingColumnPolicy : uint8_t { STRICT, DROP, KEEP };

// How the type of a column present in more than one schema is reconciled.
//   STATIC          - Static schema: promote empty->concrete and fixed->dynamic string
//   DYNAMIC         - Dynamic schema: promote via (has_valid_common_type)
//   MOST_PERMISSIVE - as DYNAMIC, but promotes to float64 when no exact common type exists
//                     for integral types. E.g. int32 + uint64 -> float64. Used for concat.
//
// MOST_PERMISSIVE applies to data columns only. The required fields - the index levels and a Series' value
// column - fall back to DYNAMIC, because float64 cannot represent every 64-bit integer exactly, and an index
// column is compared for equality when sorting and searching, so a lossy promotion there would silently
// corrupt lookups rather than merely lose precision on read.
enum class TypePromotionPolicy : uint8_t { STATIC, DYNAMIC, MOST_PERMISSIVE };

// How a mismatch in the names of the required (index / Series) fields is treated.
//   RAISE                - the required field names must match (append/update).
//   RECONCILE_TO_UNNAMED - reconcile mismatched names to unnamed (concat).
enum class RequiredNameMismatchPolicy : uint8_t { RAISE, RECONCILE_TO_UNNAMED };

// How a mismatch in the timezone of a single-level DatetimeIndex is treated. Multi-index levels always raise or clear.
//   RAISE_OR_CLEAR - raise under static schema, otherwise reconcile to timezone naive.
//   KEEP_FIRST     - keep the timezone of the first schema, as before 7.0.0.
// KEEP_FIRST was added as a temporary fix, so that reading staged tick streaming data whose compacted version has a
// UTC index and whose staged segments have a naive one keeps working as it did before 7.0.0.
enum class IndexTimezoneMismatchPolicy : uint8_t { RAISE_OR_CLEAR, KEEP_FIRST };

enum NormalizationOperation : uint8_t {
    APPEND,
    UPDATE,
    MERGE_UPDATE,
    INCOMPLETE,
    CONCAT,
};

// The operation named as the user would recognise it, so that a failed append does not report itself as a failed join.
constexpr std::string_view operation_name(NormalizationOperation operation) {
    switch (operation) {
    case APPEND:
        return "append";
    case UPDATE:
        return "update";
    case MERGE_UPDATE:
        return "merge_update";
    case INCOMPLETE:
        return "combine staged data";
    case CONCAT:
        return "concat";
    }
    return "combine";
}

struct SchemaCombineOptions {
    MissingColumnPolicy missing_column;
    TypePromotionPolicy type_promotion;
    RequiredNameMismatchPolicy name_mismatch;
    // operation and stream_id only used for precise error messages
    NormalizationOperation operation;
    std::optional<StreamId> stream_id{};
    IndexTimezoneMismatchPolicy index_timezone_mismatch{IndexTimezoneMismatchPolicy::RAISE_OR_CLEAR};

    [[nodiscard]] std::string name() const;
};

// The options for combining schemas that all belong to one symbol: appending to it, updating it, or finalizing data
// staged against it. Concatenation across symbols uses concat_options instead.
SchemaCombineOptions within_symbol_combine_options(
        bool dynamic_schema, NormalizationOperation operation, std::optional<StreamId> stream_id = std::nullopt,
        IndexTimezoneMismatchPolicy index_timezone_mismatch = IndexTimezoneMismatchPolicy::RAISE_OR_CLEAR
);

// Only the symbol-less forms the tests need; every production caller knows its symbol and passes it.
SchemaCombineOptions append_options(bool dynamic_schema);

SchemaCombineOptions update_options(bool dynamic_schema);

// Multi-symbol join utilities
enum class JoinType : uint8_t { OUTER, INNER };

SchemaCombineOptions concat_options(JoinType join_type);

// Combine schemas into one. Resolves differences according to SchemaCombineOptions. The first schema is the
// base: its column order leads the output, and for append/update it is the existing symbol's schema.
entity::FrameSchema combine_schema(std::span<const entity::FrameSchema> schemas, const SchemaCombineOptions& options);

// Rename an incoming Arrow schema's multi-index levels to their stored names in an existing pandas schema. For example,
// an incoming level 1 field "col" is renamed to "__idx__col" when that is the existing field's name. Only the incoming
// schema is mutable, so this supports the pandas-existing, Arrow-incoming order used by append, update and
// merge-update.
void align_multi_index_names(
        const entity::FrameSchema& existing, entity::StreamDescriptor& incoming,
        proto::descriptors::NormalizationMetadata& incoming_norm
);

SortedValue deduce_sorted(SortedValue existing_frame, SortedValue input_frame);

// Extracting a schema out of an existing tsd or an input frame.
entity::FrameSchema schema_from_tsd(const TimeseriesDescriptor& tsd);
entity::FrameSchema schema_from_input_frame(const pipelines::InputFrame& frame);

// Assemble the timeseries descriptor for an index key from a combined schema plus the row count
TimeseriesDescriptor tsd_from_schema(entity::FrameSchema&& schema, size_t total_rows, pipelines::InputFrame& frame);

} // namespace arcticdb
