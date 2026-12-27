/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <string>
#include <unordered_set>
#include <variant>

namespace arcticdb {

enum class ProcessingStructure {
    ROW_SLICE,
    TIME_BUCKETED,
    HASH_BUCKETED,
    ALL,
    MULTI_SYMBOL,
    ONE_COL_SLICE_MULTIPLE_ROW_SLICES
};

struct KeepCurrentIndex {};
struct KeepCurrentTopLevelIndex {};
using NewIndex = std::string;

// Contains constant data about the clause identifiable at construction time
struct ClauseInfo {
    // The arrangement of segments this clause needs in order for processing to be done correctly
    ProcessingStructure input_structure_{ProcessingStructure::ROW_SLICE};
    // The arrangement of segment this clause produces
    ProcessingStructure output_structure_{ProcessingStructure::ROW_SLICE};
    // Whether it makes sense to combine this clause with specifying which columns to view in a call to read or similar
    bool can_combine_with_column_selection_{true};
    // The names of the columns that are needed for this clause to make sense
    // Could either be on disk, or columns created by earlier clauses in the processing pipeline
    // Empty if this clause does not have specific input columns (e.g. it operates on all columns)
    std::unordered_set<std::string> input_columns_;
    // KeepCurrentIndex if this clause does not modify the index in any way
    // KeepCurrentTopLevelIndex if this clause requires multi-index levels>0 to be dropped, but otherwise does not
    // modify it NewIndex if this clause has changed the index to a new (supplied) name
    std::variant<KeepCurrentIndex, KeepCurrentTopLevelIndex, NewIndex> index_{KeepCurrentIndex()};
    // Whether this clause operates on one or multiple symbols
    bool multi_symbol_{false};
};

} // namespace arcticdb
