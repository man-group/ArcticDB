/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/read_query.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/util/collection_utils.hpp>

namespace arcticdb::pipelines {

ReadQuery::ReadQuery(std::vector<std::shared_ptr<Clause>>&& clauses) : clauses_(plan_query(std::move(clauses))) {}

ReadQuery ReadQuery::clone() const {
    ReadQuery res;
    res.columns = columns;
    res.row_range = row_range;
    res.index_range = index_range;
    res.needs_post_processing = needs_post_processing;
    // Deep copy clauses as processing pipeline modifies them (e.g. attaching ComponentManager)
    res.clauses_ = util::reserve_vector<std::shared_ptr<Clause>>(clauses_.size());
    std::ranges::transform(clauses_, std::back_inserter(res.clauses_), [](const std::shared_ptr<Clause>& clause) {
        return std::make_shared<Clause>(*clause);
    });
    return res;
}

void ReadQuery::add_clauses(std::vector<std::shared_ptr<Clause>>&& clauses) {
    clauses_ = plan_query(std::move(clauses));
}

void ReadQuery::set_row_range(std::optional<int64_t> start, std::optional<int64_t> end) {
    util::check(!index_range.has_value(), "Cannot set row_range and date_range");
    row_range = SignedRowRange(start, end);
}

void ReadQuery::set_index_range(const IndexRange& _index_range) {
    util::check(std::holds_alternative<std::monostate>(row_range), "Cannot set row_range and date_range");
    index_range = _index_range;
}

void ReadQuery::convert_to_unsigned_row_range(int64_t total_rows) {
    if (const auto* signed_row_range = std::get_if<SignedRowRange>(&row_range)) {
        int64_t supplied_start = signed_row_range->start_.value_or(0);
        size_t start = supplied_start >= 0 ? std::min(supplied_start, total_rows)
                                           : std::max(total_rows + supplied_start, static_cast<int64_t>(0));
        int64_t supplied_end = signed_row_range->end_.value_or(total_rows);
        size_t end = supplied_end >= 0 ? std::min(supplied_end, total_rows)
                                       : std::max(total_rows + supplied_end, static_cast<int64_t>(0));
        row_range = RowRange(start, end);
    }
}

bool ReadQuery::has_row_filtering() const {
    return index_range.has_value() || !std::holds_alternative<std::monostate>(row_range);
}

std::variant<std::monostate, RowRange, IndexRange> ReadQuery::post_processing_filter() const {
    if (index_range.has_value()) {
        util::check(
                std::holds_alternative<std::monostate>(row_range),
                "ReadQuery::post_processing_filter() expects only one of row range or date range to be set"
        );
        return *index_range;
    } else if (std::holds_alternative<RowRange>(row_range)) {
        return std::get<RowRange>(row_range);
    } else {
        util::check(
                !std::holds_alternative<SignedRowRange>(row_range),
                "ReadQuery::post_processing_filter() expected row ranges to be unsigned"
        );
        return std::monostate();
    }
}

} // namespace arcticdb::pipelines
