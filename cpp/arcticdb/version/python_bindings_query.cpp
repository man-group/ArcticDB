/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/python_bindings.hpp>

#include <pybind11/numpy.h>
#include <pybind11/operators.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <arcticdb/pipeline/column_stats.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/value_set.hpp>
#include <arcticdb/processing/expression_context.hpp>
#include <arcticdb/processing/expression_node.hpp>
#include <arcticdb/processing/operation_types.hpp>
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/version/version_store_api.hpp>

namespace arcticdb::version_store {

static consteval timestamp one_day_in_nanoseconds() { return timestamp(24) * 60 * 60 * 1'000'000'000; }

template<typename T>
requires std::integral<T>
[[nodiscard]] static T python_mod(T a, T b) {
    return (a % b + b) % b;
}

/// @param ts in nanoseconds
[[nodiscard]] static timestamp start_of_day_nanoseconds(timestamp ts) {
    return ts - python_mod(ts, one_day_in_nanoseconds());
}

/// @param ts in nanoseconds
[[nodiscard]] static timestamp end_of_day_nanoseconds(timestamp ts) {
    const timestamp start_of_day = start_of_day_nanoseconds(ts);
    const bool is_midnnight = start_of_day == ts;
    if (is_midnnight) {
        return ts;
    }
    return start_of_day + one_day_in_nanoseconds();
}

[[nodiscard]] static std::pair<timestamp, timestamp> compute_first_last_dates(
        timestamp start, timestamp end, const timestamp rule, const ResampleBoundary closed_boundary_arg,
        const timestamp offset, const ResampleOrigin& origin
) {
    // Origin value formula from Pandas:
    // https://github.com/pandas-dev/pandas/blob/68d9dcab5b543adb3bfe5b83563c61a9b8afae77/pandas/core/resample.py#L2564
    auto [origin_ns, origin_adjusted_start] = util::variant_match(
            origin,
            [start](timestamp o) -> std::pair<timestamp, timestamp> { return {o, start}; },
            [&](const std::string& o) -> std::pair<timestamp, timestamp> {
                if (o == "epoch") {
                    return {0, start};
                } else if (o == "start") {
                    return {start, start};
                } else if (o == "start_day") {
                    return {start_of_day_nanoseconds(start), start};
                } else if (o == "end_day" || o == "end") {
                    const timestamp origin_last = o == "end" ? end : end_of_day_nanoseconds(end);
                    const timestamp bucket_count =
                            (origin_last - start) / rule + (closed_boundary_arg == ResampleBoundary::LEFT);
                    const timestamp origin_ns = origin_last - bucket_count * rule;
                    return {origin_ns, origin_ns};
                } else {
                    user_input::raise<ErrorCode::E_INVALID_USER_ARGUMENT>(
                            R"(Invalid origin value {}. Supported values are: "start", "start_day", "end", "end_day", "epoch" or timestamp in nanoseconds)",
                            o
                    );
                }
            }
    );
    origin_ns += offset;

    const timestamp ns_to_prev_offset_start = python_mod(origin_adjusted_start - origin_ns, rule);
    const timestamp ns_to_prev_offset_end = python_mod(end - origin_ns, rule);

    if (closed_boundary_arg == ResampleBoundary::RIGHT) {
        return {ns_to_prev_offset_start > 0 ? origin_adjusted_start - ns_to_prev_offset_start
                                            : origin_adjusted_start - rule,
                ns_to_prev_offset_end > 0 ? end + (rule - ns_to_prev_offset_end) : end};
    } else {
        return {ns_to_prev_offset_start > 0 ? origin_adjusted_start - ns_to_prev_offset_start : origin_adjusted_start,
                ns_to_prev_offset_end > 0 ? end + (rule - ns_to_prev_offset_end) : end + rule};
    }
}

static std::vector<timestamp> generate_buckets(
        timestamp start, timestamp end, std::string_view rule, ResampleBoundary closed_boundary_arg, timestamp offset,
        const ResampleOrigin& origin
) {
    // e.g. Can happen if date range specified does not overlap with the time range covered by the symbol
    if (end < start) {
        return {};
    }
    const timestamp rule_ns = [](std::string_view rule) {
        py::gil_scoped_acquire acquire_gil;
        return python_util::pd_to_offset(rule);
    }(rule);
    const auto [start_with_offset, end_with_offset] =
            compute_first_last_dates(start, end, rule_ns, closed_boundary_arg, offset, origin);
    const auto bucket_boundary_count = (end_with_offset - start_with_offset) / rule_ns + 1;
    std::vector<timestamp> res;
    res.reserve(bucket_boundary_count);
    for (auto boundary = start_with_offset; boundary <= end_with_offset; boundary += rule_ns) {
        res.push_back(boundary);
    }
    return res;
}

template<ResampleBoundary closed_boundary>
static void declare_resample_clause(py::module& version) {
    const char* class_name =
            closed_boundary == ResampleBoundary::LEFT ? "ResampleClauseLeftClosed" : "ResampleClauseRightClosed";
    py::class_<ResampleClause<closed_boundary>, std::shared_ptr<ResampleClause<closed_boundary>>>(version, class_name)
            .def(py::init([](std::string rule, ResampleBoundary label_boundary, timestamp offset, ResampleOrigin origin
                          ) {
                return ResampleClause<closed_boundary>(
                        std::move(rule), label_boundary, generate_buckets, offset, std::move(origin)
                );
            }))
            .def_property_readonly("rule", &ResampleClause<closed_boundary>::rule)
            .def("set_aggregations",
                 [](ResampleClause<closed_boundary>& self,
                    std::unordered_map<std::string, std::variant<std::string, std::pair<std::string, std::string>>>
                            aggregations) {
                     self.set_aggregations(python_util::named_aggregators_from_dict(std::move(aggregations)));
                 })
            .def("__str__", &ResampleClause<closed_boundary>::to_string);
}

void register_query_bindings(py::module& version) {
    py::class_<pipelines::FrameSlice, std::shared_ptr<pipelines::FrameSlice>>(version, "FrameSlice")
            .def_property_readonly("col_range", &pipelines::FrameSlice::columns)
            .def_property_readonly("row_range", &pipelines::FrameSlice::rows);

    py::class_<pipelines::RowRange, std::shared_ptr<pipelines::RowRange>>(version, "RowRange")
            .def(py::init([](std::size_t start, std::size_t end) { return RowRange(start, end); }))
            .def_property_readonly("start", &pipelines::RowRange::start)
            .def_property_readonly("end", &pipelines::RowRange::end)
            .def_property_readonly("diff", &pipelines::RowRange::diff);

    py::class_<pipelines::ColRange, std::shared_ptr<pipelines::ColRange>>(version, "ColRange")
            .def_property_readonly("start", &pipelines::ColRange::start)
            .def_property_readonly("end", &pipelines::ColRange::end)
            .def_property_readonly("diff", &pipelines::ColRange::diff);

    py::class_<IndexRange>(version, "IndexRange")
            .def(py::init([](timestamp start, timestamp end) { return IndexRange(start, end); }))
            .def_property_readonly("start_ts", [](const IndexRange& self) { return std::get<timestamp>(self.start_); })
            .def_property_readonly("end_ts", [](const IndexRange& self) { return std::get<timestamp>(self.end_); });

    py::class_<FilterClause, std::shared_ptr<FilterClause>>(version, "FilterClause")
            .def(py::init<std::unordered_set<std::string>, ExpressionContext, std::optional<PipelineOptimisation>>())
            .def("__str__", &FilterClause::to_string)
            .def("set_pipeline_optimisation", &FilterClause::set_pipeline_optimisation);

    py::class_<ProjectClause, std::shared_ptr<ProjectClause>>(version, "ProjectClause")
            .def(py::init<std::unordered_set<std::string>, std::string, ExpressionContext>())
            .def("__str__", &ProjectClause::to_string);

    py::class_<GroupByClause, std::shared_ptr<GroupByClause>>(version, "GroupByClause")
            .def(py::init<std::string>())
            .def_property_readonly("grouping_column", [](const GroupByClause& self) { return self.grouping_column_; })
            .def("__str__", &GroupByClause::to_string);

    py::class_<AggregationClause, std::shared_ptr<AggregationClause>>(version, "AggregationClause")
            .def(py::init(
                    [](const std::string& grouping_colum,
                       std::unordered_map<std::string, std::variant<std::string, std::pair<std::string, std::string>>>
                               aggregations) {
                        return AggregationClause(
                                grouping_colum, python_util::named_aggregators_from_dict(std::move(aggregations))
                        );
                    }
            ))
            .def("__str__", &AggregationClause::to_string);

    declare_resample_clause<ResampleBoundary::LEFT>(version);
    declare_resample_clause<ResampleBoundary::RIGHT>(version);

    py::enum_<ResampleBoundary>(version, "ResampleBoundary")
            .value("LEFT", ResampleBoundary::LEFT)
            .value("RIGHT", ResampleBoundary::RIGHT);

    py::enum_<RowRangeClause::RowRangeType>(version, "RowRangeType")
            .value("HEAD", RowRangeClause::RowRangeType::HEAD)
            .value("TAIL", RowRangeClause::RowRangeType::TAIL)
            .value("RANGE", RowRangeClause::RowRangeType::RANGE);

    py::enum_<JoinType>(version, "JoinType").value("OUTER", JoinType::OUTER).value("INNER", JoinType::INNER);

    py::class_<RowRangeClause, std::shared_ptr<RowRangeClause>>(version, "RowRangeClause")
            .def(py::init<RowRangeClause::RowRangeType, int64_t>())
            .def(py::init<std::optional<int64_t>, std::optional<int64_t>>())
            .def("__str__", &RowRangeClause::to_string);

    py::class_<DateRangeClause, std::shared_ptr<DateRangeClause>>(version, "DateRangeClause")
            .def(py::init<timestamp, timestamp>())
            .def_property_readonly("start", &DateRangeClause::start)
            .def_property_readonly("end", &DateRangeClause::end)
            .def("__str__", &DateRangeClause::to_string);

    py::class_<ConcatClause, std::shared_ptr<ConcatClause>>(version, "ConcatClause")
            .def(py::init<JoinType>())
            .def("__str__", &ConcatClause::to_string);

    py::class_<ReadQuery, std::shared_ptr<ReadQuery>>(version, "PythonVersionStoreReadQuery")
            .def(py::init())
            .def_readwrite("columns", &ReadQuery::columns)
            .def("set_row_range", &ReadQuery::set_row_range)
            .def("set_index_range", &ReadQuery::set_index_range)
            .def("post_processing_filter", &ReadQuery::post_processing_filter)
            .def_readonly("needs_post_processing", &ReadQuery::needs_post_processing)
            // Unsurprisingly, pybind11 doesn't understand folly::poly, so use vector of variants here
            .def("add_clauses", [](ReadQuery& self, std::vector<ClauseVariant> clauses, bool streaming) {
                std::vector<std::shared_ptr<Clause>> _clauses;
                self.needs_post_processing = false;
                for (auto&& clause : clauses) {
                    util::variant_match(clause, [&](auto&& clause) {
                        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                                !clause->clause_info().multi_symbol_,
                                "Multi-symbol clause cannot be used on a single symbol"
                        );
                        if (streaming) {
                            user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                                    util::any_of<
                                            std::remove_cvref_t<decltype(clause)>,
                                            std::shared_ptr<FilterClause>,
                                            std::shared_ptr<ProjectClause>,
                                            std::shared_ptr<RowRangeClause>,
                                            std::shared_ptr<DateRangeClause>>,
                                    "read_streaming only supports filter and projection processing operations"
                            );
                        }
                        _clauses.emplace_back(std::make_shared<Clause>(*clause));
                    });
                }
                self.add_clauses(std::move(_clauses));
            });

    py::enum_<OperationType>(version, "OperationType")
            .value("ABS", OperationType::ABS)
            .value("NEG", OperationType::NEG)
            .value("ISNULL", OperationType::ISNULL)
            .value("NOTNULL", OperationType::NOTNULL)
            .value("IDENTITY", OperationType::IDENTITY)
            .value("NOT", OperationType::NOT)
            .value("ADD", OperationType::ADD)
            .value("SUB", OperationType::SUB)
            .value("MUL", OperationType::MUL)
            .value("DIV", OperationType::DIV)
            .value("POW", OperationType::POW)
            .value("EQ", OperationType::EQ)
            .value("NE", OperationType::NE)
            .value("LT", OperationType::LT)
            .value("LE", OperationType::LE)
            .value("GT", OperationType::GT)
            .value("GE", OperationType::GE)
            .value("ISIN", OperationType::ISIN)
            .value("ISNOTIN", OperationType::ISNOTIN)
            .value("REGEX_MATCH", OperationType::REGEX_MATCH)
            .value("AND", OperationType::AND)
            .value("OR", OperationType::OR)
            .value("XOR", OperationType::XOR)
            .value("TERNARY", OperationType::TERNARY);

    py::enum_<SortedValue>(version, "SortedValue")
            .value("UNKNOWN", SortedValue::UNKNOWN)
            .value("UNSORTED", SortedValue::UNSORTED)
            .value("ASCENDING", SortedValue::ASCENDING)
            .value("DESCENDING", SortedValue::DESCENDING);

    py::class_<ColumnStats>(version, "ColumnStats").def("to_map", &ColumnStats::to_map);

    py::class_<ColumnName>(version, "ColumnName").def(py::init([](const std::string& name) {
        return ColumnName(name);
    }));

    py::class_<ExpressionNode, std::shared_ptr<ExpressionNode>>(version, "ExpressionNode")
            .def(py::init([](std::shared_ptr<ExpressionNode> condition,
                             std::shared_ptr<ExpressionNode>
                                     left,
                             std::shared_ptr<ExpressionNode>
                                     right,
                             OperationType operation_type) {
                return std::make_shared<ExpressionNode>(
                        std::move(condition), std::move(left), std::move(right), operation_type
                );
            }))
            .def(py::init([](std::shared_ptr<ExpressionNode> left,
                             std::shared_ptr<ExpressionNode>
                                     right,
                             OperationType operation_type) {
                return std::make_shared<ExpressionNode>(std::move(left), std::move(right), operation_type);
            }))
            .def(py::init([](std::shared_ptr<ExpressionNode> left, OperationType operation_type) {
                return std::make_shared<ExpressionNode>(std::move(left), operation_type);
            }))
            .def(py::init([](ExpressionNode::Leaf leaf) { return std::make_shared<ExpressionNode>(std::move(leaf)); }));

    py::enum_<PipelineOptimisation>(version, "PipelineOptimisation")
            .value("SPEED", PipelineOptimisation::SPEED)
            .value("MEMORY", PipelineOptimisation::MEMORY);

    py::enum_<Slicing>(version, "Slicing")
            .value("NoSlicing", Slicing::NoSlicing)
            .value("RowSlicing", Slicing::RowSlicing);

    py::class_<ExpressionContext, std::shared_ptr<ExpressionContext>>(version, "ExpressionContext")
            .def(py::init())
            .def_readwrite("root", &ExpressionContext::root_);

    py::class_<UpdateQuery>(version, "PythonVersionStoreUpdateQuery")
            .def(py::init())
            .def_readwrite("row_filter", &UpdateQuery::row_filter);

    py::class_<KeySizesInfo>(version, "KeySizesInfo")
            .def(py::init())
            .def_readonly("count", &KeySizesInfo::count)
            .def_readonly("compressed_size", &KeySizesInfo::compressed_size)
            .doc() = "Count of keys and their compressed and uncompressed sizes in bytes.";

    py::enum_<OnScanFailure>(version, "OnScanFailure", R"pbdoc(
        What a size scan does with a key type it cannot list.
    )pbdoc")
            .value("RAISE", OnScanFailure::Raise, R"pbdoc(
            Raise, so that a caller totalling a library never silently under-reports.
    )pbdoc")
            .value("SKIP", OnScanFailure::Skip, R"pbdoc(
            Log a warning naming the key type and leave it out of the result, so that one key type that cannot be
            listed does not cost the whole scan. An omitted key type is indistinguishable from an empty one.
    )pbdoc");

    py::class_<storage::ObjectSizes>(version, "ObjectSizes")
            .def_readonly("key_type", &storage::ObjectSizes::key_type_)
            .def_property_readonly("count", [](storage::ObjectSizes& self) { return self.count_.load(); })
            .def_property_readonly(
                    "compressed_size", [](storage::ObjectSizes& self) { return self.compressed_size_.load(); }
            )
            .def_property_readonly(
                    "scan_duration_ns", [](storage::ObjectSizes& self) { return self.scan_duration_ns_.load(); }
            )
            .def("__repr__", [](storage::ObjectSizes object_sizes) { return fmt::format("{}", object_sizes); })
            .doc() = "Count of keys and their uncompressed sizes in bytes for a given key type";
}

} // namespace arcticdb::version_store
