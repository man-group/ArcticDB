/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/entity/read_result.hpp>
#include <arcticdb/python/python_handler_data.hpp>
#include <arcticdb/arrow/arrow_utils.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/util/type_handler.hpp>

#include <algorithm>
#include <span>

namespace arcticdb {

/// Arrow handler data is empty, so pandas handler data also serves reads whose output format is resolved per symbol
inline std::shared_ptr<std::any> make_handler_data(std::span<const ReadOptions> read_options) {
    const bool all_arrow = std::ranges::all_of(read_options, [](const ReadOptions& options) {
        const auto output_format = options.output_format();
        return output_format == RequestedOutputFormat::PYARROW || output_format == RequestedOutputFormat::POLARS;
    });
    return std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(
            all_arrow && !read_options.empty() ? OutputFormat::ARROW : OutputFormat::PANDAS
    ));
}

inline std::shared_ptr<std::any> make_handler_data(const ReadOptions& read_options) {
    return make_handler_data(std::span{&read_options, 1});
}

inline py::tuple adapt_read_df(ReadResult&& ret, std::any* const handler_data) {
    if (handler_data) {
        apply_global_refcounts(*handler_data, ret.output_format);
    }
    auto pynorm = python_util::pb_to_python(ret.norm_meta);
    auto pyuser_meta = util::variant_match(
            ret.user_meta,
            [](const arcticdb::proto::descriptors::UserDefinedMetadata& metadata) -> py::object {
                return python_util::pb_to_python(metadata);
            },
            [](const std::vector<arcticdb::proto::descriptors::UserDefinedMetadata>& metadatas) -> py::object {
                py::list py_metadatas;
                for (const auto& metadata : metadatas) {
                    py_metadatas.append(python_util::pb_to_python(metadata));
                }
                return py_metadatas;
            }
    );
    auto multi_key_meta = python_util::pb_to_python(ret.multi_key_meta);
    auto node_results = python_util::node_results_to_python_list(std::move(ret.node_results));
    return py::make_tuple(
            ret.item,
            std::move(ret.frame_data),
            pynorm,
            pyuser_meta,
            multi_key_meta,
            std::move(node_results),
            ret.sorted
    );
};

} // namespace arcticdb