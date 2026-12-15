/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */
#pragma once

#include <string>

namespace arcticdb {
struct NamedAggregator {
    NamedAggregator(
            const std::string& aggregation_operator, const std::string& input_column_name,
            const std::string& output_column_name
    ) :
        aggregation_operator_(aggregation_operator),
        input_column_name_(input_column_name),
        output_column_name_(output_column_name) {}

    std::string aggregation_operator_;
    std::string input_column_name_;
    std::string output_column_name_;
};
} // namespace arcticdb
