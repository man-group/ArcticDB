/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <vector>

#include <arcticdb/processing/clause.hpp>

namespace arcticdb {

using namespace pipelines;

FrameSchema modify_schema(FrameSchema&& schema, const std::vector<std::shared_ptr<Clause>>& clauses) {
    for (const auto& clause : clauses) {
        schema = clause->modify_schema(std::move(schema));
    }
    return schema;
}

} // namespace arcticdb
