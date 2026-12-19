/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/processing/schema_combine.hpp>

namespace arcticdb {

struct ConcatClause {
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    JoinType join_type_;

    explicit ConcatClause(JoinType join_type);

    ARCTICDB_MOVE_COPY_DEFAULT(ConcatClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>&) {
        internal::raise<ErrorCode::E_ASSERTION_FAILURE>("ConcatClause should never be first in the pipeline");
    }

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const { return clause_info_; }

    void set_processing_config(const ProcessingConfig&) {}

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager) {
        component_manager_ = component_manager;
    }

    FrameSchema modify_schema(FrameSchema&& schema) const { return schema; }

    FrameSchema join_schemas(std::vector<FrameSchema>&& input_schemas) const;

    [[nodiscard]] std::string to_string() const;
};

} // namespace arcticdb
