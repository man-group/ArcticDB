/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/util/string_utils.hpp>

namespace arcticdb {

struct RenameColumnsClause {
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    ankerl::unordered_dense::map<std::string, std::string, util::TransparentStringHash, std::equal_to<>>
            column_renames_;

    RenameColumnsClause(const ankerl::unordered_dense::map<
                        std::string, std::string, util::TransparentStringHash, std::equal_to<>>& column_renames);
    ARCTICDB_MOVE_COPY_DEFAULT(RenameColumnsClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>& ranges_and_keys);

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const;

    void set_processing_config(const ProcessingConfig& processing_config);

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager);

    FrameSchema modify_schema(FrameSchema&& schema) const;

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const;

    [[nodiscard]] std::string to_string() const;

  private:
};

} // namespace arcticdb
