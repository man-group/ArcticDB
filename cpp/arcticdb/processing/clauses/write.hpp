/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/pipeline/pipeline_common.hpp>
#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/stream/stream_sink.hpp>

namespace arcticdb {

namespace stream {
struct PartialKey;
} // namespace stream

class DeDupMap;

struct WriteClause {
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    pipelines::IndexPartialKey index_partial_key_;
    std::shared_ptr<DeDupMap> dedup_map_;
    std::shared_ptr<Store> store_;
    bool encode_;

    WriteClause(
            const pipelines::IndexPartialKey& index_partial_key, std::shared_ptr<DeDupMap> dedup_map,
            std::shared_ptr<Store> store, ProcessingStructure input_processing_structure, const bool encode
    );
    ARCTICDB_MOVE_COPY_DEFAULT(WriteClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>&);

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    );

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const;

    [[nodiscard]] const ClauseInfo& clause_info() const;

    void set_processing_config(const ProcessingConfig&);

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager);

    FrameSchema modify_schema(FrameSchema&& schema) const;

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const;

    [[nodiscard]] std::string to_string() const;

  private:
    stream::PartialKey create_partial_key(const SegmentInMemory& segment, const pipelines::RowRange& row_range) const;
    void process_uncompressed(const std::vector<EntityId>& entity_ids) const;
    void process_compressed(const std::vector<EntityId>& entity_ids) const;
};

} // namespace arcticdb
