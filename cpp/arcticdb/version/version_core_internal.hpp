/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/stage_result.hpp>
#include <arcticdb/processing/clause_fwd.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/version/version_core.hpp>

#include <folly/futures/Future.h>

#include <memory>
#include <optional>
#include <variant>
#include <vector>

namespace arcticdb::version_store::detail {

/// Like folly::collect, but completes only once every future has completed, rethrowing the first exception. Use when
/// the tasks read memory owned by the caller (e.g. a Python source), which may be freed as soon as an exception
/// propagates.
template<typename T>
folly::SemiFuture<std::vector<T>> collect_all_then_rethrow(std::vector<folly::Future<T>>&& futures) {
    return folly::collectAll(std::move(futures)).deferValue([](std::vector<folly::Try<T>>&& tries) {
        auto values = util::reserve_vector<T>(tries.size());
        for (auto& t : tries) {
            values.emplace_back(std::move(t).value());
        }
        return values;
    });
}

struct ReadModifyWriteFlags {
    bool decode_and_encode = true;
    bool fail_fast = true;
};

std::vector<RangesAndKey> generate_ranges_and_keys(PipelineContext& pipeline_context);

FrameSchema generate_output_schema(PipelineContext& pipeline_context, const ReadQuery& read_query);

folly::Future<std::vector<EntityId>> read_and_schedule_processing(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<ComponentManager> component_manager, bool decode = true, bool fail_fast = true
);

folly::Future<std::vector<EntityId>> read_modify_write_data_keys(
        const std::shared_ptr<Store>& store, std::shared_ptr<ReadQuery> read_query, const ReadOptions& read_options,
        const IndexPartialKey& target_partial_index_key, const std::shared_ptr<PipelineContext>& pipeline_context,
        std::shared_ptr<ComponentManager> component_manager, const ReadModifyWriteFlags& flags,
        std::shared_ptr<DeDupMap> de_dup_map = std::make_shared<DeDupMap>()
);

folly::Future<std::vector<SliceAndKey>> read_process_and_collect(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options
);

void read_indexed_keys_to_pipeline(
        const std::shared_ptr<PipelineContext>& pipeline_context, ReadQuery& read_query,
        const ReadOptions& read_options, IndexInformation& index_information
);

std::variant<bool, CompactionError> read_incompletes_to_pipeline(
        const std::shared_ptr<Store>& store, std::shared_ptr<PipelineContext>& pipeline_context,
        const std::optional<std::vector<StageResult>>& stage_results, const ReadQuery& read_query,
        const ReadOptions& read_options, const ReadIncompletesFlags& flags
);

IndexInformation read_index_key_without_column_stats_sync(const std::shared_ptr<Store>& store, const AtomKey& key);

VersionedItem generate_result_versioned_item(const VersionIdentifier& version_info);

TimeseriesDescriptor prepare_append(
        InputFrame& frame, const TimeseriesDescriptor& existing_tsd,
        const std::optional<IndexValue>& last_existing_index_value, const WriteOptions& write_options,
        bool validate_index
);

} // namespace arcticdb::version_store::detail
