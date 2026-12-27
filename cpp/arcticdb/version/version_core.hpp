/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <unordered_set>

#include <arcticdb/entity/compact_data_info.hpp>
#include <arcticdb/entity/versioned_item.hpp>
#include <arcticdb/pipeline/column_stats.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/stream/incompletes.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/entity/frame_and_descriptor.hpp>
#include <arcticdb/version/version_store_objects.hpp>
#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/version/merge_options.hpp>
#include <arcticdb/entity/read_result.hpp>
#include <arcticdb/util/constructors.hpp>
#include <arcticdb/util/exception_as_error.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/version/admission_handler.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <folly/futures/Future.h>
#include <folly/futures/FutureSplitter.h>
#include <memory>
#include <string>
#include <vector>

namespace arcticdb::version_store {

using namespace entity;
using namespace pipelines;

std::tuple<IndexPartialKey, SlicingPolicy> get_partial_key_and_slicing_policy(
        const std::shared_ptr<Store>& store, const WriteOptions& options, const InputFrame& frame, VersionId version_id,
        bool validate_index
);

folly::Future<entity::AtomKey> async_write_dataframe_impl(
        const std::shared_ptr<Store>& store, VersionId version_id, const std::shared_ptr<pipelines::InputFrame>& frame,
        const WriteOptions& options, const std::shared_ptr<DeDupMap>& de_dup_map = std::make_shared<DeDupMap>(),
        bool allow_sparse = false, bool validate_index = false
);

folly::Future<AtomKey> async_append_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const std::shared_ptr<InputFrame>& frame,
        const WriteOptions& options, bool validate_index
);

folly::Future<AtomKey> async_update_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const UpdateQuery& query,
        const std::shared_ptr<InputFrame>& frame, const WriteOptions& options, bool dynamic_schema
);

folly::Future<AtomKey> async_write_metadata_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info,
        arcticdb::proto::descriptors::UserDefinedMetadata&& user_meta
);

VersionedItem delete_range_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const UpdateQuery& query, bool dynamic_schema
);

folly::Future<IndexInformation> read_index_key_without_column_stats(
        const std::shared_ptr<Store>& store, const AtomKey& key
);

AtomKey index_key_to_column_stats_key(const IndexTypeKey& index_key);

void create_column_stats_impl(
        const std::shared_ptr<Store>& store, const VersionedItem& versioned_item, const ReadOptions& read_options,
        const std::shared_ptr<ReadQuery>& read_query
);

void drop_column_stats_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item);

FrameAndDescriptor read_column_stats_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item);

ColumnStats get_column_stats_info_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item);

folly::Future<std::vector<EntityId>> schedule_remaining_iterations(
        std::vector<std::vector<EntityId>>&& entity_ids_vec_fut,
        const std::shared_ptr<std::vector<std::shared_ptr<Clause>>>& clauses, bool fail_fast = true
);

folly::Future<std::vector<EntityId>> schedule_clause_processing(
        std::shared_ptr<ComponentManager> component_manager, std::shared_ptr<ProcessingUnitAdmissionHandler> admission,
        std::shared_ptr<std::vector<std::shared_ptr<Clause>>> clauses, bool fail_fast = true
);

FrameAndDescriptor read_index_impl(const std::shared_ptr<Store>& store, const VersionedItem& version);

std::variant<VersionedItem, CompactionError> compact_incomplete_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::optional<proto::descriptors::UserDefinedMetadata>& user_meta, const UpdateInfo& update_info,
        const CompactIncompleteParameters& compaction_parameters, const WriteOptions& write_options,
        std::shared_ptr<PipelineContext>& pipeline_context
);

struct PredefragmentationInfo {
    std::shared_ptr<PipelineContext> pipeline_context;
    std::shared_ptr<ReadQuery> read_query;
    size_t segments_need_compaction;
    std::optional<size_t> append_after;
};

PredefragmentationInfo get_pre_defragmentation_info(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const WriteOptions& options, size_t segment_size
);

bool is_symbol_fragmented_impl(size_t segments_need_compaction);

VersionedItem defragment_symbol_data_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const WriteOptions& options, size_t segment_size
);

folly::Future<std::shared_ptr<IndexInformation>> fetch_index_and_column_stats(
        const std::shared_ptr<Store>& store, const VersionedItem& versioned_item, const ReadQuery& read_query
);

std::variant<VersionedItem, CompactionError> sort_merge_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::optional<proto::descriptors::UserDefinedMetadata>& user_meta, const UpdateInfo& update_info,
        const CompactIncompleteParameters& compaction_parameters, const WriteOptions& write_options,
        std::shared_ptr<PipelineContext>& pipeline_context
);

void add_index_columns_to_query(const ReadQuery& read_query, const TimeseriesDescriptor& desc);

/// Keeps the fields of `schema` named in `columns`.
FrameSchema select_columns(FrameSchema&& schema, const std::unordered_set<std::string_view>& columns);

ReadOptions modify_read_options_from_norm_meta(
        const proto::descriptors::NormalizationMetadata& norm_meta, const ReadOptions& read_options
);

folly::Future<ReadVersionOutput> read_frame_for_version(
        const std::shared_ptr<Store>& store, const VersionIdentifier& version_info,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<std::any> handler_data
);

folly::Future<SymbolProcessingResult> read_and_process(
        const std::shared_ptr<Store>& store, const VersionIdentifier& version_info,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<ComponentManager> component_manager
);

class DeleteIncompleteKeysOnExit {
  public:
    DeleteIncompleteKeysOnExit(
            std::shared_ptr<PipelineContext> pipeline_context, std::shared_ptr<Store> store, bool via_iteration,
            std::optional<std::vector<StageResult>> stage_results
    );

    ARCTICDB_NO_MOVE_OR_COPY(DeleteIncompleteKeysOnExit)

    ~DeleteIncompleteKeysOnExit();

    void release() { released_ = true; }

  private:
    std::shared_ptr<PipelineContext> context_;
    std::shared_ptr<Store> store_;
    bool via_iteration_;
    bool released_ = false;
    std::optional<std::vector<StageResult>> stage_results_;
};
void delete_incomplete_keys(PipelineContext& pipeline_context, Store& store);

std::optional<DeleteIncompleteKeysOnExit> get_delete_keys_on_failure(
        const std::shared_ptr<PipelineContext>& pipeline_context, const std::shared_ptr<Store>& store,
        const CompactIncompleteParameters& parameters
);

folly::Future<SegmentInMemory> prepare_output_frame(
        std::vector<SliceAndKey>&& items, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<Store>& store, const ReadOptions& read_options, std::shared_ptr<std::any> handler_data
);

folly::Future<VersionedItem> read_modify_write_impl(
        const std::shared_ptr<Store>& store, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, const WriteOptions& write_options,
        const IndexPartialKey& target_partial_index_key, const std::shared_ptr<PipelineContext>& pipeline_context,
        std::optional<proto::descriptors::UserDefinedMetadata>&& user_meta_proto
);

folly::Future<AtomKey> merge_update_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const ReadOptions& read_options,
        const WriteOptions& write_options, const IndexPartialKey& target_partial_index_key,
        std::vector<std::string>&& on, const MergeStrategy& strategy, std::shared_ptr<InputFrame> source,
        std::shared_ptr<DeDupMap> de_dup_map
);

folly::Future<CompactDataInfo> compact_data_explain_plan_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, uint64_t rows_per_segment
);

struct CompactDataFrame {
    std::shared_ptr<InputFrame> frame_;
    bool validate_index_;
};

folly::Future<std::optional<AtomKey>> async_compact_data_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const WriteOptions& write_options,
        uint64_t rows_per_segment, std::optional<CompactDataFrame> compact_data_frame = std::nullopt
);

folly::Future<std::optional<AtomKey>> async_rename_columns_arrow_compat_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const WriteOptions& write_options,
        const std::optional<std::vector<std::string>>& index_columns
);

std::shared_ptr<PipelineContext> setup_pipeline_context(
        const std::shared_ptr<Store>& store, VersionIdentifier version_info, ReadQuery& read_query,
        const ReadOptions& read_options
);
} // namespace arcticdb::version_store

namespace arcticdb {

using CompactionWrittenKeys = std::vector<VariantKey>;
using CompactionResult = std::variant<CompactionWrittenKeys, Error>;

void remove_written_keys(Store* store, CompactionWrittenKeys&& written_keys);

bool is_segment_unsorted(const SegmentInMemory& segment);

size_t n_segments_live_during_compaction();

using FutureOrSplitter =
        std::variant<folly::Future<pipelines::SegmentAndSlice>, folly::FutureSplitter<pipelines::SegmentAndSlice>>;

std::vector<FutureOrSplitter> split_futures(
        std::vector<folly::Future<pipelines::SegmentAndSlice>>&& segment_and_slice_futures,
        std::vector<EntityFetchCount>& segment_fetch_counts
);

} // namespace arcticdb
