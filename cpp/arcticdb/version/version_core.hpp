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
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/stream/incompletes.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/stream/segment_aggregator.hpp>
#include <arcticdb/entity/frame_and_descriptor.hpp>
#include <arcticdb/version/version_store_objects.hpp>
#include <arcticdb/version/schema_checks.hpp>
#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/version/merge_options.hpp>
#include <arcticdb/entity/read_result.hpp>
#include <arcticdb/util/constructors.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/version/admission_handler.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <folly/futures/Future.h>
#include <memory>
#include <string>
#include <chrono>
#include <arcticdb/util/configs_map.hpp>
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

struct CompactionOptions {
    bool convert_int_to_float{false};
    bool validate_index{true};
};

template<typename IndexType>
folly::Future<entity::VariantKey> write_compacted_segment(
        Store& store, const StreamId stream_id, VersionId version_id, SegmentInMemory&& segment,
        std::shared_ptr<folly::NativeSemaphore> semaphore
) {
    auto local_index_start = IndexType::start_value_for_segment(segment);
    auto local_index_end = pipelines::end_index_generator(IndexType::end_value_for_segment(segment));
    const PartialKey pk{KeyType::TABLE_DATA, version_id, stream_id, local_index_start, local_index_end};
    for (auto& col : segment.columns()) {
        // Encoding rejects zero byte blocks, but staged data finalization pre-allocates a block with the expected
        // capacity (e.g. 800,000 bytes for an int64 column with default 100k rows per slice). In the case of an
        // all-null column being flushed to storage, dropping the empty block and ensuring the sparse map is set makes
        // everything downstream just work. Changing encoding to support zero-byte blocks is a bigger change, not
        // obviously desirable, and almost certainly not backwards-compatible (i.e. older clients may not be able to
        // read zero byte blocks).
        if (col->row_count() == 0) {
            col->buffer().clear();
        }
        // Ensure that sparse maps are set correctly on all columns
        col->set_row_data(segment.row_count() - 1);
    }
    return store.write_maybe_blocking(pk, std::move(segment), semaphore);
}

template<
        typename IndexType, typename SchemaType, typename SegmentationPolicy, typename DensityPolicy,
        typename IteratorType>
[[nodiscard]] CompactionResult do_compact(
        IteratorType to_compact_start, IteratorType to_compact_end,
        const std::shared_ptr<pipelines::PipelineContext>& pipeline_context, std::vector<pipelines::FrameSlice>& slices,
        const std::shared_ptr<Store>& store, std::optional<size_t> segment_size, const CompactionOptions& options
) {
    CompactionResult result;
    auto index = stream::index_type_from_descriptor(pipeline_context->on_disk_descriptor());

    std::vector<folly::Future<VariantKey>> write_futures;

    auto semaphore = std::make_shared<folly::NativeSemaphore>(n_segments_live_during_compaction());
    stream::SegmentAggregator<IndexType, SchemaType, SegmentationPolicy, DensityPolicy> aggregator{
            [&slices](pipelines::FrameSlice&& slice) { slices.emplace_back(std::move(slice)); },
            SchemaType{pipeline_context->on_disk_descriptor(), index},
            [&write_futures, store, pipeline_context, semaphore](SegmentInMemory&& segment) {
                write_futures.emplace_back(write_compacted_segment<IndexType>(
                        *store,
                        pipeline_context->stream_id_,
                        pipeline_context->version_id_,
                        std::move(segment),
                        semaphore
                ));
            },
            segment_size.has_value() ? SegmentationPolicy{*segment_size} : SegmentationPolicy{}
    };

    auto total = std::distance(to_compact_start, to_compact_end);
    auto start = std::chrono::steady_clock::now();
    [[maybe_unused]] size_t count = 0;
    size_t processed = 0;

    // Percentage of segments after which to log progress. Default 10% means logs at 10%, 20%, ... 100%.
    // Override via env var: ARCTICDB_Compact_LogProgressPercentage_INT=<value>
    // Or in Python: set_config_int("Compact.LogProgressPercentage", <value>)
    int log_every_percent = ConfigsMap::instance()->get_int("Compact.LogProgressPercentage", 10);
    int next_log_pct = log_every_percent;

    auto cleanup_written_keys = [&write_futures, &store]() {
        auto write_tries = folly::collectAll(write_futures).get();
        std::vector<VariantKey> written_keys;
        written_keys.reserve(write_tries.size());
        for (auto& t : write_tries) {
            if (t.hasValue()) {
                written_keys.emplace_back(std::move(t.value()));
            }
        }
        remove_written_keys(store.get(), std::move(written_keys));
    };

    auto best_effort_cleanup_written_keys = [&cleanup_written_keys]() {
        try {
            cleanup_written_keys();
        } catch (...) {
            // Suppress secondary cleanup exceptions during stack unwinding to preserve the primary error
        }
    };

    try {
        for (auto it = to_compact_start; it != to_compact_end; ++it) {
            auto& sk = [&it]() -> auto& {
                if constexpr (std::is_same_v<IteratorType, pipelines::PipelineContext::iterator>)
                    return it->slice_and_key();
                else
                    return *it;
            }();
            ++processed;
            if (log_every_percent > 0) {
                int pct = static_cast<int>(processed * 100 / total);
                if (pct >= next_log_pct) {
                    auto elapsed =
                            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start)
                                    .count();
                    log::version().info(
                            "do_compact: processed {}/{} segments for symbol {}, elapsed {}s",
                            processed,
                            total,
                            pipeline_context->stream_id_,
                            elapsed
                    );
                    next_log_pct += log_every_percent;
                }
            }
            if (sk.slice().rows().diff() == 0) {
                continue;
            }

            const SegmentInMemory& segment = sk.segment(store);
            ARCTICDB_DEBUG(
                    log::version(),
                    "do_compact Symbol {} Segment {}: Segment has rows {} columns {} uncompressed bytes {}",
                    pipeline_context->stream_id_,
                    count++,
                    segment.row_count(),
                    segment.columns().size(),
                    segment.descriptor().uncompressed_bytes()
            );

            if (!index_names_match(segment.descriptor(), pipeline_context->on_disk_descriptor())) {
                cleanup_written_keys();
                return Error{
                        throw_error<ErrorCode::E_DESCRIPTOR_MISMATCH>,
                        fmt::format(
                                "Index names in segment {} and pipeline context {} do not match",
                                segment.descriptor(),
                                pipeline_context->on_disk_descriptor()
                        )
                };
            }

            if (options.validate_index && is_segment_unsorted(segment)) {
                cleanup_written_keys();
                return Error{throw_error<ErrorCode::E_UNSORTED_DATA>, "Cannot compact unordered segment"};
            }

            if constexpr (std::is_same_v<SchemaType, FixedSchema>) {
                if (options.perform_schema_checks) {
                    CheckOutcome outcome = check_schema_matches_incomplete(
                            segment.descriptor(), pipeline_context->on_disk_descriptor(), options.convert_int_to_float
                    );
                    if (std::holds_alternative<Error>(outcome)) {
                        cleanup_written_keys();
                        return std::get<Error>(std::move(outcome));
                    }
                }
            }

            aggregator.add_segment(std::move(sk.segment(store)), sk.slice(), options.convert_int_to_float);
            sk.unset_segment();
        }
    } catch (...) {
        best_effort_cleanup_written_keys();
        throw;
    }

    aggregator.commit();
    return folly::collect(std::move(write_futures)).get();
}

} // namespace arcticdb
