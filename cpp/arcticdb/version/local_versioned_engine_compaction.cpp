/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/local_versioned_engine.hpp>
#include <arcticdb/version/local_versioned_engine_internal.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/storage/storage.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/version/version_map_batch_methods.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/util/gil_release.hpp>

namespace {
using namespace arcticdb;
bool is_valid_merge_strategy(const arcticdb::MergeStrategy& strategy) {
    return strategy.update_only() || strategy.update_and_insert() || strategy.insert_only();
}

void compact_data_checks(const StreamId& stream_id, const version_store::UpdateInfo& update_info) {
    storage::check<ErrorCode::E_SYMBOL_NOT_FOUND>(
            update_info.previous_index_key_.has_value(), "Cannot compact data of non-existent symbol \"{}\".", stream_id
    );
    // We could make this work by compacting the leaf nodes, but it is not obviously worth the effort at this stage
    // Leaf nodes of recursively normalized data cannot become fragmented through appends/updates, so it would only be
    // useful for changing the slicing by an explicitly provided rows_per_segment
    schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
            update_info.previous_index_key_->type() != KeyType::MULTI_KEY,
            "Cannot compact data of recursively normalized symbol {}",
            stream_id
    );
}
} // namespace

namespace arcticdb::version_store {

void LocalVersionedEngine::remove_incomplete(const std::variant<StreamId, std::vector<StageResult>>& id_or_stage_results
) {
    util::variant_match(
            id_or_stage_results,
            [this](const StreamId& stream_id) { remove_incomplete_segments(store_, stream_id); },
            [this](const std::vector<StageResult>& stage_results) {
                delete_incomplete_keys_for_stage_results(store_, stage_results);
            }
    );
}

void LocalVersionedEngine::remove_incompletes(
        const std::unordered_set<StreamId>& stream_ids, const std::string& common_prefix
) {
    remove_incomplete_segments(store_, stream_ids, common_prefix);
}

std::set<StreamId> LocalVersionedEngine::get_incomplete_symbols() { return ::arcticdb::get_incomplete_symbols(store_); }

std::set<StreamId> LocalVersionedEngine::get_incomplete_refs() { return ::arcticdb::get_incomplete_refs(store_); }

std::set<StreamId> LocalVersionedEngine::get_active_incomplete_refs() {
    return ::arcticdb::get_active_incomplete_refs(store_);
}

void LocalVersionedEngine::append_incomplete_frame(
        const StreamId& stream_id, const std::shared_ptr<InputFrame>& frame, bool validate_index
) const {
    arcticdb::append_incomplete(store_, stream_id, frame, validate_index);
}

void LocalVersionedEngine::append_incomplete_segment(const StreamId& stream_id, SegmentInMemory&& seg) {
    arcticdb::append_incomplete_segment(store_, stream_id, std::move(seg));
}

StageResult LocalVersionedEngine::write_parallel_frame(
        const StreamId& stream_id, const std::shared_ptr<InputFrame>& frame, bool validate_index, bool sort_on_index,
        const std::optional<std::vector<std::string>>& sort_columns
) const {
    ScopedGilRelease release_gil;
    WriteIncompleteOptions options{
            .validate_index = validate_index,
            .write_options = write_options_,
            .sort_on_index = sort_on_index,
            .sort_columns = sort_columns
    };
    auto staged_keys = write_parallel_impl(store_, stream_id, frame, options);
    return StageResult(std::move(staged_keys));
}

void LocalVersionedEngine::add_to_symbol_list_on_compaction(
        const StreamId& stream_id, const CompactIncompleteParameters& parameters, const UpdateInfo& update_info
) {
    if (cfg().symbol_list()) {
        if (!parameters.append_ || !update_info.previous_index_key_.has_value()) {
            symbol_list().add_symbol(store_, stream_id, update_info.next_version_id_);
        }
    }
}

std::variant<VersionedItem, CompactionError> LocalVersionedEngine::compact_incomplete_dynamic(
        const StreamId& stream_id, const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const CompactIncompleteParameters& parameters
) {
    log::version().debug("Compacting incomplete symbol {} with options {}", stream_id, parameters);

    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    if (update_info.previous_index_key_) {
        ARCTICDB_DEBUG(log::version(), "Found previous version for symbol {}", stream_id);
    } else {
        ARCTICDB_DEBUG(log::version(), "No previous version found for symbol {}", stream_id);
    };
    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    pipeline_context->version_id_ = update_info.next_version_id_;
    auto delete_keys_on_failure = get_delete_keys_on_failure(pipeline_context, store(), parameters);

    auto versioned_item_or_error = compact_incomplete_impl(
            store_, stream_id, user_meta, update_info, parameters, write_options_, pipeline_context
    );
    if (std::holds_alternative<CompactionError>(versioned_item_or_error)) {
        return versioned_item_or_error;
    }
    auto versioned_item = std::get<VersionedItem>(versioned_item_or_error);
    ARCTICDB_DEBUG(log::version(), "Finished compact_incomplete_impl for symbol {}", stream_id);

    write_version_and_prune_previous(
            parameters.prune_previous_versions_, versioned_item.key_, update_info.previous_index_key_
    );
    ARCTICDB_DEBUG(log::version(), "Finished write_version_and_prune_previous for symbol {}", stream_id);

    add_to_symbol_list_on_compaction(stream_id, parameters, update_info);
    if (delete_keys_on_failure)
        delete_keys_on_failure->release();
    delete_incomplete_keys(*pipeline_context, *store());

    return versioned_item;
}

CompactDataInfo LocalVersionedEngine::compact_data_explain_plan_internal(
        const StreamId& stream_id, std::optional<uint64_t> rows_per_segment
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: compact_data_explain_plan");
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    compact_data_checks(stream_id, update_info);
    return compact_data_explain_plan_impl(
                   store(), update_info, rows_per_segment.value_or(write_options_.segment_row_size)
    )
            .get();
}

VersionedItem LocalVersionedEngine::compact_data_internal(
        const StreamId& stream_id, std::optional<uint64_t> rows_per_segment, bool prune_previous_versions
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: compact_data");
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    compact_data_checks(stream_id, update_info);
    return async_compact_data_internal(
                   std::move(update_info),
                   rows_per_segment.value_or(write_options_.segment_row_size),
                   prune_previous_versions
    )
            .get();
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_compact_data_internal(
        const std::vector<StreamId>& stream_ids, std::optional<uint64_t> rows_per_segment, bool prune_previous_versions,
        bool throw_on_error
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: batch_compact_data");
    ScopedGilRelease release_gil;
    check_for_duplicated_symbols(stream_ids, "compact_data");
    auto update_info_futs =
            batch_get_next_version_id_and_optionally_latest_undeleted_version_async(store(), version_map(), stream_ids);
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            stream_ids.size() == update_info_futs.size(), "stream_ids and update_info_futs must be of the same size"
    );
    std::vector<folly::Future<VersionedItem>> version_futures;
    auto resolved_rows_per_segment = rows_per_segment.value_or(write_options_.segment_row_size);
    for (auto&& [idx, update_info_fut] : folly::enumerate(update_info_futs)) {
        version_futures.push_back(std::move(update_info_fut)
                                          .via(&async::cpu_executor())
                                          .thenValue([this,
                                                      &stream_id = stream_ids[idx],
                                                      resolved_rows_per_segment,
                                                      prune_previous_versions](UpdateInfo&& update_info) {
                                              compact_data_checks(stream_id, update_info);
                                              return async_compact_data_internal(
                                                      std::move(update_info),
                                                      resolved_rows_per_segment,
                                                      prune_previous_versions
                                              );
                                          }));
    }
    auto compacted_versions = folly::collectAll(version_futures).get();
    TransformBatchResultsFlags flags;
    flags.throw_on_error_ = throw_on_error;
    return transform_batch_items_or_throw(std::move(compacted_versions), stream_ids, flags);
}

bool LocalVersionedEngine::is_symbol_fragmented(const StreamId& stream_id, std::optional<size_t> segment_size) {
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    auto pre_defragmentation_info = get_pre_defragmentation_info(
            store(), stream_id, update_info, write_options_, segment_size.value_or(write_options_.segment_row_size)
    );
    return is_symbol_fragmented_impl(pre_defragmentation_info.segments_need_compaction);
}

VersionedItem LocalVersionedEngine::defragment_symbol_data(
        const StreamId& stream_id, std::optional<size_t> segment_size, bool prune_previous_versions
) {
    log::version().info("Defragmenting data for symbol {}", stream_id);

    // Currently defragmentation only for latest version - is there a use-case to allow compaction for older data?
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);

    auto versioned_item = defragment_symbol_data_impl(
            store(),
            stream_id,
            update_info,
            write_options_,
            segment_size.has_value() ? *segment_size : write_options_.segment_row_size
    );

    write_version_and_prune_previous(prune_previous_versions, versioned_item.key_, update_info.previous_index_key_);

    if (cfg().symbol_list())
        symbol_list().add_symbol(store_, stream_id, versioned_item.key_.version_id());

    return versioned_item;
}

std::variant<VersionedItem, CompactionError> LocalVersionedEngine::sort_merge_internal(
        const StreamId& stream_id, const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const CompactIncompleteParameters& parameters
) {
    log::version().debug("Sort merge for symbol {} with options {}", stream_id, parameters);

    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    if (update_info.previous_index_key_) {
        ARCTICDB_DEBUG(log::version(), "Found previous version for symbol {}", stream_id);
    } else {
        ARCTICDB_DEBUG(log::version(), "No previous version found for symbol {}", stream_id);
    };

    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    pipeline_context->version_id_ = update_info.next_version_id_;
    auto delete_keys_on_failure = get_delete_keys_on_failure(pipeline_context, store(), parameters);

    auto sort_merge_result =
            sort_merge_impl(store_, stream_id, user_meta, update_info, parameters, write_options_, pipeline_context);
    ARCTICDB_DEBUG(log::version(), "Finished sort_merge_impl for symbol {}", stream_id);
    if (std::holds_alternative<CompactionError>(sort_merge_result)) {
        return sort_merge_result;
    }
    auto versioned_item = std::get<VersionedItem>(sort_merge_result);

    write_version_and_prune_previous(
            parameters.prune_previous_versions_, versioned_item.key_, update_info.previous_index_key_
    );
    ARCTICDB_DEBUG(log::version(), "Finished write_version_and_prune_previous for symbol {}", stream_id);

    add_to_symbol_list_on_compaction(stream_id, parameters, update_info);
    if (delete_keys_on_failure)
        delete_keys_on_failure->release();
    delete_incomplete_keys(*pipeline_context, *store());

    return versioned_item;
}

VersionedItem LocalVersionedEngine::merge_internal(
        const StreamId& stream_id, std::shared_ptr<InputFrame> source, const bool prune_previous_versions,
        const bool upsert, const MergeStrategy& strategy, std::vector<std::string>&& on
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: merge_update");
    sorting::check<ErrorCode::E_UNSORTED_DATA>(
            index_is_not_timeseries_or_is_sorted_ascending(*source),
            "If the source data is timeseries indexed it must be sorted in ascending order."
    );
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !std::holds_alternative<stream::TimeseriesIndex>(source->index) || source->empty() ||
                    source->index_value_at(0) != NaT,
            "The index of the merge source must not contain NaT"
    );
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            is_valid_merge_strategy(strategy), "Invalid merge strategy: {}", strategy
    );
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    auto index_key_fut = folly::Future<AtomKey>::makeEmpty();
    const bool add_new_symbol_list_entry = !update_info.previous_index_key_.has_value() && cfg().symbol_list();
    if (update_info.previous_index_key_.has_value()) {
        const ReadOptions read_options;
        index_key_fut = source->empty() ? async_write_metadata_impl(store(), update_info, std::move(source->user_meta))
                                        : merge_update_impl(
                                                  store(),
                                                  update_info,
                                                  read_options,
                                                  write_options_,
                                                  IndexPartialKey{stream_id, update_info.next_version_id_},
                                                  std::move(on),
                                                  strategy,
                                                  std::move(source),
                                                  get_de_dup_map(stream_id, update_info, write_options_)
                                          );
    } else if (upsert) {
        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                strategy.insert(),
                "Error upserting non-existent symbol \"{}\". {} never inserts rows that are not matched by the "
                "target, so the new symbol would be empty. Either use a merge strategy with "
                "not_matched_by_target=insert or create the symbol before merging.",
                stream_id,
                strategy
        );
        index_key_fut = async_write_dataframe_impl(
                store(), update_info.next_version_id_, source, write_options_, std::make_shared<DeDupMap>(), false, true
        );
    } else {
        storage::raise<ErrorCode::E_SYMBOL_NOT_FOUND>("Cannot merge into non-existent symbol \"{}\".", stream_id);
    }
    return std::move(index_key_fut)
            .thenValue([this, update_info = std::move(update_info), prune_previous_versions, add_new_symbol_list_entry](
                               AtomKey&& index_key
                       ) mutable {
                return write_index_key_to_version_map_async(
                        version_map(),
                        std::move(index_key),
                        std::move(update_info),
                        prune_previous_versions,
                        add_new_symbol_list_entry
                );
            })
            .get();
}

} // namespace arcticdb::version_store
