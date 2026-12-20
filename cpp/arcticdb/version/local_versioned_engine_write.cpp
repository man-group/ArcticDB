/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <algorithm>
#include <arcticdb/version/local_versioned_engine.hpp>
#include <arcticdb/version/local_versioned_engine_internal.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/storage/storage.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/stream/stream_sink.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/version/version_map_batch_methods.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/util/gil_release.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/collection_utils.hpp>

namespace arcticdb::version_store {

VersionedItem LocalVersionedEngine::read_modify_write_internal(
        const StreamId& source_stream, const StreamId& target_stream, const VersionQuery& version_query,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options, bool prune_previous_versions,
        std::optional<proto::descriptors::UserDefinedMetadata>&& user_meta_proto
) {
    ScopedGilRelease release_gil;

    std::optional<VersionedItem> source_version = get_version_to_read(source_stream, version_query);
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            source_version.has_value(), "Could not find requested version for symbol \"{}\"", source_stream
    );

    auto [maybe_prev, deleted] = ::arcticdb::get_latest_version(store(), version_map(), target_stream);
    const auto target_version = get_next_version_from_key(maybe_prev);

    VersionIdentifier resolved =
            std::make_shared<IndexInformation>(read_index_key_without_column_stats(store(), source_version->key_).get()
            );
    std::shared_ptr<PipelineContext> pipeline_context =
            setup_pipeline_context(store(), resolved, *read_query, read_options);
    const IndexPartialKey target_partial_index_key{target_stream, target_version};
    VersionedItem versioned_item = read_modify_write_impl(
                                           store(),
                                           read_query,
                                           read_options,
                                           write_options_,
                                           target_partial_index_key,
                                           pipeline_context,
                                           std::move(user_meta_proto)
    )
                                           .get();

    if (cfg().symbol_list())
        symbol_list().add_symbol(store(), target_stream, versioned_item.key_.version_id());

    write_version_and_prune_previous(prune_previous_versions, versioned_item.key_, deleted ? std::nullopt : maybe_prev);
    return versioned_item;
}

VersionedItem LocalVersionedEngine::sort_index(
        const StreamId& stream_id, bool dynamic_schema, bool prune_previous_versions
) {
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    util::check(update_info.previous_index_key_.has_value(), "Cannot sort_index a non-existent symbol {}", stream_id);
    auto [index_segment_reader, slice_and_keys] =
            index::read_index_to_vector(store(), *update_info.previous_index_key_);
    if (dynamic_schema) {
        std::ranges::sort(slice_and_keys, [](const auto& left, const auto& right) {
            return left.key().start_index() < right.key().start_index();
        });
    } else {
        std::ranges::sort(slice_and_keys, [](const auto& left, const auto& right) {
            auto lt = std::tie(left.slice_.col_range.first, left.key().start_index());
            auto rt = std::tie(right.slice_.col_range.first, right.key().start_index());
            return lt < rt;
        });
    }

    auto total_rows = adjust_slice_rowcounts(slice_and_keys);

    auto index = index_type_from_descriptor(index_segment_reader.tsd().as_stream_descriptor());
    bool bucketize_dynamic = index_segment_reader.bucketize_dynamic();
    auto& tsd = index_segment_reader.mutable_tsd();
    auto time_series = make_timeseries_descriptor(
            total_rows,
            StreamDescriptor{tsd.as_stream_descriptor()},
            tsd.proto().normalization(),
            std::move(*tsd.mutable_proto().mutable_user_meta()),
            std::nullopt,
            bucketize_dynamic
    );

    auto versioned_item =
            pipelines::index::index_and_version(
                    index, store(), time_series, std::move(slice_and_keys), stream_id, update_info.next_version_id_
            )
                    .get();
    write_version_and_prune_previous(prune_previous_versions, versioned_item.key_, update_info.previous_index_key_);
    ARCTICDB_DEBUG(
            log::version(), "sorted index of stream_id: {} , version_id: {}", stream_id, update_info.next_version_id_
    );
    return versioned_item;
}

VersionedItem LocalVersionedEngine::delete_range_internal(
        const StreamId& stream_id, const UpdateQuery& query, const DeleteRangeOptions& option
) {
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    auto versioned_item = delete_range_impl(store(), stream_id, update_info, query, option.dynamic_schema_);
    write_version_and_prune_previous(
            option.prune_previous_versions_, versioned_item.key_, update_info.previous_index_key_
    );
    return versioned_item;
}

VersionedItem LocalVersionedEngine::update_internal(
        const StreamId& stream_id, const UpdateQuery& query, const std::shared_ptr<InputFrame>& frame, bool upsert,
        bool dynamic_schema, bool prune_previous_versions
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: update");
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    return async_update_internal(
                   stream_id, std::move(update_info), query, frame, upsert, dynamic_schema, prune_previous_versions
    )
            .get();
}

VersionedItem LocalVersionedEngine::write_versioned_metadata_internal(
        const StreamId& stream_id, bool prune_previous_versions,
        arcticdb::proto::descriptors::UserDefinedMetadata&& user_meta
) {
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    return async_write_versioned_metadata_internal(
                   stream_id, std::move(update_info), std::move(user_meta), prune_previous_versions
    )
            .get();
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_write_versioned_metadata_internal(
        const std::vector<StreamId>& stream_ids, bool prune_previous_versions, bool throw_on_error,
        std::vector<arcticdb::proto::descriptors::UserDefinedMetadata>&& user_meta_protos
) {
    ScopedGilRelease release_gil;
    check_for_duplicated_symbols(stream_ids, "write_metadata");
    auto stream_update_info_futures =
            batch_get_next_version_id_and_optionally_latest_undeleted_version_async(store(), version_map(), stream_ids);
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            stream_ids.size() == stream_update_info_futures.size(),
            "stream_ids and stream_update_info_futures must be of the same size"
    );
    std::vector<folly::Future<VersionedItem>> write_metadata_versions_futs;
    for (const auto&& [idx, stream_update_info_fut] : folly::enumerate(stream_update_info_futures)) {
        write_metadata_versions_futs.push_back(std::move(stream_update_info_fut)
                                                       .via(&async::cpu_executor())
                                                       .thenValue([this,
                                                                   user_meta_proto = std::move(user_meta_protos[idx]),
                                                                   &stream_id = stream_ids[idx],
                                                                   prune_previous_versions](UpdateInfo&& update_info
                                                                  ) mutable {
                                                           return async_write_versioned_metadata_internal(
                                                                   stream_id,
                                                                   std::move(update_info),
                                                                   std::move(user_meta_proto),
                                                                   prune_previous_versions
                                                           );
                                                       }));
    }

    auto write_metadata_versions = collectAll(write_metadata_versions_futs).get();
    TransformBatchResultsFlags flags;
    flags.throw_on_error_ = throw_on_error;
    return transform_batch_items_or_throw(std::move(write_metadata_versions), stream_ids, flags);
}

VersionedItem LocalVersionedEngine::write_versioned_dataframe_internal(
        const StreamId& stream_id, const std::shared_ptr<InputFrame>& frame, bool prune_previous_versions,
        bool allow_sparse, bool validate_index
) {
    ARCTICDB_SAMPLE(WriteVersionedDataFrame, 0)
    ScopedGilRelease release_gil;
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: write_versioned_dataframe");
    // We don't need to load the latest live version unless dedup is enabled. If dedup is disabled, we only care about
    // the next version ID, which can save some IO traversing the version chain
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(
            store(), version_map(), stream_id, write_options_.de_duplication
    );
    return async_write_versioned_dataframe_internal(
                   stream_id, std::move(update_info), frame, prune_previous_versions, allow_sparse, validate_index
    )
            .get();
}

std::pair<VersionedItem, TimeseriesDescriptor> LocalVersionedEngine::restore_version(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    auto res = batch_restore_version_internal({stream_id}, {version_query});
    util::check(
            res.size() == 1,
            "Expected one result from restore version but there were {}. Please report this to ArcticDB team.",
            res.size()
    );
    return res.at(0);
}

VersionedItem LocalVersionedEngine::write_segment(
        const StreamId& stream_id, SegmentInMemory&& segment, bool prune_previous_versions, Slicing slicing
) {
    ARCTICDB_SAMPLE(WriteVersionedDataFrame, 0)
    util::check(
            segment.descriptor().id() == stream_id,
            "Stream_id does not match the one in the SegmentInMemory. Stream_id was {}, but SegmentInMemory had {}",
            stream_id,
            segment.descriptor().id()
    );
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: write individual segment");
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(
            store(), version_map(), stream_id, write_options_.de_duplication
    );
    ARCTICDB_DEBUG(
            log::version(),
            "write individual segment for stream_id: {} , version_id = {}",
            stream_id,
            update_info.next_version_id_
    );

    auto de_dup_map = get_de_dup_map(stream_id, update_info, write_options_);

    if (update_info.next_version_id_ == 0) {
        auto check_outcome = verify_symbol_key(stream_id, store());
        if (std::holds_alternative<Error>(check_outcome)) {
            std::get<Error>(check_outcome).throw_error();
        }
    }
    auto partial_key = IndexPartialKey(stream_id, update_info.next_version_id_);

    // TODO: do the segment splitting in parallel
    std::vector<SegmentInMemory> slices;
    switch (slicing) {
    case Slicing::NoSlicing:
        slices = std::vector<SegmentInMemory>({segment});
        break;
    case Slicing::RowSlicing:
        slices = segment.split(write_options_.segment_row_size, true);
        break;
    }

    TypedStreamVersion tsv{partial_key.id, partial_key.version_id, KeyType::TABLE_DATA};
    int64_t write_window = write_window_size();
    auto fut_slice_keys =
            folly::collect(folly::window(
                                   std::move(slices),
                                   [sink = store(),
                                    de_dup_map,
                                    index_desc = segment.descriptor().index(),
                                    tsv = std::move(tsv)](auto&& slice) {
                                       auto descriptor = std::make_shared<entity::StreamDescriptor>(slice.descriptor());
                                       ColRange column_slice = {
                                               arcticdb::pipelines::get_index_field_count(slice),
                                               slice.descriptor().field_count()
                                       };
                                       RowRange row_slice = {slice.offset(), slice.offset() + slice.row_count()};
                                       auto frame_slice = FrameSlice{descriptor, column_slice, row_slice};
                                       auto pkey = get_partial_key_for_segment_slice(index_desc, tsv, slice);
                                       auto ks = std::make_tuple(
                                               std::move(pkey),
                                               std::forward<decltype(slice)>(slice),
                                               std::move(frame_slice)
                                       );
                                       return sink->async_write(std::move(ks), de_dup_map);
                                   },
                                   write_window
                           ))
                    .via(&async::io_executor());

    auto index = stream::index_type_from_descriptor(segment.descriptor());

    // Create a TimeseriesDescriptor needed for the index key if segment doesn't already have one
    auto tsd = [&]() {
        if (!segment.has_index_descriptor()) {
            auto tsd = TimeseriesDescriptor();
            tsd.set_stream_descriptor(segment.descriptor());
            tsd.set_total_rows(segment.row_count());
            // The metadata has to describe the index the segment actually carries, otherwise a later append
            // disagrees with it about whether the index is stored as a column.
            arcticdb::proto::descriptors::NormalizationMetadata norm_meta;
            if (segment.descriptor().index().type() == IndexDescriptorImpl::Type::TIMESTAMP) {
                ensure_timeseries_norm_meta(norm_meta, stream_id);
            } else {
                ensure_rowcount_norm_meta(norm_meta, stream_id);
            }
            tsd.set_normalization_metadata(std::move(norm_meta));
            return tsd;
        } else {
            return segment.index_descriptor();
        }
    }();

    auto atom_key_fut =
            std::move(fut_slice_keys)
                    .thenValue([partial_key = std::move(partial_key),
                                sink = store(),
                                tsd = std::move(tsd),
                                index = std::move(index)](auto&& slice_keys) {
                        return index::write_index(
                                index, tsd, std::forward<decltype(slice_keys)>(slice_keys), partial_key, sink
                        );
                    });

    auto versioned_item = VersionedItem(std::move(atom_key_fut).get());

    if (cfg().symbol_list())
        symbol_list().add_symbol(store(), stream_id, versioned_item.key_.version_id());

    write_version_and_prune_previous(prune_previous_versions, versioned_item.key_, update_info.previous_index_key_);
    return versioned_item;
}

void LocalVersionedEngine::write_version_and_prune_previous(
        bool prune_previous_versions, const AtomKey& new_version, const std::optional<IndexTypeKey>& previous_key
) {
    if (prune_previous_versions) {
        auto pruned_indexes = version_map()->write_and_prune_previous(store(), new_version, previous_key);
        delete_unreferenced_pruned_indexes(std::move(pruned_indexes), new_version).get();
    } else {
        version_map()->write_version(store(), new_version, previous_key);
    }
}

folly::Future<VersionedItem> LocalVersionedEngine::write_index_key_to_version_map_async(
        const std::shared_ptr<VersionMap>& version_map, AtomKey&& index_key, UpdateInfo&& stream_update_info,
        bool prune_previous_versions, bool add_new_symbol = true
) {

    folly::Future<folly::Unit> write_version_fut;

    if (prune_previous_versions) {
        write_version_fut =
                async::submit_io_task(
                        WriteAndPrunePreviousTask{
                                store(), version_map, index_key, std::move(stream_update_info.previous_index_key_)
                        }
                )
                        .via(&async::cpu_executor())
                        .thenValue([this, index_key](std::vector<AtomKey>&& atom_key_vec) {
                            return delete_unreferenced_pruned_indexes(std::move(atom_key_vec), index_key);
                        });
    } else {
        write_version_fut = async::submit_io_task(
                WriteVersionTask{store(), version_map, index_key, stream_update_info.previous_index_key_}
        );
    }

    if (add_new_symbol) {
        write_version_fut =
                std::move(write_version_fut)
                        .thenValue([this,
                                    index_key_id = index_key.id(),
                                    reference_id = index_key.version_id(
                                    )](auto&&) { // Using .then and not using validating result from previous future
                                                 // will swallow exception from previous future
                            return async::submit_io_task(
                                    WriteSymbolTask(store(), symbol_list_ptr(), index_key_id, reference_id)
                            );
                        });
    }
    return std::move(write_version_fut).thenValue([index_key = std::move(index_key)](auto&&) mutable {
        return VersionedItem(std::move(index_key));
    });
}

folly::Future<std::vector<AtomKey>> LocalVersionedEngine::batch_write_internal(
        std::vector<VersionId>&& version_ids, const std::vector<StreamId>& stream_ids,
        std::vector<std::shared_ptr<pipelines::InputFrame>>&& frames,
        const std::vector<std::shared_ptr<DeDupMap>>& de_dup_maps, bool validate_index
) {
    ARCTICDB_SAMPLE(WriteDataFrame, 0)
    ARCTICDB_DEBUG(log::version(), "Batch writing {} dataframes", stream_ids.size());
    std::vector<folly::Future<std::vector<SliceAndKey>>> batch_futures;
    for (size_t idx = 0; idx < stream_ids.size(); idx++) {
        auto& frame = frames[idx];
        auto version_id = version_ids[idx];
        frame->set_bucketize_dynamic(write_options_.bucketize_dynamic);
        auto [partial_key, slicing_policy] =
                get_partial_key_and_slicing_policy(store(), write_options_, *frame, version_id, validate_index);
        auto fut_slice_keys =
                slice_and_write(frame, slicing_policy, std::move(partial_key), store(), de_dup_maps[idx], false);
        batch_futures.emplace_back(std::move(fut_slice_keys));
    }

    return folly::collectAll(batch_futures)
            .via(&async::cpu_executor())
            .thenValue([store = store()](std::vector<folly::Try<std::vector<SliceAndKey>>>&& batches) {
                return rollback_batches_on_quota_exceeded(std::move(batches), store);
            })
            .thenValue([store = store(),
                        frames = std::move(frames),
                        version_ids = std::move(version_ids)](std::vector<std::vector<SliceAndKey>>&& succeeded) {
                std::vector<folly::Future<AtomKey>> res;
                for (auto&& [idx, slice_keys] : folly::enumerate(std::move(succeeded))) {
                    const auto& frame = frames[idx];
                    auto partial_key = IndexPartialKey{frame->desc().id(), version_ids[idx]};
                    res.emplace_back(index::write_index(frame, std::move(slice_keys), partial_key, store));
                }

                return folly::collect(std::move(res));
            });
}

folly::Future<VersionedItem> LocalVersionedEngine::async_write_versioned_dataframe_internal(
        const StreamId& stream_id, UpdateInfo&& update_info, const std::shared_ptr<InputFrame>& frame,
        bool prune_previous_versions, bool allow_sparse, bool validate_index
) {
    const bool add_new_symbol_list_entry = !update_info.previous_index_key_.has_value() && cfg().symbol_list();
    auto de_dup_map = get_de_dup_map(stream_id, update_info, write_options_);
    ARCTICDB_DEBUG(
            log::version(),
            "write_versioned_dataframe for stream_id: {} , version_id = {}",
            stream_id,
            update_info.next_version_id_
    );
    return async_write_dataframe_impl(
                   store(),
                   update_info.next_version_id_,
                   frame,
                   write_options_,
                   de_dup_map,
                   allow_sparse,
                   validate_index
    )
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
            });
}

folly::Future<VersionedItem> LocalVersionedEngine::async_append_internal(
        const StreamId& stream_id, UpdateInfo&& update_info, const std::shared_ptr<InputFrame>& frame,
        const AppendOptions& append_options
) {
    const bool add_new_symbol_list_entry = !update_info.previous_index_key_.has_value() && cfg().symbol_list();
    auto index_key_fut = folly::Future<AtomKey>::makeEmpty();
    // It would be nice if upsert also sliced into more evenly sized segments at least when compact_data is true,
    // but also when it isn't. However, the read-modify-write pipeline is all built around the PipelineContext class
    // which assumes an existing version. Better if we just make the FixedSlicer smarter so that its logic is more like
    // ReslicingInfo
    if (update_info.previous_index_key_.has_value()) {
        if (append_options.compact_data) {
            auto compact_data_frame = std::make_optional<CompactDataFrame>(frame, append_options.validate_index);
            index_key_fut =
                    async_compact_data_impl(
                            store(), update_info, write_options_, write_options_.segment_row_size, compact_data_frame
                    )
                            .thenValueInline([](std::optional<AtomKey>&& opt_index_key) {
                                internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                                        opt_index_key.has_value(),
                                        "append with compact_data=true should always write a new version"
                                );
                                return *opt_index_key;
                            });
        } else {
            index_key_fut =
                    async_append_impl(store(), update_info, frame, write_options_, append_options.validate_index);
        }
    } else {
        missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
                append_options.upsert,
                "Cannot append to non-existent symbol {}. Using \"write_if_missing=True\" will create the symbol "
                "instead of throwing this exception.",
                stream_id
        );
        index_key_fut = async_write_dataframe_impl(
                store(),
                update_info.next_version_id_,
                frame,
                write_options_,
                std::make_shared<DeDupMap>(),
                false,
                append_options.validate_index
        );
    }
    return std::move(index_key_fut)
            .thenValue([this,
                        update_info = std::move(update_info),
                        prune_previous_versions = append_options.prune_previous_versions,
                        add_new_symbol_list_entry](AtomKey&& index_key) mutable {
                return write_index_key_to_version_map_async(
                        version_map(),
                        std::move(index_key),
                        std::move(update_info),
                        prune_previous_versions,
                        add_new_symbol_list_entry
                );
            });
}

folly::Future<VersionedItem> LocalVersionedEngine::async_update_internal(
        const StreamId& stream_id, UpdateInfo&& update_info, const UpdateQuery& query,
        const std::shared_ptr<InputFrame>& frame, bool upsert, bool dynamic_schema, bool prune_previous_versions
) {
    const bool add_new_symbol_list_entry = !update_info.previous_index_key_.has_value() && cfg().symbol_list();
    auto index_key_fut = folly::Future<AtomKey>::makeEmpty();
    if (update_info.previous_index_key_.has_value()) {
        // An update replaces a range of the symbol with what it was given.
        // With no rows and no date range there is no range to replace. We use async_write_metadata_impl to avoid
        // deleting the placeholder timestamp==0.
        const bool replaces_nothing = frame->empty() && !query.row_filter.has_value();
        index_key_fut = replaces_nothing
                                ? async_write_metadata_impl(store(), update_info, std::move(frame->user_meta))
                                : async_update_impl(store(), update_info, query, frame, write_options_, dynamic_schema);
    } else {
        missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
                upsert,
                "Cannot update non-existent symbol {}. Using \"upsert=True\" will create the symbol instead of "
                "throwing this exception.",
                stream_id
        );
        // Make a copy as we're possibly changing a flag here. dynamic_schema as an explicit argument to modification
        // methods are on the way out, remove when this is done
        auto write_options = write_options_;
        write_options.dynamic_schema |= dynamic_schema;
        index_key_fut = async_write_dataframe_impl(
                store(), update_info.next_version_id_, frame, write_options, std::make_shared<DeDupMap>(), false, true
        );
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
            });
}

folly::Future<VersionedItem> LocalVersionedEngine::async_write_versioned_metadata_internal(
        const StreamId& stream_id, UpdateInfo&& update_info,
        arcticdb::proto::descriptors::UserDefinedMetadata&& user_meta, bool prune_previous_versions
) {
    const bool add_new_symbol_list_entry = !update_info.previous_index_key_.has_value() && cfg().symbol_list();
    auto index_key_fut = folly::Future<AtomKey>::makeEmpty();
    if (update_info.previous_index_key_.has_value()) {
        index_key_fut = async_write_metadata_impl(store(), update_info, std::move(user_meta));
    } else {
        auto frame = pipelines::make_none_input_frame();
        frame->desc().set_id(stream_id);
        frame->user_meta = std::move(user_meta);
        index_key_fut = async_write_dataframe_impl(store(), update_info.next_version_id_, frame, write_options_);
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
            });
}

folly::Future<VersionedItem> LocalVersionedEngine::async_compact_data_internal(
        UpdateInfo&& update_info, uint64_t rows_per_segment, bool prune_previous_versions
) {
    return async_compact_data_impl(store(), update_info, write_options_, rows_per_segment)
            .thenValueInline(
                    [this, update_info = std::move(update_info), prune_previous_versions](auto&& opt_index_key
                    ) mutable -> folly::Future<VersionedItem> {
                        if (opt_index_key.has_value()) {
                            return write_index_key_to_version_map_async(
                                    version_map(),
                                    std::move(*opt_index_key),
                                    std::move(update_info),
                                    prune_previous_versions,
                                    false
                            );
                        } else {
                            // async_compact_data_impl returns nullopt if the data was already compacted, in which case
                            // the versioned item we return is for the existing version
                            return {std::move(*update_info.previous_index_key_)};
                        }
                    }
            );
}

folly::Future<VersionedItem> LocalVersionedEngine::async_rename_columns_arrow_compat_internal(
        UpdateInfo&& update_info, const std::optional<std::vector<std::string>>& index_columns,
        const bool prune_previous_versions
) {
    return async_rename_columns_arrow_compat_impl(store(), update_info, write_options_, index_columns)
            .thenValueInline(
                    [this, update_info = std::move(update_info), prune_previous_versions](auto&& opt_index_key
                    ) mutable -> folly::Future<VersionedItem> {
                        if (opt_index_key.has_value()) {
                            return write_index_key_to_version_map_async(
                                    version_map(),
                                    std::move(*opt_index_key),
                                    std::move(update_info),
                                    prune_previous_versions,
                                    false
                            );
                        } else {
                            // async_rename_columns_arrow_compat_impl returns nullopt if the data already had
                            // Arrow-compatible schema, in which case the  versioned item we return is for the existing
                            // version
                            return {std::move(*update_info.previous_index_key_)};
                        }
                    }
            );
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_write_versioned_dataframe_internal(
        const std::vector<StreamId>& stream_ids, std::vector<std::shared_ptr<pipelines::InputFrame>>&& frames,
        bool prune_previous_versions, bool validate_index, bool throw_on_error
) {
    ScopedGilRelease release_gil;
    check_for_duplicated_symbols(stream_ids, "write");

    auto update_info_futs = batch_get_next_version_id_and_optionally_latest_undeleted_version_async(
            store(), version_map(), stream_ids, write_options_.de_duplication
    );
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            stream_ids.size() == update_info_futs.size(), "stream_ids and update_info_futs must be of the same size"
    );
    std::vector<folly::Future<VersionedItem>> version_futures;
    for (auto&& update_info_fut : folly::enumerate(update_info_futs)) {
        auto idx = update_info_fut.index;
        version_futures.push_back(std::move(*update_info_fut)
                                          .thenValueInline([this,
                                                            &stream_id = stream_ids[idx],
                                                            frame = std::move(frames[idx]),
                                                            prune_previous_versions,
                                                            validate_index](UpdateInfo&& update_info) {
                                              return async_write_versioned_dataframe_internal(
                                                      stream_id,
                                                      std::move(update_info),
                                                      frame,
                                                      prune_previous_versions,
                                                      false,
                                                      validate_index
                                              );
                                          }));
    }
    auto write_versions = folly::collectAll(version_futures).get();
    TransformBatchResultsFlags flags;
    flags.throw_on_error_ = throw_on_error;
    return transform_batch_items_or_throw(std::move(write_versions), stream_ids, flags);
}

std::vector<std::variant<version_store::TombstoneVersionResult, DataError>> LocalVersionedEngine::batch_delete_internal(
        const std::vector<StreamId>& stream_ids, const std::vector<std::vector<VersionId>>& version_ids
) {
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            stream_ids.size() == version_ids.size(),
            "when calling batch_delete_internal, stream_ids and version_ids must have the same size"
    );

    if (stream_ids.empty()) {
        return {};
    }

    std::vector<std::unordered_set<VersionId>> version_sets;
    version_sets.reserve(version_ids.size());
    for (const auto& version_list : version_ids) {
        version_sets.emplace_back(version_list.begin(), version_list.end());
    }

    std::vector<folly::Future<version_store::TombstoneVersionResult>> futures;
    for (size_t i = 0; i < stream_ids.size(); ++i) {
        if (!version_sets[i].empty()) {
            futures.push_back(tombstone_versions_async(store(), version_map(), stream_ids[i], version_sets[i]));
        } else {
            futures.push_back(tombstone_all_async(store(), version_map(), stream_ids[i]));
        }
    }

    auto tombstone_results = folly::collectAll(futures).get();
    return transform_batch_items_or_throw<version_store::TombstoneVersionResult>(
            std::move(tombstone_results), stream_ids, TransformBatchResultsFlags{}
    );
}

std::vector<std::variant<folly::Unit, DataError>> LocalVersionedEngine::batch_delete_symbols_internal(
        const std::vector<std::pair<StreamId, VersionId>>& symbols_to_delete
) {
    std::vector<folly::Future<folly::Unit>> remove_symbol_tasks;
    std::vector<StreamId> stream_ids;

    for (const auto& [stream_id, latest_version] : symbols_to_delete) {
        stream_ids.push_back(stream_id);
        remove_symbol_tasks.push_back(
                async::submit_io_task(DeleteSymbolTask{store(), symbol_list_ptr(), stream_id, latest_version})
        );
    }
    auto remove_symbol_results = folly::collectAll(remove_symbol_tasks).get();
    return transform_batch_items_or_throw<folly::Unit>(
            std::move(remove_symbol_results), std::move(stream_ids), TransformBatchResultsFlags{}
    );
}

VersionedItem LocalVersionedEngine::append_internal(
        const StreamId& stream_id, const std::shared_ptr<InputFrame>& frame, const AppendOptions& append_options
) {
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    return async_append_internal(stream_id, std::move(update_info), frame, append_options).get();
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_append_internal(
        const std::vector<StreamId>& stream_ids, std::vector<std::shared_ptr<pipelines::InputFrame>>&& frames,
        const AppendOptions& append_options, bool throw_on_error
) {
    ScopedGilRelease release_gil;
    check_for_duplicated_symbols(stream_ids, "append");

    auto stream_update_info_futures =
            batch_get_next_version_id_and_optionally_latest_undeleted_version_async(store(), version_map(), stream_ids);
    std::vector<folly::Future<VersionedItem>> append_versions_futs;
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            stream_ids.size() == stream_update_info_futures.size(),
            "stream_ids and stream_update_info_futures must be of the same size"
    );
    for (const auto&& [idx, stream_update_info_fut] : folly::enumerate(stream_update_info_futures)) {
        append_versions_futs.push_back(
                std::move(stream_update_info_fut)
                        .via(&async::cpu_executor())
                        .thenValue([this, frame = std::move(frames[idx]), append_options, &stream_id = stream_ids[idx]](
                                           UpdateInfo&& update_info
                                   ) {
                            return async_append_internal(stream_id, std::move(update_info), frame, append_options);
                        })
        );
    }

    auto append_versions = folly::collectAll(append_versions_futs).get();
    TransformBatchResultsFlags flags;
    flags.throw_on_error_ = throw_on_error;
    // Missing index keys raise NoDataFoundException on compact_data path, but KeyNotFoundException on non-compact path
    // Setting this flag makes the exception bubbled up to the user the same in both cases
    flags.convert_no_data_found_to_key_not_found_ = append_options.compact_data;
    return transform_batch_items_or_throw(std::move(append_versions), stream_ids, flags);
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_update_internal(
        const std::vector<StreamId>& stream_ids, std::vector<std::shared_ptr<InputFrame>>&& frames,
        const std::vector<UpdateQuery>& update_queries, bool prune_previous_versions, bool upsert
) {
    ScopedGilRelease release_gil;
    check_for_duplicated_symbols(stream_ids, "update");

    auto stream_update_info_futures =
            batch_get_next_version_id_and_optionally_latest_undeleted_version_async(store(), version_map(), stream_ids);
    std::vector<folly::Future<VersionedItem>> update_versions_futs;
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            stream_ids.size() == stream_update_info_futures.size(),
            "stream_ids and stream_update_info_futures must be of the same size"
    );
    for (const auto&& [idx, stream_update_info_fut] : folly::enumerate(stream_update_info_futures)) {
        update_versions_futs.push_back(std::move(stream_update_info_fut)
                                               .via(&async::cpu_executor())
                                               .thenValue([this,
                                                           frame = std::move(frames[idx]),
                                                           &stream_id = stream_ids[idx],
                                                           update_query = update_queries[idx],
                                                           upsert,
                                                           prune_previous_versions](UpdateInfo&& update_info) {
                                                   return async_update_internal(
                                                           stream_id,
                                                           std::move(update_info),
                                                           update_query,
                                                           frame,
                                                           upsert,
                                                           write_options_.dynamic_schema,
                                                           prune_previous_versions
                                                   );
                                               }));
    }

    auto update_versions = collectAll(update_versions_futs).get();
    return transform_batch_items_or_throw(std::move(update_versions), stream_ids, TransformBatchResultsFlags{});
}

std::vector<std::pair<VersionedItem, TimeseriesDescriptor>> LocalVersionedEngine::batch_restore_version_internal(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    check_for_duplicated_symbols(stream_ids, "restore_version");
    auto previous = batch_get_latest_version_with_deletion_info(store(), version_map(), stream_ids, true);
    auto version_results =
            folly::collect(batch_get_versions_async(store(), version_map(), stream_ids, version_queries)).get();
    std::vector<std::optional<AtomKey>> versions_to_restore;
    versions_to_restore.reserve(version_results.size());
    for (const auto& version_result : version_results) {
        versions_to_restore.push_back(index_key_from_version_result(version_result));
    }

    std::vector<StreamId> symbols_with_missing_versions;
    for (const auto& [i, opt_key] : folly::enumerate(versions_to_restore)) {
        if (!opt_key) {
            symbols_with_missing_versions.push_back(stream_ids.at(i));
        }
    }

    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            symbols_with_missing_versions.empty(),
            "Could not find the requested versions for some symbols during restore_version. "
            "Symbols with missing versions [{}]",
            fmt::join(symbols_with_missing_versions, ",")
    );

    std::vector<folly::Future<std::pair<VersionedItem, TimeseriesDescriptor>>> fut_vec;
    for (const std::optional<AtomKey>& key : versions_to_restore) {
        auto prev_it = previous->find(key->id());
        auto maybe_prev = prev_it == std::end(*previous) ? std::nullopt
                                                         : std::make_optional<MaybeDeletedAtomKey>(prev_it->second);
        auto restore_fut =
                async::submit_io_task(AsyncRestoreVersionTask{store(), version_map(), key->id(), *key, maybe_prev});
        if (maybe_prev && maybe_prev->deleted) {
            // If we're restoring from a snapshot then the symbol may actually be deleted, and we need to add a
            // symbol list entry for it
            auto overall_fut =
                    std::move(restore_fut)
                            .via(&async::io_executor())
                            .thenValue([this](std::pair<VersionedItem, TimeseriesDescriptor>&& restore_result) {
                                WriteSymbolTask(store(),
                                symbol_list_ptr(),
                                restore_result.first.key_.id(),
                                restore_result.first.key_.version_id())();
                                return std::move(restore_result);
                            });
            fut_vec.push_back(std::move(overall_fut));
        } else {
            // Otherwise we cannot be restoring a deleted symbol so it must already have a symbol list entry
            fut_vec.push_back(std::move(restore_fut));
        }
    }

    return folly::collect(fut_vec).get();
}

VersionedItem LocalVersionedEngine::rename_columns_arrow_compat_internal(
        const StreamId& stream_id, const std::optional<std::vector<std::string>>& index_columns,
        const bool prune_previous_versions
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: rename_columns_arrow_compat");
    ScopedGilRelease release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            update_info.previous_index_key_.has_value(),
            "Cannot rename columns of non-existent symbol \"{}\".",
            stream_id
    );
    return async_rename_columns_arrow_compat_internal(std::move(update_info), index_columns, prune_previous_versions)
            .get();
}

} // namespace arcticdb::version_store
