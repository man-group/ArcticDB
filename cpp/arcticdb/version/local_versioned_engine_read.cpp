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
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/version/version_map_batch_methods.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/util/gil_release.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <pipeline/column_stats_filter.hpp>

namespace arcticdb::version_store {

namespace {
std::optional<VersionedItem> latest_version_to_read(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id
) {
    auto key = get_latest_undeleted_version(store, version_map, stream_id);
    if (!key) {
        ARCTICDB_DEBUG(log::version(), "get_latest_version didn't find version for stream_id: {}", stream_id);
        return std::nullopt;
    }
    return VersionedItem{std::move(*key)};
}

std::optional<VersionedItem> specific_version_to_read(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        SignedVersionId signed_version_id, const VersionQuery& version_query
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: get_specific_version");
    auto key = ::arcticdb::get_specific_version(store, version_map, stream_id, signed_version_id);
    if (key) {
        return VersionedItem{std::move(key.value())};
    } else if (std::get<SpecificVersionQuery>(version_query.content_).iterate_snapshots_if_tombstoned) {
        VersionId version_id;
        if (signed_version_id >= 0) {
            version_id = static_cast<VersionId>(signed_version_id);
        } else {
            auto [opt_latest_key, deleted] = ::arcticdb::get_latest_version(store, version_map, stream_id);
            if (opt_latest_key.has_value()) {
                auto opt_version_id = get_version_id_negative_index(opt_latest_key->version_id(), signed_version_id);
                if (opt_version_id.has_value()) {
                    version_id = *opt_version_id;
                } else {
                    return std::nullopt;
                }
            } else {
                return std::nullopt;
            }
        }
        ARCTICDB_DEBUG(
                log::version(), "Version {} for symbol {} is missing, checking snapshots:", version_id, stream_id
        );
        auto opt_index_key = find_index_key_in_snapshots(store, stream_id, version_id);
        if (opt_index_key.has_value()) {
            ARCTICDB_DEBUG(log::version(), "Found version {} for symbol {} in snapshot:", version_id, stream_id);
            return VersionedItem{std::move(*opt_index_key)};
        } else {
            ARCTICDB_DEBUG(
                    log::version(),
                    "get_specific_version: "
                    "version id not found for stream {} version {}",
                    stream_id,
                    version_id
            );
            return std::nullopt;
        }
    } else {
        return std::nullopt;
    }
}

std::optional<VersionedItem> version_at_time_to_read(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        timestamp as_of, const VersionQuery& version_query
) {

    auto index_key = load_index_key_from_time(store, version_map, stream_id, as_of);
    if (!index_key && std::get<TimestampVersionQuery>(version_query.content_).iterate_snapshots_if_tombstoned) {
        auto index_keys = get_index_keys_in_snapshots(store, stream_id);
        auto vector_index_keys = std::vector<AtomKey>(index_keys.begin(), index_keys.end());
        std::ranges::sort(vector_index_keys, std::greater{}, &AtomKey::creation_ts);
        index_key = get_index_key_from_time(as_of, vector_index_keys);
    }

    if (!index_key) {
        log::version().warn(
                "read_dataframe_timestamp: version id not found for stream {} timestamp {}", stream_id, as_of
        );
        return std::nullopt;
    }

    return VersionedItem(std::move(*index_key));
}

std::optional<VersionedItem> version_from_snapshot_to_read(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const SnapshotId& snap_name
) {
    auto opt_snapshot = get_snapshot(store, snap_name);
    if (!opt_snapshot) {
        throw storage::NoDataFoundException(snap_name);
    }
    // A snapshot will normally be in a ref key, but for old libraries it still needs to fall back to iteration of
    // atom keys.
    auto segment = opt_snapshot->second;
    for (size_t idx = 0; idx < segment.row_count(); idx++) {
        auto stream_index = read_key_row(segment, static_cast<ssize_t>(idx));
        if (stream_index.id() == stream_id) {
            return VersionedItem{std::move(stream_index)};
        }
    }
    ARCTICDB_DEBUG(log::version(), "read_snapshot: {} id not found for snapshot {}", stream_id, snap_name);
    return std::nullopt;
}
} // namespace

std::optional<VersionedItem> get_version_to_read(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        const VersionQuery& version_query
) {
    return util::variant_match(
            version_query.content_,
            [&](const SpecificVersionQuery& specific) {
                return specific_version_to_read(store, version_map, stream_id, specific.version_id_, version_query);
            },
            [&](const SnapshotVersionQuery& snapshot) {
                return version_from_snapshot_to_read(store, stream_id, snapshot.name_);
            },
            [&](const TimestampVersionQuery& timestamp) {
                return version_at_time_to_read(store, version_map, stream_id, timestamp.timestamp_, version_query);
            },
            [](const std::shared_ptr<PreloadedIndexQuery>&) {
                util::raise_rte("get_version_to_read shouldn't be called with PreloadedIndexQuery input");
                // Avoid control reaches end of non-void function style compilation errors
                return std::optional<VersionedItem>();
            },
            [&](const std::monostate&) { return latest_version_to_read(store, version_map, stream_id); }
    );
}

std::optional<VersionedItem> LocalVersionedEngine::get_latest_version(const StreamId& stream_id) {
    return latest_version_to_read(store(), version_map(), stream_id);
}

std::optional<VersionedItem> LocalVersionedEngine::get_specific_version(
        const StreamId& stream_id, SignedVersionId signed_version_id, const VersionQuery& version_query
) {
    return specific_version_to_read(store(), version_map(), stream_id, signed_version_id, version_query);
}

std::optional<VersionedItem> LocalVersionedEngine::get_version_at_time(
        const StreamId& stream_id, timestamp as_of, const VersionQuery& version_query
) {
    return version_at_time_to_read(store(), version_map(), stream_id, as_of, version_query);
}

std::optional<VersionedItem> LocalVersionedEngine::get_version_from_snapshot(
        const StreamId& stream_id, const SnapshotId& snap_name
) {
    return version_from_snapshot_to_read(store(), stream_id, snap_name);
}

std::optional<VersionedItem> LocalVersionedEngine::get_version_to_read(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    return version_store::get_version_to_read(store(), version_map(), stream_id, version_query);
}

IndexRange LocalVersionedEngine::get_index_range(const StreamId& stream_id, const VersionQuery& version_query) {
    auto version = get_version_to_read(stream_id, version_query);
    if (!version)
        return unspecified_range();

    return index::get_index_segment_range(version->key_, store());
}

static VersionIdentifier get_version_identifier(
        const StreamId& stream_id, const VersionQuery& version_query, const ReadOptions& read_options,
        const std::optional<VersionedItem>& version
) {
    if (!version) {
        if (opt_false(read_options.incompletes())) {
            log::version().warn("No index: Key not found for {}, will attempt to use incomplete segments.", stream_id);
            return stream_id;
        } else {
            missing_data::raise<ErrorCode::E_NO_SUCH_VERSION>(
                    "read_dataframe_version: version matching query '{}' not found for symbol '{}'",
                    version_query,
                    stream_id
            );
        }
    }
    return *version;
}

namespace {

// Build table information from an index already available in memory.
// This function does not perform any storage reads.
// The index segment is not attached: callers that need it move or clone it in themselves
DescriptorItem descriptor_from_index(AtomKey&& key, const SegmentInMemory& segment) {
    // Copy the table's schema and normalization information, when present
    std::optional<TimeseriesDescriptor> timeseries_descriptor;
    if (segment.has_index_descriptor()) {
        timeseries_descriptor.emplace(segment.index_descriptor());
    }

    // These remain empty for indexes that do not contain timestamps
    std::optional<timestamp> start_index;
    std::optional<timestamp> end_index;

    if (segment.row_count() > 0) {
        // Read the first stored slice's start timestamp
        const auto& start_index_column = segment.column(util::lossless_cast<size_t>(index::Fields::start_index));
        entity::details::visit_type(
                start_index_column.type().data_type(),
                [&start_index_column, &start_index](auto column_desc_tag) {
                    using type_info = ScalarTypeInfo<decltype(column_desc_tag)>;
                    if constexpr (is_time_type(type_info::data_type)) {
                        start_index = start_index_column.template scalar_at<timestamp>(0);
                    }
                }
        );

        // Read the last stored slice's end timestamp
        const auto& end_index_column = segment.column(util::lossless_cast<size_t>(index::Fields::end_index));
        entity::details::visit_type(
                end_index_column.type().data_type(),
                [&end_index_column, &end_index, row_count = segment.row_count()](auto column_desc_tag) {
                    using type_info = ScalarTypeInfo<decltype(column_desc_tag)>;
                    if constexpr (is_time_type(type_info::data_type)) {
                        // -1 as the end timestamp in the data keys is one nanosecond greater than the last
                        // value in the index column
                        const auto last_row = static_cast<position_t>(row_count - 1);
                        end_index = *end_index_column.template scalar_at<timestamp>(last_row) - 1;
                    }
                }
        );
    }

    // The key identifies the symbol and its exact version
    return DescriptorItem{std::move(key), start_index, end_index, std::move(timeseries_descriptor)};
}

// Prepare an already-loaded index for one read.
// Give each read its own working copy so the original index can be reused
VersionIdentifier index_information_for_preloaded_index(
        const std::shared_ptr<PreloadedIndexQuery>& preloaded_index, const std::shared_ptr<ReadQuery>& read_query
) {
    std::optional<ColumnStatsSource> column_stats;

    // Keep any statistics that were loaded with the index
    if (preloaded_index->column_stats_seg_) {
        column_stats.emplace(
                ColumnStatsSource{preloaded_index->column_stats_seg_, ColumnStatsQueryMetadata(read_query->clauses_)}
        );
    }

    // Copy the index segment before processing it.
    // Do not consume or change the original preloaded index
    return std::make_shared<IndexInformation>(
            std::pair{preloaded_index->index_key_, preloaded_index->index_seg_.clone()}, std::move(column_stats)
    );
}

// Turn one batch_get_versions_async result into the identifier the read pipeline needs
VersionIdentifier version_identifier_from_result(
        VersionQueryResult&& version_result, const StreamId& stream_id, const VersionQuery& version_query,
        const ReadOptions& read_options, const std::shared_ptr<ReadQuery>& read_query
) {
    return util::variant_match(
            std::move(version_result),
            [&](const std::shared_ptr<PreloadedIndexQuery>& preloaded_index) -> VersionIdentifier {
                return index_information_for_preloaded_index(preloaded_index, read_query);
            },
            [&](AtomKey&& index_key) -> VersionIdentifier {
                return get_version_identifier(
                        stream_id, version_query, read_options, std::make_optional<VersionedItem>(std::move(index_key))
                );
            },
            [&](std::monostate) -> VersionIdentifier {
                return get_version_identifier(stream_id, version_query, read_options, std::nullopt);
            }
    );
}
} // namespace

ReadVersionWithNodesOutput LocalVersionedEngine::read_dataframe_version_internal(
        const StreamId& stream_id, const VersionQuery& version_query, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, std::shared_ptr<std::any> handler_data
) {
    ScopedGilRelease release_gil;
    const auto identifier = util::variant_match(
            version_query.content_,

            // Run this branch when the selector contains a preloaded index
            [&](const std::shared_ptr<PreloadedIndexQuery>& preloaded_index_query) -> VersionIdentifier {
                // Prepare the saved index without looking it up again
                return index_information_for_preloaded_index(preloaded_index_query, read_query);
            },

            // Run this branch for ordinary selectors, such as latest or version 0
            [&](const auto&) -> VersionIdentifier {
                auto version = get_version_to_read(stream_id, version_query);
                return get_version_identifier(stream_id, version_query, read_options, version);
            }
    );

    auto root_result = read_frame_for_version(store(), identifier, read_query, read_options, handler_data).get();
    auto& keys = root_result.frame_and_descriptor_.keys_;
    if (keys.empty()) {
        return {std::move(root_result), {}};
    } else {
        std::vector<folly::Future<ReadVersionOutput>> node_futures;
        node_futures.reserve(keys.size());
        for (const auto& key : keys) {
            node_futures.emplace_back(read_frame_for_version(store(), key, read_query, read_options, handler_data));
        }
        auto node_trys = folly::collectAll(node_futures).get();
        std::vector<ReadVersionOutput> node_results;
        node_results.reserve(node_trys.size());
        std::transform(
                std::make_move_iterator(node_trys.begin()),
                std::make_move_iterator(node_trys.end()),
                std::back_inserter(node_results),
                [](auto&& try_result) { return std::forward<decltype(try_result)>(try_result).value(); }
        );
        return {std::move(root_result), std::move(node_results)};
    }
}

folly::Future<DescriptorItem> LocalVersionedEngine::get_descriptor(AtomKey&& k, bool include_index_segment) {
    const auto key = std::move(k);

    // Ordinary queries still fetch the index from storage
    auto index_future = store()->read(key);

    // Column statistics are optional
    auto column_stats_future = folly::makeFuture<std::shared_ptr<Segment>>(std::shared_ptr<Segment>{});
    if (include_index_segment && is_column_stats_enabled()) {
        auto column_stats_key = index_key_to_column_stats_key(key);
        storage::ReadKeyOpts stats_read_opts{.dont_warn_about_missing_key = true};
        column_stats_future =
                store()->read_compressed(column_stats_key, stats_read_opts)
                        .thenValueInline([](storage::KeySegmentPair&& key_seg) -> std::shared_ptr<Segment> {
                            return key_seg.segment_ptr();
                        });
    }

    return folly::collectAll(std::move(index_future), std::move(column_stats_future))
            .via(&async::io_executor())
            .thenValue([include_index_segment](auto&& results) -> DescriptorItem {
                auto& [index_try, column_stats_try] = results;
                auto key_seg_pair = std::move(index_try).value();
                auto key = to_atom(std::move(key_seg_pair.first));
                auto segment = std::move(key_seg_pair.second);

                // Share descriptor construction with the preloaded path
                auto descriptor = descriptor_from_index(std::move(key), segment);
                if (include_index_segment) {
                    // This segment was just read from storage, so hand it over without a clone
                    descriptor.index_segment_ = std::move(segment);
                    // Unavailable statistics do not prevent descriptor retrieval
                    if (!column_stats_try.hasException()) {
                        descriptor.column_stats_segment_ = std::move(column_stats_try).value();
                    }
                }
                return descriptor;
            });
}

folly::Future<DescriptorItem> LocalVersionedEngine::get_descriptor_async(
        folly::Future<VersionQueryResult>&& version_result_fut, const StreamId& stream_id,
        const VersionQuery& version_query
) {
    return std::move(version_result_fut)
            .thenValue(
                    [this, &stream_id, &version_query](VersionQueryResult&& version_result
                    ) -> folly::Future<DescriptorItem> {
                        return util::variant_match(
                                std::move(version_result),
                                [&](std::monostate) -> folly::Future<DescriptorItem> {
                                    missing_data::raise<ErrorCode::E_NO_SUCH_VERSION>(
                                            "Unable to retrieve descriptor data. {}@{}: version not found",
                                            stream_id,
                                            version_query
                                    );
                                },
                                [this](AtomKey&& index_key) -> folly::Future<DescriptorItem> {
                                    return get_descriptor(std::move(index_key));
                                },
                                [](const std::shared_ptr<PreloadedIndexQuery>& preloaded_index
                                ) -> folly::Future<DescriptorItem> {
                                    // Batch descriptors do not include the index segment, so nothing is cloned
                                    auto index_key = preloaded_index->index_key_;
                                    return folly::makeFuture(
                                            descriptor_from_index(std::move(index_key), preloaded_index->index_seg_)
                                    );
                                }
                        );
                    }
            )
            .via(&async::cpu_executor());
}

DescriptorItem LocalVersionedEngine::read_descriptor_internal(
        const StreamId& stream_id, const VersionQuery& version_query, bool include_index_segment
) {
    ARCTICDB_SAMPLE(ReadDescriptor, 0)

    // A VersionQuery can contain an ordinary selector or an already-loaded index
    if (const auto* preloaded = std::get_if<std::shared_ptr<PreloadedIndexQuery>>(&version_query.content_)) {
        util::check(*preloaded != nullptr, "Missing preloaded index for symbol {}", stream_id);
        util::check(
                (*preloaded)->index_key_.id() == stream_id,
                "Preloaded index belongs to a different symbol than {}",
                stream_id
        );

        // Reuse the loaded version without another version or index lookup
        auto index_key = (*preloaded)->index_key_;
        auto descriptor = descriptor_from_index(std::move(index_key), (*preloaded)->index_seg_);
        if (include_index_segment) {
            // Clone the segment so the returned descriptor does not expose the
            // cached segment as a mutable working copy
            descriptor.index_segment_ = (*preloaded)->index_seg_.clone();
            descriptor.column_stats_segment_ = (*preloaded)->column_stats_seg_;
        }
        return descriptor;
    }

    // Ordinary selectors keep the existing version-resolution path
    auto version = get_version_to_read(stream_id, version_query);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            version.has_value(),
            "Unable to retrieve descriptor data. {}@{}: version not found",
            stream_id,
            version_query
    );
    return get_descriptor(std::move(version->key_), include_index_segment).get();
}

std::vector<std::variant<DescriptorItem, DataError>> LocalVersionedEngine::batch_read_descriptor_internal(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        const BatchReadOptions& batch_read_options
) {
    auto version_result_futs = batch_get_versions_async(store(), version_map(), stream_ids, version_queries);
    std::vector<folly::Future<DescriptorItem>> descriptor_futures;
    for (auto&& [idx, version_result_fut] : folly::enumerate(version_result_futs)) {
        descriptor_futures.emplace_back(
                get_descriptor_async(std::move(version_result_fut), stream_ids[idx], version_queries[idx])
        );
    }
    auto descriptors = folly::collectAll(descriptor_futures).get();
    TransformBatchResultsFlags flags;
    flags.throw_on_error_ = batch_read_options.batch_throw_on_error();
    return transform_batch_items_or_throw(std::move(descriptors), stream_ids, flags, version_queries);
}

std::vector<std::variant<ReadVersionWithNodesOutput, DataError>> LocalVersionedEngine::batch_read_internal(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        std::vector<std::shared_ptr<ReadQuery>>& read_queries, const BatchReadOptions& batch_read_options,
        std::shared_ptr<std::any> handler_data // NOLINT(performance-unnecessary-value-param)
) {
    ScopedGilRelease release_gil;
    if (stream_ids.empty()) {
        return {};
    }

    // Look up versions only for requests without a loaded index
    auto version_result_futs = batch_get_versions_async(store(), version_map(), stream_ids, version_queries);

    std::vector<folly::Future<ReadVersionWithNodesOutput>> read_versions_futs;

    const auto max_batch_size = ConfigsMap::instance()->get_int("BatchRead.MaxConcurrency", 50);
    ARCTICDB_RUNTIME_DEBUG(log::inmem(), "Running batch read with a maximum concurrency of {}", max_batch_size);
    std::vector<folly::Try<ReadVersionWithNodesOutput>> all_results;
    all_results.reserve(version_result_futs.size());
    size_t batch_count = 0UL;
    for (auto idx = 0UL; idx < version_result_futs.size(); ++idx) {
        read_versions_futs.emplace_back(
                std::move(version_result_futs[idx])
                        .thenValue([store = store(),
                                    idx,
                                    &stream_ids,
                                    &version_queries,
                                    read_query =
                                            read_queries.empty() ? std::make_shared<ReadQuery>() : read_queries[idx],
                                    read_options = batch_read_options.at(idx),
                                    handler_data](VersionQueryResult&& version_result) {
                            // Choose the index information for this request
                            auto version_info = version_identifier_from_result(
                                    std::move(version_result),
                                    stream_ids[idx],
                                    version_queries[idx],
                                    read_options,
                                    read_query
                            );

                            // Start reading data using the selected index
                            return read_frame_for_version(store, version_info, read_query, read_options, handler_data);
                        })

                        .thenValue([this,
                                    read_query =
                                            read_queries.empty() ? std::make_shared<ReadQuery>() : read_queries[idx],
                                    read_options = batch_read_options.at(idx),
                                    handler_data](ReadVersionOutput&& result) {
                            auto& keys = result.frame_and_descriptor_.keys_;
                            if (keys.empty()) {
                                return folly::makeFuture(ReadVersionWithNodesOutput{std::move(result), {}});
                            } else {
                                std::vector<folly::Future<ReadVersionOutput>> node_futures;
                                node_futures.reserve(keys.size());
                                for (const auto& key : keys) {
                                    node_futures.emplace_back(
                                            read_frame_for_version(store(), key, read_query, read_options, handler_data)
                                    );
                                }
                                return folly::collectAll(std::move(node_futures))
                                        .via(&async::cpu_executor())
                                        .thenValue([result = std::move(result)](auto&& node_tries) mutable {
                                            std::vector<ReadVersionOutput> node_results;
                                            node_results.reserve(node_tries.size());
                                            for (auto& try_result : node_tries) {
                                                node_results.push_back(std::move(try_result).value());
                                            }
                                            return ReadVersionWithNodesOutput{
                                                    std::move(result), std::move(node_results)
                                            };
                                        });
                            }
                        })
        );
        if (++batch_count == static_cast<size_t>(max_batch_size)) {
            auto read_versions = folly::collectAll(read_versions_futs).get();
            all_results.insert(
                    all_results.end(),
                    std::make_move_iterator(read_versions.begin()),
                    std::make_move_iterator(read_versions.end())
            );
            read_versions_futs.clear();
            batch_count = 0UL;
        }
    }

    if (!read_versions_futs.empty()) {
        auto read_versions = folly::collectAll(read_versions_futs).get();
        all_results.insert(
                all_results.end(),
                std::make_move_iterator(read_versions.begin()),
                std::make_move_iterator(read_versions.end())
        );
    }

    TransformBatchResultsFlags flags;
    flags.convert_no_data_found_to_key_not_found_ = true;
    flags.throw_on_error_ = batch_read_options.batch_throw_on_error();
    return transform_batch_items_or_throw(std::move(all_results), stream_ids, flags, version_queries);
}

static auto unpack_symbol_processing_results(std::vector<SymbolProcessingResult>&& symbol_processing_results) {
    std::vector<FrameSchema> input_schemas;
    std::vector<std::vector<EntityId>> entity_ids;
    auto res_versioned_items = std::make_shared<std::vector<VersionedItem>>();
    auto res_metadatas = std::make_shared<std::vector<arcticdb::proto::descriptors::UserDefinedMetadata>>();
    input_schemas.reserve(symbol_processing_results.size());
    entity_ids.reserve(symbol_processing_results.size());
    res_versioned_items->reserve(symbol_processing_results.size());
    res_metadatas->reserve(symbol_processing_results.size());
    for (auto& symbol_processing_result : symbol_processing_results) {
        input_schemas.emplace_back(std::move(symbol_processing_result.output_schema_));
        entity_ids.emplace_back(std::move(symbol_processing_result.entity_ids_));
        res_versioned_items->emplace_back(std::move(symbol_processing_result.versioned_item_));
        res_metadatas->emplace_back(std::move(symbol_processing_result.metadata_));
    }
    return std::make_tuple(
            std::move(input_schemas), std::move(entity_ids), std::move(res_versioned_items), std::move(res_metadatas)
    );
}

static std::shared_ptr<PipelineContext> setup_join_pipeline_context(
        std::vector<FrameSchema>&& input_schemas, const std::vector<std::shared_ptr<Clause>>& clauses
) {
    auto output_schema = modify_schema(clauses.front()->join_schemas(std::move(input_schemas)), clauses);
    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->set_output_schema(std::move(output_schema));
    return pipeline_context;
}

MultiSymbolReadOutput LocalVersionedEngine::batch_read_and_join_internal(
        std::shared_ptr<std::vector<StreamId>> stream_ids,          // NOLINT(performance-unnecessary-value-param)
        std::shared_ptr<std::vector<VersionQuery>> version_queries, // NOLINT(performance-unnecessary-value-param)
        std::vector<std::shared_ptr<ReadQuery>>& read_queries, const ReadOptions& read_options,
        std::vector<std::shared_ptr<Clause>>&& clauses, std::shared_ptr<std::any> handler_data
) {
    ScopedGilRelease release_gil;
    util::check(!clauses.empty(), "Cannot join with no joining clause provided");
    clauses = plan_query(std::move(clauses));
    // Reuse loaded indexes and resolve only the remaining requests
    auto version_result_futs = batch_get_versions_async(store(), version_map(), *stream_ids, *version_queries);
    std::vector<folly::Future<SymbolProcessingResult>> symbol_processing_result_futs;
    symbol_processing_result_futs.reserve(version_result_futs.size());
    auto component_manager = std::make_shared<ComponentManager>();
    for (auto&& [idx, version_result_fut] : folly::enumerate(version_result_futs)) {
        symbol_processing_result_futs.emplace_back(
                std::move(version_result_fut)
                        .thenValue([store = store(),
                                    stream_ids,
                                    version_queries,
                                    read_query =
                                            read_queries.empty() ? std::make_shared<ReadQuery>() : read_queries[idx],
                                    idx,
                                    read_options,
                                    component_manager](VersionQueryResult&& version_result) {
                            // Choose the index for this input symbol
                            auto version_info = version_identifier_from_result(
                                    std::move(version_result),
                                    (*stream_ids)[idx],
                                    (*version_queries)[idx],
                                    read_options,
                                    read_query
                            );

                            return read_and_process(store, version_info, read_query, read_options, component_manager);
                        })
        );
    }
    for (auto& clause : clauses) {
        clause->set_component_manager(component_manager);
    }
    auto clauses_ptr = std::make_shared<std::vector<std::shared_ptr<Clause>>>(std::move(clauses));
    return folly::collect(symbol_processing_result_futs)
            .via(&async::io_executor())
            .thenValueInline([this,
                              handler_data = std::move(handler_data),
                              clauses_ptr,
                              component_manager,
                              read_options](std::vector<SymbolProcessingResult>&& symbol_processing_results) {
                auto [input_schemas, entity_ids, res_versioned_items, res_metadatas] =
                        unpack_symbol_processing_results(std::move(symbol_processing_results));
                auto pipeline_context = setup_join_pipeline_context(std::move(input_schemas), *clauses_ptr);
                auto modified_read_options =
                        modify_read_options_from_norm_meta(pipeline_context->output_normalization(), read_options);
                return schedule_remaining_iterations(std::move(entity_ids), clauses_ptr)
                        .thenValueInline([component_manager](std::vector<EntityId>&& processed_entity_ids) {
                            auto proc = gather_entities<
                                    std::shared_ptr<SegmentInMemory>,
                                    std::shared_ptr<RowRange>,
                                    std::shared_ptr<ColRange>>(*component_manager, processed_entity_ids);
                            return collect_segments(std::move(proc));
                        })
                        .thenValueInline([store = store(), handler_data, pipeline_context, modified_read_options](
                                                 std::vector<SliceAndKey>&& slice_and_keys
                                         ) {
                            return prepare_output_frame(
                                    std::move(slice_and_keys),
                                    pipeline_context,
                                    store,
                                    modified_read_options,
                                    handler_data
                            );
                        })
                        .thenValueInline([handler_data,
                                          pipeline_context,
                                          res_versioned_items,
                                          res_metadatas,
                                          modified_read_options](SegmentInMemory&& frame) mutable {
                            // Needed to force our usual backfilling behaviour when columns have been outer-joined and
                            // some are not present in all input symbols
                            // modified_read_options might be a shallow copy of the input read_options, so clone again
                            // here
                            ReadOptions read_options_with_dynamic_schema = modified_read_options.clone();
                            read_options_with_dynamic_schema.set_dynamic_schema(true);
                            return reduce_and_fix_columns(
                                           pipeline_context, frame, read_options_with_dynamic_schema, handler_data
                            )
                                    .thenValueInline([pipeline_context,
                                                      frame,
                                                      res_versioned_items,
                                                      res_metadatas](auto&&) mutable {
                                        return MultiSymbolReadOutput{
                                                std::move(*res_versioned_items),
                                                std::move(*res_metadatas),
                                                {frame,
                                                 timeseries_descriptor_from_pipeline_context(
                                                         pipeline_context, {}, pipeline_context->bucketize_dynamic_
                                                 ),
                                                 {}}
                                        };
                                    });
                        });
            })
            .get();
}

timestamp LocalVersionedEngine::get_update_time_internal(const StreamId& stream_id, const VersionQuery& version_query) {
    auto version = get_version_to_read(stream_id, version_query);
    if (!version)
        throw storage::NoDataFoundException(fmt::format("get_update_time: version not found for symbol", stream_id));
    return version->key_.creation_ts();
}

std::vector<timestamp> LocalVersionedEngine::batch_get_update_times(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    util::check(
            stream_ids.size() == version_queries.size(),
            "Symbol vs version query size mismatch: {} != {}",
            stream_ids.size(),
            version_queries.size()
    );
    std::vector<timestamp> results;
    for (const auto& stream_id : folly::enumerate(stream_ids)) {
        const auto& query = version_queries[stream_id.index];
        results.emplace_back(get_update_time_internal(*stream_id, query));
    }
    return results;
}

struct WarnVersionTypeNotHandled {
    bool warned = false;

    void warn(const StreamId& stream_id) {
        if (!warned) {
            log::version().warn(
                    "Only exact version numbers are supported when using add_to_snapshot calls."
                    "The queries passed for '{}', etc. are ignored and the latest versions will be used!",
                    stream_id
            );
            warned = true;
        }
    }
};

static std::map<StreamId, VersionVectorType> get_multiple_sym_versions_from_query(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    std::map<StreamId, VersionVectorType> sym_versions;
    WarnVersionTypeNotHandled warner;

    for (const auto& stream_id : folly::enumerate(stream_ids)) {
        const auto& query = version_queries[stream_id.index].content_;

        if (!std::holds_alternative<SpecificVersionQuery>(query)) {
            warner.warn(*stream_id);
            continue;
        }

        const auto version_id = std::get<SpecificVersionQuery>(query).version_id_;

        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                version_id >= 0,
                "Negative version numbers are not supported in add_to_snapshot. Got version {} for symbol '{}'",
                version_id,
                *stream_id
        );

        sym_versions[*stream_id].emplace_back(version_id);
    }
    return sym_versions;
}

SpecificAndLatestVersionKeys LocalVersionedEngine::get_stream_index_map(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    std::shared_ptr<std::unordered_map<StreamId, AtomKey>> latest_versions;
    std::shared_ptr<std::unordered_map<StreamId, AtomKey>> specific_versions;
    if (!version_queries.empty()) {
        auto multi_sym_versions = get_multiple_sym_versions_from_query(stream_ids, version_queries);

        auto symbol_with_more_than_one_version =
                std::ranges::find_if(multi_sym_versions, [](const auto& pair) { return pair.second.size() > 1; });

        if (symbol_with_more_than_one_version != multi_sym_versions.end()) {
            auto stream_id = symbol_with_more_than_one_version->first;
            user_input::raise<ErrorCode::E_INVALID_USER_ARGUMENT>(
                    "Only one version per symbol is allowed in snapshots. Symbol '{}' appears more than once", stream_id
            );
        }

        std::map<StreamId, VersionId> sym_versions;
        for (const auto& [symbol, versions] : multi_sym_versions) {
            sym_versions[symbol] = versions.front();
        }

        auto result = batch_get_specific_version(
                store(),
                version_map(),
                sym_versions,
                BatchGetVersionOption::LIVE_AND_TOMBSTONED_VER_REF_IN_OTHER_SNAPSHOT
        );
        specific_versions = std::make_shared<std::unordered_map<StreamId, AtomKey>>(std::move(result.found));

        if (!result.rejected.empty()) {
            auto rejected_strs = util::reserve_vector<std::string>(result.rejected.size());
            for (const auto& [symbol, version] : result.rejected) {
                rejected_strs.push_back(fmt::format("{}:{}", symbol, version));
            }
            missing_data::raise<ErrorCode::E_NO_SUCH_VERSION>(
                    "add_to_snapshot: the following versions have been deleted "
                    "and are not preserved in any other snapshot: {}",
                    fmt::join(rejected_strs, ", ")
            );
        }
        std::vector<StreamId> latest_ids;
        std::ranges::copy_if(stream_ids, std::back_inserter(latest_ids), [&sym_versions](const auto& key) {
            return sym_versions.find(key) == std::end(sym_versions);
        });
        latest_versions = batch_get_latest_version(store(), version_map(), latest_ids, false);
    } else {
        specific_versions = std::make_shared<std::unordered_map<StreamId, AtomKey>>();
        latest_versions = batch_get_latest_version(store(), version_map(), stream_ids, false);
    }

    return std::make_pair(specific_versions, latest_versions);
}

folly::Future<std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>>> LocalVersionedEngine::
        get_metadata(std::optional<AtomKey>&& key) {
    if (key.has_value()) {
        return store()->read_metadata(key.value());
    } else {
        return folly::makeFuture(std::make_pair(std::nullopt, std::nullopt));
    }
}

folly::Future<std::pair<VariantKey, std::optional<google::protobuf::Any>>> LocalVersionedEngine::get_metadata_async(
        folly::Future<VersionQueryResult>&& version_result_fut, const StreamId& stream_id,
        const VersionQuery& version_query
) {
    return std::move(version_result_fut)
            .thenValue([this, &stream_id, &version_query](const VersionQueryResult& version_result) {
                // Metadata is read through the index key, whether or not the index was preloaded
                auto opt_index_key = index_key_from_version_result(version_result);
                missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
                        opt_index_key.has_value(),
                        "Unable to retrieve  metadata. {}@{}: version not found",
                        stream_id,
                        version_query
                );
                return get_metadata(std::move(opt_index_key));
            })
            .thenValue([](auto&& metadata) {
                auto&& [opt_key, meta_proto] = metadata;
                return std::make_pair(std::move(*opt_key), std::move(meta_proto));
            });
}

std::vector<std::variant<std::pair<VariantKey, std::optional<google::protobuf::Any>>, DataError>> LocalVersionedEngine::
        batch_read_metadata_internal(
                const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
                const BatchReadOptions& batch_read_options
        ) {
    auto version_result_futs = batch_get_versions_async(store(), version_map(), stream_ids, version_queries);
    std::vector<folly::Future<std::pair<VariantKey, std::optional<google::protobuf::Any>>>> metadata_futures;
    for (auto&& [idx, version_result_fut] : folly::enumerate(version_result_futs)) {
        metadata_futures.emplace_back(
                get_metadata_async(std::move(version_result_fut), stream_ids[idx], version_queries[idx])
        );
    }

    auto metadatas = folly::collectAll(metadata_futures).get();
    // For legacy reason read_metadata_batch is not throwing if the symbol is missing
    TransformBatchResultsFlags flags;
    flags.throw_on_missing_symbol_ = false;
    flags.throw_on_error_ = batch_read_options.batch_throw_on_error();
    return transform_batch_items_or_throw(std::move(metadatas), stream_ids, flags, version_queries);
}

std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>> LocalVersionedEngine::read_metadata_internal(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    auto version = get_version_to_read(stream_id, version_query);
    std::optional<AtomKey> key = version.has_value() ? std::make_optional<AtomKey>(version->key_) : std::nullopt;
    return get_metadata(std::move(key)).get();
}

} // namespace arcticdb::version_store
