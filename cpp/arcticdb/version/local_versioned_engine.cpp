/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <algorithm>
#include <arcticdb/version/local_versioned_engine.hpp>
#include <arcticdb/async/async_store.hpp>
#include <arcticdb/codec/default_codecs.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/storage/storage.hpp>
#include <arcticdb/storage/storage_options.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/stream/stream_sink.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/util/storage_lock.hpp>
#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/version/version_map_batch_methods.hpp>
#include <arcticdb/util/container_filter_wrapper.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/util/exception_utils.hpp>
#include <pipeline/column_stats_filter.hpp>

namespace {
using namespace arcticdb;
bool is_valid_merge_strategy(const arcticdb::MergeStrategy& strategy) {
    return strategy.update_only() || strategy.update_and_insert() || strategy.insert_only();
}

void check_for_duplicated_symbols(const std::vector<StreamId>& stream_ids, std::string_view method) {
    std::unordered_set<StreamId> unique_stream_ids;
    std::vector<StreamId> non_unique_stream_ids;
    unique_stream_ids.reserve(stream_ids.size());
    for (const auto& stream_id : stream_ids) {
        if (!unique_stream_ids.emplace(stream_id).second) {
            non_unique_stream_ids.emplace_back(stream_id);
        }
    }
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            non_unique_stream_ids.empty(),
            "Duplicate symbols in {} request. Symbols submitted more than once [{}]",
            method,
            fmt::join(non_unique_stream_ids, ",")
    );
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

namespace ranges = std::ranges;

template<class ClockType>
LocalVersionedEngine::LocalVersionedEngine(const std::shared_ptr<storage::Library>& library, const ClockType&) :
    store_(std::make_shared<async::AsyncStore<ClockType>>(
            library, codec::default_lz4_codec(), encoding_version(library->config())
    )),
    symbol_list_(std::make_shared<SymbolList>(version_map_)) {
    initialize(library);
}

template<class ClockType>
LocalVersionedEngine::LocalVersionedEngine(const std::shared_ptr<Store>& store, const ClockType&) :
    store_(store),
    symbol_list_(std::make_shared<SymbolList>(version_map_)) {}

void LocalVersionedEngine::initialize(const std::shared_ptr<storage::Library>& library) {
    configure(library->config());
    ARCTICDB_RUNTIME_DEBUG(
            log::version(),
            "Created versioned engine at {} for library path {}  with config {}",
            uintptr_t(this),
            library->library_path(),
            [&cfg = cfg_] { return util::format(cfg); }
    );
#ifdef USE_REMOTERY
    auto temp = RemoteryInstance::instance();
#endif
    ARCTICDB_SAMPLE_THREAD();
    ARCTICDB_SAMPLE(LocalVersionedEngine, 0)
    if (async::TaskScheduler::is_forked()) {
        async::TaskScheduler::set_forked(false);
        async::TaskScheduler::reattach_instance();
    }
    (void)async::TaskScheduler::instance();
#ifdef ARCTICDB_COUNT_ALLOCATIONS
    (void)AllocationTracker::instance();
    AllocationTracker::start();
#endif
}

template LocalVersionedEngine::
        LocalVersionedEngine(const std::shared_ptr<storage::Library>& library, const util::SysClock&);
template LocalVersionedEngine::LocalVersionedEngine(const std::shared_ptr<Store>& library, const util::SysClock&);
template LocalVersionedEngine::
        LocalVersionedEngine(const std::shared_ptr<storage::Library>& library, const util::ManualClock&);

struct TransformBatchResultsFlags {
    /// If true processing of batch results will throw exception on the first error it observes and stop processing
    /// further results (V1 Library API behavior)
    /// If false it will create a DataError recording the exception information and continue processing further results
    /// (V2 Library API behavior)
    bool throw_on_error_{false};
    /// Applies only if TransformBatchResultsFlags::throw_on_error_ is true
    /// For historical reasons batch reading of metadata in V1 Library API does not throw when the symbol version is
    /// missing even if throw on error is true. Every other operation must throw in this case.
    bool throw_on_missing_symbol_{true};
    /// Used by batch read and batch append in order to preserve the API. For historical reasons batch_read converts
    /// ErrorCategory::MISSING_DATA to ErrorCode::E_KEY_NOT_FOUND
    bool convert_no_data_found_to_key_not_found_{false};
};

/// Used by batch_[append/update/read/append] methods to process the individual results of a batch query.
/// @param stream_ids i-th element of stream_ids corresponds to i-th element of batch_request_versions
/// @param flags Flags that control the exception handling on batch operations
/// @param version_queries i-th element corresponds to the i-th element of batch_request_versions. Use to record the
///     version query in the DataError for a batch read request
template<typename ResultValueType>
static std::vector<std::variant<ResultValueType, DataError>> transform_batch_items_or_throw(
        std::vector<folly::Try<ResultValueType>>&& batch_request_versions, std::span<const StreamId> stream_ids,
        TransformBatchResultsFlags flags, std::span<const VersionQuery> version_queries = {}
) {
    std::vector<std::variant<ResultValueType, DataError>> result;
    result.reserve(batch_request_versions.size());
    for (auto&& [idx, version_or_exception] : enumerate(batch_request_versions)) {
        if (version_or_exception.hasValue()) {
            result.emplace_back(std::move(version_or_exception.value()));
        } else {
            auto exception = version_or_exception.exception();
            const bool is_missing_version_exception = exception.template is_compatible_with<NoSuchVersionException>();
            const bool throw_on_missing_symbol = (is_missing_version_exception && flags.throw_on_missing_symbol_);
            if (flags.throw_on_error_ && (!is_missing_version_exception || throw_on_missing_symbol)) {
                if (flags.convert_no_data_found_to_key_not_found_ &&
                    exception.template is_compatible_with<storage::NoDataFoundException>()) {
                    throw storage::KeyNotFoundException(exception.what().toStdString());
                } else {
                    version_or_exception.throwUnlessValue();
                }
            } else {
                DataError data_error =
                        version_queries.empty()
                                ? DataError(stream_ids[idx], exception.what().toStdString())
                                : DataError(
                                          stream_ids[idx], exception.what().toStdString(), version_queries[idx].content_
                                  );
                // SymbolNotFoundException currently only raised by compact_data_batch, for consistency with other batch
                // methods, set the error code to E_NO_SUCH_VERSION
                if (is_compatible_with_any<NoSuchVersionException, SymbolNotFoundException>(exception)) {
                    data_error.set_error_code(ErrorCode::E_NO_SUCH_VERSION);
                } else if (exception.template is_compatible_with<storage::KeyNotFoundException>() ||
                           (flags.convert_no_data_found_to_key_not_found_ &&
                            exception.template is_compatible_with<storage::NoDataFoundException>())) {
                    data_error.set_error_code(ErrorCode::E_KEY_NOT_FOUND);
                } else if (exception.template is_compatible_with<RecursivelyNormalizedDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA);
                } else if (exception.template is_compatible_with<PickledDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA);
                } else if (exception.template is_compatible_with<NumpyArrayDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_NUMPY_ARRAY);
                }
                result.emplace_back(std::move(data_error));
            }
        }
    }
    return result;
}

folly::Future<folly::Unit> LocalVersionedEngine::delete_unreferenced_pruned_indexes(
        std::vector<AtomKey>&& pruned_indexes, const AtomKey& key_to_keep
) {
    try {
        if (!pruned_indexes.empty() && !write_options_.delayed_deletes) {
            // TODO: the following function will load all snapshots, which will be horrifyingly inefficient when called
            // multiple times from batch_*
            auto [not_in_snaps, in_snaps] = get_index_keys_partitioned_by_inclusion_in_snapshots(
                    store(), pruned_indexes.begin()->id(), std::move(pruned_indexes)
            );
            in_snaps.insert(key_to_keep);
            PreDeleteChecks checks{false, false, false, false, std::move(in_snaps)};
            return delete_trees_responsibly(store(), version_map(), not_in_snaps, {}, {}, checks)
                    .thenValueInline([](auto&&) { return folly::Unit{}; }) // drop the DeleteTreesStats
                    .thenError(folly::tag_t<std::exception>{}, [](auto const& ex) {
                        log::version().warn("Failed to clean up pruned previous versions due to: {}", ex.what());
                    });
        }
    } catch (const std::exception& ex) {
        // Best-effort so deliberately swallow
        log::version().warn("Failed to clean up pruned previous versions due to: {}", ex.what());
    }
    return folly::Unit();
}

void LocalVersionedEngine::create_column_stats_internal(
        const VersionedItem& versioned_item, const ReadOptions& read_options,
        const std::shared_ptr<ReadQuery>& read_query
) {
    ARCTICDB_RUNTIME_SAMPLE(CreateColumnStatsInternal, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: create_column_stats");
    create_column_stats_impl(store(), versioned_item, read_options, read_query);
}

void LocalVersionedEngine::create_column_stats_version_internal(
        const StreamId& stream_id, const VersionQuery& version_query, const ReadOptions& read_options,
        const std::shared_ptr<ReadQuery>& read_query
) {
    auto versioned_item = get_version_to_read(stream_id, version_query);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            versioned_item.has_value(),
            "create_column_stats_version_internal: version not found for stream '{}'",
            stream_id
    );
    create_column_stats_internal(versioned_item.value(), read_options, read_query);
}

void LocalVersionedEngine::drop_column_stats_internal(const VersionedItem& versioned_item) {
    ARCTICDB_RUNTIME_SAMPLE(DropColumnStatsInternal, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: drop_column_stats");
    drop_column_stats_impl(store(), versioned_item);
}

void LocalVersionedEngine::drop_column_stats_version_internal(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    auto versioned_item = get_version_to_read(stream_id, version_query);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            versioned_item.has_value(),
            "drop_column_stats_version_internal: version not found for stream '{}'",
            stream_id
    );
    drop_column_stats_internal(versioned_item.value());
}

FrameAndDescriptor LocalVersionedEngine::read_column_stats_internal(const VersionedItem& versioned_item) {
    return read_column_stats_impl(store(), versioned_item);
}

ReadVersionOutput LocalVersionedEngine::read_column_stats_version_internal(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    auto versioned_item = get_version_to_read(stream_id, version_query);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            versioned_item.has_value(),
            "read_column_stats_version_internal: version not found for stream '{}'",
            stream_id
    );
    auto frame_and_descriptor = read_column_stats_internal(versioned_item.value());
    return ReadVersionOutput{std::move(versioned_item.value()), std::move(frame_and_descriptor)};
}

ColumnStats LocalVersionedEngine::get_column_stats_info_internal(const VersionedItem& versioned_item) {
    return get_column_stats_info_impl(store(), versioned_item);
}

ColumnStats LocalVersionedEngine::get_column_stats_info_version_internal(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    auto versioned_item = get_version_to_read(stream_id, version_query);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            versioned_item.has_value(),
            "get_column_stats_info_version_internal: version not found for stream '{}'",
            stream_id
    );
    return get_column_stats_info_internal(versioned_item.value());
}

std::set<StreamId> LocalVersionedEngine::list_streams_internal(
        std::optional<SnapshotId> snap_name, const std::optional<std::string>& regex,
        const std::optional<std::string>& prefix, const std::optional<bool>& use_symbol_list,
        const std::optional<bool>& all_symbols
) {
    ARCTICDB_SAMPLE(ListStreamsInternal, 0)
    details::ListStreamsVersionStoreObjects version_store_objects{
            .store_ = store(), .symbol_list_ = symbol_list(), .cfg_ = cfg(), .version_map_ = version_map()
    };
    return details::list_streams_internal_implementation<std::set<StreamId>>(
            snap_name, regex, prefix, use_symbol_list, all_symbols, version_store_objects
    );
}

std::unordered_set<StreamId> LocalVersionedEngine::list_streams_unordered_internal(
        std::optional<SnapshotId> snap_name, const std::optional<std::string>& regex,
        const std::optional<std::string>& prefix, const std::optional<bool>& use_symbol_list,
        const std::optional<bool>& all_symbols
) {
    ARCTICDB_SAMPLE(ListStreamsInternal, 0)
    details::ListStreamsVersionStoreObjects version_store_objects{
            .store_ = store(), .symbol_list_ = symbol_list(), .cfg_ = cfg(), .version_map_ = version_map()
    };
    return details::list_streams_internal_implementation<std::unordered_set<StreamId>>(
            snap_name, regex, prefix, use_symbol_list, all_symbols, version_store_objects
    );
}

size_t LocalVersionedEngine::compact_symbol_list_internal() {
    ARCTICDB_SAMPLE(CompactSymbolListInternal, 0)
    return symbol_list().compact(store());
}

std::string LocalVersionedEngine::dump_versions(const StreamId& stream_id) {
    return version_map()->dump_entry(store(), stream_id);
}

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
    py::gil_scoped_release release_gil;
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
                [](auto&& try_result) { return std::move(try_result).value(); }
        );
        return {std::move(root_result), std::move(node_results)};
    }
}

VersionedItem LocalVersionedEngine::read_modify_write_internal(
        const StreamId& source_stream, const StreamId& target_stream, const VersionQuery& version_query,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options, bool prune_previous_versions,
        std::optional<proto::descriptors::UserDefinedMetadata>&& user_meta_proto
) {
    py::gil_scoped_release release_gil;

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

void LocalVersionedEngine::flush_version_map() { version_map()->flush(); }

std::shared_ptr<DeDupMap> LocalVersionedEngine::get_de_dup_map(
        const StreamId& stream_id, const UpdateInfo& update_info, const WriteOptions& write_options
) {
    auto de_dup_map = std::make_shared<DeDupMap>();
    // Next version id == 0 => this is the first version, so there is nothing to dedup against
    if (write_options.de_duplication && update_info.next_version_id_ > 0) {
        if (update_info.previous_index_key_.has_value()) {
            const auto data_keys = get_data_keys(store(), *update_info.previous_index_key_, storage::ReadKeyOpts{});
            for (const auto& data_key : data_keys) {
                de_dup_map->insert_key(data_key);
            }
        } else if (write_options.snapshot_dedup) {
            // This means we don't have any live versions(all tombstoned), so will try to dedup from snapshot versions
            auto snap_versions = get_index_keys_in_snapshots(store(), stream_id);
            auto latest_snapshot_it = ranges::max_element(snap_versions, [](const auto& k1, const auto& k2) {
                return k1.version_id() < k2.version_id();
            });
            if (latest_snapshot_it != snap_versions.end()) {
                const auto data_keys = get_data_keys(store(), {*latest_snapshot_it}, storage::ReadKeyOpts{});
                for (const auto& data_key : data_keys) {
                    de_dup_map->insert_key(data_key);
                }
            }
        }
    }
    return de_dup_map;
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
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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
            folly::collect(
                    folly::window(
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
                                auto ks = std::make_tuple(std::move(pkey), std::move(slice), std::move(frame_slice));
                                return sink->async_write(std::move(ks), de_dup_map);
                            },
                            write_window
                    )
            )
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

/**
 * For an index key considered for deletion (target_key) we protect the nearest versions to it (above and below)
 * that are included in snapshots from deletion. This is because the index key may be dedup'd against an earlier
 * version in a snapshot, or a later version in a snapshot may be dedup'd against this index key.
 */
static void copy_versions_nearest_to_target(
        const MasterSnapshotMap::value_type::second_type& index_key_to_snapshot_map, const IndexTypeKey& target_key,
        util::ContainerFilterWrapper<std::unordered_set<IndexTypeKey>>& not_to_delete
) {
    const auto target_version = target_key.version_id();

    const IndexTypeKey* least_higher_version = nullptr;
    const IndexTypeKey* greatest_lower_version = nullptr;

    for (const auto& pair : index_key_to_snapshot_map) {
        const auto& key = pair.first;
        if (key != target_key) {
            const auto version = key.version_id();
            if (version > target_version) {
                if (!least_higher_version || least_higher_version->version_id() > version) {
                    least_higher_version = &key;
                }
            } else if (version < target_version) {
                if (!greatest_lower_version || greatest_lower_version->version_id() < version) {
                    greatest_lower_version = &key;
                }
            } else {
                log::version().warn(
                        "Found two distinct index keys for the same version in snapshots:\n{}\n{}", key, target_key
                );
            }
        }
    }

    if (least_higher_version) {
        not_to_delete.insert(*least_higher_version);
    }
    if (greatest_lower_version) {
        not_to_delete.insert(*greatest_lower_version);
    }
}

static std::unordered_map<StreamId, VersionId> min_versions_for_each_stream(const std::vector<AtomKey>& keys) {
    std::unordered_map<StreamId, VersionId> out;
    for (auto& key : keys) {
        auto found = out.find(key.id());
        if (found == out.end() || found->second > key.version_id()) {
            out[key.id()] = key.version_id();
        }
    }
    return out;
}

folly::Future<DeleteTreesStats> delete_trees_responsibly(
        std::shared_ptr<Store> store, std::shared_ptr<VersionMap>& version_map,
        const std::vector<IndexTypeKey>& orig_keys_to_delete, const arcticdb::MasterSnapshotMap& snapshot_map,
        const std::optional<SnapshotId>& snapshot_being_deleted, const PreDeleteChecks& check, const bool dry_run
) {
    ARCTICDB_SAMPLE(DeleteTree, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: delete_tree");
    DeleteTreesStats stats;
    stats.index_keys_considered = orig_keys_to_delete.size();
    util::ContainerFilterWrapper keys_to_delete(orig_keys_to_delete);
    util::ContainerFilterWrapper not_to_delete(check.could_share_data);

    // Each section below performs these checks:
    // 1) remove any keys_to_delete that are still visible
    // 2) find any other index key that could share data with the keys_to_delete (due to dedup).

    // Remove any keys considered for deletion that are covered by a snapshot.
    if (check.snapshots) {
        keys_to_delete.remove_if([&snapshot_map, &snapshot_being_deleted, &not_to_delete, &stats](const auto& target_key
                                 ) {
            // snapshot map is {symbol: {index_key: {snapshots...}}}
            if (auto find_symbol = snapshot_map.find(target_key.id()); find_symbol != snapshot_map.end()) {
                const auto& keys_map = find_symbol->second;
                auto snaps_itr = keys_map.find(target_key);
                if (snaps_itr != keys_map.end()) {
                    // Check 1)
                    const auto& snaps = snaps_itr->second;
                    auto count_for_snapshot_being_deleted =
                            snapshot_being_deleted ? snaps.count(*snapshot_being_deleted) : 0;
                    if (snaps.size() > count_for_snapshot_being_deleted) {
                        log::version().debug(
                                "Skipping the deletion of index {}:{} because it exists in another snapshot",
                                target_key.id(),
                                target_key.version_id()
                        );
                        ++stats.index_keys_protected_by_snapshots;
                        return true;
                    }
                }
                copy_versions_nearest_to_target(keys_map, target_key, not_to_delete); // Check 2)
            }
            return false;
        });
    }

    // Remove any keys considered for deletion that are still undeleted in the version chain, or which may share
    // keys with undeleted versions via the dedup mechanism.
    auto load_type = check.calc_load_type();
    if (load_type != LoadType::NOT_LOADED) {
        std::unordered_map<StreamId, std::shared_ptr<VersionMapEntry>> entry_map;
        {
            auto min_versions = min_versions_for_each_stream(orig_keys_to_delete);
            std::vector<StreamId> stream_ids;
            std::vector<folly::Future<std::shared_ptr<VersionMapEntry>>> reload_futures;
            stream_ids.reserve(min_versions.size());
            reload_futures.reserve(min_versions.size());
            for (const auto& min : min_versions) {
                auto load_strategy =
                        load_type == LoadType::DOWNTO
                                ? LoadStrategy{load_type, LoadObjective::UNDELETED_ONLY, static_cast<SignedVersionId>(min.second)}
                                : LoadStrategy{load_type, LoadObjective::UNDELETED_ONLY};
                stream_ids.push_back(min.first);
                reload_futures.push_back(
                        async::submit_io_task(CheckReloadTask{store, version_map, min.first, load_strategy})
                );
            }
            // Safe to block here: this code path is only reached when load_type != NOT_LOADED,
            // which excludes the delete_unreferenced_pruned_indexes path (all checks=false, so
            // calc_load_type() == NOT_LOADED). All other callers of delete_trees_responsibly
            // invoke it from a Python thread, not from within a thread pool callback.
            // Verified by test_batch_delete_versions_* with single-threaded config.
            auto results = folly::collectAll(reload_futures).get();
            for (size_t i = 0; i < results.size(); ++i) {
                entry_map.try_emplace(std::move(stream_ids[i]), std::move(results[i]).value());
            }
        }

        keys_to_delete.remove_if([&entry_map, &check, &not_to_delete](const auto& key) {
            const auto entry = entry_map.at(key.id());
            if (check.version_visible && !entry->is_tombstoned(key)) { // Check 1)
                log::version().debug(
                        "Skipping the deletion of index {}:{} because it exists in version map",
                        key.id(),
                        key.version_id()
                );
                return true;
            }
            get_matching_prev_and_next_versions(
                    entry,
                    key.version_id(), // Check 2)
                    [](const AtomKeyPacked&) {},
                    [&check, &not_to_delete, &entry](auto& prev) {
                        if (check.prev_version)
                            not_to_delete.insert(prev.to_atom_key(entry->stream_id_));
                    },
                    [&check, &not_to_delete, &entry](auto& next) {
                        if (check.next_version)
                            not_to_delete.insert(next.to_atom_key(entry->stream_id_));
                    },
                    [v = key.version_id()](const AtomKeyPacked& key, const std::shared_ptr<VersionMapEntry>& entry) {
                        // Can't use is_live_index_type_key() because the target version's index key might have
                        // already been tombstoned, so will miss it and thus not able to find the prev/next key.
                        return is_index_key_type(key.type()) && (key.version_id() == v || !entry->is_tombstoned(key));
                    }
            );
            return false;
        });
    }

    // Resolve:
    // Check 2) implementations does not consider that the key they are adding to not_to_delete might actually be in
    // keys_to_delete, so excluding those:
    for (const auto& key : *keys_to_delete) {
        not_to_delete.erase(key);
    }

    storage::ReadKeyOpts read_opts;
    read_opts.ignores_missing_key_ = true;
    auto data_keys_to_be_deleted = recurse_index_keys(store, *keys_to_delete, read_opts);
    stats.data_keys_considered = data_keys_to_be_deleted.size();
    log::version().debug("Candidate: {} total of data keys", data_keys_to_be_deleted.size());

    read_opts.dont_warn_about_missing_key = true;
    auto data_keys_not_to_be_deleted = recurse_index_keys(store, *not_to_delete, read_opts);
    not_to_delete.clear();
    log::version().debug("Forbidden: {} total of data keys", data_keys_not_to_be_deleted.size());
    storage::RemoveOpts remove_opts;
    remove_opts.ignores_missing_key_ = true;

    std::vector<entity::VariantKey> vks_column_stats;
    std::transform(
            keys_to_delete->begin(),
            keys_to_delete->end(),
            std::back_inserter(vks_column_stats),
            [](const IndexTypeKey& index_key) { return index_key_to_column_stats_key(index_key); }
    );
    log::version().debug("Number of Column Stats keys to be deleted: {}", vks_column_stats.size());

    std::vector<entity::VariantKey> vks_to_delete;
    std::copy(
            std::make_move_iterator(keys_to_delete->begin()),
            std::make_move_iterator(keys_to_delete->end()),
            std::back_inserter(vks_to_delete)
    );
    log::version().debug("Number of Index keys to be deleted: {}", vks_to_delete.size());

    std::vector<entity::VariantKey> vks_data_to_delete;
    std::copy_if(
            std::make_move_iterator(data_keys_to_be_deleted.begin()),
            std::make_move_iterator(data_keys_to_be_deleted.end()),
            std::back_inserter(vks_data_to_delete),
            [&](const auto& k) { return !data_keys_not_to_be_deleted.count(k); }
    );
    log::version().debug("Number of Data keys to be deleted: {}", vks_data_to_delete.size());

    stats.index_keys_deleted = vks_to_delete.size();
    stats.column_stats_keys_deleted = vks_column_stats.size();
    stats.data_keys_deleted = vks_data_to_delete.size();

    if (dry_run) {
        return folly::makeFuture(stats);
    }
    ARCTICDB_TRACE(
            log::version(), fmt::format("Column Stats keys to be deleted: {}", fmt::join(vks_column_stats, ", "))
    );
    ARCTICDB_TRACE(log::version(), fmt::format("Index keys to be deleted: {}", fmt::join(vks_to_delete, ", ")));
    ARCTICDB_TRACE(log::version(), fmt::format("Data keys to be deleted: {}", fmt::join(vks_data_to_delete, ", ")));

    // Parallel deletion of column-stats, index, and data keys. The previous sequential order
    // (stats → index → data) provided a narrower window for dangling references on partial failure,
    // but since all reads already set ignores_missing_key_ = true, a reader encountering a dangling
    // index→data reference will simply skip the missing data key. The parallelism is a worthwhile
    // trade-off for the performance gain on batch deletes.
    return folly::collectAll(
                   store->remove_keys(std::move(vks_column_stats), remove_opts),
                   store->remove_keys(std::move(vks_to_delete), remove_opts),
                   store->remove_keys(std::move(vks_data_to_delete), remove_opts)
    )
            .via(&async::io_executor())
            .thenValueInline([](auto&& results) {
                // Re-throw first error, if any, to preserve the error propagation
                // behaviour of the previous sequential chain.
                std::get<0>(results).throwUnlessValue();
                std::get<1>(results).throwUnlessValue();
                std::get<2>(results).throwUnlessValue();
                return folly::Unit();
            })
            .thenValueInline([stats](folly::Unit) { return stats; });
}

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
    py::gil_scoped_release release_gil;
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

VersionedItem LocalVersionedEngine::compact_incompletes(
        const StreamId& stream_id, std::vector<AppendMapEntry>&& incompletes,
        const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const CompactIncompleteParameters& parameters
) {
    log::version().debug(
            "Compacting {} incomplete entries for symbol {} with options {}", incompletes.size(), stream_id, parameters
    );

    auto delete_keys_on_failure =
            parameters.delete_staged_data_on_failure_
                    ? std::make_optional<DeleteIncompleteKeysOnExit>(stream_id, store(), extract_keys(incompletes))
                    : std::nullopt;

    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    if (update_info.previous_index_key_) {
        ARCTICDB_DEBUG(log::version(), "Found previous version for symbol {}", stream_id);
    } else {
        ARCTICDB_DEBUG(log::version(), "No previous version found for symbol {}", stream_id);
    }
    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    pipeline_context->version_id_ = update_info.next_version_id_;

    auto versioned_item = compact_incomplete_impl(
            store_,
            stream_id,
            std::move(incompletes),
            user_meta,
            update_info,
            parameters,
            write_options_,
            pipeline_context
    );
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

std::variant<std::vector<AppendMapEntry>, CompactionError> LocalVersionedEngine::find_incompletes(
        const StreamId& stream_id, const std::optional<std::vector<StageResult>>& stage_results
) {
    if (stage_results) {
        return get_incomplete_segments_using_stage_results(store_, *stage_results, false);
    }
    return get_incomplete(store_, stream_id, std::nullopt, 0, true, false);
}

std::variant<VersionedItem, CompactionError> LocalVersionedEngine::find_and_compact_incompletes(
        const StreamId& stream_id, const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const CompactIncompleteParameters& parameters, const std::optional<std::vector<StageResult>>& stage_results
) {
    log::version().debug("Compacting incomplete symbol {} with options {}", stream_id, parameters);

    auto delete_keys_on_failure =
            parameters.delete_staged_data_on_failure_
                    ? std::make_optional<DeleteIncompleteKeysOnExit>(
                              stream_id,
                              store(),
                              stage_results ? std::make_optional(extract_keys(*stage_results)) : std::nullopt
                      )
                    : std::nullopt;

    auto found = find_incompletes(stream_id, stage_results);
    if (std::holds_alternative<CompactionError>(found)) {
        return std::get<CompactionError>(found);
    }

    if (delete_keys_on_failure)
        delete_keys_on_failure->release();
    return compact_incompletes(
            stream_id, std::move(std::get<std::vector<AppendMapEntry>>(found)), user_meta, parameters
    );
}

CompactDataInfo LocalVersionedEngine::compact_data_explain_plan_internal(
        const StreamId& stream_id, std::optional<uint64_t> rows_per_segment
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: compact_data_explain_plan");
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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

std::vector<std::variant<ReadVersionWithNodesOutput, DataError>> LocalVersionedEngine::batch_read_internal(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        std::vector<std::shared_ptr<ReadQuery>>& read_queries, const BatchReadOptions& batch_read_options,
        std::shared_ptr<std::any> handler_data
) {
    py::gil_scoped_release release_gil;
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
        std::shared_ptr<std::vector<StreamId>> stream_ids, std::shared_ptr<std::vector<VersionQuery>> version_queries,
        std::vector<std::shared_ptr<ReadQuery>>& read_queries, const ReadOptions& read_options,
        std::vector<std::shared_ptr<Clause>>&& clauses, std::shared_ptr<std::any> handler_data
) {
    py::gil_scoped_release release_gil;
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

                            return read_and_process(
                                    store, std::move(version_info), read_query, read_options, component_manager
                            );
                        })
        );
    }
    for (auto& clause : clauses) {
        clause->set_component_manager(component_manager);
    }
    auto clauses_ptr = std::make_shared<std::vector<std::shared_ptr<Clause>>>(std::move(clauses));
    return folly::collect(symbol_processing_result_futs)
            .via(&async::io_executor())
            .thenValueInline([this, handler_data, clauses_ptr, component_manager, read_options](
                                     std::vector<SymbolProcessingResult>&& symbol_processing_results
                             ) {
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
                                    std::shared_ptr<ColRange>>(*component_manager, std::move(processed_entity_ids));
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
        auto frame = convert::py_none_to_frame();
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
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    return async_append_internal(stream_id, std::move(update_info), frame, append_options).get();
}

std::vector<std::variant<VersionedItem, DataError>> LocalVersionedEngine::batch_append_internal(
        const std::vector<StreamId>& stream_ids, std::vector<std::shared_ptr<pipelines::InputFrame>>&& frames,
        const AppendOptions& append_options, bool throw_on_error
) {
    py::gil_scoped_release release_gil;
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
    py::gil_scoped_release release_gil;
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
                return get_metadata(std::move(*opt_index_key));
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

std::variant<VersionedItem, CompactionError> LocalVersionedEngine::sort_merge_internal(
        const StreamId& stream_id, const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const CompactIncompleteParameters& parameters, const std::optional<std::vector<StageResult>>& stage_results
) {
    log::version().debug("Sort merge for symbol {} with options {}", stream_id, parameters);

    auto delete_keys_on_failure =
            parameters.delete_staged_data_on_failure_
                    ? std::make_optional<DeleteIncompleteKeysOnExit>(
                              stream_id,
                              store(),
                              stage_results ? std::make_optional(extract_keys(*stage_results)) : std::nullopt
                      )
                    : std::nullopt;

    auto found = find_incompletes(stream_id, stage_results);
    if (std::holds_alternative<CompactionError>(found)) {
        return std::get<CompactionError>(found);
    }
    auto& incompletes = std::get<std::vector<AppendMapEntry>>(found);
    if (delete_keys_on_failure && !stage_results) {
        delete_keys_on_failure->release();
        delete_keys_on_failure.emplace(stream_id, store(), extract_keys(incompletes));
    }

    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    if (update_info.previous_index_key_) {
        ARCTICDB_DEBUG(log::version(), "Found previous version for symbol {}", stream_id);
    } else {
        ARCTICDB_DEBUG(log::version(), "No previous version found for symbol {}", stream_id);
    };

    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    pipeline_context->version_id_ = update_info.next_version_id_;

    auto versioned_item = sort_merge_impl(
            store_,
            stream_id,
            std::move(incompletes),
            user_meta,
            update_info,
            parameters,
            write_options_,
            pipeline_context
    );
    ARCTICDB_DEBUG(log::version(), "Finished sort_merge_impl for symbol {}", stream_id);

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

VersionedItem LocalVersionedEngine::rename_columns_arrow_compat_internal(
        const StreamId& stream_id, const std::optional<std::vector<std::string>>& index_columns,
        const bool prune_previous_versions
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: rename_columns_arrow_compat");
    py::gil_scoped_release release_gil;
    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(store(), version_map(), stream_id);
    missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
            update_info.previous_index_key_.has_value(),
            "Cannot rename columns of non-existent symbol \"{}\".",
            stream_id
    );
    return async_rename_columns_arrow_compat_internal(std::move(update_info), index_columns, prune_previous_versions)
            .get();
}

StorageLockWrapper LocalVersionedEngine::get_storage_lock(const StreamId& stream_id) {
    return StorageLockWrapper{stream_id, store_};
}

void LocalVersionedEngine::delete_storage(const bool continue_on_error) { delete_all(store_, continue_on_error); }

void LocalVersionedEngine::configure(const storage::LibraryDescriptor::VariantStoreConfig& cfg) {
    util::variant_match(
            cfg,
            [](std::monostate) { /* Unknown config */ },
            [&cfg = cfg_,
             version_map = version_map(),
             store = store()](const arcticdb::proto::storage::VersionStoreConfig& conf) {
                cfg.CopyFrom(conf);
                if (cfg.has_failure_sim()) {
                    store->set_failure_sim(cfg.failure_sim());
                }
                if (cfg.write_options().has_sync_passive()) {
                    version_map->set_log_changes(cfg.write_options().sync_passive().enabled());
                }
            },
            [](const auto& conf) {
                util::raise_rte(
                        "Configuration of LocalVersionedEngine must use a VersionStoreConfig, actual {}",
                        [&conf] { util::format(conf); }
                );
            }
    );
    write_options_ = get_write_options();
}

timestamp LocalVersionedEngine::latest_timestamp(const std::string& symbol) {
    if (auto latest_incomplete = latest_incomplete_timestamp(store(), symbol); latest_incomplete)
        return *latest_incomplete;

    if (auto latest_key = get_latest_version(symbol); latest_key)
        return latest_key->key_.end_time();

    return -1;
}

// Some key types are historical or very specialized, so restrict to these in size calculations to avoid extra
// listing operations
static constexpr std::array<KeyType, 11> TYPES_FOR_SIZE_CALCULATION = {
        KeyType::VERSION_REF,
        KeyType::VERSION,
        KeyType::TABLE_INDEX,
        KeyType::TABLE_DATA,
        KeyType::APPEND_DATA,
        KeyType::MULTI_KEY,
        KeyType::SNAPSHOT_REF,
        KeyType::LOG,
        KeyType::LOG_COMPACTED,
        KeyType::SYMBOL_LIST,
        KeyType::COLUMN_STATS,
};

std::vector<storage::ObjectSizes> LocalVersionedEngine::scan_object_sizes(OnScanFailure on_failure) {
    using ObjectSizes = storage::ObjectSizes;
    const std::span<const KeyType> types_to_scan{TYPES_FOR_SIZE_CALCULATION};

    std::vector<folly::Future<std::shared_ptr<ObjectSizes>>> sizes_futs;
    sizes_futs.reserve(types_to_scan.size());
    for (const auto& key_type : types_to_scan) {
        sizes_futs.push_back(store()->get_object_sizes(key_type, std::nullopt));
    }

    // collectAll rather than collect, so that a key type that cannot be listed costs us only its own numbers
    // rather than the whole scan. Callers ask for that with OnScanFailure::Skip.
    auto results = folly::collectAll(sizes_futs).via(&async::cpu_executor()).get();
    std::vector<storage::ObjectSizes> res;
    res.reserve(results.size());
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i].hasException()) {
            if (on_failure == OnScanFailure::Raise) {
                results[i].throwUnlessValue();
            }
            log::version().warn(
                    "Failed to scan sizes for key type {}, omitting it from the result: {}",
                    key_type_long_name(types_to_scan[i]),
                    results[i].exception().what()
            );
            continue;
        }
        const auto& p = results[i].value();
        res.emplace_back(p->key_type_, p->count_, p->compressed_size_, p->scan_duration_ns_);
    }
    return res;
}

static constexpr std::array<KeyType, 6> TYPES_FOR_SIZE_BY_STREAM_CALCULATION = {
        KeyType::VERSION_REF,
        KeyType::VERSION,
        KeyType::TABLE_INDEX,
        KeyType::TABLE_DATA,
        KeyType::APPEND_DATA,
        KeyType::MULTI_KEY
};

std::vector<storage::ObjectSizes> LocalVersionedEngine::scan_object_sizes_for_stream(const StreamId& stream_id) {
    using ObjectSizes = storage::ObjectSizes;
    auto sizes_futs = util::reserve_vector<folly::Future<std::shared_ptr<ObjectSizes>>>(
            TYPES_FOR_SIZE_BY_STREAM_CALCULATION.size()
    );

    for (const auto& key_type : TYPES_FOR_SIZE_BY_STREAM_CALCULATION) {
        sizes_futs.push_back(store()->get_object_sizes(key_type, stream_id));
    }

    auto ptrs = folly::collect(sizes_futs).via(&async::cpu_executor()).get();
    auto res = util::reserve_vector<storage::ObjectSizes>(ptrs.size());
    for (const auto& p : ptrs) {
        res.emplace_back(p->key_type_, p->count_, p->compressed_size_, p->scan_duration_ns_);
    }
    return res;
}

std::unordered_map<StreamId, std::unordered_map<KeyType, KeySizesInfo>> LocalVersionedEngine::
        scan_object_sizes_by_stream() {
    std::mutex mutex;
    std::unordered_map<StreamId, std::unordered_map<KeyType, KeySizesInfo>> sizes;

    auto futs = util::reserve_vector<folly::Future<folly::Unit>>(TYPES_FOR_SIZE_BY_STREAM_CALCULATION.size());
    for (const auto& key_type : TYPES_FOR_SIZE_BY_STREAM_CALCULATION) {
        futs.push_back(store()->visit_object_sizes(
                key_type,
                std::nullopt,
                [&mutex, &sizes, key_type](const VariantKey& k, storage::CompressedSize size) {
                    auto stream_id = variant_key_id(k);
                    std::lock_guard lock{mutex};
                    auto& sizes_info = sizes[stream_id][key_type];
                    sizes_info.count++;
                    sizes_info.compressed_size += size;
                }
        ));
    }

    folly::collect(futs).get();

    // Make sure we always return all the key types in the output even if some are absent for a given stream
    // No synchronisation needed on sizes as all the async work is now complete
    for (auto& [_, map] : sizes) {
        for (const auto& key_type : TYPES_FOR_SIZE_BY_STREAM_CALCULATION) {
            if (!map.contains(key_type)) {
                map[key_type] = KeySizesInfo{};
            }
        }
    }

    return sizes;
}

void LocalVersionedEngine::move_storage(KeyType key_type, timestamp horizon, size_t storage_index) {
    store_->move_storage(key_type, horizon, storage_index);
}

void LocalVersionedEngine::force_release_lock(const StreamId& name) {
    StorageLock<>::force_release_lock(name, store());
}

WriteOptions LocalVersionedEngine::get_write_options() const { return WriteOptions::from_proto(cfg().write_options()); }

std::shared_ptr<VersionMap> LocalVersionedEngine::_test_get_version_map() { return version_map(); }

void LocalVersionedEngine::_test_set_store(std::shared_ptr<Store> store) { set_store(std::move(store)); }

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
    py::gil_scoped_release release_gil;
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

static std::vector<AtomKeyPacked> extract_live_versions_from_snapshot_map(
        const MasterSnapshotMap& snap_map, const StreamId& stream_id
) {
    if (auto itr = snap_map.find(stream_id); itr != snap_map.end()) {
        auto result = util::reserve_vector<AtomKeyPacked>(itr->second.size());
        ranges::copy(itr->second | ranges::views::keys, std::back_inserter(result));
        return result;
    }

    return {};
}

/**
 * Insert into `out` all index keys for the given `stream_id` that are undeleted
 * or are kept alive by an existing snapshot.
 *
 * @param store
 * @param version_map
 * @param snap_map
 * @param stream_id
 * @param out
 */
static std::vector<AtomKeyPacked> gather_all_live_versions(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map,
        const MasterSnapshotMap& snap_map, const StreamId& stream_id
) {
    std::vector<AtomKeyPacked> keys_from_undeleted_versions = get_all_versions(store, version_map, stream_id);
    std::vector<AtomKeyPacked> keys_from_snapshots = extract_live_versions_from_snapshot_map(snap_map, stream_id);
    // Correct data on disk would imply keys_from_undeleted_versions arrives in descending order by version_id.
    // Just make sure.
    ranges::reverse(keys_from_undeleted_versions);
    ranges::sort(keys_from_undeleted_versions, {}, &AtomKeyPacked::version_id);
    ranges::sort(keys_from_snapshots, {}, &AtomKeyPacked::version_id);

    std::vector<AtomKeyPacked> result;
    ranges::set_union(
            keys_from_undeleted_versions,
            keys_from_snapshots,
            std::back_inserter(result),
            {},
            &AtomKeyPacked::version_id,
            &AtomKeyPacked::version_id
    );

    return result;
}

struct DataKeyCellCount {
    // Due to possibility of MULTI_KEYs (recursive normalizers), we must track full AtomKeys.
    AtomKey data_key;
    size_t cell_count;
};

static std::vector<DataKeyCellCount> get_data_key_cell_counts(SegmentInMemory&& table_index_segment) {
    const pipelines::index::IndexSegmentReader isr(std::move(table_index_segment));
    const size_t additional_field_count = isr.tsd().index().field_count();
    auto result = util::reserve_vector<DataKeyCellCount>(isr.size());
    for (const SliceAndKey& slice_and_key : isr) {
        const FrameSlice& slice = slice_and_key.slice();
        const size_t num_columns = slice.columns().diff() + additional_field_count;
        result.emplace_back(slice_and_key.key(), slice.rows().diff() * num_columns);
    }
    return result;
}

static folly::Future<std::vector<DataKeyCellCount>> read_cell_counts(
        const std::shared_ptr<Store>& store, const AtomKey& index_key
) {
    return store->read(index_key)
            .via(&async::cpu_executor())
            .thenValue(
                    [store](std::pair<entity::VariantKey, SegmentInMemory>&& key_segment
                    ) -> folly::Future<std::vector<DataKeyCellCount>> {
                        auto& [key, segment] = key_segment;
                        if (variant_key_type(key) == KeyType::MULTI_KEY) {
                            util::check(
                                    segment.row_count() <= std::numeric_limits<ssize_t>::max(),
                                    "Segment had {} rows which exceeds ssize_t limits",
                                    segment.row_count()
                            );
                            auto sub_counts = util::reserve_vector<folly::Future<std::vector<DataKeyCellCount>>>(
                                    segment.row_count()
                            );
                            ssize_t row_count = static_cast<ssize_t>(segment.row_count());
                            for (ssize_t idx = 0; idx < row_count; ++idx) {
                                const AtomKey sub_key = stream::read_key_row(segment, idx);
                                util::check(
                                        sub_key.type() == KeyType::TABLE_INDEX,
                                        "MULTI_KEYs should only contain TABLE_INDEX keys, but found: {}",
                                        sub_key.type()
                                );
                                sub_counts.emplace_back(read_cell_counts(store, sub_key));
                            }

                            return folly::collect(std::move(sub_counts))
                                    .via(&async::cpu_executor())
                                    .thenValue(util::flatten_vectors<DataKeyCellCount>);

                        } else {
                            return get_data_key_cell_counts(std::move(segment));
                        }
                    }
            );
}

struct DedupMeasurement {
    double ratio;
    ankerl::unordered_dense::set<AtomKey> cur_version_data_keys;
};

static DedupMeasurement dedup_ratio(
        std::span<const DataKeyCellCount> data_cell_counts,
        const ankerl::unordered_dense::set<AtomKey>& prev_version_data_keys
) {
    ankerl::unordered_dense::set<AtomKey> cur_version_data_keys;
    cur_version_data_keys.reserve(data_cell_counts.size());
    size_t newly_added_cells = 0;
    size_t total_cells = 0;
    for (const auto& [data_key, num_cells] : data_cell_counts) {
        total_cells += num_cells;
        cur_version_data_keys.insert(data_key);
        if (!prev_version_data_keys.contains(data_key))
            newly_added_cells += num_cells;
    }

    double ratio =
            total_cells != 0 ? 1 - static_cast<double>(newly_added_cells) / static_cast<double>(total_cells) : 0.0;
    return DedupMeasurement(ratio, std::move(cur_version_data_keys));
}

using VersionDedupRatios = std::vector<std::tuple<VersionId, double>>;

std::vector<std::variant<VersionDedupRatios, DataError>> LocalVersionedEngine::batch_dedup_ratios_internal(
        const std::vector<StreamId>& stream_ids
) {
    // TODO: Could provide Config tunables for these if we see a need for it. Both values serve to bound
    // the amount of data held in RAM during calculation.
    const size_t symbol_concurrency = async::TaskScheduler::instance()->io_thread_count();
    const size_t version_concurrency = symbol_concurrency;

    const MasterSnapshotMap master_snapshot_map =
            get_master_snapshots_map(store(), std::unordered_set<StreamId>{stream_ids.begin(), stream_ids.end()});

    auto scan_symbol = [this, &master_snapshot_map, version_concurrency](const StreamId& stream_id
                       ) -> folly::Future<VersionDedupRatios> {
        std::vector<AtomKeyPacked> all_index_keys =
                gather_all_live_versions(store(), version_map(), master_snapshot_map, stream_id);
        const size_t num_index_keys = all_index_keys.size();

        if (all_index_keys.empty())
            return VersionDedupRatios{};

        using VersionCellCounts = std::pair<VersionId, std::vector<DataKeyCellCount>>;
        std::vector<folly::Future<VersionCellCounts>> cell_counts_by_version = folly::window(
                &async::cpu_executor(),
                std::move(all_index_keys),
                [store = store(), stream_id](const AtomKeyPacked& index_key) {
                    return read_cell_counts(store, index_key.to_atom_key(stream_id))
                            .thenValueInline([version_id = index_key.version_id(
                                              )](std::vector<DataKeyCellCount>&& data_cell_counts) {
                                return std::pair{
                                        version_id, std::forward<decltype(data_cell_counts)>(data_cell_counts)
                                };
                            });
                },
                version_concurrency
        );

        struct DedupFoldState {
            ankerl::unordered_dense::set<AtomKey> seen_data_keys;
            VersionDedupRatios ratios;
        };

        auto append_ratio_and_advance_seen = [](DedupFoldState&& state, VersionCellCounts&& version_and_counts) {
            auto& [version_id, data_cell_counts] = version_and_counts;
            DedupMeasurement measurement = dedup_ratio(data_cell_counts, state.seen_data_keys);
            state.seen_data_keys = std::move(measurement.cur_version_data_keys);
            state.ratios.emplace_back(version_id, measurement.ratio);
            return std::move(state);
        };

        DedupFoldState initial_state;
        initial_state.ratios.reserve(num_index_keys);
        return folly::reduce(std::move(cell_counts_by_version), std::move(initial_state), append_ratio_and_advance_seen)
                .thenValueInline([](DedupFoldState&& state) { return std::move(state.ratios); });
    };

    std::vector<folly::Try<VersionDedupRatios>> per_symbol_results =
            folly::collectAll(folly::window(&async::io_executor(), stream_ids, scan_symbol, symbol_concurrency)).get();

    return transform_batch_items_or_throw(std::move(per_symbol_results), stream_ids, TransformBatchResultsFlags{});
}

} // namespace arcticdb::version_store
