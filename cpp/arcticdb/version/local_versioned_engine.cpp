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
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/util/gil_release.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/util/exception_utils.hpp>
#include <pipeline/column_stats_filter.hpp>

#include <arcticdb/version/local_versioned_engine_internal.hpp>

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
