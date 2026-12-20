/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <algorithm>
#include <arcticdb/version/version_store_api.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/version/version_map.hpp>
#include <arcticdb/storage/storage_utils.hpp>
#include <arcticdb/util/ranges_from_future.hpp>
#include <arcticdb/entity/versioned_item.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/python/python_gil_hooks.hpp>
#include <arcticdb/version/version_map_batch_methods.hpp>
#include <arcticdb/version/version_utils.hpp>
#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/version/version_functions.hpp>

namespace arcticdb::version_store {

using namespace arcticdb::entity;
using namespace arcticdb::storage;

template PythonVersionStore::PythonVersionStore(
        const std::shared_ptr<storage::Library>& library, const util::SysClock& ct
);
template PythonVersionStore::PythonVersionStore(
        const std::shared_ptr<storage::Library>& library, const util::ManualClock& ct
);

void PythonVersionStore::_clear_symbol_list_keys() { symbol_list().clear(store()); }

void PythonVersionStore::reload_symbol_list() {
    symbol_list().clear(store());
    symbol_list().load<std::set<StreamId>>(version_map(), store(), false);
}

// To be sorted on timestamp
using VersionResult = std::tuple<StreamId, VersionId, timestamp, std::vector<SnapshotId>, bool>;
struct VersionComp {
    bool operator()(const VersionResult& v1, const VersionResult& v2) const {
        return std::tie(std::get<0>(v1), std::get<2>(v1)) > std::tie(std::get<0>(v2), std::get<2>(v2));
    }
};

struct SnapshotInfo {
    std::vector<SnapshotId> snapshots;
    timestamp index_creation_ts;
};

using SymbolVersionToSnapshotInfoMap = std::unordered_map<std::pair<StreamId, VersionId>, SnapshotInfo>;

using VersionResultVector = std::vector<VersionResult>;

static VersionResultVector list_versions_for_snapshot_without_snapshot_list(
        const std::shared_ptr<Store>& store, const std::optional<StreamId>& stream_id, const SnapshotId& snap_name
) {
    const auto snap = get_snapshot(store, snap_name);
    if (!snap) {
        throw NoDataFoundException(fmt::format("Specified snapshot {} not found", snap_name));
    }
    const auto& seg = snap->second;
    VersionResultVector res;
    std::vector<SnapshotId> empty_snapshots;
    for (size_t idx = 0; idx < seg.row_count(); idx++) {
        auto stream_index = read_key_row(seg, static_cast<ssize_t>(idx));
        if (stream_id && stream_index.id() != *stream_id) {
            continue;
        }
        res.emplace_back(
                stream_index.id(), stream_index.version_id(), stream_index.creation_ts(), empty_snapshots, false
        );
    }

    std::ranges::sort(res, VersionComp());
    return res;
}

static VersionResultVector list_versions_for_snapshot_with_snapshot_list(
        const std::unordered_set<StreamId>& stream_ids, std::optional<SnapshotId> snap_name,
        SnapshotMap&& versions_for_snapshots, SymbolVersionToSnapshotInfoMap&& snapshots_for_symbol
) {

    VersionResultVector res;
    if (!versions_for_snapshots.contains(snap_name.value())) {
        throw NoDataFoundException(fmt::format("Snapshot {} not found", *snap_name));
    }

    std::unordered_map<StreamId, AtomKey> version_for_stream_in_snapshot;
    for (const auto& key_in_snap : versions_for_snapshots[snap_name.value()]) {
        util::check(
                version_for_stream_in_snapshot.count(key_in_snap.id()) == 0,
                "More than 1 version found for a symbol in snap"
        );
        version_for_stream_in_snapshot[key_in_snap.id()] = key_in_snap;
    }

    for (auto& s_id : stream_ids) {
        // Return only those versions which are in the snapshot
        const auto& version_key = version_for_stream_in_snapshot[s_id];

        res.emplace_back(
                s_id,
                version_key.version_id(),
                version_key.creation_ts(),
                std::move(snapshots_for_symbol[{s_id, version_key.version_id()}].snapshots),
                false
        );
    }

    std::ranges::sort(res, VersionComp());
    return res;
}

static void get_snapshot_version_info(
        const std::shared_ptr<Store>& store, SymbolVersionToSnapshotInfoMap& snapshots_for_symbol,
        std::optional<SnapshotMap>& versions_for_snapshots, const std::optional<StreamId>& stream_id
) {
    // We will need to construct this map even if we are getting symbols for one snapshot
    // The symbols might appear in more than 1 snapshot and "snapshots" needs to be populated
    // After SNAPSHOT_REF key introduction, this operation is no longer slow
    versions_for_snapshots = get_versions_from_snapshots(store, stream_id);

    for (const auto& [snap_id, index_keys] : *versions_for_snapshots) {
        for (const auto& index_key : index_keys) {
            auto& snapshot_info = snapshots_for_symbol[{index_key.id(), index_key.version_id()}];
            snapshot_info.snapshots.push_back(snap_id);
            snapshot_info.index_creation_ts = index_key.creation_ts();
        }
    }

    for (auto& [sid, snapshot_info] : snapshots_for_symbol)
        std::ranges::sort(snapshot_info.snapshots);
}

static VersionResultVector get_latest_versions_for_symbols(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map,
        std::vector<StreamId>&& symbols, SymbolVersionToSnapshotInfoMap&& snapshots_for_symbol
) {
    const auto window_size = async::TaskScheduler::instance()->io_thread_count();
    // We are going to use folly::collect to short-circuit on any network errors, which means we need to keep everything
    // alive even after this function exits to avoid segfaults in workers that are still going after one worker raises
    auto snapshots_for_symbol_ptr = std::make_shared<SymbolVersionToSnapshotInfoMap>(std::move(snapshots_for_symbol));
    auto opt_version_result_futures = folly::window(
            std::move(symbols),
            [store, version_map, snapshots_for_symbol_ptr](StreamId&& stream_id) {
                return async::submit_io_task(CheckReloadTask{
                                                     store,
                                                     version_map,
                                                     stream_id,
                                                     LoadStrategy{LoadType::LATEST, LoadObjective::UNDELETED_ONLY}
                                             }
                ).thenValueInline([stream_id, snapshots_for_symbol_ptr](auto&& version_map_entry) {
                    const auto& opt_version_key = version_map_entry->get_first_index(false).first;
                    if (opt_version_key) {
                        auto snapshots_it =
                                snapshots_for_symbol_ptr->find(std::make_pair(stream_id, opt_version_key->version_id())
                                );
                        auto snapshots = snapshots_it == snapshots_for_symbol_ptr->end()
                                                 ? std::vector<SnapshotId>()
                                                 : std::move(snapshots_it->second.snapshots);
                        return std::make_optional<VersionResult>(
                                stream_id,
                                opt_version_key->version_id(),
                                opt_version_key->creation_ts(),
                                std::move(snapshots),
                                false
                        );
                    } else {
                        return std::optional<VersionResult>();
                    }
                });
            },
            window_size
    );
    auto opt_version_results = folly::collect(std::move(opt_version_result_futures)).get();
    VersionResultVector res;
    res.reserve(opt_version_results.size());
    // opt_version_results are already in alphabetical order of symbols, so no sorting required
    for (auto&& opt_version_result : opt_version_results) {
        if (opt_version_result.has_value()) {
            res.emplace_back(std::move(opt_version_result.value()));
        }
    }
    return res;
}

static VersionResultVector get_all_versions_for_symbols(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map,
        std::vector<StreamId>&& symbols, SymbolVersionToSnapshotInfoMap&& snapshots_for_symbol
) {
    const auto window_size = async::TaskScheduler::instance()->io_thread_count();
    // We are going to use folly::collect to short-circuit on any network errors, which means we need to keep everything
    // alive even after this function exits to avoid segfaults in workers that are still going after one worker raises
    auto snapshots_for_symbol_ptr = std::make_shared<SymbolVersionToSnapshotInfoMap>(std::move(snapshots_for_symbol));
    auto symbol_version_vector_futures = folly::window(
            std::move(symbols),
            [store, version_map, snapshots_for_symbol_ptr](StreamId&& stream_id) {
                return async::submit_io_task(CheckReloadTask{
                                                     store,
                                                     version_map,
                                                     stream_id,
                                                     LoadStrategy{LoadType::ALL, LoadObjective::UNDELETED_ONLY}
                                             })
                        .via(&async::cpu_executor())
                        .thenValue([stream_id, snapshots_for_symbol_ptr](auto&& version_map_entry) {
                            auto all_versions = version_map_entry->get_indexes(false);
                            std::unordered_set<std::pair<StreamId, VersionId>> unpruned_versions;
                            VersionResultVector res;
                            for (const auto& entry : all_versions) {
                                unpruned_versions.emplace(stream_id, entry.version_id());
                                auto snapshots_it =
                                        snapshots_for_symbol_ptr->find(std::make_pair(stream_id, entry.version_id()));
                                auto snapshots = snapshots_it == snapshots_for_symbol_ptr->end()
                                                         ? std::vector<SnapshotId>()
                                                         : std::move(snapshots_it->second.snapshots);
                                res.emplace_back(
                                        stream_id, entry.version_id(), entry.creation_ts(), std::move(snapshots), false
                                );
                            }
                            for (auto& [sym_version, snapshot_info] : *snapshots_for_symbol_ptr) {
                                // For all symbol, version combinations in snapshots, check if they have been pruned,
                                // and if so use the information from the snapshot indexes and set deleted to true.
                                if (sym_version.first == stream_id && !unpruned_versions.contains(sym_version)) {
                                    res.emplace_back(
                                            sym_version.first,
                                            sym_version.second,
                                            snapshot_info.index_creation_ts,
                                            std::move(snapshot_info.snapshots),
                                            true
                                    );
                                }
                            }
                            // All symbols will be the same so compare only on date field
                            std::sort(res.begin(), res.end(), [](const VersionResult& v1, const VersionResult& v2) {
                                return std::get<2>(v1) > std::get<2>(v2);
                            });
                            return res;
                        });
            },
            window_size
    );
    auto symbol_version_vectors = folly::collect(std::move(symbol_version_vector_futures)).get();
    VersionResultVector res;
    res.reserve(std::accumulate(
            symbol_version_vectors.cbegin(),
            symbol_version_vectors.cend(),
            size_t(0),
            [](const size_t& accum, const auto& symbol_version_vector) { return accum + symbol_version_vector.size(); }
    ));
    // symbol_version_vectors are already in alphabetical order of symbols, so no sorting required
    for (auto&& symbol_version_vector : symbol_version_vectors) {
        res.insert(
                res.end(),
                std::make_move_iterator(symbol_version_vector.begin()),
                std::make_move_iterator(symbol_version_vector.end())
        );
    }
    return res;
}

VersionResultVector PythonVersionStore::list_versions(
        const std::optional<StreamId>& stream_id, const std::optional<SnapshotId>& snap_name, bool latest_only,
        bool skip_snapshots
) {
    ARCTICDB_SAMPLE(ListVersions, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: list_versions");

    // If the snapshot name is specified, and we are skipping snapshots (so the user does not want a list of every
    // snapshot that each version is in), then just load that snapshot and transform its contents.
    if (snap_name && skip_snapshots) {
        return list_versions_for_snapshot_without_snapshot_list(store(), stream_id, *snap_name);
    }

    auto stream_ids = std::unordered_set<StreamId>{};

    if (stream_id) {
        stream_ids.insert(*stream_id);
    } else {
        stream_ids = list_streams_unordered(snap_name);
    }

    const bool do_snapshots = !skip_snapshots || snap_name;

    SymbolVersionToSnapshotInfoMap snapshots_for_symbol;
    if (do_snapshots) {
        std::optional<SnapshotMap> versions_for_snapshots;
        get_snapshot_version_info(store(), snapshots_for_symbol, versions_for_snapshots, stream_id);

        if (snap_name) {
            return list_versions_for_snapshot_with_snapshot_list(
                    stream_ids, snap_name, std::move(*versions_for_snapshots), std::move(snapshots_for_symbol)
            );
        }

        // The step below needs to consider streams that have been deleted but are kept alive by a snapshot
        if (!stream_id && versions_for_snapshots) {
            for (const auto& keys : *versions_for_snapshots | ranges::views::values) {
                for (const AtomKey& key : keys) {
                    stream_ids.insert(key.id());
                }
            }
        }
    }

    std::vector<StreamId> ordered_stream_ids(
            std::make_move_iterator(stream_ids.begin()), std::make_move_iterator(stream_ids.end())
    );
    ranges::sort(ordered_stream_ids, std::greater<StreamId>());

    if (latest_only) {
        return get_latest_versions_for_symbols(
                store(), version_map(), std::move(ordered_stream_ids), std::move(snapshots_for_symbol)
        );
    } else {
        return get_all_versions_for_symbols(
                store(), version_map(), std::move(ordered_stream_ids), std::move(snapshots_for_symbol)
        );
    }
}

namespace {

std::optional<google::protobuf::Any> get_metadata_from_segment(const SegmentInMemory& segment) {
    if (segment.has_user_metadata()) {
        // Between v4.5.0 and v5.2.1 we saved this metadata here (commit 516d16968f0)
        google::protobuf::Any metadata;
        metadata.PackFrom(segment.user_metadata());
        return metadata;
    }
    // Before v4.5.0 and after v5.2.1 we saved this metadata here
    if (const auto* metadata = segment.metadata()) {
        return *metadata;
    }
    return std::nullopt;
}

std::optional<google::protobuf::Any> get_metadata_for_snapshot(
        const std::shared_ptr<Store>& store, const VariantKey& snap_key
) {
    auto seg = store->read_sync(snap_key).second;
    return get_metadata_from_segment(seg);
}

std::pair<std::vector<AtomKey>, std::optional<google::protobuf::Any>> get_versions_and_metadata_from_snapshot(
        const std::shared_ptr<Store>& store, const VariantKey& vk
) {
    auto snapshot_segment = store->read_sync(vk).second;
    return {get_versions_from_segment(snapshot_segment), get_metadata_from_segment(snapshot_segment)};
}

} // namespace

std::vector<std::pair<SnapshotId, py::object>> PythonVersionStore::list_snapshots(std::optional<bool> load_metadata) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: list_snapshots");
    auto fetch_metadata = opt_false(load_metadata);
    std::vector<std::pair<SnapshotId, std::optional<google::protobuf::Any>>> snapshots;
    {
        py::gil_scoped_release release_gil;
        iterate_snapshots(store(), [store = store(), &snapshots, fetch_metadata](const VariantKey& vk) {
            auto metadata = fetch_metadata ? get_metadata_for_snapshot(store, vk) : std::nullopt;
            snapshots.emplace_back(fmt::format("{}", variant_key_id(vk)), std::move(metadata));
        });
    }

    auto snap_ids = std::vector<std::pair<SnapshotId, py::object>>();
    snap_ids.reserve(snapshots.size());
    for (auto& [snapshot_id, metadata] : snapshots) {
        snap_ids.emplace_back(std::move(snapshot_id), python_util::any_metadata_to_py(metadata));
    }
    return snap_ids;
}

void PythonVersionStore::add_to_snapshot(
        const SnapshotId& snap_name, const std::vector<StreamId>& stream_ids,
        const std::vector<VersionQuery>& version_queries
) {
    py::gil_scoped_release release_gil;
    util::check(
            version_queries.empty() || stream_ids.size() == version_queries.size(),
            "List length mismatch in add_to_snapshot: {} != {}",
            stream_ids.size(),
            version_queries.size()
    );
    auto opt_snapshot = get_snapshot(store(), snap_name);
    if (!opt_snapshot) {
        throw NoDataFoundException(snap_name);
    }
    auto [snap_key, snap_segment] = std::move(*opt_snapshot);
    auto [snapshot_contents, user_meta] = get_versions_and_metadata_from_snapshot(store(), snap_key);
    auto [specific_versions_index_map, latest_versions_index_map] = get_stream_index_map(stream_ids, version_queries);
    for (const auto& [stream_id, key] : *latest_versions_index_map) {
        specific_versions_index_map->try_emplace(stream_id, key);
    }

    auto missing = filter_keys_on_existence(
            utils::copy_of_values_as<VariantKey>(*specific_versions_index_map), store(), false
    );
    util::check(missing.empty(), "Cannot snapshot version(s) that have been deleted: {}", missing);

    std::vector<AtomKey> deleted_keys;
    std::vector<AtomKey> retained_keys;

    bool is_delete_keys_immediately =
            variant_key_type(snap_key) != KeyType::SNAPSHOT_REF || !cfg().write_options().delayed_deletes();
    for (auto&& key : snapshot_contents) {
        if (!specific_versions_index_map->contains(key.id())) {
            retained_keys.emplace_back(std::move(key));
        } else {
            if (is_delete_keys_immediately) {
                deleted_keys.emplace_back(std::move(key));
            }
        }
    }

    for (auto&& [id, key] : *specific_versions_index_map)
        retained_keys.emplace_back(std::move(key));

    std::ranges::sort(retained_keys);
    write_snapshot_entry(store(), retained_keys, snap_name, std::move(user_meta), version_map()->log_changes());
    if (is_delete_keys_immediately) {
        std::unordered_set<StreamId> deleted_stream_ids;
        deleted_stream_ids.reserve(deleted_keys.size());
        for (const auto& key : deleted_keys) {
            deleted_stream_ids.insert(key.id());
        }
        // snap_name is already rewritten, so it must protect the keys it still holds
        delete_trees_responsibly(
                store(), version_map(), deleted_keys, get_master_snapshots_map(store(), deleted_stream_ids)
        )
                .get();
        if (version_map()->log_changes()) {
            log_delete_snapshot(store(), snap_name);
        }
    }
}

void PythonVersionStore::remove_from_snapshot(
        const SnapshotId& snap_name, const std::vector<StreamId>& stream_ids, const std::vector<VersionId>& version_ids
) {
    py::gil_scoped_release release_gil;
    util::check(
            stream_ids.size() == version_ids.size(),
            "List length mismatch in remove_from_snapshot: {} != {}",
            stream_ids.size(),
            version_ids.size()
    );

    auto opt_snapshot = get_snapshot(store(), snap_name);
    if (!opt_snapshot) {
        throw NoDataFoundException(snap_name);
    }
    auto [snap_key, snap_segment] = std::move(*opt_snapshot);
    auto [snapshot_contents, user_meta] = get_versions_and_metadata_from_snapshot(store(), snap_key);

    using SymbolVersion = std::pair<StreamId, VersionId>;
    std::unordered_set<SymbolVersion> symbol_versions;
    for (auto i = 0u; i < stream_ids.size(); ++i) {
        symbol_versions.emplace(stream_ids[i], version_ids[i]);
    }

    bool is_delete_keys_immediately =
            variant_key_type(snap_key) != KeyType::SNAPSHOT_REF || !cfg().write_options().delayed_deletes();
    std::vector<AtomKey> deleted_keys;
    std::vector<AtomKey> retained_keys;
    for (auto&& key : snapshot_contents) {
        if (symbol_versions.find(SymbolVersion{key.id(), key.version_id()}) == symbol_versions.end()) {
            retained_keys.emplace_back(std::move(key));
        } else {
            if (is_delete_keys_immediately) {
                deleted_keys.emplace_back(std::move(key));
            }
        }
    }

    write_snapshot_entry(store(), retained_keys, snap_name, std::move(user_meta), version_map()->log_changes());
    if (is_delete_keys_immediately) {
        std::unordered_set<StreamId> deleted_stream_ids;
        deleted_stream_ids.reserve(deleted_keys.size());
        for (const auto& key : deleted_keys) {
            deleted_stream_ids.insert(key.id());
        }
        delete_trees_responsibly(
                store(), version_map(), deleted_keys, get_master_snapshots_map(store(), deleted_stream_ids), snap_name
        )
                .get();
        if (version_map()->log_changes()) {
            log_delete_snapshot(store(), snap_name);
        }
    }
}

void PythonVersionStore::verify_snapshot(const SnapshotId& snap_name) {
    if (CheckOutcome check_outcome = verify_snapshot_id(snap_name, store());
        std::holds_alternative<Error>(check_outcome)) {
        std::get<Error>(check_outcome).throw_error();
    }
}

void PythonVersionStore::snapshot(
        const SnapshotId& snap_name, const py::object& user_meta, const std::vector<StreamId>& skip_symbols,
        std::map<StreamId, VersionId>& versions, bool allow_partial_snapshot
) {
    ARCTICDB_SAMPLE(CreateSnapshot, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: snapshot");
    auto metadata = python_util::py_metadata_to_any(user_meta);
    py::gil_scoped_release release_gil;

    util::check_arg(skip_symbols.empty() || versions.empty(), "Only one of skip_symbols and versions can be set");

    // Explicitly set logging to error prior to testing if snapshot already exists as otherwise we're guaranteed to
    // see a warning message for all new snapshots (as the key doesn't exist!)
    spdlog::logger& logger = log::storage();
    auto current_level = logger.level();
    logger.set_level(spdlog::level::err);
    auto val = get_snapshot_key(store(), snap_name).has_value();
    logger.set_level(current_level);

    util::check(!val, "Snapshot with name {} already exists", snap_name);

    auto index_keys = std::vector<AtomKey>();
    if (versions.empty()) {
        // User did not provide explicit versions to snapshot, get latest of all filtered symbols.
        auto skip_symbols_set = std::set<StreamId>(skip_symbols.begin(), skip_symbols.end());
        auto all_symbols = list_streams();

        std::vector<StreamId> filtered_symbols;
        std::ranges::set_difference(all_symbols, skip_symbols_set, std::back_inserter(filtered_symbols));

        missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
                !filtered_symbols.empty(),
                "No valid symbols in the library, skipping creation for snapshot: {}",
                snap_name
        );

        auto sym_index_map = batch_get_latest_version(store(), version_map(), filtered_symbols, false);
        index_keys = utils::values(*sym_index_map);
    } else {
        auto batch_result = batch_get_specific_version(
                store(), version_map(), versions, BatchGetVersionOption::LIVE_AND_TOMBSTONED_VER_REF_IN_OTHER_SNAPSHOT
        );
        if (allow_partial_snapshot) {
            missing_data::check<ErrorCode::E_NO_SUCH_VERSION>(
                    !batch_result.found.empty(),
                    "None of the symbol-version pairs specified in versions exist, skipping creation for snapshot: {}",
                    snap_name
            );
        } else {
            if (batch_result.found.size() != versions.size()) {
                std::string error_msg = fmt::format(
                        "Snapshot {} will not be created. Specified symbol-version pairs do not exist in the library: ",
                        snap_name
                );
                for (const auto& kv : versions) {
                    if (!batch_result.found.contains(kv.first)) {
                        error_msg += fmt::format("{}:{} ", kv.first, kv.second);
                    }
                }
                missing_data::raise<ErrorCode::E_NO_SUCH_VERSION>(error_msg);
            }
        }
        index_keys = utils::values(batch_result.found);
        auto missing =
                filter_keys_on_existence(utils::copy_of_values_as<VariantKey>(batch_result.found), store(), false);
        util::check(missing.empty(), "Cannot snapshot version(s) that have been deleted: {}", missing);
    }

    ARCTICDB_DEBUG(log::version(), "Total Index keys in snapshot={}", index_keys.size());
    write_snapshot_entry(store(), index_keys, snap_name, std::move(metadata), version_map()->log_changes());
}

std::set<StreamId> PythonVersionStore::list_streams(
        const std::optional<SnapshotId>& snap_name, const std::optional<std::string>& regex,
        const std::optional<std::string>& prefix, const std::optional<bool>& opt_use_symbol_list,
        const std::optional<bool>& opt_all_symbols

) {
    auto res = list_streams_unordered_internal(snap_name, regex, prefix, opt_use_symbol_list, opt_all_symbols);
    return {std::make_move_iterator(res.begin()), std::make_move_iterator(res.end())};
}

std::unordered_set<StreamId> PythonVersionStore::list_streams_unordered(
        const std::optional<SnapshotId>& snap_name, const std::optional<std::string>& regex,
        const std::optional<std::string>& prefix, const std::optional<bool>& opt_use_symbol_list,
        const std::optional<bool>& opt_all_symbols

) {
    return list_streams_unordered_internal(snap_name, regex, prefix, opt_use_symbol_list, opt_all_symbols);
}

size_t PythonVersionStore::compact_symbol_list() { return compact_symbol_list_internal(); }

std::unordered_map<VersionId, bool> PythonVersionStore::get_all_tombstoned_versions(const StreamId& stream_id) {
    return ::arcticdb::get_all_tombstoned_versions(store(), version_map(), stream_id);
}

void PythonVersionStore::delete_snapshot(const SnapshotId& snap_name) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: delete_snapshot");
    auto opt_snapshot = get_snapshot(store(), snap_name);
    if (!opt_snapshot) {
        throw NoDataFoundException(snap_name);
    }
    auto [snap_key, snap_segment] = std::move(*opt_snapshot);

    if (variant_key_type(snap_key) == KeyType::SNAPSHOT_REF && cfg().write_options().delayed_deletes()) {
        ARCTICDB_DEBUG(log::version(), "Delaying deletion of Snapshot {}", snap_name);
        tombstone_snapshot(store(), to_ref(snap_key), std::move(snap_segment), version_map()->log_changes());
    } else {
        delete_snapshot_sync(snap_name, snap_key);
        if (version_map()->log_changes()) {
            log_delete_snapshot(store(), snap_name);
        }
    }
}

void PythonVersionStore::delete_snapshot_sync(const SnapshotId& snap_name, const VariantKey& snap_key) {
    ARCTICDB_DEBUG(log::version(), "Deleting data of Snapshot {}", snap_name);

    auto snap_map_and_keys = get_master_snapshots_map_and_keys_in_given_snapshot(store(), snap_key);

    ARCTICDB_DEBUG(log::version(), "Deleting Snapshot {}", snap_name);
    store()->remove_key(snap_key).get();

    try {
        delete_trees_responsibly(
                store(), version_map(), snap_map_and_keys.index_keys_in_given_snapshot, snap_map_and_keys.map, snap_name
        )
                .get();
        ARCTICDB_DEBUG(log::version(), "Deleted orphaned index keys in snapshot {}", snap_name);
    } catch (const std::exception& ex) {
        log::version().warn("Garbage collection of unreachable deleted index keys failed due to: {}", ex.what());
    }
}

namespace {

std::vector<SnapshotVariantKey> ARCTICDB_UNUSED iterate_snapshot_tombstones(
        const std::string& limit_stream_id, std::set<IndexTypeKey>& candidates, const std::shared_ptr<Store>& store
) {

    std::vector<SnapshotVariantKey> snap_tomb_keys;
    if (limit_stream_id.empty()) {
        store->iterate_type(
                KeyType::SNAPSHOT_TOMBSTONE,
                [&store, &candidates, &snap_tomb_keys](VariantKey&& snap_tomb_key) {
                    ARCTICDB_DEBUG(log::version(), "Processing {}", snap_tomb_key);
                    std::vector<IndexTypeKey> indexes{};
                    auto snap_seg = store->read_sync(snap_tomb_key).second;
                    auto before ARCTICDB_UNUSED = candidates.size();

                    for (size_t idx = 0; idx < snap_seg.row_count(); idx++) {
                        auto key = read_key_row(snap_seg, static_cast<ssize_t>(idx));
                        if (candidates.count(key) ==
                            0) { // Snapshots often hold the same keys, so worthwhile optimisation
                            indexes.emplace_back(std::move(key));
                        }
                    }

                    if (!indexes.empty()) {
                        filter_keys_on_existence(indexes, store, true);
                        candidates.insert(std::move_iterator(indexes.begin()), std::move_iterator(indexes.end()));
                        indexes.clear();
                    }

                    ARCTICDB_DEBUG(
                            log::version(),
                            "Processed {} keys from snapshot {}. {} are unique.",
                            snap_seg.row_count(),
                            variant_key_id(snap_tomb_key),
                            candidates.size() - before
                    );
                    snap_tomb_keys.emplace_back(std::move(snap_tomb_key));
                }
        );
    }
    return snap_tomb_keys;
}

} // namespace

// Kept for backwards compatibility
void PythonVersionStore::delete_version(const StreamId& stream_id, VersionId version_id) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: delete_version");
    delete_versions(stream_id, {version_id});
}

void PythonVersionStore::delete_versions(const StreamId& stream_id, const std::vector<VersionId>& version_ids) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: delete_versions");
    if (version_ids.empty()) {
        log::version().info("No version ids passed for delete_versions for stream {}, skipping", stream_id);
        return;
    }

    std::unordered_set<VersionId> version_ids_set(version_ids.begin(), version_ids.end());
    auto result = ::arcticdb::tombstone_versions(store(), version_map(), stream_id, version_ids_set);
    if (!result.keys_to_delete.empty() && !cfg().write_options().delayed_deletes()) {
        delete_tree(result.keys_to_delete, result);
    }

    if (result.no_undeleted_left && cfg().symbol_list()) {
        symbol_list().remove_symbol(store(), stream_id, result.latest_version_);
    }
}

std::vector<std::optional<DataError>> PythonVersionStore::batch_delete(
        const std::vector<StreamId>& stream_ids, const std::vector<std::vector<VersionId>>& version_ids
) {
    // This error can only be triggered when the function is called from batch_delete_versions
    // The other code paths make checks that prevents us getting to this point
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            stream_ids.size() == version_ids.size(),
            "when calling batch_delete_versions, stream_ids and version_ids must have the same size"
    );

    auto results = batch_delete_internal(stream_ids, version_ids);

    std::vector<std::optional<DataError>> return_results;

    std::vector<IndexTypeKey> keys_to_delete;
    std::vector<std::pair<StreamId, VersionId>> symbols_to_delete;

    for (const auto& result : results) {
        util::variant_match(
                result,
                [&](const version_store::TombstoneVersionResult& tombstone_result) {
                    return_results.emplace_back(std::nullopt);

                    if (tombstone_result.keys_to_delete.empty()) {
                        log::version().warn("Nothing to delete for symbol '{}'", tombstone_result.symbol);
                        return;
                    }

                    if (!cfg().write_options().delayed_deletes()) {
                        keys_to_delete.insert(
                                keys_to_delete.end(),
                                tombstone_result.keys_to_delete.begin(),
                                tombstone_result.keys_to_delete.end()
                        );
                    }

                    if (tombstone_result.no_undeleted_left && cfg().symbol_list() &&
                        !tombstone_result.keys_to_delete.empty()) {
                        symbols_to_delete.emplace_back(tombstone_result.symbol, tombstone_result.latest_version_);
                    }
                },
                [&](const DataError& data_error) {
                    return_results.emplace_back(std::make_optional(std::move(data_error)));
                }
        );
    }

    // Make sure to call delete_tree and thus get_master_snapshots_map only once for all symbols
    if (!keys_to_delete.empty()) {
        delete_tree(keys_to_delete, TombstoneVersionResult{true});
    }

    auto sym_delete_results = batch_delete_symbols_internal(symbols_to_delete);

    for (size_t i = 0; i < symbols_to_delete.size(); ++i) {
        const auto& result = sym_delete_results[i];
        if (std::holds_alternative<DataError>(result)) {
            return_results[i] = std::make_optional(std::get<DataError>(result));
        }
    }

    return return_results;
}

void PythonVersionStore::prune_previous_versions(const StreamId& stream_id) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: prune_previous_versions stream_id={}", stream_id);
    const std::shared_ptr<VersionMapEntry>& entry = version_map()->check_reload(
            store(), stream_id, LoadStrategy{LoadType::ALL, LoadObjective::UNDELETED_ONLY}, __FUNCTION__
    );
    storage::check<ErrorCode::E_SYMBOL_NOT_FOUND>(!entry->empty(), "Symbol {} is not found", stream_id);
    auto [latest, deleted] = entry->get_first_index(false);
    util::check(static_cast<bool>(latest), "Failed to find latest index");
    auto prev_id = get_prev_version_in_entry(entry, latest->version_id());
    if (!prev_id) {
        ARCTICDB_DEBUG(log::version(), "No previous versions to prune for stream_id={}", stream_id);
        return;
    }

    auto previous = ::arcticdb::get_specific_version(store(), version_map(), stream_id, *prev_id);
    auto [_, pruned_indexes] = version_map()->tombstone_from_key_or_all(store(), stream_id, previous);
    delete_unreferenced_pruned_indexes(std::move(pruned_indexes), *latest).get();
}

void PythonVersionStore::delete_all_versions(const StreamId& stream_id) {
    ARCTICDB_SAMPLE(DeleteAllVersions, 0)

    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: delete_all_versions");
    try {
        auto res = tombstone_all_async(store(), version_map(), stream_id).get();
        auto version_id = res.latest_version_;
        auto all_index_keys = res.keys_to_delete;

        if (all_index_keys.empty()) {
            log::version().warn("Nothing to delete for symbol '{}'", stream_id);
            return;
        }
        if (cfg().symbol_list())
            symbol_list().remove_symbol(store(), stream_id, version_id);

        ARCTICDB_DEBUG(
                log::version(),
                "Version heads deleted for symbol {}. Proceeding with index keys total of {}",
                stream_id,
                all_index_keys.size()
        );
        if (!cfg().write_options().delayed_deletes()) {
            delete_tree({all_index_keys.begin(), all_index_keys.end()});
        } else {
            ARCTICDB_DEBUG(log::version(), "Not deleting data for {}", stream_id);
        }

        ARCTICDB_DEBUG(log::version(), "Delete of Symbol {} successful", stream_id);
    } catch (const StorageException& ex) {
        log::version().error("Got storage exception in delete - possible parallel deletion?: {}", ex.what());
    } catch (const CodecException& ex) {
        log::version().error("Got codec exception in delete - possible parallel deletion?: {}", ex.what());
    }
}

std::vector<AtomKey> PythonVersionStore::get_version_history(const StreamId& stream_id) {
    return get_index_and_tombstone_keys<AtomKey>(store(), version_map(), stream_id);
}

void PythonVersionStore::_compact_version_map(const StreamId& id) { version_map()->compact(store(), id); }

void PythonVersionStore::compact_library(size_t batch_size) {
    version_map()->compact_if_necessary_stand_alone(store(), batch_size);
}

std::vector<SliceAndKey> PythonVersionStore::list_incompletes(const StreamId& stream_id) {
    auto entries = get_incomplete(store(), stream_id, unspecified_range(), 0u, true, false);
    auto output = util::reserve_vector<SliceAndKey>(entries.size());
    for (auto& entry : entries) {
        output.emplace_back(std::move(entry.slice_and_key_));
    }
    return output;
}

void PythonVersionStore::clear(const bool continue_on_error) {
    version_map()->flush();
    if (store()->fast_delete()) {
        // Most storage backends have a fast deletion method for a db/collection equivalent, eg. drop() for mongo and
        // lmdb and iterating each key is always going to be suboptimal.
        ARCTICDB_DEBUG(log::version(), "Fast deleting library as supported by storage");
        return;
    }

    delete_all(store(), continue_on_error);
}

bool PythonVersionStore::empty() { return is_empty_excluding_key_types({KeyType::SYMBOL_LIST}); }

bool PythonVersionStore::is_empty_excluding_key_types(const std::vector<KeyType>& excluded_key_types) {
    // No good way to break out of these iterations, so use exception for flow control
    try {
        foreach_key_type([&excluded_key_types, store = store()](KeyType key_type) {
            if (std::ranges::find(excluded_key_types, key_type) == excluded_key_types.end()) {
                store->iterate_type(key_type, [](VariantKey&&) { throw std::exception(); });
            }
        });
    } catch (...) {
        return false;
    }
    return true;
}

void PythonVersionStore::force_delete_symbol(const StreamId& stream_id) {
    version_map()->delete_all_versions(store(), stream_id);
    delete_all_for_stream(store(), stream_id, true);
    version_map()->flush();
}

} // namespace arcticdb::version_store
