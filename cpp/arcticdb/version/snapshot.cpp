/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/version/version_log.hpp>
#include <arcticdb/stream/index_aggregator.hpp>

#include <algorithm>
#include <functional>

using namespace arcticdb::entity;
using namespace arcticdb::stream;

namespace arcticdb {

namespace {

const SnapshotId& entry_id(const VariantKey& vk) { return variant_key_id(vk); }
const SnapshotId& entry_id(const SnapshotEntry& entry) { return variant_key_id(entry.key); }

void validate_snapshot_key(KeyType key_type, const VariantKey& vk) {
    const bool valid = (key_type == KeyType::SNAPSHOT_REF && std::holds_alternative<RefKey>(vk)) ||
                       (key_type == KeyType::SNAPSHOT && std::holds_alternative<AtomKey>(vk));
    util::check(
            valid && variant_key_type(vk) == key_type,
            "Expected {} snapshot key, got {}",
            key_type == KeyType::SNAPSHOT_REF ? "SNAPSHOT_REF RefKey" : "SNAPSHOT AtomKey",
            variant_key_view(vk)
    );
}

template<typename Entry>
std::vector<Entry> merge_snapshot_entries(std::vector<Entry> refs, std::vector<Entry> atoms) {
    if (atoms.empty()) {
        return refs;
    }
    if (refs.empty()) {
        return atoms;
    }
    std::unordered_set<SnapshotId> seen;
    seen.reserve(refs.size());
    for (const auto& entry : refs) {
        seen.insert(entry_id(entry));
    }
    refs.reserve(refs.size() + atoms.size());
    for (auto& entry : atoms) {
        if (!seen.contains(entry_id(entry))) {
            refs.emplace_back(std::move(entry));
        }
    }
    return refs;
}

std::vector<VariantKey> iterate_snapshot_type(const std::shared_ptr<Store>& store, KeyType key_type) {
    std::vector<VariantKey> keys;
    store->iterate_type(key_type, [&keys, key_type](VariantKey&& vk) {
        validate_snapshot_key(key_type, vk);
        keys.emplace_back(std::move(vk));
    });
    return keys;
}

} // namespace

void write_snapshot_entry(
        std::shared_ptr<StreamSink> store, std::vector<AtomKey>& keys, const SnapshotId& snapshot_id,
        std::optional<google::protobuf::Any> metadata, bool log_changes, KeyType key_type
) {
    ARCTICDB_SAMPLE(WriteJournalEntry, 0)
    ARCTICDB_RUNTIME_DEBUG(log::snapshot(), "Command: write snapshot entry");
    IndexAggregator<RowCountIndex> snapshot_agg(
            snapshot_id,
            [&store, key_type, &snapshot_id](SegmentInMemory&& segment) {
                store->write(key_type, snapshot_id, std::move(segment)).get();
            }
    );

    ARCTICDB_DEBUG(log::snapshot(), "Constructing snapshot {}", snapshot_id);
    // Most of the searches in snapshot are for a given symbol, this helps us do a binary search on the segment
    // on read time.
    std::ranges::sort(keys, {}, &AtomKey::id);

    for (const auto& key : keys) {
        ARCTICDB_DEBUG(log::snapshot(), "Adding key {}", key);
        snapshot_agg.add_key(key);
    }

    if (metadata) {
        snapshot_agg.set_metadata(std::move(*metadata));

        // Bewared: Between v4.5.0 and v5.2.1 we only saved this metadata on the
        // timeseries_descriptor user_metadata field and we need to keep support for data serialized like
        // that.
        // TimeseriesDescriptor timeseries_descriptor;
        // python_util::pb_from_python(user_meta, *timeseries_descriptor.mutable_proto().mutable_user_meta());
        // snapshot_agg.set_timeseries_descriptor(timeseries_descriptor);
    }

    snapshot_agg.finalize();
    if (log_changes) {
        log_create_snapshot(store, snapshot_id);
    }
}

void tombstone_snapshot(
        const std::shared_ptr<StreamSink>& store, const RefKey& key, SegmentInMemory&& segment_in_memory,
        bool log_changes
) {
    store->remove_key_sync(key); // Make the snapshot "disappear" to normal APIs
    if (log_changes) {
        log_delete_snapshot(store, key.id());
    }
    // Append a timestamp to the ID so that other snapshot(s) can reuse the same snapshot name before the cleanup job:
    std::string new_key = fmt::format("{}@{:x}", key, util::SysClock::coarse_nanos_since_epoch() / 1'000'000);
    store->write(KeyType::SNAPSHOT_TOMBSTONE, new_key, std::move(segment_in_memory)).get();
}

void tombstone_snapshot(
        const std::shared_ptr<StreamSink>& store, storage::KeySegmentPair& key_segment_pair, bool log_changes
) {
    store->remove_key(key_segment_pair.ref_key()).get(); // Make the snapshot "disappear" to normal APIs
    if (log_changes) {
        log_delete_snapshot(store, key_segment_pair.ref_key().id());
    }
    // Append a timestamp to the ID so that other snapshot(s) can reuse the same snapshot name before the cleanup job:
    std::string new_key =
            fmt::format("{}@{:x}", key_segment_pair.ref_key(), util::SysClock::coarse_nanos_since_epoch() / 1'000'000);
    key_segment_pair.set_key(RefKey(std::move(new_key), KeyType::SNAPSHOT_TOMBSTONE));
    store->write_compressed(std::move(key_segment_pair)).get();
}

void iterate_snapshots(const std::shared_ptr<Store>& store, folly::Function<void(entity::VariantKey&)> visitor) {
    ARCTICDB_SAMPLE(IterateSnapshots, 0)

    auto ref_keys = iterate_snapshot_type(store, KeyType::SNAPSHOT_REF);
    auto legacy_keys = iterate_snapshot_type(store, KeyType::SNAPSHOT);
    auto snap_variant_keys = merge_snapshot_entries(std::move(ref_keys), std::move(legacy_keys));

    for (auto& vk : snap_variant_keys) {
        try {
            visitor(vk);
        } catch (storage::KeyNotFoundException& e) {
            std::for_each(e.keys().begin(), e.keys().end(), [&vk, &e](const VariantKey& key) {
                if (key != vk)
                    throw storage::KeyNotFoundException(std::move(e.keys()));
            });
            ARCTICDB_DEBUG(log::version(), "Ignored exception due to {} being deleted during iterate_snapshots().");
        }
    }
}

// First row of a snapshot segment sorted by stream id whose stream id is not less than `stream_id`.
// Numeric ids are stored as timestamps and string ids as string pool offsets. The comparator orders rows as the
// StreamId built by stream_id_from_segment would. String rows are compared to a StringId without materialising the
// string.
static size_t lower_bound_row_for_stream_id(const SegmentInMemory& seg, const StreamId& stream_id) {
    const auto& column = seg.column(util::lossless_cast<position_t>(pipelines::index::Fields::stream_id));
    const ColumnData data = column.data();
    using StringTDT = ScalarTagType<DataTypeTag<DataType::UTF_DYNAMIC64>>;
    using NumericTDT = ScalarTagType<DataTypeTag<DataType::INT64>>;
    if (is_sequence_type(column.type().data_type())) {
        const auto it = lower_bound<StringTDT, IteratorType::ENUMERATED>(
                data,
                stream_id,
                [&seg](uint64_t offset, const StreamId& id) {
                    const std::string_view row_id = seg.string_at_offset(static_cast<position_t>(offset));
                    if (const auto* string_id = std::get_if<StringId>(&id)) {
                        return row_id < *string_id;
                    }
                    return StreamId{std::string{row_id}} < id;
                }
        );
        return it == data.cend<StringTDT, IteratorType::ENUMERATED>() ? static_cast<size_t>(column.row_count())
                                                                      : static_cast<size_t>(it->idx());
    }
    const auto it = lower_bound<NumericTDT, IteratorType::ENUMERATED>(
            data, stream_id, [](timestamp numeric_id, const StreamId& id) { return StreamId{numeric_id} < id; }
    );
    return it == data.cend<NumericTDT, IteratorType::ENUMERATED>() ? static_cast<size_t>(column.row_count())
                                                                   : static_cast<size_t>(it->idx());
}

std::optional<size_t> row_id_for_stream_in_snapshot_segment(
        SegmentInMemory& seg, bool using_ref_key, const StreamId& stream_id, const std::optional<VersionId> version_id
) {
    if (using_ref_key) {
        // With ref keys we are sure the snapshot segment has the index atom keys sorted by stream_id.
        const auto lb = lower_bound_row_for_stream_id(seg, stream_id);
        if (lb == seg.row_count() ||
            stream_id_from_segment<pipelines::index::Fields>(seg, static_cast<ssize_t>(lb)) != stream_id ||
            (version_id.has_value() &&
             version_id_from_segment<pipelines::index::Fields>(seg, static_cast<ssize_t>(lb)) != *version_id)) {
            return std::nullopt;
        } else {
            return lb;
        }
    } else {
        // Fall back to linear search for old atom key snapshots.
        for (size_t idx = 0; idx < seg.row_count(); idx++) {
            // Check that the version id matches first if provided as this does not involve materialising a string from
            // the string pool
            if (!version_id.has_value() ||
                version_id_from_segment<pipelines::index::Fields>(seg, static_cast<ssize_t>(idx)) == *version_id) {
                auto row_stream_id = stream_id_from_segment<pipelines::index::Fields>(seg, static_cast<ssize_t>(idx));
                if (row_stream_id == stream_id) {
                    return idx;
                }
            }
        }
        return std::nullopt;
    }
}

std::unordered_set<entity::AtomKey> get_index_keys_in_snapshots(
        const std::shared_ptr<Store>& store, const StreamId& stream_id
) {
    ARCTICDB_SAMPLE(GetIndexKeysInSnapshot, 0)

    std::unordered_set<entity::AtomKey> index_keys_in_snapshots{};

    iterate_snapshots(store, [&index_keys_in_snapshots, &store, &stream_id](const VariantKey& vk) {
        ARCTICDB_DEBUG(log::snapshot(), "Reading snapshot {}", vk);
        bool snapshot_using_ref = variant_key_type(vk) == KeyType::SNAPSHOT_REF;
        SegmentInMemory snapshot_segment = store->read_sync(vk).second;
        if (snapshot_segment.row_count() == 0) {
            // Snapshot has no rows, just skip this.
            ARCTICDB_DEBUG(
                    log::version(),
                    "Snapshot: {} does not have index keys (searching for symbol: {}), skipping.",
                    variant_key_id(vk),
                    stream_id
            );
            return;
        }
        auto opt_idx_for_stream_id =
                row_id_for_stream_in_snapshot_segment(snapshot_segment, snapshot_using_ref, stream_id);
        if (opt_idx_for_stream_id) {
            ARCTICDB_DEBUG(log::snapshot(), "Found index key for {} at {}", stream_id, *opt_idx_for_stream_id);
            auto stream_idx = *opt_idx_for_stream_id;
            index_keys_in_snapshots.emplace(read_key_row(snapshot_segment, static_cast<ssize_t>(stream_idx)));
        } else {
            ARCTICDB_DEBUG(log::snapshot(), "Failed to find index key for {}", stream_id);
        }
    });

    return index_keys_in_snapshots;
}

static std::optional<AtomKey> index_key_for_stream_and_version_in_snapshot_segment(
        SegmentInMemory& seg, bool using_ref_key, const StreamId& stream_id, VersionId version_id
) {
    if (auto opt_row_idx = row_id_for_stream_in_snapshot_segment(seg, using_ref_key, stream_id, version_id)) {
        return read_key_row(seg, *opt_row_idx);
    } else {
        return std::nullopt;
    }
}

std::optional<AtomKey> find_index_key_in_snapshots(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, VersionId version_id
) {
    std::vector<VariantKey> snapshot_keys;
    iterate_snapshots(store, [&snapshot_keys](auto&& snapshot_key) {
        snapshot_keys.emplace_back(std::move(snapshot_key));
    });
    std::optional<AtomKey> res;
    std::atomic<bool> found{false};
    const auto window_size = async::TaskScheduler::instance()->io_thread_count();
    auto futures = folly::window(
            std::move(snapshot_keys),
            [store, &stream_id, version_id, &res, &found](const VariantKey& snapshot_key) {
                if (found.load()) {
                    return folly::makeFuture();
                } else {
                    return store->read(snapshot_key)
                            .thenValueInline([&stream_id, version_id, &res, &found](auto&& key_seg) {
                                auto snapshot_key = std::move(key_seg.first);
                                auto snapshot_segment = std::move(key_seg.second);
                                auto opt_res = index_key_for_stream_and_version_in_snapshot_segment(
                                        snapshot_segment,
                                        variant_key_type(snapshot_key) == KeyType::SNAPSHOT_REF,
                                        stream_id,
                                        version_id
                                );
                                if (opt_res.has_value()) {
                                    bool f{false};
                                    if (found.compare_exchange_strong(f, true)) {
                                        res = std::move(opt_res);
                                    }
                                }
                                return folly::Unit{};
                            });
                }
            },
            window_size
    );
    // Need collectAll in case snapshot keys were deleted since the listing operation
    folly::collectAll(futures).get();
    return res;
}

/**
 * Returned pair has first: keys not in snapshots, second: keys in snapshots.
 */
std::pair<std::vector<AtomKey>, std::unordered_set<AtomKey>> get_index_keys_partitioned_by_inclusion_in_snapshots(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, std::vector<entity::AtomKey>&& all_index_keys
) {
    ARCTICDB_SAMPLE(GetIndexKeysPartitionedByInclusionInSnapshots, 0)
    auto index_keys_in_snapshot = get_index_keys_in_snapshots(store, stream_id);
    std::erase_if(all_index_keys, [&index_keys_in_snapshot](const auto& index_key) {
        return index_keys_in_snapshot.count(index_key) == 1;
    });
    return {std::move(all_index_keys), std::move(index_keys_in_snapshot)};
}

static VariantKey get_ref_key(const SnapshotId& snap_name) { return RefKey{snap_name, KeyType::SNAPSHOT_REF}; }

std::optional<VariantKey> get_snapshot_key(const std::shared_ptr<Store>& store, const SnapshotId& snap_name) {
    ARCTICDB_SAMPLE(getSnapshot, 0)

    if (auto maybe_ref_key = get_ref_key(snap_name); store->key_exists_sync(maybe_ref_key))
        return maybe_ref_key;

    // Fall back to iteration
    ARCTICDB_DEBUG(log::version(), "Ref key not found for snapshot, falling back to slow path: {}", snap_name);
    auto legacy_keys = find_legacy_snapshot_keys(store, snap_name);
    if (legacy_keys.empty())
        return std::nullopt;
    return std::move(legacy_keys.back());
}

static std::unordered_map<SnapshotId, std::optional<VariantKey>> all_ref_keys(
        const std::vector<SnapshotId>& snap_names, const std::vector<VariantKey>& ref_keys
) {
    std::unordered_map<SnapshotId, std::optional<VariantKey>> output;
    output.reserve(snap_names.size());
    for (auto name : folly::enumerate(snap_names))
        output.try_emplace(*name, ref_keys[name.index]);

    return output;
}

static std::unordered_map<SnapshotId, std::optional<VariantKey>> get_snapshot_keys_via_iteration(
        const std::vector<bool>& ref_key_exists, const std::vector<SnapshotId>& snap_names,
        const std::vector<VariantKey>& ref_keys, const std::shared_ptr<Store>& store
) {
    std::unordered_map<SnapshotId, std::optional<VariantKey>> output;
    for (auto snap : folly::enumerate(snap_names)) {
        if (!ref_key_exists[snap.index])
            output.try_emplace(*snap, std::nullopt);
    }

    store->iterate_type(KeyType::SNAPSHOT, [&output](VariantKey&& vk) {
        if (auto it = output.find(variant_key_id(vk)); it != output.end())
            it->second = std::move(vk);
    });

    for (auto snap : folly::enumerate(snap_names)) {
        if (ref_key_exists[snap.index])
            output.try_emplace(*snap, ref_keys[snap.index]);
    }
    return output;
}

std::unordered_map<SnapshotId, std::optional<VariantKey>> get_keys_for_snapshots(
        const std::shared_ptr<Store>& store, const std::vector<SnapshotId>& snap_names
) {
    std::vector<VariantKey> ref_keys;
    ref_keys.resize(snap_names.size());
    std::ranges::transform(snap_names, std::begin(ref_keys), get_ref_key);

    auto found_keys =
            folly::collect(store->batch_key_exists(ref_keys))
                    .via(&async::io_executor())
                    .thenValue([&snap_names, &ref_keys, store](std::vector<bool> ref_key_exists) {
                        if (std::ranges::all_of(ref_key_exists, [](bool b) { return b; })) {
                            return all_ref_keys(snap_names, ref_keys);
                        } else {
                            return get_snapshot_keys_via_iteration(ref_key_exists, snap_names, ref_keys, store);
                        }
                    });

    return std::move(found_keys).get();
}

std::optional<std::pair<VariantKey, SegmentInMemory>> get_snapshot(
        const std::shared_ptr<Store>& store, const SnapshotId& snap_name
) {
    ARCTICDB_SAMPLE(getSnapshot, 0)
    auto opt_snap_key = get_snapshot_key(store, snap_name);
    if (!opt_snap_key)
        return std::nullopt;

    return store->read_sync(*opt_snap_key);
}

std::vector<AtomKey> get_versions_from_segment(
        const SegmentInMemory& snapshot_segment, const std::optional<StreamId>& stream_id
) {
    std::vector<AtomKey> res;
    for (size_t idx = 0; idx < snapshot_segment.row_count(); idx++) {
        auto stream_index = read_key_row(snapshot_segment, static_cast<ssize_t>(idx));
        if (!stream_id.has_value() || *stream_id == stream_index.id()) {
            res.push_back(std::move(stream_index));
        }
    }
    return res;
}

SnapshotMap get_versions_from_snapshots(const std::shared_ptr<Store>& store, const std::optional<StreamId>& stream_id) {
    ARCTICDB_SAMPLE(GetVersionsFromSnapshot, 0)
    SnapshotMap snapshot_map;
    std::vector<VariantKey> snapshot_keys;
    iterate_snapshots(store, [&snapshot_map, &snapshot_keys](auto&& snapshot_key) {
        snapshot_map.emplace(variant_key_id(snapshot_key), std::vector<AtomKey>{});
        snapshot_keys.emplace_back(std::move(snapshot_key));
    });
    const auto window_size = async::TaskScheduler::instance()->io_thread_count();
    auto futures = folly::window(
            std::move(snapshot_keys),
            [store, &snapshot_map, &stream_id](const VariantKey& snapshot_key) {
                return store->read(snapshot_key).thenValueInline([&snapshot_map, &stream_id](auto&& key_seg) {
                    const auto& snapshot_key = key_seg.first;
                    const auto& snapshot_segment = key_seg.second;
                    SnapshotId snapshot_id{fmt::format("{}", variant_key_id(snapshot_key))};
                    snapshot_map[snapshot_id] = get_versions_from_segment(snapshot_segment, stream_id);
                    return folly::Unit{};
                });
            },
            window_size
    );
    // Need collectAll in case snapshot keys were deleted since the listing operation
    folly::collectAll(futures).get();
    return snapshot_map;
}

MasterSnapshotMapWithStats get_master_snapshots_map_with_stats(
        std::shared_ptr<Store> store, const std::optional<std::unordered_set<StreamId>>& stream_ids
) {
    MasterSnapshotMapWithStats out;
    iterate_snapshots(store, [&out, &store, &stream_ids](const VariantKey& sk) {
        ++out.total_snapshots;
        auto snapshot_id = variant_key_id(sk);
        auto snapshot_segment = store->read_sync(sk).second;
        for (size_t idx = 0; idx < snapshot_segment.row_count(); idx++) {
            auto stream_index = read_key_row(snapshot_segment, static_cast<ssize_t>(idx));
            if (!stream_ids || stream_ids->contains(stream_index.id())) {
                out.map[stream_index.id()][stream_index].insert(snapshot_id);
            }
        }
    });
    return out;
}

MasterSnapshotMap get_master_snapshots_map(
        std::shared_ptr<Store> store, const std::optional<std::unordered_set<StreamId>>& stream_ids
) {
    return get_master_snapshots_map_with_stats(std::move(store), stream_ids).map;
}

MasterSnapshotMapAndKeys get_master_snapshots_map_and_keys_in_given_snapshot(
        std::shared_ptr<Store> store, const SnapshotVariantKey& given_snapshot
) {
    MasterSnapshotMapAndKeys out;
    iterate_snapshots(store, [&given_snapshot, &out, &store](const VariantKey& sk) {
        auto snapshot_id = variant_key_id(sk);
        auto snapshot_segment = store->read_sync(sk).second;
        for (size_t idx = 0; idx < snapshot_segment.row_count(); idx++) {
            auto stream_index = read_key_row(snapshot_segment, static_cast<ssize_t>(idx));
            out.map[stream_index.id()][stream_index].insert(snapshot_id);
            if (given_snapshot == sk) {
                out.index_keys_in_given_snapshot.push_back(stream_index);
            }
        }
    });
    return out;
}

ankerl::unordered_dense::set<AtomKey> extract_snapshot_index_keys(const SegmentInMemory& snapshot_segment) {
    ankerl::unordered_dense::set<AtomKey> index_keys;
    index_keys.reserve(snapshot_segment.row_count());
    for (size_t idx = 0; idx < snapshot_segment.row_count(); ++idx) {
        auto key = read_key_row(snapshot_segment, static_cast<ssize_t>(idx));
        if (is_index_key_type(key.type())) {
            index_keys.emplace(std::move(key));
        }
    }
    return index_keys;
}

std::vector<VariantKey> find_legacy_snapshot_keys(const std::shared_ptr<Store>& store, const SnapshotId& snap_name) {
    std::vector<VariantKey> found;
    store->iterate_type(
            KeyType::SNAPSHOT,
            [&found, &snap_name](VariantKey&& vk) {
                validate_snapshot_key(KeyType::SNAPSHOT, vk);
                if (variant_key_id(vk) == snap_name) {
                    found.emplace_back(std::move(vk));
                }
            },
            fmt::format("{}", snap_name)
    );
    return found;
}

folly::SemiFuture<std::vector<SnapshotEntry>> list_snapshot_keys_with_metadata(const std::shared_ptr<Store>& store) {
    const bool use_metadata = store->supports_object_metadata_listing();
    auto list_leg = [&store, use_metadata](KeyType key_type) -> folly::Future<std::vector<SnapshotEntry>> {
        if (!use_metadata) {
            return folly::via(&async::io_executor(), [store, key_type]() {
                std::vector<SnapshotEntry> entries;
                store->iterate_type(key_type, [&entries, key_type](VariantKey&& vk) {
                    validate_snapshot_key(key_type, vk);
                    entries.push_back(SnapshotEntry{std::move(vk), std::nullopt});
                });
                return entries;
            });
        }
        auto entries = std::make_shared<std::vector<SnapshotEntry>>();
        return folly::makeFutureWith([&]() {
                   return store->visit_object_metadata(
                           key_type,
                           [entries, key_type](const VariantKey& k, const storage::ObjectMetadata& m) {
                               validate_snapshot_key(key_type, k);
                               entries->push_back(SnapshotEntry{k, m});
                           }
                   );
               })
                // Capture store to keep non-AsyncStore implementations alive until listing settles.
                .thenValueInline([entries, store](folly::Unit) { return std::move(*entries); });
    };

    auto ref_fut = list_leg(KeyType::SNAPSHOT_REF);
    auto atom_fut = list_leg(KeyType::SNAPSHOT);
    return folly::collectAll(std::move(ref_fut), std::move(atom_fut)).deferValue([](auto&& res) {
        auto& [refs_try, atoms_try] = res;
        auto refs = std::move(refs_try).value();
        auto atoms = std::move(atoms_try).value();
        return merge_snapshot_entries(std::move(refs), std::move(atoms));
    });
}

} // namespace arcticdb
