/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/codec/codec.hpp>
#include <arcticdb/entity/key.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/storage/failure_simulation.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/storage/storage_utils.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/piloted_clock.hpp>
#include <arcticdb/util/variant.hpp>

#include <folly/synchronization/NativeSemaphore.h>

namespace arcticdb {

using namespace arcticdb::stream;

AtomKey InMemoryStore::get_key(
        stream::KeyType key_type, VersionId gen_id, const StreamId& stream_id, const IndexValue& start_index,
        const IndexValue& end_index, std::optional<timestamp> creation_ts
) const {
    return atom_key_builder()
            .gen_id(gen_id)
            .content_hash(content_hash_)
            .creation_ts(creation_ts.value_or(PilotedClock::nanos_since_epoch()))
            .start_index(start_index)
            .end_index(end_index)
            .build(stream_id, key_type);
}

folly::Future<VariantKey> InMemoryStore::write(
        KeyType key_type, VersionId gen_id, const StreamId& stream_id, IndexValue start_index, IndexValue end_index,
        SegmentInMemory&& segment
) {
    auto key = get_key(key_type, gen_id, stream_id, start_index, end_index);
    add_segment(key, std::move(segment));
    ARCTICDB_DEBUG(log::storage(), "Mock store adding atom key {}", key);
    return folly::makeFuture(key);
}

folly::Future<entity::VariantKey> InMemoryStore::write(
        stream::KeyType key_type, VersionId gen_id, const StreamId& stream_id, timestamp creation_ts,
        IndexValue start_index, IndexValue end_index, SegmentInMemory&& segment
) {
    auto key = get_key(key_type, gen_id, stream_id, start_index, end_index, creation_ts);
    add_segment(key, std::move(segment));
    ARCTICDB_DEBUG(log::storage(), "Mock store adding atom key {}", key);
    return folly::makeFuture(key);
}

folly::Future<VariantKey> InMemoryStore::update(
        const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts
) {
    if (!opts.upsert_) {
        util::check_rte(key_exists(key).get(), "update called with upsert=false but key does not exist");
    }
    if (std::holds_alternative<AtomKey>(key)) {
        add_segment(to_atom(key), std::move(segment));
    } else {
        add_segment(to_ref(key), std::move(segment));
    }
    ARCTICDB_DEBUG(log::storage(), "Mock store adding atom key {}", key);
    return folly::makeFuture(key);
}

VariantKey InMemoryStore::update_sync(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts) {
    return update(key, std::move(segment), opts).get();
}

folly::Future<VariantKey> InMemoryStore::write(stream::PartialKey pk, SegmentInMemory&& segment) {
    return write(pk.key_type, pk.version_id, pk.stream_id, pk.start_index, pk.end_index, std::move(segment));
}

entity::VariantKey InMemoryStore::write_sync(
        stream::KeyType key_type, VersionId version_id, const StreamId& stream_id, IndexValue start_index,
        IndexValue end_index, SegmentInMemory&& segment
) {
    return write(key_type, version_id, stream_id, start_index, end_index, std::move(segment)).get();
}

entity::VariantKey InMemoryStore::write_sync(stream::PartialKey pk, SegmentInMemory&& segment) {
    return write(pk, std::move(segment)).get();
}

entity::VariantKey InMemoryStore::write_sync(KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment) {
    return write(key_type, stream_id, std::move(segment)).get();
}

entity::VariantKey InMemoryStore::write_if_none_sync(
        KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment
) {
    auto key = entity::RefKey{stream_id, key_type};
    add_segment(key, std::move(segment), true);
    return key;
}

folly::Future<entity::VariantKey> InMemoryStore::write(
        stream::KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment
) {
    util::check(is_ref_key_class(key_type), "Cannot write ref key with atom key type {}", key_type);
    auto key = entity::RefKey{stream_id, key_type};
    add_segment(key, std::move(segment));
    ARCTICDB_DEBUG(log::storage(), "Mock store adding ref key {}", key);
    return folly::makeFuture(key);
}

folly::Future<VariantKey> InMemoryStore::write_maybe_blocking(
        stream::PartialKey pk, SegmentInMemory&& segment, std::shared_ptr<folly::NativeSemaphore> semaphore
) {
    semaphore->wait();
    return write(pk.key_type, pk.version_id, pk.stream_id, pk.start_index, pk.end_index, std::move(segment))
            .thenTryInline([semaphore](folly::Try<VariantKey> keyTry) {
                semaphore->post();
                keyTry.throwUnlessValue();
                return keyTry.value();
            });
}

bool InMemoryStore::key_exists_sync(const entity::VariantKey& key) {
    StorageFailureSimulator::instance()->go(FailureType::READ);
    std::lock_guard lock{mutex_};
    return util::variant_match(
            key,
            [&](const RefKey& key) {
                auto it = seg_by_ref_key_.find(key);
                return it != seg_by_ref_key_.end();
            },
            [&](const AtomKey& key) {
                auto it = seg_by_atom_key_.find(key);
                return it != seg_by_atom_key_.end();
            }
    );
}

std::pair<VariantKey, SegmentInMemory> InMemoryStore::read_sync(const VariantKey& key, storage::ReadKeyOpts) {
    StorageFailureSimulator::instance()->go(FailureType::READ);
    std::lock_guard lock{mutex_};

    return util::variant_match(
            key,
            [&](const RefKey& ref_key) {
                auto it = seg_by_ref_key_.find(ref_key);
                if (it == seg_by_ref_key_.end())
                    throw storage::KeyNotFoundException(ref_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store returning ref key {}", ref_key);
                std::pair<VariantKey, arcticdb::SegmentInMemory> res = {it->first, it->second->clone()};
                return res;
            },
            [&](const AtomKey& atom_key) {
                auto it = seg_by_atom_key_.find(atom_key);
                if (it == seg_by_atom_key_.end())
                    throw storage::KeyNotFoundException(atom_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store returning atom key {}", atom_key);
                std::pair<VariantKey, arcticdb::SegmentInMemory> res = {it->first, it->second->clone()};
                return res;
            }
    );
}

storage::KeySegmentPair InMemoryStore::read_compressed_sync(const entity::VariantKey& key, storage::ReadKeyOpts) {
    StorageFailureSimulator::instance()->go(FailureType::READ);
    std::lock_guard lock{mutex_};
    auto segment_in_memory = util::variant_match(
            key,
            [&](const RefKey& ref_key) {
                auto it = seg_by_ref_key_.find(ref_key);
                if (it == seg_by_ref_key_.end())
                    throw storage::KeyNotFoundException(ref_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store returning compressed ref key {}", ref_key);
                return it->second->clone();
            },
            [&](const AtomKey& atom_key) {
                auto it = seg_by_atom_key_.find(atom_key);
                if (it == seg_by_atom_key_.end())
                    throw storage::KeyNotFoundException(atom_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store returning compressed atom key {}", atom_key);
                return it->second->clone();
            }
    );

    Segment segment = encode_dispatch(std::move(segment_in_memory), codec_, EncodingVersion::V1);
    (void)segment.calculate_size();
    return {VariantKey{key}, std::move(segment)};
}

folly::Future<std::pair<VariantKey, SegmentInMemory>> InMemoryStore::read(
        const VariantKey& key, storage::ReadKeyOpts opts
) {
    return folly::makeFutureWith([&]() { return read_sync(key, opts); });
}

void InMemoryStore::write_compressed_sync(storage::KeySegmentPair key_segment) {
    auto key = key_segment.variant_key();
    if (std::holds_alternative<RefKey>(key)) {
        auto ref_key = std::get<RefKey>(key);
        add_segment(ref_key, decode_segment(*key_segment.segment_ptr()));
    } else {
        const auto& atom_key = key_segment.atom_key();
        add_segment(atom_key, decode_segment(*key_segment.segment_ptr()));
    }
}

void InMemoryStore::update_compressed_sync(storage::KeySegmentPair key_segment, storage::UpdateOpts opts) {
    auto key = key_segment.variant_key();
    if (!opts.upsert_) {
        util::check_rte(key_exists(key).get(), "update called with upsert=false but key does not exist");
    }
    if (std::holds_alternative<RefKey>(key)) {
        auto ref_key = std::get<RefKey>(key);
        add_segment(ref_key, decode_segment(*key_segment.segment_ptr()));
    } else {
        const auto& atom_key = key_segment.atom_key();
        add_segment(atom_key, decode_segment(*key_segment.segment_ptr()));
    }
}

void InMemoryStore::remove_key_sync(const entity::VariantKey& key, storage::RemoveOpts opts) {
    StorageFailureSimulator::instance()->go(FailureType::DELETE);
    std::lock_guard lock{mutex_};
    size_t removed = util::variant_match(
            key,
            [&](const AtomKey& atom_key) { return seg_by_atom_key_.erase(atom_key); },
            [&](const RefKey& ref_key) { return seg_by_ref_key_.erase(ref_key); }
    );
    ARCTICDB_DEBUG(log::storage(), "Mock store removed {} {}", removed, key);
    if (removed == 0 && !opts.ignores_missing_key_) {
        throw storage::KeyNotFoundException(VariantKey(key));
    }
}

folly::Future<folly::Unit> InMemoryStore::remove_key(const VariantKey& key, storage::RemoveOpts opts) {
    remove_key_sync(key, opts);
    return folly::Unit{};
}

timestamp InMemoryStore::current_timestamp() { return PilotedClock::nanos_since_epoch(); }

void InMemoryStore::iterate_type(KeyType kt, const entity::IterateTypeVisitor& func, const std::string& prefix) {
    auto prefix_matcher = stream_id_prefix_matcher(prefix);
    auto failure_sim = StorageFailureSimulator::instance();

    std::lock_guard lock{mutex_};
    for (auto it = seg_by_atom_key_.cbegin(), next_it = it; it != seg_by_atom_key_.cend(); it = next_it) {
        ++next_it;
        const auto& key = it->first;
        if (key.type() == kt && prefix_matcher(key.id())) {
            ARCTICDB_DEBUG(log::version(), "Iterate type {}", key);
            failure_sim->go(FailureType::ITERATE);
            func(VariantKey{key});
        }
    }

    for (auto it = seg_by_ref_key_.cbegin(), next_it = it; it != seg_by_ref_key_.cend(); it = next_it) {
        ++next_it;
        const auto& key = it->first;
        if (key.type() == kt && prefix_matcher(key.id())) {
            failure_sim->go(FailureType::ITERATE);
            func(VariantKey{key});
        }
    }
}

bool InMemoryStore::scan_for_matching_key(KeyType kt, const IterateTypePredicate& predicate) {
    auto failure_sim = StorageFailureSimulator::instance();

    std::lock_guard lock{mutex_};
    for (const auto& it : seg_by_atom_key_) {
        const auto& key = it.first;
        if (key.type() == kt && predicate(key)) {
            ARCTICDB_DEBUG(log::version(), "Scan for matching key {}", key);
            failure_sim->go(FailureType::ITERATE);
            return true;
        }
    }

    for (const auto& it : seg_by_ref_key_) {
        const auto& key = it.first;
        if (key.type() == kt && predicate(key)) {
            ARCTICDB_DEBUG(log::version(), "Scan for matching key {}", key);
            failure_sim->go(FailureType::ITERATE);
            return true;
        }
    }

    return false;
}

folly::Future<pipelines::SliceAndKey> InMemoryStore::
        async_write(folly::Future<std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>>&& input_fut, const std::shared_ptr<DeDupMap>&) {
    return std::move(input_fut).thenValue(
            [this](std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>&& input) {
                auto [pk, seg, slice] = std::move(input);
                auto key = get_key(pk.key_type, 0, pk.stream_id, pk.start_index, pk.end_index);
                add_segment(key, std::move(seg));
                return pipelines::SliceAndKey{std::move(slice), std::move(key)};
            }
    );
}

folly::Future<pipelines::SliceAndKey> InMemoryStore::
        compress_and_schedule_async_write(std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>&& input, const std::shared_ptr<DeDupMap>&) {
    auto [pk, seg, slice] = std::move(input);
    auto key = get_key(pk.key_type, 0, pk.stream_id, pk.start_index, pk.end_index);
    add_segment(key, std::move(seg));
    return pipelines::SliceAndKey{std::move(slice), std::move(key)};
}

std::vector<folly::Future<bool>> InMemoryStore::batch_key_exists(const std::vector<entity::VariantKey>& keys) {
    auto failure_sim = StorageFailureSimulator::instance();
    failure_sim->go(FailureType::READ);
    std::vector<folly::Future<bool>> output;
    for (const auto& key : keys) {
        util::variant_match(
                key,
                [&output, &refs = seg_by_ref_key_](const RefKey& ref) {
                    output.emplace_back(folly::makeFuture<bool>(refs.find(ref) != refs.end()));
                },
                [&output, &atoms = seg_by_atom_key_](const AtomKey& atom) {
                    output.emplace_back(folly::makeFuture<bool>(atoms.find(atom) != atoms.end()));
                }
        );
    }
    return output;
}

folly::Future<folly::Unit> InMemoryStore::remove_keys(
        const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts
) {
    for (const auto& key : keys) {
        remove_key_sync(key, opts);
    }
    return folly::Unit{};
}

folly::Future<folly::Unit> InMemoryStore::remove_keys(
        std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts
) {
    for (const auto& key : keys) {
        remove_key_sync(key, opts);
    }
    return folly::Unit{};
}

void InMemoryStore::remove_keys_sync(const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts) {
    for (const auto& key : keys) {
        remove_key_sync(key, opts);
    }
}

void InMemoryStore::remove_keys_sync(std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts) {
    for (const auto& key : keys) {
        remove_key_sync(key, opts);
    }
}

size_t InMemoryStore::num_atom_keys_of_type(KeyType key_type) const {
    util::check(!is_ref_key_class(key_type), "Num atom keys of type for ref key doesn't make sense");
    return std::count_if(seg_by_atom_key_.cbegin(), seg_by_atom_key_.cend(), [=](auto& entry) {
        return entry.first.type() == key_type;
    });
}

folly::Future<std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>>> InMemoryStore::read_metadata(
        const entity::VariantKey& key, storage::ReadKeyOpts
) {
    auto failure_sim = StorageFailureSimulator::instance();
    failure_sim->go(FailureType::READ);
    return util::variant_match(
            key,
            [&](const AtomKey& atom_key) {
                auto it = seg_by_atom_key_.find(atom_key);
                // util::check_rte(it != seg_by_atom_key_.end(), "atom key {} not found in remove", atom_key);
                if (it == seg_by_atom_key_.end())
                    throw storage::KeyNotFoundException(atom_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for atom key {}", atom_key);
                return std::make_pair(
                        std::make_optional<VariantKey>(key),
                        std::make_optional<google::protobuf::Any>(*it->second->metadata())
                );
            },
            [&](const RefKey& ref_key) {
                auto it = seg_by_ref_key_.find(ref_key);
                // util::check_rte(it != seg_by_ref_key_.end(), "ref key {} not found in remove", ref_key);
                if (it == seg_by_ref_key_.end())
                    throw storage::KeyNotFoundException(ref_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for ref key {}", ref_key);
                return std::make_pair(
                        std::make_optional<VariantKey>(key),
                        std::make_optional<google::protobuf::Any>(*it->second->metadata())
                );
            }
    );
}

folly::Future<std::tuple<VariantKey, std::optional<google::protobuf::Any>, StreamDescriptor>> InMemoryStore::
        read_metadata_and_descriptor(const entity::VariantKey& key, storage::ReadKeyOpts) {
    auto failure_sim = StorageFailureSimulator::instance();
    failure_sim->go(FailureType::READ);
    auto components = util::variant_match(
            key,
            [&](const AtomKey& atom_key) {
                auto it = seg_by_atom_key_.find(atom_key);
                // util::check_rte(it != seg_by_atom_key_.end(), "atom key {} not found in remove", atom_key);
                if (it == seg_by_atom_key_.end())
                    throw storage::KeyNotFoundException(atom_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for atom key {}", atom_key);
                return std::make_tuple(
                        key,
                        std::make_optional<google::protobuf::Any>(*it->second->metadata()),
                        it->second->descriptor()
                );
            },
            [&](const RefKey& ref_key) {
                auto it = seg_by_ref_key_.find(ref_key);
                // util::check_rte(it != seg_by_ref_key_.end(), "ref key {} not found in remove", ref_key);
                if (it == seg_by_ref_key_.end())
                    throw storage::KeyNotFoundException(ref_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for ref key {}", ref_key);
                return std::make_tuple(
                        key,
                        std::make_optional<google::protobuf::Any>(*it->second->metadata()),
                        it->second->descriptor()
                );
            }
    );
    return folly::makeFuture(std::move(components));
}

std::pair<VariantKey, arcticdb::TimeseriesDescriptor> InMemoryStore::
        read_timeseries_descriptor_sync(const entity::VariantKey& key, storage::ReadKeyOpts /*opts*/) {
    auto failure_sim = StorageFailureSimulator::instance();
    failure_sim->go(FailureType::READ);
    return util::variant_match(
            key,
            [&](const AtomKey& atom_key) {
                auto it = seg_by_atom_key_.find(atom_key);
                if (it == seg_by_atom_key_.end())
                    throw storage::KeyNotFoundException(atom_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for atom key {}", atom_key);
                return std::make_pair(key, it->second->index_descriptor());
            },
            [&](const RefKey& ref_key) {
                auto it = seg_by_ref_key_.find(ref_key);
                if (it == seg_by_ref_key_.end())
                    throw storage::KeyNotFoundException(ref_key);
                ARCTICDB_DEBUG(log::storage(), "Mock store removing data for ref key {}", ref_key);
                return std::make_pair(key, it->second->index_descriptor());
            }
    );
}

folly::Future<std::pair<VariantKey, arcticdb::TimeseriesDescriptor>> InMemoryStore::read_timeseries_descriptor(
        const entity::VariantKey& key, storage::ReadKeyOpts opts
) {
    return folly::makeFuture(read_timeseries_descriptor_sync(key, opts));
}

void InMemoryStore::add_segment(const AtomKey& key, SegmentInMemory&& seg) {
    StorageFailureSimulator::instance()->go(FailureType::WRITE);
    std::lock_guard lock{mutex_};
    ARCTICDB_DEBUG(log::storage(), "Adding segment with key {}", key);
    seg_by_atom_key_[key] = std::make_unique<SegmentInMemory>(std::move(seg));
}

void InMemoryStore::add_segment(const RefKey& key, SegmentInMemory&& seg, bool if_none_match) {
    StorageFailureSimulator::instance()->go(FailureType::WRITE);
    std::lock_guard lock{mutex_};
    ARCTICDB_DEBUG(log::storage(), "Adding segment with key {}", key);
    if (if_none_match) {
        if (seg_by_ref_key_.find(key) != seg_by_ref_key_.end()) {
            storage::raise<ErrorCode::E_ATOMIC_OPERATION_FAILED>("Precondition failed. Object is already present.");
        }
    }
    seg_by_ref_key_[key] = std::make_unique<SegmentInMemory>(std::move(seg));
}

} // namespace arcticdb
