/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/async/async_store.hpp>
#include <arcticdb/storage/library.hpp>
#include <arcticdb/storage/s3/s3_storage.hpp>
#include <arcticdb/storage/storages.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/index_aggregator.hpp>
#include <arcticdb/version/snapshot.hpp>

#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Promise.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <string>
#include <thread>
#include <unordered_map>

namespace arcticdb {

namespace {

AtomKey make_test_atom_key(std::string sym, VersionId version, KeyType type, timestamp ts) {
    return atom_key_builder().version_id(version).creation_ts(ts).build(std::move(sym), type);
}

SegmentInMemory make_snapshot_segment(const std::string& name, const std::vector<AtomKey>& keys) {
    SegmentInMemory out;
    stream::IndexAggregator<stream::RowCountIndex> agg(name, [&out](SegmentInMemory&& seg) { out = std::move(seg); });
    for (const auto& k : keys) {
        agg.add_key(k);
    }
    agg.finalize();
    return out;
}

void write_ref_snapshot(
        const std::shared_ptr<Store>& store, const std::string& name, const std::vector<AtomKey>& keys
) {
    store->write(KeyType::SNAPSHOT_REF, SnapshotId{name}, make_snapshot_segment(name, keys)).get();
}

void write_legacy_snapshot(
        const std::shared_ptr<Store>& store, const std::string& name, const std::vector<AtomKey>& keys,
        timestamp creation_ts = 100
) {
    auto seg = make_snapshot_segment(name, keys);
    store->write(KeyType::SNAPSHOT, 0, SnapshotId{name}, creation_ts, int64_t{0}, int64_t{0}, std::move(seg)).get();
}

void seed_mixed_snapshots(const std::shared_ptr<Store>& store) {
    const AtomKey idx = make_test_atom_key("sym_a", 0, KeyType::TABLE_INDEX, 100);
    const AtomKey idx2 = make_test_atom_key("sym_b", 1, KeyType::TABLE_INDEX, 200);
    // snap_both has both SNAPSHOT_REF (2 keys) and legacy SNAPSHOT (1 key): ref key and its metadata must win.
    write_ref_snapshot(store, "snap_both", {idx, idx2});
    write_legacy_snapshot(store, "snap_both", {idx});
    write_legacy_snapshot(store, "snap_legacy", {idx});
    write_ref_snapshot(store, "snap_ref", {idx});
}

void expect_mixed_snapshot_keys(const std::vector<VariantKey>& keys) {
    ASSERT_EQ(keys.size(), 3u);
    std::unordered_map<std::string, KeyType> by_name;
    for (const auto& k : keys) {
        by_name.emplace(std::get<StringId>(variant_key_id(k)), variant_key_type(k));
    }
    ASSERT_EQ(by_name.size(), 3u);
    EXPECT_EQ(by_name.at("snap_both"), KeyType::SNAPSHOT_REF);
    EXPECT_EQ(by_name.at("snap_legacy"), KeyType::SNAPSHOT);
    EXPECT_EQ(by_name.at("snap_ref"), KeyType::SNAPSHOT_REF);
}

std::vector<VariantKey> collect_iterated_snapshots(const std::shared_ptr<Store>& store) {
    std::vector<VariantKey> keys;
    iterate_snapshots(store, [&keys](VariantKey& vk) { keys.push_back(vk); });
    return keys;
}

std::vector<VariantKey> list_keys_without_metadata(const std::shared_ptr<Store>& store) {
    const auto entries = list_snapshot_keys_with_metadata(store).get();
    std::vector<VariantKey> keys;
    keys.reserve(entries.size());
    for (const auto& entry : entries) {
        EXPECT_FALSE(entry.metadata.has_value());
        keys.push_back(entry.key);
    }
    return keys;
}

std::shared_ptr<Store> make_mock_s3_async_store(const std::string& lib_name) {
    proto::s3_storage::Config config;
    config.set_use_mock_storage_for_testing(true);
    storage::LibraryPath lp{lib_name};
    auto s3 = std::make_shared<storage::s3::S3Storage>(lp, storage::OpenMode::DELETE, storage::s3::S3Settings(config));
    auto storages =
            std::make_shared<storage::Storages>(storage::Storages::StorageVector{s3}, storage::OpenMode::DELETE);
    auto library = std::make_shared<storage::Library>(lp, std::move(storages));
    return std::make_shared<async::AsyncStore<>>(
            std::move(library), proto::encoding::VariantCodec{}, EncodingVersion::V2
    );
}

class FakeSnapshotStore : public InMemoryStore {
  public:
    std::function<bool(KeyType, const entity::IterateTypeVisitor&)> on_iterate;
    std::function<folly::Future<folly::Unit>(KeyType, const storage::ObjectMetadataVisitor&)> on_visit_metadata;

    [[nodiscard]] bool supports_object_metadata_listing() const override {
        return static_cast<bool>(on_visit_metadata);
    }

    void iterate_type(KeyType type, const entity::IterateTypeVisitor& func, const std::string& prefix) override {
        if (on_iterate && on_iterate(type, func)) {
            return;
        }
        InMemoryStore::iterate_type(type, func, prefix);
    }

    [[nodiscard]] folly::Future<folly::Unit> visit_object_metadata(
            KeyType type, const storage::ObjectMetadataVisitor& visitor, const std::string& prefix
    ) override {
        return on_visit_metadata ? on_visit_metadata(type, visitor)
                                 : InMemoryStore::visit_object_metadata(type, visitor, prefix);
    }
};

} // namespace

TEST(TestSnapshotPrimitives, ExtractSnapshotIndexKeysFiltersNonIndexTypes) {
    const AtomKey idx1 = make_test_atom_key("sym_a", 0, KeyType::TABLE_INDEX, 100);
    const AtomKey idx2 = make_test_atom_key("sym_b", 2, KeyType::MULTI_KEY, 200);
    const AtomKey data_key = make_test_atom_key("sym_c", 0, KeyType::TABLE_DATA, 300);

    const auto extracted = extract_snapshot_index_keys(make_snapshot_segment("snap_extract", {idx1, idx2, data_key}));
    EXPECT_EQ(extracted.size(), 2u);
    EXPECT_TRUE(extracted.contains(idx1));
    EXPECT_TRUE(extracted.contains(idx2));
    EXPECT_FALSE(extracted.contains(data_key));
    EXPECT_TRUE(extract_snapshot_index_keys(make_snapshot_segment("snap_empty", {})).empty());
}

TEST(TestSnapshotPrimitives, FindLegacySnapshotKeysMatchesExactNameOnly) {
    const AtomKey idx = make_test_atom_key("sym_a", 0, KeyType::TABLE_INDEX, 100);
    auto check_exact_match = [&](const std::shared_ptr<Store>& store) {
        write_legacy_snapshot(store, "snap", {idx}, 100);
        write_legacy_snapshot(store, "snap", {idx}, 200);
        write_legacy_snapshot(store, "snap_2", {idx}, 100);

        const auto found = find_legacy_snapshot_keys(store, SnapshotId{"snap"});
        ASSERT_EQ(found.size(), 2u);
        EXPECT_NE(found[0], found[1]);
        for (const auto& k : found) {
            EXPECT_EQ(variant_key_type(k), KeyType::SNAPSHOT);
            EXPECT_EQ(variant_key_id(k), SnapshotId{"snap"});
        }
        EXPECT_EQ(get_snapshot_key(store, SnapshotId{"snap"}), std::optional<VariantKey>{found.back()});
        EXPECT_EQ(get_snapshot_key(store, SnapshotId{"missing_snap"}), std::nullopt);
    };

    auto store = std::make_shared<InMemoryStore>();
    write_ref_snapshot(store, "snap_with_ref", {idx});
    write_legacy_snapshot(store, "snap_with_ref", {idx}, 100);
    check_exact_match(store);

    // find_legacy_snapshot_keys() ignores same-named SNAPSHOT_REF, while get_snapshot_key() prefers it.
    const auto with_ref_legacy = find_legacy_snapshot_keys(store, SnapshotId{"snap_with_ref"});
    ASSERT_EQ(with_ref_legacy.size(), 1u);
    EXPECT_EQ(variant_key_type(with_ref_legacy[0]), KeyType::SNAPSHOT);
    const auto with_ref_key = get_snapshot_key(store, SnapshotId{"snap_with_ref"});
    ASSERT_TRUE(with_ref_key.has_value());
    EXPECT_EQ(variant_key_type(*with_ref_key), KeyType::SNAPSHOT_REF);

    // Prefix-matching S3 AsyncStore where "snap" is a prefix of "snap_2".
    check_exact_match(make_mock_s3_async_store("snap_legacy_prefix_lib"));
}

TEST(TestSnapshotPrimitives, ListSnapshotKeysWithMetadataDeduplicatesRefOverLegacy) {
    auto store = std::make_shared<InMemoryStore>();
    seed_mixed_snapshots(store);
    expect_mixed_snapshot_keys(list_keys_without_metadata(store));
    expect_mixed_snapshot_keys(collect_iterated_snapshots(store));

    const AtomKey idx = make_test_atom_key("sym_a", 0, KeyType::TABLE_INDEX, 100);
    auto expect_single = [](const std::shared_ptr<Store>& s, KeyType type, const std::string& name) {
        const auto keys = list_keys_without_metadata(s);
        ASSERT_EQ(keys.size(), 1u);
        EXPECT_EQ(variant_key_type(keys[0]), type);
        EXPECT_EQ(variant_key_id(keys[0]), SnapshotId{name});
        EXPECT_EQ(collect_iterated_snapshots(s), keys);
    };

    // Ref-only, empty, and legacy-only stores exercise the fast paths in merge_snapshot_entries().
    auto ref_only = std::make_shared<InMemoryStore>();
    write_ref_snapshot(ref_only, "snap_only_ref", {idx});
    expect_single(ref_only, KeyType::SNAPSHOT_REF, "snap_only_ref");

    auto legacy_only = std::make_shared<InMemoryStore>();
    EXPECT_TRUE(list_snapshot_keys_with_metadata(legacy_only).get().empty());
    EXPECT_TRUE(collect_iterated_snapshots(legacy_only).empty());
    write_legacy_snapshot(legacy_only, "snap_only_legacy", {idx});
    expect_single(legacy_only, KeyType::SNAPSHOT, "snap_only_legacy");

    // Duplicate legacy atoms sharing a name are all kept without a ref and all suppressed with a ref.
    auto multi = std::make_shared<InMemoryStore>();
    write_legacy_snapshot(multi, "dup_legacy", {idx}, 100);
    write_legacy_snapshot(multi, "dup_legacy", {idx}, 200);
    write_legacy_snapshot(multi, "dup_shadowed", {idx}, 100);
    write_legacy_snapshot(multi, "dup_shadowed", {idx}, 200);
    write_ref_snapshot(multi, "dup_shadowed", {idx});
    auto expect_multi = [](const std::vector<VariantKey>& keys) {
        ASSERT_EQ(keys.size(), 3u);
        size_t legacy_n = 0;
        size_t ref_n = 0;
        for (const auto& k : keys) {
            const bool is_legacy = variant_key_id(k) == SnapshotId{"dup_legacy"};
            EXPECT_EQ(variant_key_id(k), SnapshotId{is_legacy ? "dup_legacy" : "dup_shadowed"});
            EXPECT_EQ(variant_key_type(k), is_legacy ? KeyType::SNAPSHOT : KeyType::SNAPSHOT_REF);
            ++(is_legacy ? legacy_n : ref_n);
        }
        EXPECT_EQ(legacy_n, 2u);
        EXPECT_EQ(ref_n, 1u);
    };
    expect_multi(list_keys_without_metadata(multi));
    expect_multi(collect_iterated_snapshots(multi));
}

TEST(TestSnapshotPrimitives, ListSnapshotKeysWithMetadataUsesVisitObjectMetadataNatively) {
    auto store = make_mock_s3_async_store("snap_meta_listing_lib");
    ASSERT_TRUE(store->supports_object_metadata_listing());
    EXPECT_TRUE(list_snapshot_keys_with_metadata(store).get().empty());

    seed_mixed_snapshots(store);
    const size_t ref_both_size =
            store->read_compressed_sync(VariantKey{RefKey{SnapshotId{"snap_both"}, KeyType::SNAPSHOT_REF}})
                    .segment()
                    .size();
    const auto legacy_both = find_legacy_snapshot_keys(store, SnapshotId{"snap_both"});
    ASSERT_EQ(legacy_both.size(), 1u);
    ASSERT_NE(ref_both_size, store->read_compressed_sync(legacy_both[0]).segment().size());

    const auto entries = list_snapshot_keys_with_metadata(store).get();
    std::vector<VariantKey> listed_keys;
    listed_keys.reserve(entries.size());
    for (const auto& entry : entries) {
        ASSERT_TRUE(entry.metadata.has_value());
        EXPECT_FALSE(entry.metadata->etag.empty());
        EXPECT_GT(entry.metadata->size, 0u);
        EXPECT_GT(entry.metadata->last_modified_ms, 0);
        if (variant_key_id(entry.key) == SnapshotId{"snap_both"}) {
            EXPECT_EQ(entry.metadata->size, ref_both_size);
        }
        listed_keys.push_back(entry.key);
    }
    expect_mixed_snapshot_keys(listed_keys);
}

TEST(TestSnapshotPrimitives, ListSnapshotKeysWaitsForSiblingLegBeforeRethrowing) {
    std::atomic<bool> sibling_finished{false};
    auto fallback = std::make_shared<FakeSnapshotStore>();
    fallback->on_iterate = [&](KeyType type, const entity::IterateTypeVisitor&) {
        if (type == KeyType::SNAPSHOT_REF) {
            throw StorageException("Injected SNAPSHOT_REF listing failure");
        }
        if (type == KeyType::SNAPSHOT) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            sibling_finished.store(true, std::memory_order_release);
            return true;
        }
        return false;
    };
    EXPECT_THROW((void)list_snapshot_keys_with_metadata(fallback).get(), StorageException);
    EXPECT_TRUE(sibling_finished.load(std::memory_order_acquire));

    for (KeyType fail_type : {KeyType::SNAPSHOT_REF, KeyType::SNAPSHOT}) {
        folly::Promise<folly::Unit> ref_promise;
        folly::Promise<folly::Unit> atom_promise;
        auto store = std::make_shared<FakeSnapshotStore>();
        store->on_visit_metadata = [&](KeyType type, const storage::ObjectMetadataVisitor&) {
            return type == KeyType::SNAPSHOT_REF ? ref_promise.getFuture() : atom_promise.getFuture();
        };
        auto fut = list_snapshot_keys_with_metadata(store).via(&folly::InlineExecutor::instance());
        auto& failing = fail_type == KeyType::SNAPSHOT_REF ? ref_promise : atom_promise;
        auto& sibling = fail_type == KeyType::SNAPSHOT_REF ? atom_promise : ref_promise;
        failing.setException(StorageException("Injected metadata listing failure"));
        EXPECT_FALSE(fut.isReady());
        sibling.setValue(folly::Unit{});
        EXPECT_TRUE(fut.isReady());
        EXPECT_THROW((void)std::move(fut).get(), StorageException);
    }

    for (KeyType throw_type : {KeyType::SNAPSHOT, KeyType::SNAPSHOT_REF}) {
        folly::Promise<folly::Unit> sibling_promise;
        auto store = std::make_shared<FakeSnapshotStore>();
        store->on_visit_metadata = [&](KeyType type, const storage::ObjectMetadataVisitor&) {
            if (type == throw_type) {
                throw StorageException("Injected sync visit_object_metadata failure");
            }
            return sibling_promise.getFuture();
        };
        auto fut = list_snapshot_keys_with_metadata(store).via(&folly::InlineExecutor::instance());
        EXPECT_FALSE(fut.isReady());
        sibling_promise.setValue(folly::Unit{});
        EXPECT_TRUE(fut.isReady());
        EXPECT_THROW((void)std::move(fut).get(), StorageException);
    }
}

TEST(TestSnapshotPrimitives, ListSnapshotKeysRejectsMalformedKeys) {
    const std::vector<std::pair<KeyType, VariantKey>> bad_cases{
            {KeyType::SNAPSHOT_REF, VariantKey{make_test_atom_key("bad_ref", 0, KeyType::SNAPSHOT, 100)}},
            {KeyType::SNAPSHOT, VariantKey{RefKey{SnapshotId{"bad_atom"}, KeyType::SNAPSHOT_REF}}},
            {KeyType::SNAPSHOT_REF, VariantKey{RefKey{SnapshotId{"bad_ref_type"}, KeyType::SNAPSHOT_TOMBSTONE}}},
            {KeyType::SNAPSHOT, VariantKey{make_test_atom_key("bad_atom_type", 0, KeyType::TABLE_INDEX, 100)}},
    };

    for (const auto& [bad_type, bad_key] : bad_cases) {
        auto bad_store = std::make_shared<FakeSnapshotStore>();
        bad_store->on_iterate = [bad_type, &bad_key](KeyType type, const entity::IterateTypeVisitor& func) {
            if (type != bad_type) {
                return false;
            }
            func(VariantKey{bad_key});
            return true;
        };
        EXPECT_THROW((void)list_snapshot_keys_with_metadata(bad_store).get(), ArcticException);
        EXPECT_THROW(iterate_snapshots(bad_store, [](VariantKey&) {}), ArcticException);
        if (bad_type == KeyType::SNAPSHOT) {
            EXPECT_THROW((void)find_legacy_snapshot_keys(bad_store, variant_key_id(bad_key)), ArcticException);
        }

        auto bad_meta_store = std::make_shared<FakeSnapshotStore>();
        bad_meta_store->on_visit_metadata = [bad_type,
                                             &bad_key](KeyType type, const storage::ObjectMetadataVisitor& visitor) {
            return folly::makeFutureWith([&] {
                if (type == bad_type) {
                    visitor(bad_key, storage::ObjectMetadata{"\"etag\"", 10u, 1000});
                }
            });
        };
        EXPECT_THROW((void)list_snapshot_keys_with_metadata(bad_meta_store).get(), ArcticException);
    }
}

} // namespace arcticdb
