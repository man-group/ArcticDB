/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/protobufs/encoding.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/storage/open_mode.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/storage/storage.hpp>

#include <folly/futures/Future.h>

#include <vector>

namespace arcticdb {
/*
 * In-memory implementation of Store for testing purposes.
 *
 * InMemoryStore only implements a fraction of all the methods from Store.
 *
 */
class InMemoryStore : public Store {

  public:
    InMemoryStore() = default;

    folly::Future<folly::Unit> batch_write_compressed(std::vector<storage::KeySegmentPair>) override {
        util::raise_rte("Not implemented");
    }

    bool supports_prefix_matching() const override { return false; }

    bool supports_atomic_writes() const override { return true; }

    bool fast_delete() override { return false; }

    storage::OpenMode open_mode() const override {
        // Test store always has full permissions
        return storage::OpenMode::DELETE;
    }

    stream::SegmentReader make_uncompressed_reader(std::shared_ptr<std::unordered_set<std::string>>) override {
        throw std::runtime_error("Not implemented for tests");
    }

    stream::SegmentReader make_compressed_reader() override { throw std::runtime_error("Not implemented for tests"); }

    std::vector<folly::Future<VariantKey>>
    batch_read_compressed(std::vector<std::pair<entity::VariantKey, ReadContinuation>>&&, const BatchReadArgs&)
            override {
        throw std::runtime_error("Not implemented for tests");
    }

    AtomKey get_key(
            entity::KeyType key_type, VersionId gen_id, const StreamId& stream_id, const IndexValue& start_index,
            const IndexValue& end_index, std::optional<timestamp> creation_ts = std::nullopt
    ) const;

    folly::Future<VariantKey> write(
            KeyType key_type, VersionId gen_id, const StreamId& stream_id, IndexValue start_index, IndexValue end_index,
            SegmentInMemory&& segment
    ) override;

    folly::Future<entity::VariantKey> write(
            entity::KeyType key_type, VersionId gen_id, const StreamId& stream_id, timestamp creation_ts,
            IndexValue start_index, IndexValue end_index, SegmentInMemory&& segment
    ) override;

    folly::Future<VariantKey> update(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts)
            override;

    VariantKey update_sync(const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts) override;

    folly::Future<VariantKey> write(stream::PartialKey pk, SegmentInMemory&& segment) override;

    entity::VariantKey write_sync(
            entity::KeyType key_type, VersionId version_id, const StreamId& stream_id, IndexValue start_index,
            IndexValue end_index, SegmentInMemory&& segment
    ) override;

    entity::VariantKey write_sync(stream::PartialKey pk, SegmentInMemory&& segment) override;

    entity::VariantKey write_sync(KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment) override;

    entity::VariantKey write_if_none_sync(KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment)
            override;

    const std::set<char>& unsupported_symbol_chars() const override { return storage::GLOBALLY_UNSUPPORTED_CHARS; }

    const std::set<char>& unsupported_library_chars() const override { return storage::GLOBALLY_UNSUPPORTED_CHARS; }

    std::optional<char> verify_library_suffix(std::string_view) const override { return std::nullopt; }

    folly::Future<entity::VariantKey> write(
            entity::KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment
    ) override;

    folly::Future<VariantKey> write_maybe_blocking(
            stream::PartialKey pk, SegmentInMemory&& segment, std::shared_ptr<folly::NativeSemaphore> semaphore
    ) override;

    folly::Future<VariantKey>
    copy(arcticdb::entity::KeyType, const StreamId&, arcticdb::entity::VersionId, const VariantKey&) override {
        util::raise_rte("Not implemented");
    }

    VariantKey copy_sync(arcticdb::entity::KeyType, const StreamId&, arcticdb::entity::VersionId, const VariantKey&)
            override {
        util::raise_rte("Not implemented");
    }

    bool key_exists_sync(const entity::VariantKey& key) override;

    folly::Future<bool> key_exists(const entity::VariantKey& key) override {
        return folly::makeFuture(key_exists_sync(key));
    }

    std::pair<VariantKey, SegmentInMemory> read_sync(const VariantKey& key, storage::ReadKeyOpts) override;

    folly::Future<storage::KeySegmentPair> read_compressed(const entity::VariantKey& key, storage::ReadKeyOpts opts)
            override {
        return folly::makeFutureWith([&]() { return read_compressed_sync(key, opts); });
    }

    storage::KeySegmentPair read_compressed_sync(const entity::VariantKey& key, storage::ReadKeyOpts) override;

    folly::Future<std::pair<VariantKey, SegmentInMemory>> read(const VariantKey& key, storage::ReadKeyOpts opts)
            override {
        return folly::makeFutureWith([&]() { return read_sync(key, opts); });
    }

    folly::Future<folly::Unit> write_compressed(storage::KeySegmentPair key_segment) override {
        return folly::makeFutureWith([&]() { return write_compressed_sync(key_segment); });
    }

    void write_compressed_sync(storage::KeySegmentPair key_segment) override;

    void update_compressed_sync(storage::KeySegmentPair key_segment, storage::UpdateOpts opts) override;

    void remove_key_sync(const entity::VariantKey& key, storage::RemoveOpts opts) override;

    folly::Future<folly::Unit> remove_key(const VariantKey& key, storage::RemoveOpts opts) override;

    timestamp current_timestamp() override;

    void iterate_type(KeyType kt, const entity::IterateTypeVisitor& func, const std::string& prefix = "") override;

    [[nodiscard]] folly::Future<std::shared_ptr<storage::ObjectSizes>>
    get_object_sizes(KeyType, const std::optional<StreamId>&) override {
        util::raise_rte("get_object_sizes not implemented for InMemoryStore");
    }

    [[nodiscard]] folly::Future<folly::Unit> visit_object_sizes(
            KeyType, const std::optional<StreamId>&, storage::ObjectSizesVisitor
    ) override {
        util::raise_rte("visit_object_sizes not implemented for InMemoryStore");
    }

    bool scan_for_matching_key(KeyType kt, const IterateTypePredicate& predicate) override;

    folly::Future<pipelines::SliceAndKey>
    async_write(folly::Future<std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>>&& input_fut, const std::shared_ptr<DeDupMap>&)
            override;

    folly::Future<pipelines::SliceAndKey>
    compress_and_schedule_async_write(std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>&& input, const std::shared_ptr<DeDupMap>&)
            override;

    std::vector<folly::Future<bool>> batch_key_exists(const std::vector<entity::VariantKey>& keys) override;

    folly::Future<folly::Unit> remove_keys(const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts)
            override;

    folly::Future<folly::Unit> remove_keys(std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts) override;

    void remove_keys_sync(const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts) override;

    void remove_keys_sync(std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts) override;

    size_t num_atom_keys() const { return seg_by_atom_key_.size(); }

    size_t num_ref_keys() const { return seg_by_ref_key_.size(); }

    size_t num_atom_keys_of_type(KeyType key_type) const;

    void move_storage(KeyType, timestamp, size_t) override {
        // Nothing
    }

    HashedValue content_hash_ = 0x42;

    folly::Future<std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>>> read_metadata(
            const entity::VariantKey& key, storage::ReadKeyOpts
    ) override;

    folly::Future<std::tuple<VariantKey, std::optional<google::protobuf::Any>, StreamDescriptor>>
    read_metadata_and_descriptor(const entity::VariantKey& key, storage::ReadKeyOpts) override;

    std::pair<VariantKey, arcticdb::TimeseriesDescriptor>
    read_timeseries_descriptor_sync(const entity::VariantKey& key, storage::ReadKeyOpts /*opts*/) override;

    folly::Future<std::pair<VariantKey, arcticdb::TimeseriesDescriptor>> read_timeseries_descriptor(
            const entity::VariantKey& key, storage::ReadKeyOpts opts
    ) override;

    void set_failure_sim(const arcticdb::proto::storage::VersionStoreConfig::StorageFailureSimulator&) override {}

    std::string name() const override { return "InMemoryStore"; }

    void add_segment(const AtomKey& key, SegmentInMemory&& seg);

    void add_segment(const RefKey& key, SegmentInMemory&& seg, bool if_none_match = false);

  protected:
    std::recursive_mutex mutex_; // Allow iterate_type() to be re-entrant
    std::unordered_map<AtomKey, std::unique_ptr<SegmentInMemory>> seg_by_atom_key_;
    std::unordered_map<RefKey, std::unique_ptr<SegmentInMemory>> seg_by_ref_key_;
    arcticdb::proto::encoding::VariantCodec codec_;
};

} // namespace arcticdb
