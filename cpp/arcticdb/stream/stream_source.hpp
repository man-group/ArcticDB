/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/storage/object_sizes.hpp>
#include <arcticdb/storage/storage_options.hpp>

#include <unordered_set>

namespace arcticdb {
struct BatchReadArgs;
struct TimeseriesDescriptor;
class SegmentInMemory;
} // namespace arcticdb

namespace arcticdb::entity {
enum class KeyType : int;
struct StreamDescriptor;
} // namespace arcticdb::entity

namespace arcticdb::pipelines {
struct RangesAndKey;
struct SegmentAndSlice;
} // namespace arcticdb::pipelines

namespace arcticdb::storage {
class KeySegmentPair;
}

namespace folly {
struct Unit;
}
namespace google::protobuf {
class Any;
} // namespace google::protobuf

namespace folly {
class NativeSemaphore;
struct Unit;
template<class T>
class Future;
} // namespace folly

namespace arcticdb::stream {

using entity::IterateTypePredicate;
using entity::KeyType;
using entity::VariantKey;

using SegmentReader = std::function<folly::Future<pipelines::SegmentAndSlice>(pipelines::RangesAndKey&&)>;

struct StreamSource {

    virtual ~StreamSource() = default;

    virtual folly::Future<std::pair<entity::VariantKey, SegmentInMemory>> read(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual std::pair<entity::VariantKey, SegmentInMemory> read_sync(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual folly::Future<storage::KeySegmentPair> read_compressed(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual storage::KeySegmentPair read_compressed_sync(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual void iterate_type(
            KeyType type, const entity::IterateTypeVisitor& func, const std::string& prefix = std::string{}
    ) = 0;

    [[nodiscard]] virtual folly::Future<std::shared_ptr<storage::ObjectSizes>> get_object_sizes(
            KeyType type, const std::optional<StreamId>& stream_id
    ) = 0;

    [[nodiscard]] virtual folly::Future<folly::Unit> visit_object_sizes(
            KeyType type, const std::optional<StreamId>& stream_id_opt, storage::ObjectSizesVisitor visitor
    ) = 0;

    virtual bool scan_for_matching_key(KeyType key_type, const IterateTypePredicate& predicate) = 0;

    [[nodiscard]] virtual folly::Future<bool> key_exists(const entity::VariantKey& key) = 0;
    [[nodiscard]] virtual bool key_exists_sync(const entity::VariantKey& key) = 0;
    [[nodiscard]] virtual bool supports_prefix_matching() const = 0;
    [[nodiscard]] virtual bool fast_delete() = 0;

    using ReadContinuation = std::function<VariantKey(storage::KeySegmentPair&&)>;
    using KeySizeCalculators = std::vector<std::pair<VariantKey, ReadContinuation>>;

    virtual std::vector<folly::Future<VariantKey>> batch_read_compressed(
            std::vector<std::pair<entity::VariantKey, ReadContinuation>>&& ks, const BatchReadArgs& args
    ) = 0;

    [[nodiscard]] virtual std::vector<folly::Future<bool>> batch_key_exists(const std::vector<entity::VariantKey>& keys
    ) = 0;

    virtual SegmentReader make_uncompressed_reader(std::shared_ptr<std::unordered_set<std::string>> columns_to_decode
    ) = 0;

    virtual SegmentReader make_compressed_reader() = 0;

    virtual folly::Future<std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>>> read_metadata(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual folly::Future<std::tuple<VariantKey, std::optional<google::protobuf::Any>, entity::StreamDescriptor>>
    read_metadata_and_descriptor(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) = 0;

    virtual folly::Future<std::pair<VariantKey, TimeseriesDescriptor>> read_timeseries_descriptor(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual std::pair<VariantKey, TimeseriesDescriptor> read_timeseries_descriptor_sync(
            const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}
    ) = 0;

    virtual void read_ignoring_key_not_found(KeySizeCalculators&& calculators);
};

} // namespace arcticdb::stream
