/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/entity/protobufs/s3_storage.hpp>
#include <arcticdb/entity/protobufs/gcp_storage.hpp>
#include <arcticdb/storage/async_storage.hpp>
#include <arcticdb/storage/common.hpp>
#include <arcticdb/storage/single_file_storage.hpp>
#include <arcticdb/storage/storages.hpp>
#include <arcticdb/storage/storage_factory.hpp>

#include <algorithm>

namespace arcticdb::storage {

folly::Future<folly::Unit> Storages::async_read(
        Storage& storage, VariantKey&& variant_key, const ReadVisitor& visitor, ReadKeyOpts opts
) {
    if (storage.has_async_api()) {
        return storage.async_api()->async_read(std::move(variant_key), visitor, opts);
    } else {
        storage.read(std::move(variant_key), visitor, opts);
        return folly::makeFuture();
    }
}

folly::Future<KeySegmentPair> Storages::async_read(Storage& storage, VariantKey&& variant_key, ReadKeyOpts opts) {
    if (storage.has_async_api()) {
        return storage.async_api()->async_read(std::move(variant_key), opts);
    } else {
        auto key_seg = storage.read(std::move(variant_key), opts);
        return folly::makeFuture(std::move(key_seg));
    }
}

[[nodiscard]] std::optional<std::shared_ptr<SingleFileStorage>> Storages::get_single_file_storage() const {
    if (dynamic_cast<SingleFileStorage*>(storages_[0].get()) != nullptr) {
        return std::dynamic_pointer_cast<SingleFileStorage>(storages_[0]);
    } else {
        return std::nullopt;
    }
}

bool Storages::scan_for_matching_key(KeyType key_type, const IterateTypePredicate& predicate, bool primary_only) {
    if (primary_only) {
        return primary().scan_for_matching_key(key_type, predicate);
    }

    return std::ranges::any_of(storages_, [key_type, &predicate](const auto& storage) {
        return storage->scan_for_matching_key(key_type, predicate);
    });
}

void Storages::move_storage(KeyType key_type, timestamp horizon, size_t storage_index) {
    util::check(
            storage_index + 1 < storages_.size(),
            "Cannot move from storage {} to storage {} as only {} storages defined"
    );
    auto& source = *storages_[storage_index];
    auto& target = *storages_[storage_index + 1];

    const IterateTypeVisitor& visitor = [&source, &target, horizon](VariantKey&& vk) {
        auto key = std::forward<VariantKey>(vk);
        if (to_atom(key).creation_ts() < horizon) {
            try {
                auto key_seg = source.read(VariantKey{key}, ReadKeyOpts{});
                target.write(std::move(key_seg));
                source.remove(std::move(key), RemoveOpts{});
            } catch (const std::exception& ex) {
                log::storage().warn("Failed to move key to next storage: {}", ex.what());
            }
        } else {
            ARCTICDB_DEBUG(log::storage(), "Not moving key {} as it is too recent", key);
        }
    };

    source.iterate_type(key_type, visitor);
}

std::shared_ptr<Storages> create_storages(
        const LibraryPath& library_path, OpenMode mode,
        decltype(std::declval<arcticc::pb2::storage_pb2::LibraryConfig>().storage_by_id())& storage_configs,
        const NativeVariantStorage& native_storage_config
) {
    Storages::StorageVector storages;
    for (const auto& [storage_id, storage_config] : storage_configs) {
        util::variant_match(
                native_storage_config.variant(),
                [&storage_config, &storages, &library_path, mode](const s3::S3Settings& settings) {
                    util::check(
                            storage_config.config().Is<arcticdb::proto::s3_storage::Config>(),
                            "Only support S3 native settings"
                    );
                    arcticdb::proto::s3_storage::Config s3_storage;
                    storage_config.config().UnpackTo(&s3_storage);
                    storages.push_back(create_storage(library_path, mode, s3::S3Settings(settings).update(s3_storage)));
                },
                [&storage_config, &storages, &library_path, mode](const s3::GCPXMLSettings& settings) {
                    util::check(
                            storage_config.config().Is<arcticdb::proto::gcp_storage::Config>(),
                            "Only support GCP native settings"
                    );
                    arcticdb::proto::gcp_storage::Config gcp_storage;
                    storage_config.config().UnpackTo(&gcp_storage);
                    storages.push_back(
                            create_storage(library_path, mode, s3::GCPXMLSettings(settings).update(gcp_storage))
                    );
                },
                [&storage_config, &storages, &library_path, mode](const auto&) {
                    storages.push_back(create_storage(library_path, mode, storage_config));
                }
        );
    }
    return std::make_shared<Storages>(std::move(storages), mode);
}

std::shared_ptr<Storages> create_storages(
        const LibraryPath& library_path, OpenMode mode,
        const std::vector<arcticdb::proto::storage::VariantStorage>& storage_configs
) {
    Storages::StorageVector storages;
    for (const auto& storage_config : storage_configs) {
        storages.push_back(create_storage(library_path, mode, storage_config));
    }
    return std::make_shared<Storages>(std::move(storages), mode);
}

} // namespace arcticdb::storage
