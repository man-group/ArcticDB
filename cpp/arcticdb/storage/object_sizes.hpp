/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/key.hpp>
#include <arcticdb/entity/variant_key.hpp>

#include <atomic>
#include <functional>

namespace arcticdb::storage {

using CompressedSize = uint64_t;
using ObjectSizesVisitor = std::function<void(const entity::VariantKey&, CompressedSize)>;

struct ObjectSizes {
    // scan_duration_ns has no default: every caller that copies an ObjectSizes has to say what it does with the
    // duration, so a new copy site cannot silently drop it and report a scan that apparently took no time.
    ObjectSizes(entity::KeyType key_type, uint64_t count, CompressedSize compressed_size, uint64_t scan_duration_ns) :
        key_type_(key_type),
        count_(count),
        compressed_size_(compressed_size),
        scan_duration_ns_(scan_duration_ns) {}

    explicit ObjectSizes(entity::KeyType key_type) noexcept : ObjectSizes(key_type, 0, 0, 0) {}

    ObjectSizes(const ObjectSizes& other) noexcept :
        key_type_(other.key_type_),
        count_(other.count_.load()),
        compressed_size_(other.compressed_size_.load()),
        scan_duration_ns_(other.scan_duration_ns_.load()) {}

    ObjectSizes& operator=(const ObjectSizes& that) noexcept {
        if (this != &that) {
            key_type_ = that.key_type_;
            count_ = that.count_.load();
            compressed_size_ = that.compressed_size_.load();
            scan_duration_ns_ = that.scan_duration_ns_.load();
        }

        return *this;
    }

    entity::KeyType key_type_;
    std::atomic_uint64_t count_;
    std::atomic_uint64_t compressed_size_;
    // Wall-clock time AsyncStore::get_object_sizes took to scan this key type, from submission to completion.
    // Zero on an ObjectSizes that was not produced by a scan, e.g. one default constructed to accumulate into.
    std::atomic_uint64_t scan_duration_ns_;
};

} // namespace arcticdb::storage
