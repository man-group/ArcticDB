/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/variant_key.hpp>

#include <filesystem>
#include <string>
#include <string_view>

namespace arcticdb::storage::fs_layout {

// Directories per shard level. See STORAGE_BACKENDS.md
constexpr uint16_t NUM_SHARDS = 1000;

// Escapes one key field so that its encoding is a valid path component on every supported filesystem.
std::string encode_field_value(std::string_view value);

// Inverse of encode_field_value. Anything which is not an escape sequence is copied unchanged.
std::string decode_field_values(std::string_view value);

// File name for a key, relative to its shard directory.
std::string key_file_name(const entity::VariantKey& key);

struct ShardId {
    entity::KeyType key_type;
    std::uint16_t stream_shard;
    std::optional<std::uint16_t> content_shard;
};

inline bool operator==(const ShardId& x, const ShardId& y) noexcept {
    return x.key_type == y.key_type && x.stream_shard == y.stream_shard && x.content_shard == y.content_shard;
}

// Primitive types describing a key's shard directory.
ShardId to_shard_id(const entity::VariantKey& key);

std::filesystem::path shard_to_subpath(const ShardId& key);

// Shard directory for a key, relative to the library root.
std::filesystem::path shard_subpath(const entity::VariantKey& key);

// Shard directory and file name for a key, relative to the library root.
std::filesystem::path key_subpath(const entity::VariantKey& key);

// Callers want to check if a file discovered one or two subdirectories deep is expected.
inline bool is_proper_shard_depth(std::uint32_t depth, entity::KeyType key_type) {
    return is_ref_key_class(key_type) ? (depth == 1) : (depth == 2);
}

// Recovers the key from a name produced by key_file_name.
// Throws ArcticCategorizedException<ErrorCategory::INTERNAL> for file names which can't be decoded into
// a VariantKey.
entity::VariantKey key_from_file_name(std::string_view file_name, entity::KeyType key_type);

} // namespace arcticdb::storage::fs_layout
