/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/variant_key.hpp>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace arcticdb::storage::fs_layout {

using namespace entity;

// Directories per shard level. See docs/claude/plans/nfs-storage-backend/sharding-and-file-names.md
inline constexpr uint32_t NUM_SHARDS = 1000;

// Escapes one key field so that its encoding is a valid path component on every supported filesystem.
std::string encode_field_value(std::string_view value);

// Inverse of encode_field_value. Anything which is not an escape sequence is copied unchanged.
std::string decode_field_values(std::string_view value);

// Shard directory names for a key, outermost first.
std::vector<std::string> shard_components(const VariantKey& key);

// File name for a key, relative to its shard directory.
std::string key_file_name(const VariantKey& key);

// Shard directory for a key, relative to the library root.
std::filesystem::path shard_subpath(const VariantKey& key);

// Shard directory and file name for a key, relative to the library root.
std::filesystem::path key_subpath(const VariantKey& key);

// Recovers the key from a name produced by key_file_name. Returns nullopt if the name is too short to be one.
// Throws whatever the key parser throws for a name it does not recognise.
std::optional<VariantKey> key_from_file_name(std::string_view file_name, KeyType key_type);

} // namespace arcticdb::storage::fs_layout
