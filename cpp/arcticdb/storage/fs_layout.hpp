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

struct ShardHashes {
    std::uint16_t stream_id;
    std::optional<std::uint16_t> content;
};

inline bool operator==(const ShardHashes& x, const ShardHashes& y) noexcept {
    return x.stream_id == y.stream_id && x.content == y.content;
}

struct ShardId {
    entity::KeyType key_type;
    ShardHashes hashes;
};

inline bool operator==(const ShardId& x, const ShardId& y) noexcept {
    return x.key_type == y.key_type && x.hashes == y.hashes;
}

// Primitive types describing a key's shard directory.
ShardId to_shard_id(const entity::VariantKey& key);

std::filesystem::path shard_to_subpath(const ShardId& key);

// Shard directory for a key, relative to the library root.
std::filesystem::path shard_subpath(const entity::VariantKey& key);

// Shard directory and file name for a key, relative to the library root.
std::filesystem::path key_subpath(const entity::VariantKey& key);

// Recovers the key from a name produced by key_file_name.
// If expected_hashes is set, will also validate if the parsed file name matches the hashes.
// Throws ArcticCategorizedException<ErrorCategory::INTERNAL> for file names which can't be decoded into
// a VariantKey.
entity::VariantKey key_from_file_name(
        std::string_view file_name, entity::KeyType key_type,
        const std::optional<ShardHashes>& expected_hashes = std::nullopt
);

// Given a relative path with just the numeric shards like "341/719", parse out the hashes as integers.
std::optional<storage::fs_layout::ShardHashes> try_parse_shard(const std::filesystem::path& shard_path);

} // namespace arcticdb::storage::fs_layout

namespace fmt {
template<>
struct formatter<arcticdb::storage::fs_layout::ShardHashes> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(const arcticdb::storage::fs_layout::ShardHashes& hashes, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "({}, {})", hashes.stream_id, hashes.content);
    }
};

} // namespace fmt
