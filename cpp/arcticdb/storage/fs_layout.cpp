/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#ifdef __linux__

#include <arcticdb/storage/fs_layout.hpp>
#include <arcticdb/entity/serialized_key.hpp>
#include <arcticdb/util/simple_string_hash.hpp>
#include <arcticdb/util/variant.hpp>

#include <fmt/format.h>

namespace arcticdb::storage::fs_layout {

namespace {

// Layer 2 places the structural delimiter in the range layer 1 can never produce, because layer 1 emits only
// alphanumerics, '.', '_', '-', '~' and hex digits.
constexpr std::string_view STRUCTURAL_DELIMITER("%2A");
constexpr char ESCAPE_CHAR = '~';
constexpr std::string_view HEX_DIGITS("0123456789ABCDEF");

bool is_literal(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' ||
           c == '-';
}

int hex_value(unsigned char c) noexcept {
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    return -1;
}

std::string shard_name(uint64_t number) { return fmt::format("{:03}", number % NUM_SHARDS); }

uint32_t id_shard(const StreamId& id) {
    return util::variant_match(
            id,
            [](const StringId& str) { return murmur3_32(str); },
            [](const auto& number) { return static_cast<uint32_t>(number); }
    );
}

std::string escape_delimiters(std::string_view tokenized) {
    std::string escaped;
    escaped.reserve(tokenized.size());
    for (const char c : tokenized) {
        if (c == entity::NewKeyDelimiter)
            escaped.append(STRUCTURAL_DELIMITER);
        else
            escaped.push_back(c);
    }
    return escaped;
}

std::string escape_delimiters(const std::vector<std::string>& tokens) {
    std::string tokenized;
    for (size_t i = 0; i < tokens.size(); ++i) {
        if (i != 0)
            tokenized.push_back(entity::NewKeyDelimiter);
        tokenized.append(tokens[i]);
    }
    return escape_delimiters(tokenized);
}

std::string number_token(uint64_t number) { return encode_field_value(fmt::format("{}", number)); }

std::string file_name(const AtomKey& key) {
    return escape_delimiters(
            {fmt::format("{}", entity::KeyDescriptor{key, entity::FormatType::TOKENIZED}),
             encode_field_value(util::variant_match(
                     key.id(),
                     [](const StringId& str) { return str; },
                     [](const auto& number) { return fmt::format("{}", number); }
             )),
             number_token(key.version_id()),
             number_token(key.creation_ts()),
             number_token(key.content_hash()),
             encode_field_value(entity::tokenized_index(key.start_index())),
             encode_field_value(entity::tokenized_index(key.end_index()))}
    );
}

std::string file_name(const RefKey& key) {
    return escape_delimiters(
            {fmt::format("{}", entity::KeyDescriptor{key, entity::FormatType::TOKENIZED}),
             encode_field_value(util::variant_match(
                     key.id(),
                     [](const StringId& str) { return str; },
                     [](const auto& number) { return fmt::format("{}", number); }
             ))}
    );
}

} // namespace

std::string encode_field_value(std::string_view value) {
    std::string encoded;
    encoded.reserve(value.size());
    for (const unsigned char c : value) {
        if (is_literal(c)) {
            encoded.push_back(static_cast<char>(c));
            continue;
        }
        encoded.push_back(ESCAPE_CHAR);
        encoded.push_back(HEX_DIGITS[c >> 4]);
        encoded.push_back(HEX_DIGITS[c & 0x0F]);
    }
    return encoded;
}

std::string decode_field_values(std::string_view value) {
    std::string decoded;
    decoded.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i) {
        const int high = i + 2 < value.size() ? hex_value(static_cast<unsigned char>(value[i + 1])) : -1;
        const int low = i + 2 < value.size() ? hex_value(static_cast<unsigned char>(value[i + 2])) : -1;
        if (value[i] != ESCAPE_CHAR || high < 0 || low < 0) {
            decoded.push_back(value[i]);
            continue;
        }
        decoded.push_back(static_cast<char>(high << 4 | low));
        i += 2;
    }
    return decoded;
}

std::vector<std::string> shard_components(const VariantKey& key) {
    std::vector<std::string> components{shard_name(id_shard(variant_key_id(key)))};
    if (const auto* atom = std::get_if<AtomKey>(&key))
        components.push_back(shard_name(atom->content_hash()));
    return components;
}

std::string key_file_name(const VariantKey& key) {
    return std::visit([](const auto& concrete_key) { return file_name(concrete_key); }, key);
}

std::filesystem::path shard_subpath(const VariantKey& key) {
    std::filesystem::path subpath{entity::key_type_long_name(variant_key_type(key))};
    for (const std::string& component : shard_components(key))
        subpath /= component;
    return subpath;
}

std::filesystem::path key_subpath(const VariantKey& key) { return shard_subpath(key) / key_file_name(key); }

std::optional<VariantKey> key_from_file_name(std::string_view file_name, KeyType key_type) {
    if (!file_name.starts_with(STRUCTURAL_DELIMITER))
        return std::nullopt;

    // The leading KeyDescriptor begins with the identifier, which is the same byte as the field delimiter, so the
    // name starts with an empty token. Rejoining with the delimiter restores the leading byte.
    std::string tokenized;
    size_t pos = 0;
    for (bool first = true;; first = false) {
        const size_t next = file_name.find(STRUCTURAL_DELIMITER, pos);
        const std::string_view token =
                next == std::string_view::npos ? file_name.substr(pos) : file_name.substr(pos, next - pos);
        if (!first)
            tokenized.push_back(entity::NewKeyDelimiter);
        tokenized.append(decode_field_values(token));
        if (next == std::string_view::npos)
            break;
        pos = next + STRUCTURAL_DELIMITER.size();
    }
    return entity::variant_key_from_bytes(
            reinterpret_cast<const uint8_t*>(tokenized.data()), tokenized.size(), key_type
    );
}

} // namespace arcticdb::storage::fs_layout

#endif
