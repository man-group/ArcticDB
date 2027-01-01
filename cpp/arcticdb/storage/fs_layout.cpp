/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/storage/fs_layout.hpp>
#include <arcticdb/entity/serialized_key.hpp>
#include <arcticdb/util/simple_string_hash.hpp>
#include <arcticdb/util/variant.hpp>

#include <fmt/format.h>

#include <charconv>

namespace arcticdb::storage::fs_layout {

namespace {

// KeyDescriptor is the leading prefix for the file name, and the identifier is the first byte.
constexpr char KEY_DESCRIPTOR_IDENTIFIER = '%';
// Separates file name components such as KeyDescriptor, content hash, timestamp, etc
constexpr char PARTS_DELIMITER = '%';
// Used to delimit the start of a character which is escaped. Only is_literal(char) characters are pass-through.
constexpr char ESCAPE_CHAR = '~';
constexpr std::string_view HEX_DIGITS("0123456789ABCDEF");

bool is_legal_char(unsigned char c) noexcept {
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

uint16_t id_shard(const StreamId& id) {
    return util::variant_match(
            id,
            [](const StringId& str) { return murmur3_32(str) % NUM_SHARDS; },
            [](const auto& number) { return static_cast<uint32_t>(number) % NUM_SHARDS; }
    );
}

constexpr size_t encoded_size(size_t n) noexcept { return n == 0 ? 0 : 3 * n - 1; }

template<size_t NumArgs, char Delim>
struct FormatString {
    static constexpr size_t size = encoded_size(NumArgs);
    static constexpr auto value = [] {
        std::array<char, size> a{};
        size_t i = 0;
        for (size_t k = 0; k < NumArgs; ++k) {
            if (k != 0)
                a[i++] = Delim;
            a[i++] = '{';
            a[i++] = '}';
        }
        return a;
    }();
};

template<size_t NumArgs, char Delim>
constexpr std::string_view delimited_format_string() noexcept {
    using type = FormatString<NumArgs, Delim>;
    return {type::value.data(), type::size};
}

std::string file_name(const AtomKey& key) {
    return fmt::format(
            delimited_format_string<int(NewKeyField::num_key_fields) + 1, PARTS_DELIMITER>(),
            entity::KeyDescriptor{KEY_DESCRIPTOR_IDENTIFIER, key, entity::FormatType::TOKENIZED},
            encode_field_value(util::variant_match(
                    key.id(),
                    [](const StringId& str) { return str; },
                    [](const auto& number) { return fmt::format("{}", number); }
            )),
            key.version_id(),
            key.creation_ts(),
            key.content_hash(),
            encode_field_value(entity::tokenized_index(key.start_index())),
            encode_field_value(entity::tokenized_index(key.end_index()))
    );
}

std::string file_name(const RefKey& key) {
    return fmt::format(
            delimited_format_string<2, PARTS_DELIMITER>(),
            entity::KeyDescriptor{KEY_DESCRIPTOR_IDENTIFIER, key, entity::FormatType::TOKENIZED},
            util::variant_match(
                    key.id(),
                    [](const StringId& str) { return encode_field_value(str); },
                    [](const auto& number) { return fmt::format("{}", number); }
            )
    );
}

ShardHashes to_shard_hashes(const entity::VariantKey& key) {
    ShardHashes result = {fs_layout::id_shard(variant_key_id(key)), {}};
    if (const auto* atom = std::get_if<AtomKey>(&key))
        result.content = atom->content_hash() % NUM_SHARDS;

    return result;
}

template<typename T>
std::optional<T> parse_int(const std::string_view str) {
    T result;
    auto [ptr, error] = std::from_chars(str.data(), str.data() + str.size(), result);
    if (error != std::errc{} || ptr != str.data() + str.size())
        return std::nullopt;

    return result;
}

} // namespace

std::string encode_field_value(std::string_view value) {
    std::string encoded;
    encoded.reserve(value.size());
    for (const unsigned char c : value) {
        if (is_legal_char(c)) {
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

std::string key_file_name(const VariantKey& key) {
    return std::visit([](const auto& concrete_key) { return file_name(concrete_key); }, key);
}

std::filesystem::path shard_subpath(const VariantKey& key) { return shard_to_subpath(to_shard_id(key)); }

ShardId to_shard_id(const entity::VariantKey& key) { return {variant_key_type(key), to_shard_hashes(key)}; }

std::filesystem::path shard_to_subpath(const ShardId& shard) {
    std::filesystem::path subpath{entity::key_type_long_name(shard.key_type)};
    subpath /= shard_name(shard.hashes.stream_id);
    if (shard.hashes.content.has_value())
        subpath /= shard_name(*shard.hashes.content);

    return subpath;
}

std::filesystem::path key_subpath(const VariantKey& key) { return shard_subpath(key) / key_file_name(key); }

VariantKey key_from_file_name(
        std::string_view file_name, KeyType key_type, const std::optional<ShardHashes>& expected_hashes
) {
    const size_t prefix_length = sizeof(KeyDescriptor) + 1;
    util::check(
            file_name.size() >= prefix_length,
            "File name {} is too short. Expected at least {} characters.",
            file_name,
            prefix_length
    );

    const KeyDescriptor* descr = reinterpret_cast<const KeyDescriptor*>(file_name.data());
    util::check(
            descr->identifier == KEY_DESCRIPTOR_IDENTIFIER,
            "Tokenized key {} does not have correct prefix byte '{}'",
            file_name,
            KEY_DESCRIPTOR_IDENTIFIER
    );

    std::string_view tokenized_key = file_name.substr(prefix_length);

    if (is_ref_key_class(key_type)) {
        auto id = variant_id_from_token(decode_field_values(tokenized_key), descr->id_type);
        RefKey result{id, key_type};
        if (expected_hashes) {
            ShardHashes result_hashes = to_shard_hashes(result);
            util::check(
                    *expected_hashes == result_hashes,
                    "Mismatched shard structure and tokenized key: {} != {}",
                    *expected_hashes,
                    result_hashes
            );
        }
        return std::move(result);
    }

    auto num_delimited_parts = std::ranges::count(tokenized_key, PARTS_DELIMITER) + size_t{1};
    util::check(
            num_delimited_parts == NumNewKeyFields,
            "Expected tokenized key to have {} parts, delimited by '{}'. Found {} parts.",
            NumNewKeyFields,
            PARTS_DELIMITER,
            num_delimited_parts
    );
    auto parts = util::split_to_array<NumNewKeyFields>(tokenized_key, PARTS_DELIMITER);
    const std::string decoded_id = decode_field_values(parts[int(NewKeyField::id)]);
    parts[int(NewKeyField::id)] = decoded_id;
    const std::string decoded_start_index = decode_field_values(parts[int(NewKeyField::start_index)]);
    parts[int(NewKeyField::start_index)] = decoded_start_index;
    const std::string decoded_end_index = decode_field_values(parts[int(NewKeyField::end_index)]);
    parts[int(NewKeyField::end_index)] = decoded_end_index;

    auto index_variant_type = variant_type_from_index_type(from_type_char(descr->index_type));
    AtomKey result = atom_key_from_tokens<NewKeyField>(parts, descr->id_type, index_variant_type, key_type);
    if (expected_hashes) {
        ShardHashes result_hashes = to_shard_hashes(result);
        util::check(
                *expected_hashes == result_hashes,
                "Mismatched shard structure and tokenized key: {} != {}",
                *expected_hashes,
                result_hashes
        );
    }
    return result;
}

std::optional<storage::fs_layout::ShardHashes> try_parse_shard(const std::filesystem::path& shard_path) {
    std::vector<std::filesystem::path> components(shard_path.begin(), shard_path.end());
    if (components.size() < 1 || components.size() > 2) {
        return std::nullopt;
    }

    const std::string stream_component = components[0].generic_string();
    std::optional<std::uint16_t> stream_shard = parse_int<std::uint16_t>(stream_component);
    if (!stream_shard)
        return std::nullopt;

    std::optional<std::uint16_t> content_shard = std::nullopt;
    if (components.size() > 1) {
        const std::string content_hash_component = components[1].generic_string();
        content_shard = parse_int<std::uint16_t>(content_hash_component);
        if (!content_shard)
            return std::nullopt;
    }
    return storage::fs_layout::ShardHashes{*stream_shard, content_shard};
}

} // namespace arcticdb::storage::fs_layout
