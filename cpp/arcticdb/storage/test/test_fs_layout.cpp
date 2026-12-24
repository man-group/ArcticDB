/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/storage/fs_layout.hpp>

#include <fmt/format.h>

#include <filesystem>
#include <set>

namespace fs = std::filesystem;
namespace fs_layout = arcticdb::storage::fs_layout;
using namespace arcticdb;
using namespace arcticdb::entity;

namespace {

const std::string STREAM_ID{"market/price"};

bool is_legal_char(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' ||
           c == '-';
}

AtomKey test_atom_key(ContentHash content_hash = 0) {
    return atom_key_builder().content_hash(content_hash).build(STREAM_ID, KeyType::TABLE_DATA);
}

bool name_round_trips(const std::string& symbol) {
    const VariantKey key{atom_key_builder().build(symbol, KeyType::TABLE_DATA)};
    const VariantKey parsed = fs_layout::key_from_file_name(fs_layout::key_file_name(key), KeyType::TABLE_DATA);
    return std::get<AtomKey>(parsed).id() == std::get<AtomKey>(key).id();
}

} // namespace

TEST(FsLayoutFieldEncoding, LeavesLiteralsAlone) {
    ASSERT_EQ(fs_layout::encode_field_value("abcXYZ019._-"), "abcXYZ019._-");
}

TEST(FsLayoutFieldEncoding, EscapesSeparatorsAndReservedCharacters) {
    ASSERT_EQ(fs_layout::encode_field_value("a/b"), "a~2Fb");
    ASSERT_EQ(fs_layout::encode_field_value("a\\b"), "a~5Cb");
    ASSERT_EQ(fs_layout::encode_field_value("a:b"), "a~3Ab");
    ASSERT_EQ(fs_layout::encode_field_value(std::string("a\0b", 3)), "a~00b");
}

TEST(FsLayoutFieldEncoding, EscapesTheEscapeCharacter) {
    ASSERT_EQ(fs_layout::encode_field_value("a~b"), "a~7Eb");
    ASSERT_NE(fs_layout::encode_field_value("a/b"), fs_layout::encode_field_value("a~2Fb"));
}

TEST(FsLayoutFieldEncoding, PadsEscapedBytesToTwoDigits) {
    ASSERT_EQ(fs_layout::encode_field_value(std::string("\x01", 1)), "~01");
    ASSERT_EQ(
            fs_layout::encode_field_value(std::string(
                    "\x01"
                    "A",
                    2
            )),
            "~01A"
    );
}

TEST(FsLayoutFieldEncoding, RoundTripsEveryByte) {
    for (int value = 1; value < 256; ++value) {
        const std::string input(1, static_cast<char>(value));
        ASSERT_EQ(fs_layout::decode_field_values(fs_layout::encode_field_value(input)), input) << value;
    }
}

TEST(FsLayoutFieldEncoding, RoundTripsEveryAdjacentBytePair) {
    for (int high = 1; high < 256; ++high) {
        for (int low = 1; low < 256; ++low) {
            const std::string input{static_cast<char>(high), static_cast<char>(low)};
            ASSERT_EQ(fs_layout::decode_field_values(fs_layout::encode_field_value(input)), input);
        }
    }
}

TEST(FsLayoutFieldEncoding, LayerOneNeverEmitsTheLayerTwoMarker) {
    for (int value = 1; value < 256; ++value) {
        const std::string encoded = fs_layout::encode_field_value(std::string(1, static_cast<char>(value)));
        ASSERT_EQ(encoded.find('%'), std::string::npos) << value;
    }
}

TEST(FsLayoutShards, RefKeyHasOneLevel) {
    const VariantKey key{RefKey{STREAM_ID, KeyType::VERSION_REF}};
    const std::vector<std::string> components = fs_layout::shard_components(key);
    ASSERT_EQ(components.size(), 1);
    ASSERT_EQ(components[0].size(), 3);
    ASSERT_EQ(fs_layout::shard_subpath(key), fs::path("vref") / components[0]);
}

TEST(FsLayoutShards, AtomKeyHasTwoLevels) {
    const VariantKey key{test_atom_key(12345)};
    const std::vector<std::string> components = fs_layout::shard_components(key);
    ASSERT_EQ(components.size(), 2);
    ASSERT_EQ(fs_layout::shard_subpath(key), fs::path("tdata") / components[0] / components[1]);
}

TEST(FsLayoutShards, NumericIdsAreUsedDirectly) {
    const VariantKey key{atom_key_builder().build(NumericId{42}, KeyType::TABLE_DATA)};
    ASSERT_EQ(fs_layout::shard_components(key)[0], "042");
}

TEST(FsLayoutShards, ManySymbolsFanOutAcrossDirectories) {
    std::set<std::string> directories;
    for (int i = 0; i < 200; ++i) {
        const VariantKey key{atom_key_builder().build(fmt::format("symbol{}", i), KeyType::TABLE_DATA)};
        directories.insert(fs_layout::shard_subpath(key).generic_string());
    }
    ASSERT_GT(directories.size(), 50);
}

TEST(FsLayoutNames, RefKeyNameRoundTrips) {
    const VariantKey key{RefKey{STREAM_ID, KeyType::VERSION_REF}};
    const VariantKey parsed = fs_layout::key_from_file_name(fs_layout::key_file_name(key), KeyType::VERSION_REF);
    ASSERT_EQ(std::get<RefKey>(parsed), std::get<RefKey>(key));
}

TEST(FsLayoutNames, AtomKeyNameRoundTrips) {
    const VariantKey key =
            AtomKeyBuilder().version_id(3).creation_ts(4).content_hash(987654321).start_index(378).end_index(401).build(
                    "market/price", KeyType::TABLE_DATA
            );
    const std::string encoded = fs_layout::key_file_name(key);
    const VariantKey parsed = fs_layout::key_from_file_name(encoded, KeyType::TABLE_DATA);
    ASSERT_EQ(std::get<AtomKey>(parsed), std::get<AtomKey>(key));
}

TEST(FsLayoutNames, InvalidFileNamesThrow) {
    EXPECT_THROW(fs_layout::key_from_file_name("%a", KeyType::TABLE_DATA), ArcticCategorizedException<ErrorCategory::INTERNAL>);
    EXPECT_THROW(fs_layout::key_from_file_name("bad_lead_byte", KeyType::TABLE_DATA), ArcticCategorizedException<ErrorCategory::INTERNAL>);
    EXPECT_THROW(fs_layout::key_from_file_name("%sTt%not_enough_delimiters_for_atom", KeyType::TABLE_DATA), ArcticCategorizedException<ErrorCategory::INTERNAL>);
}

TEST(FsLayoutNames, RoundTripsAwkwardSymbols) {
    for (const char* symbol :
         {"market/price",
          "star*name",
          "tilde~2Fb",
          "percent%name",
          ".nfs_symbol",
          ".tmp_symbol",
          "a b",
          "~",
          "~1A",
          "?",
          "!",
          "\\",
          ":",
          "\"",
          "|"}) {
        ASSERT_TRUE(name_round_trips(symbol)) << symbol;
        const std::string encoded_name = fs_layout::key_file_name(VariantKey{test_atom_key(0)});
        for (char c : encoded_name) {
            ASSERT_TRUE(is_legal_char(c) || c == '%' || c == '~') << "Illegal character found in encoded name: " << c;
        }
    }
}

TEST(FsLayoutNames, RoundTripsEveryPrintableCharacter) {
    for (char c = 32; c < 127; ++c)
        ASSERT_TRUE(name_round_trips(fmt::format("a{}b", c))) << fmt::format("0x{:02X}", static_cast<int>(c));
}

TEST(FsLayoutNames, SymbolsDifferingOnlyInEscapedCharactersDoNotCollide) {
    std::set<std::string> names;
    for (const char* symbol : {"a/b", "a~2Fb", "a~7E2Fb", "a*b", "a%2Ab", "a b"})
        names.insert(fs_layout::key_file_name(VariantKey{atom_key_builder().build(symbol, KeyType::TABLE_DATA)}));
    ASSERT_EQ(names.size(), 6);
}

TEST(FsLayoutNames, RejectsNamesThisModuleDidNotProduce) {
    ASSERT_THROW(fs_layout::key_from_file_name("*invalid_file_name", KeyType::TABLE_DATA), ArcticCategorizedException<ErrorCategory::INTERNAL>);
    ASSERT_THROW(fs_layout::key_from_file_name(".tmp_123_456", KeyType::TABLE_DATA), ArcticCategorizedException<ErrorCategory::INTERNAL>);
}

TEST(FsLayoutNames, KeyPathIncludesTheKeyType) {
    const VariantKey key{test_atom_key(0)};
    const fs::path subpath = fs_layout::key_subpath(key);
    ASSERT_EQ(subpath.begin()->string(), "tdata");
    ASSERT_EQ(subpath.filename().string(), fs_layout::key_file_name(key));
}
