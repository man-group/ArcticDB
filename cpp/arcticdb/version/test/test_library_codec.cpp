/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/codec/codec.hpp>
#include <arcticdb/codec/encoded_field.hpp>
#include <arcticdb/util/test/generators.hpp>
#include <arcticdb/version/local_versioned_engine.hpp>

#include <set>

namespace arcticdb {

namespace {

proto::storage::VersionStoreConfig library_config(
        EncodingVersion encoding_version, std::optional<proto::encoding::VariantCodec> codec
) {
    proto::storage::VersionStoreConfig cfg;
    cfg.set_encoding_version(static_cast<uint32_t>(encoding_version));
    if (codec) {
        *cfg.mutable_write_options()->mutable_codec() = *codec;
    }
    return cfg;
}

proto::encoding::VariantCodec zstd_codec(int level) {
    proto::encoding::VariantCodec codec;
    codec.mutable_zstd()->set_level(level);
    return codec;
}

std::string codec_name(const proto::encoding::VariantCodec& codec) {
    switch (codec.codec_case()) {
    case proto::encoding::VariantCodec::kZstd:
        return fmt::format("ZSTD:{}", codec.zstd().level());
    case proto::encoding::VariantCodec::kLz4:
        return "LZ4";
    default:
        return "OTHER";
    }
}

std::string codec_name(const BlockCodecImpl& codec) {
    switch (codec.codec_type()) {
    case Codec::ZSTD:
        return fmt::format("ZSTD:{}", codec.zstd().level_);
    case Codec::LZ4:
        return "LZ4";
    default:
        return "OTHER";
    }
}

// The codecs of all value blocks of the data columns in a segment read back from storage
std::set<std::string> value_block_codecs(Segment& segment) {
    std::set<std::string> codecs;
    if (segment.header().encoding_version() == EncodingVersion::V1) {
        const auto& proto = segment.generate_header_proto();
        for (int i = 0; i < proto.fields_size(); ++i) {
            for (const auto& block : proto.fields(i).ndarray().values()) {
                codecs.insert(codec_name(block.codec()));
            }
        }
    } else {
        const auto& fields = segment.header().body_fields();
        for (size_t i = 0; i < fields.size(); ++i) {
            for (const auto& block : fields.at(i).values()) {
                codecs.insert(codec_name(block.codec()));
            }
        }
    }
    return codecs;
}

struct WrittenSegment {
    std::set<std::string> codecs;
    SegmentInMemory decoded;
};

WrittenSegment write_and_read_back(const proto::storage::VersionStoreConfig& cfg, const SegmentInMemory& segment) {
    auto engine = get_test_engine(cfg);
    auto store = engine._test_get_store();
    const stream::PartialKey partial_key{
            KeyType::TABLE_DATA,
            VersionId{0},
            StreamId{"sym"},
            IndexValue{timestamp{0}},
            IndexValue{timestamp(segment.row_count())}
    };
    auto key = store->write_sync(partial_key, segment.clone());
    auto key_segment = store->read_compressed_sync(key);
    auto& stored = *key_segment.segment_ptr();
    return {value_block_codecs(stored), decode_segment(stored)};
}

void check_same_values(const SegmentInMemory& expected, const SegmentInMemory& actual) {
    ASSERT_EQ(expected.row_count(), actual.row_count());
    ASSERT_EQ(expected.num_columns(), actual.num_columns());
    for (size_t row = 0; row < expected.row_count(); ++row) {
        ASSERT_EQ(expected.scalar_at<timestamp>(row, 0), actual.scalar_at<timestamp>(row, 0));
        ASSERT_EQ(expected.scalar_at<int8_t>(row, 1), actual.scalar_at<int8_t>(row, 1));
        ASSERT_EQ(expected.scalar_at<uint64_t>(row, 2), actual.scalar_at<uint64_t>(row, 2));
        ASSERT_EQ(expected.string_at(row, 3), actual.string_at(row, 3));
    }
}

class LibraryCodecTest : public testing::TestWithParam<EncodingVersion> {};

} // namespace

TEST_P(LibraryCodecTest, DefaultsToLz4) {
    auto segment = get_standard_timeseries_segment("sym", 1000);

    auto written = write_and_read_back(library_config(GetParam(), std::nullopt), segment);

    EXPECT_EQ(written.codecs, std::set<std::string>{"LZ4"});
    check_same_values(segment, written.decoded);
}

TEST_P(LibraryCodecTest, WritesWithCodecFromWriteOptions) {
    auto segment = get_standard_timeseries_segment("sym", 1000);

    auto written = write_and_read_back(library_config(GetParam(), zstd_codec(9)), segment);

    EXPECT_EQ(written.codecs, std::set<std::string>{"ZSTD:9"});
    check_same_values(segment, written.decoded);
}

INSTANTIATE_TEST_SUITE_P(
        EncodingVersions, LibraryCodecTest, testing::Values(EncodingVersion::V1, EncodingVersion::V2),
        [](const testing::TestParamInfo<EncodingVersion>& info) {
            return info.param == EncodingVersion::V1 ? "V1" : "V2";
        }
);

} // namespace arcticdb
