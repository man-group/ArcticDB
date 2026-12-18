/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/codec/codec.hpp>
#include <arcticdb/codec/default_codecs.hpp>
#include <arcticdb/pipeline/index_segment_reader.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/index_writer.hpp>
#include <arcticdb/pipeline/read_pipeline.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/index_aggregator.hpp>
#include <arcticdb/stream/stream_utils.hpp>
#include <arcticdb/version/version_utils.hpp>

using namespace arcticdb;
using namespace arcticdb::pipelines;

namespace {

SegmentInMemory round_trip(SegmentInMemory&& segment) {
    auto encoded = encode_dispatch(std::move(segment), codec::default_lz4_codec(), EncodingVersion::V1);
    return decode_segment(encoded);
}

AtomKey make_key(const StreamId& id, VersionId version_id, KeyType key_type, IndexValue start, IndexValue end) {
    return atom_key_builder()
            .version_id(version_id)
            .creation_ts(static_cast<timestamp>(100 + version_id))
            .content_hash(version_id * 7)
            .start_index(std::move(start))
            .end_index(std::move(end))
            .build(id, key_type);
}

std::vector<AtomKey> sample_keys(const StreamId& id) {
    return {make_key(id, 5, KeyType::TOMBSTONE, NumericIndex{0}, NumericIndex{1}),
            make_key(id, 4, KeyType::TOMBSTONE_ALL, NumericIndex{-3}, NumericIndex{-2}),
            make_key(id, 3, KeyType::TABLE_INDEX, NumericIndex{1LL << 40}, NumericIndex{(1LL << 40) + 1}),
            make_key(id, 2, KeyType::MULTI_KEY, NumericIndex{7}, NumericIndex{8}),
            make_key(id, 1, KeyType::VERSION, NumericIndex{0}, NumericIndex{0})};
}

std::vector<AtomKey> string_index_keys(const StreamId& id) {
    return {make_key(id, 2, KeyType::TABLE_DATA, StringIndex{"a_string_index_longer_than_sso"}, StringIndex{"b"}),
            make_key(id, 2, KeyType::TABLE_DATA, StringIndex{"b"}, StringIndex{"c"})};
}

SegmentInMemory segment_from_keys(const StreamId& id, const std::vector<AtomKey>& keys) {
    SegmentInMemory segment;
    stream::IndexAggregator<stream::RowCountIndex> agg(id, [&segment](SegmentInMemory&& s) { segment = std::move(s); });
    for (const auto& key : keys)
        agg.add_key(key);
    agg.finalize();
    return segment;
}

SegmentInMemory string_index_segment_from_keys(const StreamId& id, const std::vector<AtomKey>& keys) {
    SegmentInMemory segment{stream::idx_stream_desc(id, stream::TableIndex::default_index())};
    for (const auto& key : keys)
        stream::write_key_to_segment(segment, key);
    return segment;
}

SegmentInMemory legacy_segment_from_keys(
        const StreamId& id, const std::vector<AtomKey>& keys, DataType index_type = DataType::INT64
) {
    using pipelines::index::LegacyFields;
    const auto id_type = std::holds_alternative<StringId>(id) ? DataType::ASCII_DYNAMIC64 : DataType::UINT64;
    SegmentInMemory segment{StreamDescriptor{index_descriptor(
            id,
            stream::RowCountIndex::default_index(),
            {scalar_field(DataType::UINT64, "version_id"),
             scalar_field(id_type, "stream_id"),
             scalar_field(DataType::UINT64, "creation_ts"),
             scalar_field(DataType::UINT64, "content_hash"),
             scalar_field(DataType::UINT8, "index_type"),
             scalar_field(index_type, "start_index"),
             scalar_field(index_type, "end_index"),
             scalar_field(DataType::UINT8, "key_type")}
    )}};
    auto pos = [](LegacyFields field) { return static_cast<size_t>(field); };
    for (const auto& key : keys) {
        segment.set_scalar(pos(LegacyFields::version_id), key.version_id());
        std::visit([&](const auto& v) { segment.set_scalar(pos(LegacyFields::stream_id), v); }, key.id());
        segment.set_scalar(pos(LegacyFields::creation_ts), key.creation_ts());
        segment.set_scalar(pos(LegacyFields::content_hash), key.content_hash());
        segment.set_scalar(pos(LegacyFields::index_type), static_cast<uint8_t>(stream::get_index_value_type(key)));
        std::visit([&](const auto& v) { segment.set_scalar(pos(LegacyFields::start_index), v); }, key.start_index());
        std::visit([&](const auto& v) { segment.set_scalar(pos(LegacyFields::end_index), v); }, key.end_index());
        segment.set_scalar(pos(LegacyFields::key_type), static_cast<uint8_t>(key.type()));
        segment.end_row();
    }
    return segment;
}

std::vector<AtomKey> read_all_keys(const SegmentInMemory& segment) {
    std::vector<AtomKey> keys;
    stream::for_each_key(segment, [&keys](AtomKey&& key) { keys.push_back(std::move(key)); });
    return keys;
}

const std::vector<StreamId> stream_ids{StreamId{"a_symbol_name_longer_than_sso"}, StreamId{NumericId{42}}};

} // namespace

TEST(KeyRowReader, CurrentLayout) {
    for (const auto& id : stream_ids) {
        const auto keys = sample_keys(id);
        ASSERT_EQ(read_all_keys(segment_from_keys(id, keys)), keys);
        ASSERT_EQ(read_all_keys(round_trip(segment_from_keys(id, keys))), keys);
    }
}

TEST(KeyRowReader, LegacyLayout) {
    for (const auto& id : stream_ids) {
        const auto keys = sample_keys(id);
        ASSERT_EQ(read_all_keys(legacy_segment_from_keys(id, keys)), keys);
        ASSERT_EQ(read_all_keys(round_trip(legacy_segment_from_keys(id, keys))), keys);
    }
}

TEST(KeyRowReader, StringIndex) {
    for (const auto& id : stream_ids) {
        const auto keys = string_index_keys(id);
        ASSERT_EQ(read_all_keys(round_trip(string_index_segment_from_keys(id, keys))), keys);
        ASSERT_EQ(read_all_keys(round_trip(legacy_segment_from_keys(id, keys, DataType::ASCII_DYNAMIC64))), keys);
    }
}

TEST(KeyRowReader, StreamIdsChangeBetweenRows) {
    std::vector<AtomKey> keys;
    for (const auto& name : {"sym_a", "sym_a", "a_symbol_name_longer_than_sso", "sym_a", "sym_b"})
        keys.push_back(make_key(StreamId{name}, keys.size(), KeyType::TABLE_INDEX, NumericIndex{0}, NumericIndex{1}));
    ASSERT_EQ(read_all_keys(round_trip(segment_from_keys(StreamId{"sym_a"}, keys))), keys);
}

TEST(KeyRowReader, SpansColumnBlocks) {
    const StreamId id{"sym"};
    std::vector<AtomKey> keys;
    for (int64_t row = 0; row < 20'000; ++row)
        keys.push_back(make_key(id, row, KeyType::TABLE_DATA, NumericIndex{row}, NumericIndex{row + 1}));
    const auto segment = segment_from_keys(id, keys);
    ASSERT_GT(segment.column(0).data().num_blocks(), 1);
    ASSERT_EQ(read_all_keys(segment), keys);
    for (const size_t row : {0UL, 8191UL, 8192UL, 19'999UL})
        ASSERT_EQ(stream::read_key_row(segment, static_cast<ssize_t>(row)), keys[row]);
}

TEST(KeyRowReader, VersionRowMustBeLast) {
    const StreamId id{"sym"};
    auto keys = sample_keys(id);
    std::swap(keys[3], keys[4]);
    VersionMapEntry entry(id);
    LoadProgress load_progress;
    ASSERT_THROW(read_segment_with_keys(segment_from_keys(id, keys), entry, load_progress), ArcticException);
}

TEST(KeyRowReader, MismatchingStreamIdThrows) {
    for (const auto& [id, other] :
         {std::pair{StreamId{"sym"}, StreamId{"other"}}, std::pair{StreamId{NumericId{1}}, StreamId{NumericId{2}}}}) {
        VersionMapEntry entry(other);
        LoadProgress load_progress;
        ASSERT_THROW(
                read_segment_with_keys(segment_from_keys(id, sample_keys(id)), entry, load_progress), ArcticException
        );
    }
}

TEST(KeyRowReader, IndexSegment) {
    const StreamId id{"sym"};
    StreamDescriptor desc{id, IndexDescriptorImpl{IndexDescriptorImpl::Type::TIMESTAMP, 1}};
    desc.add_field(scalar_field(DataType::NANOSECONDS_UTC64, "time"));
    desc.add_field(scalar_field(DataType::FLOAT64, "value"));
    TimeseriesDescriptor tsd;
    tsd.set_stream_descriptor(desc);

    std::vector<SliceAndKey> slices_and_keys;
    for (int64_t row = 0; row < 10'000; ++row) {
        const auto start_row = static_cast<size_t>(row * 10);
        slices_and_keys.emplace_back(
                FrameSlice{ColRange{1, 2}, RowRange{start_row, start_row + 10}},
                make_key(id, 1, KeyType::TABLE_DATA, NumericIndex{row * 10}, NumericIndex{row * 10 + 10})
        );
    }
    auto store = std::make_shared<InMemoryStore>();
    index::IndexWriter<stream::RowCountIndex> writer(store, IndexPartialKey{id, VersionId{1}}, tsd);
    for (const auto& slice_and_key : slices_and_keys)
        writer.add(slice_and_key.key(), slice_and_key.slice());
    const auto index_key = writer.commit().get();

    for (auto segment :
         {store->read_sync(index_key, storage::ReadKeyOpts{}).second,
          round_trip(store->read_sync(index_key, storage::ReadKeyOpts{}).second)}) {
        const index::IndexSegmentReader reader{std::move(segment)};
        ASSERT_EQ(index::unfiltered_index(reader), slices_and_keys);
        ASSERT_EQ(filter_index(reader, std::nullopt), slices_and_keys);

        const std::vector<size_t> selected{0, 1, 2, 5, 8191, 8192, 9'999};
        auto query = [&selected](const index::IndexSegmentReader& isr) {
            auto bitset = std::make_unique<util::BitSet>(static_cast<util::BitSetSizeType>(isr.size()));
            for (auto row : selected)
                bitset->set(static_cast<util::BitSetSizeType>(row));
            return bitset;
        };
        const auto filtered = filter_index(reader, CombinedQuery{query});
        ASSERT_EQ(filtered.size(), selected.size());
        for (size_t i = 0; i < selected.size(); ++i)
            ASSERT_EQ(filtered[i], slices_and_keys[selected[i]]);
        ASSERT_EQ(reader.row(9'999), slices_and_keys.back());
    }
}
