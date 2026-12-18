/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <benchmark/benchmark.h>

#include <arcticdb/codec/codec.hpp>
#include <arcticdb/codec/default_codecs.hpp>
#include <arcticdb/pipeline/index_segment_reader.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/index_writer.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/index_aggregator.hpp>
#include <arcticdb/stream/stream_utils.hpp>
#include <arcticdb/version/version_utils.hpp>

using namespace arcticdb;

namespace {

const StreamId symbol{"a_symbol_longer_than_the_sso_buffer"};

// Round trips through the codec so the columns are laid out as when read from storage.
SegmentInMemory round_trip(SegmentInMemory&& segment) {
    auto encoded = encode_dispatch(std::move(segment), codec::default_lz4_codec(), EncodingVersion::V1);
    return decode_segment(encoded);
}

// n - 1 TABLE_INDEX rows followed by the VERSION row that points to the previous version segment.
SegmentInMemory version_segment(int64_t num_rows) {
    SegmentInMemory segment;
    stream::IndexAggregator<stream::RowCountIndex> agg(symbol, [&segment](SegmentInMemory&& s) {
        segment = std::move(s);
    });
    for (int64_t row = 0; row < num_rows; ++row) {
        const auto version_id = static_cast<VersionId>(num_rows - row);
        const auto key_type = row + 1 == num_rows ? KeyType::VERSION : KeyType::TABLE_INDEX;
        agg.add_key(atom_key_builder()
                            .version_id(version_id)
                            .creation_ts(static_cast<timestamp>(version_id))
                            .content_hash(version_id * 7)
                            .start_index(NumericIndex{row})
                            .end_index(NumericIndex{row + 1})
                            .build(symbol, key_type));
    }
    agg.finalize();
    return round_trip(std::move(segment));
}

SegmentInMemory index_segment(int64_t num_rows) {
    StreamDescriptor desc{symbol, IndexDescriptorImpl{IndexDescriptorImpl::Type::TIMESTAMP, 1}};
    desc.add_field(scalar_field(DataType::NANOSECONDS_UTC64, "time"));
    desc.add_field(scalar_field(DataType::FLOAT64, "value"));
    TimeseriesDescriptor tsd;
    tsd.set_stream_descriptor(desc);

    auto store = std::make_shared<InMemoryStore>();
    pipelines::index::IndexWriter<stream::RowCountIndex> writer(store, IndexPartialKey{symbol, VersionId{1}}, tsd);
    constexpr int64_t rows_per_slice = 100'000;
    for (int64_t row = 0; row < num_rows; ++row) {
        const auto start_row = static_cast<size_t>(row * rows_per_slice);
        writer.add(
                atom_key_builder()
                        .version_id(1)
                        .creation_ts(row)
                        .content_hash(static_cast<uint64_t>(row) * 7)
                        .start_index(NumericIndex{row * rows_per_slice})
                        .end_index(NumericIndex{(row + 1) * rows_per_slice})
                        .build(symbol, KeyType::TABLE_DATA),
                pipelines::FrameSlice{
                        pipelines::ColRange{1, 2}, pipelines::RowRange{start_row, start_row + rows_per_slice}
                }
        );
    }
    const auto index_key = writer.commit().get();
    return round_trip(store->read_sync(index_key, storage::ReadKeyOpts{}).second);
}

std::vector<AtomKey> read_keys(const SegmentInMemory& segment) {
    std::vector<AtomKey> keys;
    keys.reserve(segment.row_count());
    for (size_t row = 0; row < segment.row_count(); ++row)
        keys.emplace_back(stream::read_key_row(segment, static_cast<ssize_t>(row)));
    return keys;
}

} // namespace

static void BM_read_version_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const auto segment = version_segment(num_rows);
    for (auto _ : state) {
        VersionMapEntry entry(symbol);
        LoadProgress load_progress;
        benchmark::DoNotOptimize(read_segment_with_keys(segment, entry, load_progress));
        benchmark::DoNotOptimize(entry);
    }
    state.SetItemsProcessed(state.iterations() * num_rows);
}

static void BM_read_keys_version_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const auto segment = version_segment(num_rows);
    for (auto _ : state)
        benchmark::DoNotOptimize(read_keys(segment));
    state.SetItemsProcessed(state.iterations() * num_rows);
}

static void BM_read_index_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const pipelines::index::IndexSegmentReader reader{index_segment(num_rows)};
    for (auto _ : state)
        benchmark::DoNotOptimize(pipelines::index::unfiltered_index(reader));
    state.SetItemsProcessed(state.iterations() * num_rows);
}

static void BM_read_keys_index_segment(benchmark::State& state) {
    const auto num_rows = state.range(0);
    const auto segment = index_segment(num_rows);
    for (auto _ : state)
        benchmark::DoNotOptimize(read_keys(segment));
    state.SetItemsProcessed(state.iterations() * num_rows);
}

BENCHMARK(BM_read_version_segment)->Arg(1'000)->Arg(100'000)->Arg(1'000'000);
BENCHMARK(BM_read_keys_version_segment)->Arg(1'000)->Arg(100'000)->Arg(1'000'000);
BENCHMARK(BM_read_index_segment)->Arg(1'000)->Arg(100'000)->Arg(1'000'000);
BENCHMARK(BM_read_keys_index_segment)->Arg(1'000)->Arg(100'000)->Arg(1'000'000);
