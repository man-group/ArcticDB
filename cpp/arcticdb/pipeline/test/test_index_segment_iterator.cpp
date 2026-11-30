/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/index_segment_reader.hpp>
#include <arcticdb/pipeline/index_writer.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>

namespace {
using namespace arcticdb;
using namespace arcticdb::entity;
using namespace arcticdb::pipelines;

index::IndexSegmentReader make_reader(size_t num_slices) {
    StreamId stream_id{"index_segment_iterator"};
    auto store = std::make_shared<InMemoryStore>();
    auto desc = stream_descriptor(stream_id, stream::RowCountIndex(), {scalar_field(DataType::UTF_DYNAMIC64, "col_1")});
    TimeseriesDescriptor timeseries_desc;
    timeseries_desc.set_stream_descriptor(desc);
    index::IndexWriter<stream::RowCountIndex> writer(
            store, IndexPartialKey{stream_id, VersionId{0}}, std::move(timeseries_desc)
    );
    for (auto i = 0u; i < num_slices; ++i) {
        auto key =
                atom_key_builder().start_index(i).end_index(i + 1).creation_ts(i).build<KeyType::TABLE_DATA>(stream_id);
        writer.add_unchecked(key, FrameSlice{ColRange{0, 5}, RowRange{i, i + 1}});
    }
    auto index_key = writer.commit().get();
    return index::IndexSegmentReader{store->read(index_key, storage::ReadKeyOpts{}).get().second};
}
} // namespace

TEST(IndexSegmentIterator, VisitsAllRows) {
    const auto reader = make_reader(5);
    size_t count = 0;
    for (auto it = reader.begin(); it != reader.end(); ++it) {
        ASSERT_EQ(*it, reader.row(count));
        ++count;
    }
    ASSERT_EQ(count, 5);
}

TEST(IndexSegmentIterator, ValueSurvivesAdvance) {
    const auto reader = make_reader(5);
    auto it = reader.begin();
    const auto first = *it;
    const auto first_start_index = it->key().start_index();
    ++it;
    ASSERT_EQ(first, reader.row(0));
    ASSERT_EQ(first_start_index, reader.row(0).key().start_index());
    ASSERT_EQ(*it, reader.row(1));
    ASSERT_EQ(it->key(), reader.row(1).key());
}
