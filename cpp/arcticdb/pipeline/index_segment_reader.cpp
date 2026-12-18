/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/index_segment_reader.hpp>
#include <arcticdb/pipeline/index_fields.hpp>
#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/stream/stream_utils.hpp>
#include <arcticdb/pipeline/read_query.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/collection_utils.hpp>

using namespace arcticdb::entity;
using namespace arcticdb::stream;
using namespace arcticdb::proto::descriptors;

namespace arcticdb::pipelines::index {

IndexSegmentReader get_index_reader(const AtomKey& prev_index, const std::shared_ptr<Store>& store) {
    auto [key, seg] = store->read_sync(prev_index);
    return index::IndexSegmentReader{std::move(seg)};
}

folly::Future<IndexSegmentReader> async_get_index_reader(
        const AtomKey& prev_index, const std::shared_ptr<Store>& store
) {
    return store->read(prev_index).thenValueInline([](std::pair<VariantKey, SegmentInMemory>&& key_seg) {
        return IndexSegmentReader{std::move(key_seg.second)};
    });
}

IndexSegmentReader::IndexSegmentReader(SegmentInMemory&& s) : seg_(std::move(s)) {}

const Column& IndexSegmentReader::column(Fields field) const { return seg_.column(util::lossless_cast<size_t>(field)); }

bool IndexSegmentReader::empty() const { return seg_.empty(); }

IndexRange get_index_segment_range(const AtomKey& prev_index, const std::shared_ptr<Store>& store) {
    auto isr = get_index_reader(prev_index, store);
    return IndexRange{isr.row(0).key().start_index(), isr.row(isr.size() - 1).key().end_index()};
}

bool IndexSegmentReader::bucketize_dynamic() const { return tsd().column_groups(); }

namespace {

// Reads the rows of an index segment in order, starting at a given row.
class SliceAndKeyReader {
    using SliceColumnReader = KeyColumnReader<DataType::UINT64>;

  public:
    SliceAndKeyReader(const IndexSegmentReader& reader, size_t row) :
        keys_(reader.seg(), row),
        start_col_(reader.seg(), size_t(Fields::start_col), row),
        end_col_(reader.seg(), size_t(Fields::end_col), row),
        start_row_(reader.seg(), size_t(Fields::start_row), row),
        end_row_(reader.seg(), size_t(Fields::end_row), row) {
        if (reader.bucketize_dynamic()) {
            hash_bucket_.emplace(reader.seg(), size_t(Fields::hash_bucket), row);
            num_buckets_.emplace(reader.seg(), size_t(Fields::num_buckets), row);
        }
    }

    ARCTICDB_NO_MOVE_OR_COPY(SliceAndKeyReader)

    SliceAndKey next() {
        auto key = keys_.next();
        ColRange col_rg{start_col_.next(), end_col_.next()};
        RowRange row_rg{start_row_.next(), end_row_.next()};
        std::optional<size_t> hash_bucket;
        std::optional<uint64_t> num_buckets;
        if (hash_bucket_) {
            hash_bucket = hash_bucket_->next();
            num_buckets = num_buckets_->next();
        }
        return {FrameSlice{col_rg, row_rg, hash_bucket, num_buckets}, std::move(key)};
    }

  private:
    KeyRowReader keys_;
    SliceColumnReader start_col_;
    SliceColumnReader end_col_;
    SliceColumnReader start_row_;
    SliceColumnReader end_row_;
    std::optional<SliceColumnReader> hash_bucket_;
    std::optional<SliceColumnReader> num_buckets_;
};

} // namespace

SliceAndKey IndexSegmentReader::row(std::size_t r) const { return SliceAndKeyReader(*this, r).next(); }

std::vector<SliceAndKey> IndexSegmentReader::slices_and_keys() const {
    auto output = util::reserve_vector<SliceAndKey>(size());
    if (empty())
        return output;
    SliceAndKeyReader reader(*this, 0);
    for (size_t r = 0; r < size(); ++r)
        output.emplace_back(reader.next());
    return output;
}

std::vector<SliceAndKey> IndexSegmentReader::slices_and_keys(const util::BitSet& rows) const {
    auto output = util::reserve_vector<SliceAndKey>(rows.count());
    std::optional<SliceAndKeyReader> reader;
    size_t next_row = 0;
    for (auto r = rows.first(); r != rows.end(); ++r) {
        if (!reader || *r != next_row)
            reader.emplace(*this, *r);
        output.emplace_back(reader->next());
        next_row = *r + 1;
    }
    return output;
}

size_t IndexSegmentReader::size() const { return seg_.row_count(); }

bool IndexSegmentReader::is_pickled() const {
    return tsd().proto().normalization().input_type_case() ==
           arcticdb::proto::descriptors::NormalizationMetadata::InputTypeCase::kMsgPackFrame;
}

bool IndexSegmentReader::has_timestamp_index() const { return tsd().index().type_ == IndexDescriptor::Type::TIMESTAMP; }

} // namespace  arcticdb::pipelines::index
