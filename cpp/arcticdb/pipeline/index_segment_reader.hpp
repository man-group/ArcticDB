/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/index_fields.hpp>
#include <arcticdb/util/bitset.hpp>
#include <folly/futures/Future.h>

namespace arcticdb::pipelines {
struct ReadQuery;
}

namespace arcticdb::pipelines::index {

struct IndexSegmentReader {
    const SegmentInMemory& seg() const { return seg_; }

    friend void swap(IndexSegmentReader& left, IndexSegmentReader& right) noexcept {
        using std::swap;

        swap(left.seg_, right.seg_);
    }

    ARCTICDB_MOVE_ONLY_DEFAULT(IndexSegmentReader)

    explicit IndexSegmentReader(SegmentInMemory&& s);

    const Column& column(Fields field) const;

    SliceAndKey row(std::size_t i) const;

    std::vector<SliceAndKey> slices_and_keys() const;

    // Rows whose bit is set, in order.
    std::vector<SliceAndKey> slices_and_keys(const util::BitSet& rows) const;

    size_t size() const;

    bool empty() const;

    bool is_pickled() const;

    bool has_timestamp_index() const;

    bool bucketize_dynamic() const;

    SortedValue sorted() const { return tsd().sorted(); }

    const TimeseriesDescriptor& tsd() const { return seg_.index_descriptor(); }

    TimeseriesDescriptor& mutable_tsd() { return seg_.mutable_index_descriptor(); }

  private:
    mutable std::unordered_map<ColRange, std::shared_ptr<StreamDescriptor>, AxisRange::Hasher> descriptor_by_col_group_;
    SegmentInMemory seg_;
};

index::IndexSegmentReader get_index_reader(const AtomKey& prev_index, const std::shared_ptr<Store>& store);

folly::Future<IndexSegmentReader> async_get_index_reader(
        const AtomKey& prev_index, const std::shared_ptr<Store>& store
);

IndexRange get_index_segment_range(const AtomKey& prev_index, const std::shared_ptr<Store>& store);

} // namespace arcticdb::pipelines::index