/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/arrow/arrow_c_interface.hpp>
#include <arcticdb/util/allocator.hpp>

#include <vector>

#include <sparrow/record_batch.hpp>

namespace arcticdb {

RecordBatchData::RecordBatchData(ArrowArray array, ArrowSchema schema) : array_(array), schema_(schema) {}

ArrowOutputFrame::ArrowOutputFrame() = default;

ArrowOutputFrame::ArrowOutputFrame(std::vector<sparrow::record_batch>&& data, ArrowOutputFormat output_format) :
    data_(std::move(data)),
    output_format_(output_format) {}

ArrowOutputFrame::~ArrowOutputFrame() = default;

ArrowOutputFrame::ArrowOutputFrame(ArrowOutputFrame&&) noexcept = default;
ArrowOutputFrame& ArrowOutputFrame::operator=(ArrowOutputFrame&&) noexcept = default;

size_t ArrowOutputFrame::num_blocks() const { return data_.size(); }

std::vector<RecordBatchData> ArrowOutputFrame::extract_record_batches() {
    std::vector<RecordBatchData> output;
    output.reserve(data_.size());

    for (auto& batch : data_) {
        auto struct_array = sparrow::array{batch.extract_struct_array()};
        auto [arr, schema] = sparrow::extract_arrow_structures(std::move(struct_array));

        output.emplace_back(arr, schema);
    }
    data_.clear();
    return output;
}

} // namespace arcticdb
