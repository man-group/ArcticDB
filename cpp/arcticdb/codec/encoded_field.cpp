/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/codec/encoded_field.hpp>
#include <arcticdb/codec/segment.hpp>

namespace arcticdb {

std::pair<const uint8_t*, const uint8_t*> get_segment_begin_end(const Segment& segment, const SegmentHeader& hdr) {
    const uint8_t* data = segment.buffer().data();
    util::check(data != nullptr, "Got null data ptr from segment in get_segment_begin_end");
    const uint8_t* begin = data;
    const auto fields_offset = hdr.footer_offset();
    const auto end = begin + fields_offset;
    return {begin, end};
}

void EncodedFieldImpl::validate() const {
    size_t shapes_count = 0;
    for (const auto& shape : shapes()) {
        util::check(shape.is_shape_, "Expected shape to have is_shape_set");
        util::check(shape.codecs_[0].codec_ != Codec::UNKNOWN, "Unknown shape codec");
        ++shapes_count;
    }
    util::check(
            shapes_count == static_cast<size_t>(shapes_size()),
            "Shape size mismatch: {} != {}",
            shapes_count,
            shapes_size()
    );

    size_t values_count = 0;
    for (const auto& value : values()) {
        util::check(!value.is_shape_, "Value has is_shape set");
        util::check(value.codec().codec_type() != Codec::UNKNOWN, "Unknown codec in block {}", values_count);
        ++values_count;
    }
    util::check(
            values_count == static_cast<size_t>(values_size()),
            "Shape size mismatch: {} != {}",
            values_count,
            values_size()
    );
}

} // namespace arcticdb
