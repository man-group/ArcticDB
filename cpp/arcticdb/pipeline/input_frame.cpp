/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <sparrow/record_batch.hpp>

#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/entity/performance_tracing.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>
#include <arcticdb/stream/index.hpp>
#include <variant>
#include <utility>

namespace arcticdb::pipelines {

namespace {
alignas(uint64_t) constexpr const
        char kNoneMsgPackBytes[8] = {'\300', '\000', '\000', '\000', '\000', '\000', '\000', '\000'};

SortedValue compute_index_sortedness(const Column& index_column) {
    using TimeseriesTDT = stream::TimeseriesIndex::TypeDescTag;
    auto column_data = index_column.data();
    auto it = column_data.cbegin<TimeseriesTDT>();
    const auto end = column_data.cend<TimeseriesTDT>();
    if (it == end) {
        return SortedValue::ASCENDING;
    }
    bool ascending = true;
    bool descending = true;
    auto prev = *it;
    for (++it; it != end; ++it) {
        const auto curr = *it;
        if (curr < prev) {
            ascending = false;
        } else if (curr > prev) {
            descending = false;
        }
        if (!ascending && !descending) {
            return SortedValue::UNSORTED;
        }
        prev = curr;
    }
    return ascending ? SortedValue::ASCENDING : SortedValue::DESCENDING;
}
} // namespace

InputFrame::InputFrame() : index(stream::empty_index()) {}
InputFrame::~InputFrame() = default;

InputFrame::InputFrame(InputFrame&&) noexcept = default;
InputFrame& InputFrame::operator=(InputFrame&&) noexcept = default;

template<ValidIndex Index>
InputFrame::InputFrame(StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors, Index&& index) :
    index(std::forward<Index>(index)) {
    set_from_tensors(std::move(desc), std::move(field_tensors));
}

template InputFrame::InputFrame(
        StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors, stream::TimeseriesIndex&& index
);
template InputFrame::InputFrame(
        StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors, stream::RowCountIndex&& index
);
template InputFrame::InputFrame(
        StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors, stream::TableIndex&& index
);
template InputFrame::InputFrame(
        StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors, stream::EmptyIndex&& index
);

void InputFrame::set_from_tensors(StreamDescriptor&& desc, std::vector<NativeTensor>&& field_tensors) {
    std::vector<FieldData> columns(
            std::make_move_iterator(field_tensors.begin()), std::make_move_iterator(field_tensors.end())
    );
    set_from_frame_data(std::move(desc), std::move(columns), {}, /*has_only_tensors=*/true);
}

void InputFrame::set_from_frame_data(
        StreamDescriptor&& desc, std::vector<FieldData>&& columns,
        std::vector<sparrow::record_batch>&& arrow_buffer_owners, bool has_only_tensors
) {
    desc_ = std::move(desc);
    columns_ = std::move(columns);
    arrow_buffer_owners_ = std::move(arrow_buffer_owners);
    has_only_tensors_ = has_only_tensors;
}

void InputFrame::set_from_columns(
        std::vector<Column>&& cols, StreamDescriptor&& desc, std::vector<sparrow::record_batch>&& arrow_buffer_owners,
        SortednessScan sortedness_scan
) {
    util::check(norm_meta.has_arrow(), "Unexpected non-Arrow norm metadata provided with Arrow data");
    if (norm_meta.arrow().has_index()) {
        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                !cols.empty(), "Arrow index column specified but there are zero columns"
        );
        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                is_time_type(cols[0].type().data_type()),
                "Specified Arrow index column has non-time type {}",
                cols[0].type().data_type()
        );
        desc.set_index({IndexDescriptorImpl::Type::TIMESTAMP, 1});
        index = stream::TimeseriesIndex{std::string(desc.field(0).name())};
        // Arrow input does not record sortedness up front (unlike pandas), so we have to compute it when required.
        desc.set_sorted(
                sortedness_scan == SortednessScan::SCAN_IF_UNKNOWN ? compute_index_sortedness(cols[0])
                                                                   : SortedValue::UNKNOWN
        );
    } else {
        desc.set_index({IndexDescriptorImpl::Type::ROWCOUNT, 0});
        index = stream::RowCountIndex{};
        desc.set_sorted(SortedValue::UNKNOWN);
    }

    num_rows = cols.empty() ? 0 : cols[0].row_count();
    std::vector<FieldData> columns(std::make_move_iterator(cols.begin()), std::make_move_iterator(cols.end()));
    set_from_frame_data(std::move(desc), std::move(columns), std::move(arrow_buffer_owners), false);
}

StreamDescriptor& InputFrame::desc() { return desc_; }

const StreamDescriptor& InputFrame::desc() const { return const_cast<InputFrame*>(this)->desc(); }

const StreamDescriptor* InputFrame::desc_ptr() const { return &desc_; }

StreamDescriptor InputFrame::compute_desc_for_tsd() const {
    if (has_only_tensors_)
        return desc_;
    auto result = desc_.clone();
    for (auto& field : result.fields()) {
        if (field.type().data_type() == DataType::UTF_DYNAMIC32) {
            field.mutable_type() = TypeDescriptor(DataType::UTF_DYNAMIC64, field.type().dimension());
        }
    }
    return result;
}

void InputFrame::set_offset(ssize_t off) const { offset = off; }

bool InputFrame::has_index() const { return desc().index().field_count() != 0ULL; }

bool InputFrame::empty() const { return num_rows == 0; }

timestamp InputFrame::index_value_at(size_t row) const {
    util::check(has_index(), "InputFrame::index_value_at should only be called on timeseries data");
    util::check(!columns_.empty(), "InputFrame::index_value_at called but no columns are present");
    return util::variant_match(
            columns_[0],
            [row](const NativeTensor& tensor) {
                util::check(
                        tensor.data_type() == DataType::NANOSECONDS_UTC64,
                        "Expected timestamp index in append, got type {}",
                        tensor.data_type()
                );
                return *tensor.ptr_cast<timestamp>(row);
            },
            [row](const Column& col) {
                util::check(
                        static_cast<position_t>(row) < col.row_count(),
                        "Out of range row {} requested in InputFrame::index_value_at with column of length {}",
                        row,
                        col.row_count()
                );
                // Note that scalar_at is O(log(n)) where n is the number of chunks in the underlying buffer, which is
                // equal to the number of input record batches for Arrow
                return *col.scalar_at<timestamp>(row);
            }
    );
};

void InputFrame::set_index_range() {
    // Fill index range
    // Note RowCountIndex will normally have an index field count of 0
    if (num_rows == 0) {
        index_range.start_ = IndexValue{NumericIndex{0}};
        index_range.end_ = IndexValue{NumericIndex{0}};
    } else if (desc().index().field_count() == 1) {
        index_range.start_ = index_value_at(0);
        index_range.end_ = index_value_at(num_rows - 1);
    } else {
        index_range.start_ = IndexValue{NumericIndex{0}};
        index_range.end_ = IndexValue{static_cast<timestamp>(num_rows) - 1};
    }
}

void InputFrame::set_bucketize_dynamic(bool bucketize) { bucketize_dynamic = bucketize; }

bool InputFrame::has_only_tensors() const { return has_only_tensors_; };

size_t InputFrame::num_columns() const { return columns_.size(); }

const InputFrame::FieldData& InputFrame::field_data(size_t idx) const {
    util::check(idx < columns_.size(), "InputFrame::field_data index {} out of range (size {})", idx, columns_.size());
    return columns_[idx];
}

const NativeTensor& InputFrame::get_tensor(size_t idx) const {
    util::check(idx < columns_.size(), "InputFrame::get_tensor index {} out of range (size {})", idx, columns_.size());
    auto& variant_column = columns_[idx];
    util::check(
            std::holds_alternative<NativeTensor>(variant_column),
            "InputFrame::get_tensor called for index {}, but that is not a NativeTensor.",
            idx
    );
    return std::get<NativeTensor>(variant_column);
}

const Column& InputFrame::get_column(size_t idx) const {
    util::check(idx < columns_.size(), "InputFrame::get_column index {} out of range (size {})", idx, columns_.size());
    auto& variant_column = columns_[idx];
    util::check(
            std::holds_alternative<Column>(variant_column),
            "InputFrame::get_column called for index {}, but that is not a Column.",
            idx
    );
    return std::get<Column>(variant_column);
}

std::shared_ptr<InputFrame> make_none_input_frame() {
    ARCTICDB_SUBSAMPLE_DEFAULT(NormalizeNoneFrame)
    auto res = std::make_shared<InputFrame>();
    res->num_rows = 0u;

    arcticdb::proto::descriptors::NormalizationMetadata::MsgPackFrame msg;
    msg.set_size_bytes(1);
    msg.set_version(1);
    res->norm_meta.mutable_msg_pack_frame()->CopyFrom(msg);

    res->index = stream::RowCountIndex();
    StreamDescriptor desc;
    desc.set_index_type(IndexDescriptorImpl::Type::ROWCOUNT);
    desc.set_sorted(SortedValue::UNKNOWN);

    auto col_name = "bytes";

    const stride_t strides = 8;
    const shape_t shapes = 1;
    constexpr int ndim = 1;
    auto tensor = NativeTensor{8, ndim, &strides, &shapes, DataType::UINT64, 8, kNoneMsgPackBytes, ndim};
    res->num_rows = std::max(res->num_rows, static_cast<size_t>(tensor.shape(0)));
    desc.add_field(scalar_field(tensor.data_type(), col_name));

    res->set_from_tensors(std::move(desc), {tensor});

    ARCTICDB_DEBUG(log::version(), "Received frame with descriptor {}", res->desc());
    res->set_index_range();
    return res;
}

} // namespace arcticdb::pipelines
