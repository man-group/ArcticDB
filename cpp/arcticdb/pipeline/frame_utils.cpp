/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/entity/protobuf_mappings.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/python/gil_lock.hpp>
#include <arcticdb/python/python_to_tensor_frame.hpp>
#include <arcticdb/python/python_types.hpp>

#include <pybind11/pytypes.h>

namespace arcticdb {

TimeseriesDescriptor make_timeseries_descriptor(
        // TODO: It would be more explicit to use uint64_t instead of size_t. Not doing now as it involves a lot of type
        // changes and needs to be done carefully.
        size_t total_rows, const StreamDescriptor& desc, const proto::descriptors::NormalizationMetadata& norm_meta,
        std::optional<proto::descriptors::UserDefinedMetadata>&& um, std::optional<AtomKey>&& next_key,
        bool bucketize_dynamic
) {
    auto frame_desc = std::make_shared<FrameDescriptorImpl>();
    frame_desc->total_rows_ = total_rows;
    frame_desc->column_groups_ = bucketize_dynamic;

    auto segment_desc = std::make_shared<SegmentDescriptorImpl>();
    segment_desc->index_ = desc.index();
    segment_desc->sorted_ = desc.sorted();

    auto proto = std::make_shared<TimeseriesDescriptor::Proto>();
    proto->mutable_normalization()->CopyFrom(norm_meta);
    auto user_meta = std::move(um);
    if (user_meta)
        *proto->mutable_user_meta() = std::move(*user_meta);

    if (next_key)
        proto->mutable_next_key()->CopyFrom(key_to_proto(next_key.value()));

    // TODO maybe need ensure_norm_meta?
    return TimeseriesDescriptor{
            std::move(frame_desc), std::move(segment_desc), std::move(proto), desc.fields_ptr(), desc.id()
    };
}

TimeseriesDescriptor timeseries_descriptor_from_pipeline_context(
        const std::shared_ptr<pipelines::PipelineContext>& pipeline_context, std::optional<AtomKey>&& next_key,
        bool bucketize_dynamic
) {
    return make_timeseries_descriptor(
            pipeline_context->total_rows_,
            pipeline_context->output_descriptor(),
            pipeline_context->output_normalization(),
            pipeline_context->release_opt_user_defined_metadata(),
            std::move(next_key),
            bucketize_dynamic
    );
}

TimeseriesDescriptor index_descriptor_from_frame(
        const std::shared_ptr<pipelines::InputFrame>& frame, size_t existing_rows,
        std::optional<entity::AtomKey>&& next_key
) {
    return make_timeseries_descriptor(
            frame->num_rows + existing_rows,
            frame->compute_desc_for_tsd(),
            frame->norm_meta,
            std::move(frame->user_meta),
            std::move(next_key),
            frame->bucketize_dynamic
    );
}

size_t adjust_slice_ranges(std::span<pipelines::SliceAndKey> slice_and_keys) {
    if (slice_and_keys.empty())
        return 0;
    // Row and Col ranges input can be disjoint, "compress" them into the top left corner
    // e.g.
    //    1 3  6 9
    //    ---  ---
    // 3 |   ||   |
    // 5 |   ||   |
    //    1 3  4 7
    //    ---  ---
    // 7 |   ||   |
    // 8 |   ||   |
    //    ---  ---
    // becomes
    //    0 2  2 5
    //    ---  ---
    // 0 |   ||   |
    // 2 |   ||   |
    //    0 2  2 5
    //    ---  ---
    // 2 |   ||   |
    // 3 |   ||   |
    //    ---  ---
    bool increment_row_slice{false};
    size_t row_offset{0};
    size_t col_offset{0};
    for (auto it = slice_and_keys.begin(); it != slice_and_keys.end(); ++it) {
        auto& slice = it->slice();
        if (std::next(it) != slice_and_keys.end()) {
            auto& next_slice = std::next(it)->slice();
            // Hash groupings produce slices that all have row ranges starting at 0 and the same col ranges, hence the
            // second condition
            increment_row_slice = next_slice.row_range.first != slice.row_range.first ||
                                  next_slice.col_range.first <= slice.col_range.first;
        } else {
            increment_row_slice = true;
        }
        slice.row_range = pipelines::RowRange(row_offset, row_offset + slice.rows().diff());
        slice.col_range = pipelines::ColRange(col_offset, col_offset + slice.columns().diff());
        col_offset += slice.columns().diff();
        if (increment_row_slice) {
            row_offset += slice.rows().diff();
            col_offset = 0;
        }
    }
    return row_offset;
}

void adjust_slice_ranges(const std::shared_ptr<pipelines::PipelineContext>& pipeline_context) {
    using namespace arcticdb::pipelines;
    auto& slice_and_keys = pipeline_context->slice_and_keys_;
    pipeline_context->total_rows_ = adjust_slice_ranges(slice_and_keys);
}

size_t adjust_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys) {
    using namespace arcticdb::pipelines;
    if (slice_and_keys.empty())
        return 0u;

    auto offset = 0;
    auto diff = slice_and_keys[0].slice_.row_range.diff();
    auto col_begin = slice_and_keys[0].slice_.col_range.first;

    for (auto it = slice_and_keys.begin(); it != slice_and_keys.end(); ++it) {
        if (it != slice_and_keys.begin() && it->slice_.col_range.first == col_begin) {
            offset += diff;
            diff = it->slice_.row_range.diff();
        }
        it->slice_.row_range = RowRange{offset, offset + diff};
    }
    return offset + diff;
}

size_t get_slice_rowcounts(std::vector<pipelines::SliceAndKey>& slice_and_keys) {
    if (slice_and_keys.empty()) {
        return 0;
    }
    auto current_col = slice_and_keys[0].slice_.col_range.first;
    size_t rowcount = 0u;
    for (auto& slice_and_key : slice_and_keys) {
        if (slice_and_key.slice_.col_range.first != current_col) {
            rowcount = 0u;
            current_col = slice_and_key.slice_.col_range.first;
        }
        size_t rows = slice_and_key.slice_.row_range.diff();
        rowcount += rows;
    }
    return rowcount;
}

std::pair<size_t, size_t> offset_and_row_count(const std::shared_ptr<pipelines::PipelineContext>& context) {
    // count rows
    std::size_t row_count = 0ULL;
    for (auto s = 0u; s < context->slice_and_keys_.size(); ++s) {
        if (context->fetch_index_[s]) {
            row_count += context->slice_and_keys_[s].slice_.row_range.diff();
            ARCTICDB_DEBUG(log::version(), "Adding {} rows", context->slice_and_keys_[s].slice_.row_range.diff());
        } else {
            ARCTICDB_DEBUG(
                    log::version(),
                    "Fetch index false for this slice, would have added {} rows",
                    context->slice_and_keys_[s].slice_.row_range.diff()
            );
        }
    }

    std::size_t offset = row_count ? context->slice_and_keys_[0].slice_.row_range.first : 0ULL;
    ARCTICDB_DEBUG(log::version(), "Got offset {} and row_count {}", offset, row_count);
    return std::make_pair(offset, row_count);
}

std::vector<size_t> output_block_row_counts(const std::shared_ptr<pipelines::PipelineContext>& context) {
    std::vector<size_t> output;
    output.reserve(context->slice_and_keys_.size());
    for (auto s = 0u; s < context->slice_and_keys_.size(); ++s) {
        if (context->fetch_index_[s])
            output.emplace_back(context->slice_and_keys_[s].slice_.row_range.diff());
    }
    return output;
}

bool index_is_not_timeseries_or_is_sorted_ascending(const pipelines::InputFrame& frame) {
    return !std::holds_alternative<stream::TimeseriesIndex>(frame.index) ||
           frame.desc().sorted() == SortedValue::ASCENDING;
}

template<typename RawType>
static RawType* flatten_tensor(
        std::optional<ChunkedBuffer>& flattened_buffer, size_t rows_to_write, const NativeTensor& tensor, size_t row
) {
    flattened_buffer = ChunkedBuffer::presized(rows_to_write * sizeof(RawType));
    TypedTensor<RawType> t(tensor, row, rows_to_write);
    util::FlattenHelper flattener{t};
    auto dst = reinterpret_cast<RawType*>(flattened_buffer->data());
    flattener.flatten(dst, reinterpret_cast<RawType const*>(t.data()));
    return reinterpret_cast<RawType*>(flattened_buffer->data());
}

template<DataType dt>
static std::variant<convert::StringEncodingError, convert::PyStringWrapper> create_py_object_wrapper_or_error(
        PyObject* py_string_object, std::optional<ScopedGILLock>& scoped_gil_lock
) {
    if constexpr (is_utf_type(slice_value_type(dt))) {
        return convert::py_unicode_to_buffer(py_string_object, scoped_gil_lock);
    } else {
        return convert::pystring_to_buffer(py_string_object, false);
    }
}

template<DataType dt>
static std::variant<position_t, convert::StringEncodingError> add_py_string_to_pool(
        PyObject* py_string_object, std::optional<ScopedGILLock>& scoped_gil_lock, StringPool& pool
) {
    if (is_py_none(py_string_object)) {
        return not_a_string();
    } else if (is_py_nan(py_string_object)) {
        return nan_placeholder();
    } else {
        std::variant<convert::StringEncodingError, convert::PyStringWrapper> wrapper_or_error =
                create_py_object_wrapper_or_error<dt>(py_string_object, scoped_gil_lock);
        // Cannot use util::variant_match as only one of the branches would have a return type
        if (std::holds_alternative<convert::PyStringWrapper>(wrapper_or_error)) {
            const convert::PyStringWrapper wrapper(std::move(std::get<convert::PyStringWrapper>(wrapper_or_error)));
            const auto offset = pool.get(wrapper.buffer_, wrapper.length_);
            return offset.offset();
        } else if (std::holds_alternative<convert::StringEncodingError>(wrapper_or_error)) {
            return std::get<convert::StringEncodingError>(std::move(wrapper_or_error));
        } else {
            internal::raise<ErrorCode::E_ASSERTION_FAILURE>("Unexpected variant alternative");
        }
    }
}

static util::BitSet scan_object_type_to_sparse(const PyObject* const* ptr, size_t rows_to_write) {
    util::BitSet bitset;
    auto scan_ptr = ptr;
    pybind11::none none;
    util::BitSet::bulk_insert_iterator inserter(bitset);
    for (size_t idx = 0; idx < rows_to_write; ++idx, ++scan_ptr) {
        if (*scan_ptr != none.ptr())
            inserter = bv_size(idx);
    }
    inserter.flush();
    bitset.resize(bv_size(rows_to_write));
    return bitset;
}

template<typename TagType, typename RawType>
static void set_bool_object_type(
        SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col, size_t rows_to_write, size_t row
) {
    const auto c_style = util::is_cstyle_array<RawType>(tensor);
    std::optional<ChunkedBuffer> flattened_buffer;

    auto data = const_cast<void*>(tensor.data());
    auto ptr_data = reinterpret_cast<PyObject**>(data);
    ptr_data += row;

    if (!c_style)
        ptr_data = flatten_tensor<PyObject*>(flattened_buffer, rows_to_write, tensor, row);

    util::BitSet bitset = scan_object_type_to_sparse(ptr_data, rows_to_write);

    const auto num_values = bitset.count();
    auto bool_buffer = ChunkedBuffer::presized(num_values * sizeof(uint8_t));
    auto bool_ptr = bool_buffer.ptr_cast<uint8_t>(0u, num_values);
    for (auto it = bitset.first(); it < bitset.end(); ++it) {
        *bool_ptr = static_cast<uint8_t>(PyObject_IsTrue(ptr_data[*it]));
        ++bool_ptr;
    }
    if (bitset.count() > 0)
        seg.set_sparse_block(col, std::move(bool_buffer), std::move(bitset));
}

template<typename TagType, typename RawType>
static std::optional<convert::StringEncodingError> set_array_type(
        const TypeDescriptor& type_desc, SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col,
        size_t rows_to_write, size_t row
) {
    constexpr auto dt = TagType::DataTypeTag::data_type;
    auto data = const_cast<void*>(tensor.data());
    const auto ptr_data = reinterpret_cast<PyObject**>(data) + row;

    util::BitSet values_bitset = scan_object_type_to_sparse(ptr_data, rows_to_write);
    util::check(
            !values_bitset.empty(),
            "Empty bit set means empty colum and should be processed by the empty column code path."
    );
    if constexpr (is_empty_type(dt)) {
        // If we have a column of type {EMPTYVAL, Dim1} and all values of the bitset are set to 1 this means
        // that we have a column full of empty arrays. In this case there is no need to proceed further and
        // store anything on disc. Empty arrays can be reconstructed given the type descriptor. However, if
        // there is at least one "missing" value this means that we're mixing empty arrays and None values.
        // In that case we need to save the bitset so that we can distinguish empty array from None during the
        // read.
        if (values_bitset.size() == values_bitset.count()) {
            Column arr_col{TypeDescriptor{DataType::EMPTYVAL, Dimension::Dim2}, Sparsity::PERMITTED};
            seg.set_sparse_block(col, arr_col.release_buffer(), arr_col.release_shapes(), std::move(values_bitset));
            return std::optional<convert::StringEncodingError>();
        }
    }

    ssize_t last_logical_row{0};
    const auto column_type_descriptor = TypeDescriptor{tensor.data_type(), Dimension::Dim2};
    TypeDescriptor secondary_type = type_desc;
    Column arr_col{column_type_descriptor, Sparsity::PERMITTED};
    for (auto en = values_bitset.first(); en < values_bitset.end(); ++en) {
        const auto arr_pos = *en;
        const auto row_tensor = convert::obj_to_tensor(ptr_data[arr_pos], false);
        const auto row_type_descriptor = TypeDescriptor{row_tensor.data_type(), Dimension::Dim1};
        const std::optional<TypeDescriptor>& common_type = has_valid_common_type(row_type_descriptor, secondary_type);
        normalization::check<ErrorCode::E_COLUMN_SECONDARY_TYPE_MISMATCH>(
                common_type.has_value(),
                "Numpy arrays in the same column must be of compatible types {} {}",
                datatype_to_str(secondary_type.data_type()),
                datatype_to_str(row_type_descriptor.data_type())
        );
        secondary_type = *common_type;
        // TODO: If the input array contains unexpected elements such as None, NaN, string the type
        //  descriptor will have data_type == BYTES_DYNAMIC64. TypeDescriptor::visit_tag does not have a
        //  case for it and it will throw exception which is not meaningful. Adding BYTES_DYNAMIC64 in
        //  TypeDescriptor::visit_tag leads to a bunch of compilation errors spread all over the code.
        normalization::check<ErrorCode::E_UNIMPLEMENTED_COLUMN_SECONDARY_TYPE>(
                is_numeric_type(row_type_descriptor.data_type()) || is_empty_type(row_type_descriptor.data_type()),
                "Numpy array type {} is not implemented. Only dense int and float arrays are supported.",
                datatype_to_str(row_type_descriptor.data_type())
        );
        row_type_descriptor.visit_tag([&arr_col, &row_tensor, &last_logical_row](auto tdt) {
            using ArrayDataTypeTag = typename decltype(tdt)::DataTypeTag;
            using ArrayType = typename ArrayDataTypeTag::raw_type;
            if constexpr (is_empty_type(ArrayDataTypeTag::data_type)) {
                arr_col.set_empty_array(last_logical_row, row_tensor.ndim());
            } else if constexpr (is_numeric_type(ArrayDataTypeTag::data_type)) {
                if (row_tensor.nbytes()) {
                    TypedTensor<ArrayType> typed_tensor{row_tensor};
                    arr_col.set_array(last_logical_row, typed_tensor);
                } else {
                    arr_col.set_empty_array(last_logical_row, row_tensor.ndim());
                }
            } else {
                normalization::raise<ErrorCode::E_UNIMPLEMENTED_COLUMN_SECONDARY_TYPE>(
                        "Numpy array type is not implemented. Only dense int and float arrays are supported."
                );
            }
        });
        last_logical_row++;
    }
    arr_col.set_type(TypeDescriptor{secondary_type.data_type(), column_type_descriptor.dimension()});
    seg.set_sparse_block(col, arr_col.release_buffer(), arr_col.release_shapes(), std::move(values_bitset));
    return std::optional<convert::StringEncodingError>{};
}

template<typename TagType, typename RawType>
static void set_integral_scalar_type(
        SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col, size_t rows_to_write, size_t row,
        bool sparsify_floats, CopyMode copy_mode
) {
    constexpr auto dt = TagType::DataTypeTag::data_type;
    auto ptr = tensor.template ptr_cast<RawType>(row);
    if (sparsify_floats) {
        if constexpr (is_floating_point_type(dt)) {
            seg.set_sparse_block(col, ptr, rows_to_write);
        } else {
            util::raise_rte("sparse currently supported for floating point columns only.");
        }
    } else {
        const auto c_style = util::is_cstyle_array<RawType>(tensor);
        if (c_style) {
            ARCTICDB_SAMPLE_DEFAULT(SetDataZeroCopy)
            seg.set_dense_block(col, ptr, rows_to_write, copy_mode);
        } else {
            ARCTICDB_SAMPLE_DEFAULT(SetDataFlatten)
            ARCTICDB_DEBUG(
                    log::version(),
                    "Data contains non-contiguous columns, writing will be inefficient, consider coercing to c_style "
                    "ndarray (shape={}, data_size={})",
                    tensor.strides(0),
                    sizeof(RawType)
            );

            TypedTensor<RawType> t(tensor, row, rows_to_write);
            seg.set_array(col, t);
        }
    }
}

template<typename TagType, typename RawType>
static std::optional<convert::StringEncodingError> set_sequence_type(
        SegmentInMemory& seg, const entity::NativeTensor& tensor, size_t col, size_t rows_to_write, size_t row
) {
    constexpr auto dt = TagType::DataTypeTag::data_type;
    const auto c_style = util::is_cstyle_array<RawType>(tensor);
    std::optional<ChunkedBuffer> flattened_buffer;

    ARCTICDB_SAMPLE_DEFAULT(SetDataString)
    const auto data = const_cast<void*>(tensor.data());
    if (is_fixed_string_type(dt)) {
        // deduplicate the strings
        auto str_stride = tensor.strides(0);
        auto char_data = static_cast<char*>(data) + row * str_stride;
        auto str_len = tensor.elsize();

        for (size_t s = 0; s < rows_to_write; ++s, char_data += str_stride) {
            seg.set_string_at(col, s, char_data, str_len);
        }
    } else {
        auto ptr_data = static_cast<PyObject**>(data);
        ptr_data += row;
        if (!c_style)
            ptr_data = flatten_tensor<PyObject*>(flattened_buffer, rows_to_write, tensor, row);

        // GIL will be acquired if there is a string that is not pure ASCII/UTF-8
        // In this case a PyObject will be allocated by convert::py_unicode_to_buffer
        // If such a string is encountered in a column, then the GIL will be held until that whole column has
        // been processed, on the assumption that if a column has one such string it will probably have many.
        std::optional<ScopedGILLock> scoped_gil_lock;
        auto& column = seg.column(col);
        column.allocate_data(rows_to_write * sizeof(entity::position_t));
        auto out_ptr = reinterpret_cast<entity::position_t*>(column.buffer().data());
        auto& string_pool = seg.string_pool();
        for (size_t s = 0; s < rows_to_write; ++s, ++ptr_data) {
            std::variant<position_t, convert::StringEncodingError> string_pool_entry =
                    add_py_string_to_pool<dt>(*ptr_data, scoped_gil_lock, string_pool);
            if (auto* err = std::get_if<convert::StringEncodingError>(&string_pool_entry); err) {
                err->row_index_in_slice_ = s;
                return std::move(*err);
            }
            *out_ptr = std::get<position_t>(string_pool_entry);
            ++out_ptr;
        }
    }
    return std::optional<convert::StringEncodingError>{};
}

std::optional<convert::StringEncodingError> segment_set_data(
        const TypeDescriptor& type_desc, const entity::NativeTensor& tensor, SegmentInMemory& seg, size_t col,
        size_t rows_to_write, size_t row, bool sparsify_floats, CopyMode copy_mode
) {
    return type_desc.visit_tag([&](auto tag) {
        using TagType = std::decay_t<decltype(tag)>;
        using RawType = typename TagType::DataTypeTag::raw_type;
        constexpr auto dt = std::decay_t<decltype(tag)>::DataTypeTag::data_type;

        util::check(
                type_desc.data_type() == tensor.data_type(),
                "Type desc {} != {} tensor type",
                type_desc.data_type(),
                tensor.data_type()
        );
        util::check(type_desc.data_type() == dt, "Type desc {} != {} static type", type_desc.data_type(), dt);

        if constexpr (is_sequence_type(dt)) {
            normalization::check<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    tag.dimension() == Dimension::Dim0, "Multidimensional string types are not supported."
            );
            auto maybe_error = set_sequence_type<TagType, RawType>(seg, tensor, col, rows_to_write, row);
            if (maybe_error)
                return maybe_error;
        } else if constexpr ((is_numeric_type(dt) || is_bool_type(dt)) && tag.dimension() == Dimension::Dim0) {
            set_integral_scalar_type<TagType, RawType>(
                    seg, tensor, col, rows_to_write, row, sparsify_floats, copy_mode
            );
        } else if constexpr (is_bool_object_type(dt)) {
            normalization::check<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    tag.dimension() == Dimension::Dim0, "Multidimensional nullable booleans are not supported"
            );
            set_bool_object_type<TagType, RawType>(seg, tensor, col, rows_to_write, row);
        } else if constexpr (is_array_type(TypeDescriptor(tag))) {
            auto maybe_error = set_array_type<TagType, RawType>(type_desc, seg, tensor, col, rows_to_write, row);
            if (maybe_error)
                return maybe_error;
        } else if constexpr (tag.dimension() == Dimension::Dim2) {
            normalization::raise<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                    "Trying to add matrix of base type {}. Matrix types are not supported.",
                    datatype_to_str(tag.data_type())
            );
        } else if constexpr (!is_empty_type(dt)) {
            static_assert(!sizeof(dt), "Unknown data type");
        }
        return std::optional<convert::StringEncodingError>();
    });
}

} // namespace arcticdb
