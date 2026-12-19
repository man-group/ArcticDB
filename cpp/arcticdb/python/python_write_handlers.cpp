/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/python/python_write_handlers.hpp>

#include <arcticdb/column_store/column.hpp>
#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/python/gil_lock.hpp>
#include <arcticdb/python/python_to_tensor_frame.hpp>
#include <arcticdb/python/python_types.hpp>
#include <arcticdb/util/bitset.hpp>
#include <arcticdb/util/flatten_utils.hpp>

#include <optional>
#include <string_view>
#include <variant>

namespace arcticdb {

namespace {

[[nodiscard]] util::BitSet scan_object_type_to_sparse(const PyObject* const* ptr, size_t rows_to_write) {
    util::BitSet bitset;
    auto scan_ptr = ptr;
    util::BitSet::bulk_insert_iterator inserter(bitset);
    for (size_t idx = 0; idx < rows_to_write; ++idx, ++scan_ptr) {
        if (!is_py_none(*scan_ptr))
            inserter = bv_size(idx);
    }
    inserter.flush();
    bitset.resize(bv_size(rows_to_write));
    return bitset;
}

PyObject* const* contiguous_py_object_ptrs(
        const ObjectTensorWriteRequest& req, std::optional<ChunkedBuffer>& flattened_buffer
) {
    if (util::is_cstyle_array<PyObject*>(req.tensor)) {
        return static_cast<PyObject* const*>(req.tensor.data()) + req.row;
    }
    flattened_buffer = ChunkedBuffer::presized(req.rows_to_write * sizeof(PyObject*));
    TypedTensor<PyObject*> t(req.tensor, req.row, static_cast<ssize_t>(req.rows_to_write));
    util::FlattenHelper flattener{t};
    auto* const start = reinterpret_cast<PyObject**>(flattened_buffer->data());
    auto* dst = start;
    flattener.flatten(dst, t.data());
    return start;
}

template<DataType dt>
std::variant<convert::StringEncodingError, convert::PyStringWrapper> create_py_object_wrapper_or_error(
        PyObject* py_string_object, std::optional<ScopedGILLock>& scoped_gil_lock
) {
    if constexpr (is_utf_type(slice_value_type(dt))) {
        return convert::py_unicode_to_buffer(py_string_object, scoped_gil_lock);
    } else {
        return convert::pystring_to_buffer(py_string_object, false);
    }
}

template<DataType dt>
std::variant<position_t, convert::StringEncodingError> add_py_string_to_pool(
        PyObject* py_string_object, std::optional<ScopedGILLock>& scoped_gil_lock, StringPool& pool
) {
    if (is_py_none(py_string_object)) {
        return not_a_string();
    }
    if (is_py_nan(py_string_object)) {
        return nan_placeholder();
    }
    auto wrapper_or_error = create_py_object_wrapper_or_error<dt>(py_string_object, scoped_gil_lock);
    if (auto* wrapper = std::get_if<convert::PyStringWrapper>(&wrapper_or_error)) {
        return pool.get(wrapper->buffer_, wrapper->length_).offset();
    }
    return std::get<convert::StringEncodingError>(std::move(wrapper_or_error));
}

template<typename TagType>
void set_dynamic_sequence_type(const ObjectTensorWriteRequest& req) {
    constexpr auto dt = TagType::DataTypeTag::data_type;
    std::optional<ChunkedBuffer> flattened_buffer;

    ARCTICDB_SAMPLE_DEFAULT(SetDataString)
    auto* ptr_data = contiguous_py_object_ptrs(req, flattened_buffer);

    // GIL will be acquired if there is a string that is not pure ASCII/UTF-8.
    // If such a string is encountered in a column, hold the GIL for the rest of the column.
    std::optional<ScopedGILLock> scoped_gil_lock;
    auto& column = req.seg.column(req.col);
    column.allocate_data(req.rows_to_write * sizeof(entity::position_t));
    auto* out_ptr = reinterpret_cast<entity::position_t*>(column.buffer().data());
    auto& string_pool = req.seg.string_pool();
    for (size_t s = 0; s < req.rows_to_write; ++s, ++ptr_data, ++out_ptr) {
        auto string_pool_entry = add_py_string_to_pool<dt>(*ptr_data, scoped_gil_lock, string_pool);
        if (auto* err = std::get_if<convert::StringEncodingError>(&string_pool_entry)) {
            err->row_index_in_slice_ = s;
            err->raise(req.column_name, req.row);
        }
        *out_ptr = std::get<position_t>(string_pool_entry);
    }
}

void set_bool_object_type(const ObjectTensorWriteRequest& req) {
    std::optional<ChunkedBuffer> flattened_buffer;
    auto* ptr_data = contiguous_py_object_ptrs(req, flattened_buffer);

    util::BitSet bitset = scan_object_type_to_sparse(ptr_data, req.rows_to_write);
    const auto num_values = bitset.count();
    auto bool_buffer = ChunkedBuffer::presized(num_values * sizeof(uint8_t));
    auto* bool_ptr = bool_buffer.ptr_cast<uint8_t>(0u, num_values);
    for (auto it = bitset.first(); it < bitset.end(); ++it, ++bool_ptr) {
        *bool_ptr = static_cast<uint8_t>(PyObject_IsTrue(ptr_data[*it]));
    }
    if (num_values > 0)
        req.seg.set_sparse_block(req.col, std::move(bool_buffer), std::move(bitset));
}

void append_array_element(Column& arr_col, TypeDescriptor& secondary_type, PyObject* py_elem, ssize_t logical_row) {
    const auto row_tensor = convert::obj_to_tensor(py_elem, false);
    const auto row_type_descriptor = TypeDescriptor{row_tensor.data_type(), Dimension::Dim1};
    const std::optional<TypeDescriptor>& common_type = has_valid_common_type(row_type_descriptor, secondary_type);
    normalization::check<ErrorCode::E_COLUMN_SECONDARY_TYPE_MISMATCH>(
            common_type.has_value(),
            "Numpy arrays in the same column must be of compatible types {} {}",
            datatype_to_str(secondary_type.data_type()),
            datatype_to_str(row_type_descriptor.data_type())
    );
    secondary_type = *common_type;
    // Note: If the input array contains unexpected elements such as None, NaN, string the type
    //  descriptor will have data_type == BYTES_DYNAMIC64. TypeDescriptor::visit_tag does not have a
    //  case for it and it will throw exception which is not meaningful. Adding BYTES_DYNAMIC64 in
    //  TypeDescriptor::visit_tag leads to a bunch of compilation errors spread all over the code.
    normalization::check<ErrorCode::E_UNIMPLEMENTED_COLUMN_SECONDARY_TYPE>(
            is_numeric_type(row_type_descriptor.data_type()) || is_empty_type(row_type_descriptor.data_type()),
            "Numpy array type {} is not implemented. Only dense int and float arrays are supported.",
            datatype_to_str(row_type_descriptor.data_type())
    );
    row_type_descriptor.visit_tag([&arr_col, &row_tensor, logical_row](auto tdt) {
        using ArrayDataTypeTag = typename decltype(tdt)::DataTypeTag;
        using ArrayType = typename ArrayDataTypeTag::raw_type;
        if constexpr (is_empty_type(ArrayDataTypeTag::data_type)) {
            arr_col.set_empty_array(logical_row, row_tensor.ndim());
        } else if constexpr (is_numeric_type(ArrayDataTypeTag::data_type)) {
            if (row_tensor.nbytes()) {
                TypedTensor<ArrayType> typed_tensor{row_tensor};
                arr_col.set_array(logical_row, typed_tensor);
            } else {
                arr_col.set_empty_array(logical_row, row_tensor.ndim());
            }
        } else {
            normalization::raise<ErrorCode::E_UNIMPLEMENTED_COLUMN_SECONDARY_TYPE>(
                    "Numpy array type is not implemented. Only dense int and float arrays are supported."
            );
        }
    });
}

void set_array_type(const ObjectTensorWriteRequest& req) {
    const auto* ptr_data = reinterpret_cast<PyObject**>(const_cast<void*>(req.tensor.data())) + req.row;

    util::BitSet values_bitset = scan_object_type_to_sparse(ptr_data, req.rows_to_write);
    util::check(
            !values_bitset.empty(),
            "Empty bit set means empty colum and should be processed by the empty column code path."
    );
    // If we have a column of type {EMPTYVAL, Dim1} and all values of the bitset are set to 1 this means
    // that we have a column full of empty arrays. In this case there is no need to proceed further and
    // store anything on disc. Empty arrays can be reconstructed given the type descriptor. However, if
    // there is at least one "missing" value this means that we're mixing empty arrays and None values.
    // In that case we need to save the bitset so that we can distinguish empty array from None during the
    // read.
    if (is_empty_type(req.type_desc.data_type()) && values_bitset.size() == values_bitset.count()) {
        Column arr_col{TypeDescriptor{DataType::EMPTYVAL, Dimension::Dim2}, Sparsity::PERMITTED};
        req.seg.set_sparse_block(req.col, arr_col.release_buffer(), arr_col.release_shapes(), std::move(values_bitset));
        return;
    }

    ssize_t last_logical_row{0};
    const auto column_type_descriptor = TypeDescriptor{req.tensor.data_type(), Dimension::Dim2};
    TypeDescriptor secondary_type = req.type_desc;
    Column arr_col{column_type_descriptor, Sparsity::PERMITTED};
    for (auto en = values_bitset.first(); en < values_bitset.end(); ++en, ++last_logical_row) {
        append_array_element(arr_col, secondary_type, ptr_data[*en], last_logical_row);
    }
    arr_col.set_type(TypeDescriptor{secondary_type.data_type(), column_type_descriptor.dimension()});
    req.seg.set_sparse_block(req.col, arr_col.release_buffer(), arr_col.release_shapes(), std::move(values_bitset));
}

void write_python_object_tensor(const ObjectTensorWriteRequest& req) {
    req.type_desc.visit_tag([&](auto tag) {
        using TagType = std::decay_t<decltype(tag)>;
        constexpr auto dt = TagType::DataTypeTag::data_type;

        if constexpr (is_sequence_type(dt) && !is_fixed_string_type(dt)) {
            set_dynamic_sequence_type<TagType>(req);
        } else if constexpr (is_bool_object_type(dt)) {
            set_bool_object_type(req);
        } else if constexpr (is_array_type(TypeDescriptor(tag))) {
            set_array_type(req);
        } else {
            internal::raise<ErrorCode::E_ASSERTION_FAILURE>(
                    "Unexpected type in Python object tensor writer: {}", req.type_desc
            );
        }
    });
}

} // namespace

void register_python_object_tensor_writer() noexcept { register_object_tensor_writer(&write_python_object_tensor); }

} // namespace arcticdb
