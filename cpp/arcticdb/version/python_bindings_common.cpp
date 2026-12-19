/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/python_bindings_common.hpp>
#include <pybind11/stl.h>
#include <arcticdb/python/python_gil_hooks.hpp>
#include <arcticdb/python/python_write_handlers.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/python/numpy_buffer_holder.hpp>
#include <arcticdb/pipeline/pandas_output_frame.hpp>
#include <arcticdb/arrow/arrow_c_interface.hpp>

namespace arcticdb::version_store {

void register_version_store_common_bindings(py::module& version, BindingScope scope) {
    register_python_gil_hooks();
    register_python_object_tensor_writer();
    bool local_bindings = (scope == BindingScope::LOCAL);
    py::class_<NumpyBufferHolder, std::shared_ptr<NumpyBufferHolder>>(
            version, "NumpyBufferHolder", py::module_local(local_bindings)
    );

    using PandasOutputFrame = arcticdb::pipelines::PandasOutputFrame;
    py::class_<PandasOutputFrame>(version, "PandasOutputFrame", py::module_local(local_bindings))
            .def("extract_pandas_columns",
                 [](PandasOutputFrame& self) { return python_util::extract_pandas_columns(self); });

    py::class_<ArrowOutputFrame, std::shared_ptr<ArrowOutputFrame>>(
            version, "ArrowOutputFrame", py::module_local(local_bindings)
    )
            .def("extract_record_batches", &ArrowOutputFrame::extract_record_batches)
            .def_readonly("output_format", &ArrowOutputFrame::output_format_);
}

} // namespace arcticdb::version_store
