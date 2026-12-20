/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <any>
#include <memory>

#include <pybind11/pybind11.h>

#include <arcticdb/entity/types.hpp>
#include <arcticdb/python/python_handlers.hpp>
#include <arcticdb/util/error_code.hpp>

namespace py = pybind11;

namespace arcticdb::version_store {

class PythonVersionStore;

// Arrow handlers do not use handler data, so pandas handler data serves every output format, including batches and
// OutputFormat.AUTO reads whose frames differ in format
inline std::shared_ptr<std::any> make_handler_data() {
    return std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::PANDAS));
}

void register_bindings(py::module& m, py::exception<arcticdb::ArcticException>& base_exception);
void register_query_bindings(py::module& version);
void register_version_store_write_bindings(py::class_<PythonVersionStore>& cls);
void register_version_store_read_bindings(py::class_<PythonVersionStore>& cls);

} // namespace arcticdb::version_store
