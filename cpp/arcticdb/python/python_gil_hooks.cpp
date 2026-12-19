/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/python/python_gil_hooks.hpp>
#include <arcticdb/util/gil_release.hpp>

#include <pybind11/pybind11.h>

#include <cstddef>
#include <new>

namespace arcticdb {

namespace {

static_assert(
        sizeof(pybind11::gil_scoped_release) <= kGilReleaseStorageSize &&
        alignof(pybind11::gil_scoped_release) <= alignof(std::max_align_t)
);

bool release_python_gil(void* storage, std::size_t size) {
    if (size < sizeof(pybind11::gil_scoped_release) || !Py_IsInitialized() || !PyGILState_Check()) {
        return false;
    }
    new (storage) pybind11::gil_scoped_release();
    return true;
}

void restore_python_gil(void* storage) noexcept {
    std::launder(static_cast<pybind11::gil_scoped_release*>(storage))->~gil_scoped_release();
}

const GilReleaseHooks kPythonGilHooks{&release_python_gil, &restore_python_gil};

} // namespace

void register_python_gil_hooks() noexcept { register_gil_release_hooks(&kPythonGilHooks); }

} // namespace arcticdb
