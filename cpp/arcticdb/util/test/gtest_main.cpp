/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/python/python_gil_hooks.hpp>
#include <arcticdb/python/python_write_handlers.hpp>
#include <arcticdb/util/global_lifetimes.hpp>
#include <arcticdb/util/test/gtest_shard_config.hpp>
#include <pybind11/pybind11.h> // Must not directly include Python.h on Windows

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    arcticdb::test::configure_sharded_test_threadpools();
    Py_Initialize();
    arcticdb::register_python_gil_hooks();
    arcticdb::register_python_object_tensor_writer();
    auto res = RUN_ALL_TESTS();
    arcticdb::shutdown_globals();
    Py_Finalize();
    return res;
}
