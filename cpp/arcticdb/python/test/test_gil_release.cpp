/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/column_store/memory_segment.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/python/python_gil_hooks.hpp>
#include <arcticdb/python/python_write_handlers.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/gil_release.hpp>
#include <arcticdb/util/pybind_mutex.hpp>
#include <arcticdb/version/version_store_api.hpp>

#include <folly/ScopeGuard.h>
#include <pybind11/pybind11.h>

#include <array>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>

namespace py = pybind11;

namespace {

void assert_scoped_gil_release_works() {
    ASSERT_NE(PyGILState_Check(), 0);
    {
        arcticdb::ScopedGilRelease release;
        ASSERT_EQ(PyGILState_Check(), 0);

        auto worker = std::async(std::launch::async, [] {
            py::gil_scoped_acquire acquire;
            return PyGILState_Check() != 0;
        });
        ASSERT_EQ(worker.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        EXPECT_TRUE(worker.get());
    }
    EXPECT_NE(PyGILState_Check(), 0);
}

} // namespace

TEST(ScopedGilRelease, ReleasesAndRestoresGilWhenHeld) { assert_scoped_gil_release_works(); }

TEST(ScopedGilRelease, NestedReleaseIsReentrant) {
    ASSERT_NE(PyGILState_Check(), 0);
    {
        arcticdb::ScopedGilRelease outer;
        EXPECT_EQ(PyGILState_Check(), 0);
        {
            arcticdb::ScopedGilRelease inner;
            EXPECT_EQ(PyGILState_Check(), 0);
        }
        EXPECT_EQ(PyGILState_Check(), 0);
    }
    EXPECT_NE(PyGILState_Check(), 0);
}

TEST(ScopedGilRelease, NoOpWhenGilNotHeld) {
    ASSERT_NE(PyGILState_Check(), 0);
    auto worker = std::async(std::launch::async, [] {
        const int before = PyGILState_Check();
        int inside = -1;
        {
            arcticdb::ScopedGilRelease release;
            inside = PyGILState_Check();
        }
        const int after = PyGILState_Check();
        return before == 0 && inside == 0 && after == 0;
    });
    ASSERT_EQ(worker.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_TRUE(worker.get());
    EXPECT_NE(PyGILState_Check(), 0);
}

TEST(ScopedGilRelease, RestoresGilOnException) {
    ASSERT_NE(PyGILState_Check(), 0);
    EXPECT_THROW(
            {
                arcticdb::ScopedGilRelease release;
                EXPECT_EQ(PyGILState_Check(), 0);
                throw std::runtime_error("test");
            },
            std::runtime_error
    );
    EXPECT_NE(PyGILState_Check(), 0);
}

TEST(ScopedGilRelease, NoOpWhenHooksUnregistered) {
    const auto* prev = arcticdb::register_gil_release_hooks(nullptr);
    SCOPE_EXIT { arcticdb::register_gil_release_hooks(prev); };
    ASSERT_NE(PyGILState_Check(), 0);
    {
        arcticdb::ScopedGilRelease release;
        EXPECT_NE(PyGILState_Check(), 0);
    }
    EXPECT_NE(PyGILState_Check(), 0);
}

TEST(ScopedGilRelease, RegisterPythonGilHooksInstallsHooks) {
    const auto* prev = arcticdb::register_gil_release_hooks(nullptr);
    SCOPE_EXIT { arcticdb::register_gil_release_hooks(prev); };
    ASSERT_EQ(arcticdb::get_gil_release_hooks(), nullptr);

    arcticdb::register_python_gil_hooks();
    ASSERT_NE(arcticdb::get_gil_release_hooks(), nullptr);

    assert_scoped_gil_release_works();
}

TEST(ScopedGilRelease, PythonVersionStoreConstructorInstallsPythonHooks) {
    const auto* prev_gil = arcticdb::register_gil_release_hooks(nullptr);
    SCOPE_EXIT { arcticdb::register_gil_release_hooks(prev_gil); };
    const auto prev_writer = arcticdb::register_object_tensor_writer(nullptr);
    SCOPE_EXIT { arcticdb::register_object_tensor_writer(prev_writer); };

    ASSERT_EQ(arcticdb::get_gil_release_hooks(), nullptr);

    arcticdb::version_store::PythonVersionStore store(std::make_shared<arcticdb::InMemoryStore>());
    EXPECT_NE(arcticdb::get_gil_release_hooks(), nullptr);
    EXPECT_NE(arcticdb::register_object_tensor_writer(prev_writer), nullptr);
    assert_scoped_gil_release_works();
}

TEST(ScopedGilRelease, SingleThreadMutexHolderReleasesGilWhileContended) {
    ASSERT_NE(PyGILState_Check(), 0);
    std::optional<SingleThreadMutexHolder> outer;
    outer.emplace();

    {
        arcticdb::ScopedGilRelease release;
        ASSERT_EQ(PyGILState_Check(), 0);

        std::promise<void> worker_acquired_gil;
        auto contender = std::async(std::launch::async, [&worker_acquired_gil] {
            py::gil_scoped_acquire gil;
            worker_acquired_gil.set_value();
            SingleThreadMutexHolder inner;
            return PyGILState_Check() != 0;
        });
        std::future<bool> gil_probe;
        // Declared after contender/gil_probe inside ScopedGilRelease so any early return unlocks
        // outer before ~gil_probe() and ~contender() join while the GIL is still released.
        SCOPE_EXIT { outer.reset(); };

        ASSERT_EQ(worker_acquired_gil.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);

        gil_probe = std::async(std::launch::async, [] {
            py::gil_scoped_acquire gil;
            return PyGILState_Check() != 0;
        });
        const auto probe_status = gil_probe.wait_for(std::chrono::seconds(2));
        outer.reset();
        ASSERT_EQ(probe_status, std::future_status::ready);
        EXPECT_TRUE(gil_probe.get());

        ASSERT_EQ(contender.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        EXPECT_TRUE(contender.get());
    }
    EXPECT_NE(PyGILState_Check(), 0);
}

TEST(ObjectTensorWriter, RealPythonWriterHandlesStridedStringsAndBools) {
    ASSERT_NE(PyGILState_Check(), 0);
    const auto prev_writer = arcticdb::register_object_tensor_writer(nullptr);
    SCOPE_EXIT { arcticdb::register_object_tensor_writer(prev_writer); };
    arcticdb::register_python_object_tensor_writer();

    auto desc = arcticdb::stream::TimeseriesIndex::default_index().create_stream_descriptor(
            arcticdb::NumericId{1},
            {
                    arcticdb::scalar_field(arcticdb::DataType::UTF_DYNAMIC64, "str_col"),
                    arcticdb::scalar_field(arcticdb::DataType::UTF_DYNAMIC64, "str_slice"),
                    arcticdb::scalar_field(arcticdb::DataType::BOOL_OBJECT8, "bool_contig"),
                    arcticdb::scalar_field(arcticdb::DataType::BOOL_OBJECT8, "bool_strided"),
            }
    );
    arcticdb::SegmentInMemory seg(std::move(desc), 3, arcticdb::AllocationType::DYNAMIC, arcticdb::Sparsity::PERMITTED);
    seg.init_column_map();

    const py::str s0("alpha"), s1("skip1"), s2("beta"), s3("skip2"), s4("gamma");
    std::array<PyObject*, 5> raw_strs{s0.ptr(), s1.ptr(), s2.ptr(), s3.ptr(), s4.ptr()};
    const arcticdb::shape_t str_shape = 3;
    const arcticdb::stride_t str_stride = 2 * static_cast<arcticdb::stride_t>(sizeof(PyObject*));
    const arcticdb::entity::NativeTensor str_tensor{
            static_cast<int64_t>(str_shape * sizeof(PyObject*)),
            1,
            &str_stride,
            &str_shape,
            arcticdb::DataType::UTF_DYNAMIC64,
            static_cast<int64_t>(sizeof(PyObject*)),
            raw_strs.data(),
            1
    };

    const auto str_col_idx = seg.column_index("str_col").value();
    arcticdb::write_object_tensor(
            {arcticdb::TypeDescriptor{arcticdb::DataType::UTF_DYNAMIC64, arcticdb::Dimension::Dim0},
             str_tensor,
             seg,
             str_col_idx,
             3,
             0,
             "str_col"}
    );
    const auto* offsets =
            reinterpret_cast<const arcticdb::entity::position_t*>(seg.column(str_col_idx).buffer().data());
    EXPECT_EQ(seg.string_pool().get_view(offsets[0]), std::string_view("alpha"));
    EXPECT_EQ(seg.string_pool().get_view(offsets[1]), std::string_view("beta"));
    EXPECT_EQ(seg.string_pool().get_view(offsets[2]), std::string_view("gamma"));

    const auto str_slice_idx = seg.column_index("str_slice").value();
    arcticdb::write_object_tensor(
            {arcticdb::TypeDescriptor{arcticdb::DataType::UTF_DYNAMIC64, arcticdb::Dimension::Dim0},
             str_tensor,
             seg,
             str_slice_idx,
             2,
             1,
             "str_slice"}
    );
    const auto* slice_offsets =
            reinterpret_cast<const arcticdb::entity::position_t*>(seg.column(str_slice_idx).buffer().data());
    EXPECT_EQ(seg.string_pool().get_view(slice_offsets[0]), std::string_view("beta"));
    EXPECT_EQ(seg.string_pool().get_view(slice_offsets[1]), std::string_view("gamma"));

    auto check_bool_write = [&](std::string_view col_name,
                                PyObject** raw_data,
                                arcticdb::stride_t stride,
                                uint8_t expected_first,
                                uint8_t expected_second) {
        const arcticdb::shape_t shape = 3;
        const arcticdb::entity::NativeTensor tensor{
                static_cast<int64_t>(shape * sizeof(PyObject*)),
                1,
                &stride,
                &shape,
                arcticdb::DataType::BOOL_OBJECT8,
                static_cast<int64_t>(sizeof(PyObject*)),
                raw_data,
                1
        };
        const auto col_idx = seg.column_index(col_name).value();
        arcticdb::write_object_tensor(
                {arcticdb::TypeDescriptor{arcticdb::DataType::BOOL_OBJECT8, arcticdb::Dimension::Dim0},
                 tensor,
                 seg,
                 col_idx,
                 3,
                 0,
                 col_name}
        );
        const auto& col = seg.column(col_idx);
        ASSERT_TRUE(col.opt_sparse_map().has_value());
        EXPECT_EQ(col.sparse_map().count(), 2u);
        EXPECT_TRUE(col.sparse_map().test(0));
        EXPECT_FALSE(col.sparse_map().test(1));
        EXPECT_TRUE(col.sparse_map().test(2));
        const auto* vals = col.buffer().ptr_cast<uint8_t>(0u, 2u);
        EXPECT_EQ(vals[0], expected_first);
        EXPECT_EQ(vals[1], expected_second);
    };

    std::array<PyObject*, 3> contig_bools{Py_True, Py_None, Py_False};
    check_bool_write("bool_contig", contig_bools.data(), static_cast<arcticdb::stride_t>(sizeof(PyObject*)), 1u, 0u);

    std::array<PyObject*, 5> strided_bools{Py_False, Py_True, Py_None, Py_False, Py_True};
    check_bool_write(
            "bool_strided", strided_bools.data(), 2 * static_cast<arcticdb::stride_t>(sizeof(PyObject*)), 0u, 1u
    );
}
