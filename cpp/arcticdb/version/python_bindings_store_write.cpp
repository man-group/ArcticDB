/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/python_bindings.hpp>

#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <arcticdb/python/adapt_read_dataframe.hpp>
#include <arcticdb/python/python_to_tensor_frame.hpp>
#include <arcticdb/util/pybind_mutex.hpp>
#include <arcticdb/version/version_store_api.hpp>

namespace arcticdb::version_store {

void register_version_store_write_bindings(py::class_<PythonVersionStore>& cls) {
    cls.def(py::init([](const std::shared_ptr<storage::Library>& library, const std::optional<std::string>&) {
                return PythonVersionStore(library);
            }),
            py::arg("library"),
            py::arg("license_key") = std::nullopt)
            .def("write_partitioned_dataframe",
                 &PythonVersionStore::write_partitioned_dataframe,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Write a dataframe to the store")
            .def("delete_snapshot",
                 &PythonVersionStore::delete_snapshot,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete snapshot from store")
            .def("delete",
                 &PythonVersionStore::delete_all_versions,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete all versions of the given symbol")
            .def("delete_range",
                 &PythonVersionStore::delete_range,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete the date range from the symbol")
            .def("delete_version",
                 &PythonVersionStore::delete_version,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete specific version of the given symbol")
            .def("delete_versions",
                 &PythonVersionStore::delete_versions,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete specific versions of the given symbol")
            .def("batch_delete",
                 &PythonVersionStore::batch_delete,
                 py::arg("stream_ids"),
                 py::arg("version_ids"),
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete specific versions of the given symbols")
            .def("prune_previous_versions",
                 &PythonVersionStore::prune_previous_versions,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete all but the latest version of the given symbol")
            .def("sort_index",
                 &PythonVersionStore::sort_index,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Sort the index of a time series whose segments are internally sorted")
            .def("append",
                 &PythonVersionStore::append,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Append a dataframe to the most recent version")
            .def("merge",
                 &PythonVersionStore::merge,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Merge a dataframe into the most recent version")
            .def("append_incomplete",
                 &PythonVersionStore::append_incomplete,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Append a partial dataframe to the most recent version")
            .def("write_parallel",
                 &PythonVersionStore::write_parallel,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Append to a symbol in parallel")
            .def("write_metadata",
                 &PythonVersionStore::write_metadata,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Create a new version with new metadata and data from the last version")
            .def("create_column_stats_version",
                 &PythonVersionStore::create_column_stats_version,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Create column stats",
                 py::arg("stream_id"),
                 py::arg("version_query"),
                 py::arg("read_query"))
            .def("drop_column_stats_version",
                 &PythonVersionStore::drop_column_stats_version,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Drop column stats")
            .def(
                    "read_column_stats_version",
                    [&](PythonVersionStore& v, const StreamId& sid, const VersionQuery& version_query) {
                        auto handler_data = TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::PANDAS);
                        return adapt_read_df(
                                v.read_column_stats_version(sid, version_query, handler_data), &handler_data
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Read the column stats"
            )
            .def("get_column_stats_info_version",
                 &PythonVersionStore::get_column_stats_info_version,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get info about column stats")
            .def("remove_incomplete",
                 &PythonVersionStore::remove_incomplete,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete incomplete segments for a symbol, or the APPEND_DATA keys named by the given stage results")
            .def(
                    "remove_incompletes",
                    [&](PythonVersionStore& v,
                        const std::unordered_set<StreamId>& sids,
                        const std::string& common_prefix) { return v.remove_incompletes(sids, common_prefix); },
                    py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                    "Remove several incomplete segments"
            )
            .def("compact_incomplete",
                 &PythonVersionStore::compact_incomplete,
                 py::arg("stream_id"),
                 py::arg("append"),
                 py::arg("convert_int_to_float"),
                 py::arg("via_iteration") = true,
                 py::arg("user_meta") = std::nullopt,
                 py::arg("prune_previous_versions") = false,
                 py::arg("validate_index") = false,
                 py::arg("delete_staged_data_on_failure") = false,
                 py::kw_only(),
                 py::arg("stage_results") = std::nullopt,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Compact incomplete segments")
            .def("sort_merge",
                 &PythonVersionStore::sort_merge,
                 py::arg("stream_id"),
                 py::arg("user_meta") = std::nullopt,
                 py::arg("append") = false,
                 py::arg("prune_previous_versions") = false,
                 py::arg("delete_staged_data_on_failure") = false,
                 py::kw_only(),
                 py::arg("stage_results") = std::nullopt,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "sort_merge will sort and merge incomplete segments. The segments do not have to be ordered - "
                 "incomplete segments can contain interleaved time periods but the final result will be fully ordered")
            .def("compact_library",
                 &PythonVersionStore::compact_library,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Compact the whole library wherever necessary")
            .def("_compact_data_explain_plan",
                 &PythonVersionStore::compact_data_explain_plan,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Calculates what the new row-slice distribution would be after calling compact_data")
            .def("_compact_data",
                 &PythonVersionStore::compact_data,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Compact data segments")
            .def("_batch_compact_data",
                 &PythonVersionStore::batch_compact_data,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Compact data segments for multiple symbols")
            .def("is_symbol_fragmented",
                 &PythonVersionStore::is_symbol_fragmented,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Check if there are enough small data segments which can be compacted")
            .def("defragment_symbol_data",
                 &PythonVersionStore::defragment_symbol_data,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Compact small data segments into larger data segments")
            .def("get_incomplete_symbols",
                 &PythonVersionStore::get_incomplete_symbols,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get all the symbols that have incomplete entries")
            .def("get_incomplete_refs",
                 &PythonVersionStore::get_incomplete_refs,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Get all the symbols that have incomplete entries")
            .def("get_active_incomplete_refs",
                 &PythonVersionStore::get_active_incomplete_refs,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Get all the symbols that have incomplete entries and some appended data")
            .def("update",
                 &PythonVersionStore::update,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Update the most recent version of a dataframe")
            .def("indexes_sorted",
                 &PythonVersionStore::indexes_sorted,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Returns the sorted indexes of a symbol")
            .def("verify_snapshot",
                 &PythonVersionStore::verify_snapshot,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Validate the snapshot name and raise if it fails")
            .def("snapshot",
                 &PythonVersionStore::snapshot,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Create a snapshot")
            .def("list_snapshots",
                 &PythonVersionStore::list_snapshots,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "List all snapshots")
            .def("add_to_snapshot",
                 &PythonVersionStore::add_to_snapshot,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Add an item to a snapshot")
            .def("remove_from_snapshot",
                 &PythonVersionStore::remove_from_snapshot,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Remove an item from a snapshot")
            .def("clear",
                 &PythonVersionStore::clear,
                 py::arg("continue_on_error") = true,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Delete everything. Don't use this unless you want to delete everything")
            .def("empty",
                 &PythonVersionStore::empty,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Deprecated - prefer is_empty_excluding_key_types. Returns True "
                 "if there are no keys other than those of the excluded types in "
                 "the library, and False otherwise")
            .def("is_empty_excluding_key_types",
                 &PythonVersionStore::is_empty_excluding_key_types,
                 py::arg("excluded_key_types"),
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Returns True if there are no keys other than those of the "
                 "excluded types in the library, and False otherwise")
            .def("force_delete_symbol",
                 &PythonVersionStore::force_delete_symbol,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Delete everything. Don't use this unless you want to delete everything")
            .def("_get_all_tombstoned_versions",
                 &PythonVersionStore::get_all_tombstoned_versions,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Get a list of all the versions for a symbol which are tombstoned")
            .def("delete_storage",
                 &PythonVersionStore::delete_storage,
                 py::arg("continue_on_error") = true,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Delete everything. Don't use this unless you want to delete everything")
            .def("batch_dedup_ratios",
                 &PythonVersionStore::batch_dedup_ratios,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Report amount of data, whose segments are shared with earlier versions")
            .def("write_versioned_dataframe",
                 &PythonVersionStore::write_versioned_dataframe,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Write the most recent version of this dataframe to the store")
            .def("_test_write_versioned_segment",
                 &PythonVersionStore::test_write_versioned_segment,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Write the most recent version of this segment to the store")
            .def("write_versioned_composite_data",
                 &PythonVersionStore::write_versioned_composite_data,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Allows the user to write multiple dataframes in a batch with one version entity")
            .def("write_dataframe_specific_version",
                 &PythonVersionStore::write_dataframe_specific_version,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Write a specific  version of this dataframe to the store");
}

} // namespace arcticdb::version_store
