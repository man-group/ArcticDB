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

#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/streaming_read_generator.hpp>
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/python/adapt_read_dataframe.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/util/error_code.hpp>
#include <arcticdb/util/pybind_mutex.hpp>
#include <arcticdb/version/version_store_api.hpp>

namespace arcticdb::version_store {

void register_version_store_read_bindings(py::class_<PythonVersionStore>& cls) {
    using PandasOutputFrame = arcticdb::pipelines::PandasOutputFrame;
    cls.def(
               "read_dataframe_version",
               [&](PythonVersionStore& v,
                   const StreamId& sid,
                   const VersionQuery& version_query,
                   const std::shared_ptr<ReadQuery>& read_query,
                   const ReadOptions& read_options) {
                   auto handler_data = make_handler_data();
                   return adapt_read_df(
                           v.read_dataframe_version(sid, version_query, read_query, read_options, handler_data),
                           handler_data.get()
                   );
               },
               py::call_guard<SingleThreadMutexHolder>(),
               "Read the specified version of the dataframe from the store"
    )
            .def(
                    "_read_streaming",
                    [&](PythonVersionStore& v,
                        const StreamId& stream_id,
                        const VersionQuery& version_query,
                        const std::shared_ptr<ReadQuery>& read_query,
                        const ReadOptions& read_options,
                        std::optional<uint64_t>
                                prefetch_rows) {
                        // Streaming reads only output Arrow
                        auto handler_data = std::make_shared<std::any>(
                                TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::ARROW)
                        );
                        return v.read_streaming(
                                stream_id, version_query, read_query, read_options, prefetch_rows, handler_data
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Create a generator for reading the specific symbol-version pair one row-slice at a time"
            )
            .def("_read_modify_write",
                 &PythonVersionStore::read_modify_write,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Read, modify and write the specified version for the dataframe (experimental)")
            .def(
                    "read_index",
                    [&](PythonVersionStore& v, const StreamId& sid, const VersionQuery& version_query) {
                        constexpr OutputFormat output_format = OutputFormat::PANDAS;
                        auto handler_data = TypeHandlerRegistry::instance()->get_handler_data(output_format);
                        return adapt_read_df(
                                v.read_index(sid, version_query, output_format, handler_data), &handler_data
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Read the most recent dataframe from the store"
            )
            .def("get_update_time",
                 &PythonVersionStore::get_update_time,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get the most recent update time for the stream ids")
            .def("get_update_times",
                 &PythonVersionStore::get_update_times,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get the most recent update time for a list of stream ids")
            .def("scan_object_sizes",
                 &PythonVersionStore::scan_object_sizes,
                 py::arg("on_failure") = OnScanFailure::Raise,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Scan the compressed sizes of all objects in the library. With on_failure=OnScanFailure.SKIP, a "
                 "key type that cannot be listed is left out of the result rather than failing the whole scan.")
            .def("scan_object_sizes_by_stream",
                 &PythonVersionStore::scan_object_sizes_by_stream,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Scan the compressed sizes of all objects in the library, grouped by stream ID and KeyType.")
            .def("scan_object_sizes_for_stream",
                 &PythonVersionStore::scan_object_sizes_for_stream,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Scan the compressed sizes of the given symbol.")
            .def("find_version",
                 &PythonVersionStore::get_version_to_read,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Check if a specific stream has been written to previously")
            .def("list_streams",
                 &PythonVersionStore::list_streams,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "List all the stream ids that have been written")
            .def("compact_symbol_list",
                 &PythonVersionStore::compact_symbol_list,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Compacts the symbol list cache into a single key in the storage")
            .def("read_metadata",
                 &PythonVersionStore::read_metadata,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Get back the metadata and version info for a symbol.")
            .def("flush_version_map",
                 &PythonVersionStore::flush_version_map,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Flush the version cache")
            .def("read_descriptor",
                 &PythonVersionStore::read_descriptor,
                 py::arg("stream_id"),
                 py::arg("version_query"),
                 py::arg("include_index_segment") = false,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get back the descriptor for a symbol.")
            .def("batch_read_descriptor",
                 &PythonVersionStore::batch_read_descriptor,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Get back the descriptor of a list of symbols.")
            .def(
                    "restore_version",
                    [&](PythonVersionStore& v, const StreamId& sid, const VersionQuery& version_query) {
                        auto [vit, tsd] = [&] {
                            py::gil_scoped_release release_gil;
                            return v.restore_version(sid, version_query);
                        }();
                        const auto& tsd_proto = tsd.proto();
                        ReadResult res{
                                vit,
                                PandasOutputFrame{SegmentInMemory{tsd.as_stream_descriptor()}},
                                tsd_proto.normalization(),
                                tsd_proto.user_meta(),
                                tsd_proto.multi_key_meta(),
                                {},
                                tsd.sorted(),
                        };
                        return adapt_read_df(std::move(res), nullptr);
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Restore a previous version of a symbol."
            )
            .def("check_ref_key",
                 &PythonVersionStore::check_ref_key,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Fix reference keys.")
            .def("dump_versions",
                 &PythonVersionStore::dump_versions,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Dump version data.")
            .def("_set_validate_version_map",
                 &PythonVersionStore::_test_set_validate_version_map,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Validate the version map.")
            .def("_clear_symbol_list_keys",
                 &PythonVersionStore::_clear_symbol_list_keys,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Delete all ref keys of type SYMBOL_LIST.")
            .def("reload_symbol_list",
                 &PythonVersionStore::reload_symbol_list,
                 py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                 "Regenerate symbol list for library.")
            .def("write_partitioned_dataframe",
                 &PythonVersionStore::write_partitioned_dataframe,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Write a dataframe and partition it into sub symbols using partition key")
            .def("fix_ref_key",
                 &PythonVersionStore::fix_ref_key,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Fix reference keys.")
            .def("remove_and_rewrite_version_keys",
                 &PythonVersionStore::remove_and_rewrite_version_keys,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Remove all version keys and rewrite all indexes - useful in case a version has been tombstoned but "
                 "not deleted")
            .def("force_release_lock",
                 &PythonVersionStore::force_release_lock,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Force release a lock.")
            .def(
                    "batch_read",
                    [&](PythonVersionStore& v,
                        const std::vector<StreamId>& stream_ids,
                        const std::vector<VersionQuery>& version_queries,
                        std::vector<std::shared_ptr<ReadQuery>>& read_queries,
                        const BatchReadOptions& batch_read_options) {
                        auto handler_data = make_handler_data();
                        return python_util::adapt_read_dfs(
                                v.batch_read(
                                        stream_ids, version_queries, read_queries, batch_read_options, handler_data
                                ),
                                handler_data.get()
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Read a dataframe from the store"
            )
            .def(
                    "batch_read_and_join",
                    [&](PythonVersionStore& v,
                        std::vector<StreamId>
                                stream_ids,
                        std::vector<VersionQuery>
                                version_queries,
                        std::vector<std::shared_ptr<ReadQuery>>& read_queries,
                        const ReadOptions& read_options,
                        std::vector<ClauseVariant>
                                clauses) {
                        user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                                !clauses.empty(), "batch_read_and_join called with no clauses"
                        );
                        std::vector<std::shared_ptr<Clause>> _clauses;
                        bool first_clause{true};
                        for (auto&& clause : clauses) {
                            util::variant_match(clause, [&](auto&& clause) {
                                if (first_clause) {
                                    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                                            clause->clause_info().multi_symbol_,
                                            "Single-symbol clause cannot be used to join multiple symbols together"
                                    );
                                    first_clause = false;
                                } else {
                                    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                                            !clause->clause_info().multi_symbol_,
                                            "Multi-symbol clause cannot be used on a single symbol"
                                    );
                                }
                                _clauses.emplace_back(std::make_shared<Clause>(*std::forward<decltype(clause)>(clause))
                                );
                            });
                        }
                        auto handler_data = make_handler_data();
                        return adapt_read_df(
                                v.batch_read_and_join(
                                        std::make_shared<std::vector<StreamId>>(std::move(stream_ids)),
                                        std::make_shared<std::vector<VersionQuery>>(std::move(version_queries)),
                                        read_queries,
                                        read_options,
                                        std::move(_clauses),
                                        handler_data
                                ),
                                handler_data.get()
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Join multiple symbols from the store"
            )
            .def("batch_write",
                 &PythonVersionStore::batch_write,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Batch write latest versions of multiple symbols.")
            .def("batch_read_metadata",
                 &PythonVersionStore::batch_read_metadata,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Batch read the metadata of a list of symbols for the latest version")
            .def("batch_write_metadata",
                 &PythonVersionStore::batch_write_metadata,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Batch write the metadata of a list of symbols")
            .def("batch_append",
                 &PythonVersionStore::batch_append,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Batch append to a list of symbols")
            .def("batch_update",
                 &PythonVersionStore::batch_update,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Batch update a list of symbols")
            .def(
                    "batch_restore_version",
                    [&](PythonVersionStore& v,
                        const std::vector<StreamId>& ids,
                        const std::vector<VersionQuery>& version_queries) {
                        auto results = [&] {
                            py::gil_scoped_release release_gil;
                            return v.batch_restore_version(ids, version_queries);
                        }();
                        std::vector<std::variant<ReadResult, DataError>> output;
                        output.reserve(results.size());
                        for (auto& [vit, tsd] : results) {
                            const auto& tsd_proto = tsd.proto();
                            ReadResult res{
                                    vit,
                                    PandasOutputFrame{SegmentInMemory{tsd.as_stream_descriptor()}},
                                    tsd_proto.normalization(),
                                    tsd_proto.user_meta(),
                                    tsd_proto.multi_key_meta(),
                                    {},
                                    tsd.sorted(),
                            };
                            output.emplace_back(std::move(res));
                        }
                        return python_util::adapt_read_dfs(std::move(output), nullptr);
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Batch restore a group of versions to the versions indicated"
            )
            .def(
                    "list_versions",
                    [](PythonVersionStore& v,
                       const std::optional<StreamId>& s_id,
                       const std::optional<SnapshotId>& snap_id,
                       bool latest_only,
                       bool skip_snapshots) { return v.list_versions(s_id, snap_id, latest_only, skip_snapshots); },
                    py::call_guard<SingleThreadMutexHolder, py::gil_scoped_release>(),
                    "List all the version ids for this store."
            )
            .def("_compact_version_map",
                 &PythonVersionStore::_compact_version_map,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Compact the version map contents for a given symbol")
            .def("get_storage_lock",
                 &PythonVersionStore::get_storage_lock,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Get a coarse-grained storage lock in the library")
            .def("list_incompletes",
                 &PythonVersionStore::list_incompletes,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "List incomplete chunks for stream id")
            .def("_get_version_history",
                 &PythonVersionStore::get_version_history,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Returns a list of index and tombstone keys in chronological order")
            .def("latest_timestamp",
                 &PythonVersionStore::latest_timestamp,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Returns latest timestamp of a symbol")
            .def("get_store_current_timestamp_for_tests",
                 &PythonVersionStore::get_store_current_timestamp_for_tests,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "For testing purposes only")
            .def(
                    "trim",
                    [](ARCTICDB_UNUSED PythonVersionStore& v) { Allocator::instance()->trim(); },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Call trim on the native store's underlining memory allocator"
            )
            .def("_rename_columns_arrow_compat",
                 &PythonVersionStore::rename_columns_arrow_compat,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "Rename indexes and columns for compatability with valid Arrow schema")
            .def_static("reuse_storage_for_testing", [](PythonVersionStore& from, PythonVersionStore& to) {
                to._test_set_store(from._test_get_store());
            });
}

} // namespace arcticdb::version_store
