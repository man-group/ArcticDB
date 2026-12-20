/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/python_bindings.hpp>
#include <arcticdb/util/error_code.hpp>
#include <pybind11/pybind11.h>
#include <pybind11/numpy.h>
#include <pybind11/operators.h>
#include <pybind11/stl.h>
#include <arcticdb/util/pybind_mutex.hpp>
#include <arcticdb/arrow/arrow_schema_utils.hpp>
#include <arcticdb/entity/data_error.hpp>
#include <arcticdb/entity/protobuf_mappings.hpp>
#include <arcticdb/python/python_to_tensor_frame.hpp>
#include <arcticdb/version/version_store_api.hpp>
#include <arcticdb/version/version_constants.hpp>
#include <arcticdb/version/python_bindings_common.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/processing/query_planner.hpp>
#include <arcticdb/pipeline/value_set.hpp>
#include <arcticdb/python/adapt_read_dataframe.hpp>
#include <arcticdb/python/numpy_buffer_holder.hpp>
#include <arcticdb/version/schema_checks.hpp>
#include <arcticdb/storage/key_segment_pair.hpp>
#include <arcticdb/entity/python_bindings_common.hpp>
#include <arcticdb/pipeline/streaming_read_generator.hpp>

namespace arcticdb::version_store {

template<typename T>
static std::shared_ptr<ValueSet> try_make_numeric_value_set(const py::array& value_list) {
    if (!py::isinstance<py::array_t<T>>(value_list)) {
        return nullptr;
    }
    auto arr = value_list.unchecked<T, 1>();
    auto set = std::make_shared<std::unordered_set<T>>();
    set->reserve(static_cast<size_t>(arr.shape(0)));
    for (py::ssize_t i = 0; i < arr.shape(0); ++i) {
        set->insert(arr(i));
    }
    return std::make_shared<ValueSet>(NumericSetType{std::move(set)});
}

template<typename Variant>
struct NumericValueSetBuilder;

template<typename... Ts>
struct NumericValueSetBuilder<std::variant<std::shared_ptr<std::unordered_set<Ts>>...>> {
    static std::shared_ptr<ValueSet> build(const py::array& value_list) {
        std::shared_ptr<ValueSet> result;
        const bool matched = (((result = try_make_numeric_value_set<Ts>(value_list)) != nullptr) || ...);
        if (matched) {
            return result;
        }
        util::raise_rte("Unexpected numpy array type passed to ValueSet constructor");
    }
};

void register_bindings(py::module& version, py::exception<arcticdb::ArcticException>&) {
    // Useful for enterprise
    auto constants = version.def_submodule("constants", "Reserved stream id constants used by ArcticDB");
    constants.attr("WRITE_VERSION_ID") = py::str(WriteVersionId);
    constants.attr("TOMBSTONE_VERSION_ID") = py::str(TombstoneVersionId);
    constants.attr("TOMBSTONE_ALL_VERSION_ID") = py::str(TombstoneAllVersionId);
    constants.attr("CREATE_SNAPSHOT_ID") = py::str(CreateSnapshotId);
    constants.attr("DELETE_SNAPSHOT_ID") = py::str(DeleteSnapshotId);
    constants.attr("LAST_SYNC_ID") = py::str(LastSyncId);
    constants.attr("LAST_BACKUP_ID") = py::str(LastBackupId);
    constants.attr("LAST_BACKGROUND_DELETION_ID") = py::str(LastBackgroundDeletionId);
    constants.attr("FAILED_TARGET_ID") = py::str(FailedTargetId);
    constants.attr("STORAGE_LOG_ID") = py::str(StorageLogId);
    constants.attr("FAILED_STORAGE_LOG_ID") = py::str(FailedStorageLogId);
    constants.attr("RECREATE_SYMBOL_ID") = py::str(RecreateSymbolId);
    constants.attr("REFRESH_SYMBOL_ID") = py::str(RefreshSymbolId);

    entity::apy::register_common_entity_bindings(version, arcticdb::BindingScope::GLOBAL);

    py::class_<Value, std::shared_ptr<Value>>(version, "ValueType").def(py::init());

    version.def("ValueBool", &construct_value<bool>);
    version.def("ValueUint8", &construct_value<uint8_t>);
    version.def("ValueUint16", &construct_value<uint16_t>);
    version.def("ValueUint32", &construct_value<uint32_t>);
    version.def("ValueUint64", &construct_value<uint64_t>);
    version.def("ValueInt8", &construct_value<int8_t>);
    version.def("ValueInt16", &construct_value<int16_t>);
    version.def("ValueInt32", &construct_value<int32_t>);
    version.def("ValueInt64", &construct_value<int64_t>);
    version.def("ValueFloat32", &construct_value<float>);
    version.def("ValueFloat64", &construct_value<double>);
    version.def("ValueTimestamp", &construct_timestamp_value);

    version.def("Value", &construct_value<uint8_t>);
    version.def("Value", &construct_value<uint16_t>);
    version.def("Value", &construct_value<uint32_t>);
    version.def("Value", &construct_value<uint64_t>);
    version.def("Value", &construct_value<int8_t>);
    version.def("Value", &construct_value<int16_t>);
    version.def("Value", &construct_value<int32_t>);
    version.def("Value", &construct_value<int64_t>);
    version.def("Value", &construct_value<float>);
    version.def("Value", &construct_value<double>);
    version.def("Value", &construct_string_value);

    py::enum_<MergeAction>(version, "MergeAction")
            .value("DO_NOTHING", MergeAction::DO_NOTHING)
            .value("UPDATE", MergeAction::UPDATE)
            .value("INSERT", MergeAction::INSERT)
            .export_values();

    py::class_<ValueSet, std::shared_ptr<ValueSet>>(version, "ValueSet")
            .def(py::init([](std::vector<std::string>&& value_list) {
                return std::make_shared<ValueSet>(std::move(value_list));
            }))
            .def(py::init(&NumericValueSetBuilder<NumericSetType>::build));

    py::class_<storage::KeySegmentPair>(version, "KeySegmentPair").def(py::init<>());

    py::class_<PreloadedIndexQuery, std::shared_ptr<PreloadedIndexQuery>>(version, "PreloadedIndexQuery")
            .def(py::init<AtomKey, SegmentInMemory, std::shared_ptr<Segment>>(),
                 py::arg("index_key"),
                 py::arg("index_seg"),
                 py::arg("column_stats_seg") = nullptr)
            .def("get_layout",
                 &PreloadedIndexQuery::get_layout,
                 "Return the stored FrameSlice of each data segment, in index order. "
                 "Range ends are exclusive. No storage reads are performed.");

    py::class_<StreamingReadGenerator>(version, "StreamingReadGenerator")
            .def(
                    "read_result",
                    [&](StreamingReadGenerator& self) {
                        auto read_result = [&self]() {
                            py::gil_scoped_release release_gil;
                            return self.read_result();
                        }();
                        return adapt_read_df(std::move(read_result), nullptr);
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Fetch the index key level information (norm meta, user meta, etc)"
            )
            .def(
                    "next",
                    [](StreamingReadGenerator& self) -> py::object {
                        auto opt_read_result = [&self]() {
                            py::gil_scoped_release release_gil;
                            return self.next();
                        }();
                        if (!opt_read_result.has_value()) {
                            return py::none();
                        }
                        return py::make_tuple(
                                std::get<ArrowOutputFrame>(std::move(opt_read_result->frame_data)),
                                python_util::pb_to_python(opt_read_result->norm_meta)
                        );
                    },
                    py::call_guard<SingleThreadMutexHolder>(),
                    "Fetch the next row-slice and its normalization metadata, and possibly trigger reading of more "
                    "from disk"
            )
            .def("in_flight_rows",
                 &StreamingReadGenerator::in_flight_rows,
                 py::call_guard<SingleThreadMutexHolder>(),
                 "The number of rows that have started (but not necessarily finished) being read from disk");

    py::class_<VersionQuery>(version, "PythonVersionStoreVersionQuery")
            .def(py::init())
            .def("set_snap_name", &VersionQuery::set_snap_name)
            .def("set_timestamp", &VersionQuery::set_timestamp)
            .def("set_version", &VersionQuery::set_version)
            .def("set_preloaded_index", &VersionQuery::set_preloaded_index);

    py::enum_<OutputFormat>(version, "InternalOutputFormat")
            .value("PANDAS", OutputFormat::PANDAS)
            .value("ARROW", OutputFormat::ARROW);

    py::enum_<ArrowOutputStringFormat>(version, "InternalArrowOutputStringFormat")
            .value("CATEGORICAL", ArrowOutputStringFormat::CATEGORICAL)
            .value("LARGE_STRING", ArrowOutputStringFormat::LARGE_STRING)
            .value("SMALL_STRING", ArrowOutputStringFormat::SMALL_STRING)
            .value("UNSPECIFIED", ArrowOutputStringFormat::UNSPECIFIED);

    py::enum_<PandasStringFormat>(version, "InternalPandasStringFormat")
            .value("OBJECT", PandasStringFormat::OBJECT)
            .value("ARROW_LARGE_STRING", PandasStringFormat::ARROW_LARGE_STRING)
            .value("OBJECT_WITH_NANS_ONLY", PandasStringFormat::OBJECT_WITH_NANS_ONLY);

    py::enum_<ArrowOutputFormat>(version, "InternalArrowOutputFormat")
            .value("PYARROW", ArrowOutputFormat::PYARROW)
            .value("POLARS", ArrowOutputFormat::POLARS);

    py::class_<PandasOutputConfig>(version, "PandasOutputConfig")
            .def(py::init<>())
            .def(py::init([](PandasStringFormat default_string_format) {
                     return PandasOutputConfig{default_string_format};
                 }),
                 py::arg("default_string_format") = PandasStringFormat::OBJECT);

    py::class_<ArrowOutputConfig>(version, "ArrowOutputConfig")
            .def(py::init<>())
            .def(py::init([](ArrowOutputFormat output_format,
                             ArrowOutputStringFormat default_string_format,
                             std::unordered_map<std::string, ArrowOutputStringFormat>
                                     per_column_string_format) {
                     return ArrowOutputConfig{
                             output_format, default_string_format, std::move(per_column_string_format)
                     };
                 }),
                 py::arg("output_format"),
                 py::arg("default_string_format") = ArrowOutputStringFormat::UNSPECIFIED,
                 py::arg("per_column_string_format") = std::unordered_map<std::string, ArrowOutputStringFormat>{});

    py::class_<AutoOutputConfig>(version, "AutoOutputConfig")
            .def(py::init([](PandasOutputConfig pandas, ArrowOutputConfig arrow) {
                     return AutoOutputConfig{pandas, std::move(arrow)};
                 }),
                 py::arg("pandas"),
                 py::arg("arrow"));

    py::class_<ReadOptions>(version, "PythonVersionStoreReadOptions")
            .def(py::init())
            .def("set_force_strings_to_object", &ReadOptions::set_force_strings_to_object)
            .def("set_dynamic_schema", &ReadOptions::set_dynamic_schema)
            .def("set_allow_sparse", &ReadOptions::set_allow_sparse)
            .def("set_incompletes", &ReadOptions::set_incompletes)
            .def("set_set_tz", &ReadOptions::set_set_tz)
            .def("set_output_config", &ReadOptions::set_output_config)
            .def_property_readonly("incompletes", &ReadOptions::get_incompletes);

    py::class_<BatchReadOptions>(version, "PythonVersionStoreBatchReadOptions")
            .def(py::init([](bool batch_throw_on_error) { return BatchReadOptions(batch_throw_on_error); }))
            .def("set_read_options", &BatchReadOptions::set_read_options)
            .def("set_batch_throw_on_error", &BatchReadOptions::set_batch_throw_on_error)
            .def("at", &BatchReadOptions::at);

    version.def("write_dataframe_to_file", &write_dataframe_to_file);
    version.def(
            "read_dataframe_from_file",
            [](StreamId sid, std::string path, std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options
            ) {
                auto handler_data = make_handler_data();
                return adapt_read_df(
                        read_dataframe_from_file(sid, path, read_query, read_options, handler_data), handler_data.get()
                );
            }
    );

    register_version_store_common_bindings(version, BindingScope::GLOBAL);

    py::class_<RecordBatchData, std::shared_ptr<RecordBatchData>>(version, "RecordBatchData")
            .def(py::init<>())
            .def("array", &RecordBatchData::array)
            .def("schema", &RecordBatchData::schema);

    py::class_<convert::PandasData, std::shared_ptr<convert::PandasData>>(version, "PandasData")
            .def(py::init<
                         std::vector<std::string>&&,
                         std::vector<std::string>&&,
                         std::vector<convert::PandasColumn>&&,
                         std::vector<convert::PandasColumn>&&,
                         SortedValue>(),
                 py::arg("index_names"),
                 py::arg("column_names"),
                 py::arg("index_values"),
                 py::arg("columns_values"),
                 py::arg("sorted"))
            .def_readonly("index_names", &convert::PandasData::index_names)
            .def_readonly("column_names", &convert::PandasData::column_names)
            .def_readonly("index_values", &convert::PandasData::index_values)
            .def_readonly("columns_values", &convert::PandasData::columns_values)
            .def_readonly("sorted", &convert::PandasData::sorted);

    py::enum_<VersionRequestType>(version, "VersionRequestType", R"pbdoc(
        Enum of possible version request types passed to as_of.
    )pbdoc")
            .value("SNAPSHOT", VersionRequestType::SNAPSHOT, R"pbdoc(
            Request the version of the symbol contained in the specified snapshot.
    )pbdoc")
            .value("TIMESTAMP", VersionRequestType::TIMESTAMP, R"pbdoc(
            Request the version of the symbol as it was at the specified timestamp.
    )pbdoc")
            .value("SPECIFIC", VersionRequestType::SPECIFIC, R"pbdoc(
            Request a specific version of the symbol.
    )pbdoc")
            .value("LATEST", VersionRequestType::LATEST, R"pbdoc(
            Request the latest undeleted version of the symbol.
    )pbdoc");

    py::class_<DataError, std::shared_ptr<DataError>>(version, "DataError", R"pbdoc(
        Return value for batch methods which fail in some way.

        Attributes
        ----------
        symbol: str
            Read or modified symbol.
        version_request_type: Optional[VersionRequestType]
            For operations that support as_of, the type of version query provided. `None` otherwise.
        version_request_data: Optional[Union[str, int]]
            For operations that support as_of, the value provided in the version query:
                None - Operation does not support as_of, or latest version was requested
                str - The name of the snapshot provided to as_of
                int - The specific version requested if version_request_type == VersionRequestType::SPECIFIC, or
                      nanoseconds since epoch if version_request_type == VersionRequestType::TIMESTAMP
        error_code: Optional[ErrorCode]
            For the most common error types, the ErrorCode is included here.
            e.g. ErrorCode.E_NO_SUCH_VERSION if the version requested has been deleted
            Please see the Error Messages section of the docs for more detail.
        error_category: Optional[ErrorCategory]
            If error_code is provided, the category is also provided.
            e.g.  ErrorCategory.MISSING_DATA if error_code is ErrorCode.E_NO_SUCH_VERSION
        exception_string: str
            The string associated with the exception that was originally raised.
    )pbdoc")
            .def_property_readonly("symbol", &DataError::symbol)
            .def_property_readonly("version_request_type", &DataError::version_request_type)
            .def_property_readonly("version_request_data", &DataError::version_request_data)
            .def_property_readonly("error_code", &DataError::error_code)
            .def_property_readonly("error_category", &DataError::error_category)
            .def_property_readonly("exception_string", &DataError::exception_string)
            .def("__str__", &DataError::to_string);

    py::class_<storage::KeyNotFoundInStageResultInfo, std::shared_ptr<storage::KeyNotFoundInStageResultInfo>>(
            version, "KeyNotFoundInStageResultInfo", R"pbdoc(
        Internal type. Information about a stage result that failed during staged data finalization, because a key that it refers
        to is not present in storage.

        Attributes
        ----------
        stage_result_index: int
            Index of the stage result that containing a key that was not found, an index in to the stage_results provided to the finalization
            method.
        missing_key: AtomKey
            The key that was in the stage result but missing in storage.
    )pbdoc"
    )
            .def(py::init([](uint64_t stage_result_index, const VariantKey& missing_key) {
                return storage::KeyNotFoundInStageResultInfo(stage_result_index, missing_key);
            }))
            .def_property_readonly("stage_result_index", &storage::KeyNotFoundInStageResultInfo::stage_result_index)
            .def_property_readonly("missing_key", &storage::KeyNotFoundInStageResultInfo::missing_key)
            .def("__repr__", &storage::KeyNotFoundInStageResultInfo::to_string)
            .def("__str__", &storage::KeyNotFoundInStageResultInfo::to_string)
            .def(py::self == py::self)
            .def(py::self != py::self);

    py::class_<DescriptorItem>(version, "DescriptorItem")
            .def_property_readonly("symbol", &DescriptorItem::symbol)
            .def_property_readonly("version", &DescriptorItem::version)
            .def_property_readonly("start_index", &DescriptorItem::start_index)
            .def_property_readonly("end_index", &DescriptorItem::end_index)
            .def_property_readonly("creation_ts", &DescriptorItem::creation_ts)
            .def_property_readonly("timeseries_descriptor", &DescriptorItem::timeseries_descriptor)
            .def_property_readonly("key", &DescriptorItem::key)
            .def_property_readonly("index_segment", &DescriptorItem::index_segment)
            .def_property_readonly("column_stats_segment", &DescriptorItem::column_stats_segment);

    py::class_<CompactDataInfo, std::shared_ptr<CompactDataInfo>>(version, "CompactDataInfo", R"pbdoc(
        Result returned by the compact_data_explain_plan method. Contains information about what the effect of calling
        compact_data would be on the specified symbol.

        Attributes
        ----------
        row_slices_before : List[int]
            The row numbers of boundaries between row-slices in the current latest version
        row_slices_after : List[int]
            What the row numbers of boundaries between row-slices would be after calling compact_data
        num_row_slices_before : int
            The number of row-slices in the current latest version
        num_row_slices_after : int
            What the number of row-slices would be after calling compact_data
        version_id_before : int
            The version id of the current latest version
        version_id_after : int
            What the version id would be after calling compact_data
        will_do_work : bool
            Whether calling compact_data would do any compaction. If False, the current data is already suitably
            compacted.
)pbdoc")
            .def_property_readonly("row_slices_before", &CompactDataInfo::row_slices_before)
            .def_property_readonly("row_slices_after", &CompactDataInfo::row_slices_after)
            .def_property_readonly("num_row_slices_before", &CompactDataInfo::num_row_slices_before)
            .def_property_readonly("num_row_slices_after", &CompactDataInfo::num_row_slices_after)
            .def_property_readonly("version_id_before", &CompactDataInfo::version_id_before)
            .def_property_readonly("version_id_after", &CompactDataInfo::version_id_after)
            .def_property_readonly("will_do_work", &CompactDataInfo::will_do_work)
            .def("__repr__", &CompactDataInfo::to_string);

    py::class_<StageResult>(version, "StageResult", R"pbdoc(
        Result returned by the stage method containing information about staged segments.
        
        StageResult objects can be passed to finalization methods to specify which staged data to finalize.
        This enables selective finalization of staged data when multiple stage operations have been performed.
        
        Attributes
        ----------
        staged_segments : List[AtomKey]
)pbdoc")
            .def(py::init([]() { return StageResult({}); }))
            .def_property_readonly("staged_segments", [](const StageResult& self) { return self.staged_segments; })
            .def("__repr__", &StageResult::view)
            .def(py::pickle(
                    [](const StageResult& s) {
                        constexpr int serialization_version = 0;
                        return py::make_tuple(serialization_version, s.staged_segments);
                    },
                    [](py::tuple t) {
                        util::check(t.size() >= 1, "Invalid StageResult pickle object!");

                        [[maybe_unused]] const int serialization_version = t[0].cast<int>();
                        StageResult p(t[1].cast<std::vector<AtomKey>>());
                        return p;
                    }
            ));

    register_query_bindings(version);

    auto version_store_cls = py::class_<PythonVersionStore>(version, "PythonVersionStore");
    register_version_store_write_bindings(version_store_cls);
    register_version_store_read_bindings(version_store_cls);

    py::class_<ManualClockVersionStore, PythonVersionStore>(version, "ManualClockVersionStore")
            .def(py::init<const std::shared_ptr<storage::Library>&>())
            .def_property_static(
                    "time",
                    [](const py::class_<ManualClockVersionStore>& /*self*/) { return util::ManualClock::time_.load(); },
                    [](const py::class_<ManualClockVersionStore>& /*self*/, entity::timestamp ts) {
                        util::ManualClock::time_ = ts;
                    }
            );

    py::class_<LocalVersionedEngine>(version, "VersionedEngine").def(py::init<std::shared_ptr<storage::Library>>());

    version.def("sorted_value_name", [](SortedValue sorted_value) {
        switch (sorted_value) {
        case SortedValue::UNKNOWN:
            return "UNKNOWN";
        case SortedValue::ASCENDING:
            return "ASCENDING";
        case SortedValue::DESCENDING:
            return "DESCENDING";
        case SortedValue::UNSORTED:
            return "UNSORTED";
        default:
            util::raise_rte("Unknown sorted value: {}", static_cast<uint8_t>(sorted_value));
        }
    });

    version.def(
            "_modify_schema",
            [](const std::shared_ptr<PreloadedIndexQuery>& preloaded_index_query,
               const std::shared_ptr<ReadQuery>& read_query,
               const ReadOptions& read_options) -> std::pair<RecordBatchData, py::object> {
                schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
                        preloaded_index_query->index_key_.type() == KeyType::TABLE_INDEX,
                        "_collect_schema() not supported with recursively normalized data"
                );
                const auto& tsd = preloaded_index_query->index_seg_.index_descriptor();
                const auto& norm = tsd.normalization();
                schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA>(
                        !norm.has_msg_pack_frame(), "_collect_schema() not supported with pickled data"
                );
                // A copy, as adding the index columns modifies the query, which the caller may reuse
                ReadQuery query{*read_query};
                add_index_columns_to_query(query, tsd);
                auto schema = modify_schema({tsd.as_stream_descriptor().clone(), norm}, query.clauses_);
                if (query.columns) {
                    schema = select_columns(
                            std::move(schema),
                            std::unordered_set<std::string_view>(query.columns->begin(), query.columns->end())
                    );
                }
                const auto& stream_desc = schema.stream_descriptor();
                const auto on_disk_fields = stream_desc.fields_ptr();
                // _modify_schema always outputs arrow
                prepare_for_arrow_output(schema.mutable_stream_descriptor(), schema.norm_metadata_);
                // After renaming we should also rename the `per_column_string_format` dictionary to match the new
                // names. This will ensure the output of `emty_record_batch_from_descriptor` is identical to the output
                // of `read`. In practice this doesn't matter much because any column being renamed has a very
                // unintuitive internal name the user would need to pass - but kept for consistency.
                auto arrow_output_config = read_options.arrow_output_config();
                std::unordered_map<std::string, ArrowOutputStringFormat> per_column_string_format;
                for (size_t pos = 0; pos < stream_desc.field_count(); ++pos) {
                    const auto& user_formats = arrow_output_config.per_column_string_format_;
                    if (auto it = user_formats.find(std::string{on_disk_fields->at(pos).name()});
                        it != user_formats.end()) {
                        per_column_string_format.emplace(stream_desc.field(pos).name(), it->second);
                    }
                }
                arrow_output_config.per_column_string_format_ = std::move(per_column_string_format);
                auto record_batch =
                        empty_record_batch_from_descriptor(stream_desc, arrow_output_config, schema.norm_metadata_);
                return std::make_pair(std::move(record_batch), python_util::pb_to_python(schema.norm_metadata_));
            }
    );
}

} // namespace arcticdb::version_store
