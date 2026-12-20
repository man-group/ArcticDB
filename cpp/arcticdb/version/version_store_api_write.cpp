/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_store_api.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/version/version_map.hpp>
#include <arcticdb/entity/versioned_item.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/python/python_to_tensor_frame.hpp>
#include <arcticdb/python/python_write_handlers.hpp>
#include <arcticdb/version/version_utils.hpp>
#include <arcticdb/storage/file/file_store.hpp>
#include <arcticdb/version/version_functions.hpp>

namespace arcticdb::version_store {

using namespace arcticdb::entity;
using namespace arcticdb::storage;

namespace {
// validate_index requires a sorted index, so for Arrow input we must determine its sort order.
pipelines::SortednessScan sortedness_scan_for(bool validate_index) {
    return validate_index ? pipelines::SortednessScan::SCAN_IF_UNKNOWN : pipelines::SortednessScan::SKIP;
}
} // namespace

VersionedItem PythonVersionStore::write_dataframe_specific_version(
        const StreamId& stream_id, const std::shared_ptr<convert::PandasData>& item, const py::object& norm,
        const py::object& user_meta, VersionId version_id
) {
    ARCTICDB_SAMPLE(WriteDataFrame, 0)

    ARCTICDB_DEBUG(
            log::version(), "write_dataframe_specific_version stream_id: {} , version_id: {}", stream_id, version_id
    );
    if (auto version_key = ::arcticdb::get_specific_version(
                store(), version_map(), stream_id, static_cast<SignedVersionId>(version_id)
        );
        version_key) {
        log::version().warn("Symbol stream_id: {} already exists with version_id: {}", stream_id, version_id);
        return {std::move(*version_key)};
    }

    auto input_frame = convert::py_input_item_to_frame(
            stream_id, item, norm, user_meta, cfg().write_options().empty_types(), pipelines::SortednessScan::SKIP
    );
    auto index_key = async_write_dataframe_impl(store(), VersionId(version_id), input_frame, get_write_options()).get();
    version_map()->write_version(store(), index_key, std::nullopt);
    if (cfg().symbol_list())
        symbol_list().add_symbol(store(), stream_id, version_id);

    return {std::move(index_key)};
}

static std::vector<std::shared_ptr<InputFrame>> create_input_tensor_frames(
        const std::vector<StreamId>& stream_ids, const std::vector<convert::InputItem>& items,
        const std::vector<py::object>& norms, const std::vector<py::object>& user_metas, bool empty_types,
        pipelines::SortednessScan sortedness_scan
) {
    std::vector<std::shared_ptr<InputFrame>> output;
    output.reserve(stream_ids.size());
    for (size_t idx = 0; idx < stream_ids.size(); idx++) {
        output.emplace_back(convert::py_input_item_to_frame(
                stream_ids[idx], items[idx], norms[idx], user_metas[idx], empty_types, sortedness_scan
        ));
    }
    return output;
}

std::vector<std::variant<VersionedItem, DataError>> PythonVersionStore::batch_write(
        const std::vector<StreamId>& stream_ids, const std::vector<convert::InputItem>& items,
        const std::vector<py::object>& norms, const std::vector<py::object>& user_metas, bool prune_previous_versions,
        bool validate_index, bool throw_on_error
) {

    auto frames = create_input_tensor_frames(
            stream_ids,
            items,
            norms,
            user_metas,
            cfg().write_options().empty_types(),
            sortedness_scan_for(validate_index)
    );
    return batch_write_versioned_dataframe_internal(
            stream_ids, std::move(frames), prune_previous_versions, validate_index, throw_on_error
    );
}

std::vector<std::variant<VersionedItem, DataError>> PythonVersionStore::batch_append(
        const std::vector<StreamId>& stream_ids, const std::vector<convert::InputItem>& items,
        const std::vector<py::object>& norms, const std::vector<py::object>& user_metas, bool prune_previous_versions,
        bool validate_index, bool upsert, bool throw_on_error, bool compact_data
) {
    AppendOptions append_options{
            .upsert = upsert,
            .prune_previous_versions = prune_previous_versions,
            .validate_index = validate_index,
            .compact_data = compact_data
    };
    auto frames = create_input_tensor_frames(
            stream_ids,
            items,
            norms,
            user_metas,
            cfg().write_options().empty_types(),
            sortedness_scan_for(validate_index)
    );
    return batch_append_internal(stream_ids, std::move(frames), append_options, throw_on_error);
}

VersionedItem PythonVersionStore::write_partitioned_dataframe(
        const StreamId& stream_id, const std::shared_ptr<convert::PandasData>& item, const py::object& norm_meta,
        const std::vector<std::string>& partition_value
) {
    ARCTICDB_SAMPLE(WritePartitionedDataFrame, 0)
    auto [maybe_prev, deleted] = ::arcticdb::get_latest_version(store(), version_map(), stream_id);
    auto version_id = get_next_version_from_key(maybe_prev);

    //    TODO: We are not actually partitioning stuff atm, just assuming a single partition is passed for now.
    std::array<std::shared_ptr<convert::PandasData>, 1> partitioned_dfs{item};

    auto write_options = get_write_options();

    std::vector<entity::AtomKey> index_keys;
    for (size_t idx = 0; idx < partitioned_dfs.size(); idx++) {
        auto subkeyname = fmt::format("{}-{}", stream_id, partition_value[idx]);
        auto input_frame = convert::py_input_item_to_frame(
                subkeyname,
                partitioned_dfs[idx],
                norm_meta,
                py::none(),
                cfg().write_options().empty_types(),
                pipelines::SortednessScan::SKIP
        );
        auto index_key = async_write_dataframe_impl(store(), version_id, input_frame, write_options).get();
        index_keys.emplace_back(std::move(index_key));
    }

    folly::Future<VariantKey> multi_key_fut = folly::Future<VariantKey>::makeEmpty();
    IndexAggregator<RowCountIndex> multi_index_agg(
            stream_id,
            [&stream_id, version_id, &multi_key_fut, store = store()](auto&& segment) {
                multi_key_fut = store->write(KeyType::PARTITION,
                                             version_id, // version_id
                                             stream_id,
                                             NumericIndex{0}, // start_index
                                             NumericIndex{0}, // end_index
                                             std::forward<decltype(segment)>(segment))
                                        .wait();
            }
    );

    for (const auto& index_key : index_keys) {
        multi_index_agg.add_key(index_key);
    }

    multi_index_agg.commit();
    return {to_atom(std::move(multi_key_fut).get())};
    //    TODO: now store this in the version key for this symbol
}

VersionedItem PythonVersionStore::write_versioned_composite_data(
        const StreamId& stream_id, const py::object& metastruct, const std::vector<StreamId>& sub_keys,
        const std::vector<convert::InputItem>& items, const std::vector<py::object>& norm_metas,
        const py::object& user_meta, bool prune_previous_versions
) {
    ARCTICDB_SAMPLE(WriteVersionedMultiKey, 0)
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: write_versioned_composite_data");

    auto update_info = get_next_version_id_and_optionally_latest_undeleted_version(
            store(), version_map(), stream_id, cfg().write_options().de_duplication()
    );
    ARCTICDB_DEBUG(
            log::version(),
            "write_versioned_composite_data for stream_id: {} , version_id = {}",
            stream_id,
            update_info.next_version_id_
    );
    // TODO: Assuming each sub key is always going to have the same version attached to it.
    std::vector<VersionId> version_ids;
    version_ids.reserve(sub_keys.size());

    std::vector<py::object> user_metas;
    user_metas.reserve(sub_keys.size());

    std::vector<std::shared_ptr<DeDupMap>> de_dup_maps;
    de_dup_maps.reserve(sub_keys.size());

    auto write_options = get_write_options();
    auto de_dup_map = get_de_dup_map(stream_id, update_info, write_options);
    for (auto i = 0u; i < sub_keys.size(); ++i) {
        version_ids.emplace_back(update_info.next_version_id_);
        user_metas.emplace_back(py::none());
        de_dup_maps.emplace_back(de_dup_map);
    }

    auto frames = create_input_tensor_frames(
            sub_keys,
            items,
            norm_metas,
            user_metas,
            cfg().write_options().empty_types(),
            pipelines::SortednessScan::SKIP
    );
    auto multi_key_proto = python_util::maybe_pb_from_python<proto::descriptors::UserDefinedMetadata>(metastruct);
    auto user_meta_proto = python_util::maybe_pb_from_python<proto::descriptors::UserDefinedMetadata>(user_meta);
    // Need to hold the GIL up to this point as we call pb_from_python above.
    py::gil_scoped_release release_gil;
    auto index_keys =
            batch_write_internal(std::move(version_ids), sub_keys, std::move(frames), de_dup_maps, false).get();
    auto multi_key = write_multi_index_entry(
            store(),
            index_keys,
            stream_id,
            std::move(multi_key_proto),
            std::move(user_meta_proto),
            update_info.next_version_id_
    );
    auto versioned_item = VersionedItem(to_atom(std::move(multi_key)));
    write_version_and_prune_previous(prune_previous_versions, versioned_item.key_, update_info.previous_index_key_);

    if (cfg().symbol_list())
        symbol_list().add_symbol(store(), stream_id, update_info.next_version_id_);

    return versioned_item;
}

VersionedItem PythonVersionStore::write_versioned_dataframe(
        const StreamId& stream_id, const convert::InputItem& item, const py::object& norm, const py::object& user_meta,
        bool prune_previous_versions, bool sparsify_floats, bool validate_index
) {
    ARCTICDB_SAMPLE(WriteVersionedDataframe, 0)
    auto frame = convert::py_input_item_to_frame(
            stream_id, item, norm, user_meta, cfg().write_options().empty_types(), sortedness_scan_for(validate_index)
    );
    auto versioned_item = write_versioned_dataframe_internal(
            stream_id, frame, prune_previous_versions, sparsify_floats, validate_index
    );

    return versioned_item;
}

VersionedItem PythonVersionStore::test_write_versioned_segment(
        const StreamId& stream_id,
        SegmentInMemory& segment, // we use lvalue reference because pybind does not allow rvalue reference
        bool prune_previous_versions, Slicing slicing
) {
    ARCTICDB_SAMPLE(WriteVersionedSegment, 0)
    auto versioned_item = write_segment(stream_id, std::move(segment), prune_previous_versions, slicing);
    return versioned_item;
}

VersionedItem PythonVersionStore::append(
        const StreamId& stream_id, const convert::InputItem& item, const py::object& norm, const py::object& user_meta,
        bool upsert, bool prune_previous_versions, bool validate_index, bool compact_data
) {
    AppendOptions append_options{
            .upsert = upsert,
            .prune_previous_versions = prune_previous_versions,
            .validate_index = validate_index,
            .compact_data = compact_data
    };
    return append_internal(
            stream_id,
            convert::py_input_item_to_frame(
                    stream_id,
                    item,
                    norm,
                    user_meta,
                    cfg().write_options().empty_types(),
                    sortedness_scan_for(validate_index)
            ),
            append_options
    );
}

VersionedItem PythonVersionStore::update(
        const StreamId& stream_id, const UpdateQuery& query, const convert::InputItem& item, const py::object& norm,
        const py::object& user_meta, bool upsert, bool dynamic_schema, bool prune_previous_versions
) {
    return update_internal(
            stream_id,
            query,
            // update always requires a sorted index (both the upsert-to-write path and updating existing data),
            // so always determine the Arrow index sort order.
            convert::py_input_item_to_frame(
                    stream_id,
                    item,
                    norm,
                    user_meta,
                    cfg().write_options().empty_types(),
                    pipelines::SortednessScan::SCAN_IF_UNKNOWN
            ),
            upsert,
            dynamic_schema,
            prune_previous_versions
    );
}

VersionedItem PythonVersionStore::delete_range(
        const StreamId& stream_id, const UpdateQuery& query, bool dynamic_schema, bool prune_previous_versions
) {
    return delete_range_internal(stream_id, query, DeleteRangeOptions{dynamic_schema, prune_previous_versions});
}

void PythonVersionStore::append_incomplete(
        const StreamId& stream_id, const convert::InputItem& item, const py::object& norm, const py::object& user_meta,
        bool validate_index
) const {

    using namespace arcticdb::entity;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    // Turn the input into a standardised frame object
    auto frame = convert::py_input_item_to_frame(
            stream_id, item, norm, user_meta, cfg().write_options().empty_types(), sortedness_scan_for(validate_index)
    );
    append_incomplete_frame(stream_id, frame, validate_index);
}

VersionedItem PythonVersionStore::write_metadata(
        const StreamId& stream_id, const py::object& user_meta, bool prune_previous_versions
) {
    arcticdb::proto::descriptors::UserDefinedMetadata user_meta_proto;
    python_util::pb_from_python(user_meta, user_meta_proto);
    return write_versioned_metadata_internal(stream_id, prune_previous_versions, std::move(user_meta_proto));
}

static void validate_stage_results(
        const std::optional<std::vector<StageResult>>& stage_results, const StreamId& stream_id
) {
    if (!stage_results) {
        return;
    }

    for (const auto& stage_result : *stage_results) {
        for (const auto& staged_segment : stage_result.staged_segments) {
            user_input::check<ErrorCode::E_STAGE_RESULT_WITH_INCORRECT_SYMBOL>(
                    staged_segment.id() == stream_id,
                    fmt::format(
                            "Expected all stage_result objects submitted for compaction to have "
                            "the specified symbol {} but found one with symbol {}",
                            stream_id,
                            staged_segment.id()
                    )
            );
        }
    }
}

std::variant<VersionedItem, CompactionError> PythonVersionStore::compact_incomplete(
        const StreamId& stream_id, bool append, bool convert_int_to_float, bool via_iteration /*= true */,
        const std::optional<py::object>& user_meta /* = std::nullopt */, bool prune_previous_versions,
        bool validate_index, bool delete_staged_data_on_failure,
        const std::optional<std::vector<StageResult>>& stage_results
) {
    std::optional<arcticdb::proto::descriptors::UserDefinedMetadata> meta;
    if (user_meta && !user_meta->is_none()) {
        meta = std::make_optional<arcticdb::proto::descriptors::UserDefinedMetadata>();
        python_util::pb_from_python(*user_meta, *meta);
    }

    validate_stage_results(stage_results, stream_id);

    CompactIncompleteParameters params{
            .prune_previous_versions_ = prune_previous_versions,
            .append_ = append,
            .convert_int_to_float_ = convert_int_to_float,
            .via_iteration_ = via_iteration,
            .sparsify_ = false,
            .validate_index_ = validate_index,
            .delete_staged_data_on_failure_ = delete_staged_data_on_failure,
            .stage_results = stage_results
    };

    py::gil_scoped_release release_gil;
    return compact_incomplete_dynamic(stream_id, meta, params);
}

std::variant<VersionedItem, CompactionError> PythonVersionStore::sort_merge(
        const StreamId& stream_id, const py::object& user_meta, bool append, bool prune_previous_versions,
        bool delete_staged_data_on_failure, const std::optional<std::vector<StageResult>>& stage_results
) {
    std::optional<arcticdb::proto::descriptors::UserDefinedMetadata> meta;
    if (!user_meta.is_none()) {
        meta = std::make_optional<arcticdb::proto::descriptors::UserDefinedMetadata>();
        python_util::pb_from_python(user_meta, *meta);
    }

    validate_stage_results(stage_results, stream_id);

    CompactIncompleteParameters params{
            .prune_previous_versions_ = prune_previous_versions,
            .append_ = append,
            .convert_int_to_float_ = false,
            .via_iteration_ = true,
            .sparsify_ = false,
            .delete_staged_data_on_failure_ = delete_staged_data_on_failure,
            .stage_results = stage_results
    };

    py::gil_scoped_release release_gil;
    return sort_merge_internal(stream_id, meta, params);
}

StageResult PythonVersionStore::write_parallel(
        const StreamId& stream_id, const convert::InputItem& item, const py::object& norm, bool validate_index,
        bool sort_on_index, std::optional<std::vector<std::string>> sort_columns
) const {
    // When the data will be sorted for us (sort_on_index or sort_columns) the input order is irrelevant, so only
    // determine the Arrow index sort order when the unsorted input itself must be validated.
    const bool verify = validate_index && !sort_on_index && (!sort_columns || sort_columns->empty());
    auto frame = convert::py_input_item_to_frame(
            stream_id, item, norm, py::none(), cfg().write_options().empty_types(), sortedness_scan_for(verify)
    );
    return write_parallel_frame(stream_id, frame, validate_index, sort_on_index, sort_columns);
}

std::vector<std::variant<VersionedItem, DataError>> PythonVersionStore::batch_update(
        const std::vector<StreamId>& stream_ids, const std::vector<convert::InputItem>& items,
        const std::vector<py::object>& norms, const std::vector<py::object>& user_metas,
        const std::vector<UpdateQuery>& update_qeries, bool prune_previous_versions, bool upsert
) {
    // Like single update, batch update always requires a sorted index, so determine the Arrow index sort order.
    auto frames = create_input_tensor_frames(
            stream_ids,
            items,
            norms,
            user_metas,
            cfg().write_options().empty_types(),
            pipelines::SortednessScan::SCAN_IF_UNKNOWN
    );
    return batch_update_internal(stream_ids, std::move(frames), update_qeries, prune_previous_versions, upsert);
}

VersionedItem PythonVersionStore::read_modify_write(
        const StreamId& source_stream, const StreamId& target_stream, const py::object& user_meta,
        const VersionQuery& version_query, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, const bool prune_previous_versions
) {
    return read_modify_write_internal(
            source_stream,
            target_stream,
            version_query,
            read_query,
            read_options,
            prune_previous_versions,
            python_util::maybe_pb_from_python<proto::descriptors::UserDefinedMetadata>(user_meta)
    );
}

std::vector<std::variant<VersionedItem, DataError>> PythonVersionStore::batch_write_metadata(
        const std::vector<StreamId>& stream_ids, const std::vector<py::object>& user_meta, bool prune_previous_versions,
        bool throw_on_error
) {
    std::vector<arcticdb::proto::descriptors::UserDefinedMetadata> user_meta_protos;
    user_meta_protos.reserve(user_meta.size());
    for (const auto& user_meta_item : user_meta) {
        arcticdb::proto::descriptors::UserDefinedMetadata user_meta_proto;
        python_util::pb_from_python(user_meta_item, user_meta_proto);
        user_meta_protos.emplace_back(std::move(user_meta_proto));
    }
    return batch_write_versioned_metadata_internal(
            stream_ids, prune_previous_versions, throw_on_error, std::move(user_meta_protos)
    );
}

void write_dataframe_to_file(
        const StreamId& stream_id, const std::string& path, const std::shared_ptr<convert::PandasData>& item,
        const py::object& norm, const py::object& user_meta
) {
    ARCTICDB_SAMPLE(WriteDataframeToFile, 0)
    register_python_gil_hooks();
    register_python_object_tensor_writer();
    auto frame =
            convert::py_input_item_to_frame(stream_id, item, norm, user_meta, false, pipelines::SortednessScan::SKIP);
    write_dataframe_to_file_internal(
            stream_id, frame, path, WriteOptions{}, codec::default_lz4_codec(), EncodingVersion::V2
    );
}

VersionedItem PythonVersionStore::merge(
        const StreamId& stream_id, const convert::InputItem& source, const py::object& norm,
        const py::object& user_meta, const bool prune_previous_versions, const bool upsert,
        const py::tuple& py_strategy, std::vector<std::string> on, const bool match_na
) {
    const MergeStrategy strategy{
            .matched = py_strategy[0].cast<MergeAction>(),
            .not_matched_by_target = py_strategy[1].cast<MergeAction>(),
            .match_na = match_na
    };
    return merge_internal(
            stream_id,
            // merge always requires a sorted index, so always determine the Arrow index sort order.
            convert::py_input_item_to_frame(
                    stream_id,
                    source,
                    norm,
                    user_meta,
                    cfg().write_options().empty_types(),
                    pipelines::SortednessScan::SCAN_IF_UNKNOWN
            ),
            prune_previous_versions,
            upsert,
            strategy,
            std::move(on)
    );
}

CompactDataInfo PythonVersionStore::compact_data_explain_plan(
        const StreamId& stream_id, std::optional<uint64_t> rows_per_segment
) {
    return compact_data_explain_plan_internal(stream_id, rows_per_segment);
}

VersionedItem PythonVersionStore::compact_data(
        const StreamId& stream_id, std::optional<uint64_t> rows_per_segment, bool prune_previous_versions
) {
    return compact_data_internal(stream_id, rows_per_segment, prune_previous_versions);
}

std::vector<std::variant<VersionedItem, DataError>> PythonVersionStore::batch_compact_data(
        const std::vector<StreamId>& stream_ids, std::optional<uint64_t> rows_per_segment, bool prune_previous_versions,
        bool throw_on_error
) {
    return batch_compact_data_internal(stream_ids, rows_per_segment, prune_previous_versions, throw_on_error);
}

VersionedItem PythonVersionStore::rename_columns_arrow_compat(
        const StreamId& stream_id, const std::optional<std::vector<std::string>>& index_columns,
        const bool prune_previous_versions
) {
    return rename_columns_arrow_compat_internal(stream_id, index_columns, prune_previous_versions);
}

} // namespace arcticdb::version_store
