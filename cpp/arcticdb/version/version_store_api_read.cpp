/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_store_api.hpp>
#include <arcticdb/python/python_utils.hpp>
#include <arcticdb/entity/versioned_item.hpp>
#include <arcticdb/entity/descriptor_item.hpp>
#include <arcticdb/pipeline/pipeline_utils.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/util/optional_defaults.hpp>
#include <arcticdb/storage/file/file_store.hpp>

namespace arcticdb::version_store {

using namespace arcticdb::entity;
using namespace arcticdb::storage;

namespace {
using StreamIdListPtr = std::shared_ptr<std::vector<StreamId>>;
using VersionQueryListPtr = std::shared_ptr<std::vector<VersionQuery>>;
using ReadQueryList = std::vector<std::shared_ptr<ReadQuery>>;
using ClauseList = std::vector<std::shared_ptr<Clause>>;
using HandlerDataPtr = std::shared_ptr<std::any>;
} // namespace

void PythonVersionStore::create_column_stats_version(
        const StreamId& stream_id, const VersionQuery& version_query, const std::shared_ptr<ReadQuery>& read_query
) {
    ReadOptions read_options;
    read_options.set_dynamic_schema(cfg().write_options().dynamic_schema());
    create_column_stats_version_internal(stream_id, version_query, read_options, read_query);
}

void PythonVersionStore::drop_column_stats_version(const StreamId& stream_id, const VersionQuery& version_query) {
    drop_column_stats_version_internal(stream_id, version_query);
}

ReadResult PythonVersionStore::read_column_stats_version(
        const StreamId& stream_id, const VersionQuery& version_query, std::any& handler_data
) {
    ARCTICDB_SAMPLE(ReadColumnStats, 0)
    auto [versioned_item, frame_and_descriptor] = [&] {
        py::gil_scoped_release release_gil;
        return read_column_stats_version_internal(stream_id, version_query);
    }();
    return read_result_from_single_frame(frame_and_descriptor, versioned_item.key_, handler_data, OutputFormat::ARROW);
}

ColumnStats PythonVersionStore::get_column_stats_info_version(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    ARCTICDB_SAMPLE(GetColumnStatsInfo, 0)
    return get_column_stats_info_version_internal(stream_id, version_query);
}

std::vector<std::variant<ReadResult, DataError>> PythonVersionStore::batch_read(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        std::vector<std::shared_ptr<ReadQuery>>& read_queries, const BatchReadOptions& batch_read_options,
        std::shared_ptr<std::any> handler_data
) {

    auto read_versions_or_errors =
            batch_read_internal(stream_ids, version_queries, read_queries, batch_read_options, std::move(handler_data));
    std::vector<std::variant<ReadResult, DataError>> res;
    for (auto&& [idx, read_version_or_error] : folly::enumerate(read_versions_or_errors)) {
        const auto read_options = batch_read_options.at(idx);
        util::variant_match(
                read_version_or_error,
                [&res, &read_options](ReadVersionWithNodesOutput& read_version) {
                    res.emplace_back(create_python_read_result(
                            read_version.root_.versioned_item_,
                            read_options,
                            std::move(read_version.root_.frame_and_descriptor_),
                            std::nullopt,
                            std::move(read_version.nodes_)
                    ));
                },
                [&res](DataError& data_error) { res.emplace_back(std::move(data_error)); }
        );
    }
    return res;
}

ReadResult PythonVersionStore::batch_read_and_join(
        StreamIdListPtr stream_ids, VersionQueryListPtr version_queries, ReadQueryList& read_queries,
        const ReadOptions& read_options, ClauseList&& clauses, HandlerDataPtr handler_data
) {
    auto versions_and_frame = batch_read_and_join_internal(
            std::move(stream_ids),
            std::move(version_queries),
            read_queries,
            read_options,
            std::move(clauses),
            std::move(handler_data)
    );
    return create_python_read_result(
            versions_and_frame.versioned_items_,
            read_options,
            std::move(versions_and_frame.frame_and_descriptor_),
            std::move(versions_and_frame.metadatas_)
    );
}

ReadResult PythonVersionStore::read_dataframe_version(
        const StreamId& stream_id, const VersionQuery& version_query, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, std::shared_ptr<std::any> handler_data
) {

    auto opt_version_and_frame = read_dataframe_version_internal(
            stream_id, version_query, read_query, read_options, std::move(handler_data)
    );
    return create_python_read_result(
            opt_version_and_frame.root_.versioned_item_,
            read_options,
            std::move(opt_version_and_frame.root_.frame_and_descriptor_),
            std::nullopt,
            std::move(opt_version_and_frame.nodes_)
    );
}

StreamingReadGenerator PythonVersionStore::read_streaming(
        const StreamId& stream_id, const VersionQuery& version_query, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, std::optional<uint64_t> prefetch_rows,
        const std::shared_ptr<std::any>& handler_data
) {
    return StreamingReadGenerator{
            store(),
            version_map(),
            get_write_options().dynamic_schema,
            stream_id,
            version_query,
            read_query,
            read_options,
            prefetch_rows,
            handler_data
    };
}

std::vector<timestamp> PythonVersionStore::get_update_times(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    return batch_get_update_times(stream_ids, version_queries);
}

timestamp PythonVersionStore::get_update_time(const StreamId& stream_id, const VersionQuery& version_query) {
    return get_update_time_internal(stream_id, version_query);
}

namespace {
py::object metadata_protobuf_to_pyobject(const std::optional<google::protobuf::Any>& metadata_proto) {
    py::object pyobj;
    if (metadata_proto) {
        if (metadata_proto->Is<arcticdb::proto::descriptors::TimeSeriesDescriptor>()) {
            arcticdb::proto::descriptors::TimeSeriesDescriptor tsd;
            metadata_proto->UnpackTo(&tsd);
            pyobj = python_util::pb_to_python(tsd.user_meta());
        } else {
            arcticdb::proto::descriptors::FrameMetadata meta;
            metadata_proto->UnpackTo(&meta);
            pyobj = python_util::pb_to_python(meta.user_meta());
        }
    } else {
        pyobj = pybind11::none();
    }
    return pyobj;
}
} // namespace

std::pair<VersionedItem, py::object> PythonVersionStore::read_metadata(
        const StreamId& stream_id, const VersionQuery& version_query
) {
    ARCTICDB_RUNTIME_DEBUG(log::version(), "Command: read_metadata");
    ARCTICDB_SAMPLE(ReadMetadata, 0)

    auto metadata = [&] {
        py::gil_scoped_release release_gil;
        return read_metadata_internal(stream_id, version_query);
    }();
    if (!metadata.first.has_value())
        throw NoDataFoundException(fmt::format("read_metadata: version not found for symbol", stream_id));

    auto metadata_proto = metadata.second;
    py::object pyobj = metadata_protobuf_to_pyobject(metadata_proto);
    VersionedItem version{std::move(to_atom(*metadata.first))};
    return std::pair{version, pyobj};
}

std::vector<std::pair<VersionedItem, TimeseriesDescriptor>> PythonVersionStore::batch_restore_version(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries
) {
    return batch_restore_version_internal(stream_ids, version_queries);
}

std::vector<std::variant<std::pair<VersionedItem, py::object>, DataError>> PythonVersionStore::batch_read_metadata(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        const BatchReadOptions& batch_read_options
) {
    ARCTICDB_SAMPLE(BatchReadMetadata, 0)
    auto metadatas_or_errors = [&] {
        py::gil_scoped_release release_gil;
        return batch_read_metadata_internal(stream_ids, version_queries, batch_read_options);
    }();

    std::vector<std::variant<std::pair<VersionedItem, py::object>, DataError>> results;
    for (auto& metadata_or_error : metadatas_or_errors) {
        if (std::holds_alternative<std::pair<VariantKey, std::optional<google::protobuf::Any>>>(metadata_or_error)) {
            auto& [key, meta_proto] =
                    std::get<std::pair<VariantKey, std::optional<google::protobuf::Any>>>(metadata_or_error);
            VersionedItem version{to_atom(std::move(key))};
            if (meta_proto.has_value()) {
                results.emplace_back(std::pair{std::move(version), metadata_protobuf_to_pyobject(meta_proto)});
            } else {
                results.emplace_back(std::pair{std::move(version), py::none()});
            }
        } else {
            results.emplace_back(std::get<DataError>(std::move(metadata_or_error)));
        }
    }
    return results;
}

DescriptorItem PythonVersionStore::read_descriptor(
        const StreamId& stream_id, const VersionQuery& version_query, bool include_index_segment
) {
    return read_descriptor_internal(stream_id, version_query, include_index_segment);
}

std::vector<std::variant<DescriptorItem, DataError>> PythonVersionStore::batch_read_descriptor(
        const std::vector<StreamId>& stream_ids, const std::vector<VersionQuery>& version_queries,
        const BatchReadOptions& batch_read_options
) {

    return batch_read_descriptor_internal(stream_ids, version_queries, batch_read_options);
}

ReadResult PythonVersionStore::read_index(
        const StreamId& stream_id, const VersionQuery& version_query, OutputFormat output_format, std::any& handler_data
) {
    ARCTICDB_SAMPLE(ReadIndex, 0)

    auto [version, res] = [&] {
        py::gil_scoped_release release_gil;
        auto version = get_version_to_read(stream_id, version_query);
        if (!version)
            throw NoDataFoundException(fmt::format("read_index: version not found for symbol '{}'", stream_id));
        return std::pair{*version, read_index_impl(store(), *version)};
    }();
    return read_result_from_single_frame(res, version.key_, handler_data, output_format);
}

ReadResult read_dataframe_from_file(
        const StreamId& stream_id, const std::string& path, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, std::shared_ptr<std::any> handler_data
) {

    auto release_gil = std::make_unique<py::gil_scoped_release>();
    auto opt_version_and_frame = read_dataframe_from_file_internal(
            stream_id, path, read_query, read_options, codec::default_lz4_codec(), std::move(handler_data)
    );

    return create_python_read_result(
            opt_version_and_frame.versioned_item_, read_options, std::move(opt_version_and_frame.frame_and_descriptor_)
    );
}

std::vector<std::variant<std::vector<std::tuple<VersionId, double>>, DataError>> PythonVersionStore::batch_dedup_ratios(
        const std::vector<StreamId>& stream_ids
) {
    return batch_dedup_ratios_internal(stream_ids);
}

} // namespace arcticdb::version_store
