/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */
#pragma once

#include <arcticdb/entity/protobufs/encoding.hpp>
#include <arcticdb/entity/read_result.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/read_query.hpp>
#include <arcticdb/pipeline/write_options.hpp>

namespace arcticdb {

void write_dataframe_to_file_internal(
        const StreamId& stream_id, const std::shared_ptr<pipelines::InputFrame>& frame, const std::string& path,
        const WriteOptions& options, const arcticdb::proto::encoding::VariantCodec& codec_opts,
        EncodingVersion encoding_version
);

version_store::ReadVersionOutput read_dataframe_from_file_internal(
        const StreamId& stream_id, const std::string& path, const std::shared_ptr<pipelines::ReadQuery>& read_query,
        const ReadOptions& read_options, const arcticdb::proto::encoding::VariantCodec& codec_opts,
        std::shared_ptr<std::any> handler_data
);
} // namespace arcticdb
