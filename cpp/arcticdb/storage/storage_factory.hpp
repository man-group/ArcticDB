/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/protobufs/storage.hpp>
#include <arcticdb/storage/storage.hpp>
#include <arcticdb/storage/library_path.hpp>
#include <arcticdb/storage/open_mode.hpp>
#include <arcticdb/storage/s3/s3_settings.hpp>

namespace arcticdb::storage {

std::shared_ptr<Storage> create_storage(
        const LibraryPath& library_path, OpenMode mode, const s3::S3Settings& storage_descriptor
);

std::shared_ptr<Storage> create_storage(
        const LibraryPath& library_path, OpenMode mode, const s3::GCPXMLSettings& storage_descriptor
);

std::shared_ptr<Storage> create_storage(
        const LibraryPath& library_path, OpenMode mode, const arcticdb::proto::storage::VariantStorage& storage_config
);

} // namespace arcticdb::storage
