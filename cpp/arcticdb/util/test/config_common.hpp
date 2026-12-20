/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/storage/config_resolvers.hpp>
#include <arcticdb/storage/common.hpp>
#include <arcticdb/entity/proto_storage.hpp>
#include <lmdb_storage.pb.h>
namespace arcticdb::proto {
// NOLINTBEGIN(misc-unused-alias-decls)
namespace lmdb_storage = arcticc::pb2::lmdb_storage_pb2;
// NOLINTEND(misc-unused-alias-decls)
} // namespace arcticdb::proto
#include <arcticdb/util/pb_util.hpp>
#include <arcticdb/util/test/gtest_utils.hpp>
#include <filesystem>
#include <string>

namespace arcticdb {

inline const std::filesystem::path& get_test_lmdb_dir() {
    static const std::filesystem::path path = arcticdb::test::process_temp_path("arcticdb_test_lmdb_cfg");
    return path;
}

inline auto get_test_lmdb_config() {
    arcticdb::proto::lmdb_storage::Config cfg;
    cfg.set_path(get_test_lmdb_dir().generic_string());
    cfg.set_recreate_if_exists(true);
    return cfg;
}

template<typename T = arcticdb::proto::lmdb_storage::Config>
inline auto get_test_environment_config(
        const arcticdb::storage::LibraryPath& path, const arcticdb::storage::StorageName& storage_name,
        const arcticdb::storage::EnvironmentName& environment_name, const std::optional<T> storage_config = std::nullopt
) {

    using namespace arcticdb::storage;
    using MemoryConfig = storage::details::InMemoryConfigResolver::MemoryConfig;
    MemoryConfig mem_config = {};

    arcticdb::proto::storage::VariantStorage storage_conf;
    if (storage_config) {
        util::pack_to_any(*storage_config, *storage_conf.mutable_config());
    } else {
        auto default_lmdb_config = get_test_lmdb_config();
        util::pack_to_any(default_lmdb_config, *storage_conf.mutable_config());
    }
    mem_config.storages_.try_emplace(storage_name, storage_conf);

    arcticdb::proto::storage::LibraryDescriptor library_descriptor;
    library_descriptor.add_storage_ids(storage_name.value);
    mem_config.libraries_.try_emplace(path, library_descriptor);

    std::vector<std::pair<std::string, MemoryConfig>> output;
    output.emplace_back(environment_name.value, mem_config);
    return output;
}
} // namespace arcticdb