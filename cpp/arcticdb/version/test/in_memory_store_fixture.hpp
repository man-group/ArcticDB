/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <gtest/gtest.h>
#include <arcticdb/storage/memory/memory_storage.hpp>
#include <arcticdb/storage/library.hpp>
#include <arcticdb/storage/storages.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/version/version_store_api.hpp>
#include <utility>

namespace arcticdb {

/**
 * Creates the first two c'tor arguments needed to create a MemoryStorage-backed Library.
 *
 * To use LMDB storage, try the factories in stream_test_common.hpp.
 */
inline auto get_test_config_data(const std::string& name = "test") {
    using namespace arcticdb::storage;
    LibraryPath path{name.c_str(), "store"};
    auto storages = create_storages(path, OpenMode::DELETE, {memory::pack_config()});
    return std::make_tuple(path, std::move(storages));
}

inline std::shared_ptr<arcticdb::storage::Library> get_test_library(
        storage::LibraryDescriptor::VariantStoreConfig cfg = {}, const std::string& name = "test"
) {
    auto [path, storages] = get_test_config_data(name);
    auto library = std::make_shared<arcticdb::storage::Library>(path, std::move(storages), std::move(cfg));
    return library;
}

/**
 * Creates a LocalVersionedEngine from get_test_config_data().
 *
 * See also python_version_store_in_memory() and stream_test_common.hpp for alternatives using LMDB.
 */
template<typename VersionStoreType = version_store::LocalVersionedEngine>
inline VersionStoreType get_test_engine(
        storage::LibraryDescriptor::VariantStoreConfig cfg = {}, const std::string& name = "test"
) {
    return VersionStoreType(get_test_library(std::move(cfg), name));
}

/**
 * Similar to get_test_engine() but replaces the AsyncStore with InMemoryStore and returns it.
 */
inline auto python_version_store_in_memory(storage::LibraryDescriptor::VariantStoreConfig cfg = {}) {
    auto pvs = get_test_engine<version_store::PythonVersionStore>(std::move(cfg));
    auto replace_store = std::make_shared<InMemoryStore>();
    pvs._test_set_store(replace_store);
    return std::make_tuple(std::move(pvs), replace_store);
}

} // namespace arcticdb
