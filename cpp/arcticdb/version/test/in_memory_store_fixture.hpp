/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <gtest/gtest.h>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/version/version_store_api.hpp>
#include <utility>

namespace arcticdb {

/**
 * A test engine with an InMemoryStore mock instead of an AsyncStore.
 */
inline auto python_version_store_in_memory(const storage::LibraryDescriptor::VariantStoreConfig& cfg = {}) {
    auto in_memory_store = std::make_shared<InMemoryStore>();
    version_store::PythonVersionStore simpler_engine(in_memory_store);
    simpler_engine.configure(cfg);
    return std::make_tuple(std::move(simpler_engine), std::move(in_memory_store));
}

} // namespace arcticdb
