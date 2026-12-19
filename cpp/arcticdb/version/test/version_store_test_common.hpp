/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/version/version_store_api.hpp>

namespace arcticdb {

/**
 * Creates a PythonVersionStore with test_library() (LMDB storage and monostate VariantStoreConfig).
 *
 * See generators.hpp for various in-memory alternatives.
 */
inline auto test_store(const std::string& lib_name) {
    auto library = test_library(lib_name);
    auto version_store = std::make_shared<version_store::PythonVersionStore>(library);
    return version_store;
}

struct TestStore : ::testing::Test {
  protected:
    virtual std::string get_name() = 0;

    void SetUp() override { test_store_ = test_store(get_name()); }

    void TearDown() override { test_store_->clear(); }

    std::shared_ptr<arcticdb::version_store::PythonVersionStore> test_store_;
};

} // namespace arcticdb
