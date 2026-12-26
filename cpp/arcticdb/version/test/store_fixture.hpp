/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <gtest/gtest.h>
#include <arcticdb/storage/test/temp_dir.hpp>
#include <arcticdb/version/version_store_api.hpp>

#include <string>

namespace arcticdb {

// Engine backed by LMDB. Maybe should just rename it.
struct TestStore : ::testing::Test {
  public:
    TestStore();

  protected:
    virtual std::string get_name() = 0;

    void SetUp() override;

    TempDir temp_dir_;
    std::shared_ptr<version_store::PythonVersionStore> test_store_;
};

// Creates a PythonVersionedEngine backed by MemoryStorage.
version_store::PythonVersionStore get_in_memory_engine(const storage::LibraryDescriptor::VariantStoreConfig& cfg = {});

// Engine backed by MemoryStorage
struct InMemoryTestStore : ::testing::Test {
  protected:
    void SetUp() override;

    std::shared_ptr<version_store::PythonVersionStore> test_store_;
};

} // namespace arcticdb
