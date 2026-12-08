/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/storage/storage.hpp>
#include <arcticdb/storage/azure/azure_storage.hpp>
#include <arcticdb/storage/mock/azure_mock_client.hpp>
#include <arcticdb/storage/test/common.hpp>

using namespace arcticdb;
using namespace storage;
using namespace azure;

static arcticdb::proto::azure_storage::Config get_mock_azure_config() {
    arcticdb::proto::azure_storage::Config cfg;
    cfg.set_use_mock_storage_for_testing(true);

    return cfg;
}

class AzureMockStorageFixture : public testing::Test {
  protected:
    AzureStorage store;
    AzureMockStorageFixture() : store(LibraryPath("_arctic_cfg", '.'), OpenMode::DELETE, get_mock_azure_config()) {}
};

TEST_F(AzureMockStorageFixture, test_key_exists) {
    write_in_store(store, "symbol");

    ASSERT_TRUE(exists_in_store(store, "symbol"));
    ASSERT_FALSE(exists_in_store(store, "symbol-not-present"));
}

TEST_F(AzureMockStorageFixture, test_read) {
    write_in_store(store, "symbol");

    ASSERT_EQ(read_in_store(store, "symbol"), "symbol");
    ASSERT_THROW(read_in_store(store, "symbol-not-present"), arcticdb::ArcticException);
}

TEST_F(AzureMockStorageFixture, test_write) {
    write_in_store(store, "symbol");
    ASSERT_THROW(
            write_in_store(
                    store,
                    MockAzureClient::get_failure_trigger(
                            "symbol",
                            StorageOperation::WRITE,
                            AzureErrorCode_to_string(AzureErrorCode::UnauthorizedBlobOverwrite),
                            Azure::Core::Http::HttpStatusCode::Unauthorized
                    )
            ),
            arcticdb::ArcticException
    );
}

TEST_F(AzureMockStorageFixture, test_remove) {
    for (int i = 0; i < 5; ++i) {
        write_in_store(store, fmt::format("symbol_{}", i));
    }

    // Remove 0 and 1
    remove_in_store(store, {"symbol_0", "symbol_1"});
    auto remaining = std::set<std::string>{"symbol_2", "symbol_3", "symbol_4"};
    ASSERT_EQ(list_in_store(store), remaining);
}

TEST_F(AzureMockStorageFixture, failed_batch_delete_names_a_bounded_sample_of_objects) {
    std::vector<std::string> symbols;
    symbols.reserve(BATCH_SUBREQUEST_LIMIT);
    for (size_t i = 0; i < BATCH_SUBREQUEST_LIMIT; ++i) {
        symbols.emplace_back(fmt::format("symbol_{}", i));
    }
    symbols.back() = MockAzureClient::get_failure_trigger(
            symbols.back(),
            StorageOperation::DELETE,
            AzureErrorCode_to_string(AzureErrorCode::UnauthorizedBlobOverwrite),
            Azure::Core::Http::HttpStatusCode::InternalServerError
    );

    try {
        remove_in_store(store, symbols);
        FAIL() << "Expected the batch delete to fail";
    } catch (const arcticdb::ArcticException& e) {
        const std::string message = e.what();
        ASSERT_LT(message.size(), 2000) << message;
        ASSERT_NE(message.find(fmt::format("{} objects", BATCH_SUBREQUEST_LIMIT)), std::string::npos) << message;
    }
}

TEST_F(AzureMockStorageFixture, test_list) {
    auto symbols = std::set<std::string>();
    for (int i = 10; i < 25; ++i) {
        auto symbol = fmt::format("symbol_{}", i);
        write_in_store(store, symbol);
        symbols.emplace(symbol);
    }

    ASSERT_EQ(list_in_store(store), symbols);
}

TEST_F(AzureMockStorageFixture, test_matching_key_type_prefix_list) {
    auto log_symbols = populate_store(store, "symbol_log", 0, 5, entity::KeyType::LOG);
    ASSERT_EQ(list_in_store(store, entity::KeyType::LOG), log_symbols);

    auto log_compacted_symbols = populate_store(store, "symbol_logc", 0, 5, entity::KeyType::LOG_COMPACTED);
    ASSERT_EQ(list_in_store(store, entity::KeyType::LOG_COMPACTED), log_compacted_symbols);

    ASSERT_EQ(list_in_store(store, entity::KeyType::LOG), log_symbols);
}

TEST_F(AzureMockStorageFixture, test_key_path) {
    std::vector<VariantKey> res;

    store.iterate_type(KeyType::TABLE_DATA, [&](VariantKey&& found_key) { res.emplace_back(found_key); }, "");

    for (const auto& vk : res) {
        auto key_path = store.key_path(vk);
        ASSERT_TRUE(key_path.size() > 0);
        ASSERT_TRUE(key_path.starts_with(store.library_path().to_delim_path('/')));
    }
}
