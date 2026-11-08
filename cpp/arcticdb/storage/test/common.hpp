/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/storage/storage.hpp>

#include <map>
#include <set>
#include <string>

namespace arcticdb::storage {

VariantKey get_test_key(const std::string& name, entity::KeyType key_type = entity::KeyType::TABLE_DATA);

Segment get_test_segment(size_t num_rows = 10);

void write_in_store(Storage& store, const std::string& symbol, entity::KeyType key_type = entity::KeyType::TABLE_DATA);

void update_in_store(Storage& store, const std::string& symbol, entity::KeyType key_type = entity::KeyType::TABLE_DATA);

bool exists_in_store(Storage& store, const std::string& symbol, entity::KeyType key_type = entity::KeyType::TABLE_DATA);

std::string read_in_store(
        Storage& store, const std::string& symbol, entity::KeyType key_type = entity::KeyType::TABLE_DATA
);

void remove_in_store(
        Storage& store, const std::vector<std::string>& symbols, entity::KeyType key_type = entity::KeyType::TABLE_DATA
);

std::set<std::string> list_in_store(
        Storage& store, entity::KeyType key_type = entity::KeyType::TABLE_DATA,
        const std::string& prefix = std::string()
);

std::map<std::string, CompressedSize> sizes_in_store(
        Storage& store, entity::KeyType key_type, const std::string& prefix = std::string()
);

std::set<std::string> populate_store(
        Storage& store, std::string_view symbol_prefix, int start, int end,
        entity::KeyType key_type = entity::KeyType::TABLE_DATA
);

} // namespace arcticdb::storage
