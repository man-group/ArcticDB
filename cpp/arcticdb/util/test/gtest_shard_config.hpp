/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/configs_map.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>

namespace arcticdb::test {

inline std::optional<int64_t> parse_env_int64(const char* value) {
    if (value == nullptr || *value == '\0') {
        return std::nullopt;
    }
    const std::string_view sv(value);
    int64_t parsed = 0;
    const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), parsed);
    if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
        return std::nullopt;
    }
    return parsed;
}

inline std::pair<int64_t, int64_t> sharded_thread_counts(int64_t hardware_threads, int64_t total_shards) {
    const int64_t effective_hw = hardware_threads > 0 ? hardware_threads : 16;
    const int64_t shards = std::max<int64_t>(1, total_shards);
    const int64_t cpu_threads = std::max<int64_t>(2, effective_hw / shards);
    const int64_t io_threads = std::max<int64_t>(2, (cpu_threads * 3) / 2);
    return {cpu_threads, io_threads};
}

inline void apply_shard_thread_default(
        ConfigsMap& configs, const char* config_key, const char* env_key, int64_t fallback
) {
    if (configs.get_int(config_key).has_value()) {
        return;
    }
    const char* raw_env = std::getenv(env_key);
    if (const auto env_val = parse_env_int64(raw_env); env_val.has_value()) {
        configs.set_int(config_key, *env_val);
    } else if (raw_env == nullptr || *raw_env == '\0') {
        configs.set_int(config_key, fallback);
    }
}

inline void configure_sharded_test_threadpools() {
    const auto total_shards = parse_env_int64(std::getenv("GTEST_TOTAL_SHARDS"));
    if (!total_shards.has_value() || *total_shards <= 1) {
        return;
    }
    const auto hw = static_cast<int64_t>(std::thread::hardware_concurrency());
    const auto [default_cpu, default_io] = sharded_thread_counts(hw, *total_shards);

    auto& configs = *ConfigsMap::instance();
    apply_shard_thread_default(
            configs, "VersionStore.NumCPUThreads", "ARCTICDB_VersionStore_NumCPUThreads_int", default_cpu
    );
    apply_shard_thread_default(
            configs, "VersionStore.NumIOThreads", "ARCTICDB_VersionStore_NumIOThreads_int", default_io
    );
}

} // namespace arcticdb::test
