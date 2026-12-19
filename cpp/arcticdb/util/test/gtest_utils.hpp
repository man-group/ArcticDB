/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */
#pragma once

// Macro to skip tests when running on Windows
#ifdef _WIN32
#define SKIP_WIN(REASON) GTEST_SKIP() << "Skipping test on Windows, reason: " << '[' << #REASON << ']'
#else
#define SKIP_WIN(REASON) (void)0
#endif

// Macro to skip tests when running on Mac
#ifdef __APPLE__
#define SKIP_MAC(REASON) GTEST_SKIP() << "Skipping test on Mac, reason: " << '[' << #REASON << ']'
#else
#define SKIP_MAC(REASON) (void)0
#endif

#include <arcticdb/util/constructors.hpp>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace arcticdb::test {

inline int64_t current_pid() noexcept {
#ifdef _WIN32
    return static_cast<int64_t>(::_getpid());
#else
    return static_cast<int64_t>(::getpid());
#endif
}

inline std::filesystem::path process_temp_path(std::string_view prefix) {
    return std::filesystem::temp_directory_path() / (std::string(prefix) + "_" + std::to_string(current_pid()));
}

inline std::filesystem::path unique_temp_path(std::string_view prefix) {
    static std::atomic<uint64_t> counter{0};
    auto path = process_temp_path(prefix);
    path += "_" + std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
    return path;
}

struct ScopedTempPath {
    std::filesystem::path path;

    explicit ScopedTempPath(std::filesystem::path p) : path(std::move(p)) {}
    ARCTICDB_NO_MOVE_OR_COPY(ScopedTempPath)

    ~ScopedTempPath() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

} // namespace arcticdb::test
