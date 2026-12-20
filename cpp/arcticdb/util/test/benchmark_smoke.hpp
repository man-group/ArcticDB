/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <cctype>
#include <cstdlib>
#include <string>
#include <type_traits>

#include <benchmark/benchmark.h>

namespace arcticdb::test {

// Portable alias across google-benchmark <= 1.9.1 (benchmark::internal::Benchmark) and >= 1.9.2 (benchmark::Benchmark).
using Benchmark = std::remove_pointer_t<
        decltype(benchmark::RegisterBenchmark("", static_cast<void (*)(benchmark::State&)>(nullptr)))>;

inline bool is_ci_benchmark_smoke() {
    auto is_truthy_value = [](const char* raw) {
        if (raw == nullptr || raw[0] == '\0') {
            return false;
        }
        std::string lower(raw);
        for (char& ch : lower) {
            ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        }
        return lower != "0" && lower != "false";
    };
    if (is_truthy_value(std::getenv("ARCTICDB_BENCHMARK_FULL"))) {
        return false;
    }
    if (const char* smoke = std::getenv("ARCTICDB_BENCHMARK_SMOKE"); smoke != nullptr && smoke[0] != '\0') {
        return is_truthy_value(smoke);
    }
    return is_truthy_value(std::getenv("GITHUB_ACTIONS"));
}

} // namespace arcticdb::test
