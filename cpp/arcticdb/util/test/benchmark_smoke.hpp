/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <algorithm>
#include <cstdlib>
#include <string_view>
#include <type_traits>

#include <benchmark/benchmark.h>

namespace arcticdb::test {

// Portable alias across google-benchmark <= 1.9.1 (benchmark::internal::Benchmark) and >= 1.9.2 (benchmark::Benchmark).
using Benchmark = std::remove_pointer_t<
        decltype(benchmark::RegisterBenchmark("", static_cast<void (*)(benchmark::State&)>(nullptr)))>;

namespace detail {

inline bool ascii_iequals(std::string_view a, std::string_view b) noexcept {
    return std::ranges::equal(a, b, [](char x, char y) {
        auto lower = [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; };
        return lower(x) == lower(y);
    });
}

inline bool is_truthy_env(const char* raw) noexcept {
    if (raw == nullptr || *raw == '\0') {
        return false;
    }
    const std::string_view sv(raw);
    return !ascii_iequals(sv, "0") && !ascii_iequals(sv, "false") && !ascii_iequals(sv, "off") &&
           !ascii_iequals(sv, "no");
}

} // namespace detail

// Opt-in smoke mode (default off so local runs and master/nightly CI keep full benchmark sizes).
inline bool is_ci_benchmark_smoke() noexcept {
    if (detail::is_truthy_env(std::getenv("ARCTICDB_BENCHMARK_FULL"))) {
        return false;
    }
    return detail::is_truthy_env(std::getenv("ARCTICDB_BENCHMARK_SMOKE"));
}

} // namespace arcticdb::test
