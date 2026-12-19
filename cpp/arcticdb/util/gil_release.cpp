/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/util/gil_release.hpp>

#include <atomic>

namespace arcticdb {

namespace {
std::atomic<const GilReleaseHooks*> g_gil_hooks{nullptr};
} // namespace

const GilReleaseHooks* register_gil_release_hooks(const GilReleaseHooks* hooks) noexcept {
    auto prev = g_gil_hooks.load(std::memory_order_acquire);
    if (prev != hooks) {
        prev = g_gil_hooks.exchange(hooks, std::memory_order_acq_rel);
    }
    return prev;
}

const GilReleaseHooks* get_gil_release_hooks() noexcept { return g_gil_hooks.load(std::memory_order_acquire); }

} // namespace arcticdb
