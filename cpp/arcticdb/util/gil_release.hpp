/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <cstddef>

namespace arcticdb {

inline constexpr std::size_t kGilReleaseStorageSize = 64;

struct GilReleaseHooks {
    bool (*release)(void* storage, std::size_t size) = nullptr;
    void (*restore)(void* storage) noexcept = nullptr;
};

const GilReleaseHooks* register_gil_release_hooks(const GilReleaseHooks* hooks) noexcept;
const GilReleaseHooks* get_gil_release_hooks() noexcept;

class ScopedGilRelease {
  public:
    ScopedGilRelease() : hooks_(get_gil_release_hooks()) {
        if (hooks_ != nullptr && hooks_->release != nullptr && hooks_->restore != nullptr) {
            released_ = hooks_->release(storage_, sizeof(storage_));
        }
    }

    ~ScopedGilRelease() {
        if (released_) {
            hooks_->restore(storage_);
        }
    }

    ScopedGilRelease(const ScopedGilRelease&) = delete;
    ScopedGilRelease& operator=(const ScopedGilRelease&) = delete;
    ScopedGilRelease(ScopedGilRelease&&) = delete;
    ScopedGilRelease& operator=(ScopedGilRelease&&) = delete;

  private:
    alignas(std::max_align_t) std::byte storage_[kGilReleaseStorageSize];
    const GilReleaseHooks* hooks_ = nullptr;
    bool released_ = false;
};

} // namespace arcticdb
