/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <concepts>
#include <type_traits>

namespace arcticdb::util {
template<std::integral T>
constexpr T ceil_div(T a, T b) {
    const T q = static_cast<T>(a / b);
    const T r = static_cast<T>(a % b);
    if constexpr (std::is_signed_v<T>) {
        // Truncation rounds toward zero, which is already the ceiling when the
        // true quotient is negative. Round up only if the signs match.
        return static_cast<T>(q + ((r != 0 && ((r > 0) == (b > 0))) ? 1 : 0));
    } else {
        return static_cast<T>(q + (r != 0 ? 1 : 0));
    }
}
} // namespace arcticdb::util
