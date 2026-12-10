/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <folly/ExceptionWrapper.h>

namespace arcticdb {

template<typename... Exceptions>
bool is_compatible_with_any(const folly::exception_wrapper& ew) noexcept {
    return (ew.template is_compatible_with<Exceptions>() || ...);
}

} // namespace arcticdb
