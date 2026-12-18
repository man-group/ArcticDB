/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/collection_utils.hpp>

#include <folly/futures/Future.h>

namespace arcticdb::async {

/// Like folly::collect, but completes only once every future has completed, rethrowing the first exception. Use when
/// the tasks read memory owned by the caller (e.g. a Python source), which may be freed as soon as an exception
/// propagates.
template<typename T>
folly::SemiFuture<std::vector<T>> collect_all_then_rethrow(std::vector<folly::Future<T>>&& futures) {
    return folly::collectAll(std::move(futures)).deferValue([](std::vector<folly::Try<T>>&& tries) {
        auto values = util::reserve_vector<T>(tries.size());
        for (auto& t : tries) {
            values.emplace_back(std::move(t).value());
        }
        return values;
    });
}

} // namespace arcticdb::async
