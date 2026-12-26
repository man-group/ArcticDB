/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/async/batch_read_args.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/stream/stream_source.hpp>

#include <folly/futures/Future.h>

namespace arcticdb::stream {

void StreamSource::read_ignoring_key_not_found(KeySizeCalculators&& calculators) {
    if (calculators.empty()) {
        return;
    }

    std::vector<folly::Future<folly::Unit>> res;
    for (auto&& fut : batch_read_compressed(std::move(calculators), BatchReadArgs{})) {
        // Ignore some exceptions, someone might be deleting while we scan
        res.push_back(std::move(fut).thenValue([](auto&&) { return folly::Unit{}; }
        ).thenError(folly::tag_t<storage::KeyNotFoundException>{}, [](auto&&) { return folly::Unit{}; }));
    }

    folly::collect(res).get();
}

} // namespace arcticdb::stream
