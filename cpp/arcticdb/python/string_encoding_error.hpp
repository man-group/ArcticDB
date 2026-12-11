/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/util/preprocess.hpp>

namespace arcticdb::convert {

struct ARCTICDB_VISIBILITY_HIDDEN StringEncodingError {
    StringEncodingError() = default;
    explicit StringEncodingError(std::string_view error_message) : error_message_(error_message) {}

    [[noreturn]] void raise(std::string_view column_name, size_t offset_in_frame = 0) {
        user_input::raise<ErrorCode::E_INVALID_USER_ARGUMENT>(
                "String encoding failed in column '{}', row {}, error '{}'",
                column_name,
                row_index_in_slice_ + offset_in_frame,
                error_message_
        );
    }

    size_t row_index_in_slice_ = 0UL;
    std::string error_message_;
};

} // namespace arcticdb::convert
