/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <string>
#include <string_view>

namespace arcticdb::util {

[[nodiscard]] inline std::string_view convert_to_utf8_if_needed(const std::string_view& input) {
    return input; // Already UTF-8
}

[[nodiscard]] inline std::string convert_to_utf8_if_needed(const std::string& input) {
    return input; // Already UTF-8
}

[[nodiscard]] std::string convert_to_utf8_if_needed(const std::u32string_view& input);

[[nodiscard]] std::string convert_to_utf8_if_needed(const std::u32string& input);

[[nodiscard]] std::u32string convert_to_utf32(const std::string& input);

} // namespace arcticdb::util
