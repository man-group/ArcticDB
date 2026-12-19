/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/util/text_encoding_conversion.hpp>

#include <boost/locale.hpp>

namespace arcticdb::util {

[[nodiscard]] std::string convert_to_utf8_if_needed(const std::u32string_view& input) {
    return boost::locale::conv::utf_to_utf<char>(std::u32string(input));
}

[[nodiscard]] std::string convert_to_utf8_if_needed(const std::u32string& input) {
    return boost::locale::conv::utf_to_utf<char>(input);
}

[[nodiscard]] std::u32string convert_to_utf32(const std::string& input) {
    return boost::locale::conv::utf_to_utf<char32_t>(input);
}

} // namespace arcticdb::util
