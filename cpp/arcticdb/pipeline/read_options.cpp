/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/stream/index.hpp>

namespace arcticdb {

[[nodiscard]] ArrowOutputStringFormat ReadOptions::arrow_string_format_for_column(std::string_view name) const {
    return util::variant_match(
            data_->output_config_,
            [&](const ArrowOutputConfig& arrow) -> ArrowOutputStringFormat {
                auto try_find = [&](std::string_view n) -> std::optional<ArrowOutputStringFormat> {
                    auto it = arrow.per_column_string_format_.find(std::string{n});
                    return it != arrow.per_column_string_format_.end() ? std::optional{it->second} : std::nullopt;
                };
                if (auto fmt = try_find(name))
                    return *fmt;
                // This could give the incorrect return type if:
                //  - The user has explicitly named a column "__idx__blah"
                //  - The user has NOT specified a string return type for column "__idx__blah"
                //  - The user HAS specified a string return type for column "blah"
                // This seems vanishingly unlikely, and to fix would require pushing knowledge of Pandas multiindex
                // field counts and fake field positions deep into the decoding pipeline, which is architecturally
                // undesirable if it can be avoided. See test_explicit_string_format__idx__prefix and issue
                // 10679807500
                if (auto demangled = stream::demangled_name(name)) {
                    if (auto fmt = try_find(*demangled))
                        return *fmt;
                }
                return arrow.default_string_format_;
            },
            [](const PandasOutputConfig& pandas) -> ArrowOutputStringFormat {
                util::check(
                        pandas.default_string_format_ == PandasStringFormat::ARROW_LARGE_STRING,
                        "Arrow string format requested for a non-arrow column"
                );
                return ArrowOutputStringFormat::LARGE_STRING;
            },
            [](const AutoOutputConfig&) -> ArrowOutputStringFormat { raise_unresolved(); }
    );
}

} // namespace arcticdb
