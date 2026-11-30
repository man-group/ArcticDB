/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <variant>

namespace arcticdb {

enum class ArrowOutputStringFormat : uint8_t { CATEGORICAL, LARGE_STRING, SMALL_STRING };

enum class PandasStringFormat : uint8_t { OBJECT, ARROW_LARGE_STRING, OBJECT_WITH_NANS_ONLY };

enum class PandasMissingValue : uint8_t { None, NaN };

enum class ArrowOutputFormat : uint8_t { PYARROW, POLARS };

/// The output format a read asks for. DecodeOptions holds the format the frame is decoded into.
/// SAME_AS_WRITE is PANDAS, PYARROW or POLARS depending on the normalization metadata of the data read.
enum class RequestedOutputFormat : uint8_t { PANDAS, PYARROW, POLARS, SAME_AS_WRITE };

struct PandasOutputConfig {
    PandasStringFormat default_string_format_ = PandasStringFormat::OBJECT;
};

/// String formats asked for by a read. An unset format is taken from the normalization metadata of the data read.
struct ArrowOutputConfig {
    std::optional<ArrowOutputStringFormat> default_string_format_ = std::nullopt;
    std::unordered_map<std::string, std::optional<ArrowOutputStringFormat>> per_column_string_format_ = {};
};

/// The string format of every output field, resolved against the normalization metadata of the data read
struct ResolvedArrowOutputConfig {
    ArrowOutputFormat output_format_ = ArrowOutputFormat::PYARROW;
    std::unordered_map<std::string, ArrowOutputStringFormat> string_format_per_field_ = {};
    ArrowOutputStringFormat default_string_format_ = ArrowOutputStringFormat::LARGE_STRING;
};

using ResolvedOutputConfig = std::variant<PandasOutputConfig, ResolvedArrowOutputConfig>;

} // namespace arcticdb
