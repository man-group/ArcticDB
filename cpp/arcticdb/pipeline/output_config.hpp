/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <variant>

namespace arcticdb {

enum class ArrowOutputStringFormat : uint8_t { CATEGORICAL, LARGE_STRING, SMALL_STRING, UNSPECIFIED };

enum class PandasStringFormat : uint8_t { OBJECT, ARROW_LARGE_STRING, OBJECT_WITH_NANS_ONLY };

enum class PandasMissingValue : uint8_t { None, NaN };

enum class ArrowOutputFormat : uint8_t { PYARROW, POLARS };

struct PandasOutputConfig {
    PandasStringFormat default_string_format_ = PandasStringFormat::OBJECT;
};

struct ArrowOutputConfig {
    // Needed only for ArrowOutputStringFormat::UNSPECIFIED, as Polars doesn't support SMALL_STRING. When unspecified,
    // data written as small string will get read back into large string if Polars is the output format
    ArrowOutputFormat output_format = ArrowOutputFormat::PYARROW;
    ArrowOutputStringFormat default_string_format_ = ArrowOutputStringFormat::UNSPECIFIED;
    std::unordered_map<std::string, ArrowOutputStringFormat> per_column_string_format_ = {};
};

/// OutputFormat.AUTO. ReadOptions::output_config_for_frame resolves it to pandas_, or for data written
/// as Arrow to arrow_ with the ArrowOutputFormat the data was written with.
struct AutoOutputConfig {
    PandasOutputConfig pandas_;
    ArrowOutputConfig arrow_;
};

using OutputConfig = std::variant<PandasOutputConfig, ArrowOutputConfig, AutoOutputConfig>;

} // namespace arcticdb
