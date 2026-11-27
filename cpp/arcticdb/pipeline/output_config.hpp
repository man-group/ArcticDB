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

/// SAME_AS_WRITE outputs data written as Arrow as ARROW, with the library it was written with, and all other data as
/// PANDAS. It is resolved to one of the two once the normalization metadata of the data read is known.
enum class OutputConfigFormat : uint8_t { PANDAS, ARROW, SAME_AS_WRITE };

/// Holds both configs, so that SAME_AS_WRITE can resolve to either. format_ selects the one in use.
struct OutputConfig {
    OutputConfig() = default;

    // Implicit, so that a single config can be passed where an OutputConfig is expected
    OutputConfig(PandasOutputConfig pandas) : pandas_(pandas) {}

    OutputConfig(ArrowOutputConfig arrow) : format_(OutputConfigFormat::ARROW), arrow_(std::move(arrow)) {}

    static OutputConfig same_as_write(PandasOutputConfig pandas, ArrowOutputConfig arrow) {
        OutputConfig config{std::move(arrow)};
        config.format_ = OutputConfigFormat::SAME_AS_WRITE;
        config.pandas_ = pandas;
        return config;
    }

    OutputConfigFormat format_ = OutputConfigFormat::PANDAS;
    PandasOutputConfig pandas_;
    ArrowOutputConfig arrow_;
};

} // namespace arcticdb
