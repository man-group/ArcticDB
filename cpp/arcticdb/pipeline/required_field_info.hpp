/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/frame_schema.hpp>
#include <arcticdb/entity/stream_descriptor.hpp>

namespace arcticdb::pipelines::index {

// The shape of a frame's required fields - its index columns, plus its value column if it is a Series. Those are
// always the leading fields of the descriptor, so a count of them says where the data columns begin.
struct RequiredFieldInfo {
    bool has_multi_index{false};
    bool has_series_value_column{false};
    // Index levels occupying a leading descriptor field. Zero for a range index, whose name is held only in the
    // normalization metadata. Cannot be derived from the count alone, as a one-level multi-index is legal.
    size_t num_physical_indices{0};

    [[nodiscard]] size_t num_physical_required_columns() const {
        return num_physical_indices + (has_series_value_column ? 1 : 0);
    }
};

RequiredFieldInfo required_fields_info(
        const StreamDescriptor& stream_desc,
        const std::optional<proto::descriptors::NormalizationMetadata>& norm_meta = std::nullopt
);

RequiredFieldInfo required_fields_info(const FrameSchema& schema);

} // namespace arcticdb::pipelines::index
