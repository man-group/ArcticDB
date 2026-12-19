/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/types.hpp>

#include <memory>
#include <string>
#include <utility>
#include <variant>

namespace arcticdb::pipelines {

struct SnapshotVersionQuery {
    entity::SnapshotId name_;
};

struct TimestampVersionQuery {
    entity::timestamp timestamp_;
    bool iterate_snapshots_if_tombstoned;
};

struct SpecificVersionQuery {
    entity::SignedVersionId version_id_;
    bool iterate_snapshots_if_tombstoned;
};

struct PreloadedIndexQuery;

using VersionQueryType = std::variant<
        std::monostate, // Represents "latest"
        SnapshotVersionQuery, TimestampVersionQuery, SpecificVersionQuery, std::shared_ptr<PreloadedIndexQuery>>;

struct VersionQuery {
    VersionQueryType content_;

    void set_snap_name(const std::string& snap_name) { content_ = SnapshotVersionQuery{snap_name}; }

    void set_timestamp(entity::timestamp ts, bool iterate_snapshots_if_tombstoned) {
        content_ = TimestampVersionQuery{ts, iterate_snapshots_if_tombstoned};
    }

    void set_version(entity::SignedVersionId version, bool iterate_snapshots_if_tombstoned) {
        content_ = SpecificVersionQuery{version, iterate_snapshots_if_tombstoned};
    }

    void set_preloaded_index(std::shared_ptr<PreloadedIndexQuery> preloaded_index_query) {
        content_ = std::move(preloaded_index_query);
    }
};

} // namespace arcticdb::pipelines
