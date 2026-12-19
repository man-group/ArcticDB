/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/stream_descriptor.hpp>
#include <entt/entity/fwd.hpp>
#include <folly/Poly.h>

#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

namespace arcticdb {

namespace pipelines {
struct RangesAndKey;
} // namespace pipelines

using EntityId = entt::entity;

struct ClauseInfo;
struct ProcessingConfig;
class ComponentManager;

struct IClause {
    template<class Base>
    struct Interface : Base {
        // Reorders ranges_and_keys into the order they should be queued up to be read from storage.
        // Returns a vector where each element is a vector of indexes into ranges_and_keys representing the segments
        // needed for one ProcessingUnit.
        [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(
                std::vector<pipelines::RangesAndKey>& ranges_and_keys
        ) {
            return folly::poly_call<0>(*this, ranges_and_keys);
        }

        [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
                std::vector<std::vector<EntityId>>&& entity_ids_vec
        ) {
            return folly::poly_call<1>(*this, std::move(entity_ids_vec));
        }

        [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const {
            return folly::poly_call<2>(*this, std::move(entity_ids));
        }

        [[nodiscard]] const ClauseInfo& clause_info() const { return folly::poly_call<3>(*this); };

        void set_processing_config(const ProcessingConfig& processing_config) {
            folly::poly_call<4>(*this, processing_config);
        }

        void set_component_manager(std::shared_ptr<ComponentManager> component_manager) {
            folly::poly_call<5>(*this, component_manager);
        }

        entity::FrameSchema modify_schema(entity::FrameSchema&& schema) const {
            return folly::poly_call<6>(*this, std::move(schema));
        }

        entity::FrameSchema join_schemas(std::vector<entity::FrameSchema>&& input_schemas) const {
            return folly::poly_call<7>(*this, std::move(input_schemas));
        }
    };

    template<class T>
    using Members = folly::PolyMembers<
            folly::sig<std::vector<std::vector<size_t>>(std::vector<pipelines::RangesAndKey>&)>(
                    &T::structure_for_processing
            ),
            folly::sig<std::vector<std::vector<EntityId>>(std::vector<std::vector<EntityId>>&&)>(
                    &T::structure_for_processing
            ),
            &T::process, &T::clause_info, &T::set_processing_config, &T::set_component_manager, &T::modify_schema,
            &T::join_schemas>;
};

using Clause = folly::Poly<IClause>;

} // namespace arcticdb
