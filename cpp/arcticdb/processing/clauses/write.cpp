/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/processing/clauses/write.hpp>
#include <arcticdb/storage/key_segment_pair.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/stream/index.hpp>

#include <folly/futures/Future.h>

namespace arcticdb {

using namespace pipelines;

WriteClause::WriteClause(
        const IndexPartialKey& index_partial_key, std::shared_ptr<DeDupMap> dedup_map, std::shared_ptr<Store> store,
        ProcessingStructure input_processing_structure, const bool encode
) :
    index_partial_key_(index_partial_key),
    dedup_map_(std::move(dedup_map)),
    store_(std::move(store)),
    encode_(encode) {
    clause_info_.input_structure_ = input_processing_structure;
    clause_info_.output_structure_ = clause_info_.input_structure_;
    clause_info_.can_combine_with_column_selection_ = false;
}

std::vector<std::vector<size_t>> WriteClause::structure_for_processing(std::vector<RangesAndKey>&) {
    internal::raise<ErrorCode::E_ASSERTION_FAILURE>("WriteClause should never be first in the pipeline");
}

std::vector<std::vector<EntityId>> WriteClause::structure_for_processing(std::vector<std::vector<EntityId>>&&) {
    internal::raise<ErrorCode::E_ASSERTION_FAILURE>("WriteClause should never restructure entities");
}

std::vector<EntityId> WriteClause::process(std::vector<EntityId>&& entity_ids) const {
    if (entity_ids.empty()) {
        return {};
    }
    encode_ ? process_uncompressed(entity_ids) : process_compressed(entity_ids);
    return entity_ids;
}

void WriteClause::process_uncompressed(const std::vector<EntityId>& entity_ids) const {
    const auto proc =
            gather_entities<std::shared_ptr<SegmentInMemory>, std::shared_ptr<RowRange>, std::shared_ptr<ColRange>>(
                    *component_manager_, entity_ids
            );
    for (size_t i = 0; i < proc.segments_->size(); ++i) {
        const SegmentInMemory& segment = *(*proc.segments_)[i];
        const RowRange& row_range = *(*proc.row_ranges_)[i];
        const ColRange& col_range = *(*proc.col_ranges_)[i];
        stream::PartialKey partial_key = create_partial_key(segment, row_range);
        component_manager_->add_components(
                entity_ids[i],
                std::make_shared<folly::Future<SliceAndKey>>(store_->compress_and_schedule_async_write(
                        std::make_tuple(std::move(partial_key), segment, FrameSlice(col_range, row_range)), dedup_map_
                ))
        );
    }
}

void WriteClause::process_compressed(const std::vector<EntityId>& entity_ids) const {
    auto [segments, row_ranges, col_ranges, atom_keys] = component_manager_->get_and_remove_components<
            std::shared_ptr<Segment>,
            std::shared_ptr<RowRange>,
            std::shared_ptr<ColRange>,
            std::shared_ptr<AtomKey>>(entity_ids);
    for (size_t i = 0; i < segments.size(); ++i) {
        // AtomKey expected to have correct start/end index, content hash, and type
        // Stream id, version id, and creation ts set from index_partial_key_ and store clock
        const auto& original_key = *atom_keys.at(i);
        auto modified_key = AtomKeyBuilder()
                                    .version_id(index_partial_key_.version_id)
                                    .creation_ts(store_->current_timestamp())
                                    .start_index(original_key.start_index())
                                    .end_index(original_key.end_index())
                                    .content_hash(original_key.content_hash())
                                    .build(index_partial_key_.id, original_key.type());
        storage::KeySegmentPair ks{modified_key, std::move(*segments.at(i))};
        component_manager_->add_components(
                entity_ids[i],
                std::make_shared<folly::Future<SliceAndKey>>(store_->write_compressed(ks).thenValueInline(
                        [row_range = row_ranges.at(i), col_range = col_ranges.at(i), modified_key](auto&&) {
                            return SliceAndKey{FrameSlice{*col_range, *row_range}, modified_key};
                        }
                ))
        );
    }
}

stream::PartialKey WriteClause::create_partial_key(const SegmentInMemory& segment, const RowRange& row_range) const {
    if (segment.descriptor().index().type() == IndexDescriptor::Type::ROWCOUNT) {
        return stream::PartialKey{
                .key_type = KeyType::TABLE_DATA,
                .version_id = index_partial_key_.version_id,
                .stream_id = index_partial_key_.id,
                .start_index = static_cast<timestamp>(row_range.first),
                .end_index = static_cast<timestamp>(row_range.second)
        };
    } else if (segment.descriptor().index().type() == IndexDescriptor::Type::TIMESTAMP) {
        const timestamp start_ts = std::get<timestamp>(stream::TimeseriesIndex::start_value_for_segment(segment));
        const timestamp end_ts =
                std::get<timestamp>(end_index_generator(stream::TimeseriesIndex::end_value_for_segment(segment)));
        return stream::PartialKey{
                .key_type = KeyType::TABLE_DATA,
                .version_id = index_partial_key_.version_id,
                .stream_id = index_partial_key_.id,
                .start_index = start_ts,
                .end_index = end_ts
        };
    }
    internal::raise<ErrorCode::E_ASSERTION_FAILURE>("Unknown index encountered in WriteClause");
}

const ClauseInfo& WriteClause::clause_info() const { return clause_info_; }

void WriteClause::set_processing_config(const ProcessingConfig&) {}

void WriteClause::set_component_manager(std::shared_ptr<ComponentManager> component_manager) {
    component_manager_ = std::move(component_manager);
}

FrameSchema WriteClause::modify_schema(FrameSchema&& schema) const { return schema; }

FrameSchema WriteClause::join_schemas(std::vector<FrameSchema>&&) const {
    util::raise_rte("WriteClause::join_schemas should never be called");
}

std::string WriteClause::to_string() const { return "Write"; }

} // namespace arcticdb
