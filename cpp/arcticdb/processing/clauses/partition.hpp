/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/async/thread_count.hpp>
#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/pipeline/filter_segment.hpp>
#include <arcticdb/processing/clause_utils.hpp>
#include <arcticdb/util/configs_map.hpp>

namespace arcticdb {

template<typename Grouper, typename Bucketizer>
std::pair<std::vector<bucket_id>, std::vector<uint64_t>> get_buckets(
        const ColumnWithStrings& col, const Grouper& grouper, const Bucketizer& bucketizer
) {
    // Mapping from row to bucket
    // 255 reserved for Nones and NaNs in string/float columns
    // Faster to initialise to 255 and use a raw ptr for the output than to call emplace_back repeatedly
    std::vector<bucket_id> row_to_bucket(col.column_->last_row() + 1, std::numeric_limits<bucket_id>::max());
    auto out_ptr = row_to_bucket.data();
    // Tracks how many rows are in each bucket
    // Use to skip empty buckets, and presize columns in the output ProcessingUnit
    std::vector<uint64_t> bucket_counts(bucketizer.num_buckets(), 0);

    using TDT = typename Grouper::GrouperDescriptor;

    if (col.column_->is_sparse()) {
        arcticdb::for_each_enumerated<TDT>(*col.column_, [&] ARCTICDB_LAMBDA_INLINE(auto enumerating_it) {
            auto opt_group = grouper.group(enumerating_it.value(), col.string_pool_);
            if (ARCTICDB_LIKELY(opt_group.has_value())) {
                auto bucket = bucketizer.bucket(*opt_group);
                row_to_bucket[enumerating_it.idx()] = bucket;
                ++bucket_counts[bucket];
            }
        });
    } else {
        arcticdb::for_each<TDT>(*col.column_, [&](auto val) {
            auto opt_group = grouper.group(val, col.string_pool_);
            if (ARCTICDB_LIKELY(opt_group.has_value())) {
                auto bucket = bucketizer.bucket(*opt_group);
                *out_ptr++ = bucket;
                ++bucket_counts[bucket];
            } else {
                ++out_ptr;
            }
        });
    }
    return {std::move(row_to_bucket), std::move(bucket_counts)};
}

template<typename GrouperType, typename BucketizerType>
std::vector<ProcessingUnit> partition_processing_segment(
        ProcessingUnit& input, const ColumnName& grouping_column_name, bool dynamic_schema
) {

    std::vector<ProcessingUnit> output;
    auto get_result = input.get(ColumnName(grouping_column_name));
    if (std::holds_alternative<ColumnWithStrings>(get_result)) {
        auto partitioning_column = std::get<ColumnWithStrings>(get_result);
        details::visit_scalar(
                partitioning_column.column_->type(),
                [&output, &input, &partitioning_column](auto type_desc_tag) {
                    using TypeDescriptorTag = decltype(type_desc_tag);
                    using DescriptorType = std::decay_t<TypeDescriptorTag>;
                    using TagType = typename DescriptorType::DataTypeTag;
                    using ResolvedGrouperType = typename GrouperType::template Grouper<TypeDescriptorTag>;

                    // Partitioning on an empty column should return an empty composite
                    if constexpr (!is_empty_type(TagType::data_type)) {
                        ResolvedGrouperType grouper;
                        auto num_buckets =
                                ConfigsMap::instance()->get_int("Partition.NumBuckets", async::get_cpu_thread_count());
                        if (num_buckets > std::numeric_limits<bucket_id>::max()) {
                            log::version().warn(
                                    "GroupBy partitioning buckets capped at {} (received {})",
                                    std::numeric_limits<bucket_id>::max(),
                                    num_buckets
                            );
                            num_buckets = std::numeric_limits<bucket_id>::max();
                        }
                        std::vector<ProcessingUnit> procs{static_cast<bucket_id>(num_buckets)};
                        BucketizerType bucketizer(num_buckets);
                        auto [row_to_bucket, bucket_counts] = get_buckets(partitioning_column, grouper, bucketizer);
                        for (auto&& [input_idx, seg] : folly::enumerate(input.segments_.value())) {
                            auto new_segs = partition_segment(*seg, row_to_bucket, bucket_counts);
                            for (auto&& [output_idx, new_seg] : folly::enumerate(new_segs)) {
                                if (bucket_counts.at(output_idx) > 0) {
                                    auto& proc = procs.at(output_idx);
                                    if (!proc.segments_.has_value()) {
                                        proc.segments_ =
                                                std::make_optional<std::vector<std::shared_ptr<SegmentInMemory>>>();
                                        proc.row_ranges_ =
                                                std::make_optional<std::vector<std::shared_ptr<pipelines::RowRange>>>();
                                        proc.col_ranges_ =
                                                std::make_optional<std::vector<std::shared_ptr<pipelines::ColRange>>>();
                                    }
                                    proc.segments_->emplace_back(std::make_shared<SegmentInMemory>(std::move(new_seg)));
                                    proc.row_ranges_->emplace_back(input.row_ranges_->at(input_idx));
                                    proc.col_ranges_->emplace_back(input.col_ranges_->at(input_idx));
                                }
                            }
                        }
                        for (auto&& [idx, proc] : folly::enumerate(procs)) {
                            if (bucket_counts.at(idx) > 0) {
                                proc.bucket_ = idx;
                                output.emplace_back(std::move(proc));
                            }
                        }
                    }
                }
        );
    } else {
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                dynamic_schema, "Grouping column missing from row-slice in static schema symbol"
        );
    }
    return output;
}

template<typename GrouperType, typename BucketizerType>
struct PartitionClause {
    ClauseInfo clause_info_;
    std::shared_ptr<ComponentManager> component_manager_;
    ProcessingConfig processing_config_;
    std::string grouping_column_;

    explicit PartitionClause(const std::string& grouping_column) : grouping_column_(grouping_column) {
        clause_info_.input_columns_ = {grouping_column_};
    }
    PartitionClause() = delete;

    ARCTICDB_MOVE_COPY_DEFAULT(PartitionClause)

    [[nodiscard]] std::vector<std::vector<size_t>> structure_for_processing(std::vector<RangesAndKey>& ranges_and_keys
    ) {
        return structure_by_row_slice(ranges_and_keys);
    }

    [[nodiscard]] std::vector<std::vector<EntityId>> structure_for_processing(
            std::vector<std::vector<EntityId>>&& entity_ids_vec
    ) {
        return structure_by_row_slice(*component_manager_, std::move(entity_ids_vec));
    }

    [[nodiscard]] std::vector<EntityId> process(std::vector<EntityId>&& entity_ids) const {
        if (entity_ids.empty()) {
            return {};
        }
        auto proc = gather_entities<
                std::shared_ptr<SegmentInMemory>,
                std::shared_ptr<pipelines::RowRange>,
                std::shared_ptr<pipelines::ColRange>>(*component_manager_, std::move(entity_ids));
        std::vector<ProcessingUnit> partitioned_procs = partition_processing_segment<GrouperType, BucketizerType>(
                proc, ColumnName(grouping_column_), processing_config_.dynamic_schema_
        );
        std::vector<EntityId> output;
        for (auto&& partitioned_proc : partitioned_procs) {
            std::vector<EntityId> proc_entity_ids = push_entities(*component_manager_, std::move(partitioned_proc));
            output.insert(output.end(), proc_entity_ids.begin(), proc_entity_ids.end());
        }
        return output;
    }

    [[nodiscard]] const ClauseInfo& clause_info() const { return clause_info_; }

    void set_processing_config(const ProcessingConfig& processing_config) { processing_config_ = processing_config; }

    void set_component_manager(std::shared_ptr<ComponentManager> component_manager) {
        component_manager_ = component_manager;
    }

    FrameSchema modify_schema(FrameSchema&& schema) const {
        check_column_presence(schema, clause_info_.input_columns_, "GroupBy");
        return schema;
    }

    FrameSchema join_schemas(std::vector<FrameSchema>&&) const {
        util::raise_rte("GroupByClause::join_schemas should never be called");
    }

    [[nodiscard]] std::string to_string() const { return fmt::format("GROUPBY Column[\"{}\"]", grouping_column_); }
};

} // namespace arcticdb
