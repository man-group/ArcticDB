/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_core_internal.hpp>

#include <arcticdb/arrow/arrow_schema_utils.hpp>
#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/column_store/column_reslicer.hpp>
#include <arcticdb/pipeline/column_mapping.hpp>
#include <arcticdb/pipeline/column_stats.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/processing/component_manager.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/version/schema_checks.hpp>
#include <arcticdb/version/version_utils.hpp>
#include <column_stats.pb.h>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;
namespace ranges = std::ranges;

AtomKey index_key_to_column_stats_key(const IndexTypeKey& index_key) {
    // Note that we use the creation timestamp and content hash of the related index key
    // This gives a strong paper-trail if archaeology is required
    return atom_key_builder()
            .version_id(index_key.version_id())
            .creation_ts(index_key.creation_ts())
            .content_hash(index_key.content_hash())
            .build(index_key.id(), KeyType::COLUMN_STATS);
}

void create_column_stats_impl(
        const std::shared_ptr<Store>& store, const VersionedItem& versioned_item, const ReadOptions& read_options,
        const std::shared_ptr<ReadQuery>& read_query
) {
    using namespace arcticdb::pipelines;
    auto column_stats_key = index_key_to_column_stats_key(versioned_item.key_);
    const bool range_given = read_query->has_row_filtering();

    auto index_future = store->read(versioned_item.key_);
    std::optional<folly::Try<std::pair<VariantKey, SegmentInMemory>>> column_stats_try;
    if (range_given) {
        storage::ReadKeyOpts stats_read_opts{.dont_warn_about_missing_key = true};
        column_stats_try = store->read(column_stats_key, stats_read_opts).getTry();
    }
    auto index_try = std::move(index_future).getTry();

    if (index_try.hasException()) {
        throw storage::NoDataFoundException(fmt::format(
                "When trying to read version {} of symbol `{}`, failed to read key {}: {}",
                versioned_item.key_.version_id(),
                versioned_item.key_.id(),
                versioned_item.key_,
                index_try.exception().what()
        ));
    }

    IndexInformation index_info(std::move(index_try).value(), std::nullopt);

    schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
            variant_key_type(index_info.index_.first) != KeyType::MULTI_KEY,
            "Column stats generation not supported with recursively normalized symbols"
    );
    const auto& tsd = index_info.index_.second.index_descriptor();
    schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA>(
            tsd.proto().normalization().input_type_case() !=
                    arcticdb::proto::descriptors::NormalizationMetadata::InputTypeCase::kMsgPackFrame,
            "Cannot create column stats on pickled data"
    );
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !read_query->index_range.has_value() || tsd.index().type() == IndexDescriptor::Type::TIMESTAMP,
            "date_range is only supported for timestamp-indexed symbols when creating column stats"
    );

    ColumnStats column_stats{tsd};
    if (column_stats.empty()) {
        return;
    }

    auto clause = column_stats.clause();
    if (!clause.has_value()) {
        log::version().warn("Cannot create empty column stats");
        return;
    }

    std::vector<ColumnStatsRow> old_column_stats_rows;
    if (column_stats_try) {
        if (column_stats_try->hasException<storage::KeyNotFoundException>()) {
            // no stats yet, nothing to preserve
        } else {
            column_stats_try->throwUnlessValue();
            old_column_stats_rows = decode_column_stats_segment(column_stats_try->value().second);
        }
    }

    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = versioned_item.key_.id();
    read_query->add_clauses(std::vector{std::make_shared<Clause>(std::move(*clause))});
    read_indexed_keys_to_pipeline(pipeline_context, *read_query, read_options, index_info);

    // Now pipeline_context->slice_and_keys_ contains all the slices that have any intersection with the requested range
    // and we're about to recalculate them. So drop them from old_column_stats_rows. Our end result will be the union of
    // old_column_stats_rows and the recalculated stats so this exercise is to avoid duplicate rows.
    std::unordered_set<RowRange, RowRange::Hasher> in_range;
    for (const auto& sk : pipeline_context->slice_and_keys_) {
        in_range.insert(sk.slice().rows());
    }
    std::erase_if(old_column_stats_rows, [&in_range](const ColumnStatsRow& c) {
        return in_range.contains(c.row_range);
    });

    auto component_manager = std::make_shared<ComponentManager>();
    auto processed_entity_ids =
            read_and_schedule_processing(store, pipeline_context, read_query, read_options, component_manager).get();

    auto [new_column_stats_rows] = component_manager->get_components<ColumnStatsRow>(processed_entity_ids);
    if (new_column_stats_rows.empty()) {
        return;
    }

    new_column_stats_rows.insert(
            new_column_stats_rows.end(),
            std::make_move_iterator(old_column_stats_rows.begin()),
            std::make_move_iterator(old_column_stats_rows.end())
    );
    SegmentInMemory new_segment =
            build_column_stats_segment(std::move(new_column_stats_rows), pipeline_context->on_disk_descriptor());
    util::check(new_segment.metadata(), "new_segment should always have metadata");
    new_segment.descriptor().set_id(versioned_item.key_.id());

    storage::UpdateOpts update_opts;
    update_opts.upsert_ = true;
    store->update(column_stats_key, std::move(new_segment), update_opts).get();
}

void drop_column_stats_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item) {
    storage::RemoveOpts remove_opts;
    remove_opts.ignores_missing_key_ = true;
    auto column_stats_key = index_key_to_column_stats_key(versioned_item.key_);
    store->remove_key(column_stats_key, remove_opts).get();
}

FrameAndDescriptor read_column_stats_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item) {
    auto column_stats_key = index_key_to_column_stats_key(versioned_item.key_);
    // Remove try-catch once AsyncStore methods raise the new error codes themselves
    try {
        auto segment = store->read_compressed(column_stats_key).get().segment_ptr();
        auto segment_in_memory = decode_segment(*segment, AllocationType::DETACHABLE);
        const auto num_rows = segment_in_memory.row_count();
        for (auto i = 0u; i < segment_in_memory.num_columns(); ++i) {
            auto& column = segment_in_memory.column(i);
            if (column.is_sparse()) {
                auto sparse_map = column.sparse_map();
                sparse_map.resize(num_rows);
                column.unsparsify(num_rows);
                create_dense_bitmap_if_any_nulls(0, sparse_map, column);
            }
        }
        TimeseriesDescriptor tsd;
        tsd.set_total_rows(segment_in_memory.row_count());
        tsd.set_stream_descriptor(segment_in_memory.descriptor());
        return {SegmentInMemory(std::move(segment_in_memory)), tsd, {}};
    } catch (const std::exception& e) {
        storage::raise<ErrorCode::E_KEY_NOT_FOUND>("Failed to read column stats key: {}", e.what());
    }
}

ColumnStats get_column_stats_info_impl(const std::shared_ptr<Store>& store, const VersionedItem& versioned_item) {
    auto column_stats_key = index_key_to_column_stats_key(versioned_item.key_);
    // Remove try-catch once AsyncStore methods raise the new error codes themselves
    try {
        storage::ReadKeyOpts read_opts;
        read_opts.dont_warn_about_missing_key = true;
        auto metadata = store->read_metadata(column_stats_key, read_opts).get().second;
        if (!metadata) {
            log::version().warn("Found Column Stats key without metadata? {}", column_stats_key);
            return ColumnStats{{}};
        }
        auto tsd = store->read_timeseries_descriptor(versioned_item.key_).get().second;

        arcticc::pb2::column_stats_pb2::ColumnStatsHeader column_stats_header;
        bool unpacked = metadata->UnpackTo(&column_stats_header);
        util::check(unpacked, "Failed to unpack column stats header while getting column stats info");
        return ColumnStats{column_stats_header, tsd};
    } catch (const std::exception& e) {
        storage::raise<ErrorCode::E_KEY_NOT_FOUND>("Failed to read column stats key: {}", e.what());
    }
}

folly::Future<CompactDataInfo> compact_data_explain_plan_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, uint64_t rows_per_segment
) {
    return read_index_key_without_column_stats(store, *update_info.previous_index_key_)
            .thenValueInline(
                    [store, update_info = update_info, rows_per_segment](IndexInformation&& index_information
                    ) -> CompactDataInfo {
                        VersionIdentifier resolved_version =
                                std::make_shared<IndexInformation>(std::move(index_information));
                        ReadQuery read_query;
                        auto pipeline_context =
                                setup_pipeline_context(store, std::move(resolved_version), read_query, {});
                        auto ranges_and_keys = generate_ranges_and_keys(*pipeline_context);
                        if (ranges_and_keys.empty()) {
                            return {{},
                                    {},
                                    update_info.previous_index_key_->version_id(),
                                    update_info.previous_index_key_->version_id()};
                        }
                        // Extract the unique row ranges
                        std::set<RowRange> row_ranges;
                        std::vector<uint64_t> row_slices_before;
                        for (const auto& range_and_key : ranges_and_keys) {
                            const auto& row_range = range_and_key.row_range();
                            if (row_ranges.insert(row_range).second) {
                                if (row_slices_before.empty()) {
                                    util::check(
                                            row_range.first == 0,
                                            "Unexpected non-zero first row-range entry {}",
                                            row_range.first
                                    );
                                    row_slices_before.emplace_back(0);
                                } else {
                                    util::check(
                                            row_range.first == row_slices_before.back(),
                                            "Unexpected mismatch between row ranges {} != {}",
                                            row_range.first,
                                            row_slices_before.back()
                                    );
                                }
                                row_slices_before.emplace_back(row_range.second);
                            }
                        }
                        CompactDataClause clause{rows_per_segment};
                        std::vector<uint64_t> row_slices_after;
                        VersionId version_id_after;
                        // If there is only 1 segment, and it has fewer than min_rows_per_segment, then the compaction
                        // will be a no-op
                        if (clause.row_ranges_all_acceptable_lengths(row_ranges) ||
                            (row_ranges.size() == 1 && row_ranges.cbegin()->diff() < clause.min_rows_per_segment_)) {
                            version_id_after = update_info.previous_index_key_->version_id();
                            row_slices_after = row_slices_before;
                        } else {
                            version_id_after = update_info.next_version_id_;
                            auto processing_row_ranges = clause.structure_row_ranges(row_ranges);
                            row_slices_after.emplace_back(0);
                            for (const auto& row_range : processing_row_ranges) {
                                ReslicingInfo reslicing_info(row_range.diff(), clause.max_rows_per_segment_);
                                for (uint64_t idx = 0; idx < reslicing_info.num_segments(); ++idx) {
                                    row_slices_after.emplace_back(
                                            row_slices_after.back() + reslicing_info.rows_in_slice(idx)
                                    );
                                }
                            }
                        }
                        util::check(
                                row_slices_before.back() == row_slices_after.back(),
                                "Mismatching row counts in compact_data_explain_plan {} != {}",
                                row_slices_before.back(),
                                row_slices_after.back()
                        );
                        return {std::move(row_slices_before),
                                std::move(row_slices_after),
                                update_info.previous_index_key_->version_id(),
                                version_id_after};
                    }
            );
}

static folly::Future<std::vector<SliceAndKey>> slice_and_write_frame_remainder(
        const std::shared_ptr<Store>& store, const std::shared_ptr<InputFrame>& frame, size_t start_row,
        uint64_t max_rows_per_segment, const WriteOptions& write_options, IndexPartialKey target_partial_index_key
) {
    auto remaining_rows_to_write = (frame->offset + frame->num_rows) - start_row;
    ReslicingInfo reslicing_info{remaining_rows_to_write, max_rows_per_segment};
    auto row_ranges = util::reserve_vector<RowRange>(reslicing_info.num_segments());
    for (uint64_t idx = 0; idx < reslicing_info.num_segments(); ++idx) {
        row_ranges.emplace_back(start_row, start_row + reslicing_info.rows_in_slice(idx));
        start_row += reslicing_info.rows_in_slice(idx);
    }
    std::vector<ColRange> col_ranges;
    if (write_options.dynamic_schema) {
        col_ranges.emplace_back(frame->desc().index().field_count(), frame->desc().field_count());
    } else {
        ColRange col_range{
                frame->desc().index().field_count(),
                frame->desc().index().field_count() + write_options.column_group_size
        };
        col_ranges.emplace_back(col_range);
        while (col_range.second < frame->desc().field_count()) {
            col_range.first += write_options.column_group_size;
            // The slicing implementation gracefully handles column ranges that are wider than the number of columns in
            // the input frame
            col_range.second += write_options.column_group_size;
            col_ranges.emplace_back(col_range);
        }
    }
    SpecificSlicer slicer{std::move(row_ranges), std::move(col_ranges)};
    return folly::via(
            &async::io_executor(),
            [store, frame, slicer = std::move(slicer), key = std::move(target_partial_index_key)]() mutable {
                // These rows are being appended, so dedup isn't possible
                auto de_dup_map = std::make_shared<DeDupMap>();
                return slice_and_write(frame, slicer, std::move(key), store, de_dup_map, false);
            }
    );
}

static std::vector<RowRange> find_sorted_unique_row_ranges(const std::vector<SliceAndKey>& slices_and_keys) {
    // Use an ordered set so we can binary search afterwards
    std::set<RowRange> row_ranges;
    for (const auto& slice_and_key : slices_and_keys) {
        row_ranges.insert(slice_and_key.slice().row_range);
    }
    return std::vector<RowRange>(
            std::make_move_iterator(row_ranges.begin()), std::make_move_iterator(row_ranges.end())
    );
}

static std::vector<SliceAndKey> prev_version_unchanged_slices(
        const std::vector<RowRange>& new_row_ranges, std::vector<SliceAndKey>&& prev_slice_and_keys,
        size_t& last_row_on_disk
) {
    std::vector<SliceAndKey> prev_version_unchanged_slices;
    // When there is column slicing, this means we only binary search for the
    // first_row once per row slice in the original data
    std::unordered_set<size_t> first_rows_to_keep;
    std::unordered_set<size_t> first_rows_to_discard;
    for (SliceAndKey& slice_and_key : prev_slice_and_keys) {
        // We are looking for slices from prev_slice_and_keys that are not covered by any of the new_row_ranges written
        // to disk as part of the compaction. It is sufficient to look for slices where the first row is not in any of
        // the new_row_ranges, as all slices from the previous version will either have been completely rewritten to
        // disk, or entirely ignored by CompactDataClause::structure_for_processing, there is nothing inbetween.
        auto first_row = slice_and_key.slice().row_range.first;
        if (first_rows_to_keep.contains(first_row)) {
            last_row_on_disk = std::max(last_row_on_disk, slice_and_key.slice().rows().second);
            prev_version_unchanged_slices.emplace_back(std::move(slice_and_key));
        } else if (!first_rows_to_discard.contains(first_row)) {
            auto begin = new_row_ranges.cbegin();
            auto end = new_row_ranges.cend();
            auto mid = begin + std::distance(begin, end) / 2;
            while (begin != end) {
                if (mid->contains(first_row)) {
                    break;
                } else if (first_row < mid->first) {
                    end = mid;
                    mid = begin + std::distance(begin, end) / 2;
                } else { // first_row >= mid->second
                    begin = std::next(mid);
                    mid = begin + std::distance(begin, end) / 2;
                }
            }
            if (begin == end) {
                last_row_on_disk = std::max(last_row_on_disk, slice_and_key.slice().rows().second);
                prev_version_unchanged_slices.emplace_back(std::move(slice_and_key));
                first_rows_to_keep.emplace(first_row);
            } else {
                first_rows_to_discard.emplace(first_row);
            }
        }
    }
    return prev_version_unchanged_slices;
}

static std::shared_ptr<TimeseriesDescriptor> compact_data_tsd(
        std::optional<CompactDataFrame>& compact_data_frame, PipelineContext& pipeline_context,
        const WriteOptions& write_options
) {
    const auto& existing_tsd = pipeline_context.tsd();
    if (!compact_data_frame.has_value()) {
        return std::make_shared<TimeseriesDescriptor>(make_timeseries_descriptor(
                existing_tsd.total_rows(),
                pipeline_context.on_disk_descriptor(),
                pipeline_context.normalization(),
                pipeline_context.release_opt_user_defined_metadata(),
                std::nullopt,
                write_options.bucketize_dynamic
        ));
    }
    auto& frame = compact_data_frame->frame_;
    return std::make_shared<TimeseriesDescriptor>(prepare_append(
            *frame,
            existing_tsd,
            pipeline_context.last_existing_index_value_,
            write_options,
            compact_data_frame->validate_index_
    ));
}

folly::Future<std::optional<AtomKey>> async_compact_data_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const WriteOptions& write_options,
        uint64_t rows_per_segment, std::optional<CompactDataFrame> compact_data_frame
) {
    return read_index_key_without_column_stats(store, *update_info.previous_index_key_)
            .via(&async::cpu_executor())
            .thenValue([store,
                        update_info = update_info,
                        write_options,
                        rows_per_segment,
                        compact_data_frame =
                                std::move(compact_data_frame)](IndexInformation&& index_information) mutable {
                VersionIdentifier resolved = std::make_shared<IndexInformation>(std::move(index_information));
                auto read_query = std::make_shared<ReadQuery>();
                if (compact_data_frame.has_value()) {
                    read_query->clauses_.push_back(
                            std::make_shared<Clause>(CompactDataClause(rows_per_segment, compact_data_frame->frame_))
                    );
                } else {
                    read_query->clauses_.push_back(std::make_shared<Clause>(CompactDataClause(rows_per_segment)));
                }
                auto pipeline_context = setup_pipeline_context(store, std::move(resolved), *read_query, {});
                const auto& stream_id = update_info.previous_index_key_->id();
                const auto dynamic_schema = write_options.dynamic_schema;
                auto tsd = compact_data_tsd(compact_data_frame, *pipeline_context, write_options);
                auto frame =
                        compact_data_frame.has_value() ? compact_data_frame->frame_ : std::shared_ptr<InputFrame>();
                IndexPartialKey target_partial_index_key{stream_id, update_info.next_version_id_};
                ReadOptions read_options;
                read_options.set_dynamic_schema(dynamic_schema);
                auto component_manager = std::make_shared<ComponentManager>();
                return read_modify_write_data_keys(
                               store,
                               read_query,
                               read_options,
                               target_partial_index_key,
                               pipeline_context,
                               component_manager,
                               ReadModifyWriteFlags{}
                )
                        .thenValue(
                                [pipeline_context = std::move(pipeline_context),
                                 store,
                                 write_options,
                                 target_partial_index_key,
                                 read_query,
                                 tsd,
                                 frame,
                                 component_manager](std::vector<EntityId>&& entities
                                ) -> folly::Future<std::optional<AtomKey>> {
                                    std::vector<SliceAndKey> slices_and_keys =
                                            std::get<0>(component_manager->get_components<SliceAndKey>(entities));
                                    if (slices_and_keys.empty() && !frame) {
                                        return folly::makeFuture(std::optional<AtomKey>());
                                    }
                                    const std::vector<RowRange> new_row_ranges =
                                            find_sorted_unique_row_ranges(slices_and_keys);
                                    size_t last_row_on_disk = new_row_ranges.empty() ? 0 : new_row_ranges.back().second;
                                    auto unchanged_slices = prev_version_unchanged_slices(
                                            new_row_ranges,
                                            std::move(pipeline_context->slice_and_keys_),
                                            last_row_on_disk
                                    );
                                    slices_and_keys.insert(
                                            slices_and_keys.end(),
                                            std::make_move_iterator(unchanged_slices.begin()),
                                            std::make_move_iterator(unchanged_slices.end())
                                    );
                                    // This implies there are more rows in frame that have not yet been written
                                    // to disk
                                    auto remaining_slice_and_keys_fut =
                                            frame && last_row_on_disk < frame->offset + frame->num_rows
                                                    ? slice_and_write_frame_remainder(
                                                              store,
                                                              frame,
                                                              last_row_on_disk,
                                                              folly::poly_cast<CompactDataClause>(
                                                                      *read_query->clauses_.front()
                                                              )
                                                                      .max_rows_per_segment_,
                                                              write_options,
                                                              target_partial_index_key
                                                      )
                                                    : folly::makeFuture(std::vector<SliceAndKey>{});
                                    return (std::move(remaining_slice_and_keys_fut))
                                            .via(&async::cpu_executor())
                                            .thenValue([store,
                                                        slices_and_keys = std::move(slices_and_keys),
                                                        pipeline_context,
                                                        tsd,
                                                        target_partial_index_key](
                                                               std::vector<SliceAndKey>&& remaining_slice_and_keys
                                                       ) mutable {
                                                slices_and_keys.insert(
                                                        slices_and_keys.end(),
                                                        std::make_move_iterator(remaining_slice_and_keys.begin()),
                                                        std::make_move_iterator(remaining_slice_and_keys.end())
                                                );
                                                ranges::sort(slices_and_keys);
                                                // String columns always compacted to dynamic UTF-8
                                                for (auto& field : tsd->mutable_fields()) {
                                                    if (is_sequence_type(field.type().data_type())) {
                                                        field.type_.data_type_ = DataType::UTF_DYNAMIC64;
                                                    }
                                                }
                                                return index::write_index(
                                                        index_type_from_descriptor(pipeline_context->output_descriptor()
                                                        ),
                                                        *tsd,
                                                        std::move(slices_and_keys),
                                                        target_partial_index_key,
                                                        store
                                                );
                                            });
                                }
                        );
            });
}

folly::Future<std::optional<AtomKey>> async_rename_columns_arrow_compat_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const WriteOptions& write_options,
        const std::optional<std::vector<std::string>>& index_columns
) {
    // Once column stats are fully supported, the rename should also be applied to the column stats key. Nothing is
    // keyed off those column names, but it would be confusing if they are out of sync with the data
    // See Monday ticket 13227519311
    return read_index_key_without_column_stats(store, *update_info.previous_index_key_)
            .via(&async::cpu_executor())
            .thenValue(
                    [store, update_info = update_info, write_options, index_columns = index_columns](
                            auto&& index_information
                    ) -> folly::Future<std::optional<AtomKey>> {
                        const auto& original_tsd = index_information.index_.second.index_descriptor();
                        schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
                                variant_key_type(index_information.index_.first) == KeyType::TABLE_INDEX,
                                "rename_columns_arrow_compat not supported with recursively normalized data"
                        );
                        FrameSchema original_schema{original_tsd.as_stream_descriptor(), original_tsd.normalization()};
                        auto arrow_transformed_schema = make_schema_arrow_compatible(original_schema, index_columns);
                        if (!arrow_transformed_schema.has_value()) {
                            return std::nullopt;
                        }
                        auto tsd = make_timeseries_descriptor(
                                original_tsd.total_rows(),
                                arrow_transformed_schema->schema_.stream_descriptor(),
                                arrow_transformed_schema->schema_.norm_metadata_,
                                original_tsd.user_metadata(),
                                std::nullopt,
                                write_options.bucketize_dynamic
                        );
                        VersionIdentifier resolved = std::make_shared<IndexInformation>(
                                std::forward<decltype(index_information)>(index_information)
                        );
                        auto read_query = std::make_shared<ReadQuery>();
                        read_query->clauses_.push_back(
                                std::make_shared<Clause>(RenameColumnsClause(arrow_transformed_schema->column_renames_))
                        );
                        auto pipeline_context = setup_pipeline_context(store, std::move(resolved), *read_query, {});
                        const auto& stream_id = update_info.previous_index_key_->id();
                        IndexPartialKey target_partial_index_key{stream_id, update_info.next_version_id_};
                        auto slice_and_key_futs = [&]() {
                            if (arrow_transformed_schema->column_renames_.empty()) {
                                // Norm metadata only change, create a new index key pointing at all the old data keys
                                return folly::makeFuture(std::move(pipeline_context->slice_and_keys_));
                            } else {
                                auto component_manager = std::make_shared<ComponentManager>();
                                ReadOptions read_options;
                                read_options.set_dynamic_schema(write_options.dynamic_schema);
                                return read_modify_write_data_keys(
                                               store,
                                               read_query,
                                               read_options,
                                               target_partial_index_key,
                                               pipeline_context,
                                               component_manager,
                                               ReadModifyWriteFlags{.decode_and_encode = false},
                                               std::make_shared<DeDupMap>()
                                )
                                        .thenValueInline([component_manager,
                                                          pipeline_context](std::vector<EntityId>&& entities) {
                                            auto new_slice_and_keys =
                                                    std::get<0>(component_manager->get_components<SliceAndKey>(entities)
                                                    );
                                            // Only data keys that changed were rewritten, so merge these with those
                                            // from the pipeline context. By construction, the RowRange and ColRange of
                                            // each new slice and key will always match exactly one from the pipeline
                                            // context's slice and keys
                                            if (new_slice_and_keys.size() == pipeline_context->slice_and_keys_.size()) {
                                                return new_slice_and_keys;
                                            }
                                            // By construction a norm-metadata only change will not be in this branch
                                            internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                                                    !new_slice_and_keys.empty(),
                                                    "Unexpected empty new slice and keys when renaming columns"
                                            );
                                            // Both new and pipeline context's slice and keys are ordered by col
                                            // range then row range, so we can scan forward through both
                                            auto new_slice = new_slice_and_keys.begin();
                                            for (auto& slice : pipeline_context->slice_and_keys_) {
                                                if (slice.slice().rows() == new_slice->slice().rows() &&
                                                    slice.slice().columns() == new_slice->slice().columns()) {
                                                    slice = *new_slice++;
                                                    if (new_slice == new_slice_and_keys.end()) {
                                                        break;
                                                    }
                                                }
                                            }
                                            return std::move(pipeline_context->slice_and_keys_);
                                        });
                            }
                        }();
                        return std::move(slice_and_key_futs)
                                .thenValue([pipeline_context = std::move(pipeline_context),
                                            store,
                                            target_partial_index_key,
                                            tsd = std::move(tsd)](std::vector<SliceAndKey>&& slices_and_keys) {
                                    return index::write_index(
                                                   index_type_from_descriptor(pipeline_context->output_descriptor()),
                                                   tsd,
                                                   std::move(slices_and_keys),
                                                   target_partial_index_key,
                                                   store
                                    )
                                            .thenValueInline([](AtomKey&& index_key) {
                                                return std::make_optional(std::move(index_key));
                                            });
                                });
                    }
            );
}

} // namespace arcticdb::version_store
