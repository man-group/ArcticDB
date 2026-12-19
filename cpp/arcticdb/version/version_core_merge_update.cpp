/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_core_internal.hpp>

#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/async/tasks.hpp>
#include <arcticdb/column_store/column_algorithms.hpp>
#include <arcticdb/column_store/column_reslicer.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/processing/clause_merge_update.hpp>
#include <arcticdb/processing/component_manager.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/bitset.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/version/schema_checks.hpp>
#include <arcticdb/version/version_utils.hpp>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;
namespace ranges = std::ranges;

namespace {

bool is_fake_index_name(const arcticc::pb2::descriptors_pb2::NormalizationMetadata& normalization_metadata) {
    const auto& common = normalization_metadata.has_df() ? normalization_metadata.df().common()
                                                         : normalization_metadata.series().common();
    const bool is_fake_datetime_index_name = common.has_index() && common.index().fake_name();
    const bool is_fake_mutliindex_name =
            common.has_multi_index() &&
            ranges::find(common.multi_index().fake_field_pos(), 0) != common.multi_index().fake_field_pos().end();
    // We store "fakeness" in two separate places. If the dataframe/series was originally datetime indexed we will store
    // it in the "index" protobuf message. If the dataframe was a multiindex we will store the positions of all fake
    // names in the "multi_index" protobuf message and not touch the fake_name property of "index".
    return is_fake_datetime_index_name || is_fake_mutliindex_name;
}

/// A slice emitted by the merge update clause, paired with its position in the group of output row slices that
/// replaced one consumed target row range. Both items are needed in order to sort the slices and keys.
struct SliceAndMergeInfo {
    SliceAndKey slice_and_key;
    MergeUpdateRowSlicingInfoComponent info;
};

std::vector<SliceAndKey> merge_slices_and_keys(
        std::vector<SliceAndKey>&& old_slices, std::vector<SliceAndMergeInfo>&& new_slices
) {
    // Every slice carries its own position within its group. (col_range, row_range, segment_index_) is a total
    // order over new_slices. Sorting on the FrameSlice alone would not be enough because a group's slices deliberately
    // share one row_range while holding different AtomKeys, so ties would be broken arbitrarily and the row ranges
    // assigned below would land on the wrong keys.
    ranges::sort(new_slices, [](const SliceAndMergeInfo& left, const SliceAndMergeInfo& right) {
        const FrameSlice& l = left.slice_and_key.slice();
        const FrameSlice& r = right.slice_and_key.slice();
        return std::tie(l.col_range.first, l.row_range.first, left.info.segment_index_) <
               std::tie(r.col_range.first, r.row_range.first, right.info.segment_index_);
    });
    std::vector<SliceAndKey> merged_ranges_and_keys;
    auto new_slice_and_key_it = new_slices.begin();
    auto old_slice_and_key_it = old_slices.begin();
    while (old_slice_and_key_it != old_slices.end()) {
        size_t total_inserted_rows{};
        const ColRange current_col_range = old_slice_and_key_it->slice().col_range;
        const auto old_column_slice_exhausted = [&] {
            return old_slice_and_key_it == old_slices.end() ||
                   old_slice_and_key_it->slice().col_range != current_col_range;
        };
        const auto new_column_slice_exhausted = [&] {
            return new_slice_and_key_it == new_slices.end() ||
                   new_slice_and_key_it->slice_and_key.slice().col_range != current_col_range;
        };
        while (!old_column_slice_exhausted() || !new_column_slice_exhausted()) {
            if (new_column_slice_exhausted() ||
                (!old_column_slice_exhausted() &&
                 old_slice_and_key_it->slice() < new_slice_and_key_it->slice_and_key.slice())) {
                old_slice_and_key_it->slice().row_range.first += total_inserted_rows;
                old_slice_and_key_it->slice().row_range.second += total_inserted_rows;
                merged_ranges_and_keys.emplace_back(std::move(*old_slice_and_key_it));
                ++old_slice_and_key_it;
                continue;
            }
            const RowRange consumed = new_slice_and_key_it->slice_and_key.slice().row_range;
            // Read the group size before the loop: the body advances new_slice_and_key_it, so re-reading it from
            // the iterator would take the bound from the next group, or dereference end() on the last group.
            const size_t group_size = static_cast<size_t>(new_slice_and_key_it->info.num_segments_);
            const size_t group_start = consumed.first + total_inserted_rows;
            size_t offset_in_group{};
            for (size_t position = 0; position < group_size; ++position) {
                const size_t num_rows = new_slice_and_key_it->info.num_rows_;
                new_slice_and_key_it->slice_and_key.slice().row_range =
                        RowRange{group_start + offset_in_group, group_start + offset_in_group + num_rows};
                offset_in_group += num_rows;
                merged_ranges_and_keys.emplace_back(std::move(new_slice_and_key_it->slice_and_key));
                ++new_slice_and_key_it;
            }
            const size_t num_new_rows = offset_in_group - consumed.diff();
            total_inserted_rows += num_new_rows;
            while (!old_column_slice_exhausted() && old_slice_and_key_it->slice().row_range.first < consumed.second) {
                ++old_slice_and_key_it;
            }
        }
    }
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            new_slice_and_key_it == new_slices.end(), "Not all new slices were merged"
    );
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            old_slice_and_key_it == old_slices.end(), "Not all old slices were merged"
    );
    return merged_ranges_and_keys;
}

util::BitSet source_rows_to_insert_for_row_range_merge_update(const ComponentManager& component_manager) {
    std::optional<util::BitSet> rows_to_insert;
    component_manager.process_entities([&](const MergeUpdateNotMatchedSourceRowsComponent& unmatched_source_rows) {
        if (rows_to_insert) {
            rows_to_insert->bit_and(*unmatched_source_rows.unmatched_source_rows);
        } else {
            rows_to_insert = *unmatched_source_rows.unmatched_source_rows;
        }
    });
    return std::move(rows_to_insert).value_or(util::BitSet{});
}

std::vector<StreamDescriptor> split_rowrange_descriptor(
        const StreamDescriptor& descriptor, const size_t column_slice_size
) {
    auto descriptors = util::reserve_vector<StreamDescriptor>(
            (descriptor.field_count() + column_slice_size - 1) / column_slice_size
    );
    for (size_t field_index = 0; field_index < descriptor.field_count(); ++field_index) {
        if (field_index % column_slice_size == 0) {
            descriptors.emplace_back();
            descriptors.back().set_index(descriptor.index());
            descriptors.back().set_id(descriptor.id());
        }
        descriptors.back().add_field(descriptor.field(field_index));
    }
    return descriptors;
}

/// Used only by merge update for row-range (integer) indexed targets, where the unmatched source rows are
/// appended after the last target row.
struct MergeUpdateSliceInfo {
    /// The window of source rows this output segment scans. Note, not all source rows within this range will be
    /// inserted, only those set in the bitset of unmatched source rows.
    RowRange candidate_source_rows{};
    /// The row range in the final result inserted rows from source will be placed
    RowRange output_row_range{};
    /// Column slice inside the row slice
    size_t col_slice_index{};
};

std::vector<MergeUpdateSliceInfo> plan_inserted_segments_for_row_range_merge_update(
        const util::BitSet& source_rows_to_insert, const ReslicingInfo& reslicing_info, size_t last_row_in_target,
        size_t num_column_slices
) {
    auto insert_plans = util::reserve_vector<MergeUpdateSliceInfo>(num_column_slices * reslicing_info.num_segments());
    auto set_insert_info_for_col_slices = [&] {
        MergeUpdateSliceInfo current_row_slice = insert_plans.back();
        for (size_t col_slice_index = 1; col_slice_index < num_column_slices; ++col_slice_index) {
            current_row_slice.col_slice_index = col_slice_index;
            insert_plans.push_back(current_row_slice);
        }
    };
    size_t row_slice_index = 0;
    insert_plans.emplace_back();
    insert_plans.back().output_row_range = RowRange{last_row_in_target, last_row_in_target};
    iterate_over_set_positions(source_rows_to_insert, [&](const size_t source_row) {
        if (insert_plans.back().output_row_range.diff() >= reslicing_info.rows_in_slice(row_slice_index)) {
            insert_plans.back().candidate_source_rows.second = source_row;
            set_insert_info_for_col_slices();
            const size_t next_output_row_begin = insert_plans.back().output_row_range.second;
            insert_plans.emplace_back();
            insert_plans.back().candidate_source_rows.first = source_row;
            insert_plans.back().output_row_range = RowRange{next_output_row_begin, next_output_row_begin};
            ++row_slice_index;
        }
        ++insert_plans.back().output_row_range.second;
    });
    insert_plans.back().candidate_source_rows.second = source_rows_to_insert.size();
    set_insert_info_for_col_slices();
    return insert_plans;
}

template<util::scalar_type_descriptor_tag TDT>
void write_sparse_column_for_merge_update_row_range_insert(
        const SegmentInMemory& source, const size_t source_column_pos, const util::BitMagic& source_rows_to_insert,
        const MergeUpdateSliceInfo& insert_info, const size_t new_column_pos, const size_t new_column_size,
        SegmentInMemory& new_segment
) {
    const Column& source_column = source.column(source_column_pos);
    ColumnData source_column_data = source_column.data();
    const util::BitMagic& source_sparse_map = *source_column_data.bit_vector();
    // Source rows are appended in order to the target. In case the number of source rows to
    // insert is larger than the segment size we create multiple segments and each segment is
    // assigned a range of source rows. This creates a mask for the source rows to insert whose
    // bits are set only if they belong to the segment being written.
    const util::BitMagic source_rows_to_insert_in_output_slice(
            source_rows_to_insert,
            static_cast<util::BitSetSizeType>(insert_info.candidate_source_rows.first),
            static_cast<util::BitSetSizeType>(insert_info.candidate_source_rows.second - 1)
    );
    const util::BitMagic source_rows_with_value_in_output_slice =
            source_rows_to_insert_in_output_slice & source_sparse_map;
    const auto dense_value_count = source_rows_with_value_in_output_slice.count();
    new_segment.columns()[new_column_pos] = std::make_shared<Column>(
            TDT::type_descriptor(), dense_value_count, AllocationType::PRESIZED, Sparsity::PERMITTED
    );
    Column& new_column = *new_segment.columns()[new_column_pos];
    if (dense_value_count != new_column_size) {
        util::BitSet new_column_sparse_map;
        // Bit i is set if the i-th source row inserted in this segment has a value.
        // compress requires the source bitmap to be a subset of the index bitmap.
        bm::rank_compressor<util::BitSet>().compress(
                new_column_sparse_map, source_rows_to_insert_in_output_slice, source_rows_with_value_in_output_slice
        );
        new_column_sparse_map.resize(new_column_size);
        new_column.set_sparse_map(std::move(new_column_sparse_map));
    }
    ColumnData new_column_data = new_column.data();
    auto sparse_data_it = new_column_data.begin<TDT, IteratorType::REGULAR, IteratorDensity::SPARSE>();
    // The source rows are visited in order, so the values are read with a sparse iterator to
    // avoid a rank query per row. It starts at the first existing value at or after the first
    // candidate row.
    const auto source_end = source_column_data.cend<TDT, IteratorType::ENUMERATED, IteratorDensity::SPARSE>();
    auto source_it = source_end;
    const auto first_candidate_row = static_cast<util::BitSetSizeType>(insert_info.candidate_source_rows.first);
    util::BitSetSizeType first_row_with_value = 0;
    if (source_sparse_map.find(first_candidate_row, first_row_with_value)) {
        // The bit at first_row_with_value is set and counted, hence the -1
        const size_t dense_idx = source_sparse_map.count_range(0, first_row_with_value) - 1;
        source_it = source_column_data.sparse_iterator_at<TDT>(dense_idx, static_cast<ssize_t>(first_row_with_value));
    }
    iterate_over_set_positions(source_rows_with_value_in_output_slice, [&](size_t source_row) {
        // Rows that are not inserted are not read, so the iterator can be several
        // values behind source_row
        while (static_cast<size_t>(source_it->idx()) < source_row) {
            ++source_it;
        }
        const auto value = source_it->value();
        *sparse_data_it = value;
        if constexpr (is_sequence_type(TDT::data_type())) {
            if (is_a_string(value)) {
                const StringPool& source_pool = source.const_string_pool();
                StringPool& new_pool = new_segment.string_pool();
                *sparse_data_it = new_pool.get(source_pool.get_const_view(value)).offset();
            }
        }
        ++sparse_data_it;
    });
}

/// @param source The source of the merge update converted to a segment by WriteToSegmentTask.
SegmentInMemory create_segment_for_merge_update_row_range_insert(
        const StreamDescriptor& col_slice_descriptor, const MergeUpdateSliceInfo& insert_info, size_t columns_per_slice,
        const SegmentInMemory& source, const util::BitSet& source_rows_to_insert
) {
    const size_t rows_to_insert = insert_info.output_row_range.diff();
    // Columns are allocated one by one below, each for the exact number of values it holds
    SegmentInMemory new_segment(col_slice_descriptor, 0, AllocationType::DYNAMIC, Sparsity::PERMITTED);
    const StreamDescriptor& slice_descriptor = new_segment.descriptor();
    const size_t first_col_idx = insert_info.col_slice_index * columns_per_slice;
    for (size_t column_in_segment = 0; column_in_segment < slice_descriptor.field_count(); ++column_in_segment) {
        const Field& field = slice_descriptor.field(column_in_segment);
        const size_t source_field_pos = first_col_idx + column_in_segment;
        details::visit_scalar(field.type(), [&]<util::type_descriptor_tag TDT>(TDT) {
            const Column& source_column = source.column(source_field_pos);
            ColumnData source_column_data = source_column.data();
            if (source_column.is_sparse()) {
                write_sparse_column_for_merge_update_row_range_insert<TDT>(
                        source,
                        source_field_pos,
                        source_rows_to_insert,
                        insert_info,
                        column_in_segment,
                        rows_to_insert,
                        new_segment
                );
            } else {
                auto source_data = random_accessor<TDT>(&source_column_data);
                new_segment.columns()[column_in_segment] = std::make_shared<Column>(
                        field.type(), rows_to_insert, AllocationType::PRESIZED, Sparsity::NOT_PERMITTED
                );
                Column& new_column = *new_segment.columns()[column_in_segment];
                ColumnData col_data = new_column.data();
                auto data_it = col_data.begin<TDT>();
                iterate_over_set_positions(
                        source_rows_to_insert,
                        insert_info.candidate_source_rows.first,
                        insert_info.candidate_source_rows.second,
                        [&](size_t source_row) {
                            const auto value = source_data.at(source_row);
                            if constexpr (is_sequence_type(TDT::data_type())) {
                                if (is_a_string(value)) {
                                    const StringPool& source_pool = source.const_string_pool();
                                    StringPool& new_pool = new_segment.string_pool();
                                    *data_it = new_pool.get(source_pool.get_const_view(value)).offset();
                                } else {
                                    *data_it = value;
                                }
                            } else {
                                *data_it = value;
                            }
                            ++data_it;
                        }
                );
            }
        });
    }
    new_segment.set_row_data(static_cast<ssize_t>(rows_to_insert) - 1);
    return new_segment;
}

folly::SemiFuture<std::vector<SliceAndKey>> write_inserted_row_range_data(
        const SegmentInMemory& source, const ComponentManager& component_manager,
        const StreamDescriptor& target_descriptor, const WriteOptions& write_opts,
        const IndexPartialKey& target_index_partial_key, size_t last_row_in_target, Store& store,
        std::shared_ptr<DeDupMap> de_dup_map
) {
    util::BitSet source_rows_to_insert = source_rows_to_insert_for_row_range_merge_update(component_manager);
    const size_t num_rows_to_insert = source_rows_to_insert.count();
    if (num_rows_to_insert == 0) {
        return folly::makeFuture<std::vector<SliceAndKey>>(std::vector<SliceAndKey>{});
    }
    const auto source_rows_to_insert_ptr = std::make_shared<const util::BitSet>(std::move(source_rows_to_insert));
    const ReslicingInfo reslicing_info{num_rows_to_insert, max_rows_per_segment(write_opts.segment_row_size)};
    auto column_slice_descriptors = std::make_shared<const std::vector<StreamDescriptor>>(
            split_rowrange_descriptor(target_descriptor, write_opts.column_group_size)
    );
    auto insert_infos = plan_inserted_segments_for_row_range_merge_update(
            *source_rows_to_insert_ptr, reslicing_info, last_row_in_target, column_slice_descriptors->size()
    );

    auto write_futures = folly::window(
            std::move(insert_infos),
            [source,
             source_rows_to_insert = source_rows_to_insert_ptr,
             column_slice_descriptors,
             de_dup_map = std::move(de_dup_map),
             target_index_partial_key,
             columns_per_slice = write_opts.column_group_size,
             store = &store](MergeUpdateSliceInfo insert_info) {
                return store->async_write(
                        folly::via(
                                &async::cpu_executor(),
                                [source,
                                 source_rows_to_insert,
                                 column_slice_descriptors,
                                 target_index_partial_key,
                                 columns_per_slice,
                                 insert_info]() mutable -> std::tuple<PartialKey, SegmentInMemory, FrameSlice> {
                                    const StreamDescriptor& slice_descriptor =
                                            (*column_slice_descriptors)[insert_info.col_slice_index];
                                    const size_t first_col_idx = insert_info.col_slice_index * columns_per_slice;
                                    return {PartialKey{
                                                    .key_type = KeyType::TABLE_DATA,
                                                    .version_id = target_index_partial_key.version_id,
                                                    .stream_id = target_index_partial_key.id,
                                                    .start_index =
                                                            static_cast<timestamp>(insert_info.output_row_range.first),
                                                    .end_index =
                                                            static_cast<timestamp>(insert_info.output_row_range.second)
                                            },
                                            create_segment_for_merge_update_row_range_insert(
                                                    slice_descriptor,
                                                    insert_info,
                                                    columns_per_slice,
                                                    source,
                                                    *source_rows_to_insert
                                            ),
                                            FrameSlice(
                                                    ColRange{
                                                            first_col_idx,
                                                            first_col_idx + slice_descriptor.field_count()
                                                    },
                                                    insert_info.output_row_range
                                            )};
                                }
                        ),
                        de_dup_map
                );
            },
            write_window_size()
    );
    return collect_all_then_rethrow(std::move(write_futures));
}

std::vector<SliceAndMergeInfo> gather_slices_and_infos_for_merge_update_index_construction(
        const std::vector<EntityId>& processed_entities,
        std::vector<SliceAndKey>&& row_slices_appended_for_rowcount_index, ComponentManager& component_manager
) {
    auto total_slices_and_infos = util::reserve_vector<SliceAndMergeInfo>(
            processed_entities.size() + row_slices_appended_for_rowcount_index.size()
    );
    auto [new_slices, new_infos] =
            component_manager.get_components<SliceAndKey, MergeUpdateRowSlicingInfoComponent>(processed_entities);
    for (size_t i = 0; i < new_slices.size(); ++i) {
        total_slices_and_infos.emplace_back(std::move(new_slices[i]), new_infos[i]);
    }
    new_slices.clear();
    new_infos.clear();
    // The appended row-count insert slices are not entities and each occupies its own row
    // range beyond the target, so each one is a group of a single slice.
    for (SliceAndKey& slice_and_key : row_slices_appended_for_rowcount_index) {
        const size_t num_rows = slice_and_key.slice().row_range.diff();
        total_slices_and_infos.push_back(
                {.slice_and_key = std::move(slice_and_key), .info = MergeUpdateRowSlicingInfoComponent(1, 0, num_rows)}
        );
    }
    return total_slices_and_infos;
}

} // namespace

folly::Future<AtomKey> merge_update_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const ReadOptions& read_options,
        const WriteOptions& write_options, const IndexPartialKey& target_partial_index_key,
        std::vector<std::string>&& on, const MergeStrategy& strategy, std::shared_ptr<InputFrame> source,
        std::shared_ptr<DeDupMap> de_dup_map
) {
    auto read_query = std::make_shared<ReadQuery>();
    // TODO: Swap this out for the async version and chain futures from it
    auto index_information = std::make_shared<IndexInformation>(
            read_index_key_without_column_stats_sync(store, *update_info.previous_index_key_)
    );
    // Align before anything is derived from the source, so its schema and its converted Arrow segment agree
    align_multi_index_names(
            schema_from_tsd(index_information->index_.second.index_descriptor()), source->desc(), source->norm_meta
    );
    FrameSchema source_output_schema = schema_from_input_frame(*source);
    // Pipeline setup needs only the source schema. The source segment is set after the empty target check, because an
    // empty target converts the data to SegmentInMemory before writing it, thus converting it here would make two
    // conversions, one of which is redundant.
    auto merge_update_clause = std::make_shared<Clause>(
            MergeUpdateClause(std::move(on), strategy, std::move(source_output_schema), write_options.segment_row_size)
    );

    read_query->clauses_.push_back(merge_update_clause);
    std::shared_ptr<PipelineContext> pipeline_context =
            setup_pipeline_context(store, std::move(index_information), *read_query, read_options);

    // The target is empty.
    if (pipeline_context->rows_ == 0) {
        if (strategy.insert()) {
            return async_write_dataframe_impl(store, update_info.next_version_id_, source, write_options, de_dup_map)
                    .get();
        } else if (strategy.update_only()) {
            const TimeseriesDescriptor tsd = make_timeseries_descriptor(
                    0,
                    pipeline_context->output_descriptor(),
                    pipeline_context->output_normalization(),
                    std::move(source->user_meta),
                    std::nullopt,
                    write_options.bucketize_dynamic
            );
            return index::write_index(
                    index_type_from_descriptor(pipeline_context->output_descriptor()),
                    tsd,
                    std::vector<SliceAndKey>{},
                    target_partial_index_key,
                    store
            );
        }
    }
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !write_options.dynamic_schema, "Cannot merge update with dynamic schema"
    );
    const IndexDescriptor::Type index_type = pipeline_context->on_disk_descriptor().index().type();

    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            (index_type == IndexDescriptor::Type::TIMESTAMP &&
             (pipeline_context->on_disk_descriptor().sorted() == SortedValue::ASCENDING ||
              pipeline_context->on_disk_descriptor().sorted() == SortedValue::UNKNOWN)) ||
                    index_type == IndexDescriptor::Type::ROWCOUNT,
            "Merge update supports only ascending indexed data and row count indexed data"
    );
    // If this becomes a bottleneck for a common use case, WriteToSegmentTask can be trivially parallelised over all
    // cores, at the cost of downstream code handling a collection of SegmentInMemory along with their row ranges.
    SegmentInMemory source_segment = [&] {
        // WriteToSegmentTask adds the index column itself, so the column range covers only the data columns.
        FrameSlice full_slice{
                std::make_shared<StreamDescriptor>(source->desc().clone()),
                ColRange{source->desc().index().field_count(), source->desc().field_count()},
                RowRange{0, source->num_rows}
        };
        return std::get<1>(WriteToSegmentTask(source, std::move(full_slice))());
    }();
    // The clause and the row range insert below share the segment's data
    folly::poly_cast<MergeUpdateClause>(*merge_update_clause)
            .set_source(
                    source_segment,
                    index_type == IndexDescriptor::Type::TIMESTAMP &&
                            is_fake_index_name(pipeline_context->normalization())
            );
    auto component_manager = std::make_shared<ComponentManager>();
    // Tasks read the Python-owned source, so on error wait for all of them before the exception reaches Python
    return read_modify_write_data_keys(
                   store,
                   read_query,
                   read_options,
                   target_partial_index_key,
                   pipeline_context,
                   component_manager,
                   ReadModifyWriteFlags{.fail_fast = false},
                   de_dup_map
    )
            .thenValue([pipeline_context = std::move(pipeline_context),
                        component_manager = std::move(component_manager),
                        store,
                        write_options,
                        source = std::move(source),
                        source_segment = std::move(source_segment),
                        target_partial_index_key,
                        strategy,
                        de_dup_map = std::move(de_dup_map)](std::vector<EntityId>&& processed_entities) {
                const StreamDescriptor& target_descriptor = pipeline_context->output_descriptor();
                folly::SemiFuture<std::vector<SliceAndKey>> inserted_row_slices_fut =
                        (target_descriptor.index().type() == IndexDescriptor::Type::ROWCOUNT && strategy.insert())
                                ? write_inserted_row_range_data(
                                          source_segment,
                                          *component_manager,
                                          target_descriptor,
                                          write_options,
                                          target_partial_index_key,
                                          pipeline_context->last_row(),
                                          *store,
                                          de_dup_map
                                  )
                                : folly::makeSemiFuture(std::vector<SliceAndKey>{});
                return std::move(inserted_row_slices_fut)
                        .via(&async::cpu_executor())
                        .thenValue([pipeline_context,
                                    component_manager,
                                    store,
                                    write_options,
                                    source,
                                    target_partial_index_key,
                                    processed_entities = std::move(processed_entities
                                    )](std::vector<SliceAndKey>&& inserted_row_slices) mutable {
                            std::vector<SliceAndMergeInfo> new_slices =
                                    gather_slices_and_infos_for_merge_update_index_construction(
                                            processed_entities, std::move(inserted_row_slices), *component_manager
                                    );
                            std::vector<SliceAndKey> merged_ranges_and_keys = merge_slices_and_keys(
                                    std::move(pipeline_context->slice_and_keys_), std::move(new_slices)
                            );
                            pipeline_context->slice_and_keys_.clear();
                            const size_t row_count =
                                    merged_ranges_and_keys.empty()
                                            ? 0
                                            : merged_ranges_and_keys.back().slice().row_range.second -
                                                      merged_ranges_and_keys.front().slice().row_range.first;
                            const TimeseriesDescriptor tsd = make_timeseries_descriptor(
                                    row_count,
                                    pipeline_context->output_descriptor(),
                                    pipeline_context->output_normalization(),
                                    std::make_optional(std::move(source->user_meta)),
                                    std::nullopt,
                                    write_options.bucketize_dynamic
                            );
                            return index::write_index(
                                    index_type_from_descriptor(pipeline_context->output_descriptor()),
                                    tsd,
                                    std::move(merged_ranges_and_keys),
                                    target_partial_index_key,
                                    store
                            );
                        });
            });
}

} // namespace arcticdb::version_store
