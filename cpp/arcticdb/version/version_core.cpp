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
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/read_pipeline.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/processing/component_manager.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <folly/futures/FutureSplitter.h>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;
namespace ranges = std::ranges;

FrameSchema select_columns(FrameSchema&& schema, const std::unordered_set<std::string_view>& columns) {
    const auto& fields = schema.stream_descriptor().fields();
    auto fields_to_use = std::make_shared<FieldCollection>(fields.size(), fields.buffer().bytes());
    for (const Field& field : fields) {
        if (columns.contains(field.name())) {
            fields_to_use->add(field.ref());
        }
    }
    schema.mutable_stream_descriptor().set_fields(std::move(fields_to_use));
    return schema;
}

namespace {

/// When segments are produced by the processing pipeline, some rows might be missing. Imagine a filter with the middle
/// rows filtered out. These slices cannot be put in an index key as the row slices in the index key must be contiguous.
/// This function adjusts the row slices so that there are no gaps.
/// @note The difference between this and adjust_slice_ranges is that this will not change the column slices. While
///     adjust_slice_ranges will change the column slices, making the first slice start from 0 even for timestamp-index
///     dataframes (which should have column range starting from 1 when being written to disk).
void compact_row_slices(std::span<SliceAndKey> slices) {
    ARCTICDB_DEBUG_CHECK(
            ErrorCode::E_ASSERTION_FAILURE,
            ranges::adjacent_find(
                    slices,
                    [](const SliceAndKey& a, const SliceAndKey& b) {
                        return a > b || (a.slice().col_range != b.slice().col_range &&
                                         a.slice().col_range.start() != b.slice().col_range.end());
                    }
            ) == slices.end(),
            "SlicesAndKeys must be sorted by column slice and all column slices must be present"
    );

    size_t current_compacted_row = 0;
    size_t previous_uncompacted_end = slices.empty() ? 0 : slices.front().slice().row_range.end();
    size_t previous_col_slice_end = slices.empty() ? 0 : slices.front().slice().col_range.end();
    for (SliceAndKey& slice : slices) {
        // Aggregation clause performs aggregations in parallel for each group. Thus, it can produce several slices with
        // the exact row_range and column_range. The ordering doesn't matter, but this must be taken into account so
        // that the row slices are always increasing. The second condition in the "if" takes care of this scenario.
        if (slice.slice().row_range.start() < previous_uncompacted_end &&
            slice.slice().col_range.start() > previous_col_slice_end) {
            current_compacted_row = 0;
        }
        previous_uncompacted_end = slice.slice().row_range.end();
        const size_t rows_in_slice = slice.slice().row_range.diff();
        slice.slice().row_range.first = current_compacted_row;
        slice.slice().row_range.second = current_compacted_row + rows_in_slice;
        current_compacted_row += rows_in_slice;
        previous_col_slice_end = slice.slice().col_range.end();
    }
}

StreamDescriptor generate_initial_output_schema_descriptor(const PipelineContext& pipeline_context) {
    const StreamDescriptor& desc = pipeline_context.output_descriptor();
    // pipeline_context.overall_column_bitset_ can be different from std::nullopt only in case of static schema. We use
    // it to constrain the initial set of columns. If dynamic schema is used and only certain columns must be read we
    // use the whole descriptor and at the end of the read return only the ones that were selected. This is because
    // currently dynamic schema cannot handle column dependencies e.g.
    // columns on disk: col1, col2
    // q = QueryBuilder()
    // q = q["col1" < 1]
    // lib.read(columns=["col2", query_builder=q)
    // We want to read only col2 but the filtering requires col1, thus the FrameSchema must contain both col1 and col2
    // in order to satisfy the filter clause.
    if (pipeline_context.overall_column_bitset_) {
        FieldCollection fields_to_use;
        auto overall_fields_it = pipeline_context.overall_column_bitset_->first();
        const auto overall_fields_end = pipeline_context.overall_column_bitset_->end();
        while (overall_fields_it != overall_fields_end) {
            fields_to_use.add(desc.field(*overall_fields_it).ref());
            ++overall_fields_it;
        }
        return StreamDescriptor{desc.data_ptr(), std::make_shared<FieldCollection>(std::move(fields_to_use))};
    }
    return desc;
}

FrameSchema create_initial_output_schema(PipelineContext& pipeline_context) {
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            pipeline_context.has_normalization(), "Normalization metadata should not be missing during read_and_process"
    );
    // The normalization metadata comes from the index key, so it was inferred rather than stated if the version it
    // belongs to was written with no rows in it. Staged segments carry their own, which was not.
    const bool inferred_from_empty_frame =
            (pipeline_context.tsd().total_rows() == 0 && !pipeline_context.incompletes_after_.has_value()) ||
            pipeline_context.tsd().index().type() == IndexDescriptor::Type::EMPTY;
    return FrameSchema{
            generate_initial_output_schema_descriptor(pipeline_context),
            pipeline_context.normalization(),
            inferred_from_empty_frame
    };
}

std::shared_ptr<std::unordered_set<std::string>> columns_to_decode(
        const std::shared_ptr<PipelineContext>& pipeline_context
) {
    std::shared_ptr<std::unordered_set<std::string>> res;
    ARCTICDB_DEBUG(
            log::version(),
            "Creating columns list with {} bits set",
            pipeline_context->overall_column_bitset_ ? pipeline_context->overall_column_bitset_->count() : -1
    );
    if (pipeline_context->overall_column_bitset_) {
        res = std::make_shared<std::unordered_set<std::string>>();
        auto en = pipeline_context->overall_column_bitset_->first();
        auto en_end = pipeline_context->overall_column_bitset_->end();
        while (en < en_end) {
            ARCTICDB_DEBUG(log::version(), "Adding field {}", pipeline_context->on_disk_descriptor().field(*en).name());
            res->insert(std::string(pipeline_context->on_disk_descriptor().field(*en++).name()));
        }
    }
    return res;
}

} // namespace

namespace detail {

std::vector<RangesAndKey> generate_ranges_and_keys(PipelineContext& pipeline_context) {
    std::vector<RangesAndKey> res;
    res.reserve(pipeline_context.slice_and_keys_.size());
    bool is_incomplete{false};
    for (auto it = pipeline_context.begin(); it != pipeline_context.end(); it++) {
        if (it == pipeline_context.incompletes_begin()) {
            is_incomplete = true;
        }
        auto& sk = it->slice_and_key();
        // Take a copy here as things like defrag need the keys in pipeline_context->slice_and_keys_ that aren't being
        // modified at the end
        auto key = sk.key();
        res.emplace_back(sk.slice(), std::move(key), is_incomplete);
    }
    return res;
}

FrameSchema generate_output_schema(PipelineContext& pipeline_context, const ReadQuery& read_query) {
    auto output_schema = modify_schema(create_initial_output_schema(pipeline_context), read_query.clauses_);
    if (read_query.columns) {
        std::unordered_set<std::string_view> selected_columns(read_query.columns->begin(), read_query.columns->end());
        output_schema = select_columns(std::move(output_schema), selected_columns);
        const auto& selected_fields = output_schema.stream_descriptor().fields();
        if (!pipeline_context.filter_columns_) {
            pipeline_context.filter_columns_ =
                    std::make_shared<FieldCollection>(selected_fields.size(), selected_fields.buffer().bytes());
        }
        for (const Field& field : selected_fields) {
            if (!pipeline_context.is_in_filter_columns_set(field.name())) {
                pipeline_context.filter_columns_->add(field.ref());
            }
        }
        pipeline_context.filter_columns_set_ = std::move(selected_columns);
    }
    return output_schema;
}

folly::Future<std::vector<EntityId>> read_and_schedule_processing(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<ComponentManager> component_manager, const bool decode, const bool fail_fast
) {
    const ProcessingConfig processing_config{
            opt_false(read_options.dynamic_schema()),
            pipeline_context->rows_,
            pipeline_context->on_disk_descriptor().index().type()
    };
    for (auto& clause : read_query->clauses_) {
        clause->set_processing_config(processing_config);
        clause->set_component_manager(component_manager);
    }

    auto ranges_and_keys = generate_ranges_and_keys(*pipeline_context);

    // Each element of the vector corresponds to one processing unit containing the list of indexes in ranges_and_keys
    // required for that processing unit i.e. if the first processing unit needs ranges_and_keys[0] and
    // ranges_and_keys[1], and the second needs ranges_and_keys[2] and ranges_and_keys[3] then the structure will be
    // {{0, 1}, {2, 3}}
    std::vector<std::vector<size_t>> processing_unit_indexes;
    if (read_query->clauses_.empty()) {
        processing_unit_indexes = structure_by_row_slice(ranges_and_keys);
    } else {
        processing_unit_indexes = read_query->clauses_[0]->structure_for_processing(ranges_and_keys);
    }

    const size_t max_processing_units_in_flight = max_resident_processing_units(processing_unit_indexes);
    const size_t read_window = segment_read_window();

    auto reader = decode ? store->make_uncompressed_reader(columns_to_decode(pipeline_context))
                         : store->make_compressed_reader();

    auto admission = std::make_shared<ProcessingUnitAdmissionHandler>(
            std::move(reader),
            std::move(ranges_and_keys),
            std::move(processing_unit_indexes),
            max_processing_units_in_flight,
            read_window
    );

    auto processed = schedule_clause_processing(
            std::move(component_manager),
            admission,
            std::make_shared<std::vector<std::shared_ptr<Clause>>>(read_query->clauses_),
            fail_fast
    );

    return std::move(processed).via(&async::cpu_executor());
}

folly::Future<std::vector<EntityId>> read_modify_write_data_keys(
        const std::shared_ptr<Store>& store, std::shared_ptr<ReadQuery> read_query, const ReadOptions& read_options,
        const IndexPartialKey& target_partial_index_key, const std::shared_ptr<PipelineContext>& pipeline_context,
        std::shared_ptr<ComponentManager> component_manager, const ReadModifyWriteFlags& flags,
        std::shared_ptr<DeDupMap> de_dup_map
) {
    const auto write_clause_processing_structure =
            read_query->clauses_.empty() ? ProcessingStructure::ROW_SLICE
                                         : read_query->clauses_.back()->clause_info().output_structure_;
    read_query->clauses_.push_back(std::make_shared<Clause>(WriteClause(
            target_partial_index_key,
            std::move(de_dup_map),
            store,
            write_clause_processing_structure,
            flags.decode_and_encode
    )));
    pipeline_context->set_output_schema(generate_output_schema(*pipeline_context, *read_query));

    auto processed = read_and_schedule_processing(
            store,
            pipeline_context,
            read_query,
            read_options,
            component_manager,
            flags.decode_and_encode,
            flags.fail_fast
    );
    if (!flags.fail_fast) {
        processed = std::move(processed).thenError([component_manager](folly::exception_wrapper&& ew) {
            // Wait for the writes scheduled by the units which succeeded, so that none outlives the storage
            std::vector<folly::Future<SliceAndKey>> pending_writes;
            component_manager->process_entities([&](const std::shared_ptr<folly::Future<SliceAndKey>>& write) {
                pending_writes.push_back(std::move(*write));
            });
            // thenError does not attach an executor to a returned SemiFuture, so it must be a Future
            return folly::collectAll(std::move(pending_writes))
                    .via(&async::io_executor())
                    .thenValueInline([ew = std::move(ew)](auto&&) -> std::vector<EntityId> { ew.throw_exception(); });
        });
    }
    return std::move(processed).thenValue([component_manager = std::move(component_manager),
                                           read_query = std::move(read_query),
                                           fail_fast = flags.fail_fast](std::vector<EntityId>&& processed_entity_ids) {
        std::vector<std::shared_ptr<folly::Future<SliceAndKey>>> slice_futures =
                std::get<0>(component_manager->get_and_remove_components<std::shared_ptr<folly::Future<SliceAndKey>>>(
                        processed_entity_ids
                ));
        auto write_segments_futures = util::reserve_vector<folly::Future<EntityId>>(slice_futures.size());
        for (auto&& [index, slice_future] : folly::enumerate(slice_futures)) {
            write_segments_futures.push_back(
                    std::move(*slice_future)
                            .thenValueInline([component_manager,
                                              entity_id = processed_entity_ids[index]](SliceAndKey&& slice_and_key) {
                                slice_and_key.unset_segment();
                                component_manager->add_components(entity_id, std::move(slice_and_key));
                                return entity_id;
                            })
            );
        }
        return fail_fast ? folly::collect(std::move(write_segments_futures))
                         : collect_all_then_rethrow(std::move(write_segments_futures));
    });
}

} // namespace detail

static void add_slice_to_component_manager(
        EntityId entity_id, pipelines::SegmentAndSlice&& segment_and_slice, ComponentManager& component_manager,
        EntityFetchCount fetch_count
) {
    ARCTICDB_DEBUG(log::memory(), "Adding entity id {}", entity_id);
    util::variant_match(
            std::move(segment_and_slice.segment_),
            [&](SegmentInMemory&& segment_in_memory) {
                component_manager.add_components(
                        entity_id,
                        std::make_shared<SegmentInMemory>(std::move(segment_in_memory)),
                        std::make_shared<RowRange>(std::move(segment_and_slice.ranges_and_key_.row_range_)),
                        std::make_shared<ColRange>(std::move(segment_and_slice.ranges_and_key_.col_range_)),
                        std::make_shared<AtomKey>(std::move(segment_and_slice.ranges_and_key_.key_)),
                        fetch_count
                );
            },
            [&](std::shared_ptr<Segment>&& segment) {
                component_manager.add_components(
                        entity_id,
                        std::move(segment),
                        std::make_shared<RowRange>(std::move(segment_and_slice.ranges_and_key_.row_range_)),
                        std::make_shared<ColRange>(std::move(segment_and_slice.ranges_and_key_.col_range_)),
                        std::make_shared<AtomKey>(std::move(segment_and_slice.ranges_and_key_.key_)),
                        fetch_count
                );
            }
    );
}

static size_t num_scheduling_iterations(const std::vector<std::shared_ptr<Clause>>& clauses) {
    if (clauses.empty()) {
        return 0UL;
    }
    size_t res = 1UL;
    for (auto it = std::next(clauses.cbegin()); it != clauses.cend(); ++it) {
        auto prev_it = std::prev(it);
        if ((*prev_it)->clause_info().output_structure_ != (*it)->clause_info().input_structure_) {
            ++res;
        }
    }
    ARCTICDB_DEBUG(
            log::memory(), "Processing pipeline has {} scheduling stages after the initial read and process", res
    );
    return res;
}

static void remove_processed_clauses(std::vector<std::shared_ptr<Clause>>& clauses) {
    // Erase all the clauses we have already scheduled to run
    ARCTICDB_SAMPLE_DEFAULT(RemoveProcessedClauses)
    if (!clauses.empty()) {
        auto it = std::next(clauses.cbegin());
        while (it != clauses.cend()) {
            auto prev_it = std::prev(it);
            if ((*prev_it)->clause_info().output_structure_ == (*it)->clause_info().input_structure_) {
                ++it;
            } else {
                break;
            }
        }
        clauses.erase(clauses.cbegin(), it);
    }
}

static std::pair<std::vector<std::vector<EntityId>>, std::shared_ptr<ankerl::unordered_dense::map<EntityId, size_t>>>
get_entity_ids_and_position_map(
        std::shared_ptr<ComponentManager>& component_manager, size_t num_segments,
        const std::vector<std::vector<size_t>>& processing_unit_indexes
) {
    // Map from entity id to position in segment_and_slice_futures
    auto id_to_pos = std::make_shared<ankerl::unordered_dense::map<EntityId, size_t>>();
    id_to_pos->reserve(num_segments);

    // Map from position in segment_and_slice_future_splitters to entity ids
    std::vector<EntityId> pos_to_id;
    pos_to_id.reserve(num_segments);

    auto ids = component_manager->get_new_entity_ids(num_segments);
    for (auto&& [idx, id] : folly::enumerate(ids)) {
        pos_to_id.emplace_back(id);
        id_to_pos->emplace(id, idx);
    }

    std::vector<std::vector<EntityId>> entity_work_units;
    entity_work_units.reserve(processing_unit_indexes.size());
    for (const auto& indexes : processing_unit_indexes) {
        entity_work_units.emplace_back();
        entity_work_units.back().reserve(indexes.size());
        for (auto index : indexes) {
            entity_work_units.back().emplace_back(pos_to_id[index]);
        }
    }

    return std::make_pair(std::move(entity_work_units), std::move(id_to_pos));
}

static std::shared_ptr<std::vector<folly::Future<std::vector<EntityId>>>> schedule_first_iteration(
        std::shared_ptr<ComponentManager> component_manager, size_t num_segments,
        std::vector<std::vector<EntityId>>&& entities_by_work_unit,
        std::shared_ptr<std::vector<EntityFetchCount>>&& segment_fetch_counts,
        std::vector<FutureOrSplitter>&& segment_and_slice_future_splitters,
        std::shared_ptr<ankerl::unordered_dense::map<EntityId, size_t>>&& id_to_pos,
        std::shared_ptr<std::vector<std::shared_ptr<Clause>>>& clauses,
        std::shared_ptr<ProcessingUnitAdmissionHandler> admission
) {
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            static_cast<bool>(admission), "schedule_first_iteration requires an admission handler"
    );
    // Adds each entity to the component manager exactly once. uint8_t not bool: std::vector<bool> is
    // bit-packed, so adjacent flags share a word and updates under different position mutexes are lost
    // (#3381). The lock is held across the add so a unit that skips it still sees the components.
    auto slice_added_mtx = std::make_shared<std::vector<std::mutex>>(num_segments);
    auto slice_added = std::make_shared<std::vector<uint8_t>>(num_segments, 0);
    auto futures = std::make_shared<std::vector<folly::Future<std::vector<EntityId>>>>();

    for (auto& entity_ids : entities_by_work_unit) {
        std::vector<folly::Future<pipelines::SegmentAndSlice>> local_futs;
        local_futs.reserve(entity_ids.size());
        for (auto id : entity_ids) {
            const auto pos = id_to_pos->at(id);
            auto& future_or_splitter = segment_and_slice_future_splitters[pos];
            // Some of the entities for this unit of work may be shared with other units of work
            util::variant_match(
                    future_or_splitter,
                    [&local_futs](folly::Future<pipelines::SegmentAndSlice>& fut) {
                        local_futs.emplace_back(std::move(fut));
                    },
                    [&local_futs](folly::FutureSplitter<pipelines::SegmentAndSlice>& splitter) {
                        local_futs.emplace_back(splitter.getFuture());
                    }
            );
        }

        // Switch to the CPU executor for reasons detailed in the PR description
        // https://github.com/man-group/ArcticDB/pull/3086
        auto processing_fut =
                // collectAll rather than collect so that a unit is never reported complete, admitting the next one,
                // while its own reads are still in flight
                folly::collectAll(local_futs)
                        .via(&async::cpu_executor())
                        .thenValueInline([](std::vector<folly::Try<pipelines::SegmentAndSlice>>&& segment_and_slice_trys
                                         ) {
                            auto segment_and_slices =
                                    util::reserve_vector<pipelines::SegmentAndSlice>(segment_and_slice_trys.size());
                            for (auto& segment_and_slice_try : segment_and_slice_trys) {
                                segment_and_slices.emplace_back(std::move(segment_and_slice_try).value());
                            }
                            return segment_and_slices;
                        })
                        .thenValueInline([component_manager,
                                          segment_fetch_counts,
                                          id_to_pos,
                                          slice_added_mtx,
                                          slice_added,
                                          clauses,
                                          entity_ids = std::move(entity_ids
                                          )](std::vector<pipelines::SegmentAndSlice>&& segment_and_slices) mutable {
                            for (auto&& [idx, segment_and_slice] : folly::enumerate(segment_and_slices)) {
                                auto entity_id = entity_ids[idx];
                                auto pos = id_to_pos->at(entity_id);
                                std::lock_guard lock{slice_added_mtx->at(pos)};
                                if (!(*slice_added)[pos]) {
                                    ARCTICDB_DEBUG(log::version(), "Adding entity {}", entity_id);
                                    add_slice_to_component_manager(
                                            entity_id,
                                            std::move(segment_and_slice),
                                            *component_manager,
                                            segment_fetch_counts->at(pos)
                                    );
                                    (*slice_added)[pos] = 1;
                                }
                            }
                            return async::MemSegmentProcessingTask(*clauses, std::move(entity_ids))();
                        });
        // Make sure we always mark a unit complete even if it fails, so we don't block loading the next one.
        processing_fut = std::move(processing_fut).ensure([admission]() { admission->on_processing_unit_complete(); });
        futures->emplace_back(std::move(processing_fut));
    }
    return futures;
}

folly::Future<std::vector<EntityId>> schedule_remaining_iterations(
        std::vector<std::vector<EntityId>>&& entity_ids_vec,
        const std::shared_ptr<std::vector<std::shared_ptr<Clause>>>& clauses, const bool fail_fast
) {
    auto scheduling_iterations = num_scheduling_iterations(*clauses);
    folly::Future<std::vector<std::vector<EntityId>>> entity_ids_vec_fut(std::move(entity_ids_vec));
    for (auto i = 0UL; i < scheduling_iterations; ++i) {
        entity_ids_vec_fut =
                std::move(entity_ids_vec_fut)
                        .thenValue([clauses, scheduling_iterations, i, fail_fast](
                                           std::vector<std::vector<EntityId>>&& entity_id_vectors
                                   ) {
                            ARCTICDB_RUNTIME_DEBUG(
                                    log::memory(), "Scheduling iteration {} of {}", i, scheduling_iterations
                            );

                            util::check(
                                    !clauses->empty(),
                                    "Scheduling iteration {} has no clauses to process",
                                    scheduling_iterations
                            );
                            if (i > 0) {
                                remove_processed_clauses(*clauses);
                            }
                            auto next_units_of_work =
                                    clauses->front()->structure_for_processing(std::move(entity_id_vectors));

                            std::vector<folly::Future<std::vector<EntityId>>> work_futures;
                            for (auto& unit_of_work : next_units_of_work) {
                                ARCTICDB_RUNTIME_DEBUG(
                                        log::memory(), "Scheduling work for entity ids: {}", unit_of_work
                                );
                                work_futures.emplace_back(async::submit_cpu_task(
                                        async::MemSegmentProcessingTask{*clauses, std::move(unit_of_work)}
                                ));
                            }

                            return (fail_fast ? folly::collect(std::move(work_futures))
                                              : collect_all_then_rethrow(std::move(work_futures)))
                                    .via(&async::io_executor());
                        });
    }
    return std::move(entity_ids_vec_fut).thenValueInline(util::flatten_vectors<EntityId>);
}

folly::Future<std::vector<EntityId>> schedule_clause_processing(
        std::shared_ptr<ComponentManager> component_manager, std::shared_ptr<ProcessingUnitAdmissionHandler> admission,
        std::shared_ptr<std::vector<std::shared_ptr<Clause>>> clauses, const bool fail_fast
) {
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            static_cast<bool>(admission), "schedule_clause_processing requires an admission handler"
    );
    // All the shared pointers as arguments to this function and created within it are to ensure that resources are
    // correctly kept alive after this function returns its future
    auto segment_and_slice_futures = admission->futures();
    const auto& processing_unit_indexes = admission->processing_units();
    const auto num_segments = segment_and_slice_futures.size();

    // Map from index in segment_and_slice_future_splitters to the number of calls to process in the first clause that
    // will require that segment
    auto segment_fetch_counts = generate_segment_fetch_counts(processing_unit_indexes, num_segments);

    auto segment_and_slice_future_splitters =
            split_futures(std::move(segment_and_slice_futures), *segment_fetch_counts);

    auto [entities_by_work_unit, entity_id_to_segment_pos] =
            get_entity_ids_and_position_map(component_manager, num_segments, processing_unit_indexes);

    // At this point we have a set of entity ids grouped by the work units produced by the original
    // structure_for_processing, and a map of those ids to the position in the vector of futures or future-splitters
    // (which is the same order as originally generated from the index via the pipeline_context and ranges_and_keys), so
    // we can add each entity id and its components to the component manager and schedule the first stage of work (i.e.
    // from the beginning until either the end of the pipeline or the next required structure_for_processing
    auto futures = schedule_first_iteration(
            component_manager,
            num_segments,
            std::move(entities_by_work_unit),
            std::move(segment_fetch_counts),
            std::move(segment_and_slice_future_splitters),
            std::move(entity_id_to_segment_pos),
            clauses,
            admission
    );

    // Fire the first K units' reads only after the release path (.ensure -> on_unit_complete) is set up in
    // schedule_first_iteration, so a completing unit always admits the next one.
    admission->admit_initial_processing_units();

    return (fail_fast ? folly::collect(std::move(*futures)) : collect_all_then_rethrow(std::move(*futures)))
            .via(&async::io_executor())
            .thenValueInline([clauses, fail_fast](auto&& entity_ids_vec) {
                remove_processed_clauses(*clauses);
                return schedule_remaining_iterations(
                        std::forward<decltype(entity_ids_vec)>(entity_ids_vec), clauses, fail_fast
                );
            });
}

namespace detail {

/*
 * Processes the slices in the given pipeline_context.
 *
 * Slices are processed in an order defined by the first clause in the pipeline, with slices corresponding to the same
 * processing unit collected into a single ProcessingUnit. Slices contained within a single ProcessingUnit are processed
 * within a single thread.
 *
 * Where possible (generally, when there is no column slicing), clauses are processed in the same folly thread as the
 * decompression without context switching to try and optimise cache access.
 */
folly::Future<std::vector<SliceAndKey>> read_process_and_collect(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options
) {
    auto component_manager = std::make_shared<ComponentManager>();
    pipeline_context->set_output_schema(generate_output_schema(*pipeline_context, *read_query));
    return read_and_schedule_processing(store, pipeline_context, read_query, read_options, component_manager)
            .thenValue([component_manager, pipeline_context, read_query](std::vector<EntityId>&& processed_entity_ids) {
                auto proc = gather_entities<
                        std::shared_ptr<SegmentInMemory>,
                        std::shared_ptr<RowRange>,
                        std::shared_ptr<ColRange>>(*component_manager, processed_entity_ids);
                return collect_segments(std::move(proc));
            });
}

} // namespace detail

folly::Future<VersionedItem> read_modify_write_impl(
        const std::shared_ptr<Store>& store, const std::shared_ptr<ReadQuery>& read_query,
        const ReadOptions& read_options, const WriteOptions& write_options,
        const IndexPartialKey& target_partial_index_key, const std::shared_ptr<PipelineContext>& pipeline_context,
        std::optional<proto::descriptors::UserDefinedMetadata>&& user_meta_proto
) {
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
            .thenValue([component_manager,
                        pipeline_context,
                        user_meta_proto = std::move(user_meta_proto),
                        write_options,
                        store,
                        target_partial_index_key](std::vector<EntityId>&& entities) mutable {
                std::vector<SliceAndKey> data_keys_and_slices =
                        std::get<0>(component_manager->get_components<SliceAndKey>(entities));
                ARCTICDB_DEBUG_CHECK(
                        ErrorCode::E_ASSERTION_FAILURE,
                        std::ranges::all_of(
                                data_keys_and_slices,
                                [](const SliceAndKey& slice_and_key) {
                                    return !slice_and_key.has_segment() || slice_and_key.segment().empty();
                                }
                        ),
                        "All segments should be empty after read_modify_write"
                );
                ranges::sort(data_keys_and_slices);
                compact_row_slices(data_keys_and_slices);
                const size_t row_count = data_keys_and_slices.empty()
                                                 ? 0
                                                 : data_keys_and_slices.back().slice().row_range.second -
                                                           data_keys_and_slices.front().slice().row_range.first;
                const TimeseriesDescriptor tsd = make_timeseries_descriptor(
                        row_count,
                        pipeline_context->output_descriptor(),
                        pipeline_context->output_normalization(),
                        std::move(user_meta_proto),
                        std::nullopt,
                        write_options.bucketize_dynamic
                );
                return index::write_index(
                        index_type_from_descriptor(pipeline_context->output_descriptor()),
                        tsd,
                        std::move(data_keys_and_slices),
                        target_partial_index_key,
                        store
                );
            });
}

folly::Future<SymbolProcessingResult> read_and_process(
        const std::shared_ptr<Store>& store, const VersionIdentifier& version_info,
        const std::shared_ptr<ReadQuery>& read_query, const ReadOptions& read_options,
        std::shared_ptr<ComponentManager> component_manager
) {
    folly::Future<VersionIdentifier> resolved{version_info};
    if (auto* vi = std::get_if<VersionedItem>(&version_info)) {
        resolved = read_index_key_without_column_stats(store, vi->key_)
                           .thenValueInline([](IndexInformation&& index_information) {
                               return std::make_shared<IndexInformation>(std::move(index_information));
                           });
    }
    return std::move(resolved)
            .via(&async::cpu_executor())
            .thenValueInline(
                    [store, version_info, read_query, read_options, component_manager](auto&& resolved_version
                    ) -> folly::Future<SymbolProcessingResult> {
                        auto res_versioned_item = generate_result_versioned_item(resolved_version);
                        auto pipeline_context = setup_pipeline_context(
                                store,
                                std::forward<decltype(resolved_version)>(resolved_version),
                                *read_query,
                                read_options
                        );

                        schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA>(
                                !pipeline_context->multi_key_,
                                "Multi-symbol joins not supported with recursively normalized data"
                        );

                        if (std::holds_alternative<StreamId>(version_info) && !pipeline_context->incompletes_after_) {
                            return SymbolProcessingResult{std::move(res_versioned_item), {}, {}, {}};
                        }

                        schema::check<ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA>(
                                !pipeline_context->is_pickled(), "Cannot perform multi-symbol join on pickled data"
                        );

                        FrameSchema output_schema = generate_output_schema(*pipeline_context, *read_query);
                        ARCTICDB_DEBUG(log::version(), "Fetching data to frame");

                        return read_and_schedule_processing(
                                       store, pipeline_context, read_query, read_options, std::move(component_manager)
                        )
                                .thenValueInline([res_versioned_item = std::move(res_versioned_item),
                                                  pipeline_context,
                                                  output_schema = std::move(output_schema
                                                  )](std::vector<EntityId>&& entity_ids) mutable {
                                    // Pipeline context user metadata is not populated in the case that only incomplete
                                    // segments exist for a symbol, no indexed versions
                                    return SymbolProcessingResult{
                                            std::move(res_versioned_item),
                                            pipeline_context->release_opt_user_defined_metadata().value_or(
                                                    proto::descriptors::UserDefinedMetadata{}
                                            ),
                                            std::move(output_schema),
                                            std::move(entity_ids)
                                    };
                                });
                    }
            );
}

} // namespace arcticdb::version_store
