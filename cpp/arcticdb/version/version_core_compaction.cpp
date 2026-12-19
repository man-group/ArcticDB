/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/version/version_core_internal.hpp>

#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/index_writer.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/read_options.hpp>
#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/stream/incompletes.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/stream/schema.hpp>
#include <arcticdb/stream/segment_aggregator.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/version/version_utils.hpp>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;

[[nodiscard]] static ReadOptions defragmentation_read_options_generator(const WriteOptions& options) {
    ReadOptions read_options;
    read_options.set_dynamic_schema(options.dynamic_schema);
    return read_options;
}

static void check_incompletes_index_ranges_dont_overlap(
        const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::optional<SortedValue> previous_sorted_value, const bool append_to_existing
) {
    /*
     Does nothing if the symbol is not timestamp-indexed
     Checks:
      - that the existing data is not known to be unsorted in the case of a parallel append
      - that the index ranges of incomplete segments do not overlap with one another
      - that the earliest timestamp in an incomplete segment is greater than the latest timestamp existing in the
        symbol in the case of a parallel append
     */
    if (pipeline_context->on_disk_descriptor().index().type() == IndexDescriptorImpl::Type::TIMESTAMP) {
        std::optional<timestamp> last_existing_index_value;
        // A version with no rows has no data keys, so there is no indexed slice to precede the incompletes and no
        // index value for them to be compared against.
        if (append_to_existing && pipeline_context->incompletes_after() > 0) {
            internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                    previous_sorted_value.has_value(),
                    "When staged data is appended to existing data the descriptor should hold the \"sorted\" status of "
                    "the existing data"
            );
            sorting::check<ErrorCode::E_UNSORTED_DATA>(
                    *previous_sorted_value == SortedValue::ASCENDING || *previous_sorted_value == SortedValue::UNKNOWN,
                    "Cannot append staged segments to existing data as existing data is not sorted in ascending order"
            );
            auto last_indexed_slice_and_key = std::prev(pipeline_context->incompletes_begin())->slice_and_key();
            // -1 as end_time is stored as 1 greater than the last index value in the segment
            last_existing_index_value = last_indexed_slice_and_key.key().end_time() - 1;
        }

        // Use ordered set so that we only need to compare adjacent elements
        std::set<TimestampRange> unique_timestamp_ranges;
        for (auto it = pipeline_context->incompletes_begin(); it != pipeline_context->end(); ++it) {
            if (it->slice_and_key().slice().rows().diff() == 0) {
                continue;
            }

            const auto& key = it->slice_and_key().key();
            sorting::check<ErrorCode::E_UNSORTED_DATA>(
                    !last_existing_index_value.has_value() || key.start_time() >= *last_existing_index_value,
                    "Cannot append staged segments to existing data as incomplete segment contains index value < "
                    "existing data (in UTC): {} <= {}",
                    util::format_timestamp(key.start_time()),
                    // Should never reach "" but the standard mandates that all function arguments are evaluated
                    last_existing_index_value ? util::format_timestamp(*last_existing_index_value) : ""
            );
            auto [_, inserted] = unique_timestamp_ranges.emplace(key.start_time(), key.end_time());
            // This is correct because incomplete segments aren't column sliced
            sorting::check<ErrorCode::E_UNSORTED_DATA>(
                    // If the segment is entirely covering a single index value, then duplicates are fine
                    // -1 as end_time is stored as 1 greater than the last index value in the segment
                    inserted || key.end_time() - 1 == key.start_time(),
                    "Cannot finalize staged data as 2 or more incomplete segments cover identical index values (in "
                    "UTC): ({}, {})",
                    util::format_timestamp(key.start_time()),
                    util::format_timestamp(key.end_time())
            );
        }

        for (auto it = unique_timestamp_ranges.begin(); it != unique_timestamp_ranges.end(); it++) {
            auto next_it = std::next(it);
            if (next_it != unique_timestamp_ranges.end()) {
                sorting::check<ErrorCode::E_UNSORTED_DATA>(
                        // -1 as end_time is stored as 1 greater than the last index value in the segment
                        next_it->first >= it->second - 1,
                        "Cannot finalize staged data as incomplete segment index values overlap one another (in UTC): "
                        "({}, {}) intersects ({}, {})",
                        util::format_timestamp(it->first),
                        util::format_timestamp(it->second - 1),
                        util::format_timestamp(next_it->first),
                        util::format_timestamp(next_it->second - 1)
                );
            }
        }
    }
}

static VersionedItem collate_and_write(
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        const std::vector<FrameSlice>& slices, std::vector<VariantKey> keys, size_t append_after,
        const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta
) {
    util::check(keys.size() == slices.size(), "Mismatch between slices size and key size");
    TimeseriesDescriptor tsd;

    tsd.set_stream_descriptor(pipeline_context->on_disk_descriptor());
    tsd.set_total_rows(pipeline_context->total_rows_);
    auto& tsd_proto = tsd.mutable_proto();
    tsd_proto.mutable_normalization()->CopyFrom(pipeline_context->normalization());
    if (user_meta)
        tsd_proto.mutable_user_meta()->CopyFrom(*user_meta);

    auto index = stream::index_type_from_descriptor(pipeline_context->on_disk_descriptor());
    return util::variant_match(
            index,
            [&store, &pipeline_context, &slices, &keys, &append_after, &tsd](const auto& idx) {
                using IndexType = std::decay_t<decltype(idx)>;
                index::IndexWriter<IndexType> writer(
                        store,
                        IndexPartialKey{pipeline_context->stream_id_, pipeline_context->version_id_},
                        std::move(tsd)
                );
                auto end = std::begin(pipeline_context->slice_and_keys_);
                std::advance(end, append_after);
                ARCTICDB_DEBUG(
                        log::version(),
                        "Adding {} existing keys and {} new keys: ",
                        std::distance(std::begin(pipeline_context->slice_and_keys_), end),
                        keys.size()
                );
                for (auto sk = std::begin(pipeline_context->slice_and_keys_); sk < end; ++sk)
                    writer.add(sk->key(), sk->slice());

                for (const auto& key : folly::enumerate(keys)) {
                    writer.add(to_atom(*key), slices[key.index]);
                }
                auto index_key_fut = writer.commit();
                return VersionedItem{std::move(index_key_fut).get()};
            }
    );
}

void delete_incomplete_keys(PipelineContext& pipeline_context, Store& store) {
    std::vector<entity::VariantKey> keys_to_delete;
    keys_to_delete.reserve(pipeline_context.slice_and_keys_.size() - pipeline_context.incompletes_after());
    for (auto sk = pipeline_context.incompletes_begin(); sk != pipeline_context.end(); ++sk) {
        const auto& slice_and_key = sk->slice_and_key();
        if (ARCTICDB_LIKELY(slice_and_key.key().type() == KeyType::APPEND_DATA)) {
            keys_to_delete.emplace_back(slice_and_key.key());
        } else {
            log::storage().error(
                    "Delete incomplete keys procedure tries to delete a wrong key type {}. Key type must be {}.",
                    slice_and_key.key(),
                    KeyType::APPEND_DATA
            );
        }
    }

    ARCTICDB_DEBUG(
            log::version(),
            "delete_incomplete_keys Symbol {}: Deleting {} keys",
            pipeline_context.stream_id_,
            keys_to_delete.size()
    );
    store.remove_keys(keys_to_delete).get();
}

DeleteIncompleteKeysOnExit::DeleteIncompleteKeysOnExit(
        std::shared_ptr<PipelineContext> pipeline_context, std::shared_ptr<Store> store, bool via_iteration,
        std::optional<std::vector<StageResult>> stage_results
) :
    context_(std::move(pipeline_context)),
    store_(std::move(store)),
    via_iteration_(via_iteration),
    stage_results_(std::move(stage_results)) {}

DeleteIncompleteKeysOnExit::~DeleteIncompleteKeysOnExit() {
    if (released_)
        return;

    try {
        if (context_->incompletes_after_) {
            delete_incomplete_keys(*context_, *store_);
        } else {
            // If an exception is thrown before read_incompletes_to_pipeline the keys won't be placed inside the
            // context thus they must be read manually.
            if (stage_results_) {
                delete_incomplete_keys_for_stage_results(store_, *stage_results_);
            } else {
                storage::RemoveOpts opts{.ignores_missing_key_ = true};
                auto keys_to_delete = read_incomplete_keys_for_symbol(store_, context_->stream_id_, via_iteration_);
                store_->remove_keys(keys_to_delete, opts).get();
            }
        }
    } catch (const std::exception& e) {
        // Don't emit exceptions from destructor
        log::storage().error("Failed to delete staged segments: {}", e.what());
    }
}

std::optional<DeleteIncompleteKeysOnExit> get_delete_keys_on_failure(
        const std::shared_ptr<PipelineContext>& pipeline_context, const std::shared_ptr<Store>& store,
        const CompactIncompleteParameters& parameters
) {
    if (parameters.delete_staged_data_on_failure_) {
        return std::make_optional<DeleteIncompleteKeysOnExit>(
                pipeline_context, store, parameters.via_iteration_, parameters.stage_results
        );
    }
    return std::nullopt;
}

static void read_indexed_keys_for_compaction(
        const CompactIncompleteParameters& parameters, const UpdateInfo& update_info,
        const std::shared_ptr<Store>& store, const std::shared_ptr<PipelineContext>& pipeline_context,
        ReadQuery& read_query, const ReadOptions& read_options
) {
    const bool append_to_existing = parameters.append_ && update_info.previous_index_key_.has_value();
    if (append_to_existing) {
        const auto& key = *(update_info.previous_index_key_);
        IndexInformation index_info = read_index_key_without_column_stats(store, key).get();
        read_indexed_keys_to_pipeline(pipeline_context, read_query, read_options, index_info);
    }
}

static void validate_slicing_policy_for_compaction(
        const CompactIncompleteParameters& parameters, const UpdateInfo& update_info,
        const std::shared_ptr<PipelineContext>& pipeline_context, const WriteOptions& write_options
) {
    const bool append_to_existing = parameters.append_ && update_info.previous_index_key_.has_value();
    if (append_to_existing) {
        if (!write_options.dynamic_schema && !pipeline_context->slice_and_keys_.empty()) {
            user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
                    pipeline_context->slice_and_keys_.front().slice().columns() ==
                            pipeline_context->slice_and_keys_.back().slice().columns(),
                    "Appending using sort_and_finalize_staged_data/compact_incompletes/finalize_staged_data is not"
                    " supported when existing data being appended to is column sliced."
            );
        }
    }
}

static SortedValue compute_sorted_status(const std::optional<SortedValue>& initial_sorted_status) {
    constexpr auto staged_segments_sorted_status = SortedValue::ASCENDING;
    if (initial_sorted_status.has_value()) {
        return deduce_sorted(*initial_sorted_status, staged_segments_sorted_status);
    }
    return staged_segments_sorted_status;
}

std::variant<VersionedItem, CompactionError> sort_merge_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::optional<proto::descriptors::UserDefinedMetadata>& user_meta, const UpdateInfo& update_info,
        const CompactIncompleteParameters& compaction_parameters, const WriteOptions& write_options,
        std::shared_ptr<PipelineContext>& pipeline_context
) {
    auto read_query = ReadQuery{};

    read_indexed_keys_for_compaction(
            compaction_parameters, update_info, store, pipeline_context, read_query, ReadOptions{}
    );
    validate_slicing_policy_for_compaction(compaction_parameters, update_info, pipeline_context, write_options);
    const auto num_versioned_rows = pipeline_context->total_rows_;
    const bool append_to_existing = compaction_parameters.append_ && update_info.previous_index_key_.has_value();
    // Cache this before calling read_incompletes_to_pipeline as it changes the descriptor
    const std::optional<SortedValue> initial_index_sorted_status =
            append_to_existing ? std::optional{pipeline_context->on_disk_descriptor().sorted()} : std::nullopt;
    const ReadIncompletesFlags read_incomplete_flags{
            .convert_int_to_float = compaction_parameters.convert_int_to_float_,
            .via_iteration = compaction_parameters.via_iteration_,
            .sparsify = compaction_parameters.sparsify_,
            .dynamic_schema = write_options.dynamic_schema,
            .has_active_version = update_info.previous_index_key_.has_value()
    };
    const auto read_incompletes_result = read_incompletes_to_pipeline(
            store,
            pipeline_context,
            compaction_parameters.stage_results,
            read_query,
            ReadOptions{},
            read_incomplete_flags
    );

    bool has_incomplete_segments;
    if (std::holds_alternative<CompactionError>(read_incompletes_result)) {
        return std::get<CompactionError>(read_incompletes_result);
    } else {
        has_incomplete_segments = std::get<bool>(read_incompletes_result);
    }

    user_input::check<ErrorCode::E_NO_STAGED_SEGMENTS>(
            has_incomplete_segments, "Finalizing staged data is not allowed with empty staging area"
    );

    std::vector<FrameSlice> slices;
    std::vector<folly::Future<VariantKey>> write_futures;
    auto semaphore = std::make_shared<folly::NativeSemaphore>(n_segments_live_during_compaction());
    auto index = stream::index_type_from_descriptor(pipeline_context->on_disk_descriptor());
    util::variant_match(
            index,
            [&](const stream::TimeseriesIndex& timeseries_index) {
                read_query.clauses_.emplace_back(std::make_shared<Clause>(
                        SortClause{timeseries_index.name(), pipeline_context->incompletes_after()}
                ));
                read_query.clauses_.emplace_back(std::make_shared<Clause>(RemoveColumnPartitioningClause{}));

                read_query.clauses_.emplace_back(std::make_shared<Clause>(MergeClause{
                        timeseries_index,
                        SparseColumnPolicy{},
                        stream_id,
                        pipeline_context->on_disk_descriptor(),
                        write_options.dynamic_schema
                }));
                ReadOptions read_options;
                read_options.set_dynamic_schema(write_options.dynamic_schema);
                auto segments = read_process_and_collect(
                                        store,
                                        pipeline_context,
                                        std::make_shared<ReadQuery>(std::move(read_query)),
                                        read_options
                )
                                        .get();
                if (compaction_parameters.append_ && update_info.previous_index_key_ && !segments.empty()) {
                    const timestamp last_index_on_disc = update_info.previous_index_key_->end_time() - 1;
                    const timestamp incomplete_start =
                            std::get<timestamp>(TimeseriesIndex::start_value_for_segment(segments[0].segment(store)));
                    sorting::check<ErrorCode::E_UNSORTED_DATA>(
                            last_index_on_disc <= incomplete_start,
                            "Cannot append staged segments to existing data as incomplete segment contains index value "
                            "{} < existing data {}",
                            util::format_timestamp(incomplete_start),
                            util::format_timestamp(last_index_on_disc)
                    );
                }
                pipeline_context->total_rows_ = num_versioned_rows + get_slice_rowcounts(segments);

                auto index = index_type_from_descriptor(pipeline_context->on_disk_descriptor());
                stream::SegmentAggregator<TimeseriesIndex, DynamicSchema, RowCountSegmentPolicy, SparseColumnPolicy>
                        aggregator{
                                [&slices](FrameSlice&& slice) { slices.emplace_back(std::move(slice)); },
                                DynamicSchema{*pipeline_context->staged_descriptor_, index},
                                [&write_futures, store, pipeline_context, semaphore](SegmentInMemory&& segment) {
                                    write_futures.emplace_back(write_compacted_segment<TimeseriesIndex>(
                                            *store,
                                            pipeline_context->stream_id_,
                                            pipeline_context->version_id_,
                                            std::move(segment),
                                            semaphore
                                    ));
                                },
                                RowCountSegmentPolicy(write_options.segment_row_size)
                        };

                [[maybe_unused]] size_t count = 0;
                for (auto& sk : segments) {
                    SegmentInMemory segment = sk.release_segment(store);

                    ARCTICDB_DEBUG(
                            log::version(),
                            "sort_merge_impl Symbol {} Segment {}: Segment has rows {} columns {} uncompressed bytes "
                            "{}",
                            pipeline_context->stream_id_,
                            count++,
                            segment.row_count(),
                            segment.columns().size(),
                            segment.descriptor().uncompressed_bytes()
                    );
                    // Empty columns can appear only of one staged segment is empty and adds column which
                    // does not appear in any other segment. There can also be empty columns if all segments
                    // are empty in that case this loop won't be reached as segments.size() will be 0
                    if (write_options.dynamic_schema) {
                        segment.drop_empty_columns();
                    }

                    aggregator.add_segment(std::move(segment), sk.slice(), compaction_parameters.convert_int_to_float_);
                }
                aggregator.commit();
                pipeline_context->on_disk_descriptor().set_sorted(compute_sorted_status(initial_index_sorted_status));
            },
            [&](const auto&) {
                util::raise_rte(
                        "Sort merge only supports datetime indexed data. You data does not have a datetime index."
                );
            }
    );

    auto keys = folly::collect(write_futures).get();
    auto vit =
            collate_and_write(store, pipeline_context, slices, keys, pipeline_context->incompletes_after(), user_meta);
    return vit;
}

std::variant<VersionedItem, CompactionError> compact_incomplete_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::optional<arcticdb::proto::descriptors::UserDefinedMetadata>& user_meta,
        const UpdateInfo& update_info, const CompactIncompleteParameters& compaction_parameters,
        const WriteOptions& write_options, std::shared_ptr<PipelineContext>& pipeline_context
) {

    ReadQuery read_query;
    ReadOptions read_options;
    read_options.set_dynamic_schema(true);
    std::optional<SegmentInMemory> last_indexed;
    read_indexed_keys_for_compaction(
            compaction_parameters, update_info, store, pipeline_context, read_query, ReadOptions{}
    );
    validate_slicing_policy_for_compaction(compaction_parameters, update_info, pipeline_context, write_options);
    const bool append_to_existing = compaction_parameters.append_ && update_info.previous_index_key_.has_value();
    // Cache this before calling read_incompletes_to_pipeline as it changes the descriptor.
    const std::optional<SortedValue> initial_index_sorted_status =
            append_to_existing ? std::optional{pipeline_context->on_disk_descriptor().sorted()} : std::nullopt;
    const ReadIncompletesFlags read_incomplete_flags{
            .convert_int_to_float = compaction_parameters.convert_int_to_float_,
            .via_iteration = compaction_parameters.via_iteration_,
            .sparsify = compaction_parameters.sparsify_,
            .dynamic_schema = write_options.dynamic_schema,
            .has_active_version = update_info.previous_index_key_.has_value()
    };

    const auto read_incompletes_result = read_incompletes_to_pipeline(
            store,
            pipeline_context,
            compaction_parameters.stage_results,
            read_query,
            ReadOptions{},
            read_incomplete_flags
    );

    bool has_incomplete_segments;
    if (std::holds_alternative<CompactionError>(read_incompletes_result)) {
        return std::get<CompactionError>(read_incompletes_result);
    } else {
        has_incomplete_segments = std::get<bool>(read_incompletes_result);
    }

    user_input::check<ErrorCode::E_NO_STAGED_SEGMENTS>(
            has_incomplete_segments, "Finalizing staged data is not allowed with empty staging area"
    );
    if (compaction_parameters.validate_index_) {
        check_incompletes_index_ranges_dont_overlap(pipeline_context, initial_index_sorted_status, append_to_existing);
    }
    std::vector<FrameSlice> slices;
    bool dynamic_schema = write_options.dynamic_schema;
    // The pipeline descriptor rather than the first segment's: an empty staged segment sorts first but has no index
    // for the aggregator to use.
    const auto index = index_type_from_descriptor(pipeline_context->on_disk_descriptor());
    auto policies = std::make_tuple(
            index,
            dynamic_schema ? VariantSchema{DynamicSchema::default_schema(index, stream_id)}
                           : VariantSchema{FixedSchema::default_schema(index, stream_id)},
            VariantColumnPolicy{SparseColumnPolicy{}}
    );

    CompactionResult result =
            util::variant_match(std::move(policies), [&](auto&& idx, auto&& schema, auto&& column_policy) {
                using IndexType = std::remove_reference_t<decltype(idx)>;
                using SchemaType = std::remove_reference_t<decltype(schema)>;
                using ColumnPolicyType = std::remove_reference_t<decltype(column_policy)>;
                constexpr bool validate_index_sorted = IndexType::type() == IndexDescriptorImpl::Type::TIMESTAMP;
                const CompactionOptions compaction_options{
                        .convert_int_to_float = compaction_parameters.convert_int_to_float_,
                        .validate_index = validate_index_sorted
                };
                CompactionResult compaction_result =
                        do_compact<IndexType, SchemaType, RowCountSegmentPolicy, ColumnPolicyType>(
                                pipeline_context->incompletes_begin(),
                                pipeline_context->end(),
                                pipeline_context,
                                slices,
                                store,
                                write_options.segment_row_size,
                                compaction_options
                        );
                if constexpr (std::is_same_v<IndexType, TimeseriesIndex>) {
                    pipeline_context->on_disk_descriptor().set_sorted(compute_sorted_status(initial_index_sorted_status)
                    );
                }
                return compaction_result;
            });

    return util::variant_match(
            std::move(result),
            [&slices, &pipeline_context, &store, &user_meta](CompactionWrittenKeys&& written_keys) -> VersionedItem {
                auto vit = collate_and_write(
                        store,
                        pipeline_context,
                        slices,
                        std::move(written_keys),
                        pipeline_context->incompletes_after(),
                        user_meta
                );
                return vit;
            },
            [](Error&& error) -> VersionedItem {
                error.throw_error();
                return VersionedItem{}; // unreachable
            }
    );
}

PredefragmentationInfo get_pre_defragmentation_info(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const WriteOptions& options, size_t segment_size
) {
    util::check(update_info.previous_index_key_.has_value(), "No latest undeleted version found for data compaction");

    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    pipeline_context->version_id_ = update_info.next_version_id_;

    auto read_query = std::make_shared<ReadQuery>();
    const auto& key = *(update_info.previous_index_key_);
    IndexInformation index_info = read_index_key_without_column_stats(store, key).get();
    read_indexed_keys_to_pipeline(
            pipeline_context, *read_query, defragmentation_read_options_generator(options), index_info
    );

    using CompactionStartInfo = std::pair<size_t, size_t>; // row, segment_append_after
    std::vector<CompactionStartInfo> first_col_segment_idx;
    const auto& slice_and_keys = pipeline_context->slice_and_keys_;
    first_col_segment_idx.reserve(slice_and_keys.size());
    std::optional<CompactionStartInfo> compaction_start_info;
    size_t segment_idx = 0, num_to_segments_after_compact = 0, new_segment_row_size = 0;
    for (const auto& slice_and_key : slice_and_keys) {
        auto& slice = slice_and_key.slice();

        if (slice.row_range.diff() < segment_size && !compaction_start_info)
            compaction_start_info = {slice.row_range.start(), segment_idx};

        if (slice.col_range.start() ==
            pipeline_context->on_disk_descriptor().index().field_count()) { // where data column starts
            first_col_segment_idx.emplace_back(slice.row_range.start(), segment_idx);
            if (new_segment_row_size == 0)
                ++num_to_segments_after_compact;
            new_segment_row_size += slice.row_range.diff();
            if (new_segment_row_size >= segment_size)
                new_segment_row_size = 0;
        }
        ++segment_idx;
        if (compaction_start_info && slice.row_range.start() < compaction_start_info->first) {
            auto start_point = std::ranges::lower_bound(
                    first_col_segment_idx,
                    slice.row_range.start(),
                    std::less{},
                    &decltype(first_col_segment_idx)::value_type::first
            );
            if (start_point != first_col_segment_idx.end())
                compaction_start_info = *start_point;
            else {
                log::version().warn(
                        "Missing segment containing column 0 for row {}; Resetting compaction starting point to 0",
                        slice.row_range.start()
                );
                compaction_start_info = {0u, 0u};
            }
        }
    }
    return {pipeline_context,
            read_query,
            first_col_segment_idx.size() - num_to_segments_after_compact,
            compaction_start_info ? std::make_optional<size_t>(compaction_start_info->second) : std::nullopt};
}

bool is_symbol_fragmented_impl(size_t segments_need_compaction) {
    return static_cast<int64_t>(segments_need_compaction) >=
           ConfigsMap::instance()->get_int("SymbolDataCompact.SegmentCount", 100);
}

VersionedItem defragment_symbol_data_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const WriteOptions& options, size_t segment_size
) {
    auto pre_defragmentation_info = get_pre_defragmentation_info(store, stream_id, update_info, options, segment_size);
    util::check(
            is_symbol_fragmented_impl(pre_defragmentation_info.segments_need_compaction) &&
                    pre_defragmentation_info.append_after.has_value(),
            "Nothing to compact in defragment_symbol_data"
    );

    // in the new index segment, we will start appending after this value
    std::vector<FrameSlice> slices;
    const auto index = index_type_from_descriptor(pre_defragmentation_info.pipeline_context->on_disk_descriptor());
    auto policies = std::make_tuple(
            index,
            options.dynamic_schema ? VariantSchema{DynamicSchema::default_schema(index, stream_id)}
                                   : VariantSchema{FixedSchema::default_schema(index, stream_id)}
    );

    CompactionResult result = util::variant_match(
            std::move(policies),
            [&slices, &store, &options, &pre_defragmentation_info, segment_size = segment_size](
                    auto&& idx, auto&& schema
            ) {
                pre_defragmentation_info.read_query->clauses_.emplace_back(std::make_shared<Clause>(
                        RemoveColumnPartitioningClause{pre_defragmentation_info.append_after.value()}
                ));
                auto segments = read_process_and_collect(
                                        store,
                                        pre_defragmentation_info.pipeline_context,
                                        pre_defragmentation_info.read_query,
                                        defragmentation_read_options_generator(options)
                )
                                        .get();
                using IndexType = std::remove_reference_t<decltype(idx)>;
                using SchemaType = std::remove_reference_t<decltype(schema)>;
                static constexpr CompactionOptions compaction_options = {
                        .convert_int_to_float = false, .validate_index = false
                };

                return do_compact<IndexType, SchemaType, RowCountSegmentPolicy, DenseColumnPolicy>(
                        segments.begin(),
                        segments.end(),
                        pre_defragmentation_info.pipeline_context,
                        slices,
                        store,
                        segment_size,
                        compaction_options
                );
            }
    );

    return util::variant_match(
            std::move(result),
            [&slices, &pre_defragmentation_info, &store](CompactionWrittenKeys&& written_keys) -> VersionedItem {
                return collate_and_write(
                        store,
                        pre_defragmentation_info.pipeline_context,
                        slices,
                        std::move(written_keys),
                        pre_defragmentation_info.append_after.value(),
                        std::nullopt
                );
            },
            [](Error&& error) -> VersionedItem {
                error.throw_error();
                return VersionedItem{}; // unreachable
            }
    );
}

} // namespace arcticdb::version_store

namespace arcticdb {

void remove_written_keys(Store* const store, CompactionWrittenKeys&& written_keys) {
    log::version().debug("Error during compaction, removing {} keys written before failure", written_keys.size());
    store->remove_keys_sync(std::move(written_keys));
}

bool is_segment_unsorted(const SegmentInMemory& segment) {
    return segment.descriptor().sorted() == SortedValue::DESCENDING ||
           segment.descriptor().sorted() == SortedValue::UNSORTED;
}

size_t n_segments_live_during_compaction() {
    int64_t default_count = 2 * static_cast<int64_t>(async::TaskScheduler::instance()->io_thread_count());
    int64_t res = ConfigsMap::instance()->get_int("VersionStore.NumSegmentsLiveDuringCompaction", default_count);
    log::version().debug("Allowing up to {} segments to be live during compaction", res);
    static constexpr auto max_size = static_cast<int64_t>(folly::NativeSemaphore::value_max_v);
    util::check(
            res < max_size,
            "At most {} live segments during compaction supported but were {}, adjust "
            "VersionStore.NumSegmentsLiveDuringCompaction",
            max_size,
            res
    );
    util::check(res > 0, "VersionStore.NumSegmentsLiveDuringCompaction must be strictly positive but was {}", res);
    return static_cast<size_t>(res);
}

} // namespace arcticdb
