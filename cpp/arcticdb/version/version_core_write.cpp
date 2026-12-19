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
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/index_writer.hpp>
#include <arcticdb/pipeline/query.hpp>
#include <arcticdb/pipeline/read_pipeline.hpp>
#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/stream/schema.hpp>
#include <arcticdb/stream/stream_sink.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/util/format_date.hpp>
#include <arcticdb/util/name_validation.hpp>
#include <arcticdb/version/schema_checks.hpp>
#include <arcticdb/version/version_utils.hpp>

#include <algorithm>
#include <iterator>
#include <optional>

namespace arcticdb::version_store {

using namespace detail;

std::tuple<IndexPartialKey, SlicingPolicy> get_partial_key_and_slicing_policy(
        const std::shared_ptr<Store>& store, const WriteOptions& options, const InputFrame& frame, VersionId version_id,
        bool validate_index
) {
    if (version_id == 0) {
        auto check_outcome = verify_symbol_key(frame.desc().id(), store);
        if (std::holds_alternative<Error>(check_outcome)) {
            std::get<Error>(check_outcome).throw_error();
        }
    }

    // Slice the frame according to the write options
    auto slicing_arg = get_slicing_policy(options, frame);
    auto partial_key = IndexPartialKey{frame.desc().id(), version_id};
    if (validate_index && !index_is_not_timeseries_or_is_sorted_ascending(frame)) {
        sorting::raise<ErrorCode::E_UNSORTED_DATA>(
                "When calling write with validate_index enabled, input data must be sorted"
        );
    }

    return std::make_tuple(partial_key, slicing_arg);
}

folly::Future<entity::AtomKey> async_write_dataframe_impl(
        const std::shared_ptr<Store>& store, VersionId version_id, const std::shared_ptr<InputFrame>& frame,
        const WriteOptions& options, const std::shared_ptr<DeDupMap>& de_dup_map, bool sparsify_floats,
        bool validate_index
) {
    ARCTICDB_SAMPLE(DoWrite, 0)
    frame->set_bucketize_dynamic(options.bucketize_dynamic);
    auto [partial_key, slicing_policy] =
            get_partial_key_and_slicing_policy(store, options, *frame, version_id, validate_index);
    return write_frame(std::move(partial_key), frame, slicing_policy, store, de_dup_map, sparsify_floats);
}

static void sorted_data_check_append(const InputFrame& frame, const TimeseriesDescriptor& existing_tsd) {
    if (frame.empty()) {
        // Nothing to be out of order, and the index it was normalized with is not the one it was given, so neither
        // side's sortedness has anything to say about it.
        return;
    }
    if (!index_is_not_timeseries_or_is_sorted_ascending(frame)) {
        sorting::raise<ErrorCode::E_UNSORTED_DATA>(
                "When calling append with validate_index enabled, input data must be sorted"
        );
    }
    sorting::check<ErrorCode::E_UNSORTED_DATA>(
            !std::holds_alternative<stream::TimeseriesIndex>(frame.index) ||
                    existing_tsd.sorted() == SortedValue::ASCENDING,
            "When calling append with validate_index enabled, the existing data must be sorted"
    );
}

static void check_update_data_is_sorted_timeseries(
        const InputFrame& frame, const index::IndexSegmentReader& index_segment_reader
) {
    bool is_time_series = std::holds_alternative<stream::TimeseriesIndex>(frame.index);
    schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
            is_time_series, "When calling update, the input data must have a time series index."
    );
    bool input_data_is_sorted =
            frame.desc().sorted() == SortedValue::ASCENDING || frame.desc().sorted() == SortedValue::UNKNOWN;
    // If changing this error message, the corresponding message in _normalization.py::restrict_data_to_date_range_only
    // should also be updated
    sorting::check<ErrorCode::E_UNSORTED_DATA>(
            input_data_is_sorted, "When calling update, the input data must be sorted."
    );
    schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
            index::is_timeseries_or_empty_index(index_segment_reader.tsd().index()),
            "When calling update, the existing data must have a time series index."
    );
    bool existing_data_is_sorted = index_segment_reader.sorted() == SortedValue::ASCENDING ||
                                   index_segment_reader.sorted() == SortedValue::UNKNOWN;
    sorting::check<ErrorCode::E_UNSORTED_DATA>(
            existing_data_is_sorted, "When calling update, the existing data must be sorted."
    );
}

static void set_frame_offset_and_bucketize_dynamic(InputFrame& frame, const TimeseriesDescriptor& existing_tsd) {
    frame.set_offset(static_cast<ssize_t>(existing_tsd.total_rows()));
    frame.set_bucketize_dynamic(existing_tsd.column_groups());
}

namespace detail {

// Performs checks and returs the TimeseriesDescriptor as a result of an append
TimeseriesDescriptor prepare_append(
        InputFrame& frame, const TimeseriesDescriptor& existing_tsd,
        const std::optional<IndexValue>& last_existing_index_value, const WriteOptions& write_options,
        bool validate_index
) {
    auto combined = combine_existing_tsd_with_frame(APPEND, write_options.dynamic_schema, existing_tsd, frame);
    if (validate_index) {
        sorted_data_check_append(frame, existing_tsd);
    }
    util::variant_match(
            frame.index,
            [&existing_tsd, &last_existing_index_value, &frame, &write_options](const TimeseriesIndex&) {
                util::check(frame.has_index(), "Cannot append timeseries without index");
                if (existing_tsd.total_rows() != 0 && frame.num_rows != 0) {
                    util::check(
                            last_existing_index_value.has_value(),
                            "Cannot append timeseries: last index value of existing data is unknown"
                    );
                    auto first_index = NumericIndex{frame.index_value_at(0)};
                    auto prev = std::get<NumericIndex>(*last_existing_index_value);
                    util::check(
                            write_options.ignore_sort_order || prev - 1 <= first_index,
                            "Can't append dataframe with start index {} to existing sequence "
                            "ending at {}",
                            util::format_timestamp(first_index),
                            util::format_timestamp(prev)
                    );
                }
            },
            [](const auto&) {
                // Do whatever, but you can't range search it
            }
    );
    set_frame_offset_and_bucketize_dynamic(frame, existing_tsd);
    return tsd_from_schema(std::move(combined), frame.num_rows + frame.offset, frame);
}

} // namespace detail

// Performs checks and returns the TimeseriesDescriptor as a result of an update. Combining the schemas is also the
// compatibility check, so it happens here, before any data keys are written; doing it the other way round would
// orphan data keys when the schemas turn out not to combine.
static TimeseriesDescriptor prepare_update(
        InputFrame& frame, const index::IndexSegmentReader& index_segment_reader, bool dynamic_schema
) {
    check_update_data_is_sorted_timeseries(frame, index_segment_reader);
    (void)check_and_mark_slices(index_segment_reader, false, std::nullopt);
    auto combined = combine_existing_tsd_with_frame(UPDATE, dynamic_schema, index_segment_reader.tsd(), frame);
    frame.set_bucketize_dynamic(index_segment_reader.bucketize_dynamic());
    // Unlike an append, the row count is only known once the new segments have been intersected with the existing
    // ones, so the descriptor carries a placeholder that async_update_impl overwrites with set_total_rows.
    constexpr size_t placeholder_total_rows = 1;
    return tsd_from_schema(std::move(combined), placeholder_total_rows, frame);
}

folly::Future<AtomKey> async_append_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const std::shared_ptr<InputFrame>& frame,
        const WriteOptions& options, bool validate_index
) {
    util::check(
            update_info.previous_index_key_.has_value(), "Cannot append as there is no previous index key to append to"
    );
    ARCTICDB_DEBUG(
            log::version(), "append stream_id: {} , version_id: {}", frame->desc().id(), update_info.next_version_id_
    );
    return index::async_get_index_reader(*(update_info.previous_index_key_), store)
            // This future will complete on the IO executor
            .thenValueInline([store, update_info = update_info, frame, options, validate_index](
                                     index::IndexSegmentReader&& index_segment_reader
                             ) {
                const std::optional<IndexValue> last_existing_index_value =
                        index_segment_reader.tsd().total_rows() == 0 ? std::optional<IndexValue>()
                                                                     : index_segment_reader.last()->key().end_index();
                auto merged_tsd = prepare_append(
                        *frame, index_segment_reader.tsd(), last_existing_index_value, options, validate_index
                );
                auto slicing_arg = get_slicing_policy(options, *frame);
                return append_frame(
                        IndexPartialKey{frame->desc().id(), update_info.next_version_id_},
                        frame,
                        slicing_arg,
                        index_segment_reader,
                        store,
                        std::move(merged_tsd)
                );
            });
}

namespace {

bool is_before(const IndexRange& a, const IndexRange& b) { return a.start_ < b.start_; }

bool is_after(const IndexRange& a, const IndexRange& b) { return a.end_ > b.end_; }

/// Represents all slices which are intersecting (but not overlapping) with range passed to update
/// First member is a vector of all segments intersecting with the first row-slice of the update range
/// Second member is a vector of all segments intersecting with the last row-slice of the update range
using IntersectingSegments = std::tuple<std::vector<SliceAndKey>, std::vector<SliceAndKey>>;

[[nodiscard]] folly::Future<IntersectingSegments> async_intersecting_segments(
        const std::shared_ptr<std::vector<SliceAndKey>>& affected_keys, const IndexRange& front_range,
        const IndexRange& back_range, VersionId version_id, const std::shared_ptr<Store>& store
) {
    if (!front_range.specified_ && !back_range.specified_) {
        return folly::makeFuture<IntersectingSegments>(IntersectingSegments{});
    }
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            front_range.specified_ && back_range.specified_,
            "Both first and last index range of the update range must intersect with at least one of the slices in the "
            "dataframe"
    );
    std::vector<folly::Future<SliceAndKey>> maybe_intersect_before_fut;
    std::vector<folly::Future<SliceAndKey>> maybe_intersect_after_fut;

    for (const auto& affected_slice_and_key : *affected_keys) {
        const auto& affected_range = affected_slice_and_key.key().index_range();
        if (intersects(affected_range, front_range) && !overlaps(affected_range, front_range) &&
            is_before(affected_range, front_range)) {
            maybe_intersect_before_fut.emplace_back(async_rewrite_partial_segment(
                    affected_slice_and_key, front_range, version_id, AffectedSegmentPart::START, store
            ));
        }

        if (intersects(affected_range, back_range) && !overlaps(affected_range, back_range) &&
            is_after(affected_range, back_range)) {
            maybe_intersect_after_fut.emplace_back(async_rewrite_partial_segment(
                    affected_slice_and_key, back_range, version_id, AffectedSegmentPart::END, store
            ));
        }
    }
    return collectAll(
                   collectAll(maybe_intersect_before_fut)
                           .via(&async::io_executor())
                           .thenValueInline([store](std::vector<folly::Try<SliceAndKey>>&& maybe_intersect_before) {
                               return rollback_slices_on_quota_exceeded(
                                       std::move(maybe_intersect_before), std::static_pointer_cast<StreamSink>(store)
                               );
                           }),
                   collectAll(maybe_intersect_after_fut)
                           .via(&async::io_executor())
                           .thenValueInline([store](std::vector<folly::Try<SliceAndKey>>&& maybe_intersect_after) {
                               return rollback_slices_on_quota_exceeded(
                                       std::move(maybe_intersect_after), std::static_pointer_cast<StreamSink>(store)
                               );
                           })
    )
            .via(&async::cpu_executor())
            .thenValue([store](auto&& try_before_and_after) -> folly::Future<IntersectingSegments> {
                auto& [try_intersect_before, try_intersect_after] = try_before_and_after;

                return rollback_batches_on_quota_exceeded(
                               {std::move(try_intersect_before), std::move(try_intersect_after)}, store
                )
                        .via(&async::cpu_executor())
                        .thenValue([](auto&& batch) {
                            auto& intersect_before = batch[0];
                            auto& intersect_after = batch[1];
                            return IntersectingSegments{std::move(intersect_before), std::move(intersect_after)};
                        });
            })
            .via(&async::io_executor());
}

} // namespace

VersionedItem delete_range_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const UpdateInfo& update_info,
        const UpdateQuery& query, bool dynamic_schema
) {

    util::check(update_info.previous_index_key_.has_value(), "Cannot delete from non-existent symbol {}", stream_id);
    util::check(query.row_filter.has_value(), "Delete range requires index range argument");
    const auto& index_range = *query.row_filter;
    ARCTICDB_DEBUG(
            log::version(),
            "Delete range in versioned dataframe for stream_id: {} , version_id = {}",
            stream_id,
            update_info.next_version_id_
    );

    auto index_segment_reader = index::get_index_reader(update_info.previous_index_key_.value(), store);
    util::check_rte(!index_segment_reader.is_pickled(), "Cannot delete date range of pickled data");

    auto index = index_type_from_descriptor(index_segment_reader.tsd().as_stream_descriptor());
    util::check(
            std::holds_alternative<TimeseriesIndex>(index),
            "Delete in range will not work as expected with a non-timeseries index"
    );

    std::vector<FilterQuery> queries = build_update_query_filters(
            query.row_filter, index, index_range, dynamic_schema, index_segment_reader.bucketize_dynamic()
    );
    auto combined = combine_filter_functions(queries);
    auto affected_keys = filter_index(index_segment_reader, std::move(combined));
    std::vector<SliceAndKey> unaffected_keys;
    std::ranges::set_difference(index_segment_reader, affected_keys, std::back_inserter(unaffected_keys));

    auto [intersect_before, intersect_after] = async_intersecting_segments(
                                                       std::make_shared<std::vector<SliceAndKey>>(affected_keys),
                                                       index_range,
                                                       index_range,
                                                       update_info.next_version_id_,
                                                       store
    )
                                                       .get();

    size_t row_count = 0;
    const std::array<std::vector<SliceAndKey>, 5> groups{
            strictly_before(index_range, unaffected_keys),
            std::move(intersect_before),
            std::move(intersect_after),
            strictly_after(index_range, unaffected_keys)
    };
    auto flattened_slice_and_keys = flatten_and_fix_rows(groups, row_count);

    std::ranges::sort(flattened_slice_and_keys);
    auto version_key_fut = util::variant_match(
            index,
            [&index_segment_reader, &flattened_slice_and_keys, &stream_id, &update_info, &store, &row_count](
                    const auto& idx
            ) {
                using IndexType = std::decay_t<decltype(idx)>;
                auto tsd = std::make_shared<TimeseriesDescriptor>(index_segment_reader.tsd().clone());
                tsd->set_total_rows(row_count);
                return pipelines::index::write_index<IndexType>(
                        *tsd,
                        std::move(flattened_slice_and_keys),
                        IndexPartialKey{stream_id, update_info.next_version_id_},
                        store
                );
            }
    );
    auto versioned_item = VersionedItem(std::move(version_key_fut).get());
    ARCTICDB_DEBUG(log::version(), "updated stream_id: {} , version_id: {}", stream_id, update_info.next_version_id_);
    return versioned_item;
}

struct UpdateRanges {
    IndexRange front;
    IndexRange back;
    IndexRange original_index_range;
};

static UpdateRanges compute_update_ranges(
        const std::optional<IndexRange>& row_filter, const InputFrame& update_frame,
        std::span<SliceAndKey> update_slice_and_keys
) {
    if (row_filter.has_value()) {
        return UpdateRanges{*row_filter, *row_filter, *row_filter};
    } else {
        util::check(
                std::holds_alternative<TimeseriesIndex>(update_frame.index),
                "Update with row count index is not permitted"
        );
        if (update_slice_and_keys.empty()) {
            // If there are no new keys, then we can't intersect with the existing data.
            return UpdateRanges{{}, {}, update_frame.index_range};
        }
        return UpdateRanges{
                update_slice_and_keys.front().key().index_range(),
                update_slice_and_keys.back().key().index_range(),
                update_frame.index_range
        };
    }
}

static std::shared_ptr<std::vector<SliceAndKey>> get_keys_affected_by_update(
        const index::IndexSegmentReader& index_segment_reader, const InputFrame& frame, const UpdateQuery& query,
        bool dynamic_schema
) {
    std::vector<FilterQuery> queries = build_update_query_filters(
            query.row_filter, frame.index, frame.index_range, dynamic_schema, index_segment_reader.bucketize_dynamic()
    );
    return std::make_shared<std::vector<SliceAndKey>>(
            filter_index(index_segment_reader, combine_filter_functions(queries))
    );
}

static std::vector<SliceAndKey> get_keys_not_affected_by_update(
        const index::IndexSegmentReader& index_segment_reader, std::span<const SliceAndKey> affected_keys
) {
    std::vector<SliceAndKey> unaffected_keys;
    std::ranges::set_difference(index_segment_reader, affected_keys, std::back_inserter(unaffected_keys));
    return unaffected_keys;
}

static std::pair<std::vector<SliceAndKey>, size_t> get_slice_and_keys_for_update(
        const UpdateRanges& update_ranges, std::span<const SliceAndKey> unaffected_keys,
        std::span<const SliceAndKey> affected_keys, IntersectingSegments&& segments_intersecting_with_update_range,
        std::vector<SliceAndKey>&& new_slice_and_keys
) {
    const size_t new_keys_size = new_slice_and_keys.size();
    size_t row_count = 0;
    const std::array<std::vector<SliceAndKey>, 5> groups{
            strictly_before(update_ranges.original_index_range, unaffected_keys),
            std::move(std::get<0>(segments_intersecting_with_update_range)),
            std::move(new_slice_and_keys),
            std::move(std::get<1>(segments_intersecting_with_update_range)),
            strictly_after(update_ranges.original_index_range, unaffected_keys)
    };
    auto flattened_slice_and_keys = flatten_and_fix_rows(groups, row_count);
    util::check(
            unaffected_keys.size() + new_keys_size + (affected_keys.size() * 2) >= flattened_slice_and_keys.size(),
            "Output size mismatch: {} + {} + (2 * {}) < {}",
            unaffected_keys.size(),
            new_keys_size,
            affected_keys.size(),
            flattened_slice_and_keys.size()
    );
    std::ranges::sort(flattened_slice_and_keys);
    return {flattened_slice_and_keys, row_count};
}

folly::Future<AtomKey> async_update_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info, const UpdateQuery& query,
        const std::shared_ptr<InputFrame>& frame, const WriteOptions& options, bool dynamic_schema
) {
    return index::async_get_index_reader(*(update_info.previous_index_key_), store)
            // This future will complete on the IO executor
            .thenValueInline([store, update_info = update_info, query, frame, options, dynamic_schema](
                                     index::IndexSegmentReader&& index_segment_reader
                             ) {
                auto tsd = prepare_update(*frame, index_segment_reader, dynamic_schema);
                ARCTICDB_DEBUG(
                        log::version(),
                        "Update versioned dataframe for stream_id: {} , version_id = {}",
                        frame->desc().id(),
                        update_info.previous_index_key_->version_id()
                );
                return slice_and_write(
                               frame,
                               get_slicing_policy(options, *frame),
                               IndexPartialKey{frame->desc().id(), update_info.next_version_id_},
                               store
                )
                        .via(&async::cpu_executor())
                        .thenValue([store,
                                    update_info = update_info,
                                    query,
                                    frame,
                                    dynamic_schema,
                                    index_segment_reader = std::move(index_segment_reader),
                                    tsd = std::move(tsd)](std::vector<SliceAndKey>&& new_slice_and_keys) mutable {
                            std::ranges::sort(new_slice_and_keys);
                            auto affected_keys =
                                    get_keys_affected_by_update(index_segment_reader, *frame, query, dynamic_schema);
                            auto unaffected_keys =
                                    get_keys_not_affected_by_update(index_segment_reader, *affected_keys);
                            util::check(
                                    affected_keys->size() + unaffected_keys.size() == index_segment_reader.size(),
                                    "The sum of affected keys and unaffected keys must be "
                                    "equal to the total number of "
                                    "keys {} + {} != {}",
                                    affected_keys->size(),
                                    unaffected_keys.size(),
                                    index_segment_reader.size()
                            );
                            const UpdateRanges update_ranges =
                                    compute_update_ranges(query.row_filter, *frame, new_slice_and_keys);
                            auto new_slice_and_keys_ptr =
                                    std::make_shared<std::vector<SliceAndKey>>(std::move(new_slice_and_keys));
                            return async_intersecting_segments(
                                           affected_keys,
                                           update_ranges.front,
                                           update_ranges.back,
                                           update_info.next_version_id_,
                                           store
                            )
                                    .thenValue([new_slice_and_keys_ptr,
                                                update_ranges = update_ranges,
                                                unaffected_keys = std::move(unaffected_keys),
                                                affected_keys = std::move(affected_keys),
                                                index_segment_reader = std::move(index_segment_reader),
                                                frame,
                                                tsd = std::move(tsd),
                                                update_info = std::move(update_info),
                                                store](IntersectingSegments&& intersecting_segments) mutable {
                                        auto [flattened_slice_and_keys, row_count] = get_slice_and_keys_for_update(
                                                update_ranges,
                                                unaffected_keys,
                                                *affected_keys,
                                                std::move(intersecting_segments),
                                                std::move(*new_slice_and_keys_ptr)
                                        );
                                        tsd.set_total_rows(row_count);
                                        return index::write_index(
                                                index_type_from_descriptor(tsd.as_stream_descriptor()),
                                                tsd,
                                                std::move(flattened_slice_and_keys),
                                                IndexPartialKey{frame->desc().id(), update_info.next_version_id_},
                                                store
                                        );
                                    })
                                    .thenError([store,
                                                new_slice_and_keys_ptr](folly::exception_wrapper&& error) mutable {
                                        if (error.template is_compatible_with<QuotaExceededException>()) {
                                            return remove_slice_and_keys(std::move(*new_slice_and_keys_ptr), *store)
                                                    .thenTry([error](auto&&) {
                                                        return folly::makeSemiFuture<AtomKeyImpl>(error);
                                                    });
                                        }
                                        return folly::makeFuture<AtomKeyImpl>(error);
                                    });
                        });
            });
}

folly::Future<AtomKey> async_write_metadata_impl(
        const std::shared_ptr<Store>& store, const UpdateInfo& update_info,
        arcticdb::proto::descriptors::UserDefinedMetadata&& user_meta
) {
    util::check(
            update_info.previous_index_key_.has_value(),
            "Cannot write metadata as there is no previous index key to update"
    );
    ARCTICDB_DEBUG(
            log::version(),
            "write metadata for stream_id: {} , version_id: {}",
            update_info.previous_index_key_->id(),
            update_info.next_version_id_
    );
    return store->read(*update_info.previous_index_key_)
            .thenValue([store, update_info = update_info, user_meta = std::move(user_meta)](
                               std::pair<VariantKey, SegmentInMemory>&& key_segment
                       ) mutable {
                auto& segment = key_segment.second;
                *segment.mutable_index_descriptor().mutable_proto().mutable_user_meta() = std::move(user_meta);
                const auto& index_key = *update_info.previous_index_key_;
                return store->write(
                        index_key.type(),
                        update_info.next_version_id_,
                        index_key.id(),
                        index_key.start_index(),
                        index_key.end_index(),
                        std::move(segment)
                );
            })
            .thenValueInline([](VariantKey&& key) { return to_atom(std::move(key)); });
}

} // namespace arcticdb::version_store
