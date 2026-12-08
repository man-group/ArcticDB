/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/pipeline/slicing.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <arcticdb/util/variant.hpp>
#include <arcticdb/util/simple_string_hash.hpp>

namespace arcticdb::pipelines {

namespace {
std::pair<size_t, size_t> get_index_and_field_count(const arcticdb::pipelines::InputFrame& frame) {
    return {frame.desc().index().field_count(), frame.desc().fields().size()};
}

void add_index_fields(const arcticdb::pipelines::InputFrame& frame, FieldCollection& current_fields) {
    for (auto i = 0u; i < frame.desc().index().field_count(); ++i) {
        const auto& field = frame.desc().fields(0);
        current_fields.add({field.type(), field.name()});
    }
}

std::pair<size_t, size_t> get_first_and_last_row(const arcticdb::pipelines::InputFrame& frame) {
    return {frame.offset, frame.num_rows + frame.offset};
}

bool object_type_supports_reading_slice_subset(const proto::descriptors::NormalizationMetadata& norm) {
    switch (norm.input_type_case()) {
    case proto::descriptors::NormalizationMetadata::kMsgPackFrame:
    case proto::descriptors::NormalizationMetadata::kNp:
        return false;
    default:
        return true;
    }
}
} // namespace

size_t indivisible_object_rows_per_segment(
        size_t num_rows, size_t rows_per_segment, std::optional<uint64_t> max_object_size
) {
    // Mongo caps documents at 16MB. For an ndarray of uncompressable strings, it would be easy to exceed this, so do
    // not change the current behaviour. LMDB defaults to 4GiB, but can also have a small max_object_size based on the
    // map size. S3, GCP, and Azure are all at least 5GB.
    if (num_rows == 0 || (max_object_size.has_value() && *max_object_size < 0xffffffffULL)) {
        return rows_per_segment;
    }
    auto default_row_slices = (num_rows + rows_per_segment - 1) / rows_per_segment;
    auto config_option = ConfigsMap::instance()->get_int("VersionStore.IndivisibleObjectMaxDataKeys", 256);
    if (config_option < 1) {
        log::version().warn(
                "VersionStore.IndivisibleObjectMaxDataKeys must be positive, received {}. Defaulting to 256",
                config_option
        );
        config_option = 256;
    }
    auto row_slices = std::min(default_row_slices, static_cast<size_t>(config_option));
    return (num_rows + row_slices - 1) / row_slices;
}

size_t slicing_rows_per_segment(
        const proto::descriptors::NormalizationMetadata& norm, size_t total_rows, size_t default_rows_per_segment,
        std::optional<uint64_t> max_object_size
) {
    if (object_type_supports_reading_slice_subset(norm)) {
        return default_rows_per_segment;
    } else {
        return indivisible_object_rows_per_segment(total_rows, default_rows_per_segment, max_object_size);
    }
}

SlicingPolicy get_slicing_policy(
        const WriteOptions& options, const InputFrame& frame, std::optional<uint64_t> max_object_size
) {
    auto rows_per_segment =
            slicing_rows_per_segment(frame.norm_meta, frame.num_rows, options.segment_row_size, max_object_size);
    if (frame.bucketize_dynamic) {
        const auto [index_count, field_count] = get_index_and_field_count(frame);
        const auto col_count = field_count - index_count;
        const auto num_buckets = std::min(
                static_cast<size_t>(std::ceil(double(col_count) / options.column_group_size)), options.max_num_buckets
        );
        return HashedSlicer(num_buckets, rows_per_segment);
    }
    return FixedSlicer{options.column_group_size, rows_per_segment};
}

std::vector<FrameSlice> slice(InputFrame& frame, const SlicingPolicy& arg) {
    return util::variant_match(
            arg,
            [&frame](NoSlicing) -> std::vector<FrameSlice> {
                return {FrameSlice{
                        std::make_shared<StreamDescriptor>(frame.desc()),
                        ColRange{frame.desc().index().field_count(), frame.desc().fields().size()},
                        RowRange{0, frame.num_rows}
                }};
            },
            [&frame](const auto& slicer) { return slicer(frame); }
    );
}

std::vector<FrameSlice> FixedSlicer::operator()(const arcticdb::pipelines::InputFrame& frame) const {
    const auto [first_row, last_row] = get_first_and_last_row(frame);
    std::vector<RowRange> row_ranges;
    row_ranges.reserve((last_row - first_row + row_per_slice_ - 1) / row_per_slice_);
    for (std::size_t r = first_row, end = last_row; r < end; r += row_per_slice_) {
        auto rdist = std::min(last_row - r, row_per_slice_);
        row_ranges.emplace_back(r, r + rdist);
    }
    if (row_ranges.empty()) {
        return {};
    }
    std::vector<ColRange> col_ranges;
    const auto [index_count, total_field_count] = get_index_and_field_count(frame);
    auto start_col = index_count;
    // We do not support writing frames with zero columns, and so there will always be at least one column range here
    do {
        auto col_count = std::min(total_field_count - start_col, col_per_slice_);
        col_ranges.emplace_back(start_col, start_col + col_count);
        start_col += col_count;
    } while (start_col < total_field_count);
    return SpecificSlicer{std::move(row_ranges), std::move(col_ranges)}(frame);
}

SpecificSlicer::SpecificSlicer(std::vector<RowRange>&& row_ranges, std::vector<ColRange>&& col_ranges) :
    row_ranges_(std::move(row_ranges)),
    col_ranges_(std::move(col_ranges)) {
    util::check(
            !row_ranges_.empty() && !col_ranges_.empty(), "Expected non-empty row and col ranges in SpecificSlicer ctor"
    );
    ARCTICDB_DEBUG_CHECK(
            ErrorCode::E_ASSERTION_FAILURE,
            std::ranges::is_sorted(row_ranges_) && std::ranges::is_sorted(col_ranges_),
            "SpecificSlicer ctor expects sorted input row and col ranges"
    );
}

std::vector<FrameSlice> SpecificSlicer::operator()(const arcticdb::pipelines::InputFrame& frame) const {
    util::check(
            row_ranges_.front().first >= frame.offset && row_ranges_.back().second <= frame.offset + frame.num_rows,
            "SpecificSlicer expected row ranges to lie within input frame"
    );
    auto fields_pos = std::begin(frame.desc().fields());
    std::advance(fields_pos, col_ranges_.front().first);

    auto id = frame.desc().id();
    auto index = frame.desc().index();

    std::vector<FrameSlice> slices;
    slices.reserve(row_ranges_.size() * col_ranges_.size());
    // order of the frame slices is used in the mark_index_slices impl. If slices are not grouped and ordered the same
    // way, one will need to modify the mark_index_slices method to use two passes instead of one
    auto col = col_ranges_.front().first;
    for (const auto& col_range : col_ranges_) {
        auto fields_next = fields_pos;
        auto distance = std::min(size_t(std::distance(fields_pos, std::end(frame.desc().fields()))), col_range.diff());
        std::advance(fields_next, distance);

        // systematically writing the index in the column group
        // to avoid needlessly reading the first group just for the index
        auto current_fields = std::make_shared<FieldCollection>();
        add_index_fields(frame, *current_fields);

        for (auto field = fields_pos; field != fields_next; ++field) {
            current_fields->add({field->type(), field->name()});
        }

        auto desc = std::make_shared<StreamDescriptor>(id, index, current_fields);
        for (const auto& row_range : row_ranges_) {
            slices.push_back(FrameSlice(desc, ColRange{col, col + distance}, row_range));
        }
        col += col_range.diff();
        fields_pos = fields_next;
    }
    util::check(
            slices.size() == row_ranges_.size() * col_ranges_.size(),
            "SpecificSlicer produced wrong number of slices {} != {}",
            slices.size(),
            row_ranges_.size() * col_ranges_.size()
    );
    return slices;
}

std::vector<FrameSlice> HashedSlicer::operator()(const arcticdb::pipelines::InputFrame& frame) const {
    std::vector<uint32_t> buckets;
    const auto [index_count, field_count] = get_index_and_field_count(frame);

    for (auto i = index_count; i < field_count; ++i)
        buckets.push_back(bucketize(frame.desc().field(i).name(), num_buckets_));

    std::vector<size_t> indices(buckets.size());
    std::iota(std::begin(indices), std::end(indices), index_count);
    std::sort(std::begin(indices), std::end(indices), [&buckets, index_count = index_count](size_t left, size_t right) {
        return buckets[left - index_count] < buckets[right - index_count];
    });

    const auto [first_row, last_row] = get_first_and_last_row(frame);

    std::vector<FrameSlice> slices;
    auto start_pos = std::cbegin(indices);
    auto col = index_count;

    do {
        const auto current_bucket = buckets[*start_pos - index_count];
        const auto end_pos = std::find_if(
                start_pos,
                std::cend(indices),
                [&buckets, current_bucket, index_count = index_count](size_t idx) {
                    return buckets[idx - index_count] != current_bucket;
                }
        );
        const auto distance = std::distance(start_pos, end_pos);

        auto current_fields = std::make_shared<FieldCollection>();
        add_index_fields(frame, *current_fields);

        for (auto field = start_pos; field < end_pos; ++field) {
            const auto& f = frame.desc().field(*field);
            current_fields->add({f.type(), f.name()});
        }

        auto desc =
                std::make_shared<StreamDescriptor>(frame.desc().id(), frame.desc().index(), std::move(current_fields));

        for (std::size_t r = first_row, end = last_row; r < end; r += row_per_slice_) {
            auto rdist = std::min(last_row - r, row_per_slice_);
            slices.emplace_back(FrameSlice(
                    desc,
                    ColRange{col, col + distance},
                    RowRange{r, r + rdist},
                    current_bucket,
                    num_buckets_,
                    std::vector<size_t>(start_pos, end_pos)
            ));
        }

        start_pos = end_pos;
        col += distance;
    } while (start_pos != std::cend(indices));

    return slices;
}
} // namespace arcticdb::pipelines
