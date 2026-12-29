/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/stream/stream_source.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/stream/schema.hpp>
#include <arcticdb/storage/key_segment_pair.hpp>
#include <arcticdb/util/regex_filter.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/pipeline/index_fields.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/pipeline/required_field_info.hpp>
#include <arcticdb/util/lossless_cast.hpp>

#include <optional>

namespace arcticdb::stream {

template<class IndexType>
StreamDescriptor idx_stream_desc(StreamId stream_id, IndexType index) {
    using DataTypeTag = typename IndexType::TypeDescTag::DataTypeTag;
    // All index segments are row-count indexed in the sense that the keys are
    // already ordered - they don't need an additional index
    return StreamDescriptor{index_descriptor(
            stream_id,
            index,
            {scalar_field(DataTypeTag::data_type, "start_index"),
             scalar_field(DataTypeTag::data_type, "end_index"),
             scalar_field(DataType::UINT64, "version_id"),
             scalar_field(stream_id_data_type(stream_id), "stream_id"),
             scalar_field(DataType::UINT64, "creation_ts"),
             scalar_field(DataType::UINT64, "content_hash"),
             scalar_field(DataType::UINT8, "index_type"),
             scalar_field(DataType::UINT8, "key_type")}
    )};
}

// This is an augmented index that allows for column slicing which is used for fixed
// schema in the pipeline code
template<class IndexType>
struct IndexSliceDescriptor : StreamDescriptor {
    using DataTypeTag = typename IndexType::TypeDescTag::DataTypeTag;

    explicit IndexSliceDescriptor(const StreamId& stream_id, bool has_column_groups) :
        StreamDescriptor(stream_descriptor(
                stream_id, IndexType(),
                {

                        scalar_field(DataTypeTag::data_type, "start_index"),
                        scalar_field(DataTypeTag::data_type, "end_index"),

                        scalar_field(DataType::UINT64, "version_id"),
                        scalar_field(stream_id_data_type(stream_id), "stream_id"),
                        scalar_field(DataType::UINT64, "creation_ts"),
                        scalar_field(DataType::UINT64, "content_hash"),
                        scalar_field(DataType::UINT8, "index_type"),
                        scalar_field(DataType::UINT8, "key_type"),

                        scalar_field(DataType::UINT64, "start_col"),
                        scalar_field(DataType::UINT64, "end_col"),
                        scalar_field(DataType::UINT64, "start_row"),
                        scalar_field(DataType::UINT64, "end_row")
                }
        )) {
        if (has_column_groups) {
            add_field(scalar_field(DataType::UINT64, "hash_bucket"));
            add_field(scalar_field(DataType::UINT64, "num_buckets"));
        }
    }

    static stream::FixedSchema schema(const StreamId& stream_id, bool has_column_groups) {
        IndexSliceDescriptor<IndexType> desc(stream_id, has_column_groups);
        return stream::FixedSchema{desc, IndexType::default_index()};
    }

    static stream::FixedSchema schema(const StreamDescriptor& descriptor) {
        return stream::FixedSchema{descriptor, IndexType::default_index()};
    }
};

// The compile-time definition of the row and column slices above
using SliceTypeDescriptorTag = TypeDescriptorTag<DataTypeTag<DataType::UINT64>, DimensionTag<Dimension ::Dim0>>;

template<class IndexType>
stream::FixedSchema idx_schema(StreamId tsid, const IndexType& index) {
    return stream::FixedSchema{idx_stream_desc(tsid, index), index};
}

inline entity::KeyType key_type_compat(uint8_t kt) {
    auto ret = static_cast<KeyType>(kt);
    // TODO would be nice to retire this at some point
    if (kt > static_cast<uint8_t>(entity::KeyType::UNDEFINED)) {
        constexpr char legacy_key_types[] = {'g', 'G', 'd', 'i', 'V', 'v', 'M', 's', 'l'};
        for (size_t i = 0; i < sizeof(legacy_key_types); ++i) {
            if (static_cast<char>(kt == legacy_key_types[i])) {
                ret = static_cast<entity::KeyType>(i);
                break;
            }
        }
    }

    return ret;
}

template<typename FieldType>
inline KeyType key_type_from_segment(const SegmentInMemory& seg, ssize_t row) {
    auto key_type_val = seg.scalar_at<uint8_t>(row, util::lossless_cast<size_t>(FieldType::key_type)).value();
    return key_type_compat(key_type_val);
}

template<typename FieldType>
inline StreamId stream_id_from_segment(const SegmentInMemory& seg, ssize_t row) {
    if (const auto& fd = seg.descriptor()[util::lossless_cast<size_t>(FieldType::stream_id)];
        is_sequence_type(fd.type().data_type()))
        return std::string(seg.string_at(row, util::lossless_cast<size_t>(FieldType::stream_id)).value());
    else
        return seg.scalar_at<timestamp>(row, util::lossless_cast<size_t>(FieldType::stream_id)).value();
}

template<typename FieldType>
inline VersionId version_id_from_segment(const SegmentInMemory& seg, ssize_t row) {
    return seg.scalar_at<VersionId>(row, util::lossless_cast<size_t>(FieldType::version_id)).value();
}

template<typename FieldType>
auto read_key_row_into_builder(const SegmentInMemory& seg, ssize_t i) {
    return atom_key_builder()
            .gen_id(seg.scalar_at<VersionId>(i, util::lossless_cast<size_t>(FieldType::version_id)).value())
            .creation_ts(seg.scalar_at<timestamp>(i, util::lossless_cast<size_t>(FieldType::creation_ts)).value())
            .content_hash(seg.scalar_at<uint64_t>(i, util::lossless_cast<size_t>(FieldType::content_hash)).value())
            .start_index(pipelines::index::index_start_from_segment<SegmentInMemory, FieldType>(seg, i))
            .end_index(pipelines::index::index_end_from_segment<SegmentInMemory, FieldType>(seg, i));
}

template<typename FieldType>
inline entity::AtomKey read_key_row_impl(const SegmentInMemory& seg, ssize_t i) {
    auto key_type = key_type_from_segment<FieldType>(seg, i);
    auto stream_id = stream_id_from_segment<FieldType>(seg, i);
    auto k = read_key_row_into_builder<FieldType>(seg, i).build(std::move(stream_id), key_type);

    return k;
}

inline entity::AtomKey read_key_row(const SegmentInMemory& seg, ssize_t i) {
    // TODO remove backwards compat after a decent interval
    // We differentiate between new and legacy fields based on the column with position 4:
    // 4 = Fields::creation_ts = LegacyFields::index_type
    // where creation_ts is 8 bytes but index_type is a single byte
    constexpr auto pos = static_cast<uint32_t>(pipelines::index::Fields::creation_ts);
    static_assert(pos == static_cast<uint32_t>(pipelines::index::LegacyFields::index_type));
    if (ARCTICDB_LIKELY(get_type_size(seg.column(pos).type().data_type()) == 8)) {
        auto k = read_key_row_impl<pipelines::index::Fields>(seg, i);
        ARCTICDB_DEBUG(log::storage(), "Read key from row '{}: {}'", k.type(), k.view());
        return k;
    } else {
        auto k = read_key_row_impl<pipelines::index::LegacyFields>(seg, i);
        ARCTICDB_DEBUG(log::storage(), "Read legacy key from row '{}: {}'", k.type(), k.view());
        return k;
    }
}

using KeyMemSegmentPair = std::pair<VariantKey, SegmentInMemory>;

template<typename T>
concept StreamIdSet = std::same_as<std::decay_t<T>, std::set<StreamId>> ||
                      std::same_as<std::decay_t<T>, std::unordered_set<StreamId>>;

template<StreamIdSet R>
R filter_by_regex(const R& results, const std::optional<std::string>& opt_regex) {
    if (!opt_regex) {
        return results;
    }
    R filtered_results;
    util::RegexPatternUTF8 pattern(*opt_regex);
    util::RegexUTF8 regex{pattern};

    // Using std::copy_if because it builds the new std::set in O(n).
    std::copy_if(
            results.begin(),
            results.end(),
            std::inserter(filtered_results, filtered_results.end()),
            [&regex](const StreamId& s_id) {
                auto string_id = std::holds_alternative<StringId>(s_id) ? std::get<StringId>(s_id) : std::string();
                return regex.match(string_id);
            }
    );

    return filtered_results;
}

inline std::vector<std::string> get_index_columns_from_descriptor(const FrameSchema& schema) {
    const auto index_till = pipelines::index::required_fields_info(schema).num_physical_indices;

    auto index_columns = util::reserve_vector<std::string>(index_till);
    for (size_t field_idx = 0; field_idx < index_till; ++field_idx)
        index_columns.emplace_back(std::string{schema.stream_descriptor().fields(field_idx).name()});

    return index_columns;
}

template<typename ClockType>
storage::KeySegmentPair make_target_key(
        KeyType key_type, const StreamId& stream_id, VersionId version_id, const VariantKey& source_key,
        Segment&& segment
) {
    if (is_ref_key_class(key_type)) {
        return {RefKey{stream_id, key_type}, std::move(segment)};
    } else {
        util::check(
                !is_ref_key_class(variant_key_type(source_key)), "Cannot convert ref key {} to {}", source_key, key_type
        );
        auto& atom_source_key = to_atom(source_key);
        auto new_key = atom_key_builder()
                               .version_id(version_id)
                               .creation_ts(ClockType::nanos_since_epoch())
                               .start_index(atom_source_key.start_index())
                               .end_index(atom_source_key.end_index())
                               .content_hash(atom_source_key.content_hash())
                               .build(stream_id, key_type);

        return {new_key, std::move(segment)};
    }
}

} // namespace arcticdb::stream
