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
#include <arcticdb/util/timeouts.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/stream/schema.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/util/regex_filter.hpp>
#include <arcticdb/storage/storage_options.hpp>
#include <arcticdb/util/constructors.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/pipeline/index_fields.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/offset_string.hpp>
#include <arcticdb/column_store/memory_segment.hpp>

#include <folly/gen/Base.h>
#include <folly/Function.h>
#include <folly/Range.h>
#include <folly/futures/Future.h>
#include <boost/circular_buffer.hpp>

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

// Reads one column of a segment of keys in row order, starting at a given row.
template<DataType data_type>
class KeyColumnReader {
    using TDT = ScalarTagType<DataTypeTag<data_type>>;
    using RawType = typename TDT::DataTypeTag::raw_type;

  public:
    KeyColumnReader(const SegmentInMemory& seg, size_t column, size_t row) :
        data_(checked_column(seg, column).data()),
        it_(iterator_at(row)) {}

    ARCTICDB_NO_MOVE_OR_COPY(KeyColumnReader)

    RawType next() {
        const auto value = *it_;
        ++it_;
        return value;
    }

  private:
    using Iterator = decltype(std::declval<const ColumnData&>().template cbegin<TDT>());

    // Any type of the right width will do: start_index holds either a timestamp or a string pool offset.
    static const Column& checked_column(const SegmentInMemory& seg, size_t index) {
        const auto& column = seg.column(index);
        util::check(
                column.type().dimension() == Dimension::Dim0 &&
                        get_type_size(column.type().data_type()) == sizeof(RawType) &&
                        size_t(column.row_count()) == seg.row_count(),
                "Unexpected column {} of type {} with {} values in a segment of {} keys",
                index,
                column.type(),
                column.row_count(),
                seg.row_count()
        );
        return column;
    }

    Iterator iterator_at(size_t row) const {
        if (row == 0)
            return data_.template cbegin<TDT>();
        util::check(row < data_.buffer().bytes() / sizeof(RawType), "Row {} out of bounds in a segment of keys", row);
        const auto position = data_.buffer().block_and_offset(row * sizeof(RawType));
        return Iterator(&data_, position.block_index_, position.offset_ / sizeof(RawType));
    }

    ColumnData data_;
    Iterator it_;
};

/**
 * Reads the rows of a segment of keys in order, starting at a given row. Each column is read with an iterator, so a
 * row costs one increment per column. Consecutive rows with the same string stream id share one string pool lookup.
 */
class KeyRowReader {
  public:
    explicit KeyRowReader(const SegmentInMemory& seg, size_t row = 0) :
        KeyRowReader(
                seg, row,
                has_legacy_layout(seg) ? positions<pipelines::index::LegacyFields>()
                                       : positions<pipelines::index::Fields>()
        ) {}

    ARCTICDB_NO_MOVE_OR_COPY(KeyRowReader)

    // Reads the current row and advances to the next one.
    entity::AtomKey next() {
        const auto index_type = IndexDescriptor::Type(index_type_.next());
        auto stream_id = next_stream_id();
        auto start_index = index_value(index_type, start_index_.next());
        auto end_index = index_value(index_type, end_index_.next());
        return {std::move(stream_id),
                version_id_.next(),
                creation_ts_.next(),
                content_hash_.next(),
                std::move(start_index),
                std::move(end_index),
                key_type_compat(key_type_.next())};
    }

  private:
    struct Positions {
        size_t start_index, end_index, version_id, stream_id, creation_ts, content_hash, index_type, key_type;
    };

    template<typename FieldType>
    static constexpr Positions positions() {
        return {size_t(FieldType::start_index),
                size_t(FieldType::end_index),
                size_t(FieldType::version_id),
                size_t(FieldType::stream_id),
                size_t(FieldType::creation_ts),
                size_t(FieldType::content_hash),
                size_t(FieldType::index_type),
                size_t(FieldType::key_type)};
    }

    // TODO remove backwards compat after a decent interval
    // The layouts differ in the column at position 4: Fields::creation_ts is 8 bytes, LegacyFields::index_type is 1.
    static bool has_legacy_layout(const SegmentInMemory& seg) {
        constexpr auto pos = static_cast<uint32_t>(pipelines::index::Fields::creation_ts);
        static_assert(pos == static_cast<uint32_t>(pipelines::index::LegacyFields::index_type));
        return ARCTICDB_UNLIKELY(get_type_size(seg.column(pos).type().data_type()) != 8);
    }

    KeyRowReader(const SegmentInMemory& seg, size_t row, const Positions& pos) :
        string_pool_(seg.const_string_pool()),
        string_ids_(is_sequence_type(seg.descriptor()[pos.stream_id].type().data_type())),
        start_index_(seg, pos.start_index, row),
        end_index_(seg, pos.end_index, row),
        stream_id_(seg, pos.stream_id, row),
        creation_ts_(seg, pos.creation_ts, row),
        version_id_(seg, pos.version_id, row),
        content_hash_(seg, pos.content_hash, row),
        index_type_(seg, pos.index_type, row),
        key_type_(seg, pos.key_type, row) {}

    std::string_view string_at(position_t offset) const {
        util::check(is_a_string(offset), "Expected a string in a segment of keys, found offset {}", offset);
        return string_pool_.get_const_view(offset);
    }

    StreamId next_stream_id() {
        const auto value = stream_id_.next();
        if (!string_ids_)
            return value;
        if (value != last_stream_id_offset_) {
            last_stream_id_ = std::string(string_at(value));
            last_stream_id_offset_ = value;
        }
        return last_stream_id_;
    }

    IndexValue index_value(IndexDescriptor::Type type, int64_t value) const {
        switch (type) {
        case IndexDescriptor::Type::TIMESTAMP:
        case IndexDescriptor::Type::ROWCOUNT:
            return value;
        case IndexDescriptor::Type::STRING:
            return std::string(string_at(value));
        default:
            util::raise_rte("Unknown index type {} in a segment of keys", uint32_t(type));
        }
    }

    const StringPool& string_pool_;
    const bool string_ids_;
    KeyColumnReader<DataType::INT64> start_index_;
    KeyColumnReader<DataType::INT64> end_index_;
    KeyColumnReader<DataType::INT64> stream_id_;
    KeyColumnReader<DataType::INT64> creation_ts_;
    KeyColumnReader<DataType::UINT64> version_id_;
    KeyColumnReader<DataType::UINT64> content_hash_;
    KeyColumnReader<DataType::UINT8> index_type_;
    KeyColumnReader<DataType::UINT8> key_type_;
    std::optional<position_t> last_stream_id_offset_;
    StreamId last_stream_id_;
};

// For a single row. To read many rows, use for_each_key.
inline entity::AtomKey read_key_row(const SegmentInMemory& seg, ssize_t i) {
    return KeyRowReader(seg, static_cast<size_t>(i)).next();
}

// Calls f(AtomKey&&) for each row of a segment of keys, in order.
template<typename F>
void for_each_key(const SegmentInMemory& seg, F f) {
    if (seg.row_count() == 0)
        return;
    KeyRowReader reader(seg);
    for (size_t row = 0; row < seg.row_count(); ++row)
        f(reader.next());
}

using KeyMemSegmentPair = std::pair<VariantKey, SegmentInMemory>;

class IndexRangeFilter {
  public:
    explicit IndexRangeFilter(IndexRange index_range) : index_range_(std::move(index_range)) {}

    bool accept_index(const IndexValue& index) { return index_range_.accept(index); }

    // TODO are we interested in the end field?
    bool key_within_index_range(const entity::AtomKey& key) { return accept_index(key.start_index()); }

  private:
    IndexRange index_range_;
};

template<class KeyIt>
class KeyRangeIterator : public IndexRangeFilter {
  public:
    KeyRangeIterator(const IndexRange& index_range, std::ranges::subrange<KeyIt> rg) :
        IndexRangeFilter(index_range),
        key_rg_(rg),
        current_(rg.begin()) {}

    std::optional<typename KeyIt::value_type> next(folly::Duration) {
        while (true) {
            if (current_ == key_rg_.end())
                return std::nullopt;
            auto res = *current_;
            ++current_;
            if (key_within_index_range(res))
                return res; // TODO keep track of first / last case
        }
    }

  private:
    std::ranges::subrange<KeyIt> key_rg_;
    KeyIt current_;
};

inline auto generate_segments_from_keys(
        arcticdb::stream::StreamSource& read_store, std::size_t prefetch_window, const storage::ReadKeyOpts& opts
) {
    using namespace folly::gen;
    return map([&read_store](auto&& key) {
               ARCTICDB_DEBUG(log::inmem(), "Getting segment for key {}: {}", key.type(), key.view());
               return read_store.read_sync(std::forward<decltype(key)>(key));
           }) |
           window(prefetch_window) | move | map([opts](auto&& key_seg) {
               try {
                   return std::make_optional(std::forward<decltype(key_seg)>(key_seg));
               } catch (storage::KeyNotFoundException& e) {
                   if (opts.ignores_missing_key_) {
                       return std::optional<std::pair<entity::VariantKey, SegmentInMemory>>();
                   }
                   throw storage::KeyNotFoundException(std::move(e.keys()));
               }
           }) |
           filter() // By default removes falsy
           | map([](auto&& opt) { return std::forward<decltype(opt)>(opt).value(); });
}

inline auto generate_keys_from_segments(
        arcticdb::stream::StreamSource& read_store, entity::KeyType expected_key_type,
        std::optional<entity::KeyType> expected_index_type = std::nullopt
) {
    return folly::gen::map([expected_key_type, expected_index_type, &read_store](auto&& key_seg) {
               return folly::gen::detail::GeneratorBuilder<entity::AtomKey>() + [&](auto&& yield) {
                   std::stack<std::pair<entity::VariantKey, SegmentInMemory>> key_segs;
                   key_segs.push(std::forward<decltype(key_seg)>(key_seg));
                   while (!key_segs.empty()) {
                       auto [key, seg] = std::move(key_segs.top());
                       key_segs.pop();
                       for_each_key(seg, [&](entity::AtomKey&& read_key) {
                           if (read_key.type() != expected_key_type) {
                               util::check_arg(
                                       expected_index_type && read_key.type() == *expected_index_type,
                                       "Found unsupported key type in index segment. Expected {} or (index) {}, actual "
                                       "{}",
                                       expected_key_type,
                                       expected_index_type.value_or(KeyType::UNDEFINED),
                                       read_key
                               );
                               key_segs.push(read_store.read_sync(read_key));
                           }
                           yield(read_key);
                       });
                   }
               };
           }) |
           folly::gen::concat;
}

template<typename SegmentIteratorType>
std::optional<KeyMemSegmentPair> next_non_empty_segment(
        SegmentIteratorType& iterator_segments, folly::Duration timeout
) {
    std::optional<KeyMemSegmentPair> ks_pair;
    while (!ks_pair) {
        ks_pair = std::move(iterator_segments.next(timeout));
        if (!ks_pair)
            return std::nullopt;
        if (ks_pair->second.row_count() == 0)
            ks_pair.reset();
    }
    return ks_pair;
}

template<class KeyIt, int prefetch_capacity>
class SegmentIterator : public IndexRangeFilter {
  public:
    SegmentIterator(const IndexRange& index_range, KeyIt&& key_it, std::shared_ptr<StreamSource> read_store) :
        IndexRangeFilter(index_range),
        key_it_(std::move(key_it)),
        read_store_(std::move(read_store)) {
        init_prefetch();
    }

    SegmentIterator(const TimestampRange& ts_rg, KeyIt&& key_it, const std::shared_ptr<StreamSource>& read_store) :
        SegmentIterator(ts_rg.first, ts_rg.second, std::move(key_it), read_store) {}

    ARCTICDB_MOVE_ONLY_DEFAULT(SegmentIterator)

    std::optional<KeyMemSegmentPair> next(folly::Duration timeout) {
        while (true) {
            if (prefetch_buffer_.empty())
                return std::nullopt;

            auto res = std::move(prefetch_buffer_.front()).get(timeout);
            prefetch_buffer_.pop_front();
            enqueue_next_key_read_request(timeout);

            if (key_within_index_range(to_atom(res.first)))
                return std::make_optional(std::move(res));
        }
    }

  private:
    void init_prefetch() {
        for (int p = prefetch_capacity; p != 0 && enqueue_next_key_read_request(); --p) {
            // Do nothing
        }
    }

    bool enqueue_next_key_read_request(folly::Duration timeout = util::timeout::get_default()) {
        if (auto opt_key = key_it_.next(timeout); opt_key) {
            prefetch_buffer_.push_back(std::move(read_store_->read(opt_key.value())));
            return true;
        } else {
            return false;
        }
    }

    KeyIt key_it_;
    std::shared_ptr<StreamSource> read_store_;
    using CircularBuffer = boost::circular_buffer<folly::Future<KeyMemSegmentPair>>;
    CircularBuffer prefetch_buffer_ = CircularBuffer{prefetch_capacity};
};

template<class SegmentIt>
class KeysFromSegIterator : public IndexRangeFilter {
  public:
    KeysFromSegIterator(const IndexRange& index_range, SegmentIt&& seg_it) :
        IndexRangeFilter(index_range),
        seg_it_(std::move(seg_it)) {}

    KeysFromSegIterator(const IndexRange& index_range, SegmentIt&& seg_it, std::optional<KeyMemSegmentPair>& key_seg) :
        IndexRangeFilter(index_range),
        seg_it_(std::move(seg_it)),
        key_seg_(std::move(key_seg)) {}

    ARCTICDB_MOVE_ONLY_DEFAULT(KeysFromSegIterator)

    std::optional<entity::AtomKey> next(folly::Duration timeout) {
        while (true) {
            if (!key_seg_ && !(row_id = 0, key_seg_ = next_non_empty_segment(seg_it_, timeout)))
                return std::nullopt;

            auto val = read_key_row(key_seg_->second, row_id);
            ++row_id;
            if (row_id == key_seg_.value().second.row_count()) {
                key_seg_ = std::nullopt;
            }
            if (key_within_index_range(val))
                return std::optional<entity::AtomKey>{val};
        }
    }

  private:
    SegmentIt seg_it_;
    std::optional<KeyMemSegmentPair> key_seg_;
    std::size_t row_id = 0;
};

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
