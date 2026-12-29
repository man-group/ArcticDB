/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/column_store/row_ref.hpp>
#include <arcticdb/entity/index_range.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/stream/stream_utils.hpp>
#include <arcticdb/stream/stream_source.hpp>
#include <arcticdb/util/timeouts.hpp>

#include <boost/circular_buffer.hpp>
#include <folly/gen/Base.h>

namespace arcticdb::stream {

struct StreamSource;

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
                       for (ssize_t i = 0; i < ssize_t(seg.row_count()); ++i) {
                           auto read_key = read_key_row(seg, i);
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
                       }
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

template<class SegmentIt, class RowType>
class RowsFromSegIterator : public IndexRangeFilter {
  public:
    RowsFromSegIterator(const IndexRange& index_range, SegmentIt&& seg_it) :
        IndexRangeFilter(index_range),
        seg_it_(std::move(seg_it)),
        seg_(std::nullopt),
        row_id(0) {}

    RowsFromSegIterator& operator=(RowsFromSegIterator&& that) = default;
    RowsFromSegIterator(RowsFromSegIterator&& that) = default;
    RowsFromSegIterator& operator=(const RowsFromSegIterator& that) = delete;
    RowsFromSegIterator(const RowsFromSegIterator& that) = delete;

    std::optional<RowType> next(folly::Duration timeout = util::timeout::get_default()) {
        prev_seg_ = std::nullopt;
        while (true) {
            while (!seg_) {
                auto key_seg = seg_it_.next(timeout);
                if (!key_seg)
                    return std::nullopt;

                row_id = 0;

                if (key_seg.value().second.row_count() == 0) {
                    seg_ = std::nullopt;
                } else {
                    seg_ = SegmentInMemory(std::move(key_seg.value().second));
                }
            }

            auto index_type = seg_->descriptor().index().type();
            auto res = std::make_optional<RowType>(seg_->template make_row_ref<RowType>(row_id));

            // Not filtering rows where we have a rowcount index - the assumption is that it's essentially an un-indexed
            // blob that we need to segment somehow.
            auto accept = index_type == IndexDescriptorImpl::Type::ROWCOUNT ||
                          accept_index(pipelines::index::index_start_from_row(res.value(), index_type).value());
            if (++row_id == seg_->row_count()) {
                prev_seg_ = seg_;
                seg_ = std::nullopt;
            }

            if (accept)
                return res;
        }
    }

  private:
    SegmentIt seg_it_;
    std::optional<SegmentInMemory> seg_;
    std::optional<SegmentInMemory> prev_seg_;
    std::size_t row_id;
};

template<class KeyType, typename KeySupplierType, typename RowType>
class StreamReader {
    static constexpr size_t IDX_PREFETCH_WINDOW = 256;
    static constexpr size_t DATA_PREFETCH_WINDOW = 32;

  public:
    using KeyRangeIteratorType = KeyRangeIterator<typename decltype(KeySupplierType()())::const_iterator>;
    using IdxSegmentIteratorType = SegmentIterator<KeyRangeIteratorType, IDX_PREFETCH_WINDOW>;
    using KeysFromSegIteratorType = KeysFromSegIterator<IdxSegmentIteratorType>;
    using DataSegmentIteratorType = SegmentIterator<KeysFromSegIteratorType, DATA_PREFETCH_WINDOW>;
    using RowsIteratorType = RowsFromSegIterator<DataSegmentIteratorType, RowType>;

    StreamReader(
            KeySupplierType&& gen, std::shared_ptr<StreamSource> store,
            const storage::ReadKeyOpts& opts = storage::ReadKeyOpts{},
            const IndexRange& index_range = unspecified_range()
    ) :
        key_gen_(std::move(gen)),
        index_range_(index_range),
        store_(store),
        opts_(opts),
        read_timeout_(util::timeout::get_default()) {
        ARCTICDB_DEBUG(log::inmem(), "Creating stream reader");
    }

    IdxSegmentIteratorType iterator_indexes() {
        auto idx_key_container = key_gen_();
        auto idx_key_rg = std::views::all(idx_key_container);
        auto key_it = KeyRangeIteratorType(index_range_, idx_key_rg);
        auto idx_seg_it = IdxSegmentIteratorType(index_range_, std::move(key_it), store_);
        return idx_seg_it;
    }

    DataSegmentIteratorType iterator_segments() {
        auto idx_seg_it = iterator_indexes();
        auto keys_from_seg = KeysFromSegIteratorType{index_range_, std::move(idx_seg_it)};
        auto res = DataSegmentIteratorType(index_range_, std::move(keys_from_seg), store_);
        return res;
    }

    RowsIteratorType iterator_rows() {
        auto data_seg_it = iterator_segments();
        auto res = RowsIteratorType(index_range_, std::move(data_seg_it));
        return res;
    }

    auto generate_rows() {
        return folly::gen::from(key_gen_()) | generate_segments_from_keys(*store_, IDX_PREFETCH_WINDOW, opts_) |
               generate_keys_from_segments(*store_, entity::KeyType::TABLE_DATA, entity::KeyType::TABLE_INDEX) |
               generate_segments_from_keys(*store_, DATA_PREFETCH_WINDOW, opts_) | generate_rows_from_data_segments();
    }

    auto generate_data_keys() {
        return folly::gen::from(key_gen_()) | generate_segments_from_keys(*store_, IDX_PREFETCH_WINDOW, opts_) |
               generate_keys_from_segments(*store_, entity::KeyType::TABLE_DATA, entity::KeyType::TABLE_INDEX);
    }

    auto&& generate_rows_from_data_segments() {
        return folly::gen::map([](std::pair<entity::VariantKey, SegmentInMemory>&& key_seg) {
                   return folly::gen::detail::GeneratorBuilder<RowRef>() + [&](auto&& yield) {
                       auto [key, seg] = std::move(key_seg);
                       for (std::size_t i = 0; i < seg.row_count(); ++i) {
                           yield(RowRef{i, seg});
                       }
                   };
               }) |
               folly::gen::concat;
    }

    template<class Visitor>
    void foreach_row(Visitor&& visitor) {
        auto it = iterator_rows();
        for (auto opt_val = it.next(); opt_val; opt_val = it.next()) {
            visitor(*opt_val);
        }
    }

  private:
    KeySupplierType key_gen_;
    IndexRange index_range_;
    std::shared_ptr<StreamSource> store_;
    storage::ReadKeyOpts opts_;
    folly::Duration read_timeout_;
};

} // namespace arcticdb::stream
