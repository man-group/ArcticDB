/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/util/constants.hpp>

#include <cstddef>
#include <utility>

namespace arcticdb::pipelines {

struct AxisRange : std::pair<size_t, size_t> {
    using std::pair<size_t, size_t>::pair;

    [[nodiscard]] size_t diff() const { return first > second ? 0 : second - first; }

    [[nodiscard]] bool contains(size_t v) const { return first <= v && v < second; }

    [[nodiscard]] size_t start() const { return first; }

    [[nodiscard]] size_t end() const { return second; }

    [[nodiscard]] bool empty() const { return first >= second; }

    struct Hasher {
        template<class T>
        requires std::is_base_of_v<AxisRange, T>
        std::size_t operator()(const T& r) const {
            // try to make better use of msb lsb given how F14 is implemented
#ifdef _WIN32
            return r.first ^ _byteswap_uint64(r.second);
#else
            return r.first ^ __builtin_bswap64(r.second);
#endif
        }
    };
};

struct ColRange : AxisRange {
    using AxisRange::AxisRange;
};

struct RowRange : AxisRange {
    using AxisRange::AxisRange;
};

// Collection of these objects is the input to the uncompressed reader (Store::make_uncompressed_reader)
struct RangesAndKey {
    explicit RangesAndKey(RowRange row_range, ColRange col_range, entity::AtomKey key, bool is_incomplete = false) :
        row_range_(std::move(row_range)),
        col_range_(std::move(col_range)),
        key_(std::move(key)),
        is_incomplete_(is_incomplete) {}
    RangesAndKey() = delete;
    ARCTICDB_MOVE_COPY_DEFAULT(RangesAndKey)

    const RowRange& row_range() const { return row_range_; }

    const ColRange& col_range() const { return col_range_; }

    timestamp start_time() const { return key_.start_time(); }

    timestamp end_time() const {
        // end_index from the key is 1 nanosecond larger than the index value of the last row in the row-slice
        return key_.end_time() - 1;
    }

    bool is_incomplete() const { return is_incomplete_; }

    friend bool operator==(const RangesAndKey& left, const RangesAndKey& right) {
        return left.row_range_ == right.row_range_ && left.col_range_ == right.col_range_ && left.key_ == right.key_;
    }

    bool operator!=(const RangesAndKey& right) const { return !(*this == right); }

    RowRange row_range_;
    ColRange col_range_;
    entity::AtomKey key_;
    bool is_incomplete_{false};
};

} // namespace arcticdb::pipelines

namespace fmt {

template<class T>
struct formatter<T, std::enable_if_t<std::is_base_of_v<arcticdb::pipelines::AxisRange, T>, char>> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(const T& rg, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "Range[{:d}, {:d}]", rg.first, rg.second);
    }
};

template<>
struct formatter<arcticdb::pipelines::RangesAndKey> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(arcticdb::pipelines::RangesAndKey sk, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{},{},{},{}", sk.row_range(), sk.col_range(), sk.key_, sk.is_incomplete());
    }
};

} // namespace fmt

namespace std {
template<>
struct hash<arcticdb::pipelines::RowRange> {
    arcticdb::HashedValue operator()(const arcticdb::pipelines::RowRange& row_range) const noexcept {
        return std::hash<std::pair<size_t, size_t>>{}(*reinterpret_cast<const std::pair<size_t, size_t>*>(&row_range));
    }
};

template<>
struct hash<arcticdb::pipelines::ColRange> {
    arcticdb::HashedValue operator()(const arcticdb::pipelines::ColRange& col_range) const noexcept {
        return std::hash<std::pair<size_t, size_t>>{}(*reinterpret_cast<const std::pair<size_t, size_t>*>(&col_range));
    }
};
} // namespace std
