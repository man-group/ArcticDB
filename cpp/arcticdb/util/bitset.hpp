/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/magic_num.hpp>

#include <algorithm>
#include <bit>
#include <concepts>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include <bitmagic/bm.h>
#include <bitmagic/bmalgo.h>

namespace arcticdb {

namespace util {

using BitSet = bm::bvector<>;
using BitMagic = bm::bvector<>;
using BitMagicStart = SmallMagicNum<'M', 's'>;
using BitMagicEnd = SmallMagicNum<'M', 'e'>;
using BitSetSizeType = bm::bvector<>::size_type;
using BitIndex = bm::bvector<>::rs_index_type;

namespace detail {

template<typename F>
concept bitset_visitor_functor = std::invocable<F, size_t> && (std::is_void_v<std::invoke_result_t<F, size_t>> ||
                                                               std::signed_integral<std::invoke_result_t<F, size_t>>);
} // namespace detail

/// Adapts a functor taking the position of a set bit to the BitMagic visitor interface. If the functor returns a signed
/// integer, a negative value stops the iteration.
template<detail::bitset_visitor_functor functor>
struct BitSetVisitor {
    using functor_return_type = std::invoke_result_t<functor, size_t>;
    functor& f;
    int add_bits(BitSet::size_type off, const unsigned char* bits, unsigned n) {
        for (unsigned i = 0; i < n; ++i) {
            if constexpr (std::same_as<functor_return_type, void>) {
                f(off + bits[i]);
            } else {
                const auto res = f(off + bits[i]);
                if (res < 0) {
                    return res;
                }
            }
        }
        return 0;
    }
    int add_range(BitSet::size_type off, BitSet::size_type n) {
        for (BitSet::size_type i = 0; i < n; ++i) {
            if constexpr (std::same_as<functor_return_type, void>) {
                f(off + i);
            } else {
                const auto res = f(off + i);
                if (res < 0) {
                    return res;
                }
            }
        }
        return 0;
    }
};

/// @brief Get the combined size of the magic words used as delimiters for the sparse bitmaps
/// When sparse bitmaps are encoded we use two different magic words to mark the start and the end of the bitmap
[[nodiscard]] inline constexpr size_t combined_bit_magic_delimiters_size() {
    return sizeof(BitMagicStart) + sizeof(BitMagicEnd);
}
} // namespace util

constexpr bm::bvector<>::size_type bv_size(uint64_t val) { return static_cast<bm::bvector<>::size_type>(val); }

// The number of bytes needed to hold num_bits in a packed bitset
constexpr size_t bitset_packed_size_bytes(size_t num_bits) { return (num_bits + 7) / 8; }

// Writes bv's bits as Arrow-style packed bits (LSB first), a BitMagic block at a time
void bitset_to_packed_bits(const bm::bvector<>& bv, uint8_t* dest_ptr);

void packed_bits_to_buffer(const uint8_t* packed_bits, size_t num_bits, size_t offset, uint8_t* dest_ptr);

void bools_to_packed_bits(const bool* src, size_t num_bools, uint8_t* dest);

bool get_bit_at(const uint8_t* packed_bits, size_t bit_pos);

void set_bit_at(uint8_t* packed_bits, size_t bit_pos, bool value);

void copy_packed_bits(const uint8_t* src, size_t src_bit_offset, size_t num_bits, uint8_t* dest);

namespace util::detail {
// Calls visitor.add_range(first, n) for each run of set bits of a GAP (run-length encoded) block starting at
// block_first. The last run always ends at bit gap_max_bits - 1, so the runs cover the whole block
template<typename Visitor>
void for_each_set_run_in_gap_block(const bm::gap_word_t* gap_block, size_t block_first, Visitor& visitor) {
    // gap_block[0] bit 0 is the value of the first run, gap_block[1..] the inclusive ends of alternating runs
    bool run_is_set = (gap_block[0] & 1) != 0;
    size_t run_first = 0;
    const unsigned gap_length = bm::gap_length(gap_block);
    for (unsigned run_end_index = 1; run_end_index < gap_length; ++run_end_index) {
        const size_t run_last = gap_block[run_end_index];
        if (run_is_set)
            visitor.add_range(block_first + run_first, run_last - run_first + 1);
        run_is_set = !run_is_set;
        run_first = run_last + 1;
    }
}

template<typename Visitor>
void for_each_set_word_in_bit_block(const bm::word_t* block, size_t block_first, size_t words, Visitor& visitor) {
    static_assert(std::endian::native == std::endian::little);
    // Consecutive all-ones words are reported as one range
    size_t full_run_first = 0;
    size_t full_run_words = 0;
    for (size_t w = 0; w < words; ++w) {
        uint64_t word;
        std::memcpy(&word, block + 2 * w, sizeof(word));
        if (word == ~uint64_t(0)) {
            if (full_run_words == 0)
                full_run_first = w;
            ++full_run_words;
            continue;
        }
        if (full_run_words != 0) {
            visitor.add_range(block_first + 64 * full_run_first, 64 * full_run_words);
            full_run_words = 0;
        }
        if (word != 0)
            visitor.add_word(block_first + 64 * w, word);
    }
    if (full_run_words != 0)
        visitor.add_range(block_first + 64 * full_run_first, 64 * full_run_words);
}

/// Calls f(block_first, block) for each allocated block of bv that starts before end, in order, and stops early,
/// returning true, once f returns true. Empty blocks and empty top-level slots are skipped.
/// This and the walks built on it read BitMagic's block layout directly, as its public API has no block or word
/// visitor; the rapidcheck properties in rapidcheck_bitset.cpp compare them with bm::enumerator.
template<typename F>
bool for_each_allocated_block(const bm::bvector<>& bv, size_t end, const F& f) {
    const size_t num_blocks = (end + bm::gap_max_bits - 1) / bm::gap_max_bits;
    const auto& blocks = bv.get_blocks_manager();
    for (size_t block_index = 0; block_index < num_blocks; ++block_index) {
        unsigned top_index, sub_index;
        bm::get_block_coord(bm::bvector<>::block_idx_type(block_index), top_index, sub_index);
        if (sub_index == 0 && !blocks.get_topblock(top_index)) {
            block_index += bm::set_sub_array_size - 1;
            continue;
        }
        const bm::word_t* block = blocks.get_block(top_index, sub_index);
        if (block && f(block_index * bm::gap_max_bits, block))
            return true;
    }
    return false;
}
} // namespace util::detail

/// Walks the set bits of bv in increasing order, a BitMagic block at a time. No bit at or after end may be set: only
/// blocks before end are visited and bit blocks are scanned up to the 64-bit word holding end - 1, but full blocks and
/// GAP runs are reported whole. Runs of set bits (full blocks, GAP runs and all-ones 64-bit words) go to
/// visitor.add_range(first, n). Every other non-zero 64-bit word of a bit block goes to visitor.add_word(first, word),
/// where bit k of word is position first + k.
template<typename Visitor>
void for_each_set_word(const bm::bvector<>& bv, size_t end, Visitor& visitor) {
    constexpr size_t words_per_block = bm::gap_max_bits / 64;
    util::detail::for_each_allocated_block(bv, end, [&](size_t block_first, const bm::word_t* block) {
        if (IS_FULL_BLOCK(block))
            visitor.add_range(block_first, bm::gap_max_bits);
        else if (BM_IS_GAP(block))
            util::detail::for_each_set_run_in_gap_block(BMGAP_PTR(block), block_first, visitor);
        else
            util::detail::for_each_set_word_in_bit_block(
                    block, block_first, std::min(words_per_block, (end - block_first + 63) / 64), visitor
            );
        return false;
    });
}

/// Whether any block of bv before end is a bit block, rather than empty, full or GAP
inline bool has_bit_block(const bm::bvector<>& bv, size_t end) {
    return util::detail::for_each_allocated_block(bv, end, [](size_t, const bm::word_t* block) {
        return !IS_FULL_BLOCK(block) && !BM_IS_GAP(block);
    });
}

template<util::detail::bitset_visitor_functor functor>
void iterate_over_set_positions(const bm::bvector<>& bv, size_t from, size_t to, functor&& f) {
    util::check(to >= from, "Invalid bit set iteration range: from {} to {}", from, to);
    if (from == to) {
        return;
    }
    util::BitSetVisitor visitor{f};
    // the range that bitmagic requires is inclusive
    bm::for_each_bit_range(bv, from, to - 1, visitor);
}

template<util::detail::bitset_visitor_functor functor>
void iterate_over_set_positions(const bm::bvector<>& bv, functor&& f) {
    util::BitSetVisitor visitor{f};
    bm::for_each_bit(bv, visitor);
}

} // namespace arcticdb
