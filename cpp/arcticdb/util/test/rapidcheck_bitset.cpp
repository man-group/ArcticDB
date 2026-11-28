/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include "gtest/gtest.h"
#include <arcticdb/util/test/rapidcheck.hpp>

#include <arcticdb/util/bitset.hpp>
#include <arcticdb/util/sparse_utils.hpp>

#include <folly/container/Enumerate.h>

RC_GTEST_PROP(BitSet, PackedBitsToBuffer, (const std::vector<bool>& input)) {
    using namespace arcticdb;
    RC_PRE(!input.empty());
    auto n = input.size();
    util::BitSet bitset(n);
    util::BitSet::bulk_insert_iterator inserter(bitset);
    for (auto [idx, el] : folly::enumerate(input)) {
        if (el) {
            inserter = idx;
        }
    }
    inserter.flush();
    auto bytes = bitset_packed_size_bytes(n);

    std::vector<uint8_t> packed_bits(bytes);
    bitset_to_packed_bits(bitset, packed_bits.data());

    auto offset = *rc::gen::inRange(size_t(0), n);
    auto num_bits = *rc::gen::inRange(size_t(1), n - offset);

    std::vector<uint8_t> dest(num_bits);
    packed_bits_to_buffer(packed_bits.data(), num_bits, offset, dest.data());

    for (size_t idx = 0; idx < num_bits; ++idx) {
        RC_ASSERT(dest[idx] == (input.at(idx + offset) ? 1u : 0u));
    }
}

namespace {
constexpr size_t kBitMagicBlockBits = bm::gap_max_bits;

// A bitset of num_bits bits built from runs of set and clear bits, of random density and run length, so that
// optimize() leaves a mix of bit, GAP, full and empty BitMagic blocks
arcticdb::util::BitSet random_run_bitset(size_t num_bits, bool optimize) {
    using namespace arcticdb;
    const auto density = *rc::gen::element(0.0, 0.01, 0.5, 0.95, 0.999, 1.0);
    // Runs of 1 give mostly bit blocks at mid densities, runs longer than a block give full and empty ones
    const auto max_run = *rc::gen::element(size_t(1), size_t(64), size_t(70'000));
    // set_range builds GAP blocks; setting bits one at a time builds bit blocks
    const bool bit_by_bit = *rc::gen::arbitrary<bool>();
    util::BitSet bitset(bv_size(num_bits));
    size_t pos = 0;
    while (pos < num_bits) {
        const auto run = std::min(num_bits - pos, *rc::gen::inRange(size_t(1), max_run + 1));
        const bool run_is_set = *rc::gen::inRange(0, 1000) < static_cast<int>(density * 1000);
        if (run_is_set && bit_by_bit) {
            for (size_t i = pos; i < pos + run; ++i)
                bitset.set_bit_no_check(bv_size(i));
        } else if (run_is_set) {
            bitset.set_range(bv_size(pos), bv_size(pos + run - 1), true);
        }
        pos += run;
    }
    if (optimize)
        bitset.optimize();
    return bitset;
}

// The reference implementation of bitset_to_packed_bits: one bit at a time
std::vector<uint8_t> packed_bits_one_at_a_time(const arcticdb::util::BitSet& bv, size_t num_bits) {
    std::vector<uint8_t> packed(arcticdb::bitset_packed_size_bytes(num_bits));
    for (auto en = bv.first(); en != bv.end() && *en < num_bits; ++en)
        packed[*en / 8] |= uint8_t(1) << (*en % 8);
    return packed;
}
} // namespace

RC_GTEST_PROP(BitSet, PackedBitsMatchBitByBit, ()) {
    using namespace arcticdb;
    // Sizes at and either side of word and block boundaries
    const auto num_bits = *rc::gen::element(
            size_t(0),
            size_t(1),
            size_t(63),
            kBitMagicBlockBits - 1,
            kBitMagicBlockBits,
            kBitMagicBlockBits + 1,
            3 * kBitMagicBlockBits + 3'395
    );
    const auto bitset = random_run_bitset(num_bits, *rc::gen::arbitrary<bool>());
    // Start from garbage, as bitset_to_packed_bits must zero the destination itself
    std::vector<uint8_t> packed(bitset_packed_size_bytes(num_bits), 0xAB);
    bitset_to_packed_bits(bitset, packed.data());
    RC_ASSERT(packed == packed_bits_one_at_a_time(bitset, num_bits));
}

namespace {
// Tags each kind of BitMagic block in the bitset, so the test output shows which kinds the property covered
void tag_block_kinds(const arcticdb::util::BitSet& bv) {
    const auto& blocks = bv.get_blocks_manager();
    const auto num_blocks = (size_t(bv.size()) + kBitMagicBlockBits - 1) / kBitMagicBlockBits;
    for (size_t block_index = 0; block_index < num_blocks; ++block_index) {
        unsigned top_index, sub_index;
        bm::get_block_coord(bm::bvector<>::block_idx_type(block_index), top_index, sub_index);
        const bm::word_t* block = blocks.get_block(top_index, sub_index);
        if (!block)
            RC_TAG("empty block");
        else if (BM_IS_GAP(block))
            RC_TAG("GAP block");
        else if (IS_FULL_BLOCK(block))
            RC_TAG("full block");
        else
            RC_TAG("bit block");
    }
}

// Expands distinct dense values and compares with a bit-by-bit reference. Rows the expansion must not write hold a
// sentinel. Consecutive dense values differ, also after wrapping in 8-bit types, so any misplaced value shows up.
template<typename SrcType, typename DestType>
void check_expansion_matches_bit_by_bit(const arcticdb::util::BitSet& bitset, size_t num_rows) {
    using namespace arcticdb;
    // std::vector<bool> is packed, so bools are held as bytes
    using SrcStorage = std::conditional_t<std::is_same_v<SrcType, bool>, uint8_t, SrcType>;
    using DestStorage = std::conditional_t<std::is_same_v<DestType, bool>, uint8_t, DestType>;
    std::vector<SrcStorage> dense(bitset.count());
    for (size_t i = 0; i < dense.size(); ++i) {
        if constexpr (std::is_same_v<SrcType, bool>)
            dense[i] = i % 3 == 0;
        else
            dense[i] = static_cast<SrcType>(i * 7 + 1);
    }
    const auto not_written = static_cast<DestStorage>(std::is_same_v<DestType, bool> ? 0 : 0xAB);
    std::vector<DestStorage> expected(num_rows, not_written);
    size_t dense_pos = 0;
    for (size_t row = 0; row < num_rows; ++row)
        if (bitset.test(bv_size(row)))
            expected[row] = static_cast<DestStorage>(static_cast<DestType>(static_cast<SrcType>(dense[dense_pos++])));
    std::vector<DestStorage> received(num_rows, not_written);
    util::expand_dense_buffer_and_promote_type<SrcType, DestType>(
            bitset,
            reinterpret_cast<const uint8_t*>(dense.data()),
            dense.size(),
            reinterpret_cast<uint8_t*>(received.data()),
            num_rows
    );
    RC_ASSERT(received == expected);
}
} // namespace

namespace {
// Records every position for_each_set_word reports, and checks add_word only gets words that are neither empty nor full
struct RecordingWordVisitor {
    std::vector<size_t> positions;
    void add_range(size_t first, size_t n) {
        RC_ASSERT(n > 0u);
        for (size_t i = 0; i < n; ++i)
            positions.push_back(first + i);
    }
    void add_word(size_t first, uint64_t word) {
        RC_ASSERT(word != 0u);
        RC_ASSERT(word != ~uint64_t(0));
        for (size_t bit = 0; bit < 64; ++bit)
            if ((word >> bit) & 1u)
                positions.push_back(first + bit);
    }
};
} // namespace

RC_GTEST_PROP(BitSet, SetWordWalkMatchesEnumerator, ()) {
    using namespace arcticdb;
    const auto num_rows = *rc::gen::element(
            size_t(1), size_t(63), size_t(64), size_t(1000), kBitMagicBlockBits + 1, 2 * kBitMagicBlockBits + 77
    );
    const auto bitset = random_run_bitset(num_rows, *rc::gen::arbitrary<bool>());
    tag_block_kinds(bitset);
    std::vector<size_t> expected;
    for (auto en = bitset.first(); en.valid(); ++en)
        expected.push_back(*en);
    // read_frame also expands default-constructed bitsets, whose size is bm::id_max
    util::BitSet walked;
    if (*rc::gen::arbitrary<bool>())
        walked = bitset;
    else
        walked |= bitset;
    RecordingWordVisitor visitor;
    for_each_set_word(walked, num_rows, visitor);
    RC_ASSERT(visitor.positions == expected);
}

RC_GTEST_PROP(BitSet, SetWordWalkCoversFarBlocks, ()) {
    using namespace arcticdb;
    // Single bits and runs anywhere in a default-sized bitset, so the walk crosses BitMagic's top-level block slots
    util::BitSet bitset;
    const auto max_pos = size_t(bm::id_max) - 2 * kBitMagicBlockBits;
    for (auto pos : *rc::gen::container<std::vector<size_t>>(rc::gen::inRange(size_t(0), max_pos)))
        bitset.set(bv_size(pos));
    const auto num_runs = *rc::gen::inRange(0, 8);
    for (int run = 0; run < num_runs; ++run) {
        const auto first = *rc::gen::inRange(size_t(0), max_pos);
        bitset.set_range(bv_size(first), bv_size(first + *rc::gen::inRange(size_t(0), 2 * kBitMagicBlockBits)));
    }
    if (*rc::gen::arbitrary<bool>())
        bitset.optimize();
    std::vector<size_t> expected;
    for (auto en = bitset.first(); en.valid(); ++en)
        expected.push_back(*en);
    RecordingWordVisitor visitor;
    for_each_set_word(bitset, bm::id_max, visitor);
    RC_ASSERT(visitor.positions == expected);
}

RC_GTEST_PROP(BitSet, ExpansionMatchesBitByBit, ()) {
    using namespace arcticdb;
    const auto num_rows = *rc::gen::element(
            size_t(1), size_t(63), size_t(64), size_t(1000), kBitMagicBlockBits + 1, 2 * kBitMagicBlockBits + 77
    );
    const auto bitset = random_run_bitset(num_rows, *rc::gen::arbitrary<bool>());
    tag_block_kinds(bitset);
    // Sparse bitsets expand through BitMagic's decoder, denser ones through for_each_set_word
    RC_TAG(size_t(bitset.count()) * 8 < num_rows ? "sparse expansion" : "word expansion");
    check_expansion_matches_bit_by_bit<int32_t, double>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<double, double>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<int8_t, int8_t>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<uint8_t, uint8_t>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<bool, bool>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<int8_t, int64_t>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<uint8_t, double>(bitset, num_rows);
    check_expansion_matches_bit_by_bit<uint8_t, int16_t>(bitset, num_rows);
}
