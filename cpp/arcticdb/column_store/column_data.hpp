/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/types.hpp>
#include <arcticdb/util/buffer.hpp>
#include <arcticdb/util/bitset.hpp>
#include <arcticdb/column_store/chunked_buffer.hpp>
#include <arcticdb/column_store/block.hpp>
#include <arcticdb/util/type_traits.hpp>

#include <boost/iterator/iterator_facade.hpp>

#include <ranges>

namespace arcticdb {
using namespace arcticdb::entity;

template<typename TDT>
struct TypedBlockData {
    template<class ValueType>
    class TypedColumnBlockIterator
        : public boost::iterator_facade<
                  TypedColumnBlockIterator<ValueType>, ValueType, boost::random_access_traversal_tag> {
      public:
        explicit TypedColumnBlockIterator(ValueType* ptr) : ptr_(ptr) {}

        TypedColumnBlockIterator(const TypedColumnBlockIterator& other) : ptr_(other.ptr_) {}

        template<class OtherValue>
        explicit TypedColumnBlockIterator(const TypedColumnBlockIterator<OtherValue>& other) : ptr_(other.ptr_) {}

        TypedColumnBlockIterator() : ptr_(nullptr) {}

        TypedColumnBlockIterator& operator=(const TypedColumnBlockIterator& other) {
            if (&other != this)
                ptr_ = other.ptr_;

            return *this;
        }

        template<class OtherValue>
        bool equal(const TypedColumnBlockIterator<OtherValue>& other) const {
            return ptr_ == other.ptr_;
        }

        ssize_t distance_to(const TypedColumnBlockIterator& other) const { return other.ptr_ - ptr_; }

        void increment() { ++ptr_; }

        void decrement() { --ptr_; }

        void advance(ptrdiff_t n) { ptr_ += n; }

        ValueType& dereference() const { return *ptr_; }

        ValueType* ptr_;
    };

    using TypeDescriptorTag = TDT;
    using raw_type = typename TDT::DataTypeTag::raw_type;

    ARCTICDB_MOVE_COPY_DEFAULT(TypedBlockData)

    TypedBlockData(
            const raw_type* data, const shape_t* shapes, size_t nbytes, size_t row_count, const IMemBlock* block
    ) :
        data_(data),
        shapes_(shapes),
        nbytes_(nbytes),
        row_count_(row_count),
        block_(block) {}

    TypedBlockData(size_t nbytes, const shape_t* shapes) :
        data_(nullptr),
        shapes_(shapes),
        nbytes_(nbytes),
        row_count_(1u),
        block_(nullptr) {}

    [[nodiscard]] std::size_t nbytes() const { return nbytes_; }

    [[nodiscard]] raw_type* release() { return reinterpret_cast<raw_type*>(const_cast<IMemBlock*>(block_)->release()); }

    [[nodiscard]] std::size_t row_count() const { return row_count_; }

    [[nodiscard]] TypeDescriptor type() const { return static_cast<TypeDescriptor>(TDT()); }

    [[nodiscard]] const shape_t* shapes() const { return shapes_; }

    [[nodiscard]] const raw_type* data() const { return data_; }

    [[nodiscard]] const IMemBlock* mem_block() const { return block_; }

    raw_type operator[](size_t pos) const { return reinterpret_cast<const raw_type*>(block_->data())[pos]; }

    auto begin() const { return TypedColumnBlockIterator<const raw_type>(data_); }

    auto end() const { return TypedColumnBlockIterator<const raw_type>(data_ + row_count_); }

    [[nodiscard]] size_t offset() const { return block_->offset(); }

    friend bool operator==(const TypedBlockData& left, const TypedBlockData& right) {
        return left.block_ == right.block_;
    }

  private:
    const raw_type* data_;
    const shape_t* shapes_;
    size_t nbytes_;
    size_t row_count_;
    const IMemBlock* block_; // pointer to the parent memblock from which this was created from.
};

enum class IteratorType { REGULAR, ENUMERATED };

enum class IteratorDensity { DENSE, SPARSE };

struct ColumnData {
    /*
     * ColumnData is just a thin wrapper that helps in iteration over all the blocks in the column
     */
  public:
    template<typename RawType>
    struct Enumeration {
        using value_type = RawType;
        ssize_t idx_{0};
        RawType* ptr_{nullptr};

        [[nodiscard]] ssize_t idx() const { return idx_; }

        RawType& value() {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    ptr_ != nullptr,
                    "Dereferencing nullptr in enumerating ColumnDataIterator"
            );
            return *ptr_;
        };

        const RawType& value() const {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    ptr_ != nullptr,
                    "Dereferencing nullptr in enumerating ColumnDataIterator"
            );
            return *ptr_;
        };

        // Structured binding support: [idx, value]
        template<std::size_t N>
        decltype(auto) get() & {
            static_assert(N < 2);
            if constexpr (N == 0) {
                return idx();
            } else {
                return value();
            }
        }

        template<std::size_t N>
        decltype(auto) get() const& {
            static_assert(N < 2);
            if constexpr (N == 0) {
                return idx();
            } else {
                return value();
            }
        }

        template<std::size_t N>
        decltype(auto) get() && {
            static_assert(N < 2);
            if constexpr (N == 0) {
                return idx();
            } else {
                return value();
            }
        }
    };

    // Wrapper to keep code in iterator clean when differentiating between regular and enumerating iterators
    template<typename RawType>
    struct PointerWrapper {
        RawType* ptr_{nullptr};
    };

    template<class T, IteratorType iterator_type>
    using IteratorValueType_t =
            typename std::conditional_t<iterator_type == IteratorType::ENUMERATED, Enumeration<T>, PointerWrapper<T>>;

    // value_type the iterators report, so REGULAR iterators satisfy std::indirectly_readable
    template<class T, IteratorType iterator_type>
    using IteratorFacadeValueType_t = std::conditional_t<iterator_type == IteratorType::ENUMERATED, Enumeration<T>, T>;

    template<class T, IteratorType iterator_type, bool constant>
    using IteratorReferenceType_t = typename std::conditional_t<
            iterator_type == IteratorType::ENUMERATED,
            std::conditional_t<constant, const Enumeration<T>, Enumeration<T>>,
            std::conditional_t<constant, const T, T>>;

    template<typename TDT, IteratorType iterator_type, IteratorDensity iterator_density, bool constant>
    class ColumnDataIterator;

    template<typename TDT, IteratorType iterator_type, IteratorDensity iterator_density, bool constant>
    using base_iterator_type = boost::iterator_facade<
            ColumnDataIterator<TDT, iterator_type, iterator_density, constant>,
            IteratorFacadeValueType_t<typename TDT::DataTypeTag::raw_type, iterator_type>, boost::forward_traversal_tag,
            IteratorReferenceType_t<typename TDT::DataTypeTag::raw_type, iterator_type, constant>&>;

    template<typename TDT, IteratorType iterator_type, IteratorDensity iterator_density, bool constant>
    class ColumnDataIterator : public base_iterator_type<TDT, iterator_type, iterator_density, constant> {
        using base_type = base_iterator_type<TDT, iterator_type, iterator_density, constant>;
        using RawType = typename TDT::DataTypeTag::raw_type;
        using TypeDescriptorTag = TDT;

      public:
        ColumnDataIterator() = default;

        // Used to construct [c]begin iterators
        explicit ColumnDataIterator(const ColumnData* parent) : parent_(parent), block_pos_(0) {
            load_current_block();
            if constexpr (iterator_type == IteratorType::ENUMERATED && iterator_density == IteratorDensity::SPARSE) {
                // idx_ default-constructs to 0, which is correct for dense case
                data_.idx_ = parent_->bit_vector()->get_first();
            }
        }

        // Build a [c]end iterator. End is represented as
        // (block_pos_ == num_blocks, in_block_offset_ == 0, block_size_ == 0).
        [[nodiscard]] static ColumnDataIterator make_end(const ColumnData* parent) {
            return ColumnDataIterator(parent, EndTag{});
        }

        // Construct an iterator pointing at element `in_block_offset` of block `block_pos`.
        // Does not support ENUMERATED SPARSE iterators.
        // TODO: Support enumerated sparse iterators. This will require efficiently caching an rs_index.
        ColumnDataIterator(const ColumnData* parent, size_t block_pos, size_t in_block_offset) :
            parent_(parent),
            block_pos_(block_pos) {
            load_current_block();
            in_block_offset_ = in_block_offset;
            recalculate_enumeration();
        }

        // Construct an ENUMERATED SPARSE iterator pointing at element `in_block_offset` of block `block_pos`, which is
        // the value of logical row `logical_row`. The caller provides both positions so no rank or select query is
        // needed.
        ColumnDataIterator(const ColumnData* parent, size_t block_pos, size_t in_block_offset, ssize_t logical_row)
        requires(iterator_type == IteratorType::ENUMERATED && iterator_density == IteratorDensity::SPARSE)
            : parent_(parent), block_pos_(block_pos) {
            load_current_block();
            in_block_offset_ = in_block_offset;
            data_.idx_ = logical_row;
        }

        // Optimized constructor that can skip `load_current_block` if caller already has `block_data` and
        // `block_row_count` Frequently used in search methods.
        ColumnDataIterator(
                const ColumnData* parent, size_t block_pos, size_t in_block_offset, const RawType* block_data,
                size_t block_row_count
        ) :
            parent_(parent),
            block_pos_(block_pos),
            block_begin_(block_data),
            in_block_offset_(in_block_offset),
            block_size_(block_row_count) {
            recalculate_enumeration();
        }

        template<bool OtherConst>
        explicit ColumnDataIterator(const ColumnDataIterator<TDT, iterator_type, iterator_density, OtherConst>& other) :
            parent_(other.parent_),
            block_pos_(other.block_pos_),
            block_begin_(other.block_begin_),
            in_block_offset_(other.in_block_offset_),
            block_size_(other.block_size_),
            data_(other.data_) {}

        // Minimal accessors used by the search algorithms in column_algorithms.hpp.
        [[nodiscard]] const ColumnData* parent() const { return parent_; }
        // nullptr when the iterator is at end (no current block).
        [[nodiscard]] const RawType* current_block_data() const { return block_begin_; }
        // Index of the block this iterator currently points into. For end iterators this is num_blocks.
        [[nodiscard]] size_t current_block_index() const { return block_pos_; }
        [[nodiscard]] size_t current_in_block_offset() const { return in_block_offset_; }

      private:
        friend class boost::iterator_core_access;

        struct EndTag {};
        ColumnDataIterator(const ColumnData* parent, EndTag) : parent_(parent), block_pos_(parent->num_blocks()) {}

        void increment() {
            ++in_block_offset_;
            if (ARCTICDB_UNLIKELY(in_block_offset_ == block_size_)) {
                advance_block();
            }
            if constexpr (iterator_type == IteratorType::ENUMERATED) {
                if constexpr (iterator_density == IteratorDensity::SPARSE) {
                    data_.idx_ = parent_->bit_vector()->get_next(data_.idx_);
                } else {
                    ++data_.idx_;
                }
            }
        }

        void load_current_block() {
            const size_t num_blocks = parent_->num_blocks();
            const auto& blocks = parent_->buffer().blocks();
            in_block_offset_ = 0;
            // It is possible for arrow sparse data to have blocks with zero set rows.
            // Skip all such blocks to get to the next iterator position.
            while (block_pos_ < num_blocks) {
                IMemBlock* block = blocks[block_pos_];
                block_begin_ = reinterpret_cast<const RawType*>(block->data());
                block_size_ = block->logical_size() / sizeof(RawType);
                if (ARCTICDB_LIKELY(block_size_ != 0)) {
                    return;
                }
                ++block_pos_;
            }
            block_begin_ = nullptr;
            block_size_ = 0;
        }

        void advance_block() {
            ++block_pos_;
            load_current_block();
        }

        void recalculate_enumeration() {
            if constexpr (iterator_type == IteratorType::ENUMERATED) {
                if constexpr (iterator_density == IteratorDensity::SPARSE) {
                    util::raise_rte("ColumnDataIterator at-position constructor not supported for SPARSE iteration");
                } else {
                    const size_t block_start_idx = parent_->buffer().block_byte_offset(block_pos_) / sizeof(RawType);
                    data_.idx_ = static_cast<ssize_t>(block_start_idx + in_block_offset_);
                }
            }
        }

        template<bool OtherConst>
        bool equal(const ColumnDataIterator<TDT, iterator_type, iterator_density, OtherConst>& other) const {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    parent_ == other.parent_,
                    "ColumnDataIterator::equal called with different parent ColumnData*"
            );
            return block_pos_ == other.block_pos_ && in_block_offset_ == other.in_block_offset_;
        }

        typename base_type::reference dereference() const
        requires constant
        {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    block_begin_ != nullptr,
                    "Dereferencing end iterator in ColumnDataIterator"
            );
            if constexpr (iterator_type == IteratorType::ENUMERATED) {
                data_.ptr_ = const_cast<RawType*>(block_begin_ + in_block_offset_);
                return data_;
            } else {
                return *(block_begin_ + in_block_offset_);
            }
        }

        typename base_type::reference dereference() const
        requires(not constant)
        {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    block_begin_ != nullptr,
                    "Dereferencing end iterator in ColumnDataIterator"
            );
            if constexpr (iterator_type == IteratorType::ENUMERATED) {
                data_.ptr_ = const_cast<RawType*>(block_begin_ + in_block_offset_);
                return *const_cast<IteratorValueType_t<RawType, iterator_type>*>(&data_);
            } else {
                return *const_cast<RawType*>(block_begin_ + in_block_offset_);
            }
        }

        const ColumnData* parent_{nullptr};
        size_t block_pos_{0};
        // Raw pointer to the start of the current block's data, nullptr at end.
        const RawType* block_begin_{nullptr};
        size_t in_block_offset_{0};
        size_t block_size_{0};
        // Mutable is to allow assigning `ptr_` lazily on dereference for ENUMERATED
        mutable IteratorValueType_t<RawType, iterator_type> data_;
    };

    ColumnData(
            const ChunkedBuffer* data, const Buffer* shapes, const TypeDescriptor& type,
            const util::BitMagic* bit_vector
    ) :
        data_(data),
        shapes_(shapes),
        pos_(0),
        shape_pos_(0),
        type_(type),
        bit_vector_(bit_vector) {}

    ColumnData(const ChunkedBuffer* data, const TypeDescriptor& type) :
        data_(data),
        shapes_(nullptr),
        pos_(0),
        shape_pos_(0),
        type_(type),
        bit_vector_(nullptr) {}

    ARCTICDB_MOVE_COPY_DEFAULT(ColumnData)

    template<
            typename TDT, IteratorType iterator_type = IteratorType::REGULAR,
            IteratorDensity iterator_density = IteratorDensity::DENSE>
    ColumnDataIterator<TDT, iterator_type, iterator_density, false> begin() {
        return ColumnDataIterator<TDT, iterator_type, iterator_density, false>(this);
    }

    template<
            typename TDT, IteratorType iterator_type = IteratorType::REGULAR,
            IteratorDensity iterator_density = IteratorDensity::DENSE>
    ColumnDataIterator<TDT, iterator_type, iterator_density, true> cbegin() const {
        return ColumnDataIterator<TDT, iterator_type, iterator_density, true>(this);
    }

    template<
            typename TDT, IteratorType iterator_type = IteratorType::REGULAR,
            IteratorDensity iterator_density = IteratorDensity::DENSE>
    ColumnDataIterator<TDT, iterator_type, iterator_density, false> end() {
        return ColumnDataIterator<TDT, iterator_type, iterator_density, false>::make_end(this);
    }

    template<
            typename TDT, IteratorType iterator_type = IteratorType::REGULAR,
            IteratorDensity iterator_density = IteratorDensity::DENSE>
    ColumnDataIterator<TDT, iterator_type, iterator_density, true> cend() const {
        return ColumnDataIterator<TDT, iterator_type, iterator_density, true>::make_end(this);
    }

    // Returns a non-const DENSE iterator pointing at element `idx` of the column.
    // O(1) for single/regular blocks and O(log B) for irregular blocks.
    // TODO: add a separate sparse_iterator_at(size_t idx, OnMissing{BEFORE or AFTER}) -
    // will requre logic to cache rs_index.
    template<typename TDT, IteratorType iterator_type = IteratorType::REGULAR>
    ColumnDataIterator<TDT, iterator_type, IteratorDensity::DENSE, false> iterator_at(size_t idx) {
        using RawType = typename TDT::DataTypeTag::raw_type;
        const size_t total_rows = data_->bytes() / sizeof(RawType);
        util::check(
                idx < total_rows,
                "ColumnData::iterator_at: idx {} out of range for column with {} rows",
                idx,
                total_rows
        );
        auto resolved = data_->block_and_offset(idx * sizeof(RawType));
        size_t in_block_elem = resolved.offset_ / sizeof(RawType);
        return ColumnDataIterator<TDT, iterator_type, IteratorDensity::DENSE, false>(
                this, resolved.block_index_, in_block_elem
        );
    }

    // Returns a const ENUMERATED SPARSE iterator pointing at the dense_idx-th existing value of the column, which is
    // the value of logical row logical_row. The caller must provide both, so no rank or select query is done. Passing
    // the number of existing values as dense_idx returns the end iterator. O(1) for single or regular blocks and
    // O(log(number of blocks)) for irregular blocks.
    template<typename TDT>
    ColumnDataIterator<TDT, IteratorType::ENUMERATED, IteratorDensity::SPARSE, true> sparse_iterator_at(
            size_t dense_idx, ssize_t logical_row
    ) const {
        using RawType = typename TDT::DataTypeTag::raw_type;
        const size_t value_count = data_->bytes() / sizeof(RawType);
        util::check(
                dense_idx <= value_count,
                "ColumnData::sparse_iterator_at: dense index {} out of range for column with {} values",
                dense_idx,
                value_count
        );
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE,
                bit_vector_ != nullptr,
                "ColumnData::sparse_iterator_at called on a column without a sparse map"
        );
        if (dense_idx == value_count) {
            ARCTICDB_DEBUG_CHECK(
                    ErrorCode::E_ASSERTION_FAILURE,
                    [&] {
                        util::BitSetSizeType next_row_with_value = 0;
                        return logical_row >= 0 &&
                               !bit_vector_->find(static_cast<util::BitSetSizeType>(logical_row), next_row_with_value);
                    }(),
                    "ColumnData::sparse_iterator_at: end iterator requested for logical row {}, but the column has a "
                    "value at or after it",
                    logical_row
            );
            return ColumnDataIterator<TDT, IteratorType::ENUMERATED, IteratorDensity::SPARSE, true>::make_end(this);
        }
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE,
                logical_row >= 0 && bit_vector_->test(static_cast<util::BitSetSizeType>(logical_row)) &&
                        (logical_row == 0
                                 ? 0
                                 : bit_vector_->count_range(0, static_cast<util::BitSetSizeType>(logical_row - 1))) ==
                                dense_idx,
                "ColumnData::sparse_iterator_at: logical row {} does not hold the existing value with dense index {}",
                logical_row,
                dense_idx
        );
        const auto resolved = data_->block_and_offset(dense_idx * sizeof(RawType));
        const size_t in_block_elem = resolved.offset_ / sizeof(RawType);
        return ColumnDataIterator<TDT, IteratorType::ENUMERATED, IteratorDensity::SPARSE, true>(
                this, resolved.block_index_, in_block_elem, logical_row
        );
    }

    // Const variant of iterator_at.
    template<typename TDT, IteratorType iterator_type = IteratorType::REGULAR>
    ColumnDataIterator<TDT, iterator_type, IteratorDensity::DENSE, true> citerator_at(size_t idx) const {
        using RawType = typename TDT::DataTypeTag::raw_type;
        const size_t total_rows = data_->bytes() / sizeof(RawType);
        util::check(
                idx < total_rows,
                "ColumnData::citerator_at: idx {} out of range for column with {} rows",
                idx,
                total_rows
        );
        auto resolved = data_->block_and_offset(idx * sizeof(RawType));
        size_t in_block_elem = resolved.offset_ / sizeof(RawType);
        return ColumnDataIterator<TDT, iterator_type, IteratorDensity::DENSE, true>(
                this, resolved.block_index_, in_block_elem
        );
    }

    template<
            util::type_descriptor_tag TDT, IteratorType type = IteratorType::REGULAR,
            IteratorDensity density = IteratorDensity::DENSE>
    std::ranges::subrange<ColumnDataIterator<TDT, type, density, false>> subrange() & {
        return {begin<TDT, type, density>(), end<TDT, type, density>()};
    }

    template<
            util::type_descriptor_tag TDT, IteratorType type = IteratorType::REGULAR,
            IteratorDensity density = IteratorDensity::DENSE>
    std::ranges::subrange<ColumnDataIterator<TDT, type, density, true>> subrange() const& {
        return {cbegin<TDT, type, density>(), cend<TDT, type, density>()};
    }

    // The iterators point to this ColumnData, so a subrange of a temporary would dangle
    template<
            util::type_descriptor_tag TDT, IteratorType type = IteratorType::REGULAR,
            IteratorDensity density = IteratorDensity::DENSE>
    void subrange() const&& = delete;

    [[nodiscard]] TypeDescriptor type() const { return type_; }

    [[nodiscard]] const ChunkedBuffer& buffer() const { return *data_; }

    [[nodiscard]] const util::BitMagic* bit_vector() const { return bit_vector_; }

    ChunkedBuffer& buffer() { return *const_cast<ChunkedBuffer*>(data_); }

    shape_t next_shape() {
        auto shape = *shapes_->ptr_cast<shape_t>(shape_pos_, sizeof(shape_t));
        shape_pos_ += sizeof(shape_t);
        return shape;
    }

    [[nodiscard]] size_t num_blocks() const { return data_->blocks().size(); }

    void reset() {
        pos_ = 0;
        shape_pos_ = 0;
    }

    template<typename TDT>
    std::optional<TypedBlockData<TDT>> next() {
        IMemBlock* block = nullptr;
        do {
            if (pos_ == num_blocks())
                return std::nullopt;

            block = data_->blocks().at(pos_++);
        } while (!block);

        return next_typed_block<TDT>(block);
    }

    template<typename TDT>
    std::optional<TypedBlockData<TDT>> typed_block_at_position(size_t pos) const {
        if (pos == num_blocks())
            return std::nullopt;

        auto block = data_->blocks().at(pos);
        util::check(block != nullptr, "Null block at position {} in typed_block_at_position", pos);
        return make_typed_block<TDT>(block);
    }

    template<typename TDT>
    std::optional<TypedBlockData<TDT>> last() {
        if (data_->blocks().empty())
            return std::nullopt;

        pos_ = num_blocks() - 1;
        auto block = data_->blocks().at(pos_);
        return next_typed_block<TDT>(block);
    }

    template<typename TDT>
    static TypedBlockData<TDT> make_typed_block(IMemBlock* block) {
        if constexpr (TDT::DimensionTag::value != Dimension::Dim0) {
            util::raise_rte("Random access block in multi-dimentional column");
        }

        return TypedBlockData<TDT>{
                reinterpret_cast<const typename TDT::DataTypeTag::raw_type*>(block->data()),
                nullptr,
                block->physical_bytes(),
                block->logical_size() / get_type_size(TDT::DataTypeTag::data_type),
                block
        };
    }

    /// @brief Get non-owning pointer to the shapes array for the column
    [[nodiscard]] const Buffer* shapes() const noexcept;

  private:
    template<typename TDT>
    TypedBlockData<TDT> next_typed_block(IMemBlock* block) {
        size_t num_elements = 0;
        const shape_t* shape_ptr = nullptr;

        constexpr auto dim = TDT::DimensionTag::value;
        if constexpr (dim == Dimension::Dim0) {
            auto logical_size = block->logical_size();
            num_elements = logical_size / get_type_size(type_.data_type());
        } else {
            util::check(!buffer().has_extra_bytes_per_block(), "Can't have `extra_bytes_per_block` when using dim > 0");
            if (shapes_->empty()) {
                num_elements = block->logical_size() / get_type_size(type_.data_type());
            } else {
                shape_ptr = shapes_->ptr_cast<shape_t>(shape_pos_, sizeof(shape_t));
                size_t size = 0;
                constexpr auto raw_type_sz = sizeof(typename TDT::DataTypeTag::raw_type);
                // Blocks can contain empty tensors (empty arrays/matrices). They don't hold any data, however, they
                // have assigned shapes. In case of an empty tensor the corresponding entries in the shapes array must
                // be 0. The rationale is that the shapes array describes how many elements are there in a tensor. This
                // way we can distinguish between [] (empty array) and None (no array at all). We assume that no block,
                // besides the first, can start with empty tensors. This means that a block is exhausted when two
                // conditions are satisfied:
                // i) The processed size becomes equal to the block size
                // ii) All zero-sized shapes are parsed (i.e. the shape of the current tensor is not 0)
                while (current_tensor_is_empty() || size < block->logical_size()) {
                    if constexpr (dim == Dimension::Dim1) {
                        size += next_shape() * raw_type_sz;
                    } else {
                        const shape_t row_count = next_shape();
                        const shape_t column_count = next_shape();
                        util::check(
                                row_count > 0 || (row_count == 0 && column_count == 0),
                                "Tensor column count must be zero when the row count is 0"
                        );
                        size += row_count * column_count * raw_type_sz;
                    }
                    ++num_elements;
                }
                util::check(
                        size == block->logical_size(),
                        "Element size vs block size overrun: {} > {}",
                        size,
                        block->logical_size()
                );
            }
        }

        return TypedBlockData<TDT>{
                reinterpret_cast<const typename TDT::DataTypeTag::raw_type*>(block->data()),
                shape_ptr,
                block->physical_bytes(),
                num_elements,
                block
        };
    }

    /// @brief Check if the current tensor is of size 0
    /// @note The size of the current tensor is written in #shapes_ under #shapes_pos_
    [[nodiscard]] bool current_tensor_is_empty() const;

    const ChunkedBuffer* data_;
    const Buffer* shapes_;
    size_t pos_;
    size_t shape_pos_;
    TypeDescriptor type_;
    const util::BitMagic* bit_vector_;
};

} // namespace arcticdb

// After ColumnData is complete:
namespace std {

template<typename RawType>
struct tuple_size<arcticdb::ColumnData::Enumeration<RawType>> : std::integral_constant<std::size_t, 2> {};

template<typename RawType>
struct tuple_element<0, arcticdb::ColumnData::Enumeration<RawType>> {
    using type = ssize_t;
};

template<typename RawType>
struct tuple_element<1, arcticdb::ColumnData::Enumeration<RawType>> {
    using type = RawType; // the binding is a reference to this
};

} // namespace std
