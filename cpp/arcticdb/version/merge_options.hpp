/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */
#pragma once
#include <cstdint>
#include <arcticdb/util/preconditions.hpp>

namespace arcticdb {
enum class MergeAction : uint8_t { DO_NOTHING, UPDATE, INSERT };
enum class FloatMatching : uint8_t { STRICT, PERMISSIVE };
enum class TypePromotion : uint8_t { STRICT, PERMISSIVE };
struct MergeStrategy {
    MergeAction matched = MergeAction::DO_NOTHING;
    MergeAction not_matched_by_target = MergeAction::DO_NOTHING;
    /// When false (the default), a missing value (float NaN, string None/NaN, NaT in a non-index datetime64 on
    /// column, or a value absent from a sparse column, e.g. an Arrow null of any type) never matches anything, on
    /// either side. When true, all missing values in a column match each other: NaN matches NaN, string None and NaN
    /// are indistinguishable, NaT matches NaT, and an absent value matches any of them. Under dynamic schema an on
    /// column missing from one side counts as a column of absent values.
    bool match_na = false;
    FloatMatching float_matching = FloatMatching::STRICT;
    TypePromotion type_promotion = TypePromotion::STRICT;
    bool operator==(const MergeStrategy&) const = default;
    [[nodiscard]] bool update_only() const;
    [[nodiscard]] bool insert_only() const;
    [[nodiscard]] bool insert() const;
    [[nodiscard]] bool update() const;
    [[nodiscard]] bool update_and_insert() const;
};

} // namespace arcticdb

namespace fmt {
template<>
struct formatter<arcticdb::MergeAction> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(arcticdb::MergeAction action, FormatContext& ctx) const {
        switch (action) {
        case arcticdb::MergeAction::DO_NOTHING:
            return fmt::format_to(ctx.out(), "do_nothing");
        case arcticdb::MergeAction::UPDATE:
            return fmt::format_to(ctx.out(), "update");
        case arcticdb::MergeAction::INSERT:
            return fmt::format_to(ctx.out(), "insert");
        default:
            arcticdb::internal::raise<arcticdb::ErrorCode::E_ASSERTION_FAILURE>(
                    "Unknown merge action: {}", static_cast<std::underlying_type_t<decltype(action)>>(action)
            );
        }
    }
};
template<>
struct formatter<arcticdb::MergeStrategy> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(arcticdb::MergeStrategy strategy, FormatContext& ctx) const {
        return fmt::format_to(
                ctx.out(),
                "MergeStrategy(matched={}, not_matched_by_target={})",
                strategy.matched,
                strategy.not_matched_by_target
        );
    }
};
} // namespace fmt