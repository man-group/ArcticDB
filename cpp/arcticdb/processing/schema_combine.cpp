/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/processing/schema_combine.hpp>

#include <arcticdb/entity/type_utils.hpp>
#include <arcticdb/entity/types_proto.hpp>
#include <arcticdb/entity/timeseries_descriptor.hpp>
#include <arcticdb/entity/arrow_pandas_norm.hpp>
#include <arcticdb/entity/normalization_utils.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/pipeline/frame_utils.hpp>
#include <arcticdb/pipeline/index_utils.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/util/collection_utils.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/util/variant.hpp>

#include <fmt/ranges.h>

#include <iterator>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

namespace arcticdb {

using namespace proto::descriptors;
using entity::Field;
using entity::FrameSchema;
using entity::IndexDescriptorImpl;
using entity::StreamDescriptor;
using entity::TypeDescriptor;
using Arrow = NormalizationMetadata_Arrow;
using ArrowColumnMeta = NormalizationMetadata_Arrow_ColumnMeta;
using Pandas = NormalizationMetadata_Pandas;
using PandasIndex = NormalizationMetadata_PandasIndex;
using PandasMultiIndex = NormalizationMetadata_PandasMultiIndex;

std::string SchemaCombineOptions::name() const {
    const auto operation_str = operation_name(operation);
    if (stream_id.has_value()) {
        return fmt::format("{} (symbol '{}')", operation_str, *stream_id);
    }
    return std::string{operation_str};
}

SchemaCombineOptions within_symbol_combine_options(
        bool dynamic_schema, NormalizationOperation operation, std::optional<StreamId> stream_id,
        IndexTimezoneMismatchPolicy index_timezone_mismatch
) {
    const auto missing_column = dynamic_schema ? MissingColumnPolicy::KEEP : MissingColumnPolicy::STRICT;
    const auto type_promotion = dynamic_schema ? TypePromotionPolicy::DYNAMIC : TypePromotionPolicy::STATIC;
    return {missing_column,
            type_promotion,
            RequiredNameMismatchPolicy::RAISE,
            operation,
            std::move(stream_id),
            index_timezone_mismatch};
}

SchemaCombineOptions append_options(bool dynamic_schema) {
    return within_symbol_combine_options(dynamic_schema, APPEND);
}

SchemaCombineOptions update_options(bool dynamic_schema) {
    return within_symbol_combine_options(dynamic_schema, UPDATE);
}

SchemaCombineOptions concat_options(JoinType join_type) {
    const auto missing_column = join_type == JoinType::OUTER ? MissingColumnPolicy::KEEP : MissingColumnPolicy::DROP;
    return {missing_column,
            TypePromotionPolicy::MOST_PERMISSIVE,
            RequiredNameMismatchPolicy::RECONCILE_TO_UNNAMED,
            NormalizationOperation::CONCAT,
            std::nullopt,
            IndexTimezoneMismatchPolicy::RAISE_OR_CLEAR};
}

namespace {

using pipelines::index::required_fields_info;
using pipelines::index::RequiredFieldInfo;

// A user facing reason something could not be combined, so that a signature says which of its strings is one.
using Error = std::string;

// The two sides of a name disagreement, quoted so that an unnamed field is visible as ''.
Error names_differ(std::string_view accumulated, std::string_view other) {
    return fmt::format("'{}' against '{}'", accumulated, other);
}

// What the normalization metadata records about the name of an index, a multi-index level or a Series value column.
// Built by the named constructors below rather than read off the metadata directly, because each of the three spells
// "this has no name" differently.
struct PandasName {
    bool has_name{false};
    bool is_int{false};
    // Owned rather than a view, so that mutating the protobuf it came from cannot dangle it.
    std::string name{};

    // A faked name is a placeholder for "this index has no name". A stored index with an empty name that is not faked
    // reads back under its descriptor field name, so that is its name.
    static PandasName of_index(const PandasIndex& index, std::optional<std::string_view> field_name) {
        const bool has_name = !index.fake_name();
        const bool named_by_field = has_name && index.name().empty() && field_name.has_value();
        return {.has_name = has_name,
                .is_int = index.is_int(),
                .name = named_by_field ? std::string{*field_name} : index.name()};
    }

    // A multi-index records its unnamed levels in fake_field_pos rather than with a fake_name flag. Only level 0 has
    // a name and an is_int flag of its own; the rest are named by their descriptor field alone. As for a single
    // index, an empty level 0 name that is not faked reads back under the descriptor field name.
    static PandasName of_multi_index_level_0(
            const PandasMultiIndex& multi_index, std::optional<std::string_view> field_name
    ) {
        const auto& unnamed = multi_index.fake_field_pos();
        const bool has_name = std::ranges::find(unnamed, 0u) == unnamed.end();
        const bool named_by_field = has_name && multi_index.name().empty() && field_name.has_value();
        return {.has_name = has_name,
                .is_int = multi_index.is_int(),
                .name = named_by_field ? std::string{*field_name} : multi_index.name()};
    }

    // A Series name is never an integer. A client older than the has_name field wrote the name without setting it and
    // denormalization still honours such a name, so a non-empty name counts as one whether the flag was set or not.
    static PandasName of_series(const Pandas& common) {
        return {.has_name = common.has_name() || !common.name().empty(), .is_int = false, .name = common.name()};
    }
};

// Compares pandas names (index, multindex or series) and returns a user friendly error message if they don't match
std::optional<Error> compare_pandas_names(const PandasName& left, const PandasName& right) {
    if (left.has_name != right.has_name) {
        return fmt::format("'{}' is named on one side only", left.has_name ? left.name : right.name);
    }
    // Neither side has a name, so both store a placeholder.
    if (!left.has_name) {
        return std::nullopt;
    }
    if (left.name != right.name) {
        return names_differ(left.name, right.name);
    }
    if (left.is_int != right.is_int) {
        return fmt::format("'{}' is an integer on one side only", left.name);
    }
    return std::nullopt;
}

// What disagreed about the names of the required fields across every schema being combined.
class RequiredNameMismatches {
  public:
    explicit RequiredNameMismatches(const SchemaCombineOptions& options) : options_(options) {}

    // A name disagreement is a descriptor mismatch wherever it occurs - index level, Series value column or data
    // column. Only a disagreement about the *shape* of the required fields (their count, or Series versus DataFrame)
    // is an index incompatibility. The multi_index flag only picks the wording.
    void add_index(size_t position, bool multi_index, std::string_view detail) {
        if (raises()) {
            schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(
                    "Cannot {}: {} names must match, {}",
                    options_.name(),
                    multi_index ? "multi-index level" : "index",
                    detail
            );
        }
        index_positions_.emplace(position);
    }

    void add_series_name(std::string_view detail) {
        if (raises()) {
            schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(
                    "Cannot {}: Series names must match, {}", options_.name(), detail
            );
        }
        series_name_ = true;
    }

    [[nodiscard]] bool index_at(size_t position) const { return index_positions_.contains(position); }

    [[nodiscard]] const std::unordered_set<size_t>& index_positions() const { return index_positions_; }

    [[nodiscard]] bool series_name() const { return series_name_; }

    [[nodiscard]] bool any() const { return series_name_ || !index_positions_.empty(); }

  private:
    [[nodiscard]] bool raises() const { return options_.name_mismatch == RequiredNameMismatchPolicy::RAISE; }

    const SchemaCombineOptions& options_;
    std::unordered_set<size_t> index_positions_{};
    bool series_name_{false};
};

struct RequiredFieldsPlan {
    RequiredFieldInfo info;
    RequiredNameMismatches name_mismatches;
};

// ---------------------------------------------------------------------------------------------------------------------
// Field types
// ---------------------------------------------------------------------------------------------------------------------

// Reconcile the type of a field according to the type promotion policy. Nullopt if the two have no common type.
std::optional<TypeDescriptor> promote_field_type(
        const TypeDescriptor& base, const TypeDescriptor& other, TypePromotionPolicy policy
) {
    if (base == other) {
        return base;
    }
    switch (policy) {
    case TypePromotionPolicy::DYNAMIC:
        return has_valid_common_type(base, other);
    case TypePromotionPolicy::MOST_PERMISSIVE:
        return promotable_type(base, other);
    case TypePromotionPolicy::STATIC:
        // Only empty->concrete and fixed->dynamic string promotions are allowed; anything else has to be
        // byte-compatible already.
        if (is_empty_type(base.data_type())) {
            return other;
        }
        if (is_empty_type(other.data_type())) {
            return base;
        }
        if (is_sequence_type(base.data_type()) && is_sequence_type(other.data_type()) &&
            is_dynamic_string_type(base.data_type()) != is_dynamic_string_type(other.data_type())) {
            return is_dynamic_string_type(base.data_type()) ? base : other;
        }
        return trivially_compatible_types(base, other) ? std::optional{base} : std::nullopt;
    }
    return std::nullopt;
}

// The combined type of a field, or why the two could not be combined. Carrying the reason lets a caller that only
// finds out later whether the column matters report the types that clashed rather than just the column name.
using CombinedFieldType = std::variant<TypeDescriptor, Error>;

CombinedFieldType try_combine_field_type(
        const TypeDescriptor& base, const TypeDescriptor& other, const SchemaCombineOptions& options,
        std::string_view name
) {
    if (const auto promoted = promote_field_type(base, other, options.type_promotion)) {
        return *promoted;
    }
    return fmt::format("Cannot {}: no common type for column '{}', {} and {}", options.name(), name, base, other);
}

TypeDescriptor combine_field_type(
        const TypeDescriptor& base, const TypeDescriptor& other, const SchemaCombineOptions& options,
        std::string_view name
) {
    return util::variant_match(
            try_combine_field_type(base, other, options, name),
            [](const TypeDescriptor& combined) { return combined; },
            [](const Error& error) -> TypeDescriptor { schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(error); }
    );
}

// ---------------------------------------------------------------------------------------------------------------------
// Stream descriptor
// ---------------------------------------------------------------------------------------------------------------------

// Raises unless two index types can combine.
void check_index_types_combinable(
        IndexDescriptorImpl::Type accumulated, IndexDescriptorImpl::Type other, const SchemaCombineOptions& options
) {
    if (accumulated == IndexDescriptorImpl::Type::EMPTY || other == IndexDescriptorImpl::Type::EMPTY) {
        return;
    }
    schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
            accumulated == other,
            "Cannot {}: cannot combine a {} index with a {} index",
            options.name(),
            index_type_to_str(other),
            index_type_to_str(accumulated)
    );
}

// The index type and field count must match across every schema.
IndexDescriptorImpl combine_index_descriptors(
        std::span<const FrameSchema> schemas, const SchemaCombineOptions& options
) {
    auto result = schemas.front().stream_descriptor().index();
    for (const auto& schema : schemas.subspan(1)) {
        const auto& other = schema.stream_descriptor().index();
        check_index_types_combinable(result.type(), other.type(), options);
        schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                result.field_count() == other.field_count(),
                "Cannot {}: mismatching index field count, {} and {}",
                options.name(),
                result.field_count(),
                other.field_count()
        );
    }
    return result;
}

// Merge the required fields - the index levels, plus the value column for a Series - which are always the leading
// fields of the descriptor. Their names have already been canonicalized across all schemas.
void add_required_fields(
        StreamDescriptor& out, std::span<const FrameSchema> schemas, const RequiredFieldInfo& info,
        const SchemaCombineOptions& options
) {
    const auto required_fields = info.num_physical_required_columns();
    // Required fields can't use the MOST_PERMISSIVE type promotion policy,
    // because MOST_PERMISSIVE can break equality which is unacceptable for an index column.
    auto required_field_options = options;
    if (required_field_options.type_promotion == TypePromotionPolicy::MOST_PERMISSIVE) {
        required_field_options.type_promotion = TypePromotionPolicy::DYNAMIC;
    }
    // A position stays unset until a schema that has that field is reached
    // So e.g. if we're combining `Empty, Empty, Multiindex{"A", "B"}`. The fields for A and B will be set
    // on the 3rd iteration.
    std::vector<std::optional<FieldRef>> fields(required_fields);
    for (const auto& schema : schemas) {
        const auto& desc = schema.stream_descriptor();
        for (size_t idx = 0; idx < required_fields; ++idx) {
            const auto& field = desc.field(idx);
            auto& combined = fields[idx];
            if (!combined.has_value()) {
                combined = field.ref();
                continue;
            }
            internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                    combined->name() == field.name(),
                    "Required field {} was not canonicalized, {}",
                    idx,
                    names_differ(combined->name(), field.name())
            );
            combined->type_ = combine_field_type(combined->type(), field.type(), required_field_options, field.name());
        }
    }
    for (size_t idx = 0; idx < required_fields; ++idx) {
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                fields[idx].has_value(), "No schema described required field {} of {}", idx, fields.size()
        );
        out.add_scalar_field(fields[idx]->type().data_type(), fields[idx]->name());
    }
}

// The non-index columns of a schema, in descriptor order. A view rather than a copy.
auto data_columns(const FrameSchema& schema, const RequiredFieldInfo& info) {
    return schema.stream_descriptor().fields() | std::views::drop(info.num_physical_required_columns());
}

size_t data_column_count(const FrameSchema& schema, const RequiredFieldInfo& info) {
    return schema.stream_descriptor().field_count() - info.num_physical_required_columns();
}

// The non-index columns as an associative list, so that a union of two of them stays in descriptor order.
using DataColumns = std::vector<std::pair<std::string_view, TypeDescriptor>>;

DataColumns data_columns_of(const FrameSchema& schema, const RequiredFieldInfo& info) {
    auto columns = util::reserve_vector<DataColumns::value_type>(data_column_count(schema, info));
    for (const auto& field : data_columns(schema, info)) {
        columns.emplace_back(field.name(), field.type());
    }
    return columns;
}

// More detailed error message in case static schema recieves different number of columns.
// Lists the missing or new unexpected columns.
std::string data_column_differences(const FrameSchema& base, const FrameSchema& other, const RequiredFieldInfo& info) {
    // A wide symbol can disagree about hundreds of columns, and a message that long is unreadable and unloggable.
    constexpr size_t max_listed = 5;
    const auto names_of = [&info](const FrameSchema& schema) {
        std::set<std::string_view> names;
        for (const auto& field : data_columns(schema, info)) {
            names.emplace(field.name());
        }
        return names;
    };
    const auto base_names = names_of(base);
    const auto other_names = names_of(other);
    std::vector<std::string_view> missing;
    std::vector<std::string_view> unexpected;
    std::ranges::set_difference(base_names, other_names, std::back_inserter(missing));
    std::ranges::set_difference(other_names, base_names, std::back_inserter(unexpected));
    // The count goes in the message so that a truncated list still says how much work the disagreement is, rather
    // than leaving the reader to discover the rest five at a time.
    const auto listed = [max_listed](const std::vector<std::string_view>& names) {
        const auto shown = std::min(names.size(), max_listed);
        return fmt::format(
                "{} [{}{}]",
                names.size(),
                fmt::join(names.begin(), names.begin() + static_cast<std::ptrdiff_t>(shown), ", "),
                names.size() > shown ? ", etc." : ""
        );
    };
    return fmt::format("missing {}, unexpected {}", listed(missing), listed(unexpected));
}

// Every schema must carry the same non-index columns, in the same order.
void add_data_columns_static(
        StreamDescriptor& out, std::span<const FrameSchema> schemas, const RequiredFieldInfo& info,
        const SchemaCombineOptions& options
) {
    const auto& base = schemas.front();
    const auto column_count = data_column_count(base, info);
    const auto num_required_fields = info.num_physical_required_columns();
    auto types = util::reserve_vector<TypeDescriptor>(column_count);
    for (const auto& field : data_columns(base, info)) {
        types.emplace_back(field.type());
    }
    for (const auto& schema : schemas.subspan(1)) {
        if (data_column_count(schema, info) != column_count) {
            schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(
                    "Cannot {}: mismatching column count, {} against {}: {}",
                    options.name(),
                    column_count,
                    data_column_count(schema, info),
                    data_column_differences(base, schema, info)
            );
        }
        for (size_t idx = 0; idx < column_count; ++idx) {
            const auto name = base.stream_descriptor().field(idx + num_required_fields).name();
            const auto& field = schema.stream_descriptor().field(idx + num_required_fields);
            schema::check<ErrorCode::E_DESCRIPTOR_MISMATCH>(
                    name == field.name(),
                    "Cannot {}: mismatching column name at position {}, {}",
                    options.name(),
                    idx,
                    names_differ(name, field.name())
            );
            types[idx] = combine_field_type(types[idx], field.type(), options, name);
        }
    }
    for (size_t idx = 0; idx < column_count; ++idx) {
        out.add_scalar_field(types[idx].data_type(), base.stream_descriptor().field(idx + num_required_fields).name());
    }
}

// Keep only the columns present in every schema.
void add_data_columns_intersection(
        StreamDescriptor& out, std::span<const FrameSchema> schemas, const RequiredFieldInfo& info,
        const SchemaCombineOptions& options
) {
    const auto& base = schemas.front();
    // What every schema seen so far says about a column: the combined type, why the schemas disagreed about it, or
    // monostate once a schema turns up that does not have it at all. A column dropped for being absent stays dropped
    // even if the schemas disagreed about its type, because a type clash on a column not in the output is irrelevant.
    using Combined = std::variant<TypeDescriptor, Error, std::monostate>;
    ankerl::unordered_dense::map<std::string_view, Combined> columns_to_keep;
    for (const auto& field : data_columns(base, info)) {
        columns_to_keep.emplace(field.name(), field.type());
    }
    for (const auto& schema : schemas.subspan(1)) {
        util::for_each_key_union(
                data_columns_of(schema, info),
                columns_to_keep,
                [&](std::string_view name, const TypeDescriptor* current, Combined* to_keep) {
                    // An intersection only ever shrinks, so a column the accumulated set never had is not of interest.
                    if (to_keep == nullptr) {
                        return;
                    }
                    if (current == nullptr) {
                        *to_keep = std::monostate{};
                        return;
                    }
                    util::variant_match(
                            *to_keep,
                            [](const std::monostate&) {},
                            [](const Error&) {},
                            [&](const TypeDescriptor& kept) {
                                *to_keep = util::variant_match(
                                        try_combine_field_type(kept, *current, options, name),
                                        [](const auto& combined) { return Combined{combined}; }
                                );
                            }
                    );
                }
        );
    }
    // Everything retained was present in every schema, so emit it in the base schema's order.
    for (const auto& field : data_columns(base, info)) {
        const auto it = columns_to_keep.find(field.name());
        if (it == columns_to_keep.end()) {
            continue;
        }
        util::variant_match(
                it->second,
                [&](const TypeDescriptor& combined) { out.add_scalar_field(combined.data_type(), field.name()); },
                [](const Error& error) { schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(error); },
                [](const std::monostate&) {}
        );
    }
}

// Keep the union of the columns, in the order they are first seen.
void add_data_columns_union(
        StreamDescriptor& out, std::span<const FrameSchema> schemas, const RequiredFieldInfo& info,
        const SchemaCombineOptions& options
) {
    ankerl::unordered_dense::map<std::string_view, TypeDescriptor> columns_to_keep;
    // Maintain the order in which the columns first appeared across the schemas.
    std::vector<std::string_view> column_names_to_keep;
    for (const auto& schema : schemas) {
        for (const auto& field : data_columns(schema, info)) {
            if (const auto [it, inserted] = columns_to_keep.try_emplace(field.name(), field.type()); inserted) {
                column_names_to_keep.emplace_back(field.name());
            } else {
                it->second = combine_field_type(it->second, field.type(), options, field.name());
            }
        }
    }
    for (const auto name : column_names_to_keep) {
        out.add_scalar_field(columns_to_keep.at(name).data_type(), name);
    }
}

void add_data_columns(
        StreamDescriptor& out, std::span<const FrameSchema> schemas, const RequiredFieldInfo& info,
        const SchemaCombineOptions& options
) {
    // The three share only the per-schema column extraction, already factored into data_columns. Their control
    // flow differs enough - positional equality, erase-on-absent, insert-on-new - that merging them behind
    // flags reads worse than leaving them apart.
    switch (options.missing_column) {
    case MissingColumnPolicy::STRICT:
        add_data_columns_static(out, schemas, info, options);
        return;
    case MissingColumnPolicy::DROP:
        add_data_columns_intersection(out, schemas, info, options);
        return;
    case MissingColumnPolicy::KEEP:
        add_data_columns_union(out, schemas, info, options);
        return;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Normalization metadata
// ---------------------------------------------------------------------------------------------------------------------

bool operator==(
        const NormalizationMetadata_Pandas_ColumnName& lhs, const NormalizationMetadata_Pandas_ColumnName& rhs
) {
    return lhs.is_empty() == rhs.is_empty() && lhs.is_int() == rhs.is_int() && lhs.is_none() == rhs.is_none() &&
           lhs.original_name() == rhs.original_name();
}

void accumulate_norm_metadata_column_names(
        NormalizationMetadata_PandasDataFrame& accumulated, const NormalizationMetadata_PandasDataFrame& new_entry
) {
    accumulated.set_has_synthetic_columns(accumulated.has_synthetic_columns() && new_entry.has_synthetic_columns());
    auto* accumulated_col_names = accumulated.mutable_common()->mutable_col_names();
    for (auto& [col_name, col_name_info] : new_entry.common().col_names()) {
        if (const auto it = accumulated_col_names->find(col_name); it != accumulated_col_names->end()) {
            schema::check<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
                    it->second == col_name_info,
                    "Merging column name normalization for column: \"{}\" does not allow different ColumnName "
                    "settings for columns named the same way.",
                    col_name
            );
        }
    }
    accumulated_col_names->insert(new_entry.common().col_names().begin(), new_entry.common().col_names().end());
}

void accumulate_norm_metadata_column_names(NormalizationMetadata& accumulated, const NormalizationMetadata& new_entry) {
    if (accumulated.has_df()) {
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE,
                new_entry.has_df(),
                "Mismatching normalization metadata types in accumulation"
        );
        accumulate_norm_metadata_column_names(*accumulated.mutable_df(), new_entry.df());
    } else if (accumulated.has_series()) {
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE,
                new_entry.has_series(),
                "Mismatching normalization metadata types in accumulation"
        );
        accumulate_norm_metadata_column_names(*accumulated.mutable_series(), new_entry.series());
    }
}

bool has_arrow_or_pandas(const NormalizationMetadata& norm) {
    return norm.has_arrow() || pandas_common(norm) != nullptr;
}

// The kind of object named as the user knows it, rather than by the protobuf field the normalization metadata
// happens to store it under - "ndarray", not "np".
std::string_view input_type_name(const NormalizationMetadata& norm) {
    switch (norm.input_type_case()) {
    case NormalizationMetadata::kDf:
        return "DataFrame";
    case NormalizationMetadata::kSeries:
        return "Series";
    case NormalizationMetadata::kTs:
        return "TimeFrame";
    case NormalizationMetadata::kMsgPackFrame:
        return "pickled object";
    case NormalizationMetadata::kNp:
        return "ndarray";
    case NormalizationMetadata::kArrow:
        return "arrow table";
    case NormalizationMetadata::INPUT_TYPE_NOT_SET:
        break;
    }
    return "unset";
}

void check_same_input_type(
        const NormalizationMetadata& lhs, const NormalizationMetadata& rhs, const SchemaCombineOptions& options
) {
    if (lhs.input_type_case() == rhs.input_type_case()) {
        return;
    }
    // A Series beside a DataFrame is much the commonest of these, and worth naming as the user would.
    if ((lhs.has_series() && rhs.has_df()) || (lhs.has_df() && rhs.has_series())) {
        schema::raise<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
                "Cannot {}: a Series cannot be combined with a DataFrame", options.name()
        );
    }
    schema::raise<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
            "Cannot {}: differing normalization input types, {} and {}",
            options.name(),
            input_type_name(lhs),
            input_type_name(rhs)
    );
}

// How a timezone reads in an error message. A timezone that was never set is not the same as one set to the empty
// string, so the two have to look different.
std::string timezone_name(std::optional<std::string_view> timezone) {
    return timezone.has_value() ? fmt::format("'{}'", *timezone) : std::string{"unset"};
}

// Disagreeing timezones are not allowed for static schema.
// Otherwise are reconciled by treating the result as timezone naive.
void on_timezone_mismatch(
        const SchemaCombineOptions& options, std::string_view column, std::optional<std::string_view> accumulated,
        std::optional<std::string_view> other
) {
    schema::check<ErrorCode::E_DESCRIPTOR_MISMATCH>(
            options.type_promotion != TypePromotionPolicy::STATIC,
            "Cannot {}: timezones for column '{}' must match under static schema, {} against {}",
            options.name(),
            column,
            timezone_name(accumulated),
            timezone_name(other)
    );
}

// Only one side carries Arrow metadata for this column. Not allowed for static schema, if the other has a timezone.
void on_column_metadata_one_sided(
        const ArrowColumnMeta& column_meta, const SchemaCombineOptions& options, std::string_view column
) {
    if (options.type_promotion != TypePromotionPolicy::STATIC) {
        return;
    }
    if (column_meta.has_timezone()) {
        schema::raise<ErrorCode::E_DESCRIPTOR_MISMATCH>(
                "Cannot {}: only one side has timezone metadata for column '{}', which must match under static schema",
                options.name(),
                column
        );
    }
    // We explicitly allow has_string_format() to be combined with a missing column_meta.
    // It will just inherit the value already specified in metadata.
}

// The leading dimension of an ndarray is the row count, thus has to be combined when combining norm metadata.
NormalizationMetadata combine_ndarray_metadata(
        const NormalizationMetadata& accumulated, const NormalizationMetadata& other,
        const SchemaCombineOptions& options
) {
    schema::check<ErrorCode::E_UPDATE_NOT_SUPPORTED>(
            options.operation != UPDATE, "current normalization scheme doesn't allow update of ndarray"
    );
    const auto& accumulated_shape = accumulated.np().shape();
    const auto& other_shape = other.np().shape();
    schema::check<ErrorCode::E_WRONG_SHAPE>(
            !accumulated_shape.empty() && !other_shape.empty(),
            "Cannot {}: numpy array normalization metadata has an empty shape",
            options.name()
    );
    schema::check<ErrorCode::E_WRONG_SHAPE>(
            std::equal(
                    accumulated_shape.begin() + 1, accumulated_shape.end(), other_shape.begin() + 1, other_shape.end()
            ),
            "The appending NDArray must have the same shape as the existing (excl. the first dimension)"
    );
    auto res = accumulated;
    (*res.mutable_np()->mutable_shape())[0] = accumulated_shape[0] + other_shape[0];
    return res;
}

// Move one schema's column metadata with the descriptor field it describes. The later normalization metadata fold
// combines it with metadata from the corresponding fields of the other schemas.
void rename_column_metadata(Arrow& arrow, std::string_view from, const std::string& to) {
    if (from == to) {
        return;
    }
    auto& columns = *arrow.mutable_columns();
    const auto from_it = columns.find(std::string{from});
    if (from_it == columns.end()) {
        return;
    }
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            !columns.contains(to), "Cannot rename Arrow column metadata from '{}' to existing key '{}'", from, to
    );
    auto metadata = std::move(from_it->second);
    columns.erase(from_it);
    columns[to] = std::move(metadata);
}

NormalizationMetadata accumulate_pandas_and_pandas_norm(
        const NormalizationMetadata& accumulated, const NormalizationMetadata& other,
        const SchemaCombineOptions& options
);

NormalizationMetadata accumulate_arrow_and_arrow_norm(
        const NormalizationMetadata& accumulated, const NormalizationMetadata& other,
        const SchemaCombineOptions& options
) {
    auto res = accumulated;
    if (res.arrow().source_format() == proto::descriptors::NormalizationMetadata::Arrow::UNKNOWN_SOURCE_FORMAT) {
        res.mutable_arrow()->set_source_format(other.arrow().source_format());
    }
    // Per-column metadata is merged rather than taking only the base schema's, so that a column only a later
    // schema has keeps what that schema says about it. Presence is checked per column rather than by comparing
    // map sizes, so that a metadata field a future client adds does not make existing data un-appendable.
    auto& res_columns = *res.mutable_arrow()->mutable_columns();
    util::for_each_key_union(
            accumulated.arrow().columns(),
            other.arrow().columns(),
            [&](const std::string& column_name,
                const ArrowColumnMeta* accumulated_column,
                const ArrowColumnMeta* other_column) {
                if (accumulated_column == nullptr) {
                    on_column_metadata_one_sided(*other_column, options, column_name);
                    res_columns[column_name] = *other_column;
                    return;
                }
                if (other_column == nullptr) {
                    on_column_metadata_one_sided(*accumulated_column, options, column_name);
                    return;
                }
                // An absent timezone is not the same as an empty one, so compare presence as well as value.
                const auto timezone_of = [](const ArrowColumnMeta& column) {
                    return column.has_timezone() ? std::optional{std::string_view{column.timezone()}} : std::nullopt;
                };
                if (timezone_of(*accumulated_column) != timezone_of(*other_column)) {
                    on_timezone_mismatch(
                            options, column_name, timezone_of(*accumulated_column), timezone_of(*other_column)
                    );
                    // Present in both, so drop anything they disagree on, such as the timezone.
                    res_columns[column_name].clear_timezone();
                }
                if (other_column->has_string_format()) {
                    if (res_columns[column_name].has_string_format()) {
                        if (res_columns[column_name].string_format() != other_column->string_format()) {
                            // If we are mixing different string formats we always use large_string
                            res_columns[column_name].set_string_format(
                                    proto::descriptors::ArrowStringFormat::LARGE_STRING
                            );
                        }
                    } else {
                        // If only other has_string_format we inherit it.
                        res_columns[column_name].set_string_format(other_column->string_format());
                    }
                }
            }
    );
    // prepare_schemas gives every schema pandas metadata or none, so the two are always merged
    const auto accumulated_pandas = embedded_pandas(accumulated.arrow());
    const auto other_pandas = embedded_pandas(other.arrow());
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            accumulated_pandas.has_value() == other_pandas.has_value(),
            "Only one of two Arrow schemas being combined carries pandas metadata"
    );
    if (accumulated_pandas.has_value()) {
        embed_pandas(
                accumulate_pandas_and_pandas_norm(*accumulated_pandas, *other_pandas, options), *res.mutable_arrow()
        );
    }
    return res;
}

void accumulate_multi_index(
        PandasMultiIndex& res_index, const PandasMultiIndex& other_index, const SchemaCombineOptions& options
) {
    if (other_index.tz() != res_index.tz()) {
        on_timezone_mismatch(options, "Top level index", res_index.tz(), other_index.tz());
        res_index.clear_tz();
    }
    for (const auto& [idx, idx_timezone] : other_index.timezone()) {
        auto& res_timezone = (*res_index.mutable_timezone())[idx];
        if (res_timezone != idx_timezone) {
            on_timezone_mismatch(options, fmt::format("Index level {}", idx), res_timezone, idx_timezone);
            res_timezone = "";
        }
    }
}

void accumulate_index(PandasIndex& res_index, const PandasIndex& other_index, const SchemaCombineOptions& options) {
    if (other_index.tz() != res_index.tz() &&
        options.index_timezone_mismatch == IndexTimezoneMismatchPolicy::RAISE_OR_CLEAR) {
        on_timezone_mismatch(options, "Index", res_index.tz(), other_index.tz());
        res_index.clear_tz();
    }
    if (other_index.step() != res_index.step()) {
        // This case can only be reached for concat.
        // Update doesn't support range indices and append has special handling for range indices to make sure they
        // are aligned.
        util::check(
                options.operation == NormalizationOperation::CONCAT,
                "Encountered mismatched range indices for operation {} which should have been handled earlier.",
                options.name()
        );
        log::version().warn("Mismatching RangeIndexes being combined, setting to start=0, step=1");
        res_index.set_start(0);
        res_index.set_step(1);
    }
}

NormalizationMetadata accumulate_pandas_and_pandas_norm(
        const NormalizationMetadata& accumulated, const NormalizationMetadata& other,
        const SchemaCombineOptions& options
) {
    auto res = accumulated;
    auto* res_common = mutable_pandas_common(res);
    const auto& other_common = *pandas_common(other);

    if (res_common->has_multi_index()) {
        accumulate_multi_index(*res_common->mutable_multi_index(), other_common.multi_index(), options);
    } else {
        accumulate_index(*res_common->mutable_index(), other_common.index(), options);
    }
    accumulate_norm_metadata_column_names(res, other);
    return res;
}

// Pairwise merge of two normalization metadata objects: timezones, RangeIndex start/step, multi-index fields and
// per-column Arrow metadata. Required names have already been canonicalized.
NormalizationMetadata accumulate_norm_metadata(
        const NormalizationMetadata& accumulated, const NormalizationMetadata& other,
        const SchemaCombineOptions& options
) {
    const auto operation = options.name();
    schema::check<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
            !accumulated.has_msg_pack_frame() && !other.has_msg_pack_frame(),
            "Cannot {}: pickled data cannot be combined",
            operation
    );
    if (!has_arrow_or_pandas(accumulated) || !has_arrow_or_pandas(other)) {
        check_same_input_type(accumulated, other, options);
        if (accumulated.has_np()) {
            return combine_ndarray_metadata(accumulated, other, options);
        }
        // arrow_or_pandas are handled below and we raise for MsgPackFrame. This leaves only unset input types
        // used in C++ tests
        util::check(
                accumulated.input_type_case() == NormalizationMetadata::INPUT_TYPE_NOT_SET,
                "All cases apart from NdArray and unset should have been covered but got {}",
                input_type_name(accumulated)
        );
        return other;
    }

    // A mix of the two formats does not reach here: combine_norm_metadata describes every pandas schema in Arrow terms
    // before folding, when any schema is Arrow.
    if (accumulated.has_arrow() && other.has_arrow()) {
        return accumulate_arrow_and_arrow_norm(accumulated, other, options);
    }

    return accumulate_pandas_and_pandas_norm(accumulated, other, options);
}

struct PreparedSchemas {
    std::vector<FrameSchema> schemas;
    bool all_inferred_from_empty_pandas;
};

// Remove pandas schemas inferred from epty frame. Also if combining a mix of arrow and pandas, convert all schemas to
// an arrow with pandas norm metadata.
PreparedSchemas prepare_schemas(std::span<const FrameSchema> schemas) {
    // Schemas inferred from empty pandas dataframes can have:
    // - incorrect pandas index (pd.DataFrame({"col": []}) will have either a rowrange or datetime index depending on
    //   pandas version)
    // - incorrect column dtypes (pd.DataFrame({"col": []}) will have the "col" dtype be float64 or object depending on
    //   pandas version)
    // Thus we ignore their indices and column types when another schema is present. If all schemas are empty pandas,
    // the first one is retained. Respecting their dtypes would need changes similar to commit 31c096da4 from PR #3406.
    const bool all_inferred_from_empty_pandas =
            std::ranges::all_of(schemas, &FrameSchema::is_inferred_from_empty_pandas);
    std::vector<FrameSchema> prepared;
    if (all_inferred_from_empty_pandas) {
        prepared.emplace_back(schemas.front());
    } else {
        prepared = util::reserve_vector<FrameSchema>(schemas.size());
        std::ranges::copy_if(schemas, std::back_inserter(prepared), [](const FrameSchema& schema) {
            return !schema.is_inferred_from_empty_pandas();
        });
    }

    // With any Arrow in the mix, every pandas schema is converted to Arrow. With any pandas in it, every Arrow schema
    // gets pandas metadata derived from its own fields, so the fold always merges two pandas metadatas.
    const bool any_arrow =
            std::ranges::any_of(prepared, [](const FrameSchema& schema) { return schema.norm_metadata_.has_arrow(); });
    std::optional<NormalizationMetadata> pandas_shape;
    for (auto& schema : prepared) {
        if (any_arrow && is_pandas_convertible_to_arrow(schema.norm_metadata_)) {
            schema.norm_metadata_ = arrow_norm_from_pandas(schema.norm_metadata_, schema.stream_descriptor());
        }
        if (!pandas_shape.has_value() && schema.norm_metadata_.has_arrow()) {
            pandas_shape = embedded_pandas(schema.norm_metadata_.arrow());
        }
    }
    if (pandas_shape.has_value()) {
        for (auto& schema : prepared) {
            if (!schema.norm_metadata_.has_arrow()) {
                continue;
            }
            auto& arrow = *schema.norm_metadata_.mutable_arrow();
            if (!embedded_pandas(arrow).has_value()) {
                embed_pandas(derive_pandas_from_arrow(arrow, schema.stream_descriptor(), *pandas_shape), arrow);
            }
        }
    }
    return {std::move(prepared), all_inferred_from_empty_pandas};
}

bool is_unnamed(const PandasMultiIndex& multi_index, size_t position) {
    return std::ranges::find(multi_index.fake_field_pos(), static_cast<uint32_t>(position)) !=
           multi_index.fake_field_pos().end();
}

std::optional<NormalizationMetadata> pandas_metadata(const NormalizationMetadata& norm) {
    if (norm.has_arrow()) {
        return embedded_pandas(norm.arrow());
    }
    return is_pandas_convertible_to_arrow(norm) ? std::optional{norm} : std::nullopt;
}

// The descriptor field holding index level 0, if there is one.
std::optional<std::string_view> index_field_name(const FrameSchema& schema, const RequiredFieldInfo& info) {
    if (info.num_physical_indices == 0 || schema.stream_descriptor().field_count() == 0) {
        return std::nullopt;
    }
    return schema.stream_descriptor().field(0).name();
}

void add_normalization_name_mismatches(
        const FrameSchema& base_schema, const FrameSchema& other_schema, const RequiredFieldInfo& info,
        RequiredNameMismatches& mismatches
) {
    const auto& base = base_schema.norm_metadata_;
    const auto& other = other_schema.norm_metadata_;
    const auto* base_common = pandas_common(base);
    const auto* other_common = pandas_common(other);
    internal::check<ErrorCode::E_ASSERTION_FAILURE>(
            (base_common == nullptr) == (other_common == nullptr),
            "Only one of two schemas being inspected carries pandas metadata"
    );
    if (base_common == nullptr) {
        if (base.has_arrow() && other.has_arrow() &&
            base.arrow().polars_series_name() != other.arrow().polars_series_name()) {
            mismatches.add_series_name(
                    names_differ(base.arrow().polars_series_name(), other.arrow().polars_series_name())
            );
        }
        return;
    }

    const auto base_field = index_field_name(base_schema, info);
    const auto other_field = index_field_name(other_schema, info);
    if (info.has_multi_index) {
        if (const auto error = compare_pandas_names(
                    PandasName::of_multi_index_level_0(base_common->multi_index(), base_field),
                    PandasName::of_multi_index_level_0(other_common->multi_index(), other_field)
            )) {
            mismatches.add_index(0, true, *error);
        }
        for (size_t position = 1; position < info.num_physical_indices; ++position) {
            if (is_unnamed(base_common->multi_index(), position) != is_unnamed(other_common->multi_index(), position)) {
                mismatches.add_index(position, true, fmt::format("level {} is unnamed on one side only", position));
            }
        }
    } else if (const auto error = compare_pandas_names(
                       PandasName::of_index(base_common->index(), base_field),
                       PandasName::of_index(other_common->index(), other_field)
               )) {
        mismatches.add_index(0, false, *error);
    }

    if (info.has_series_value_column) {
        if (const auto error =
                    compare_pandas_names(PandasName::of_series(*base_common), PandasName::of_series(*other_common))) {
            mismatches.add_series_name(*error);
        }
    }
}

RequiredFieldsPlan required_fields_plan(std::span<const FrameSchema> schemas, const SchemaCombineOptions& options) {
    RequiredFieldsPlan plan{required_fields_info(schemas.front()), RequiredNameMismatches{options}};
    const auto& base = schemas.front();
    const auto base_pandas = pandas_metadata(base.norm_metadata_);
    for (const auto& other : schemas.subspan(1)) {
        const bool base_has_arrow_or_pandas = has_arrow_or_pandas(base.norm_metadata_);
        const bool other_has_arrow_or_pandas = has_arrow_or_pandas(other.norm_metadata_);
        if (!base_has_arrow_or_pandas || !other_has_arrow_or_pandas) {
            check_same_input_type(base.norm_metadata_, other.norm_metadata_, options);
            continue;
        }

        const auto other_pandas = pandas_metadata(other.norm_metadata_);
        internal::check<ErrorCode::E_ASSERTION_FAILURE>(
                base_pandas.has_value() == other_pandas.has_value(),
                "Only one of two schemas being planned carries pandas metadata"
        );
        if (base_pandas.has_value()) {
            check_same_input_type(*base_pandas, *other_pandas, options);
        }

        if (base.norm_metadata_.has_arrow() && other.norm_metadata_.has_arrow()) {
            schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                    base.norm_metadata_.arrow().has_index() == other.norm_metadata_.arrow().has_index(),
                    "Cannot {}: cannot combine indexed arrow data with unindexed arrow data",
                    options.name()
            );
            schema::check<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
                    base.norm_metadata_.arrow().one_dimensional() == other.norm_metadata_.arrow().one_dimensional(),
                    "Cannot {}: cannot combine single-array arrow data with multi-array arrow data",
                    options.name()
            );
        }

        const auto other_info = required_fields_info(other);
        schema::check<ErrorCode::E_INCOMPATIBLE_OBJECTS>(
                plan.info.has_series_value_column == other_info.has_series_value_column,
                "Cannot {}: a Series cannot be combined with a DataFrame",
                options.name()
        );
        schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                plan.info.has_multi_index == other_info.has_multi_index,
                "Cannot {}: cannot combine multi-indexed data with non-multi-indexed data",
                options.name()
        );
        if (base_pandas.has_value() && !plan.info.has_multi_index) {
            const auto& base_index = pandas_common(*base_pandas)->index();
            const auto& other_index = pandas_common(*other_pandas)->index();
            schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                    is_index_physically_stored(base_index, base.stream_descriptor().index().type()) ==
                            is_index_physically_stored(other_index, other.stream_descriptor().index().type()),
                    "Cannot {}: one index is a DatetimeIndex and the other is a RangeIndex",
                    options.name()
            );
        }
        schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                plan.info.num_physical_indices == other_info.num_physical_indices,
                "Cannot {}: schemas have different index level counts, {} and {}",
                options.name(),
                plan.info.num_physical_indices,
                other_info.num_physical_indices
        );
        add_normalization_name_mismatches(base, other, plan.info, plan.name_mismatches);
    }

    const auto required_fields = plan.info.num_physical_required_columns();
    for (const auto& schema : schemas) {
        schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                schema.stream_descriptor().field_count() >= required_fields,
                "Cannot {}: expected at least {} required fields, but received {}",
                options.name(),
                required_fields,
                schema.stream_descriptor().field_count()
        );
    }
    const auto& base_desc = base.stream_descriptor();
    for (const auto& other : schemas.subspan(1)) {
        for (size_t position = 0; position < required_fields; ++position) {
            const auto base_name = base_desc.field(position).name();
            const auto other_name = other.stream_descriptor().field(position).name();
            if (base_name == other_name) {
                continue;
            }
            const auto detail = names_differ(base_name, other_name);
            if (position < plan.info.num_physical_indices) {
                plan.name_mismatches.add_index(position, plan.info.has_multi_index, detail);
            } else {
                plan.name_mismatches.add_series_name(detail);
            }
        }
    }
    return plan;
}

std::string reconciled_required_name(size_t position, const RequiredFieldInfo& info) {
    if (position >= info.num_physical_indices) {
        return "0";
    }
    return position == 0 ? std::string{"index"} : fmt::format("__fkidx__{}", position);
}

// Apply the required-field plan to one schema before any metadata or fields are combined. Every source then describes
// corresponding required fields under the same name, so the ordinary folds also combine their column metadata.
void apply_required_fields_plan(FrameSchema& schema, const RequiredFieldsPlan& plan) {
    const auto& info = plan.info;
    const auto& mismatches = plan.name_mismatches;
    if (!mismatches.any()) {
        return;
    }

    const auto& desc = schema.stream_descriptor();
    auto renamed = std::make_shared<FieldCollection>(desc.field_count(), desc.fields().buffer().bytes());
    for (size_t position = 0; position < desc.field_count(); ++position) {
        const auto& field = desc.field(position);
        const bool is_index_level = position < info.num_physical_indices;
        const bool is_required = position < info.num_physical_required_columns();
        const bool should_rename =
                is_required && (is_index_level ? mismatches.index_at(position) : mismatches.series_name());
        if (!should_rename) {
            renamed->add_field(field.type(), field.name());
            continue;
        }
        const auto name = reconciled_required_name(position, info);
        renamed->add_field(field.type(), name);
        if (schema.norm_metadata_.has_arrow()) {
            rename_column_metadata(*schema.norm_metadata_.mutable_arrow(), field.name(), name);
        }
    }
    schema.mutable_stream_descriptor().set_fields(std::move(renamed));

    if (mismatches.series_name() && schema.norm_metadata_.has_arrow()) {
        schema.norm_metadata_.mutable_arrow()->clear_polars_series_name();
    }
    auto* common = mutable_pandas_common(schema.norm_metadata_);
    if (common == nullptr) {
        return;
    }
    if (info.has_multi_index && !mismatches.index_positions().empty()) {
        auto* multi_index = common->mutable_multi_index();
        std::set<uint32_t> unnamed{multi_index->fake_field_pos().begin(), multi_index->fake_field_pos().end()};
        for (const auto position : mismatches.index_positions()) {
            unnamed.insert(static_cast<uint32_t>(position));
        }
        multi_index->clear_fake_field_pos();
        for (const auto position : unnamed) {
            multi_index->add_fake_field_pos(position);
        }
        if (unnamed.contains(0)) {
            multi_index->set_name("index");
        }
    } else if (mismatches.index_at(0)) {
        auto* index = common->mutable_index();
        index->set_name("index");
        index->set_is_int(false);
        index->set_fake_name(true);
    }
    if (mismatches.series_name()) {
        common->set_name("");
        common->set_has_name(false);
    }
}

// Fold normalization metadata whose required names have already been canonicalized.
NormalizationMetadata combine_norm_metadata(std::span<const FrameSchema> schemas, const SchemaCombineOptions& options) {
    auto result = schemas.front().norm_metadata_;
    for (const auto& schema : schemas.subspan(1)) {
        result = accumulate_norm_metadata(result, schema.norm_metadata_, options);
    }
    return result;
}

// What is known about the sort order of every schema's data laid end to end.
SortedValue combine_sorted(std::span<const FrameSchema> schemas) {
    auto result = schemas.front().stream_descriptor().sorted();
    for (const auto& schema : schemas.subspan(1)) {
        result = deduce_sorted(result, schema.stream_descriptor().sorted());
    }
    return result;
}
} // namespace

void align_multi_index_names(
        const FrameSchema& existing, StreamDescriptor& incoming, NormalizationMetadata& incoming_norm
) {
    const auto info = required_fields_info(existing);
    // Pandas already stores its levels prefixed, and a schema with too few fields for the levels is left for
    // combine_schema to reject
    if (!info.has_multi_index || !incoming_norm.has_arrow() ||
        static_cast<size_t>(incoming.field_count()) < info.num_physical_indices) {
        return;
    }
    const auto levels = info.num_physical_indices;
    auto aligned = std::make_shared<FieldCollection>(incoming.field_count());
    bool renamed = false;
    for (size_t idx = 0; idx < static_cast<size_t>(incoming.field_count()); ++idx) {
        const auto& field = incoming.field(idx);
        // Level 0 is stored unprefixed, so there is nothing to align there
        const bool is_aligned_level = idx > 0 && idx < levels;
        auto name_with_prefix = stream::mangled_name(field.name());
        if (is_aligned_level && existing.stream_descriptor().field(idx).name() == name_with_prefix) {
            aligned->add_field(field.type(), name_with_prefix);
            // Arrow keys its column metadata by field name, so the timezone of a renamed level moves with it
            rename_column_metadata(*incoming_norm.mutable_arrow(), {std::string{field.name()}}, name_with_prefix);
            renamed = true;
        } else {
            aligned->add_field(field.type(), field.name());
        }
    }
    if (renamed) {
        incoming.set_fields(std::move(aligned));
    }
}

SortedValue deduce_sorted(SortedValue existing_frame, SortedValue input_frame) {
    constexpr auto UNKNOWN = SortedValue::UNKNOWN;
    constexpr auto ASCENDING = SortedValue::ASCENDING;
    constexpr auto DESCENDING = SortedValue::DESCENDING;
    constexpr auto UNSORTED = SortedValue::UNSORTED;

    SortedValue final_state;
    switch (existing_frame) {
    case UNKNOWN:
        final_state = input_frame == UNSORTED ? UNSORTED : UNKNOWN;
        break;
    case ASCENDING:
        if (input_frame == UNKNOWN) {
            final_state = UNKNOWN;
        } else if (input_frame != ASCENDING) {
            final_state = UNSORTED;
        } else {
            final_state = ASCENDING;
        }
        break;
    case DESCENDING:
        if (input_frame == UNKNOWN) {
            final_state = UNKNOWN;
        } else if (input_frame != DESCENDING) {
            final_state = UNSORTED;
        } else {
            final_state = DESCENDING;
        }
        break;
    default:
        final_state = UNSORTED;
        break;
    }
    return final_state;
}

FrameSchema combine_schema(std::span<const FrameSchema> schemas, const SchemaCombineOptions& options) {
    util::check(!schemas.empty(), "Cannot combine an empty list of schemas");

    auto prepared = prepare_schemas(schemas);
    auto required_fields = required_fields_plan(prepared.schemas, options);
    for (auto& schema : prepared.schemas) {
        apply_required_fields_plan(schema, required_fields);
    }
    schemas = prepared.schemas;

    auto norm = combine_norm_metadata(schemas, options);
    const auto& info = required_fields.info;

    StreamDescriptor out{options.stream_id.value_or(StreamId{}), combine_index_descriptors(schemas, options)};
    out.set_sorted(combine_sorted(schemas));
    add_required_fields(out, schemas, info, options);
    add_data_columns(out, schemas, info, options);
    if (norm.has_arrow()) {
        check_embedded_pandas_agrees(norm.arrow(), out);
    }
    return FrameSchema{std::move(out), std::move(norm), prepared.all_inferred_from_empty_pandas};
}

FrameSchema schema_from_tsd(const TimeseriesDescriptor& tsd) {
    return {tsd.as_stream_descriptor(), tsd.normalization(), tsd.total_rows() == 0};
}

FrameSchema schema_from_input_frame(const pipelines::InputFrame& frame) {
    // compute_desc_for_tsd rather than desc() because the result describes what will be stored, and an Arrow string
    // column holds 32 bit offsets in the frame but always 64 bit on disk.
    return {frame.compute_desc_for_tsd(), frame.norm_meta, frame.empty()};
}

TimeseriesDescriptor tsd_from_schema(FrameSchema&& schema, size_t total_rows, pipelines::InputFrame& frame) {
    auto [descriptor, norm_meta, _] = schema.release();
    descriptor.set_id(frame.desc().id());
    return make_timeseries_descriptor(
            total_rows, descriptor, norm_meta, std::move(frame.user_meta), std::nullopt, frame.bucketize_dynamic
    );
}

} // namespace arcticdb
