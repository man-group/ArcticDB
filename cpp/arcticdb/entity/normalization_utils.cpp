/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <google/protobuf/util/message_differencer.h>

#include <arcticdb/entity/normalization_utils.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/util/pb_util.hpp>
#undef GetMessage // defined as GetMessageA on Windows

namespace arcticdb {
using namespace proto::descriptors;

namespace {
template<typename InnerFunction, typename FieldType = google::protobuf::FieldDescriptor*>
auto get_pandas_common_via_reflection(
        proto::descriptors::NormalizationMetadata norm_meta, InnerFunction&& inner_function
) -> decltype(inner_function(norm_meta, std::declval<FieldType>(), std::declval<FieldType>())) {
    try {
        if (norm_meta.input_type_case() != proto::descriptors::NormalizationMetadata::INPUT_TYPE_NOT_SET) {
            if (auto one_of =
                        proto::descriptors::NormalizationMetadata::descriptor()->field(norm_meta.input_type_case());
                one_of) {
                log::storage().info(
                        "Inefficient NormalizationMetadata.input_type.{} access via reflection", one_of->name()
                );
                if (auto msg_type = one_of->message_type(); msg_type) {
                    if (auto common_field = msg_type->FindFieldByName("common"); common_field) {
                        normalization::check<ErrorCode::E_UNIMPLEMENTED_INPUT_TYPE>(
                                common_field->message_type() ==
                                        proto::descriptors::NormalizationMetadata::Pandas::descriptor(),
                                "{}.common must be Pandas",
                                one_of->name()
                        );
                        return std::forward<InnerFunction>(inner_function)(norm_meta, one_of, common_field);
                    }
                }
            }
        }
    } catch (const std::exception& e) {
        log::storage().info("pandas_common() reflection exception: {}", e.what());
    }
    log::storage().warn("New NormalizationMetadata.input_type access failure. Cannot check.");
    return nullptr;
}
} // namespace

const NormalizationMetadata_Pandas* embedded_pandas_common(
        const proto::descriptors::NormalizationMetadata_Arrow& arrow_meta
) {
    using Arrow = proto::descriptors::NormalizationMetadata_Arrow;
    switch (arrow_meta.pandas_input_type_case()) {
    case Arrow::kDf:
        return &arrow_meta.df().common();
    case Arrow::kSeries:
        return &arrow_meta.series().common();
    case Arrow::kTs:
        return &arrow_meta.ts().common();
    case Arrow::PANDAS_INPUT_TYPE_NOT_SET:
        return nullptr;
    }
    return nullptr;
}

NormalizationMetadata_Pandas* mutable_embedded_pandas_common(proto::descriptors::NormalizationMetadata_Arrow& arrow_meta
) {
    using Arrow = proto::descriptors::NormalizationMetadata_Arrow;
    switch (arrow_meta.pandas_input_type_case()) {
    case Arrow::kDf:
        return arrow_meta.mutable_df()->mutable_common();
    case Arrow::kSeries:
        return arrow_meta.mutable_series()->mutable_common();
    case Arrow::kTs:
        return arrow_meta.mutable_ts()->mutable_common();
    case Arrow::PANDAS_INPUT_TYPE_NOT_SET:
        return nullptr;
    }
    return nullptr;
}

bool is_pandas_input_type(const proto::descriptors::NormalizationMetadata& norm_meta) {
    switch (norm_meta.input_type_case()) {
    case proto::descriptors::NormalizationMetadata::kDf:
    case proto::descriptors::NormalizationMetadata::kSeries:
    case proto::descriptors::NormalizationMetadata::kTs:
        return true;
    case proto::descriptors::NormalizationMetadata::INPUT_TYPE_NOT_SET:
    case proto::descriptors::NormalizationMetadata::kMsgPackFrame:
    case proto::descriptors::NormalizationMetadata::kNp:
    case proto::descriptors::NormalizationMetadata::kArrow:
        return false;
    default:
        // An input type this build does not know about is pandas if it has a Pandas common submessage
        return pandas_common(norm_meta) != nullptr;
    }
}

const NormalizationMetadata_Pandas* pandas_common(const proto::descriptors::NormalizationMetadata& norm_meta) {
    using Pandas = const arcticdb::proto::descriptors::NormalizationMetadata_Pandas;
    switch (norm_meta.input_type_case()) {
    case proto::descriptors::NormalizationMetadata::kDf:
        return &norm_meta.df().common();
    case proto::descriptors::NormalizationMetadata::kSeries:
        return &norm_meta.series().common();
    case proto::descriptors::NormalizationMetadata::kTs:
        return &norm_meta.ts().common();
    case proto::descriptors::NormalizationMetadata::kArrow:
        return embedded_pandas_common(norm_meta.arrow());
    case proto::descriptors::NormalizationMetadata::INPUT_TYPE_NOT_SET:
    case proto::descriptors::NormalizationMetadata::kMsgPackFrame:
    case proto::descriptors::NormalizationMetadata::kNp:
        return nullptr;
    default:
        return get_pandas_common_via_reflection(norm_meta, [](auto& norm_meta, auto one_of, auto common_field) {
            auto& one_of_msg = norm_meta.GetReflection()->GetMessage(norm_meta, one_of);
            auto& common_msg = one_of_msg.GetReflection()->GetMessage(one_of_msg, common_field);
            return reinterpret_cast<Pandas*>(const_cast<::google::protobuf::Message*>(&common_msg));
        });
    }
}

NormalizationMetadata_Pandas* mutable_pandas_common(proto::descriptors::NormalizationMetadata& norm_meta) {
    using Pandas = arcticdb::proto::descriptors::NormalizationMetadata_Pandas;
    switch (norm_meta.input_type_case()) {
    case proto::descriptors::NormalizationMetadata::kDf:
        return norm_meta.mutable_df()->mutable_common();
    case proto::descriptors::NormalizationMetadata::kSeries:
        return norm_meta.mutable_series()->mutable_common();
    case proto::descriptors::NormalizationMetadata::kTs:
        return norm_meta.mutable_ts()->mutable_common();
    case proto::descriptors::NormalizationMetadata::kArrow:
        return mutable_embedded_pandas_common(*norm_meta.mutable_arrow());
    case proto::descriptors::NormalizationMetadata::INPUT_TYPE_NOT_SET:
    case proto::descriptors::NormalizationMetadata::kMsgPackFrame:
    case proto::descriptors::NormalizationMetadata::kNp:
        return nullptr;
    default:
        return get_pandas_common_via_reflection(norm_meta, [](auto& norm_meta, auto one_of, auto common_field) {
            auto& one_of_msg = norm_meta.GetReflection()->GetMessage(norm_meta, one_of);
            auto& common_msg = one_of_msg.GetReflection()->GetMessage(one_of_msg, common_field);
            return reinterpret_cast<Pandas*>(const_cast<::google::protobuf::Message*>(&common_msg));
        });
    }
}

// Between versions 6.18.1 and 7.0.0 arcticdb had a bug where `is_physically_stored` could be False for a TIMESERIES
// index. We still need the `is_physically_stored` metadata to differentiate between an Int64Index and RowRangeIndex.
bool is_index_physically_stored(const NormalizationMetadata_PandasIndex& index, IndexDescriptor::Type index_type) {
    return index_type == IndexDescriptor::Type::TIMESTAMP || index.is_physically_stored();
}

void update_rowrange_norm_for_append(
        proto::descriptors::NormalizationMetadata& old_norm, proto::descriptors::NormalizationMetadata& new_norm,
        size_t old_length
) {
    auto* old_pandas = mutable_pandas_common(old_norm);
    auto* new_pandas = mutable_pandas_common(new_norm);
    if (old_pandas == nullptr || new_pandas == nullptr) {
        return;
    }
    constexpr auto error_suffix =
            " the existing version. Please convert both to use Int64Index if you need this to work.";

    const auto* old_index = old_pandas->has_index() ? &old_pandas->index() : nullptr;
    const auto* new_index = new_pandas->has_index() ? &new_pandas->index() : nullptr;
    if (old_index) {
        util::check(new_index != nullptr, "New index is null in normalization checks");
        schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                old_index->is_physically_stored() == new_index->is_physically_stored(),
                "The argument uses a {} index which is incompatible with {}",
                new_index->is_physically_stored() ? "non-range" : "range-style",
                error_suffix
        );

        if (!old_index->is_physically_stored()) {
            // A step of 0 can happen with:
            // - data written before Nov 2020 which didn't have the step protobuf field
            // - data appended by versions [6.18.1, 7.0.0) to an empty frame
            // In both cases we accept the new_index step.
            if (old_index->step() == 0) {
                old_pandas->mutable_index()->set_step(new_index->step());
            }
            schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                    old_index->step() == new_index->step(),
                    "The new argument has a different RangeIndex step from {}",
                    error_suffix
            );

            size_t new_start = new_index->start();
            auto stop = old_index->start() + old_length * old_index->step();
            schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
                    new_start == stop || (new_start == 0 && new_index->step() == 1),
                    "The appending data has a RangeIndex.start={} that is not contiguous with the "
                    "stop ({}) of {}",
                    new_start,
                    stop,
                    error_suffix
            );

            new_pandas->mutable_index()->set_start(old_index->start());
        }
        return;
    }

    // MultiIndex first-level values are physically stored, so the single-level RangeIndex path above
    // never runs. When the first level was written as a RangeIndex, start/step are recorded on the
    // MultiIndex metadata and the same continuity checks apply. Incoming Int64Index first levels
    // (step == 0) remain unrestricted, including data read back from a RangeIndex MultiIndex.
    if (!old_pandas->has_multi_index() || !new_pandas->has_multi_index()) {
        return;
    }
    const auto& old_multi_index = old_pandas->multi_index();
    const auto& new_multi_index = new_pandas->multi_index();
    if (new_multi_index.step() == 0 || old_multi_index.step() == 0) {
        return;
    }
    schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
            old_multi_index.step() == new_multi_index.step(),
            "The new argument has a different RangeIndex step from {}",
            error_suffix
    );

    size_t new_start = new_multi_index.start();
    auto stop = old_multi_index.start() + old_length * old_multi_index.step();
    schema::check<ErrorCode::E_INCOMPATIBLE_INDEX>(
            new_start == stop || (new_start == 0 && new_multi_index.step() == 1),
            "The appending data has a RangeIndex.start={} that is not contiguous with the "
            "stop ({}) of {}",
            new_start,
            stop,
            error_suffix
    );

    new_pandas->mutable_multi_index()->set_start(old_multi_index.start());
}

} // namespace arcticdb
