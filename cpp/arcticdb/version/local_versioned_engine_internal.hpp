/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <span>
#include <string_view>
#include <unordered_set>
#include <variant>
#include <vector>

#include <fmt/ranges.h>
#include <folly/Try.h>
#include <folly/container/Enumerate.h>

#include <arcticdb/version/local_versioned_engine.hpp>
#include <arcticdb/entity/data_error.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/pipeline/version_query.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/util/error_code.hpp>
#include <arcticdb/util/exception_utils.hpp>
#include <arcticdb/util/preconditions.hpp>

namespace arcticdb::version_store {

inline void check_for_duplicated_symbols(const std::vector<StreamId>& stream_ids, std::string_view method) {
    std::unordered_set<StreamId> unique_stream_ids;
    std::vector<StreamId> non_unique_stream_ids;
    unique_stream_ids.reserve(stream_ids.size());
    for (const auto& stream_id : stream_ids) {
        if (!unique_stream_ids.emplace(stream_id).second) {
            non_unique_stream_ids.emplace_back(stream_id);
        }
    }
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            non_unique_stream_ids.empty(),
            "Duplicate symbols in {} request. Symbols submitted more than once [{}]",
            method,
            fmt::join(non_unique_stream_ids, ",")
    );
}

struct TransformBatchResultsFlags {
    /// If true processing of batch results will throw exception on the first error it observes and stop processing
    /// further results (V1 Library API behavior)
    /// If false it will create a DataError recording the exception information and continue processing further results
    /// (V2 Library API behavior)
    bool throw_on_error_{false};
    /// Applies only if TransformBatchResultsFlags::throw_on_error_ is true
    /// For historical reasons batch reading of metadata in V1 Library API does not throw when the symbol version is
    /// missing even if throw on error is true. Every other operation must throw in this case.
    bool throw_on_missing_symbol_{true};
    /// Used by batch read and batch append in order to preserve the API. For historical reasons batch_read converts
    /// ErrorCategory::MISSING_DATA to ErrorCode::E_KEY_NOT_FOUND
    bool convert_no_data_found_to_key_not_found_{false};
};

/// Used by batch_[append/update/read/append] methods to process the individual results of a batch query.
/// @param stream_ids i-th element of stream_ids corresponds to i-th element of batch_request_versions
/// @param flags Flags that control the exception handling on batch operations
/// @param version_queries i-th element corresponds to the i-th element of batch_request_versions. Use to record the
///     version query in the DataError for a batch read request
template<typename ResultValueType>
inline std::vector<std::variant<ResultValueType, entity::DataError>> transform_batch_items_or_throw(
        std::vector<folly::Try<ResultValueType>>&& batch_request_versions, std::span<const StreamId> stream_ids,
        TransformBatchResultsFlags flags, std::span<const pipelines::VersionQuery> version_queries = {}
) {
    std::vector<std::variant<ResultValueType, entity::DataError>> result;
    result.reserve(batch_request_versions.size());
    for (auto&& [idx, version_or_exception] : folly::enumerate(batch_request_versions)) {
        if (version_or_exception.hasValue()) {
            result.emplace_back(std::move(version_or_exception.value()));
        } else {
            auto exception = version_or_exception.exception();
            const bool is_missing_version_exception = exception.template is_compatible_with<NoSuchVersionException>();
            const bool throw_on_missing_symbol = (is_missing_version_exception && flags.throw_on_missing_symbol_);
            if (flags.throw_on_error_ && (!is_missing_version_exception || throw_on_missing_symbol)) {
                if (flags.convert_no_data_found_to_key_not_found_ &&
                    exception.template is_compatible_with<storage::NoDataFoundException>()) {
                    throw storage::KeyNotFoundException(exception.what().toStdString());
                } else {
                    version_or_exception.throwUnlessValue();
                }
            } else {
                entity::DataError data_error =
                        version_queries.empty()
                                ? entity::DataError(stream_ids[idx], exception.what().toStdString())
                                : entity::DataError(
                                          stream_ids[idx], exception.what().toStdString(), version_queries[idx].content_
                                  );
                // SymbolNotFoundException currently only raised by compact_data_batch, for consistency with other batch
                // methods, set the error code to E_NO_SUCH_VERSION
                if (is_compatible_with_any<NoSuchVersionException, SymbolNotFoundException>(exception)) {
                    data_error.set_error_code(ErrorCode::E_NO_SUCH_VERSION);
                } else if (exception.template is_compatible_with<storage::KeyNotFoundException>() ||
                           (flags.convert_no_data_found_to_key_not_found_ &&
                            exception.template is_compatible_with<storage::NoDataFoundException>())) {
                    data_error.set_error_code(ErrorCode::E_KEY_NOT_FOUND);
                } else if (exception.template is_compatible_with<RecursivelyNormalizedDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_RECURSIVE_NORMALIZED_DATA);
                } else if (exception.template is_compatible_with<PickledDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_PICKLED_DATA);
                } else if (exception.template is_compatible_with<NumpyArrayDataException>()) {
                    data_error.set_error_code(ErrorCode::E_OPERATION_NOT_SUPPORTED_WITH_NUMPY_ARRAY);
                }
                result.emplace_back(std::move(data_error));
            }
        }
    }
    return result;
}

} // namespace arcticdb::version_store
