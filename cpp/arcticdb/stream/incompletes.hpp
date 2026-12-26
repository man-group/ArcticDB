/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/entity/stage_result.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/atom_key.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/pipeline/query_range.hpp>
#include <arcticdb/stream/stream_source.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/pipeline/input_frame.hpp>
#include <arcticdb/pipeline/write_options.hpp>
#include <string>

namespace arcticdb::pipelines {
struct ReadQuery;
struct PipelineContext;
} // namespace arcticdb::pipelines

namespace arcticdb {

using CompactionError = std::vector<storage::KeyNotFoundInStageResultInfo>;

struct AppendMapEntry {
    AppendMapEntry() = default;

    arcticdb::pipelines::SliceAndKey slice_and_key_;
    std::optional<arcticdb::entity::AtomKey> next_key_;
    uint64_t total_rows_ = 0;
    // The normalization metadata the key was written with, decoded from its header without reading any column data.
    // Empty for anything the tick collector staged, which writes none.
    arcticdb::proto::descriptors::NormalizationMetadata norm_meta_;

    const arcticdb::entity::StreamDescriptor& descriptor() const { return *slice_and_key_.slice_.desc(); }

    arcticdb::entity::StreamDescriptor& descriptor() { return *slice_and_key_.slice_.desc(); }

    [[nodiscard]] bool empty() const { return slice_and_key_.slice_.rows().diff() == 0; }

    const arcticdb::pipelines::FrameSlice& slice() const { return slice_and_key_.slice_; }

    const arcticdb::entity::AtomKey& key() const { return slice_and_key_.key(); }

    friend bool operator<(const AppendMapEntry& l, const AppendMapEntry& r) {
        const auto& right_key = r.key();
        const auto& left_key = l.key();
        if (left_key.start_index() == right_key.start_index())
            return left_key.end_index() < right_key.end_index();

        return left_key.start_index() < right_key.start_index();
    }
};

AppendMapEntry append_map_entry_from_key(
        const std::shared_ptr<arcticdb::stream::StreamSource>& store, const arcticdb::entity::AtomKey& key,
        bool load_data
);

void fix_slice_rowcounts(std::vector<AppendMapEntry>& entries, size_t complete_rowcount);

struct CompactIncompleteParameters {
    bool prune_previous_versions_;
    bool append_;
    bool convert_int_to_float_;
    // How staged segments are found. True lists every APPEND_DATA key of the symbol, including stage() writes.
    // False follows the linked list of incomplete segments from the APPEND_REF head, which only tick streaming writes.
    // False also keeps the pre-7.0.0 rule of not rejecting a mismatched index timezone.
    bool via_iteration_;
    bool sparsify_;
    bool validate_index_{true}; // Default value as unused in sort_merge
    bool delete_staged_data_on_failure_{false};

    // If provided, compact only keys contained in these stage results. Otherwise compact everything.
    std::optional<std::vector<StageResult>> stage_results;
};

struct ReadIncompletesFlags {
    bool convert_int_to_float{false};
    // How staged segments are found. True lists every APPEND_DATA key of the symbol, including stage() writes.
    // False follows the linked list of incomplete segments from the APPEND_REF head, which only tick streaming writes.
    // False also keeps the pre-7.0.0 rule of not rejecting a mismatched index timezone.
    bool via_iteration{false};
    bool sparsify{false};
    bool dynamic_schema{false};
    bool has_active_version{false};
};

struct WriteIncompleteOptions {
    const bool validate_index;
    const WriteOptions write_options;
    const bool sort_on_index;
    const std::optional<std::vector<std::string>> sort_columns;
};

std::pair<std::optional<entity::AtomKey>, size_t> read_head(
        const std::shared_ptr<stream::StreamSource>& store, StreamId stream_id
);

std::set<StreamId> get_incomplete_refs(const std::shared_ptr<Store>& store);

std::set<StreamId> get_incomplete_symbols(const std::shared_ptr<Store>& store);

std::set<StreamId> get_active_incomplete_refs(const std::shared_ptr<Store>& store);

std::vector<AppendMapEntry> get_incomplete(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, const std::optional<IndexRange>& range,
        uint64_t last_row, bool via_iteration, bool load_data
);

void remove_incomplete_segments(const std::shared_ptr<Store>& store, const StreamId& stream_id);

void remove_incomplete_segments(
        const std::shared_ptr<Store>& store, const std::unordered_set<StreamId>& sids, const std::string& common_prefix
);

/**
 * Returns the number of rows loaded and the last loaded key from the append_data chain.
 *
 * @param load_up_to Optional key to limit loading. If specified, only entries up to (but not including) this key are
 * loaded
 * @return A pair containing:
 *         - uint64_t: Total number of rows of loaded entries.
 *         - std::optional<AtomKey>: The top key of the append_data chain that was counted, or nullopt if no rows were
 * counted
 */
std::pair<uint64_t, std::optional<AtomKey>> total_rows_up_to(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::optional<AtomKey>& load_up_to = std::nullopt
);

/**
 * Loads entries from the append_data chain.
 *
 * @param load_data If true, loads the segment data; if false, loads only metadata
 * @param load_up_to Optional key to limit loading. If specified, only entries up to (but not including) this key are
 * loaded
 */
std::vector<AppendMapEntry> load_via_list(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, bool load_data,
        const std::optional<AtomKey>& load_up_to = std::nullopt
);

std::vector<AtomKey> write_parallel_impl(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::shared_ptr<pipelines::InputFrame>& frame, const WriteIncompleteOptions& options
);

void write_head(const std::shared_ptr<Store>& store, const AtomKey& next_key, size_t total_rows);

// Used by tick collector. Maintains a linked list of append_data keys
void append_incomplete_segment(const std::shared_ptr<Store>& store, const StreamId& stream_id, SegmentInMemory&& seg);

// Allows simulating tick collector appends from python. Not used by user facing APIs
void append_incomplete(
        const std::shared_ptr<Store>& store, const StreamId& stream_id,
        const std::shared_ptr<pipelines::InputFrame>& frame, bool validate_index
);

SegmentInMemory incomplete_segment_from_frame(
        const std::shared_ptr<pipelines::InputFrame>& frame, std::optional<entity::AtomKey>&& next_key,
        bool sparsify_floats, CopyMode copy_mode = CopyMode::IF_NEEDED
);

std::optional<int64_t> latest_incomplete_timestamp(const std::shared_ptr<Store>& store, const StreamId& stream_id);

std::vector<VariantKey> read_incomplete_keys_for_symbol(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, bool via_iteration
);

// Delete exactly the APPEND_DATA keys named by these stage results. Missing keys are ignored
void delete_incomplete_keys_for_stage_results(
        const std::shared_ptr<Store>& store, const std::vector<StageResult>& stage_results
);

/**
 * Load incomplete segments based on the provided stage results.
 *
 * Throws if any of the stage results refer to segments that no longer exist (for example, because they have already
 * been finalised).
 */
std::variant<std::vector<AppendMapEntry>, CompactionError> get_incomplete_segments_using_stage_results(
        const std::shared_ptr<Store>& store, const std::shared_ptr<pipelines::PipelineContext>& pipeline_context,
        const std::vector<StageResult>& stage_results, const pipelines::ReadQuery& read_query,
        const ReadIncompletesFlags& flags, bool load_data
);

} // namespace arcticdb

namespace fmt {
template<>
struct formatter<arcticdb::CompactIncompleteParameters> {
    template<typename ParseContext>
    constexpr auto parse(ParseContext& ctx) {
        return ctx.begin();
    }

    template<typename FormatContext>
    auto format(const arcticdb::CompactIncompleteParameters& params, FormatContext& ctx) const {
        return fmt::format_to(
                ctx.out(),
                "CompactIncompleteOptions append={} convert_int_to_float={}, deleted_staged_data_on_failure={}, "
                "prune_previous_versions={}, sparsify={}, validate_index={}, via_iteration={}, stage_results={}",
                params.append_,
                params.convert_int_to_float_,
                params.delete_staged_data_on_failure_,
                params.prune_previous_versions_,
                params.sparsify_,
                params.validate_index_,
                params.via_iteration_,
                params.stage_results ? "present" : "absent"
        );
    }
};
} // namespace fmt
