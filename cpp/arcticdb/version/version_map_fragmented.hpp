/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

/*
 * Experimental fragmented version map layouts. See
 * docs/claude/plans/version-map-fragmented-compaction-rfc/RFC.md.
 *
 * Markers live in the start/end index of a VERSION key, which every client reads but none interprets:
 * - start == n > 0: the key is a linked chunk holding n rows, followed by a pointer to the next older chunk. end is the
 *   number of chunks of the same size from this one to the oldest end of its run, which BINARY uses.
 * - start == end == VERSION_DIRECTORY_MARKER: the key is a directory. Its rows are tombstones followed by chunk
 *   keys, newest first. A chunk key's version_id is the newest version it holds and its start/end index is the
 *   creation_ts range of its index keys. Chunks referenced by a directory have no trailing pointer.
 */

#pragma once

#include <arcticdb/version/version_utils.hpp>
#include <arcticdb/stream/index_aggregator.hpp>
#include <arcticdb/storage/store.hpp>
#include <arcticdb/util/clock.hpp>
#include <functional>

namespace arcticdb {

static constexpr timestamp VERSION_DIRECTORY_MARKER = -1;

enum class SyntheticLayout : int { LEGACY = 0, LINKED = 1, DIRECTORY = 2 };

enum class FragmentedCompaction : int { CAPPED = 0, EXPONENTIAL = 1, BINARY = 2 };

inline bool is_version_directory_pointer(const AtomKey& key) {
    return key.type() == KeyType::VERSION && key.start_time() == VERSION_DIRECTORY_MARKER &&
           key.end_time() == VERSION_DIRECTORY_MARKER;
}

inline std::optional<uint64_t> linked_chunk_size(const AtomKey& key) {
    if (key.type() == KeyType::VERSION && key.start_time() > 0 && key.end_time() > 0)
        return static_cast<uint64_t>(key.start_time());
    return std::nullopt;
}

inline AtomKey make_version_key(
        const StreamId& stream_id, VersionId version_id, timestamp creation_ts, ContentHash content_hash,
        timestamp start, timestamp end
) {
    return atom_key_builder()
            .version_id(version_id)
            .creation_ts(creation_ts)
            .content_hash(content_hash)
            .start_index(NumericIndex{start})
            .end_index(NumericIndex{end})
            .build(stream_id, KeyType::VERSION);
}

inline AtomKey synthetic_index_key(
        const AtomKey& index_template, VersionId version_id, timestamp start_ts, timestamp step
) {
    return atom_key_builder()
            .version_id(version_id)
            .creation_ts(start_ts + static_cast<timestamp>(version_id) * step)
            .content_hash(index_template.content_hash() ^ (version_id * 0x9E3779B97F4A7C15ULL))
            .start_index(index_template.start_index())
            .end_index(index_template.end_index())
            .build(index_template.id(), index_template.type());
}

struct VersionSegmentRows {
    std::vector<AtomKey> rows;
    std::vector<AtomKey> version_keys;
};

inline VersionSegmentRows read_version_rows(const std::shared_ptr<Store>& store, const AtomKey& key) {
    auto [_, seg] = store->read_sync(key);
    VersionSegmentRows result;
    result.rows.reserve(seg.row_count());
    for (ssize_t row = 0; row < ssize_t(seg.row_count()); ++row) {
        auto row_key = stream::read_key_row(seg, row);
        if (row_key.type() == KeyType::VERSION)
            result.version_keys.emplace_back(std::move(row_key));
        else
            result.rows.emplace_back(std::move(row_key));
    }
    return result;
}

template<typename AddRows>
void write_version_segment(const std::shared_ptr<Store>& store, const AtomKey& key, AddRows&& add_rows) {
    SegmentInMemory segment;
    IndexAggregator<RowCountIndex> agg(key.id(), [&segment](SegmentInMemory&& seg) { segment = std::move(seg); });
    add_rows(agg);
    agg.finalize();
    store->update(key, std::move(segment), storage::UpdateOpts{true}).get();
}

inline void write_version_segment(
        const std::shared_ptr<Store>& store, const AtomKey& key, std::span<const AtomKey> rows,
        const std::optional<AtomKey>& next
) {
    write_version_segment(store, key, [&](auto& agg) {
        for (const auto& row : rows)
            agg.add_key(row);
        if (next)
            agg.add_key(*next);
    });
}

/*
 * Writes the chain for versions [0, num_versions) and points the ref key at it.
 * - chunk_sizes, oldest first, cover versions [0, sum(chunk_sizes)).
 * - Each remaining version gets its own uncompacted version key.
 * - LEGACY must have a single chunk, which then looks like the output of VersionMap::compact.
 */
inline AtomKey write_synthetic_version_chain(
        const std::shared_ptr<Store>& store, const AtomKey& index_template, uint64_t num_versions,
        const std::vector<uint64_t>& chunk_sizes, SyntheticLayout layout, timestamp start_ts, timestamp step
) {
    util::check(step >= 4, "Synthetic chain step must be at least 4ns");
    const auto& stream_id = index_template.id();
    const uint64_t num_compacted = std::accumulate(chunk_sizes.begin(), chunk_sizes.end(), uint64_t{0});
    util::check(num_compacted < num_versions, "Need at least one uncompacted version");
    util::check(layout != SyntheticLayout::LEGACY || chunk_sizes.size() <= 1, "LEGACY supports a single chunk");
    auto index_key = [&](VersionId v) { return synthetic_index_key(index_template, v, start_ts, step); };
    auto index_ts = [&](VersionId v) { return start_ts + static_cast<timestamp>(v) * step; };

    std::optional<AtomKey> tail;
    std::vector<AtomKey> directory_chunks;
    uint64_t lo = 0;
    uint64_t previous_size = 0;
    timestamp run = 0;
    for (const auto size : chunk_sizes) {
        run = size == previous_size ? run + 1 : 1;
        previous_size = size;
        const uint64_t hi = lo + size - 1;
        AtomKey chunk_key = [&] {
            switch (layout) {
            case SyntheticLayout::LEGACY:
                return make_version_key(stream_id, hi, index_ts(hi) + 1, hi ^ 0xC0FFEE, 0, 0);
            case SyntheticLayout::LINKED:
                return make_version_key(stream_id, hi, index_ts(hi) + 1, hi ^ 0xC0FFEE, timestamp(size), run);
            default:
                return make_version_key(stream_id, hi, index_ts(hi) + 1, hi ^ 0xC0FFEE, index_ts(lo), index_ts(hi));
            }
        }();
        const auto next = layout == SyntheticLayout::DIRECTORY ? std::nullopt : tail;
        write_version_segment(store, chunk_key, [&](auto& agg) {
            for (uint64_t v = hi + 1; v-- > lo;)
                agg.add_key(index_key(v));
            if (next)
                agg.add_key(*next);
        });
        if (layout == SyntheticLayout::DIRECTORY)
            directory_chunks.insert(directory_chunks.begin(), chunk_key);
        else
            tail = chunk_key;
        lo = hi + 1;
    }

    if (layout == SyntheticLayout::DIRECTORY && !directory_chunks.empty()) {
        const auto newest = lo - 1;
        auto directory_key = make_version_key(
                stream_id,
                newest,
                index_ts(newest) + 2,
                newest ^ 0xD1EC7,
                VERSION_DIRECTORY_MARKER,
                VERSION_DIRECTORY_MARKER
        );
        write_version_segment(store, directory_key, directory_chunks, std::nullopt);
        tail = directory_key;
    }

    for (uint64_t v = lo; v < num_versions; ++v) {
        const auto key = index_key(v);
        auto version_key = make_version_key(stream_id, v, index_ts(v) + 3, v ^ 0xBEEF, 0, 0);
        write_version_segment(store, version_key, std::span{&key, 1}, tail);
        tail = version_key;
    }

    const auto latest = index_key(num_versions - 1);
    const auto penultimate = num_versions > 1 ? std::make_optional(index_key(num_versions - 2)) : std::nullopt;
    write_symbol_ref(store, latest, penultimate, *tail);
    return *tail;
}

struct FragmentedCompactionStats {
    uint64_t keys_read = 0;
    uint64_t rows_read = 0;
    uint64_t rows_written = 0;
    uint64_t chunks_written = 0;
    uint64_t keys_deleted = 0;
};

/*
 * Compacts the keys between the second version key (P) and the first linked chunk.
 * - The head and P keep their identity, so concurrent writers are unaffected. P is rewritten in place to point at
 *   the new chunks.
 * - CAPPED (param = cap): merges into the newest chunk if it holds fewer than cap rows, then splits from the oldest
 *   end into chunks of at most cap rows. Full chunks are never read again.
 * - EXPONENTIAL (param = ratio): absorbs older chunks while they hold fewer than ratio times the merged rows, so
 *   chunk sizes grow at least geometrically towards the tail. A non-zero cap stops absorbing chunks of cap rows or
 *   more and splits the merged rows as CAPPED does.
 * - BINARY (param = base): chunks of base * 2^j rows, one or two per size. A full base piece leaves the mutable head
 *   chunk; when a size would hold three chunks its two oldest merge into one of the next size. A non-zero cap is the
 *   largest size, whose chunks never merge. Only the chunks being merged are read.
 * - A legacy compacted P (more than one index key) is split, which migrates the old layout.
 */
inline FragmentedCompactionStats compact_fragmented(
        const std::shared_ptr<Store>& store, const StreamId& stream_id, FragmentedCompaction strategy, uint64_t param,
        uint64_t cap, uint64_t min_uncompacted
) {
    FragmentedCompactionStats stats;
    const uint64_t split = strategy == FragmentedCompaction::CAPPED ? param : cap;
    VersionMapEntry ref_entry(stream_id);
    read_symbol_ref(store, stream_id, ref_entry);
    if (ref_entry.empty())
        return stats;

    auto read = [&](const AtomKey& key) {
        auto rows = read_version_rows(store, key);
        ++stats.keys_read;
        stats.rows_read += rows.rows.size() + rows.version_keys.size();
        util::check(rows.version_keys.size() <= 1, "compact_fragmented does not support directories");
        return rows;
    };
    auto next_of = [](const VersionSegmentRows& rows) {
        return rows.version_keys.empty() ? std::nullopt : std::make_optional(rows.version_keys.back());
    };

    const auto head_rows = read(*ref_entry.head_);
    const auto parent = next_of(head_rows);
    if (!parent || linked_chunk_size(*parent))
        return stats;
    auto parent_rows = read(*parent);

    // P keeps everything up to its first index key, the rest is merged.
    auto first_index = std::find_if(parent_rows.rows.begin(), parent_rows.rows.end(), [](const auto& k) {
        return is_index_key_type(k.type());
    });
    auto own_end = first_index == parent_rows.rows.end() ? first_index : std::next(first_index);
    const bool parent_is_legacy_chunk = own_end != parent_rows.rows.end();
    std::vector<AtomKey> parent_own(parent_rows.rows.begin(), own_end);
    std::vector<AtomKey> merged(own_end, parent_rows.rows.end());

    std::vector<VariantKey> to_delete;
    auto cursor = next_of(parent_rows);
    uint64_t uncompacted = 0;
    while (cursor && !linked_chunk_size(*cursor)) {
        auto rows = read(*cursor);
        to_delete.emplace_back(*cursor);
        ++uncompacted;
        merged.insert(merged.end(), rows.rows.begin(), rows.rows.end());
        cursor = next_of(rows);
    }
    if (uncompacted < min_uncompacted && !parent_is_legacy_chunk)
        return stats;

    auto absorb = [&](const AtomKey& chunk) {
        auto rows = read(chunk);
        to_delete.emplace_back(chunk);
        merged.insert(merged.end(), rows.rows.begin(), rows.rows.end());
        return next_of(rows);
    };
    // Chunk keys sit just below P in creation_ts, so the chain stays ordered by creation_ts.
    const auto salt = static_cast<ContentHash>(util::SysClock::nanos_since_epoch());
    const uint64_t piece_size = strategy == FragmentedCompaction::EXPONENTIAL ? (cap ? cap : merged.size() + 1) : param;
    timestamp creation_ts = parent->creation_ts() -
                            static_cast<timestamp>(64 * (merged.size() / std::max<uint64_t>(piece_size, 1) + 2));
    auto write_chunk = [&](std::span<const AtomKey> rows, const std::optional<AtomKey>& tail, timestamp run) {
        const auto newest = std::max_element(rows.begin(), rows.end(), [](const auto& l, const auto& r) {
                                return l.version_id() < r.version_id();
                            })->version_id();
        auto chunk_key = make_version_key(
                stream_id, newest, creation_ts++, salt ^ (newest * 31 + rows.size()), timestamp(rows.size()), run
        );
        write_version_segment(store, chunk_key, rows, tail);
        stats.rows_written += rows.size();
        ++stats.chunks_written;
        return chunk_key;
    };
    auto finish = [&](const std::optional<AtomKey>& tail) {
        write_version_segment(store, *parent, parent_own, tail);
        stats.keys_deleted = to_delete.size();
        store->remove_keys_sync(to_delete);
        return stats;
    };

    if (strategy == FragmentedCompaction::BINARY) {
        const uint64_t base = param;
        if (cursor && *linked_chunk_size(*cursor) < base)
            cursor = absorb(*cursor);
        std::function<AtomKey(std::span<const AtomKey>, std::optional<AtomKey>)> push =
                [&](std::span<const AtomKey> rows, std::optional<AtomKey> tail) -> AtomKey {
            timestamp run = 1;
            if (tail && *linked_chunk_size(*tail) == rows.size()) {
                if (tail->end_time() >= 2 && (cap == 0 || rows.size() < cap)) {
                    auto newer = read(*tail);
                    auto older_key = next_of(newer);
                    util::check(older_key && *linked_chunk_size(*older_key) == rows.size(), "Broken binary run");
                    auto older = read(*older_key);
                    to_delete.emplace_back(*tail);
                    to_delete.emplace_back(*older_key);
                    std::vector<AtomKey> both(std::move(newer.rows));
                    both.insert(both.end(), older.rows.begin(), older.rows.end());
                    tail = push(both, next_of(older));
                } else {
                    run = tail->end_time() + 1;
                }
            }
            return write_chunk(rows, tail, run);
        };
        // merged is newest first, so full base pieces leave from its oldest end.
        auto tail = cursor;
        size_t end = merged.size();
        for (; end >= base; end -= base)
            tail = push(std::span<const AtomKey>{merged}.subspan(end - base, base), tail);
        if (end > 0)
            tail = write_chunk(std::span<const AtomKey>{merged}.first(end), tail, 1);
        return finish(tail);
    }

    if (strategy == FragmentedCompaction::CAPPED) {
        if (cursor && *linked_chunk_size(*cursor) < param)
            cursor = absorb(*cursor);
    } else {
        while (cursor && *linked_chunk_size(*cursor) < param * merged.size() &&
               (split == 0 || *linked_chunk_size(*cursor) < split))
            cursor = absorb(*cursor);
    }

    std::vector<std::pair<size_t, size_t>> pieces; // [begin, end) into merged, oldest first
    if (split > 0) {
        size_t end = merged.size();
        while (end > 0) {
            const size_t begin = end > split ? end - split : 0;
            pieces.emplace_back(begin, end);
            end = begin;
        }
    } else if (!merged.empty()) {
        pieces.emplace_back(0, merged.size());
    }

    auto tail = cursor;
    for (const auto& [begin, end] : pieces)
        tail = write_chunk(std::span<const AtomKey>{merged}.subspan(begin, end - begin), tail, 1);
    return finish(tail);
}

/*
 * Loads from a directory segment, reading only the chunks the load strategy needs. Returns true if any newer chunk
 * was skipped, in which case the entry must not be cached.
 */
template<typename ContinueLoading>
bool load_from_version_directory(
        const std::shared_ptr<Store>& store, const SegmentInMemory& directory, VersionMapEntry& entry,
        const LoadStrategy& load_strategy, LoadProgress& load_progress, const std::optional<VersionId>& latest_version,
        ContinueLoading&& continue_loading
) {
    std::vector<AtomKey> chunks;
    for (ssize_t row = 0; row < ssize_t(directory.row_count()); ++row) {
        auto key = stream::read_key_row(directory, row);
        switch (key.type()) {
        case KeyType::TOMBSTONE:
            entry.try_set_tombstone(key);
            entry.keys_.emplace_back(key);
            break;
        case KeyType::TOMBSTONE_ALL:
            entry.try_set_tombstone_all(key);
            entry.keys_.emplace_back(key);
            break;
        case KeyType::VERSION:
            chunks.emplace_back(std::move(key));
            break;
        default:
            util::raise_rte("Unexpected key type in version directory: {}", key);
        }
    }

    std::optional<VersionId> target_version;
    if (load_strategy.load_until_version_) {
        if (*load_strategy.load_until_version_ >= 0)
            target_version = static_cast<VersionId>(*load_strategy.load_until_version_);
        else if (latest_version)
            target_version = get_version_id_negative_index(*latest_version, *load_strategy.load_until_version_);
    }
    const auto target_time = load_strategy.load_from_time_;

    bool skipped = false;
    for (size_t i = 0; i < chunks.size(); ++i) {
        const VersionId min_version = i + 1 < chunks.size() ? chunks[i + 1].version_id() + 1 : 0;
        const bool newer_than_target = (target_version && min_version > *target_version) ||
                                       (target_time && chunks[i].start_time() > *target_time);
        if (newer_than_target) {
            skipped = true;
            continue;
        }
        entry.keys_.emplace_back(chunks[i]);
        auto [_, seg] = store->read_sync(chunks[i]);
        read_segment_with_keys(seg, entry, load_progress);
        load_progress.is_earliest_version_loaded = i + 1 == chunks.size();
        if (!continue_loading())
            break;
    }
    if (chunks.empty())
        load_progress.is_earliest_version_loaded = true;
    return skipped;
}

} // namespace arcticdb
