#include <arcticdb/version/version_tasks.hpp>
#include <arcticdb/async/task_scheduler.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/version/version_functions.hpp>

namespace arcticdb {

folly::Future<std::pair<VersionedItem, TimeseriesDescriptor>> AsyncRestoreVersionTask::operator()() {
    using namespace arcticdb::pipelines;
    auto [index_segment_reader, slice_and_keys] = index::read_index_to_vector(store_, index_key_);

    if (maybe_prev_ && !maybe_prev_->deleted && maybe_prev_->key.version_id() == index_key_.version_id()) {
        folly::Promise<std::pair<VersionedItem, TimeseriesDescriptor>> promise;
        auto future = promise.getFuture();
        promise.setTry(folly::Try(std::make_pair(VersionedItem{index_key_}, index_segment_reader.tsd())));
        return future;
    }

    auto tsd = std::make_shared<TimeseriesDescriptor>(index_segment_reader.tsd().clone());
    auto sk = std::make_shared<std::vector<SliceAndKey>>(std::move(slice_and_keys));
    auto version_id = get_next_version_from_key(maybe_prev_->key);
    std::vector<folly::Future<VariantKey>> fut_keys;
    for (const auto& slice_and_key : *sk)
        fut_keys.emplace_back(store_->copy(slice_and_key.key().type(), stream_id_, version_id, slice_and_key.key()));

    return folly::collect(fut_keys)
            .via(&async::io_executor())
            .thenValue([sk](auto keys) {
                std::vector<SliceAndKey> res;
                res.reserve(keys.size());
                for (std::size_t i = 0; i < res.capacity(); ++i) {
                    res.emplace_back(SliceAndKey{(*sk)[i].slice_, std::move(to_atom(keys[i]))});
                }
                return res;
            })
            .thenValue([store = store_, version_map = version_map_, tsd = tsd, stream_id = stream_id_, version_id](
                               auto&& new_slice_and_keys
                       ) {
                auto index = index_type_from_descriptor(tsd->as_stream_descriptor());
                return index::index_and_version(index, store, *tsd, new_slice_and_keys, stream_id, version_id);
            })
            .thenValue([store = store_, version_map = version_map_, tsd = tsd](const auto& versioned_item) {
                version_map->write_version(store, versioned_item.key_, std::nullopt);
                return std::make_pair(versioned_item, *tsd);
            });
}

std::shared_ptr<pipelines::PipelineContext> SetupPipelineContextTask::operator()() {
    return version_store::setup_pipeline_context(store_, std::move(version_info_), *read_query_, read_options_);
}

IndexInformation::IndexInformation(
        std::pair<VariantKey, SegmentInMemory>&& index, std::optional<ColumnStatsSource>&& column_stats
) :
    index_(std::move(index)),
    column_stats_(std::move(column_stats)) {}

folly::Future<version_store::TombstoneVersionResult> process_tombstone_all_versions(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        std::shared_ptr<VersionMapEntry> entry
) {
    return async::submit_io_task(TombstoneAllTask{store, version_map, stream_id, std::nullopt, entry})
            .thenValue([version_map,
                        e = std::move(entry)](std::pair<VersionId, std::vector<AtomKey>>&& tombstone_result) mutable {
                return finalize_tombstone_all_result(version_map, std::move(e), std::move(tombstone_result));
            });
}

folly::Future<version_store::TombstoneVersionResult> process_tombstone_versions(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        const std::unordered_set<VersionId>& version_ids, std::shared_ptr<VersionMapEntry> entry
) {
    version_store::TombstoneVersionResult res = populate_tombstone_result(entry, version_ids, stream_id, store);

    return async::submit_io_task(WriteTombstonesTask{store, version_map, res.keys_to_delete, stream_id, entry})
            .thenValue([res = std::move(res), version_map, e = std::move(entry)](AtomKey&& tombstone_key) mutable {
                return finalize_tombstone_result(std::move(res), version_map, std::move(e), std::move(tombstone_key));
            });
}

folly::Future<version_store::TombstoneVersionResult> tombstone_versions_async(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id,
        const std::unordered_set<VersionId>& version_ids
) {
    ARCTICDB_DEBUG(log::version(), "Tombstoning versions {} for stream {}", version_ids, stream_id);

    return async::submit_io_task(
                   CheckReloadTask{
                           store, version_map, stream_id, LoadStrategy{LoadType::ALL, LoadObjective::UNDELETED_ONLY}
                   }
    ).thenValue([store, version_map, stream_id, version_ids](std::shared_ptr<VersionMapEntry>&& entry) {
        return process_tombstone_versions(store, version_map, stream_id, version_ids, std::move(entry));
    });
}

folly::Future<version_store::TombstoneVersionResult> tombstone_all_async(
        const std::shared_ptr<Store>& store, const std::shared_ptr<VersionMap>& version_map, const StreamId& stream_id
) {
    ARCTICDB_DEBUG(log::version(), "Tombstoning all versions for stream {}", stream_id);

    return async::submit_io_task(
                   CheckReloadTask{
                           store, version_map, stream_id, LoadStrategy{LoadType::ALL, LoadObjective::UNDELETED_ONLY}
                   }
    ).thenValue([store, version_map, stream_id](std::shared_ptr<VersionMapEntry>&& entry) {
        return process_tombstone_all_versions(store, version_map, stream_id, std::move(entry));
    });
}

} // namespace arcticdb
