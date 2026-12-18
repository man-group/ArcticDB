/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <arcticdb/version/version_store_api.hpp>
#include <arcticdb/entity/types.hpp>
#include <arcticdb/storage/memory/memory_storage.hpp>
#include <arcticdb/storage/test/in_memory_store.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/util/test/generators.hpp>
#include <arcticdb/util/allocator.hpp>
#include <arcticdb/version/version_functions.hpp>
#include <arcticdb/version/local_versioned_engine.hpp>
#include <arcticdb/version/snapshot.hpp>
#include <arcticdb/version/version_core.hpp>
#include <arcticdb/version/version_store_objects.hpp>
#include <arcticdb/util/native_handler.hpp>
#include <arcticdb/pipeline/write_frame.hpp>
#include <arcticdb/util/key_utils.hpp>

#include <chrono>
#include <future>
#include <optional>
#include <thread>

struct VersionStoreTest : arcticdb::TestStore {
  protected:
    std::string get_name() override { return "test.version_store"; }
};

static auto write_version_frame(
        const arcticdb::StreamId& stream_id, arcticdb::VersionId v_id, arcticdb::version_store::PythonVersionStore& pvs,
        size_t rows = 1000000, bool update_version_map = false, size_t start_val = 0,
        const std::optional<arcticdb::entity::AtomKey>& previous_key = std::nullopt, bool prune_previous = false,
        const std::shared_ptr<arcticdb::DeDupMap>& de_dup_map = std::make_shared<arcticdb::DeDupMap>()
) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    SlicingPolicy slicing = FixedSlicer{};
    IndexPartialKey pk{stream_id, v_id};
    auto wrapper = get_test_simple_frame(stream_id, rows, start_val);
    auto& frame = wrapper.frame_;
    auto store = pvs._test_get_store();
    auto key = write_frame(std::move(pk), frame, slicing, store, de_dup_map).get();
    if (update_version_map) {
        pvs.write_version_and_prune_previous(prune_previous, key, previous_key);
    }

    return key;
}

TEST(PythonVersionStore, FreesMemory) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    {
        auto version_store = get_test_engine<version_store::PythonVersionStore>();
        write_version_frame({"test_versioned_engine_write"}, 0, version_store, 10);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    ASSERT_TRUE(Allocator::empty());
}

TEST(PythonVersionStore, DeleteDatabase) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    auto [version_store, mock_store] = python_version_store_in_memory();

    write_version_frame({"test_versioned_engine_delete"}, 0, version_store, 50, true);

    version_store.clear();
    ASSERT_EQ(mock_store->num_atom_keys(), 0);
    ASSERT_EQ(mock_store->num_ref_keys(), 0);
}

TEST(PythonVersionStore, WriteWithPruneVersions) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    auto [version_store, mock_store] = python_version_store_in_memory();

    write_version_frame({"test_versioned_engine_delete"}, 0, version_store, 30, true);
    write_version_frame({"test_versioned_engine_delete"}, 1, version_store, 30, true, 0, std::nullopt, true);
    // Should have pruned the previous version and have just one version
    ASSERT_EQ(mock_store->num_atom_keys_of_type(KeyType::TABLE_INDEX), 1);
}

TEST(PythonVersionStore, DeleteAllVersions) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    auto [version_store, mock_store] = python_version_store_in_memory();

    StreamId stream_id{"test_versioned_engine_delete_sym"};
    auto k1 = write_version_frame(stream_id, 0, version_store, 15, true, 2);
    write_version_frame(stream_id, 1, version_store, 1, true, 0, k1);

    version_store.delete_all_versions(stream_id);
    ASSERT_EQ(mock_store->num_atom_keys_of_type(KeyType::TABLE_INDEX), 0);
}

template<typename Fn>
static decltype(auto) run_on_thread_without_gil(Fn&& fn) {
    std::optional<py::gil_scoped_release> release_gil;
    if (Py_IsInitialized() && PyGILState_Check()) {
        release_gil.emplace();
    }
    return std::async(std::launch::async, std::forward<Fn>(fn)).get();
}

static void write_versions(
        arcticdb::version_store::PythonVersionStore& version_store, const arcticdb::StreamId& stream_id,
        arcticdb::VersionId count
) {
    std::optional<arcticdb::entity::AtomKey> prev;
    for (arcticdb::VersionId v = 0; v < count; ++v) {
        prev = write_version_frame(stream_id, v, version_store, 10, true, v * 10, prev);
    }
}

static std::vector<arcticdb::VersionId> list_version_ids(
        arcticdb::version_store::PythonVersionStore& version_store, const arcticdb::StreamId& stream_id
) {
    std::vector<arcticdb::VersionId> ids;
    for (const auto& entry : version_store.list_versions(stream_id, std::nullopt, false, true)) {
        ids.push_back(std::get<1>(entry));
    }
    return ids;
}

TEST(PythonVersionStore, DeleteAllVersionsWithoutGil) {
    using namespace arcticdb;

    auto [version_store, mock_store] = python_version_store_in_memory();
    StreamId stream_id{"delete_all_no_gil"};
    write_versions(version_store, stream_id, 2);

    run_on_thread_without_gil([&] { version_store.delete_all_versions(stream_id); });
    ASSERT_EQ(mock_store->num_atom_keys_of_type(KeyType::TABLE_INDEX), 0);
}

TEST(PythonVersionStore, DeleteVersionWithoutGil) {
    using namespace arcticdb;

    auto [version_store, _] = python_version_store_in_memory();
    StreamId stream_id{"delete_version_no_gil"};
    write_versions(version_store, stream_id, 2);

    run_on_thread_without_gil([&] { version_store.delete_version(stream_id, 0); });
    EXPECT_EQ(list_version_ids(version_store, stream_id), (std::vector<VersionId>{1}));
}

TEST(PythonVersionStore, DeleteVersionsWithoutGil) {
    using namespace arcticdb;

    auto [version_store, _] = python_version_store_in_memory();
    StreamId stream_id{"delete_versions_no_gil"};
    write_versions(version_store, stream_id, 3);

    run_on_thread_without_gil([&] { version_store.delete_versions(stream_id, {0, 1}); });
    EXPECT_EQ(list_version_ids(version_store, stream_id), (std::vector<VersionId>{2}));
}

TEST(PythonVersionStore, BatchDeleteWithoutGil) {
    using namespace arcticdb;

    auto [version_store, _] = python_version_store_in_memory();
    StreamId sym1{"batch_delete_no_gil_1"};
    StreamId sym2{"batch_delete_no_gil_2"};
    write_versions(version_store, sym1, 2);
    write_versions(version_store, sym2, 1);

    auto results = run_on_thread_without_gil([&] { return version_store.batch_delete({sym1, sym2}, {{0}, {}}); });

    ASSERT_EQ(results.size(), 2u);
    EXPECT_FALSE(results[0].has_value());
    EXPECT_FALSE(results[1].has_value());
    EXPECT_EQ(list_version_ids(version_store, sym1), (std::vector<VersionId>{1}));
    EXPECT_TRUE(list_version_ids(version_store, sym2).empty());
}

TEST(PythonVersionStore, PrunePreviousVersionsWithoutGil) {
    using namespace arcticdb;

    auto [version_store, _] = python_version_store_in_memory();
    StreamId stream_id{"prune_prev_no_gil"};
    write_versions(version_store, stream_id, 3);

    run_on_thread_without_gil([&] { version_store.prune_previous_versions(stream_id); });
    EXPECT_EQ(list_version_ids(version_store, stream_id), (std::vector<VersionId>{2}));
}

TEST(PythonVersionStore, DeleteSnapshotWithoutGil) {
    using namespace arcticdb;

    auto [version_store, mock_store] = python_version_store_in_memory();
    StreamId stream_id{"delete_snap_no_gil"};
    write_versions(version_store, stream_id, 1);

    std::map<StreamId, VersionId> vers{{stream_id, 0}};
    version_store.snapshot("snap_no_gil", py::none(), {}, vers, false);
    ASSERT_TRUE(get_snapshot(mock_store, "snap_no_gil").has_value());

    run_on_thread_without_gil([&] { version_store.delete_snapshot("snap_no_gil"); });
    EXPECT_FALSE(get_snapshot(mock_store, "snap_no_gil").has_value());
}

TEST(PythonVersionStore, IterationVsRefWrite) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    auto [version_store, mock_store] = python_version_store_in_memory();

    std::string stream_id("test_iter_vs_ref");

    auto version_map = version_store._test_get_version_map();

    auto k1 = write_version_frame(stream_id, 0, version_store, 1000000, true, 0);
    auto k2 = write_version_frame(stream_id, 1, version_store, 1000000, true, 1, k1);
    write_version_frame(stream_id, 2, version_store, 1000000, true, 2, k2);

    auto iter_entry = std::make_shared<VersionMapEntry>(stream_id);
    auto ref_entry = std::make_shared<VersionMapEntry>(stream_id);

    version_map->load_via_iteration(mock_store, stream_id, iter_entry);
    version_map->load_via_ref_key(
            mock_store, stream_id, LoadStrategy{LoadType::ALL, LoadObjective::INCLUDE_DELETED}, ref_entry
    );

    EXPECT_EQ(iter_entry->head_.value(), ref_entry->head_.value());
    ASSERT_EQ(iter_entry->keys_.size(), ref_entry->keys_.size());
    for (size_t idx = 0; idx != iter_entry->keys_.size(); idx++) {
        EXPECT_EQ(iter_entry->keys_[idx], ref_entry->keys_[idx]);
    }

    // Testing the method after compaction
    version_map->compact(mock_store, stream_id);

    auto iter_entry_compact = std::make_shared<VersionMapEntry>(stream_id);
    auto ref_entry_compact = std::make_shared<VersionMapEntry>(stream_id);

    version_map->load_via_iteration(mock_store, stream_id, iter_entry_compact);
    version_map->load_via_ref_key(
            mock_store,
            stream_id,
            LoadStrategy{LoadType::ALL, arcticdb::LoadObjective::INCLUDE_DELETED},
            ref_entry_compact
    );

    EXPECT_EQ(iter_entry_compact->head_.value(), ref_entry_compact->head_.value());
    ASSERT_EQ(iter_entry_compact->keys_.size(), ref_entry_compact->keys_.size());
    for (size_t idx = 0; idx != iter_entry_compact->keys_.size(); idx++) {
        EXPECT_EQ(iter_entry_compact->keys_[idx], ref_entry_compact->keys_[idx]);
    }
}

TEST_F(VersionStoreTest, SortMerge) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;
    using namespace arcticdb::version_store;

    size_t count = 0;

    std::vector<SegmentToInputFrameAdapter> data;
    StreamId symbol{"compact_me"};

    for (auto i = 0; i < 10; ++i) {
        auto wrapper = SinkWrapper(
                symbol, {scalar_field(DataType::UINT64, "thing1"), scalar_field(DataType::UINT64, "thing2")}
        );

        for (auto j = 0; j < 20; ++j) {
            wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                rb.set_scalar(1, j);
                rb.set_scalar(2, i + j);
            });
        }

        wrapper.aggregator_.commit();
        data.emplace_back(SegmentToInputFrameAdapter{std::move(wrapper.segment())});
    }
    std::mt19937 mt{42};
    std::shuffle(data.begin(), data.end(), mt);

    for (auto&& frame : data) {
        test_store_->append_incomplete_frame(symbol, std::move(frame.input_frame_), true);
    }

    CompactIncompleteParameters params{
            .prune_previous_versions_ = false,
            .append_ = true,
            .convert_int_to_float_ = false,
            .via_iteration_ = false,
            .sparsify_ = false,
            .stage_results = std::nullopt
    };

    test_store_->sort_merge_internal(symbol, std::nullopt, params);
}

TEST_F(VersionStoreTest, CompactIncompleteDynamicSchema) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    arcticdb::proto::storage::VersionStoreConfig cfg;
    cfg.CopyFrom(test_store_->cfg());
    cfg.mutable_write_options()->set_dynamic_schema(true);
    test_store_->configure(std::move(cfg));

    size_t count = 0;

    std::vector<SegmentToInputFrameAdapter> data;
    StreamId symbol{"compact_me_dynamic"};

    for (size_t i = 0; i < 10; ++i) {
        auto wrapper = SinkWrapper(
                symbol,
                {scalar_field(DataType::UINT64, "thing1"),
                 scalar_field(DataType::UINT64, "thing2"),
                 scalar_field(DataType::UINT64, "thing3"),
                 scalar_field(DataType::UINT64, "thing4")}
        );

        for (size_t j = 0; j < 20; ++j) {
            wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                rb.set_scalar(1, j);
                rb.set_scalar(2, i);
                rb.set_scalar(3, i + j);
                rb.set_scalar(4, i * j);
            });
        }

        wrapper.aggregator_.commit();
        wrapper.segment().drop_column(fmt::format("thing{}", (i % 4) + 1));
        data.emplace_back(SegmentToInputFrameAdapter{std::move(wrapper.segment())});
    }
    std::mt19937 mt{42};
    std::shuffle(data.begin(), data.end(), mt);

    for (auto& frame : data) {
        ASSERT_TRUE(frame.segment_.is_index_sorted());
        frame.segment_.descriptor().set_sorted(SortedValue::ASCENDING);
        test_store_->write_parallel_frame(symbol, std::move(frame.input_frame_), true, false, std::nullopt);
    }

    auto vit = test_store_->compact_incomplete(symbol, false, false, true);
    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result =
            test_store_->read_dataframe_version(symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data);
    const auto& seg = std::get<PandasOutputFrame>(read_result.frame_data).frame();

    count = 0;
    auto col1_pos = seg.column_index("thing1").value();
    auto col2_pos = seg.column_index("thing2").value();
    auto col3_pos = seg.column_index("thing3").value();
    auto col4_pos = seg.column_index("thing4").value();

    for (size_t i = 0; i < 10; ++i) {
        auto dropped_column = (i % 4) + 1;
        for (size_t j = 0; j < 20; ++j) {
            auto idx = seg.scalar_at<uint64_t>(count, 0u);
            ASSERT_EQ(idx.value(), count);
            auto v1 = seg.scalar_at<uint64_t>(count, col1_pos);
            auto expected = dropped_column == 1 ? 0 : j;
            ASSERT_EQ(v1.value(), expected);
            auto v2 = seg.scalar_at<uint64_t>(count, col2_pos);
            expected = dropped_column == 2 ? 0 : i;
            ASSERT_EQ(v2.value(), expected);
            auto v3 = seg.scalar_at<uint64_t>(count, col3_pos);
            expected = dropped_column == 3 ? 0 : i + j;
            ASSERT_EQ(v3.value(), expected);
            auto v4 = seg.scalar_at<uint64_t>(count, col4_pos);
            expected = dropped_column == 4 ? 0 : i * j;
            ASSERT_EQ(v4.value(), expected);
            ++count;
        }
    }
}

namespace {

using namespace arcticdb;
using namespace arcticdb::entity;
using namespace arcticdb::storage;
using namespace arcticdb::stream;
using namespace arcticdb::pipelines;

class ConcurrencyTrackingStore : public InMemoryStore {
  public:
    std::shared_ptr<arcticdb::Store> delegate_;
    std::atomic<size_t> current_in_flight_{0};
    std::atomic<size_t> max_observed_in_flight_{0};
    std::atomic<size_t> total_reads_{0};

    std::function<folly::Future<std::pair<entity::VariantKey, SegmentInMemory>>(
            const entity::VariantKey&, storage::ReadKeyOpts,
            std::function<folly::Future<std::pair<entity::VariantKey, SegmentInMemory>>()>)
    > read_hook_;

    ConcurrencyTrackingStore(const std::shared_ptr<arcticdb::Store>& delegate)
        : delegate_(delegate), current_in_flight_(0), max_observed_in_flight_(0), total_reads_(0), read_hook_() {}

    ConcurrencyTrackingStore(std::shared_ptr<arcticdb::Store>&& delegate)
        : delegate_(std::move(delegate)), current_in_flight_(0), max_observed_in_flight_(0), total_reads_(0), read_hook_() {}

    ConcurrencyTrackingStore(const ConcurrencyTrackingStore&) = delete;
    ConcurrencyTrackingStore& operator=(const ConcurrencyTrackingStore&) = delete;

    size_t max_observed_in_flight() const { return max_observed_in_flight_.load(); }
    void reset_metrics() {
        current_in_flight_.store(0);
        max_observed_in_flight_.store(0);
        total_reads_.store(0);
    }

    folly::Future<std::pair<entity::VariantKey, SegmentInMemory>>
    read(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) override {
        size_t inflight = ++current_in_flight_;
        ++total_reads_;
        size_t prev = max_observed_in_flight_.load();
        while (inflight > prev && !max_observed_in_flight_.compare_exchange_weak(prev, inflight)) {}

        auto read_impl = [this, key, opts]() {
            if (delegate_) {
                return delegate_->read(key, opts);
            }
            return InMemoryStore::read(key, opts);
        };

        auto fut = read_hook_ ? read_hook_(key, opts, read_impl) : read_impl();

        return std::move(fut).ensure([this]() {
            --current_in_flight_;
        });
    }

    std::pair<entity::VariantKey, SegmentInMemory>
    read_sync(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) override {
        return delegate_ ? delegate_->read_sync(key, opts) : InMemoryStore::read_sync(key, opts);
    }

    folly::Future<storage::KeySegmentPair>
    read_compressed(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) override {
        return delegate_ ? delegate_->read_compressed(key, opts) : InMemoryStore::read_compressed(key, opts);
    }

    storage::KeySegmentPair
    read_compressed_sync(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) override {
        return delegate_ ? delegate_->read_compressed_sync(key, opts) : InMemoryStore::read_compressed_sync(key, opts);
    }

    void iterate_type(
            KeyType type, const entity::IterateTypeVisitor& func, const std::string& prefix = std::string{}
    ) override {
        if (delegate_) delegate_->iterate_type(type, func, prefix);
        else InMemoryStore::iterate_type(type, func, prefix);
    }

    folly::Future<std::shared_ptr<storage::ObjectSizes>>
    get_object_sizes(KeyType type, const std::optional<StreamId>& stream_id) override {
        return delegate_ ? delegate_->get_object_sizes(type, stream_id) : InMemoryStore::get_object_sizes(type, stream_id);
    }

    folly::Future<folly::Unit>
    visit_object_sizes(KeyType type, const std::optional<StreamId>& stream_id_opt, storage::ObjectSizesVisitor visitor)
            override {
        return delegate_ ? delegate_->visit_object_sizes(type, stream_id_opt, std::move(visitor))
                         : InMemoryStore::visit_object_sizes(type, stream_id_opt, std::move(visitor));
    }

    bool scan_for_matching_key(KeyType key_type, const IterateTypePredicate& predicate) override {
        return delegate_ ? delegate_->scan_for_matching_key(key_type, predicate) : InMemoryStore::scan_for_matching_key(key_type, predicate);
    }

    folly::Future<bool> key_exists(const entity::VariantKey& key) override {
        return delegate_ ? delegate_->key_exists(key) : InMemoryStore::key_exists(key);
    }

    bool key_exists_sync(const entity::VariantKey& key) override {
        return delegate_ ? delegate_->key_exists_sync(key) : InMemoryStore::key_exists_sync(key);
    }

    bool supports_prefix_matching() const override {
        return delegate_ ? delegate_->supports_prefix_matching() : InMemoryStore::supports_prefix_matching();
    }

    bool fast_delete() override {
        return delegate_ ? delegate_->fast_delete() : InMemoryStore::fast_delete();
    }

    std::vector<folly::Future<VariantKey>>
    batch_read_compressed(std::vector<std::pair<entity::VariantKey, ReadContinuation>>&& ks, const BatchReadArgs& args)
            override {
        return delegate_ ? delegate_->batch_read_compressed(std::move(ks), args) : InMemoryStore::batch_read_compressed(std::move(ks), args);
    }

    std::vector<folly::Future<bool>> batch_key_exists(const std::vector<entity::VariantKey>& keys) override {
        return delegate_ ? delegate_->batch_key_exists(keys) : InMemoryStore::batch_key_exists(keys);
    }

    std::function<folly::Future<pipelines::SegmentAndSlice>(pipelines::RangesAndKey&&)>
    make_uncompressed_reader(std::shared_ptr<std::unordered_set<std::string>> columns_to_decode) override {
        if (delegate_) {
            auto inner_reader = delegate_->make_uncompressed_reader(std::move(columns_to_decode));
            return [this, inner_reader = std::move(inner_reader)](pipelines::RangesAndKey&& rk) {
                size_t inflight = ++current_in_flight_;
                ++total_reads_;
                size_t prev = max_observed_in_flight_.load();
                while (inflight > prev && !max_observed_in_flight_.compare_exchange_weak(prev, inflight)) {}

                auto fut = inner_reader(std::move(rk));
                return std::move(fut).ensure([this]() {
                    --current_in_flight_;
                });
            };
        }
        return InMemoryStore::make_uncompressed_reader(std::move(columns_to_decode));
    }

    folly::Future<std::pair<std::optional<VariantKey>, std::optional<google::protobuf::Any>>>
    read_metadata(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{}) override {
        return delegate_ ? delegate_->read_metadata(key, opts) : InMemoryStore::read_metadata(key, opts);
    }

    folly::Future<std::tuple<VariantKey, std::optional<google::protobuf::Any>, StreamDescriptor>>
    read_metadata_and_descriptor(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{})
            override {
        return delegate_ ? delegate_->read_metadata_and_descriptor(key, opts) : InMemoryStore::read_metadata_and_descriptor(key, opts);
    }

    folly::Future<std::pair<VariantKey, TimeseriesDescriptor>>
    read_timeseries_descriptor(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{})
            override {
        return delegate_ ? delegate_->read_timeseries_descriptor(key, opts) : InMemoryStore::read_timeseries_descriptor(key, opts);
    }

    std::pair<VariantKey, TimeseriesDescriptor>
    read_timeseries_descriptor_sync(const entity::VariantKey& key, storage::ReadKeyOpts opts = storage::ReadKeyOpts{})
            override {
        return delegate_ ? delegate_->read_timeseries_descriptor_sync(key, opts) : InMemoryStore::read_timeseries_descriptor_sync(key, opts);
    }

    void set_failure_sim(const arcticdb::proto::storage::VersionStoreConfig::StorageFailureSimulator& cfg) override {
        if (delegate_) delegate_->set_failure_sim(cfg);
        else InMemoryStore::set_failure_sim(cfg);
    }

    void move_storage(KeyType key_type, timestamp horizon, size_t storage_index) override {
        if (delegate_) delegate_->move_storage(key_type, horizon, storage_index);
        else InMemoryStore::move_storage(key_type, horizon, storage_index);
    }

    folly::Future<VariantKey> copy(
            KeyType key_type, const StreamId& stream_id, VersionId version_id, const VariantKey& source_key
    ) override {
        return delegate_ ? delegate_->copy(key_type, stream_id, version_id, source_key) : InMemoryStore::copy(key_type, stream_id, version_id, source_key);
    }

    VariantKey copy_sync(
            KeyType key_type, const StreamId& stream_id, VersionId version_id, const VariantKey& source_key
    ) override {
        return delegate_ ? delegate_->copy_sync(key_type, stream_id, version_id, source_key) : InMemoryStore::copy_sync(key_type, stream_id, version_id, source_key);
    }

    std::string name() const override { return delegate_ ? delegate_->name() : InMemoryStore::name(); }

    storage::OpenMode open_mode() const override { return delegate_ ? delegate_->open_mode() : InMemoryStore::open_mode(); }

    folly::Future<entity::VariantKey> write(
            KeyType key_type, VersionId version_id, const StreamId& stream_id, IndexValue start_index,
            IndexValue end_index, SegmentInMemory&& segment
    ) override {
        return delegate_ ? delegate_->write(key_type, version_id, stream_id, start_index, end_index, std::move(segment))
                         : InMemoryStore::write(key_type, version_id, stream_id, start_index, end_index, std::move(segment));
    }

    folly::Future<entity::VariantKey> write(
            stream::KeyType key_type, VersionId version_id, const StreamId& stream_id, timestamp creation_ts,
            IndexValue start_index, IndexValue end_index, SegmentInMemory&& segment
    ) override {
        return delegate_ ? delegate_->write(key_type, version_id, stream_id, creation_ts, start_index, end_index, std::move(segment))
                         : InMemoryStore::write(key_type, version_id, stream_id, creation_ts, start_index, end_index, std::move(segment));
    }

    folly::Future<entity::VariantKey> write(
            KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment
    ) override {
        return delegate_ ? delegate_->write(key_type, stream_id, std::move(segment))
                         : InMemoryStore::write(key_type, stream_id, std::move(segment));
    }

    entity::VariantKey write_sync(
            stream::KeyType key_type, VersionId version_id, const StreamId& stream_id, IndexValue start_index,
            IndexValue end_index, SegmentInMemory&& segment
    ) override {
        return delegate_ ? delegate_->write_sync(key_type, version_id, stream_id, start_index, end_index, std::move(segment))
                         : InMemoryStore::write_sync(key_type, version_id, stream_id, start_index, end_index, std::move(segment));
    }

    folly::Future<entity::VariantKey> update(
            const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts = storage::UpdateOpts{}
    ) override {
        return delegate_ ? delegate_->update(key, std::move(segment), opts)
                         : InMemoryStore::update(key, std::move(segment), opts);
    }

    entity::VariantKey update_sync(
            const VariantKey& key, SegmentInMemory&& segment, storage::UpdateOpts opts = storage::UpdateOpts{}
    ) override {
        return delegate_ ? delegate_->update_sync(key, std::move(segment), opts)
                         : InMemoryStore::update_sync(key, std::move(segment), opts);
    }

    folly::Future<entity::VariantKey> write(PartialKey pk, SegmentInMemory&& segment) override {
        return delegate_ ? delegate_->write(pk, std::move(segment))
                         : InMemoryStore::write(pk, std::move(segment));
    }

    folly::Future<entity::VariantKey> write_maybe_blocking(
            PartialKey pk, SegmentInMemory&& segment, std::shared_ptr<folly::NativeSemaphore> semaphore
    ) override {
        if (delegate_) {
            return delegate_->write_maybe_blocking(pk, std::move(segment), std::move(semaphore));
        }
        return InMemoryStore::write_maybe_blocking(pk, std::move(segment), std::move(semaphore));
    }

    entity::VariantKey write_sync(PartialKey pk, SegmentInMemory&& segment) override {
        return delegate_ ? delegate_->write_sync(pk, std::move(segment))
                         : InMemoryStore::write_sync(pk, std::move(segment));
    }

    entity::VariantKey write_sync(KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment) override {
        return delegate_ ? delegate_->write_sync(key_type, stream_id, std::move(segment))
                         : InMemoryStore::write_sync(key_type, stream_id, std::move(segment));
    }

    bool supports_atomic_writes() const override { return delegate_ ? delegate_->supports_atomic_writes() : InMemoryStore::supports_atomic_writes(); }

    entity::VariantKey write_if_none_sync(
            KeyType key_type, const StreamId& stream_id, SegmentInMemory&& segment
    ) override {
        return delegate_ ? delegate_->write_if_none_sync(key_type, stream_id, std::move(segment))
                         : InMemoryStore::write_if_none_sync(key_type, stream_id, std::move(segment));
    }

    folly::Future<folly::Unit> write_compressed(storage::KeySegmentPair ks) override {
        return delegate_ ? delegate_->write_compressed(std::move(ks))
                         : InMemoryStore::write_compressed(std::move(ks));
    }

    void write_compressed_sync(storage::KeySegmentPair ks) override {
        if (delegate_) delegate_->write_compressed_sync(std::move(ks));
        else InMemoryStore::write_compressed_sync(std::move(ks));
    }

    void update_compressed_sync(storage::KeySegmentPair ks, storage::UpdateOpts opts) override {
        if (delegate_) delegate_->update_compressed_sync(std::move(ks), opts);
        else InMemoryStore::update_compressed_sync(std::move(ks), opts);
    }

    folly::Future<pipelines::SliceAndKey> async_write(
            folly::Future<std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>>&& input_fut,
            const std::shared_ptr<DeDupMap>& de_dup_map
    ) override {
        return delegate_ ? delegate_->async_write(std::move(input_fut), de_dup_map)
                         : InMemoryStore::async_write(std::move(input_fut), de_dup_map);
    }

    folly::Future<pipelines::SliceAndKey> compress_and_schedule_async_write(
            std::tuple<stream::PartialKey, SegmentInMemory, pipelines::FrameSlice>&& input,
            const std::shared_ptr<DeDupMap>& de_dup_map
    ) override {
        return delegate_ ? delegate_->compress_and_schedule_async_write(std::move(input), de_dup_map)
                         : InMemoryStore::compress_and_schedule_async_write(std::move(input), de_dup_map);
    }

    const std::set<char>& unsupported_symbol_chars() const override {
        return delegate_ ? delegate_->unsupported_symbol_chars() : InMemoryStore::unsupported_symbol_chars();
    }

    const std::set<char>& unsupported_library_chars() const override {
        return delegate_ ? delegate_->unsupported_library_chars() : InMemoryStore::unsupported_library_chars();
    }

    std::optional<char> verify_library_suffix(std::string_view path) const override {
        return delegate_ ? delegate_->verify_library_suffix(path) : InMemoryStore::verify_library_suffix(path);
    }

    folly::Future<folly::Unit> batch_write_compressed(std::vector<storage::KeySegmentPair> kvs) override {
        return delegate_ ? delegate_->batch_write_compressed(std::move(kvs))
                         : InMemoryStore::batch_write_compressed(std::move(kvs));
    }

    folly::Future<folly::Unit> remove_key(
            const entity::VariantKey& key, storage::RemoveOpts opts = storage::RemoveOpts{}
    ) override {
        return delegate_ ? delegate_->remove_key(key, opts) : InMemoryStore::remove_key(key, opts);
    }

    void remove_key_sync(const entity::VariantKey& key, storage::RemoveOpts opts = storage::RemoveOpts{}) override {
        if (delegate_) delegate_->remove_key_sync(key, opts);
        else InMemoryStore::remove_key_sync(key, opts);
    }

    folly::Future<folly::Unit> remove_keys(
            const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts = storage::RemoveOpts{}
    ) override {
        return delegate_ ? delegate_->remove_keys(keys, opts) : InMemoryStore::remove_keys(keys, opts);
    }

    folly::Future<folly::Unit> remove_keys(
            std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts = storage::RemoveOpts{}
    ) override {
        return delegate_ ? delegate_->remove_keys(std::move(keys), opts) : InMemoryStore::remove_keys(std::move(keys), opts);
    }

    void remove_keys_sync(
            const std::vector<entity::VariantKey>& keys, storage::RemoveOpts opts = storage::RemoveOpts{}
    ) override {
        if (delegate_) delegate_->remove_keys_sync(keys, opts);
        else InMemoryStore::remove_keys_sync(keys, opts);
    }

    void remove_keys_sync(
            std::vector<entity::VariantKey>&& keys, storage::RemoveOpts opts = storage::RemoveOpts{}
    ) override {
        if (delegate_) delegate_->remove_keys_sync(std::move(keys), opts);
        else InMemoryStore::remove_keys_sync(std::move(keys), opts);
    }

    std::optional<size_t> max_delete_batch_size() const override {
        return delegate_ ? delegate_->max_delete_batch_size() : InMemoryStore::max_delete_batch_size();
    }

    timestamp current_timestamp() override {
        return delegate_ ? delegate_->current_timestamp() : InMemoryStore::current_timestamp();
    }
};

} // namespace

TEST_F(VersionStoreTest, CompactIncompletePipelineConcurrency) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    for (const int64_t concurrency : {1, 2, 4, 8}) {
        ScopedConfig pipeline_concurrency{"Processing.SegmentReadWindow", concurrency};
        ScopedConfig compact_concurrency{"VersionStore.NumSegmentsLiveDuringCompaction", concurrency};
        StreamId symbol{fmt::format("compact_concurrency_{}", concurrency)};

        auto original_store = test_store_->_test_get_store();
        auto tracking_store = std::shared_ptr<ConcurrencyTrackingStore>(new ConcurrencyTrackingStore(original_store));
        test_store_->_test_set_store(tracking_store);

        // For concurrency > 1, install a barrier hook to prove that reads overlap concurrently
        std::atomic<bool> barrier_released{false};
        std::atomic<size_t> waiting_reads{0};
        const size_t target_overlap = std::min<size_t>(static_cast<size_t>(concurrency), 4);

        if (concurrency > 1) {
            tracking_store->read_hook_ = [&](const entity::VariantKey&, storage::ReadKeyOpts,
                                             std::function<folly::Future<std::pair<entity::VariantKey, SegmentInMemory>>()> read_impl) {
                size_t entered = ++waiting_reads;
                if (entered >= target_overlap) {
                    barrier_released.store(true);
                }
                return read_impl().thenValue([&barrier_released](auto&& res) {
                    while (!barrier_released.load()) {
                        std::this_thread::yield();
                    }
                    return std::move(res);
                });
            };
        }

        size_t count = 0;
        for (size_t i = 0; i < 6; ++i) {
            auto wrapper = SinkWrapper(
                    symbol, {scalar_field(DataType::UINT64, "col1"), scalar_field(DataType::FLOAT64, "col2")}
            );
            for (size_t j = 0; j < 10; ++j) {
                wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                    rb.set_scalar(1, static_cast<uint64_t>(count));
                    rb.set_scalar(2, static_cast<double>(count) * 1.5);
                });
            }
            wrapper.aggregator_.commit();
            auto frame = SegmentToInputFrameAdapter{std::move(wrapper.segment())};
            test_store_->write_parallel_frame(symbol, std::move(frame.input_frame_), true, false, std::nullopt);
        }

        auto vit = test_store_->compact_incomplete(symbol, false, false, true, false);

        // Strict deterministic concurrency validation
        size_t observed_max = tracking_store->max_observed_in_flight();
        if (concurrency == 1) {
            ASSERT_EQ(observed_max, 1);
        } else if (concurrency == 2) {
            ASSERT_GT(observed_max, 1);
            ASSERT_LE(observed_max, 2);
            ASSERT_EQ(observed_max, 2);
        } else if (concurrency == 4) {
            ASSERT_GT(observed_max, 1);
            ASSERT_LE(observed_max, 4);
            ASSERT_EQ(observed_max, 4);
        } else if (concurrency == 8) {
            ASSERT_GT(observed_max, 1);
            ASSERT_LE(observed_max, 8);
        }

        // Restore original store for validation read
        test_store_->_test_set_store(original_store);

        auto read_query = std::make_shared<ReadQuery>();
        register_native_handler_data_factory();
        auto handler_data =
                std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
        auto read_result =
                test_store_->read_dataframe_version(symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data);
        const auto& seg = std::get<PandasOutputFrame>(read_result.frame_data).frame();
        ASSERT_EQ(seg.row_count(), 60);

        for (size_t row = 0; row < 60; ++row) {
            ASSERT_EQ(seg.scalar_at<uint64_t>(row, 0).value(), row);
            ASSERT_EQ(seg.scalar_at<uint64_t>(row, 1).value(), row + 1);
            ASSERT_DOUBLE_EQ(seg.scalar_at<double>(row, 2).value(), static_cast<double>(row + 1) * 1.5);
        }
    }
}

TEST_F(VersionStoreTest, CompactIncompleteOutOfOrderCompletionFIFO) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    ScopedConfig compact_concurrency{"VersionStore.NumSegmentsLiveDuringCompaction", 4};
    StreamId symbol{"compact_out_of_order_fifo"};

    auto original_store = test_store_->_test_get_store();
    auto tracking_store = std::shared_ptr<ConcurrencyTrackingStore>(new ConcurrencyTrackingStore(original_store));
    test_store_->_test_set_store(tracking_store);

    std::atomic<size_t> read_index{0};
    folly::Promise<std::pair<entity::VariantKey, SegmentInMemory>> seg0_promise;
    auto seg0_future = seg0_promise.getFuture();

    // Hook: segment 0 is held while segment 1 completes immediately (storage completes out-of-order)
    tracking_store->read_hook_ = [&](const entity::VariantKey&, storage::ReadKeyOpts,
                                     std::function<folly::Future<std::pair<entity::VariantKey, SegmentInMemory>>()> read_impl) {
        size_t idx = read_index++;
        if (idx == 0) {
            // Asynchronously read segment 0 in background, fulfill seg0_promise after a brief deferral
            read_impl().thenValue([&seg0_promise](auto&& res) mutable {
                // Fulfill promise
                seg0_promise.setValue(std::move(res));
            });
            return std::move(seg0_future);
        }
        // Other segments (idx >= 1) complete immediately
        return read_impl();
    };

    size_t count = 0;
    for (size_t i = 0; i < 4; ++i) {
        auto wrapper = SinkWrapper(
                symbol, {scalar_field(DataType::UINT64, "col1"), scalar_field(DataType::FLOAT64, "col2")}
        );
        for (size_t j = 0; j < 10; ++j) {
            wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                rb.set_scalar(1, static_cast<uint64_t>(count));
                rb.set_scalar(2, static_cast<double>(count) * 1.5);
            });
        }
        wrapper.aggregator_.commit();
        auto frame = SegmentToInputFrameAdapter{std::move(wrapper.segment())};
        test_store_->write_parallel_frame(symbol, std::move(frame.input_frame_), true, false, std::nullopt);
    }

    auto vit = test_store_->compact_incomplete(symbol, false, false, true, false);

    test_store_->_test_set_store(original_store);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result =
            test_store_->read_dataframe_version(symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data);
    const auto& seg = std::get<PandasOutputFrame>(read_result.frame_data).frame();
    ASSERT_EQ(seg.row_count(), 40);

    // Verify exact sequential FIFO ordering despite out-of-order completion
    for (size_t row = 0; row < 40; ++row) {
        ASSERT_EQ(seg.scalar_at<uint64_t>(row, 0).value(), row);
        ASSERT_EQ(seg.scalar_at<uint64_t>(row, 1).value(), row + 1);
        ASSERT_DOUBLE_EQ(seg.scalar_at<double>(row, 2).value(), static_cast<double>(row + 1) * 1.5);
    }
}

TEST_F(VersionStoreTest, CompactIncompleteStaticSchemaIndexed) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    size_t count = 0;

    std::vector<SegmentToInputFrameAdapter> data;
    StreamId symbol{"compact_me_static"};

    size_t num_incompletes = 3;
    size_t num_rows_per_incomplete = 10;
    arcticdb::proto::storage::VersionStoreConfig cfg;
    cfg.CopyFrom(test_store_->cfg());
    cfg.mutable_write_options()->set_segment_row_size(4);  // test the logic that chunks up incompletes
    cfg.mutable_write_options()->set_column_group_size(1); // check that we don't break after tripping the column
    // grouping size limit
    test_store_->configure(std::move(cfg));

    for (size_t i = 0; i < num_incompletes; ++i) {
        auto wrapper = SinkWrapper(
                symbol,
                {scalar_field(DataType::UINT64, "thing1"),
                 scalar_field(DataType::UINT64, "thing2"),
                 scalar_field(DataType::UINT64, "thing3"),
                 scalar_field(DataType::UINT64, "thing4")}
        );

        for (size_t j = 0; j < num_rows_per_incomplete; ++j) {
            wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                rb.set_scalar(1, j);
                rb.set_scalar(2, i);
                rb.set_scalar(3, i + j);
                rb.set_scalar(4, i * j);
            });
        }

        wrapper.aggregator_.commit();
        data.emplace_back(std::move(wrapper.segment()));
    }

    std::mt19937 mt{42};
    std::shuffle(data.begin(), data.end(), mt);

    for (auto& frame : data) {
        ASSERT_TRUE(frame.segment_.is_index_sorted());
        frame.segment_.descriptor().set_sorted(SortedValue::ASCENDING);
        test_store_->write_parallel_frame(symbol, frame.input_frame_, true, false, std::nullopt);
    }

    auto vit = test_store_->compact_incomplete(symbol, false, false, true);
    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result =
            test_store_->read_dataframe_version(symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data);
    const auto& seg = std::get<PandasOutputFrame>(read_result.frame_data).frame();

    ASSERT_EQ(seg.row_count(), num_rows_per_incomplete * num_incompletes);

    count = 0;
    auto col1_pos = seg.column_index("thing1").value();
    auto col2_pos = seg.column_index("thing2").value();
    auto col3_pos = seg.column_index("thing3").value();
    auto col4_pos = seg.column_index("thing4").value();

    for (size_t i = 0; i < num_incompletes; ++i) {
        for (size_t j = 0; j < num_rows_per_incomplete; ++j) {
            auto idx = seg.scalar_at<uint64_t>(count, 0u);
            ASSERT_EQ(idx.value(), count);
            auto v1 = seg.scalar_at<uint64_t>(count, col1_pos);
            ASSERT_EQ(v1.value(), j);
            auto v2 = seg.scalar_at<uint64_t>(count, col2_pos);
            ASSERT_EQ(v2.value(), i);
            auto v3 = seg.scalar_at<uint64_t>(count, col3_pos);
            ASSERT_EQ(v3.value(), i + j);
            auto v4 = seg.scalar_at<uint64_t>(count, col4_pos);
            ASSERT_EQ(v4.value(), i * j);
            ++count;
        }
    }
}

TEST_F(VersionStoreTest, CompactIncompleteStaticSchemaRowCountIndex) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    size_t count = 0;

    std::vector<SegmentToInputFrameAdapter> data;
    StreamId symbol{"compact_me_static"};

    size_t num_incompletes = 3;
    size_t num_rows_per_incomplete = 10;
    arcticdb::proto::storage::VersionStoreConfig cfg;
    cfg.CopyFrom(test_store_->cfg());
    cfg.mutable_write_options()->set_segment_row_size(4);  // test the logic that chunks up incompletes
    cfg.mutable_write_options()->set_column_group_size(1); // check that we don't break after tripping the column
    // grouping size limit
    test_store_->configure(std::move(cfg));

    for (size_t i = 0; i < num_incompletes; ++i) {
        auto wrapper = RowCountSinkWrapper(
                symbol,
                {
                        scalar_field(DataType::UINT64, "thing1"),
                        scalar_field(DataType::UINT64, "thing2"),
                }
        );

        for (size_t j = 0; j < num_rows_per_incomplete; ++j) {
            wrapper.aggregator_.start_row(timestamp(count++))([&](auto&& rb) {
                rb.set_scalar(0, j);
                rb.set_scalar(1, num_rows_per_incomplete - j);
            });
        }

        wrapper.aggregator_.commit();
        data.emplace_back(std::move(wrapper.segment()));
    }

    std::mt19937 mt{42};
    std::shuffle(data.begin(), data.end(), mt);

    for (auto& frame : data) {
        ASSERT_TRUE(frame.segment_.is_index_sorted());
        frame.segment_.descriptor().set_sorted(SortedValue::ASCENDING);
        test_store_->write_parallel_frame(symbol, frame.input_frame_, true, false, std::nullopt);
    }

    auto vit = test_store_->compact_incomplete(symbol, false, false, true);
    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result =
            test_store_->read_dataframe_version(symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data);
    const auto& seg = std::get<PandasOutputFrame>(read_result.frame_data).frame();
    ASSERT_EQ(seg.row_count(), num_rows_per_incomplete * num_incompletes);

    auto col1_pos = seg.column_index("thing1").value();
    auto col2_pos = seg.column_index("thing2").value();

    for (size_t i = 0; i < num_incompletes; ++i) {
        for (size_t j = 0; j < num_rows_per_incomplete; ++j) {
            auto v1 = seg.scalar_at<uint64_t>((i * num_rows_per_incomplete) + j, col1_pos);
            auto v2 = seg.scalar_at<uint64_t>((i * num_rows_per_incomplete) + j, col2_pos);
            ASSERT_EQ(v1.value() + v2.value(), num_rows_per_incomplete);
        }
    }
}

TEST_F(VersionStoreTest, GetIncompleteSymbols) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    std::string stream_id1{"thing1"};
    auto wrapper1 = get_test_simple_frame(stream_id1, 15, 2);
    auto& frame1 = wrapper1.frame_;
    test_store_->append_incomplete_frame(stream_id1, std::move(frame1), true);

    std::string stream_id2{"thing2"};
    auto wrapper2 = get_test_simple_frame(stream_id2, 15, 2);
    auto& frame2 = wrapper2.frame_;
    test_store_->append_incomplete_frame(stream_id2, std::move(frame2), true);

    std::string stream_id3{"thing3"};
    auto wrapper3 = get_test_simple_frame(stream_id3, 15, 2);
    auto& frame3 = wrapper3.frame_;
    test_store_->append_incomplete_frame(stream_id3, std::move(frame3), true);

    std::set<StreamId> expected{stream_id1, stream_id2, stream_id3};
    auto result = test_store_->get_incomplete_symbols();
    ASSERT_EQ(result, expected);
}

TEST_F(VersionStoreTest, StressBatchWrite) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    std::vector<StreamId> symbols;
    std::vector<TestTensorFrame> wrappers;
    std::vector<std::shared_ptr<pipelines::InputFrame>> frames;
    std::vector<VersionId> version_ids;
    std::vector<std::shared_ptr<DeDupMap>> dedup_maps;

    for (int i = 0; i < 100; ++i) {
        auto symbol = fmt::format("symbol_{}", i);
        symbols.emplace_back(symbol);
        version_ids.push_back(0);
        dedup_maps.push_back(std::shared_ptr<DeDupMap>{});

        auto wrapper = get_test_simple_frame(symbol, 10000, i);
        wrappers.push_back(wrapper);
        frames.push_back(wrapper.frame_);
    }

    test_store_->batch_write_internal(std::move(version_ids), symbols, std::move(frames), dedup_maps, false).get();
}

TEST_F(VersionStoreTest, StressBatchReadUncompressed) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    std::vector<StreamId> symbols;
    for (int i = 0; i < 10; ++i) {
        auto symbol = fmt::format("symbol_{}", i);
        symbols.emplace_back(symbol);

        for (int j = 0; j < 10; ++j) {
            auto wrapper = get_test_simple_frame(symbol, 10, i + j);
            test_store_->write_versioned_dataframe_internal(symbol, std::move(wrapper.frame_), false, false, false);
        }

        for (int k = 1; k < 10; ++k) {
            test_store_->delete_version(symbol, k);
        }
    }

    std::vector<std::shared_ptr<ReadQuery>> read_queries;
    BatchReadOptions batch_read_options(true);
    batch_read_options.set_read_options(std::vector<ReadOptions>(10));
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto latest_versions = test_store_->batch_read(
            symbols, std::vector<VersionQuery>(10), read_queries, batch_read_options, handler_data
    );
    for (auto&& [idx, version] : folly::enumerate(latest_versions)) {
        auto expected =
                get_test_simple_frame(std::get<VersionedItem>(std::get<ReadResult>(version).item).symbol(), 10, idx);
        bool equal = expected.segment_ == std::get<PandasOutputFrame>(std::get<ReadResult>(version).frame_data).frame();
        ASSERT_EQ(equal, true);
    }
}

#define THREE_SIMPLE_KEYS                                                                                              \
    auto key1 = atom_key_builder()                                                                                     \
                        .version_id(1)                                                                                 \
                        .creation_ts(PilotedClock::nanos_since_epoch())                                                \
                        .content_hash(3)                                                                               \
                        .start_index(4)                                                                                \
                        .end_index(5)                                                                                  \
                        .build(id, KeyType::TABLE_INDEX);                                                              \
    auto key2 = atom_key_builder()                                                                                     \
                        .version_id(2)                                                                                 \
                        .creation_ts(PilotedClock::nanos_since_epoch())                                                \
                        .content_hash(4)                                                                               \
                        .start_index(5)                                                                                \
                        .end_index(6)                                                                                  \
                        .build(id, KeyType::TABLE_INDEX);                                                              \
    auto key3 = atom_key_builder()                                                                                     \
                        .version_id(3)                                                                                 \
                        .creation_ts(PilotedClock::nanos_since_epoch())                                                \
                        .content_hash(5)                                                                               \
                        .start_index(6)                                                                                \
                        .end_index(7)                                                                                  \
                        .build(id, KeyType::TABLE_INDEX);

TEST(VersionStore, TestReadTimestampAt) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;
    PilotedClock::reset();

    StreamId id{"test"};
    THREE_SIMPLE_KEYS

    auto [version_store, mock_store] = python_version_store_in_memory();

    auto version_map = version_store._test_get_version_map();
    version_map->write_version(mock_store, key1, std::nullopt);
    auto key = load_index_key_from_time(mock_store, version_map, id, timestamp(0));
    ASSERT_EQ(key.value().content_hash(), 3);

    version_map->write_version(mock_store, key2, key1);
    key = load_index_key_from_time(mock_store, version_map, id, timestamp(0));
    ASSERT_EQ(key.value().content_hash(), 3);
    key = load_index_key_from_time(mock_store, version_map, id, timestamp(1));
    ASSERT_EQ(key.value().content_hash(), 4);

    version_map->write_version(mock_store, key3, key2);
    key = load_index_key_from_time(mock_store, version_map, id, timestamp(0));
    ASSERT_EQ(key.value().content_hash(), 3);
    key = load_index_key_from_time(mock_store, version_map, id, timestamp(1));
    ASSERT_EQ(key.value().content_hash(), 4);
    key = load_index_key_from_time(mock_store, version_map, id, timestamp(2));
    ASSERT_EQ(key.value().content_hash(), 5);
}

TEST(VersionStore, TestReadTimestampAtInequality) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    StreamId id{"test"};

    THREE_SIMPLE_KEYS
    auto [version_store, mock_store] = python_version_store_in_memory();

    auto version_map = version_store._test_get_version_map();
    version_map->write_version(mock_store, key1, std::nullopt);
    auto key = load_index_key_from_time(mock_store, version_map, id, timestamp(1));
    ASSERT_EQ(static_cast<bool>(key), true);
    ASSERT_EQ(key.value().content_hash(), 3);
}

TEST(VersionStore, AppendRefKeyOptimisation) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);

    PilotedClock::reset();
    StreamId symbol("append_test");
    auto version_store = get_test_engine<version_store::PythonVersionStore>();
    auto version_map = version_store._test_get_version_map();
    auto store = version_store._test_get_store();
    size_t num_rows{5};
    size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    // Append v0
    auto test_frame_0 = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store::AppendOptions append_options{.upsert = true};
    version_store.append_internal(symbol, std::move(test_frame_0.frame_), append_options);
    append_options.upsert = false;

    // Append v1
    start_val += num_rows;
    auto test_frame_1 = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.append_internal(symbol, std::move(test_frame_1.frame_), append_options);

    // Snapshot and delete
    std::cout << "Snap" << '\n';
    std::map<StreamId, VersionId> vers;
    py::object user_meta;
    std::vector<StreamId> syms;
    version_store.snapshot("blah", py::none(), syms, vers, false);
    version_store.delete_version(symbol, 1);

    // Append v2
    start_val += num_rows;
    auto test_frame_2 = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.append_internal(symbol, std::move(test_frame_2.frame_), append_options);

    uint64_t version_id = 1;
    // Test that v1 is visible when deleted versions are included
    auto entry_deleted = std::make_shared<VersionMapEntry>(symbol);
    version_map->load_via_ref_key(
            store,
            symbol,
            LoadStrategy{LoadType::DOWNTO, LoadObjective::INCLUDE_DELETED, static_cast<SignedVersionId>(version_id)},
            entry_deleted
    );

    auto all_index_keys = entry_deleted->get_indexes(true);
    auto it = std::ranges::find(all_index_keys, version_id, &AtomKeyPacked::version_id);
    ASSERT_TRUE(it != std::end(all_index_keys));

    // Test that v1 is not visible when only undeleted versions are queried
    auto entry_undeleted = std::make_shared<VersionMapEntry>(symbol);
    version_map->load_via_ref_key(
            store,
            symbol,
            LoadStrategy{LoadType::DOWNTO, LoadObjective::UNDELETED_ONLY, static_cast<SignedVersionId>(version_id)},
            entry_undeleted
    );

    all_index_keys = entry_undeleted->get_indexes(true);
    it = std::ranges::find(all_index_keys, version_id, &AtomKeyPacked::version_id);
    ASSERT_TRUE(it == std::end(all_index_keys));
}

TEST(VersionStore, UpdateWithin) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    ScopedConfig reload_interval("VersionMap.ReloadInterval", 0);

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{10, 15};
    constexpr size_t update_val{100};
    auto update_frame =
            get_test_frame<TimeseriesIndex>(symbol, fields, update_range.diff(), update_range.first, update_val);
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, false, false);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows; ++i) {
        const uint8_t expected = update_range.contains(i) ? i + update_val : i;
        const auto value = seg.scalar_at<uint8_t>(i, 1u).value();
        EXPECT_EQ(expected, value);
    }
}

TEST(VersionStore, UpdateBefore) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{10};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{0, 10};
    constexpr size_t update_val{1};
    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, false, false);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows + update_range.diff(); ++i) {
        const auto expected = update_range.contains(i) ? i + update_val : i;
        const auto value = seg.scalar_at<uint8_t>(i, 1u).value();
        ASSERT_EQ(value, expected);
    }
}

TEST(VersionStore, UpdateAfter) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{100, 110};
    constexpr size_t update_val{1};
    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, false, false);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows + update_range.diff(); ++i) {
        const auto expected = update_range.contains(i) ? i + update_val : i;
        const auto value = seg.scalar_at<uint8_t>(i, 1u).value();
        ASSERT_EQ(value, expected);
    }
}

TEST(VersionStore, UpdateIntersectBefore) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{5};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{0, 10};
    constexpr size_t update_val{1};
    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, false, false);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows + 5; ++i) {
        const auto expected = update_range.contains(i) ? i + update_val : i;
        const auto value = seg.scalar_at<uint8_t>(i, 1u).value();
        ASSERT_EQ(value, expected);
    }
}

TEST(VersionStore, UpdateIntersectAfter) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{95, 105};
    constexpr size_t update_val{1};
    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, false, false);

    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, ReadOptions{}, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows + 5; ++i) {
        const auto expected = update_range.contains(i) ? i + update_val : i;
        const auto value = seg.scalar_at<uint8_t>(i, 1u).value();
        ASSERT_EQ(value, expected);
    }
}

TEST(VersionStore, UpdateWithinSchemaChange) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};
    constexpr size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{10, 15};
    constexpr size_t update_val{1};

    const std::array update_fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing5")
    };

    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, update_fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, true, false);

    ReadOptions read_options;
    read_options.set_dynamic_schema(true);
    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, read_options, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows; ++i) {
        auto expected = update_range.contains(i) ? i + update_val : i;
        const auto val1 = seg.scalar_at<uint8_t>(i, 1u).value();
        check_value(val1, expected);

        expected = update_range.contains(i) ? 0 : i;
        const auto val2 = seg.scalar_at<uint16_t>(i, 4u).value();
        check_value(val2, expected);

        expected = !update_range.contains(i) ? 0 : i + update_val;
        const auto val3 = seg.scalar_at<uint16_t>(i, 5u).value();
        check_value(val3, expected);
    }
}

TEST(VersionStore, UpdateWithinTypeAndSchemaChange) {
    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("update_schema");
    arcticdb::proto::storage::VersionStoreConfig version_store_cfg;
    version_store_cfg.mutable_write_options()->set_dynamic_schema(true);
    auto version_store = get_test_engine({version_store_cfg});
    constexpr size_t num_rows{100};
    constexpr size_t start_val{0};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, start_val);
    version_store.write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);

    constexpr RowRange update_range{10, 15};
    constexpr size_t update_val{1};

    const std::array update_fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT16, "thing2"),
            scalar_field(DataType::UINT32, "thing3"),
            scalar_field(DataType::UINT32, "thing5")
    };

    auto update_frame = get_test_frame<stream::TimeseriesIndex>(
            symbol, update_fields, update_range.diff(), update_range.first, update_val
    );
    version_store.update_internal(symbol, UpdateQuery{}, std::move(update_frame.frame_), false, true, false);

    ReadOptions read_options;
    read_options.set_dynamic_schema(true);
    auto read_query = std::make_shared<ReadQuery>();
    register_native_handler_data_factory();
    auto handler_data =
            std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(OutputFormat::NATIVE));
    auto read_result = version_store.read_dataframe_version_internal(
            symbol, VersionQuery{}, read_query, read_options, handler_data
    );
    const auto& seg = read_result.root_.frame_and_descriptor_.frame_;

    for (auto i = 0u; i < num_rows; ++i) {
        auto expected = update_range.contains(i) ? i + update_val : i;
        const auto val1 = seg.scalar_at<uint8_t>(i, 1u).value();
        check_value(val1, expected);

        expected = update_range.contains(i) ? 0 : i;
        const auto val2 = seg.scalar_at<uint16_t>(i, 4u).value();
        check_value(val2, expected);

        expected = !update_range.contains(i) ? 0 : i + update_val;
        const auto val3 = seg.scalar_at<uint32_t>(i, 5u).value();
        check_value(val3, expected);
    }
}

TEST(VersionStore, TestWriteAppendMapHead) {

    using namespace arcticdb;
    using namespace arcticdb::storage;
    using namespace arcticdb::stream;
    using namespace arcticdb::pipelines;

    PilotedClock::reset();
    const StreamId symbol("append");
    auto version_store = get_test_engine();
    constexpr size_t num_rows{100};

    const std::array fields{
            scalar_field(DataType::UINT8, "thing1"),
            scalar_field(DataType::UINT8, "thing2"),
            scalar_field(DataType::UINT16, "thing3"),
            scalar_field(DataType::UINT16, "thing4")
    };

    auto key = atom_key_builder()
                       .version_id(0)
                       .creation_ts(PilotedClock::nanos_since_epoch())
                       .content_hash(0)
                       .build(symbol, KeyType::APPEND_DATA);

    auto descriptor = StreamDescriptor{
            symbol,
            IndexDescriptorImpl{IndexDescriptorImpl::Type::TIMESTAMP, 1u},
            std::make_shared<FieldCollection>(fields_from_range(fields))
    };
    write_head(version_store._test_get_store(), key, num_rows);
    auto [next_key, total_rows] = read_head(version_store._test_get_store(), symbol);
    ASSERT_EQ(next_key, key);
    ASSERT_EQ(total_rows, num_rows);
}

TEST(DeleteIncompleteKeysOnExit, TestDeleteIncompleteKeysOnExit) {
    using namespace arcticdb;

    auto version_store_ptr = test_store("testlib");
    auto version_store = *version_store_ptr;
    auto store = version_store._test_get_store();
    std::string stream_id{"sym"};
    auto pipeline_context = std::make_shared<PipelineContext>();
    pipeline_context->stream_id_ = stream_id;
    auto get_staged_keys = [store]() {
        std::unordered_set<AtomKey> res;
        store->iterate_type(KeyType::APPEND_DATA, [&](VariantKey&& found_key) { res.emplace(to_atom(found_key)); });
        return res;
    };
    auto wrapper1 = get_test_simple_frame(stream_id, 15, 2);
    auto& frame1 = wrapper1.frame_;
    auto wrapper2 = get_test_simple_frame(stream_id, 15, 2);
    auto& frame2 = wrapper2.frame_;
    auto staged_keys_1 =
            version_store.write_parallel_frame(stream_id, frame1, true, false, std::nullopt).staged_segments;
    auto staged_keys_2 =
            version_store.write_parallel_frame(stream_id, frame2, true, false, std::nullopt).staged_segments;
    ASSERT_EQ(staged_keys_1.size(), 1);
    ASSERT_EQ(staged_keys_2.size(), 1);

    auto wrapper3 = get_test_simple_frame(stream_id, 15, 2);
    auto& frame3 = wrapper3.frame_;
    auto staged_result_3 = version_store.write_parallel_frame(stream_id, frame3, true, false, std::nullopt);
    const auto& staged_keys_3 = staged_result_3.staged_segments;
    ASSERT_EQ(staged_keys_3.size(), 1);

    const auto staged_keys = get_staged_keys();
    ASSERT_EQ(staged_keys.size(), 3);

    auto stage_results = std::make_optional(std::vector{staged_result_3});

    CompactIncompleteParameters params;
    params.via_iteration_ = true;
    params.delete_staged_data_on_failure_ = true;
    params.stage_results = stage_results;
    {
        auto delete_tombstone_keys_on_exit = version_store::get_delete_keys_on_failure(pipeline_context, store, params);
    }

    // Doesn't touch the other keys when staged result is provided
    auto staged_keys_1_and_2 = std::unordered_set{staged_keys_1[0], staged_keys_2[0]};
    ASSERT_EQ(get_staged_keys(), staged_keys_1_and_2);

    // Providing a non-existent key is fine
    {
        auto delete_tombstone_keys_on_exit = version_store::get_delete_keys_on_failure(pipeline_context, store, params);
    }
    ASSERT_EQ(get_staged_keys(), staged_keys_1_and_2);

    // Providing no stage result deletes everything
    params.stage_results = std::nullopt;
    {
        auto delete_tombstone_keys_on_exit = version_store::get_delete_keys_on_failure(pipeline_context, store, params);
    }
    auto staged_keys_final = get_staged_keys();
    ASSERT_EQ(staged_keys_final.size(), 0);
}

namespace {
struct DeleteTreesStatsFixture {
    arcticdb::version_store::PythonVersionStore pvs;
    std::shared_ptr<arcticdb::Store> store;
    std::shared_ptr<arcticdb::VersionMap> version_map;
    arcticdb::StreamId sym;
    arcticdb::entity::AtomKey k0;
    arcticdb::entity::AtomKey k1;
    arcticdb::entity::AtomKey k2;
};

DeleteTreesStatsFixture make_three_version_fixture(const std::string& library_name) {
    auto pvs = arcticdb::get_test_engine<arcticdb::version_store::PythonVersionStore>({}, library_name);
    auto store = pvs._test_get_store();
    auto version_map = pvs._test_get_version_map();
    arcticdb::StreamId sym{library_name + "_sym"};
    auto k0 = write_version_frame(sym, 0, pvs, 5);
    auto k1 = write_version_frame(sym, 1, pvs, 5);
    auto k2 = write_version_frame(sym, 2, pvs, 5);
    return {std::move(pvs),
            std::move(store),
            std::move(version_map),
            std::move(sym),
            std::move(k0),
            std::move(k1),
            std::move(k2)};
}
} // namespace

TEST(DeleteTreesResponsiblyStats, CountsConsideredAndDeleted) {
    using namespace arcticdb;
    auto f = make_three_version_fixture("dtr_stats_basic");

    version_store::PreDeleteChecks checks{false, false, false, false, {}};
    MasterSnapshotMap empty_snap_map;
    auto stats =
            version_store::delete_trees_responsibly(
                    f.store, f.version_map, {f.k0, f.k1, f.k2}, empty_snap_map, std::nullopt, checks, /*dry_run=*/false
            )
                    .get();

    EXPECT_EQ(stats.index_keys_considered, 3u);
    EXPECT_EQ(stats.index_keys_protected_by_snapshots, 0u);
    EXPECT_EQ(stats.index_keys_deleted, 3u);
    EXPECT_EQ(stats.column_stats_keys_deleted, 3u);
    EXPECT_EQ(stats.data_keys_deleted, 3u);
    EXPECT_EQ(stats.data_keys_considered, 3u);
}

TEST(DeleteTreesResponsiblyStats, CountsKeysProtectedBySnapshots) {
    using namespace arcticdb;
    auto f = make_three_version_fixture("dtr_stats_snap");

    MasterSnapshotMap snap_map;
    snap_map[f.sym][f.k1].insert(SnapshotId{"snap1"});

    version_store::PreDeleteChecks checks{true, false, false, false, {}};
    auto stats = version_store::delete_trees_responsibly(
                         f.store, f.version_map, {f.k0, f.k1, f.k2}, snap_map, std::nullopt, checks, /*dry_run=*/false
    )
                         .get();

    EXPECT_EQ(stats.index_keys_considered, 3u);
    EXPECT_EQ(stats.index_keys_protected_by_snapshots, 1u);
    EXPECT_EQ(stats.index_keys_deleted, 2u);
    EXPECT_EQ(stats.column_stats_keys_deleted, 2u);
    EXPECT_EQ(stats.data_keys_considered, 2u);
    EXPECT_EQ(stats.data_keys_deleted, 2u);
}

TEST(DeleteTreesResponsiblyStats, DryRunReportsCountsButDoesNotDelete) {
    using namespace arcticdb;
    auto f = make_three_version_fixture("dtr_stats_dry");

    version_store::PreDeleteChecks checks{false, false, false, false, {}};
    MasterSnapshotMap empty_snap_map;
    auto stats =
            version_store::delete_trees_responsibly(
                    f.store, f.version_map, {f.k0, f.k1, f.k2}, empty_snap_map, std::nullopt, checks, /*dry_run=*/true
            )
                    .get();

    EXPECT_EQ(stats.index_keys_considered, 3u);
    EXPECT_EQ(stats.index_keys_protected_by_snapshots, 0u);
    EXPECT_EQ(stats.index_keys_deleted, 3u);
    EXPECT_EQ(stats.column_stats_keys_deleted, 3u);
    EXPECT_EQ(stats.data_keys_considered, 3u);
    EXPECT_EQ(stats.data_keys_deleted, 3u);

    EXPECT_TRUE(f.store->key_exists(f.k0).get());
    EXPECT_TRUE(f.store->key_exists(f.k1).get());
    EXPECT_TRUE(f.store->key_exists(f.k2).get());
}

TEST(DeleteTreesResponsiblyStats, IndexKeyWithMultipleDataKeys) {
    using namespace arcticdb;
    using namespace arcticdb::pipelines;

    auto pvs = get_test_engine<version_store::PythonVersionStore>({}, "dtr_stats_multi_data");
    auto store = pvs._test_get_store();
    auto version_map = pvs._test_get_version_map();

    StreamId sym{"dtr_multi_data_sym"};
    auto wrapper = get_test_simple_frame(sym, /*num_rows=*/4, /*start_val=*/0);
    SlicingPolicy slicing = FixedSlicer{/*col_per_slice=*/127, /*row_per_slice=*/2};
    auto index_key =
            write_frame(IndexPartialKey{sym, 0}, wrapper.frame_, slicing, store, std::make_shared<DeDupMap>()).get();

    version_store::PreDeleteChecks checks{false, false, false, false, {}};
    MasterSnapshotMap empty_snap_map;
    auto stats = version_store::delete_trees_responsibly(
                         store, version_map, {index_key}, empty_snap_map, std::nullopt, checks, /*dry_run=*/false
    )
                         .get();

    EXPECT_EQ(stats.index_keys_considered, 1u);
    EXPECT_EQ(stats.index_keys_protected_by_snapshots, 0u);
    EXPECT_EQ(stats.index_keys_deleted, 1u);
    EXPECT_EQ(stats.column_stats_keys_deleted, 1u);
    EXPECT_EQ(stats.data_keys_considered, 2u);
    EXPECT_EQ(stats.data_keys_deleted, 2u);
}

TEST(DeleteTreesResponsiblyStats, DataKeysConsideredCountsBeforeExclusion) {
    using namespace arcticdb;
    using namespace arcticdb::pipelines;

    auto pvs = get_test_engine<version_store::PythonVersionStore>({}, "store");
    auto store = pvs._test_get_store();
    auto version_map = pvs._test_get_version_map();

    StreamId sym{"sym"};
    SlicingPolicy slicing = FixedSlicer{/*col_per_slice=*/127, /*row_per_slice=*/2};

    auto wrapper0 = get_test_simple_frame(sym, /*num_rows=*/4, /*start_val=*/0);
    auto k0 = write_frame(IndexPartialKey{sym, 0}, wrapper0.frame_, slicing, store, std::make_shared<DeDupMap>()).get();

    auto de_dup_map = std::make_shared<DeDupMap>();
    for (const auto& data_key : get_data_keys(store, k0, storage::ReadKeyOpts{})) {
        de_dup_map->insert_key(data_key);
    }
    auto wrapper1 = get_test_simple_frame(sym, /*num_rows=*/4, /*start_val=*/0);
    auto k1 = write_frame(IndexPartialKey{sym, 1}, wrapper1.frame_, slicing, store, de_dup_map).get();

    version_store::PreDeleteChecks checks{
            /*snapshots=*/false, /*version_visible=*/false, /*prev_version=*/false, /*next_version=*/false, {k1}
    };
    MasterSnapshotMap empty_snap_map;
    auto stats = version_store::delete_trees_responsibly(
                         store, version_map, {k0}, empty_snap_map, std::nullopt, checks, /*dry_run=*/false
    )
                         .get();

    EXPECT_EQ(stats.index_keys_considered, 1u);
    EXPECT_EQ(stats.index_keys_deleted, 1u);
    EXPECT_EQ(stats.data_keys_considered, 2u);
    EXPECT_EQ(stats.data_keys_deleted, 0u);
}
