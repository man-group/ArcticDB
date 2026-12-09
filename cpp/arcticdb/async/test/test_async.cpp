/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/storage/common.hpp>
#include <arcticdb/storage/config_resolvers.hpp>
#include <arcticdb/storage/library_index.hpp>
#include <arcticdb/async/async_store.hpp>
#include <arcticdb/pipeline/frame_slice.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/util/test/config_common.hpp>
#include <arcticdb/util/test/generators.hpp>
#include <arcticdb/toolbox/query_stats.hpp>
#include <arcticdb/util/collection_utils.hpp>

#include <folly/executors/ThreadPoolExecutor.h>
#include <folly/system/ThreadName.h>
#include <arcticdb/log/log.hpp>
#include <spdlog/sinks/base_sink.h>

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include <arcticdb/storage/s3/s3_storage.hpp>
#include <arcticdb/storage/s3/s3_client_wrapper.hpp>
#include <arcticdb/storage/mock/s3_mock_client.hpp>
#include <arcticdb/storage/s3/detail-inl.hpp>
#include <arcticdb/storage/mock/storage_mock_client.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/util/key_utils.hpp>
#include <aws/core/Aws.h>

using namespace arcticdb;
namespace aa = arcticdb::async;
namespace as = arcticdb::storage;

TEST(Async, SinkBasic) {
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("lmdb_local");
    as::LibraryPath library_path{"a", "b"};

    auto env_config = arcticdb::get_test_environment_config(library_path, storage_name, environment_name);
    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    as::UserAuth au{"abc"};
    auto lib = library_index.get_library(library_path, as::OpenMode::WRITE, au, as::NativeVariantStorage());
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();
    aa::TaskScheduler sched{1};

    auto seg = SegmentInMemory();
    aa::EncodeAtomTask enc{
            entity::KeyType::GENERATION,
            entity::VersionId{6},
            NumericId{123},
            NumericId{456},
            timestamp{457},
            entity::NumericIndex{999},
            std::move(seg),
            codec_opt,
            EncodingVersion::V2
    };

    auto v = sched.submit_cpu_task(std::move(enc)).via(&aa::io_executor()).thenValue(aa::WriteSegmentTask{lib}).get();

    HashAccum h;
    auto default_content_hash = h.digest();

    ASSERT_EQ(
            entity::atom_key_builder()
                    .gen_id(6)
                    .start_index(456)
                    .end_index(457)
                    .creation_ts(999)
                    .content_hash(default_content_hash)
                    .build(NumericId{123}, entity::KeyType::GENERATION),
            to_atom(v)
    );
}

TEST(Async, DeDupTest) {
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("lmdb_local");
    as::LibraryPath library_path{"a", "b"};

    auto env_config = arcticdb::get_test_environment_config(library_path, storage_name, environment_name);
    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    as::UserAuth au{"abc"};
    auto lib = library_index.get_library(library_path, as::OpenMode::WRITE, au, storage::NativeVariantStorage());
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();
    aa::AsyncStore store(lib, *codec_opt, EncodingVersion::V2);
    auto seg = SegmentInMemory();

    std::vector<std::pair<PartialKey, SegmentInMemory>> key_segments;

    key_segments.emplace_back(PartialKey{KeyType::TABLE_DATA, 1, "", NumericIndex{0}, NumericIndex{1}}, seg);
    key_segments.emplace_back(PartialKey{KeyType::TABLE_DATA, 2, "", NumericIndex{1}, NumericIndex{2}}, seg);

    HashAccum h;
    auto default_content_hash = h.digest();

    auto de_dup_map = std::make_shared<DeDupMap>();
    auto k = entity::atom_key_builder()
                     .gen_id(3)
                     .start_index(0)
                     .end_index(1)
                     .creation_ts(999)
                     .content_hash(default_content_hash)
                     .build("", entity::KeyType::TABLE_DATA);
    de_dup_map->insert_key(k);

    std::vector<folly::Future<arcticdb::pipelines::SliceAndKey>> slice_key_futures;
    for (auto& [key, segment] : key_segments) {
        auto input = std::make_tuple<PartialKey, SegmentInMemory, FrameSlice>(std::move(key), std::move(segment), {});
        auto fut = folly::makeFuture(std::move(input));
        slice_key_futures.emplace_back(store.async_write(std::move(fut), de_dup_map));
    }
    auto slice_keys = folly::collect(slice_key_futures).get();
    auto keys = util::reserve_vector<AtomKey>(slice_keys.size());
    for (const auto& slice_key : slice_keys)
        keys.emplace_back(slice_key.key());

    // The first key will be de-duped, second key will be fresh because indexes dont match
    ASSERT_EQ(2ULL, keys.size());
    ASSERT_EQ(k, keys[0]);
    ASSERT_NE(k, keys[1]);
    ASSERT_NE(999, keys[1].creation_ts());
    ASSERT_EQ(2, keys[1].version_id());
}

struct MaybeThrowTask : arcticdb::async::BaseTask {
    bool do_throw_;
    explicit MaybeThrowTask(bool do_throw) : do_throw_(do_throw) {}

    folly::Unit operator()() const {
        using namespace arcticdb;
        util::check(!do_throw_, "Test intentionally throwing");
        return folly::Unit{};
    }
};

TEST(Async, CollectWithThrow) {
    std::vector<folly::Future<folly::Unit>> stuff;
    using namespace arcticdb;

    async::TaskScheduler sched{20};
    try {
        for (auto i = 0u; i < 1000; ++i) {
            stuff.push_back(sched.submit_io_task(MaybeThrowTask(i == 3)));
        }
        auto vec_fut = folly::collectAll(stuff).get();
    } catch (std::exception&) {
        ARCTICDB_DEBUG(log::version(), "Caught something");
    }

    ARCTICDB_DEBUG(log::version(), "Collect returned");
}

TEST(Async, QueryStatsDemo) {
    using namespace arcticdb::query_stats;
    class EnableQueryStatsRAII {
      public:
        EnableQueryStatsRAII() { QueryStats::instance()->enable(); }
        ~EnableQueryStatsRAII() {
            QueryStats::instance()->disable();
            QueryStats::instance()->reset_stats();
        }
    };
    EnableQueryStatsRAII enable_query_stats;
    async::TaskScheduler sched{20, 20};
    auto work = [&]() {
        std::vector<folly::Future<folly::Unit>> stuff;
        {
            stuff.push_back(sched.submit_cpu_task(MaybeThrowTask(false))
                                    .thenValue([](auto) {
                                        auto query_stat_operation_time = query_stats::add_task_count_and_time(
                                                query_stats::TaskType::S3_ListObjectsV2, KeyType::SYMBOL_LIST
                                        );
                                        std::this_thread::sleep_for(std::chrono::milliseconds(1)
                                        ); // For verifying call duration calculation
                                        query_stats::add(
                                                query_stats::TaskType::S3_ListObjectsV2,
                                                KeyType::SYMBOL_LIST,
                                                StatType::COUNT,
                                                1
                                        );
                                        query_stats::add(
                                                query_stats::TaskType::S3_ListObjectsV2,
                                                KeyType::SYMBOL_LIST,
                                                StatType::COUNT,
                                                10
                                        );
                                        return folly::Unit{};
                                    })
                                    .via(&async::io_executor()));
            stuff.push_back(sched.submit_io_task(MaybeThrowTask(false))
                                    .thenValue([](auto) {
                                        auto query_stat_operation_time = query_stats::add_task_count_and_time(
                                                query_stats::TaskType::S3_ListObjectsV2, KeyType::SYMBOL_LIST
                                        );
                                        query_stats::add(
                                                query_stats::TaskType::S3_ListObjectsV2,
                                                KeyType::SYMBOL_LIST,
                                                StatType::COUNT,
                                                2
                                        );
                                        return folly::Unit{};
                                    })
                                    .thenValue([](auto) {
                                        throw std::runtime_error("Test exception"
                                        ); // Exception will not affect query stats
                                    })
                                    .thenValue([](auto) {
                                        // Below won't be logged as preceeding task throws
                                        auto query_stat_operation_time = query_stats::add_task_count_and_time(
                                                query_stats::TaskType::S3_ListObjectsV2, KeyType::SYMBOL_LIST
                                        );
                                        query_stats::add(
                                                query_stats::TaskType::S3_ListObjectsV2,
                                                KeyType::SYMBOL_LIST,
                                                StatType::COUNT,
                                                3
                                        );
                                        return folly::Unit{};
                                    }));
            folly::collectAll(stuff).get();
        }
    };
    std::thread t1(work), t2(work); // mimic multithreading at python level
    t1.join();
    t2.join();
    auto result = QueryStats::instance()->get_stats()["storage_operations"]["S3_ListObjectsV2"]["SYMBOL_LIST"];
    ASSERT_TRUE(result["total_time_ms"] > 0);
    ASSERT_EQ(result["count"], 30);
}

using IndexSegmentReader = int;

static int get_index_segment_reader_impl(arcticdb::StreamId id) {
    std::cout << "Getting " << fmt::format("{}", id) << '\n';
    return 5;
}

static folly::Future<int> get_index_segment_reader(folly::Future<arcticdb::StreamId>&& fut) {
    return std::move(fut).via(&arcticdb::async::io_executor()).thenValue(get_index_segment_reader_impl);
}

static std::string do_read_impl(IndexSegmentReader&& idx) { return fmt::format("{}", idx); }

static folly::Future<std::string> do_read(folly::Future<IndexSegmentReader>&& fut) {
    return std::move(fut).via(&arcticdb::async::cpu_executor()).thenValue(do_read_impl);
}

TEST(Async, SemiFuturePassing) {
    using namespace folly;
    using namespace arcticdb;
    Promise<StreamId> p;
    Future<StreamId> f = p.getFuture();
    auto f2 = get_index_segment_reader(std::move(f));

    auto f3 = do_read(std::move(f2));
    p.setValue("symbol");
    auto thing = std::move(f3).get();
    std::cout << thing << '\n';
}

static folly::Future<int> num_slices(folly::Future<int>&& f) {
    return std::move(f).thenValue([](auto x) { return x; });
}

struct Thing : arcticdb::async::BaseTask {
    int x_;

    explicit Thing(int x) : x_(x) {}

    int operator()() const { return x_ + 2; }
};

static auto multiplex(folly::Future<int>&& n) {
    using namespace arcticdb;

    return std::move(n).thenValue([](auto i) {
        auto futures = util::reserve_vector<folly::Future<int>>(i);
        for (auto x = 0; x < i; ++x) {
            futures.push_back(async::submit_cpu_task(Thing{x}));
        }
        return folly::collect(futures);
    });
}

TEST(Async, DynamicSizing) {
    using namespace folly;
    using namespace arcticdb;
    Promise<int> p;
    Future<int> f = p.getFuture();
    auto f1 = num_slices(std::move(f));
    auto f2 = multiplex(std::move(f1));
    p.setValue(5);
    (void)std::move(f2).get();
}

TEST(Async, DefaultThreadCounts) {
    {
        ScopedConfig cpu_config({{"VersionStore.NumCPUThreads", std::nullopt}});
        ScopedConfig io_config({{"VersionStore.NumIOThreads", std::nullopt}});
        ASSERT_EQ(
                arcticdb::async::get_default_io_count(),
                static_cast<int>(arcticdb::async::get_default_cpu_count() * 1.5)
        );
    }
    {
        ScopedConfig cpu_config("VersionStore.NumCPUThreads", 7);
        ASSERT_EQ(arcticdb::async::get_default_cpu_count(), 7);
    }
    {
        ScopedConfig io_config("VersionStore.NumIOThreads", 11);
        ASSERT_EQ(arcticdb::async::get_default_io_count(), 11);
        ASSERT_EQ(arcticdb::async::get_default_io_count(5), 11);
    }
    {
        ScopedConfig io_config({{"VersionStore.NumIOThreads", std::nullopt}});
        ASSERT_EQ(arcticdb::async::get_default_io_count(5), 7);
    }
}

TEST(Async, IsInitialized) {
    ASSERT_TRUE(arcticdb::async::TaskScheduler::instance() != nullptr);
    ASSERT_TRUE(arcticdb::async::TaskScheduler::is_initialized());
}

TEST(Async, NumCoresCgroupV1) {
    std::string test_path{"./test_v1"};
    std::string cpu_quota_path{"./test_v1/cpu/cpu.cfs_quota_us"};
    std::string cpu_period_path{"./test_v1/cpu/cpu.cfs_period_us"};
    std::filesystem::create_directories("./test_v1/cpu");

    // Test the happy path
    std::ofstream cpuset(cpu_quota_path);
    cpuset << "100000\n";
    cpuset.close();

    std::ofstream cpuset2(cpu_period_path);
    cpuset2 << "100000\n";
    cpuset2.close();

    int64_t def_cpu_core = arcticdb::async::get_default_num_cpus(test_path);

    int64_t hardware_cpu_count = std::thread::hardware_concurrency() == 0 ? 16 : std::thread::hardware_concurrency();
#ifdef _WIN32
    ASSERT_EQ(hardware_cpu_count, def_cpu_core);
#else
    ASSERT_EQ(1, def_cpu_core);

    // test the error value path
    std::ofstream cpuset3(cpu_period_path);
    cpuset3 << "-1\n";
    cpuset3.close();

    def_cpu_core = arcticdb::async::get_default_num_cpus(test_path);

    ASSERT_EQ(hardware_cpu_count, def_cpu_core);

    // test the string value path - should raise an exception
    std::ofstream cpuset4(cpu_period_path);
    cpuset4 << "test\n";
    cpuset4.close();

    ASSERT_THROW(arcticdb::async::get_default_num_cpus(test_path), std::invalid_argument);
#endif
}

TEST(Async, NumCoresCgroupV2) {
    std::string test_path{"./test_v2"};
    std::string cpu_max_path{"./test_v2/cpu.max"};
    std::filesystem::create_directories(test_path);

    // Test the happy path
    std::ofstream cpuset(cpu_max_path);
    cpuset << "100000 100000\n";
    cpuset.close();

    int64_t def_cpu_core = arcticdb::async::get_default_num_cpus(test_path);

    int64_t hardware_cpu_count = std::thread::hardware_concurrency() == 0 ? 16 : std::thread::hardware_concurrency();
#ifdef _WIN32
    ASSERT_EQ(hardware_cpu_count, def_cpu_core);
#else
    ASSERT_EQ(1, def_cpu_core);

    // test the error value path
    std::ofstream cpuset2(cpu_max_path);
    cpuset2 << "-1 100000\n";
    cpuset2.close();

    def_cpu_core = arcticdb::async::get_default_num_cpus(test_path);

    ASSERT_EQ(hardware_cpu_count, def_cpu_core);

    // test the max value - should be the hardware cpu count
    std::ofstream cpuset3(cpu_max_path);
    cpuset3 << "max 100000\n";
    cpuset3.close();

    def_cpu_core = arcticdb::async::get_default_num_cpus(test_path);

    ASSERT_EQ(hardware_cpu_count, def_cpu_core);

    // test the string value path - should raise an exception
    std::ofstream cpuset4(cpu_max_path);
    cpuset4 << "test 100000\n";
    cpuset4.close();

    ASSERT_THROW(arcticdb::async::get_default_num_cpus(test_path), std::invalid_argument);
#endif
}

static std::shared_ptr<arcticdb::Store> create_store(
        const storage::LibraryPath& library_path, as::LibraryIndex& library_index, const storage::UserAuth& user_auth,
        std::shared_ptr<proto::encoding::VariantCodec>& codec_opt
) {
    auto lib = library_index.get_library(library_path, as::OpenMode::WRITE, user_auth, storage::NativeVariantStorage());
    auto store = aa::AsyncStore(lib, *codec_opt, EncodingVersion::V1);
    return std::make_shared<aa::AsyncStore<>>(std::move(store));
}

TEST(Async, CopyCompressedInterStore) {
    using namespace arcticdb::async;

    // Given
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("storage_name");
    as::LibraryPath library_path{"a", "b"};

    auto config = proto::nfs_backed_storage::Config();
    config.set_use_mock_storage_for_testing(true);

    auto env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(config)
    );

    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    as::UserAuth user_auth{"abc"};
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();

    auto source_store = create_store(library_path, library_index, user_auth, codec_opt);

    // When - we write a key to the source and copy it
    const arcticdb::entity::RefKey& key = arcticdb::entity::RefKey{"abc", KeyType::VERSION_REF};
    auto segment_in_memory = get_test_frame<arcticdb::stream::TimeseriesIndex>("symbol", {}, 10, 0).segment_;
    auto row_count = segment_in_memory.row_count();
    ASSERT_GT(row_count, 0);
    auto segment = encode_dispatch(std::move(segment_in_memory), *codec_opt, arcticdb::EncodingVersion::V1);
    (void)segment.calculate_size();
    source_store->write_compressed_sync(as::KeySegmentPair{key, std::move(segment)});

    auto targets = std::vector<std::shared_ptr<arcticdb::Store>>{
            create_store(library_path, library_index, user_auth, codec_opt),
            create_store(library_path, library_index, user_auth, codec_opt),
            create_store(library_path, library_index, user_auth, codec_opt)
    };

    CopyCompressedInterStoreTask task{
            key, std::nullopt, false, false, source_store, targets, std::shared_ptr<BitRateStats>()
    };

    arcticdb::async::TaskScheduler sched{1};
    auto res = sched.submit_io_task(std::move(task)).get();

    // Then
    ASSERT_TRUE(std::holds_alternative<CopyCompressedInterStoreTask::AllOk>(res));
    for (const auto& target_store : targets) {
        auto read_result = target_store->read_sync(key);
        ASSERT_EQ(std::get<RefKey>(read_result.first), key);
        ASSERT_EQ(read_result.second.row_count(), row_count);
    }
}

TEST(Async, CopyCompressedInterStoreNoSuchKeyOnWrite) {
    using namespace arcticdb::async;

    // Given
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("storage_name");
    as::LibraryPath library_path{"a", "b"};

    auto config = proto::nfs_backed_storage::Config();
    config.set_use_mock_storage_for_testing(true);

    auto env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(config)
    );
    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    auto failed_config = proto::s3_storage::Config();
    failed_config.set_use_mock_storage_for_testing(true);

    auto failed_env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(failed_config)
    );
    auto failed_config_resolver = as::create_in_memory_resolver(failed_env_config);
    as::LibraryIndex failed_library_index{environment_name, failed_config_resolver};

    as::UserAuth user_auth{"abc"};
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();

    auto source_store = create_store(library_path, library_index, user_auth, codec_opt);

    std::string failureSymbol = storage::s3::S3ClientTestWrapper::get_failure_trigger(
            "sym", storage::StorageOperation::WRITE, Aws::S3::S3Errors::NO_SUCH_KEY
    );

    // Prepare 2 targets to fail and 1 to succeed
    auto targets = std::vector<std::shared_ptr<arcticdb::Store>>{
            create_store(library_path, library_index, user_auth, codec_opt),
            create_store(library_path, failed_library_index, user_auth, codec_opt),
            create_store(library_path, library_index, user_auth, codec_opt)
    };

    // When - we write a key to the source
    const arcticdb::entity::RefKey& key = arcticdb::entity::RefKey{failureSymbol, KeyType::VERSION_REF};
    auto segment_in_memory = get_test_frame<arcticdb::stream::TimeseriesIndex>("symbol", {}, 10, 0).segment_;
    auto row_count = segment_in_memory.row_count();
    ASSERT_GT(row_count, 0);
    auto segment = encode_dispatch(std::move(segment_in_memory), *codec_opt, arcticdb::EncodingVersion::V1);
    (void)segment.calculate_size();
    source_store->write_compressed_sync(as::KeySegmentPair{key, std::move(segment)});

    // Copy the key
    CopyCompressedInterStoreTask task{
            key, std::nullopt, false, false, source_store, targets, std::shared_ptr<BitRateStats>()
    };

    arcticdb::async::TaskScheduler sched{1};
    auto res = sched.submit_io_task(std::move(task)).get();

    // It should report that it failed to copy
    ASSERT_TRUE(std::holds_alternative<CopyCompressedInterStoreTask::FailedTargets>(res));

    // But it should still write the key to the non-failing target
    auto read_result_0 = targets[0]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_0.first), key);
    ASSERT_EQ(read_result_0.second.row_count(), row_count);

    auto read_result_2 = targets[2]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_2.first), key);
    ASSERT_EQ(read_result_2.second.row_count(), row_count);
}

TEST(Async, CopyCompressedInterStoreKeyExistsCheckFailure) {
    using namespace arcticdb::async;

    // Given
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("storage_name");
    as::LibraryPath library_path{"a", "b"};

    auto config = proto::nfs_backed_storage::Config();
    config.set_use_mock_storage_for_testing(true);

    auto env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(config)
    );
    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    auto failed_config = proto::s3_storage::Config();
    failed_config.set_use_mock_storage_for_testing(true);

    auto failed_env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(failed_config)
    );
    auto failed_config_resolver = as::create_in_memory_resolver(failed_env_config);
    as::LibraryIndex failed_library_index{environment_name, failed_config_resolver};

    as::UserAuth user_auth{"abc"};
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();

    auto source_store = create_store(library_path, library_index, user_auth, codec_opt);

    std::string failureSymbol = as::s3::S3ClientTestWrapper::get_failure_trigger(
            "sym", storage::StorageOperation::EXISTS, Aws::S3::S3Errors::INTERNAL_FAILURE
    );

    // Prepare 1 target to fail on key_exists and 2 targets to succeed
    auto targets = std::vector<std::shared_ptr<arcticdb::Store>>{
            create_store(library_path, library_index, user_auth, codec_opt),
            create_store(library_path, failed_library_index, user_auth, codec_opt),
            create_store(library_path, library_index, user_auth, codec_opt)
    };

    // When - we write a key to the source
    const arcticdb::entity::RefKey& key = arcticdb::entity::RefKey{failureSymbol, KeyType::VERSION_REF};
    auto segment_in_memory = get_test_frame<arcticdb::stream::TimeseriesIndex>("symbol", {}, 10, 0).segment_;
    auto row_count = segment_in_memory.row_count();
    ASSERT_GT(row_count, 0);
    auto segment = encode_dispatch(std::move(segment_in_memory), *codec_opt, arcticdb::EncodingVersion::V1);
    (void)segment.calculate_size();
    source_store->write_compressed_sync(as::KeySegmentPair{key, std::move(segment)});

    // Copy the key with check_key_exists_on_targets=true
    CopyCompressedInterStoreTask task{
            key, std::nullopt, true, false, source_store, targets, std::shared_ptr<BitRateStats>()
    };

    arcticdb::async::TaskScheduler sched{1};
    auto res = sched.submit_io_task(std::move(task)).get();

    // It should report that it failed to copy to the failing target
    ASSERT_TRUE(std::holds_alternative<CopyCompressedInterStoreTask::FailedTargets>(res));
    auto failed_targets = std::get<CopyCompressedInterStoreTask::FailedTargets>(res);
    ASSERT_EQ(failed_targets.size(), 1);

    // But it should still write the key to the non-failing targets
    auto read_result_0 = targets[0]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_0.first), key);
    ASSERT_EQ(read_result_0.second.row_count(), row_count);

    auto read_result_2 = targets[2]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_2.first), key);
    ASSERT_EQ(read_result_2.second.row_count(), row_count);
}

TEST(Async, CopyCompressedInterStoreKeyExistsCheckFailureWithRetry) {
    using namespace arcticdb::async;

    // Given - same setup as CopyCompressedInterStoreKeyExistsCheckFailure
    as::EnvironmentName environment_name{"research"};
    as::StorageName storage_name("storage_name");
    as::LibraryPath library_path{"a", "b"};

    auto config = proto::nfs_backed_storage::Config();
    config.set_use_mock_storage_for_testing(true);

    auto env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(config)
    );
    auto config_resolver = as::create_in_memory_resolver(env_config);
    as::LibraryIndex library_index{environment_name, config_resolver};

    auto failed_config = proto::s3_storage::Config();
    failed_config.set_use_mock_storage_for_testing(true);

    auto failed_env_config = arcticdb::get_test_environment_config(
            library_path, storage_name, environment_name, std::make_optional(failed_config)
    );
    auto failed_config_resolver = as::create_in_memory_resolver(failed_env_config);
    as::LibraryIndex failed_library_index{environment_name, failed_config_resolver};

    as::UserAuth user_auth{"abc"};
    auto codec_opt = std::make_shared<arcticdb::proto::encoding::VariantCodec>();

    auto source_store = create_store(library_path, library_index, user_auth, codec_opt);

    std::string failureSymbol = as::s3::S3ClientTestWrapper::get_failure_trigger(
            "sym", storage::StorageOperation::EXISTS, Aws::S3::S3Errors::INTERNAL_FAILURE
    );

    // 1 target fails on key_exists (S3-backed), 2 succeed (NFS-backed)
    auto targets = std::vector<std::shared_ptr<arcticdb::Store>>{
            create_store(library_path, library_index, user_auth, codec_opt),
            create_store(library_path, failed_library_index, user_auth, codec_opt),
            create_store(library_path, library_index, user_auth, codec_opt)
    };

    const arcticdb::entity::RefKey& key = arcticdb::entity::RefKey{failureSymbol, KeyType::VERSION_REF};
    auto segment_in_memory = get_test_frame<arcticdb::stream::TimeseriesIndex>("symbol", {}, 10, 0).segment_;
    auto row_count = segment_in_memory.row_count();
    ASSERT_GT(row_count, 0);
    auto segment = encode_dispatch(std::move(segment_in_memory), *codec_opt, arcticdb::EncodingVersion::V1);
    (void)segment.calculate_size();
    source_store->write_compressed_sync(as::KeySegmentPair{key, std::move(segment)});

    // check_key_exists_on_targets=true (3rd param), retry_on_failure=true (4th param)
    CopyCompressedInterStoreTask task{
            key, std::nullopt, true, true, source_store, targets, std::shared_ptr<BitRateStats>()
    };

    auto res = task();

    // The first copy() removes target[1] from its local targets copy (fails key_exists check)
    // and successfully writes to target[0] and target[2].
    // The retry re-copies target_stores_ and must still report the failed target[1].
    ASSERT_TRUE(std::holds_alternative<CopyCompressedInterStoreTask::FailedTargets>(res));
    auto failed_targets = std::get<CopyCompressedInterStoreTask::FailedTargets>(res);
    ASSERT_EQ(failed_targets.size(), 1);

    // Non-failing targets should still have the data
    auto read_result_0 = targets[0]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_0.first), key);
    ASSERT_EQ(read_result_0.second.row_count(), row_count);

    auto read_result_2 = targets[2]->read_sync(key);
    ASSERT_EQ(std::get<RefKey>(read_result_2.first), key);
    ASSERT_EQ(read_result_2.second.row_count(), row_count);
}

namespace remove_batch_test {

class RecordingStorage final : public as::Storage {
  public:
    RecordingStorage(const as::LibraryPath& lib, as::OpenMode mode, std::optional<size_t> batch_size) :
        Storage(lib, mode),
        batch_size_(batch_size) {}

    std::string name() const final { return "recording_storage"; }

    std::optional<size_t> max_delete_batch_size() const override { return batch_size_; }

    std::vector<size_t> recorded_call_sizes() {
        std::lock_guard guard(mutex_);
        return recorded_;
    }

    void seed_iter_keys(std::vector<entity::VariantKey> keys) {
        std::lock_guard guard(mutex_);
        iter_keys_ = std::move(keys);
    }

    void set_on_batch_remove(std::function<void(std::span<entity::VariantKey>)> on_batch_remove) {
        on_batch_remove_ = std::move(on_batch_remove);
    }

  private:
    void do_write(as::KeySegmentPair&) final { util::raise_rte("unused"); }
    void do_write_if_none(as::KeySegmentPair&) final { util::raise_rte("unused"); }
    void do_update(as::KeySegmentPair&, as::UpdateOpts) final { util::raise_rte("unused"); }
    void do_read(entity::VariantKey&&, const as::ReadVisitor&, as::ReadKeyOpts) final { util::raise_rte("unused"); }
    as::KeySegmentPair do_read(entity::VariantKey&&, as::ReadKeyOpts) final { util::raise_rte("unused"); }

    void do_remove(entity::VariantKey&&, as::RemoveOpts) final {
        std::lock_guard guard(mutex_);
        recorded_.push_back(1);
    }

    void do_remove(std::span<entity::VariantKey> keys, as::RemoveOpts) final {
        if (on_batch_remove_) {
            on_batch_remove_(keys);
        }
        std::lock_guard guard(mutex_);
        recorded_.push_back(keys.size());
    }

    bool do_key_exists(const entity::VariantKey&) final { return false; }
    bool do_supports_prefix_matching() const final { return false; }
    as::SupportsAtomicWrites do_supports_atomic_writes() const final { return as::SupportsAtomicWrites::NO; }
    bool do_fast_delete() final { return false; }
    bool do_iterate_type_until_match(entity::KeyType, const as::IterateTypePredicate& visitor, const std::string&)
            final {
        std::vector<entity::VariantKey> keys;
        {
            std::lock_guard guard(mutex_);
            keys = iter_keys_;
        }
        for (auto& key : keys) {
            if (visitor(entity::VariantKey{key})) {
                return true;
            }
        }
        return false;
    }
    std::string do_key_path(const entity::VariantKey&) const final { return {}; }

    std::optional<size_t> batch_size_;
    std::mutex mutex_;
    std::vector<size_t> recorded_;
    std::vector<entity::VariantKey> iter_keys_;
    std::function<void(std::span<entity::VariantKey>)> on_batch_remove_;
};

inline static std::shared_ptr<aa::AsyncStore<>> build_async_store(std::shared_ptr<RecordingStorage> storage) {
    auto storages = std::make_shared<as::Storages>(as::Storages::StorageVector{storage}, as::OpenMode::DELETE);
    auto library = std::make_shared<as::Library>(as::LibraryPath{"a", "b"}, std::move(storages));
    return std::make_shared<aa::AsyncStore<>>(std::move(library), proto::encoding::VariantCodec{}, EncodingVersion::V1);
}

inline static std::vector<entity::VariantKey> make_keys(size_t n) {
    std::vector<entity::VariantKey> keys;
    keys.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        keys.emplace_back(arcticdb::atom_key_builder().build(fmt::format("k_{}", i), entity::KeyType::TABLE_DATA));
    }
    return keys;
}

} // namespace remove_batch_test

TEST(AsyncStoreRemoveKeys, AsyncSplitsIntoChunksRespectingBatchSize) {
    using namespace remove_batch_test;
    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, 3);
    auto store = build_async_store(storage);

    store->remove_keys(make_keys(10), as::RemoveOpts{}).get();

    auto sizes = storage->recorded_call_sizes();
    std::sort(sizes.begin(), sizes.end());
    ASSERT_EQ(sizes, std::vector<size_t>({1, 3, 3, 3}));
}

TEST(AsyncStoreRemoveKeys, SyncSplitsIntoChunksRespectingBatchSize) {
    using namespace remove_batch_test;
    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, 3);
    auto store = build_async_store(storage);

    store->remove_keys_sync(make_keys(10), as::RemoveOpts{});

    auto sizes = storage->recorded_call_sizes();
    ASSERT_EQ(sizes, std::vector<size_t>({3, 3, 3, 1}));
}

TEST(AsyncStoreRemoveKeys, NulloptBatchSizeSendsSingleCall) {
    using namespace remove_batch_test;
    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, std::nullopt);
    auto store = build_async_store(storage);

    store->remove_keys(make_keys(100), as::RemoveOpts{}).get();

    auto sizes = storage->recorded_call_sizes();
    ASSERT_EQ(sizes, std::vector<size_t>({100}));
}

// Guards against remove_keys completing on the first failed chunk while later chunks are still being
// submitted through the store. Callers drop the store once the future fails, so those chunks used a freed
// AsyncStore and segfaulted.
TEST(AsyncStoreRemoveKeys, FailedChunkWaitsForAllChunksBeforeCompleting) {
    using namespace remove_batch_test;
    // Batch size 1 gives one chunk per key
    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, 1);
    const StreamId failing_id{"k_0"};
    // The first chunk fails straight away; the rest are slow, so most are still queued when it does
    storage->set_on_batch_remove([&failing_id](std::span<entity::VariantKey> keys) {
        if (variant_key_id(keys[0]) == failing_id) {
            util::raise_rte("Simulated S3 InternalError");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    });
    auto store = build_async_store(storage);

    // Several times the window size, so chunks remain to be submitted after the failure
    const size_t num_keys = 4 * async::TaskScheduler::instance()->io_thread_count() + 1;
    ASSERT_THROW(store->remove_keys(make_keys(num_keys), as::RemoveOpts{}).get(), std::runtime_error);
    // Every other chunk must have run before the error is surfaced
    EXPECT_EQ(storage->recorded_call_sizes().size(), num_keys - 1);

    // Drop the store as callers do on error. Any chunk still being submitted would now touch freed memory
    // (reported by ASan), so wait for stragglers and check that none were lost.
    store.reset();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (storage->recorded_call_sizes().size() < num_keys - 1 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(storage->recorded_call_sizes().size(), num_keys - 1);
}

TEST(AsyncStoreRemoveKeys, EmptyKeysIsNoOp) {
    using namespace remove_batch_test;
    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, 3);
    auto store = build_async_store(storage);

    store->remove_keys(std::vector<entity::VariantKey>{}, as::RemoveOpts{}).get();

    ASSERT_TRUE(storage->recorded_call_sizes().empty());
}

TEST(KeyUtilsDeleteBatching, FlushesPendingBufferAtThreshold) {
    using namespace remove_batch_test;
    ScopedConfig scoped("Storage.DeletePendingBufferSize", 3);

    auto storage = std::make_shared<RecordingStorage>(as::LibraryPath{"a", "b"}, as::OpenMode::DELETE, std::nullopt);
    storage->seed_iter_keys(make_keys(11));
    auto store = build_async_store(storage);

    arcticdb::delete_keys_of_type_if(
            store, [](const entity::VariantKey&) { return true; }, entity::KeyType::TABLE_DATA
    );

    ASSERT_EQ(storage->recorded_call_sizes(), std::vector<size_t>({3, 3, 3, 2}));
}

namespace task_observer_test {

class CapturingSink : public spdlog::sinks::base_sink<std::mutex> {
  public:
    std::vector<std::string> snapshot() {
        std::lock_guard lock(cap_mutex_);
        return messages_;
    }

  protected:
    void sink_it_(const spdlog::details::log_msg& msg) override {
        std::lock_guard lock(cap_mutex_);
        messages_.emplace_back(msg.payload.data(), msg.payload.size());
    }

    void flush_() override {}

  private:
    std::mutex cap_mutex_;
    std::vector<std::string> messages_;
};

struct SleepTask : arcticdb::async::BaseTask {
    folly::Unit operator()() const {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        return folly::Unit{};
    }
};

} // namespace task_observer_test

TEST(Async, TaskStatsLoggingObserverLogsBothPools) {
    using namespace task_observer_test;

    auto& logger = arcticdb::log::schedule();
    auto sink = std::make_shared<CapturingSink>();
    const auto saved_level = logger.level();
    logger.sinks().push_back(sink);
    logger.set_level(spdlog::level::debug);

    auto find_line = [&](const std::string& prefix) {
        for (const auto& m : sink->snapshot()) {
            if (m.rfind(prefix, 0) == 0) {
                return m;
            }
        }
        return std::string{};
    };

    {
        arcticdb::async::TaskScheduler sched{1, 1};
        sched.cpu_exec().addTaskObserver(std::make_unique<arcticdb::async::TaskStatsLoggingObserver>("CPU"));
        sched.io_exec().addTaskObserver(std::make_unique<arcticdb::async::TaskStatsLoggingObserver>("IO"));

        sched.submit_cpu_task(SleepTask{}).get();
        sched.submit_io_task(SleepTask{}).get();

        for (auto i = 0;
             i < 500 && (find_line("task_stats pool=CPU").empty() || find_line("task_stats pool=IO").empty());
             ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    logger.set_level(saved_level);
    auto& sinks = logger.sinks();
    sinks.erase(std::remove(sinks.begin(), sinks.end(), sink), sinks.end());

    const auto cpu_line = find_line("task_stats pool=CPU");
    const auto io_line = find_line("task_stats pool=IO");

    ASSERT_FALSE(cpu_line.empty()) << "no CPU task_stats record logged";
    ASSERT_FALSE(io_line.empty()) << "no IO task_stats record logged";
#ifndef _WIN32
    // folly::getCurrentThreadName() is unimplemented on Windows, so the thread field reads "unknown" there.
    EXPECT_NE(cpu_line.find("thread=CPUPool"), std::string::npos) << cpu_line;
    EXPECT_NE(io_line.find("thread=IOPool"), std::string::npos) << io_line;
#endif
    EXPECT_NE(cpu_line.find("run_ns="), std::string::npos) << cpu_line;
    EXPECT_NE(io_line.find("run_ns="), std::string::npos) << io_line;
}

TEST(Async, FormatTaskStatsLine) {
    folly::ThreadPoolExecutor::ProcessedTaskInfo info;
    info.taskId = 42;
    info.priority = 3;
    info.enqueueTime = std::chrono::steady_clock::time_point{std::chrono::nanoseconds{1000}};
    info.waitTime = std::chrono::nanoseconds{250};
    info.runTime = std::chrono::nanoseconds{9000};
    info.expired = false;

    ASSERT_EQ(
            arcticdb::async::format_task_stats_line("IO", "IOPool7", info),
            "task_stats pool=IO thread=IOPool7 task_id=42 enqueue_ns=1000 wait_ns=250 run_ns=9000 expired=false "
            "priority=3"
    );
}

namespace decode_retry_test {

constexpr auto max_retries_config = "VersionStore.PandasDecodeErrorMaxRetries";

static as::KeySegmentPair ref_key_segment(const RefKey& key, size_t num_rows) {
    auto segment_in_memory = get_test_frame<stream::TimeseriesIndex>("symbol", {}, num_rows, 0).segment_;
    auto segment = encode_dispatch(std::move(segment_in_memory), proto::encoding::VariantCodec{}, EncodingVersion::V1);
    (void)segment.calculate_size();
    return {RefKey{key}, std::move(segment)};
}

// Stores a 1-row segment and reads it with a continuation whose first `failures` calls each store a segment with one
// more row and then throw a decode error. Returns the row count decoded, so a re-read gives failures + 1.
static folly::Try<size_t> read_with_failing_decodes(int failures, bool retry_decode_errors, int& calls) {
    auto library = get_test_library();
    const RefKey key{"sym", KeyType::VERSION_REF};
    auto key_seg = ref_key_segment(key, 1);
    library->write(key_seg);
    calls = 0;
    auto continuation = [&](as::KeySegmentPair&& read) {
        ++calls;
        if (calls <= failures) {
            auto replacement = ref_key_segment(key, calls + 1);
            library->update(replacement, as::UpdateOpts{.upsert_ = true});
            codec::raise<ErrorCode::E_DECODE_ERROR>("Simulated decode error");
        }
        return decode_segment(*read.segment_ptr()).row_count();
    };
    return folly::makeTryWith([&] {
        return aa::read_and_continue(key, library, as::ReadKeyOpts{}, std::move(continuation), retry_decode_errors)
                .get();
    });
}

} // namespace decode_retry_test

TEST(ReadAndContinue, DecodeErrorsAreNotRetriedByDefault) {
    using namespace decode_retry_test;
    auto config = ScopedConfig::unset_int(max_retries_config);
    int calls;
    auto result = read_with_failing_decodes(1, true, calls);
    ASSERT_TRUE(result.hasException<CodecException>());
    ASSERT_EQ(calls, 1);
}

TEST(ReadAndContinue, ReadsKeyAgainAfterDecodeError) {
    using namespace decode_retry_test;
    ScopedConfig config(max_retries_config, 2);
    int calls;
    auto result = read_with_failing_decodes(2, true, calls);
    ASSERT_EQ(result.value(), 3);
    ASSERT_EQ(calls, 3);
}

TEST(ReadAndContinue, RaisesWhenDecodeRetriesAreExhausted) {
    using namespace decode_retry_test;
    ScopedConfig config(max_retries_config, 2);
    int calls;
    auto result = read_with_failing_decodes(3, true, calls);
    ASSERT_TRUE(result.hasException<CodecException>());
    ASSERT_EQ(calls, 3);
}

TEST(ReadAndContinue, DecodeErrorsAreNotRetriedWhenDisabledByCaller) {
    using namespace decode_retry_test;
    ScopedConfig config(max_retries_config, 2);
    int calls;
    auto result = read_with_failing_decodes(1, false, calls);
    ASSERT_TRUE(result.hasException<CodecException>());
    ASSERT_EQ(calls, 1);
}
