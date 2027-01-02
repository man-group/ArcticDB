/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

// TODO: Rapidcheck properties:
//  * regardless of syscall faults, only ever raise KeyNotFoundException and
//    ArcticCategoryException<ErrorCategory::Storage>.
//  * No dangling tmp files.
//  * write() propertie: snapshot a file's contents, then execute an overwrite. If any exception is raised,
//    the contents on disk should be the same.

#ifdef __linux__

#include <cerrno>
#include <dirent.h>
#include <fcntl.h>
#include <gtest/gtest.h>

#include <arcticdb/storage/file_backed/file_backed_storage.hpp>
#include <arcticdb/storage/file_backed/real_posix.hpp>
#include <arcticdb/storage/fs_layout.hpp>
#include <arcticdb/storage/key_segment_pair.hpp>
#include <arcticdb/storage/test/common.hpp>
#include <arcticdb/storage/test/faulty_posix.hpp>
#include <arcticdb/storage/test/temp_dir.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/util/error_code.hpp>

#include <boost/scope_exit.hpp>
#include <fmt/format.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <map>
#include <set>
#include <sys/stat.h>
#include <unistd.h>

namespace fs = std::filesystem;
using namespace arcticdb;
using namespace storage::file_backed;
using namespace std::literals;

namespace {

static const std::string STREAM_ID{"symbol"};
static const std::string TEST_LIBRARY_NAME{"test_lib"};

// In GitHub actions, the test suite is run as root, which means all expectations about file permissions
// are overruled. Root is allowed to do anything to files.
bool permissions_are_enforced() { return ::geteuid() != 0; }

FileBackedStorage get_storage(
        const fs::path& dir, storage::OpenMode open_mode = storage::OpenMode::DELETE,
        const std::shared_ptr<PosixInterface>& posix = std::make_shared<RealPosix>()
) {
    proto::file_storage::Config cfg;
    cfg.set_dir_path(dir.generic_string());
    storage::LibraryPath library_path(TEST_LIBRARY_NAME, '.');
    return FileBackedStorage(library_path, open_mode, cfg, posix);
}

TEST(FileStorageInit, FileExistsWhereLibraryWouldGo) {
    TempDir temp_dir(*::testing::UnitTest::GetInstance()->current_test_info());

    // What if a file exists with the same name as the directory which the library needs?
    int fd = ::open((temp_dir.get() / TEST_LIBRARY_NAME).c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    ASSERT_GE(fd, 0);
    int res = ::close(fd);
    ASSERT_EQ(res, 0);

    ASSERT_THROW(get_storage(temp_dir.get()), UnexpectedFileStorageException);
    ASSERT_THROW(get_storage(temp_dir.get(), storage::OpenMode::READ), UnexpectedFileStorageException);
}

TEST(FileStorageInit, NoPermissionToCreateLibrary) {
    if (!permissions_are_enforced())
        GTEST_SKIP() << "Running as root, so no PermissionException can be raised.";
    TempDir temp_dir(*::testing::UnitTest::GetInstance()->current_test_info());
    // Make sure the temp directory deletion succeeds.
    BOOST_SCOPE_EXIT(&temp_dir) { ::chmod(temp_dir.get().c_str(), 07777); }
    BOOST_SCOPE_EXIT_END

    // Can't even check if the directory exists.
    ASSERT_EQ(::chmod(temp_dir.get().c_str(), 0), 0);
    ASSERT_THROW(get_storage(temp_dir.get()), PermissionException);

    // Existence check succeeds, but then can't create the library directory.
    ASSERT_EQ(::chmod(temp_dir.get().c_str(), 0500), 0);
    ASSERT_THROW(get_storage(temp_dir.get()), PermissionException);
}

TEST(FileStorageInit, ReadOnlyMode) {
    if (!permissions_are_enforced())
        GTEST_SKIP() << "Running as root makes this test a no-op.";
    TempDir temp_dir(*::testing::UnitTest::GetInstance()->current_test_info());
    // Make sure the temp directory deletion succeeds.
    BOOST_SCOPE_EXIT(&temp_dir) { ::chmod(temp_dir.get().c_str(), 07777); }
    BOOST_SCOPE_EXIT_END

    auto library_dir = temp_dir.get() / TEST_LIBRARY_NAME;
    int res = ::mkdir(library_dir.c_str(), 0500);
    ASSERT_EQ(res, 0);

    // Writing no longer possible, but if the library directory exists, should succeed.
    ASSERT_EQ(::chmod(temp_dir.get().c_str(), 0500), 0);
    get_storage(temp_dir.get(), storage::OpenMode::READ);
}

TEST(FileStorageInit, ReadOnlyModeNoDirectory) {
    TempDir temp_dir(*::testing::UnitTest::GetInstance()->current_test_info());
    ASSERT_THROW(get_storage(temp_dir.get(), storage::OpenMode::READ), UnexpectedFileStorageException);
}

class FileBackedStorageFixture : public ::testing::Test {
  public:
    FileBackedStorageFixture() :
        temp_dir_(*::testing::UnitTest::GetInstance()->current_test_info()),
        faulty_posix_(std::make_shared<FaultyPosix>()) {
        proto::file_storage::Config cfg;
        cfg.set_dir_path(temp_dir_.get().generic_string());

        storage::LibraryPath library_path(TEST_LIBRARY_NAME, '.');
        storage_dir_ = fs::absolute(temp_dir_.get() / library_path.to_delim_path());
        storage_.emplace(library_path, storage::OpenMode::DELETE, cfg, faulty_posix_);
    }

    void TearDown() override {
        ASSERT_FALSE(posix().unconsumed_faults())
                << "Tests were written with the expectation that all faults would be consumed, but they were not.";
        ASSERT_EQ(storage().get_num_temporary_files(), 0) << "Temporary files were not cleaned up.";
        ASSERT_EQ(faulty_posix_->num_open_file_descriptors(), 0) << "File descriptors were not closed.";
        ASSERT_EQ(faulty_posix_->num_open_directories(), 0) << "DIR* handles were not closed.";
        ASSERT_FALSE(faulty_posix_->file_descriptor_mishandled()) << "close() was called on an unknown fd.";
        ASSERT_FALSE(faulty_posix_->directory_ptr_mishandled()) << "closedir() was called on an unknown DIR*.";
    }

    FileBackedStorage& storage() { return *storage_; }
    FaultyPosix& posix() { return *faulty_posix_; }
    const fs::path& temp_dir() const { return temp_dir_.get(); }
    const fs::path& storage_dir() const { return storage_dir_; }

  private:
    TempDir temp_dir_;
    fs::path storage_dir_;
    std::shared_ptr<FaultyPosix> faulty_posix_;
    std::optional<FileBackedStorage> storage_;
};

bool segments_are_identical(const Segment& x, const Segment& y) {
    BufferView x_buffer = x.buffer();
    BufferView y_buffer = y.buffer();
    return x_buffer.bytes() == y_buffer.bytes() && std::ranges::equal(
                                                           std::span<uint8_t>(x_buffer.data(), x_buffer.bytes()),
                                                           std::span<uint8_t>(y_buffer.data(), y_buffer.bytes())
                                                   );
}

using FileStorageApi = FileBackedStorageFixture;

TEST_F(FileStorageApi, WritesAreVisibleAndReadable) {
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));

    auto result = storage().read(entity::VariantKey{key}, {});
    ASSERT_EQ(std::get<StringId>(result.atom_key().id()), STREAM_ID);
    ASSERT_TRUE(segments_are_identical(segment, result.segment()));
}

TEST_F(FileStorageApi, ForwardSlashAllowedInSymbol) {
    const std::string symbol("market/price");
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(symbol, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), symbol, entity::KeyType::VERSION));

    auto result = storage().read(entity::VariantKey{key}, {});
    ASSERT_EQ(std::get<StringId>(result.atom_key().id()), symbol);
    ASSERT_TRUE(segments_are_identical(segment, result.segment()));
}

TEST_F(FileStorageApi, KeyNotFoundException) {
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    ASSERT_THROW(storage().read(entity::VariantKey{key}, {}), storage::KeyNotFoundException);
}

class FileStorageDeletion : public FileBackedStorageFixture, public ::testing::WithParamInterface<storage::RemoveOpts> {
  protected:
    const storage::RemoveOpts& remove_opts() const noexcept { return GetParam(); }
};

TEST_P(FileStorageDeletion, SingleKey) {
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, storage::get_test_segment()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));

    storage().remove(entity::VariantKey{key}, remove_opts());
    ASSERT_FALSE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));
    if (remove_opts().ignores_missing_key_)
        ASSERT_NO_THROW(storage().remove(entity::VariantKey{key}, remove_opts()));
    else
        ASSERT_THROW(storage().remove(entity::VariantKey{key}, remove_opts()), storage::KeyNotFoundException);
}

TEST_P(FileStorageDeletion, SingleKeyNeverExisted) {
    // If the key never existed, its subdirectory wouldn't exist, which triggers distinct code paths.
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    if (remove_opts().ignores_missing_key_)
        ASSERT_NO_THROW(storage().remove(entity::VariantKey{key}, remove_opts()));
    else
        ASSERT_THROW(storage().remove(entity::VariantKey{key}, remove_opts()), storage::KeyNotFoundException);
}

TEST_P(FileStorageDeletion, MultiKey) {
    auto nonexistent1 = storage::get_test_key("nonexistent1", entity::KeyType::VERSION);
    auto nonexistent2 = storage::get_test_key("nonexistent2", entity::KeyType::VERSION);
    auto nonexistent3 = storage::get_test_key("nonexistent3", entity::KeyType::TABLE_DATA);
    std::set<entity::VariantKey> nonexistent_keys{nonexistent1, nonexistent2, nonexistent3};
    std::vector<entity::VariantKey> to_remove(nonexistent_keys.begin(), nonexistent_keys.end());
    for (size_t i = 0; i < 3; ++i) {
        const std::string stream_id = fmt::format("symbol{}", i);
        auto key = storage::get_test_key(stream_id, entity::KeyType::VERSION);
        to_remove.emplace_back(key);
        storage().write(storage::KeySegmentPair(entity::VariantKey{key}, storage::get_test_segment()));
        ASSERT_TRUE(exists_in_store(storage(), stream_id, entity::KeyType::VERSION));
    }

    if (remove_opts().ignores_missing_key_)
        ASSERT_NO_THROW(storage().remove(to_remove, remove_opts()));
    else {
        try {
            storage().remove(to_remove, remove_opts());
            FAIL() << "Should have thrown a KeyNotFoundException but threw nothing.";
        } catch (storage::KeyNotFoundException& e) {
            std::set<entity::VariantKey> could_not_delete(e.keys().begin(), e.keys().end());
            ASSERT_EQ(could_not_delete, nonexistent_keys);
        }
    }
    for (const entity::VariantKey& key : to_remove)
        ASSERT_FALSE(storage().key_exists(key));
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageDeletion, FileStorageDeletion,
        ::testing::Values(
                storage::RemoveOpts{.ignores_missing_key_ = false}, storage::RemoveOpts{.ignores_missing_key_ = true}
        ),
        [](const testing::TestParamInfo<storage::RemoveOpts>& info) {
            return info.param.ignores_missing_key_ ? "IgnoreMissing" : "DoNotIgnoreMissing";
        }
);

// An early bug in file path generation led to files being overwritten. Write a few different segments
// to four files and then try to reread them and match them to original data.
TEST_F(FileStorageApi, KeysDoNotCollide) {
    const std::array<Segment, 4> segments{
            storage::get_test_segment(10),
            storage::get_test_segment(20),
            storage::get_test_segment(30),
            storage::get_test_segment(40)
    };
    const std::array<entity::AtomKey, 4> keys = {
            atom_key_builder().build(STREAM_ID, entity::KeyType::TABLE_DATA),
            atom_key_builder().build(STREAM_ID, entity::KeyType::TABLE_INDEX),
            atom_key_builder().build(STREAM_ID, entity::KeyType::VERSION),
            atom_key_builder().build(STREAM_ID, entity::KeyType::VERSION_REF)
    };
    for (size_t i = 0; i < segments.size(); ++i)
        storage().write(storage::KeySegmentPair(entity::VariantKey{keys[i]}, segments[i].clone()));

    for (size_t i = 0; i < segments.size(); ++i) {
        ASSERT_TRUE(storage().key_exists(keys[i]));
        storage::KeySegmentPair result = storage().read(entity::VariantKey{keys[i]}, {});
        ASSERT_TRUE(segments_are_identical(segments[i], result.segment()));
    }
}

TEST_F(FileStorageApi, IterateType) {
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));

    bool executed_on_found = false;
    storage().iterate_type(entity::KeyType::VERSION, [&](entity::VariantKey&& found_key) {
        ASSERT_EQ(found_key, key);
        executed_on_found = true;
    });
    ASSERT_TRUE(executed_on_found);

    bool executed_on_missing = false;
    storage().iterate_type(entity::KeyType::TABLE_DATA, [&](entity::VariantKey&& found_key) {
        ASSERT_EQ(found_key, key);
        executed_on_missing = true;
    });
    ASSERT_FALSE(executed_on_missing);
}

TEST_F(FileStorageApi, IterateTypeRetryStale) {
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));

    posix().inject_fault(SyscallId::OPENDIR, ENOENT);
    EXPECT_EQ(storage::list_in_store(storage(), entity::KeyType::VERSION), std::set<std::string>{STREAM_ID});
}

TEST_F(FileStorageApi, IterateTypeHandlesDtUnknown) {
    posix().make_all_readdir_dt_unknown();

    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_EQ(storage::list_in_store(storage(), entity::KeyType::VERSION), std::set<std::string>{STREAM_ID});
}

// Both traversal APIs filter the same directory with the same rules, so the tests that differ only in which API they
// drive are written once and parameterised over the lister.

using StreamIdLister = std::function<std::set<std::string>(storage::Storage&, entity::KeyType, const std::string&)>;

std::set<std::string> keys_listed(storage::Storage& store, entity::KeyType key_type, const std::string& prefix) {
    return storage::list_in_store(store, key_type, prefix);
}

std::set<std::string> keys_sized(storage::Storage& store, entity::KeyType key_type, const std::string& prefix) {
    std::set<std::string> keys;
    for (const auto& [stream_id, size] : storage::sizes_in_store(store, key_type, prefix))
        keys.insert(stream_id);
    return keys;
}

class FileStorageTraversal : public FileBackedStorageFixture, public ::testing::WithParamInterface<StreamIdLister> {
  protected:
    StreamIdLister lister() const { return GetParam(); }
};

TEST_P(FileStorageTraversal, FiltersByPrefix) {
    for (const std::string stream_id : {"symbol_a", "symbol_b", "other"})
        write_in_store(storage(), stream_id, entity::KeyType::VERSION);

    ASSERT_EQ(lister()(storage(), entity::KeyType::VERSION, "symbol"), (std::set<std::string>{"symbol_a", "symbol_b"}));
}

TEST_P(FileStorageTraversal, DoesNotSkipSpecialNames) {
    // If the file encoding scheme is careless, users can use symbol names, which look processed to the traversal's
    // name filters and would be invisible to it.
    const std::set<std::string> symbols{".tmp_symbol", ".nfs_symbol"};
    for (const std::string& stream_id : symbols)
        write_in_store(storage(), stream_id, entity::KeyType::VERSION);

    ASSERT_EQ(lister()(storage(), entity::KeyType::VERSION, ""), symbols);
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageTraversalMethods, FileStorageTraversal, ::testing::Values(keys_listed, keys_sized),
        [](const testing::TestParamInfo<StreamIdLister>& info) {
            return info.index == 0 ? "IterateType" : "VisitObjectSizes";
        }
);

TEST_F(FileStorageApi, VisitObjectSizes) {
    const std::array<std::string, 3> symbols{"symbol_a", "symbol_b", "other"};
    std::map<std::string, size_t> expected;
    for (const std::string& stream_id : symbols) {
        Segment segment{storage::get_test_segment()};
        expected[stream_id] = segment.calculate_size();
        storage().write(
                storage::KeySegmentPair(storage::get_test_key(stream_id, entity::KeyType::VERSION), std::move(segment))
        );
    }

    ASSERT_EQ(storage::sizes_in_store(storage(), entity::KeyType::VERSION), expected);
}

TEST_F(FileStorageApi, ListingAcrossShardsFindsSurvivingKeys) {
    std::set<std::string> expected;
    for (int i = 0; i < 20; ++i) {
        const std::string symbol = fmt::format("symbol_{}", i);
        storage::write_in_store(storage(), symbol, entity::KeyType::VERSION);
        expected.insert(symbol);
    }
    storage::populate_store(storage(), "other", 0, 5, entity::KeyType::VERSION);

    for (const char* symbol : {"symbol_3", "symbol_7", "symbol_19"}) {
        storage().remove(storage::get_test_key(symbol, entity::KeyType::VERSION), storage::RemoveOpts{});
        expected.erase(symbol);
    }

    ASSERT_EQ(storage::list_in_store(storage(), entity::KeyType::VERSION, "symbol"), expected);
}

static void create_file(const fs::path& dir, std::string_view file_name) {
    const fs::path file_path = dir / file_name;
    int fd = ::open(file_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    ASSERT_GE(fd, 0);
    ::close(fd);
}

TEST_F(FileStorageApi, IterateTypeInvalidFileNames) {
    // Dropping a strange unrecognized kind of file in the directory shouldn't stymie the code.
    const fs::path keys_dir = storage_dir() / "ver" / "042" / "000";
    ASSERT_TRUE(fs::create_directories(keys_dir));
    // A name the traversal does not recognise, in a directory it does.
    create_file(keys_dir, "%invalid_file_name");
    // Names that are too short to accommodate a KeyDescriptor.
    create_file(keys_dir, "%");
    create_file(keys_dir, "%sUt");

    // A proper name found at incorrect subdirectory depth should be ignored.
    ASSERT_TRUE(fs::create_directories(storage_dir() / "ver" / "838" / "000"));
    create_file(storage_dir() / "ver" / "838", "%sTt%df%0%1797854869323243223%143230556737297940%0%0");
    // A name found at correct subdirectory depth but with incorrect shard hashes should be ignored.
    // The content hash is not 0.
    create_file(storage_dir() / "ver" / "838" / "000", "%sTt%df2%0%1797854869323243223%143230556737297940%0%0");
    EXPECT_EQ(storage::list_in_store(storage(), entity::KeyType::VERSION), std::set<std::string>{});
}

TEST_F(FileStorageApi, IterateTypeFsFailuresShouldThrow) {
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));

    posix().inject_fault(SyscallId::OPENDIR, EACCES);
    EXPECT_THROW(storage::list_in_store(storage(), entity::KeyType::VERSION), PermissionException);
    ASSERT_EQ(posix().unconsumed_faults(), 0);

    // This will cause failure in opening the second shard level.
    posix().inject_fault(SyscallId::OPENDIR, std::nullopt);
    posix().inject_fault(SyscallId::OPENDIR, EACCES);
    EXPECT_THROW(storage::list_in_store(storage(), entity::KeyType::VERSION), PermissionException);
    ASSERT_EQ(posix().unconsumed_faults(), 0);

    posix().inject_fault(SyscallId::READDIR, EBADF);
    EXPECT_THROW(storage::list_in_store(storage(), entity::KeyType::VERSION), UnexpectedFileStorageException);
    ASSERT_EQ(posix().unconsumed_faults(), 0);

    posix().make_all_readdir_dt_unknown();
    posix().inject_fault(SyscallId::STAT, EACCES);
    EXPECT_THROW(storage::list_in_store(storage(), entity::KeyType::VERSION), PermissionException);
    ASSERT_EQ(posix().unconsumed_faults(), 0);
}

TEST_F(FileStorageApi, IterateTypeEnoentNotFatal) {
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key("symbol1", entity::KeyType::VERSION);
    auto key2 = storage::get_test_key("symbol2", entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    storage().write(storage::KeySegmentPair(entity::VariantKey{key2}, segment.clone()));

    // First OPENDIR is for opening the "ver" directory. Second one opens a shard.
    posix().inject_fault(SyscallId::OPENDIR, {});
    posix().inject_fault(SyscallId::OPENDIR, ENOENT);
    std::set<std::string> streams = storage::list_in_store(storage(), entity::KeyType::VERSION);
    // The order in which streams are scanned is unpredictable, but this does check that no exception was thrown,
    // and that we continued the file traversal instead of aborting.
    ASSERT_EQ(streams, std::set<std::string>{"symbol1"});
    ASSERT_FALSE(posix().unconsumed_faults());

    posix().make_all_readdir_dt_unknown();
    posix().inject_fault(SyscallId::STAT, ENOENT);
    streams = storage::list_in_store(storage(), entity::KeyType::VERSION);
    ASSERT_EQ(streams, std::set<std::string>{"symbol1"});
}

using FaultParam = std::tuple<SyscallId, std::optional<PosixError>, std::string_view>;

class FaultInjection : public FileBackedStorageFixture, public ::testing::WithParamInterface<FaultParam> {
    void SetUp() override {
        const FaultParam& params = GetParam();
        posix().inject_fault(std::get<0>(params), std::get<1>(params));
    }
};

using QuotaExceeded = FaultInjection;

TEST_P(QuotaExceeded, NoSideEffect) {
    Segment segment{storage::get_test_segment()};
    ASSERT_THROW(
            storage().write(storage::KeySegmentPair(storage::get_test_key(STREAM_ID), segment.clone())),
            QuotaExceededException
    );
    ASSERT_FALSE(exists_in_store(storage(), STREAM_ID));
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, QuotaExceeded,
        testing::Values(
                FaultParam(SyscallId::WRITE, ENOSPC, "WriteNoSpace"sv),
                FaultParam(SyscallId::WRITE, EDQUOT, "WriteNoQuota"sv),
                FaultParam(SyscallId::SYNC, ENOSPC, "SyncNoSpace"sv),
                FaultParam(SyscallId::SYNC, EDQUOT, "SyncNoQuota"sv),
                FaultParam(SyscallId::CLOSE, ENOSPC, "CloseNoSpace"sv),
                FaultParam(SyscallId::CLOSE, EDQUOT, "CloseNoQuota"sv)
        ),
        [](const testing::TestParamInfo<FaultInjection::ParamType>& info) {
            return std::string(std::get<2>(info.param));
        }
);

using RetryableFault = FaultInjection;

TEST_P(RetryableFault, Succeeds) {
    // TODO: This test implementation is identical to WritesAreVisibleAndReadable. Straighten out?
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));

    auto result = storage().read(entity::VariantKey{key}, {});
    ASSERT_EQ(std::get<StringId>(result.atom_key().id()), STREAM_ID);
    ASSERT_TRUE(segments_are_identical(segment, result.segment()));
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, RetryableFault,
        testing::Values(
                FaultParam(SyscallId::READ, ESTALE, "StaleFdOnRead"sv),
                FaultParam(SyscallId::WRITE, ESTALE, "StaleFdOnWrite"sv),
                FaultParam(SyscallId::OPEN, ESTALE, "StaleOnKeyDirOpen"sv),
                FaultParam(SyscallId::OPENAT, ESTALE, "StaleOnKeyDirReopen"sv)
                // FaultParam(SyscallId::OPEN, EEXIST, "TmpAlreadyExistsOnWrite"sv)
        ),
        [](const testing::TestParamInfo<FaultInjection::ParamType>& info) {
            return std::string(std::get<2>(info.param));
        }
);

struct MkdirFaultParam {
    std::vector<std::optional<PosixError>> fault_sequence;
};

static std::string mkdir_fault_param_to_string(const MkdirFaultParam& param) {
    std::stringstream str;
    bool first = true;
    for (std::optional<PosixError> fault : param.fault_sequence) {
        if (!first)
            str << '_';
        if (!fault.has_value())
            str << "OK";
        else
            str << (fault == ENOENT ? "ENOENT" : "EEXIST");
        first = false;
    }
    return str.str();
}

class MkdirFaults : public FileBackedStorageFixture, public ::testing::WithParamInterface<MkdirFaultParam> {
    void SetUp() override {
        // Trigger create_directories by refusing to open the leaf dir.
        posix().inject_fault(SyscallId::OPEN, ENOENT);

        const MkdirFaultParam& param = GetParam();
        for (std::optional<PosixError> fault : param.fault_sequence)
            posix().inject_fault(SyscallId::MKDIR, fault);
    }
};

using MkdirSensibleFaults = MkdirFaults;

TEST_P(MkdirSensibleFaults, Succeeds) {
    // Exercises spurious ENOENT on opendir(). We will try to create the shards, but we will see two
    // ENOENTs on ver/shard1/shard2 and ver/shard1, but then succeed to create ver.
    // Then we may or may not get EEXIST on shard1 and shard2.
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
    ASSERT_TRUE(exists_in_store(storage(), STREAM_ID, entity::KeyType::VERSION));
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, MkdirSensibleFaults,
        testing::Values(
                MkdirFaultParam{{ENOENT, ENOENT, std::nullopt}}, MkdirFaultParam{{ENOENT, ENOENT, ENOENT, EEXIST}},
                MkdirFaultParam{{ENOENT, ENOENT, std::nullopt, EEXIST, EEXIST}}
        ),
        [](const testing::TestParamInfo<MkdirFaults::ParamType>& info) {
            return mkdir_fault_param_to_string(info.param);
        }
);

using MkdirNonsenseFaults = MkdirFaults;

TEST_P(MkdirNonsenseFaults, Throws) {
    // We will fail if we get strange sequences of faults. e.g. from leaf to root, we saw nothing,
    // but then on the way back to the leaf we get more ENOENTs suggesting someone deleted the directories
    // behind us.
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);
    ASSERT_THROW(
            storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone())),
            UnexpectedFileStorageException
    );
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, MkdirNonsenseFaults,
        testing::Values(
                MkdirFaultParam{{ENOENT, ENOENT, std::nullopt, ENOENT}},
                MkdirFaultParam{{ENOENT, ENOENT, std::nullopt, EEXIST, ENOENT}},
                MkdirFaultParam{{ENOENT, ENOENT, ENOENT, ENOENT}}
        ),
        [](const testing::TestParamInfo<MkdirFaults::ParamType>& info) {
            return mkdir_fault_param_to_string(info.param);
        }
);

TEST_F(FileStorageApi, CreateDirectoriesEarlyStop) {
    // We got ENOENT on open(), then we try to mkdir() it, but get EEXIST because the ENOENT is spurious
    Segment segment{storage::get_test_segment()};
    auto key = storage::get_test_key(STREAM_ID, entity::KeyType::VERSION);

    // Ensure the shards exist
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));

    posix().inject_fault(SyscallId::OPEN, ENOENT);
    posix().inject_fault(SyscallId::MKDIR, ENOENT);
    posix().inject_fault(SyscallId::MKDIR, EEXIST);
    posix().inject_fault(SyscallId::MKDIR, EEXIST);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, segment.clone()));
}

using DirectoryOpenDenied = FaultInjection;

TEST_P(DirectoryOpenDenied, WriteRaisesPermission) {
    ASSERT_THROW(
            storage().write(storage::KeySegmentPair(storage::get_test_key(STREAM_ID), storage::get_test_segment())),
            PermissionException
    );
    ASSERT_FALSE(exists_in_store(storage(), STREAM_ID));
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, DirectoryOpenDenied,
        testing::Values(FaultParam(SyscallId::OPEN, EACCES, "OpenKeyDirDenied"sv)),
        [](const testing::TestParamInfo<FaultInjection::ParamType>& info) {
            return std::string(std::get<2>(info.param));
        }
);

using UnexpectedEnoent = FaultInjection;

TEST_P(UnexpectedEnoent, WriteRaisesUnexpected) {
    ASSERT_THROW(
            storage().write(storage::KeySegmentPair(storage::get_test_key(STREAM_ID), storage::get_test_segment())),
            UnexpectedFileStorageException
    );
}

INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, UnexpectedEnoent,
        testing::Values(
                // TODO: Move to RetryableFault once commit_as() recovers from a lost rename reply.
                FaultParam(SyscallId::RENAME, ENOENT, "LostRenameReply"sv)
        ),
        [](const testing::TestParamInfo<FaultInjection::ParamType>& info) {
            return std::string(std::get<2>(info.param));
        }
);

using NamedSyscall = std::pair<SyscallId, std::string_view>;
using NamedErrno = std::pair<PosixError, std::string_view>;

class AtomicOverwrite : public FileBackedStorageFixture,
                        public ::testing::WithParamInterface<std::tuple<NamedSyscall, NamedErrno>> {};

// Overwrites must be atomic. A reader sees the old segment or the new one, never a mixture. A well meaning optimizer
// might write into the existing file in place, which fails here once a fault interrupts it. Crashes and concurrent
// readers would expose the same torn file without any reported error, and this test cannot model them.
TEST_P(AtomicOverwrite, SurvivesFault) {
    const entity::VariantKey key{atom_key_builder().build(STREAM_ID, entity::KeyType::VERSION_REF)};
    // The replacement is smaller, so leftover bytes from the original are detected.
    const Segment original = storage::get_test_segment(20);
    const Segment replacement = storage::get_test_segment(10);
    storage().write(storage::KeySegmentPair(entity::VariantKey{key}, original.clone()));

    const auto& [syscall, error] = GetParam();
    posix().inject_fault(syscall.first, error.first);
    bool raised = false;
    try {
        storage().write(storage::KeySegmentPair(entity::VariantKey{key}, replacement.clone()));
    } catch (const ArcticCategorizedException<ErrorCategory::STORAGE>&) {
        raised = true;
    }
    ASSERT_FALSE(posix().unconsumed_faults());

    // A retried fault may let the overwrite succeed.
    const storage::KeySegmentPair on_disk = storage().read(entity::VariantKey{key}, {});
    ASSERT_TRUE(segments_are_identical(raised ? original : replacement, on_disk.segment()));
}

// RENAME is absent because FaultyPosix performs the rename before reporting the error, so the replacement is
// already committed. EINTR is absent because FaultyPosix performs the write before reporting it, whereas a real
// write() interrupted with EINTR has transferred nothing.
INSTANTIATE_TEST_SUITE_P(
        FileStorageResilience, AtomicOverwrite,
        testing::Combine(
                testing::Values(
                        NamedSyscall{SyscallId::OPEN, "Open"}, NamedSyscall{SyscallId::WRITE, "Write"},
                        NamedSyscall{SyscallId::SYNC, "Sync"}, NamedSyscall{SyscallId::CLOSE, "Close"}
                ),
                testing::Values(
                        NamedErrno{EIO, "EIO"}, NamedErrno{ENOSPC, "ENOSPC"}, NamedErrno{EDQUOT, "EDQUOT"},
                        NamedErrno{EACCES, "EACCES"}, NamedErrno{EROFS, "EROFS"}, NamedErrno{ENOENT, "ENOENT"},
                        NamedErrno{ESTALE, "ESTALE"}
                )
        ),
        [](const testing::TestParamInfo<AtomicOverwrite::ParamType>& info) {
            return fmt::format("{}{}", std::get<0>(info.param).second, std::get<1>(info.param).second);
        }
);

} // namespace

#endif
