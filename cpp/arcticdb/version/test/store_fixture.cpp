#include <arcticdb/entity/protobufs/lmdb_storage.hpp>
#include <arcticdb/storage/library.hpp>
#include <arcticdb/storage/memory/memory_storage.hpp>
#include <arcticdb/version/test/store_fixture.hpp>

#include <filesystem>

namespace {

using namespace arcticdb;

std::pair<storage::LibraryPath, arcticdb::proto::storage::LibraryConfig> get_lmdb_config(
        const std::filesystem::path& temp_path, const std::string& lib_name
) {
    auto unique_lib_name = fmt::format("{}_{}", lib_name, util::SysClock::nanos_since_epoch());
    arcticdb::proto::storage::LibraryConfig config;

    config.mutable_lib_desc()->set_name(unique_lib_name);
    // on windows, path is only implicitly converted to wstring, not string
    arcticdb::proto::storage::VariantStorage lmdb_config;
    arcticdb::proto::lmdb_storage::Config cfg;
    cfg.set_path(temp_path.string());
    // 128 MiB - needs to be reasonably small else Windows build runs out of disk
    cfg.set_map_size(128ULL * (1ULL << 20));
    util::pack_to_any(cfg, *lmdb_config.mutable_config());

    auto library_path = storage::LibraryPath::from_delim_path(unique_lib_name);
    auto storage_id = fmt::format("{}_store", unique_lib_name);
    config.mutable_lib_desc()->add_storage_ids(storage_id);
    config.mutable_storage_by_id()->insert(
            google::protobuf::MapPair<std::decay_t<decltype(storage_id)>, std::decay_t<decltype(lmdb_config)>>(
                    storage_id, lmdb_config
            )
    );
    return std::make_pair(library_path, config);
}

std::shared_ptr<storage::Library> test_library_from_config(
        const storage::LibraryPath& lib_path, const arcticdb::proto::storage::LibraryConfig& lib_cfg
) {
    const auto& storage_cfg = lib_cfg.storage_by_id();
    auto vs_cfg = lib_cfg.lib_desc().has_version()
                          ? storage::LibraryDescriptor::VariantStoreConfig{lib_cfg.lib_desc().version()}
                          : std::monostate{};
    return std::make_shared<storage::Library>(
            lib_path,
            storage::create_storages(lib_path, storage::OpenMode::DELETE, storage_cfg, storage::NativeVariantStorage()),
            std::move(vs_cfg)
    );
}

/**
 * Uses the argument to create a LibraryConfig for LMDB storage and instantiate a Library with it.
 *
 * Note: the VariantStoreConfig will be monostate. If you need a version store with special config, then inline this
 * function and modify the config.
 */
std::shared_ptr<storage::Library> get_lmdb_test_library(
        const std::filesystem::path& temp_path, const std::string& lib_name
) {
    auto [lib_path, config] = get_lmdb_config(temp_path, lib_name);
    return test_library_from_config(lib_path, config);
}

/**
 * Creates the first two c'tor arguments needed to create a MemoryStorage-backed Library.
 */
std::tuple<storage::LibraryPath, std::shared_ptr<storage::Storages>> get_in_memory_config(
        const std::string& name = "test"
) {
    using namespace arcticdb::storage;
    LibraryPath path{name.c_str(), "store"};
    auto storages = create_storages(path, OpenMode::DELETE, {memory::pack_config()});
    return std::make_tuple(path, std::move(storages));
}

std::shared_ptr<arcticdb::storage::Library> get_in_memory_test_library(
        storage::LibraryDescriptor::VariantStoreConfig cfg = {}, const std::string& name = "test"
) {
    auto [path, storages] = get_in_memory_config(name);
    auto library = std::make_shared<arcticdb::storage::Library>(path, std::move(storages), std::move(cfg));
    return library;
}

} // namespace

namespace arcticdb {

TestStore::TestStore() : temp_dir_(*::testing::UnitTest::GetInstance()->current_test_info()) {}

void TestStore::SetUp() {
    test_store_ =
            std::make_shared<version_store::PythonVersionStore>(get_lmdb_test_library(temp_dir_.get(), get_name()));
}

version_store::PythonVersionStore get_in_memory_engine(const storage::LibraryDescriptor::VariantStoreConfig& cfg) {
    return version_store::PythonVersionStore(get_in_memory_test_library(cfg));
}

void InMemoryTestStore::SetUp() {
    test_store_ = std::make_shared<version_store::PythonVersionStore>(get_in_memory_test_library());
}

} // namespace arcticdb
