/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>
#include <arcticdb/arrow/arrow_handlers.hpp>
#include <arcticdb/storage/library.hpp>
#include <arcticdb/storage/memory/memory_storage.hpp>
#include <arcticdb/stream/test/stream_test_common.hpp>
#include <arcticdb/util/native_handler.hpp>
#include <arcticdb/version/local_versioned_engine.hpp>

#include <mutex>

namespace arcticdb {

namespace {

using namespace storage;

// Delegates to a MemoryStorage. After corrupt_next_read(key_type), the next read of that key type is returned with
// the end of its body corrupted.
class CorruptingStorage final : public Storage {
  public:
    explicit CorruptingStorage(const LibraryPath& lib) :
        Storage(lib, OpenMode::DELETE),
        inner_(lib, OpenMode::DELETE, memory::MemoryStorage::Config{}) {}

    std::string name() const final { return "corrupting"; }

    void corrupt_next_read(KeyType key_type) {
        std::lock_guard lock(mutex_);
        corrupt_key_type_ = key_type;
        reads_since_corruption_ = 0;
    }

    // Reads of the corrupted key type, including the corrupted one
    size_t reads_since_corruption() {
        std::lock_guard lock(mutex_);
        return reads_since_corruption_;
    }

  private:
    void do_write(KeySegmentPair& key_seg) final { inner_.write(key_seg); }
    void do_write_if_none(KeySegmentPair& key_seg) final { inner_.write_if_none(key_seg); }
    void do_update(KeySegmentPair& key_seg, UpdateOpts opts) final { inner_.update(key_seg, opts); }

    void do_read(VariantKey&& variant_key, const ReadVisitor& visitor, ReadKeyOpts opts) final {
        auto key_seg = do_read(std::move(variant_key), opts);
        visitor(key_seg.variant_key(), std::move(*key_seg.segment_ptr()));
    }

    KeySegmentPair do_read(VariantKey&& variant_key, ReadKeyOpts opts) final {
        const auto key_type = variant_key_type(variant_key);
        auto key_seg = inner_.read(std::move(variant_key), opts);
        std::lock_guard lock(mutex_);
        if (key_type == corrupt_key_type_ && reads_since_corruption_++ == 0) {
            auto body = key_seg.segment_ptr()->buffer();
            for (size_t i = body.bytes() * 3 / 4; i < body.bytes(); ++i) {
                body.data()[i] ^= 0xFF;
            }
        }
        return key_seg;
    }

    void do_remove(VariantKey&& variant_key, RemoveOpts opts) final { inner_.remove(std::move(variant_key), opts); }
    void do_remove(std::span<VariantKey> variant_keys, RemoveOpts opts) final { inner_.remove(variant_keys, opts); }
    bool do_key_exists(const VariantKey& key) final { return inner_.key_exists(key); }
    bool do_supports_prefix_matching() const final { return false; }
    SupportsAtomicWrites do_supports_atomic_writes() const final { return SupportsAtomicWrites::NO; }
    bool do_fast_delete() final { return false; }

    bool do_iterate_type_until_match(KeyType key_type, const IterateTypePredicate& visitor, const std::string& prefix)
            final {
        bool matched = false;
        inner_.iterate_type(key_type, [&](VariantKey&& key) { matched = matched || visitor(std::move(key)); }, prefix);
        return matched;
    }

    std::string do_key_path(const VariantKey&) const final { return {}; }

    memory::MemoryStorage inner_;
    std::mutex mutex_;
    KeyType corrupt_key_type_ = KeyType::UNDEFINED;
    size_t reads_since_corruption_ = 0;
};

constexpr size_t num_rows = 100;
const StreamId symbol{"sym"};
constexpr auto max_retries_config = "VersionStore.PandasDecodeErrorMaxRetries";

struct DecodeRetryTest : testing::Test {
    void SetUp() override {
        const LibraryPath path{"a", "b"};
        storage_ = std::make_shared<CorruptingStorage>(path);
        auto storages = std::make_shared<Storages>(Storages::StorageVector{storage_}, OpenMode::DELETE);
        engine_.emplace(std::make_shared<Library>(path, std::move(storages)));
        const std::array fields{
                scalar_field(DataType::UINT8, "a"),
                scalar_field(DataType::UINT16, "b"),
                scalar_field(DataType::UINT32, "c"),
                scalar_field(DataType::UINT64, "d")
        };
        auto test_frame = get_test_frame<stream::TimeseriesIndex>(symbol, fields, num_rows, 0);
        engine_->write_versioned_dataframe_internal(symbol, std::move(test_frame.frame_), false, false, false);
        register_native_handler_data_factory();
    }

    SegmentInMemory read(ReadOptions read_options = {}, OutputFormat output_format = OutputFormat::NATIVE) {
        auto handler_data =
                std::make_shared<std::any>(TypeHandlerRegistry::instance()->get_handler_data(output_format));
        return engine_
                ->read_dataframe_version_internal(
                        symbol, pipelines::VersionQuery{}, std::make_shared<ReadQuery>(), read_options, handler_data
                )
                .root_.frame_and_descriptor_.frame_;
    }

    static void check_frame(const SegmentInMemory& frame) {
        ASSERT_EQ(frame.row_count(), num_rows);
        for (size_t row = 0; row < num_rows; ++row) {
            ASSERT_EQ(frame.scalar_at<uint8_t>(row, 1).value(), static_cast<uint8_t>(row));
            ASSERT_EQ(frame.scalar_at<uint16_t>(row, 2).value(), row);
            ASSERT_EQ(frame.scalar_at<uint32_t>(row, 3).value(), row);
            ASSERT_EQ(frame.scalar_at<uint64_t>(row, 4).value(), row);
        }
    }

    // The version ref key is only read again once the cached version map entry is stale
    ScopedConfig reload_interval_{"VersionMap.ReloadInterval", 0};
    std::shared_ptr<CorruptingStorage> storage_;
    std::optional<version_store::LocalVersionedEngine> engine_;
};

} // namespace

TEST_F(DecodeRetryTest, DecodeErrorIsNotRetriedByDefault) {
    auto config = ScopedConfig::unset_int(max_retries_config);
    storage_->corrupt_next_read(KeyType::TABLE_DATA);
    ASSERT_THROW(read(), CodecException);
    ASSERT_EQ(storage_->reads_since_corruption(), 1);
}

TEST_F(DecodeRetryTest, ReadsDataKeyAgainAndDecodesIntoTheSameFrame) {
    // The corruption is in the last column, so the others are already decoded into the frame when it fails
    ScopedConfig config(max_retries_config, 1);
    storage_->corrupt_next_read(KeyType::TABLE_DATA);
    check_frame(read());
    ASSERT_EQ(storage_->reads_since_corruption(), 2);
}

TEST_F(DecodeRetryTest, ArrowOutputDataKeyIsNotRetried) {
    register_arrow_handler_data_factory();
    register_arrow_timestamp_type();
    ScopedConfig config(max_retries_config, 1);
    ReadOptions read_options;
    read_options.set_output_config(ArrowOutputConfig{});
    storage_->corrupt_next_read(KeyType::TABLE_DATA);
    ASSERT_THROW(read(read_options, OutputFormat::ARROW), CodecException);
    ASSERT_EQ(storage_->reads_since_corruption(), 1);
}

TEST_F(DecodeRetryTest, ReadsIndexKeyAgainAfterDecodeError) {
    {
        auto config = ScopedConfig::unset_int(max_retries_config);
        storage_->corrupt_next_read(KeyType::TABLE_INDEX);
        // The read wraps a failure to read the index key
        ASSERT_THROW(read(), NoDataFoundException);
    }
    ScopedConfig config(max_retries_config, 1);
    storage_->corrupt_next_read(KeyType::TABLE_INDEX);
    check_frame(read());
    ASSERT_EQ(storage_->reads_since_corruption(), 2);
}

TEST_F(DecodeRetryTest, ReadsVersionRefKeyAgainAfterDecodeError) {
    // Without retries, a ref key that fails to load falls back to iterating the version keys
    ScopedConfig config(max_retries_config, 1);
    storage_->corrupt_next_read(KeyType::VERSION_REF);
    check_frame(read());
    ASSERT_EQ(storage_->reads_since_corruption(), 2);
}

} // namespace arcticdb
