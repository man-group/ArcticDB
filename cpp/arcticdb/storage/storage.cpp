/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/storage/storage.hpp>
#include <arcticdb/stream/index.hpp>
#include <arcticdb/util/configs_map.hpp>

#include <random>

namespace arcticdb::storage {

bool Storage::test_atomic_write_support() {
    auto atomic_write_works_as_expected = false;

    std::random_device rd;
    std::mt19937_64 e2(rd());
    std::uniform_int_distribution<uint64_t> dist;
    // We use the configs map to get a custom suffix to allow inserting a fail trigger for tests
    auto dummy_key_suffix = ConfigsMap::instance()->get_string("Storage.AtomicSupportTestSuffix", "");
    auto dummy_key =
            RefKey(fmt::format("ATOMIC_TEST_{}_{}{}", dist(e2), dist(e2), dummy_key_suffix), KeyType::ATOMIC_LOCK);
    auto descriptor = stream_descriptor("test", stream::RowCountIndex(), {});
    auto dummy_segment = Segment::initialize(
            SegmentHeader{}, std::make_shared<Buffer>(), descriptor.data_ptr(), descriptor.fields_ptr(), descriptor.id()
    );
    try {
        // First write should succeed (as we've chosen a unique random key, previously not written to the storage).
        write_if_none(KeySegmentPair{dummy_key, dummy_segment.clone()});
        try {
            // Second write should fail with an AtomicOperationFailed because the key is already written.
            write_if_none(KeySegmentPair{dummy_key, dummy_segment.clone()});
            // If second write succeeded then storage ignores the IfNoneMatch headers and doesn't support atomic
            // writes. (e.g. Vast)
            atomic_write_works_as_expected = false;
        } catch (AtomicOperationFailedException&) {
            atomic_write_works_as_expected = true;
        }
        remove(dummy_key, RemoveOpts{});
    } catch (NotImplementedException&) {
        // If a write_if_none raises a NotImplementedException it doesn't support atomic writes. (e.g. Pure does
        // this)
        atomic_write_works_as_expected = false;
    }
    return atomic_write_works_as_expected;
}

} // namespace arcticdb::storage
