/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/storage/mongo/mongo_client.hpp>

#include <cstddef>
#include <iterator>
#include <limits>
#include <locale>
#include <utility>

#include <boost/algorithm/string/predicate.hpp>

#include <bsoncxx/string/to_string.hpp>
#include <bsoncxx/builder/stream/document.hpp>
#include <bsoncxx/types.hpp>
#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/storage/mongo/mongo_instance.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/pool.hpp>
#include <arcticdb/util/preconditions.hpp>
#include <arcticdb/entity/performance_tracing.hpp>
#include <arcticdb/util/exponential_backoff.hpp>
#include <mongocxx/config/version.hpp>
#include <arcticdb/storage/failure_simulation.hpp>

namespace arcticdb::storage::mongo {

namespace detail {

template<typename ElementType>
static std::string get_string_element(const ElementType& element) {
#if (MONGOCXX_VERSION_MAJOR * 1000 + MONGOCXX_VERSION_MINOR) >= 3007
    return bsoncxx::string::to_string(element.get_string().value);
#else
    return element.get_utf8().value.data();
#endif
}

template<typename DocType>
static StreamId stream_id_from_document(DocType& doc, KeyType key_type) {
    StreamId stream_id;
    if (is_string_key_type(key_type))
        stream_id = get_string_element(doc["stream_id"]);
    else
        stream_id = NumericId(doc["stream_id"].get_int64().value);

    return stream_id;
}

template<typename DocType>
static AtomKey atom_key_from_document(DocType& doc, KeyType key_type) {
    auto index_type = IndexDescriptorImpl::Type(doc["index_type"].get_int32().value);
    IndexValue start_index, end_index;
    if (index_type == IndexDescriptorImpl::Type::TIMESTAMP) {
        start_index = doc["start_time"].get_int64().value;
        end_index = doc["end_time"].get_int64().value;
    } else {
        start_index = get_string_element(doc["start_key"]);
        end_index = get_string_element(doc["end_key"]);
    }

    auto stream_id = stream_id_from_document(doc, key_type);

    return AtomKeyBuilder()
            .gen_id(doc["version_id"].get_int64().value)
            .creation_ts(timestamp(doc["creation_ts"].get_int64().value))
            .content_hash(doc["content_hash"].get_int64().value)
            .start_index(start_index)
            .end_index(end_index)
            .build(stream_id, key_type);
}

template<typename DocType>
static RefKey ref_key_from_document(DocType& doc, KeyType key_type) {
    auto stream_id = stream_id_from_document(doc, key_type);
    bool is_old_type = key_type == KeyType::VERSION;
    return RefKey{stream_id, key_type, is_old_type};
}

template<typename DocType>
static entity::VariantKey variant_key_from_document(DocType& doc, const VariantKey& key) {
    auto key_type = variant_key_type(key);
    if (std::holds_alternative<AtomKey>(key)) {
        return detail::atom_key_from_document(doc, key_type);
    } else {
        return detail::ref_key_from_document(doc, key_type);
    }
}

template<typename KeyType>
static void add_common_key_values(bsoncxx::builder::basic::document& basic_builder, const KeyType& key) {
    using namespace bsoncxx::builder::basic;
    using namespace mongocxx;
    using namespace bsoncxx;

    basic_builder.append(kvp("key_type", types::b_int32{static_cast<int32_t>(key.type())}));
    basic_builder.append(kvp("key", fmt::format("{}", key).c_str()));

    if (std::holds_alternative<std::string>(key.id()))
        basic_builder.append(kvp("stream_id", std::get<StringId>(key.id())));
    else
        basic_builder.append(kvp("stream_id", types::b_int64{int64_t(std::get<NumericId>(key.id()))}));
}

static void add_atom_key_values(bsoncxx::builder::basic::document& basic_builder, const AtomKey& key) {
    using namespace bsoncxx::builder::basic;
    using namespace mongocxx;
    using namespace bsoncxx;
    using builder::stream::document;

    basic_builder.append(kvp("version_id", types::b_int64{int64_t(key.version_id())}));
    basic_builder.append(kvp("creation_ts", types::b_int64{int64_t(key.creation_ts())}));
    basic_builder.append(kvp("content_hash", types::b_int64{int64_t(key.content_hash())}));

    auto index_type = arcticdb::stream::get_index_value_type(key);
    basic_builder.append(kvp("index_type", types::b_int32{static_cast<int32_t>(index_type)}));
    if (index_type == IndexDescriptorImpl::Type::TIMESTAMP) {
        basic_builder.append(kvp("start_time", types::b_int64{int64_t(std::get<NumericId>(key.start_index()))}));
        basic_builder.append(kvp("end_time", types::b_int64{int64_t(std::get<NumericId>(key.end_index()))}));
    } else {
        basic_builder.append(kvp("start_key", std::get<StringId>(key.start_index())));
        basic_builder.append(kvp("end_key", std::get<StringId>(key.end_index())));
    }
}

static auto build_document(storage::KeySegmentPair& kv) {
    using namespace bsoncxx::builder::basic;
    using namespace mongocxx;
    using namespace bsoncxx;
    using builder::stream::document;

    const auto& key = kv.variant_key();
    Segment& segment = *kv.segment_ptr();
    const auto total_size = segment.calculate_size();
    /*thread_local*/ std::vector<uint8_t> buffer{};
    buffer.resize(total_size);
    bsoncxx::types::b_binary data = {};
    segment.write_to(buffer.data());
    data.size = uint32_t(total_size);
    data.bytes = buffer.data();

    bsoncxx::builder::basic::document basic_builder{};
    std::visit([&](const auto& k) { add_common_key_values(basic_builder, k); }, key);
    if (std::holds_alternative<AtomKey>(key)) {
        add_atom_key_values(basic_builder, std::get<AtomKey>(key));
    }

    basic_builder.append(kvp("total_size", types::b_int64{int64_t(total_size)}));
    basic_builder.append(kvp("data", types::b_binary{data}));

    return basic_builder.extract();
}

static bool has_uri_option(const bsoncxx::document::view& options, std::string_view name) {
    for (const auto& elem : options) {
        const auto key = elem.key();
        if (boost::iequals(std::string_view(key.data(), key.size()), name, std::locale::classic())) {
            return true;
        }
    }
    return false;
}

static std::size_t find_unescaped(std::string_view sv, std::size_t pos, char target) {
    for (std::size_t i = pos; i < sv.size(); ++i) {
        if (sv[i] == target) {
            return i;
        }
        if (sv[i] == '\\') {
            ++i;
        }
    }
    return std::string_view::npos;
}

static bool has_odd_trailing_backslashes(std::string_view sv) {
    std::size_t count = 0;
    for (std::size_t i = sv.size(); i > 0U && sv[i - 1U] == '\\'; --i) {
        ++count;
    }
    return (count % 2U) != 0U;
}

static bool ends_with_unescaped_amp(std::string_view sv) {
    if (sv.empty() || sv.back() != '&') {
        return false;
    }
    return !has_odd_trailing_backslashes(sv.substr(0U, sv.size() - 1U));
}

static std::size_t find_query_search_start(std::string_view uri, std::size_t authority_start, std::size_t slash_pos) {
    if (slash_pos != std::string_view::npos) {
        return slash_pos + 1U;
    }
    const auto at_pos = find_unescaped(uri, authority_start, '@');
    return (at_pos != std::string_view::npos) ? at_pos + 1U : authority_start;
}

static std::string_view initial_query_separator(std::string_view uri) {
    const auto scheme_pos = uri.find("://");
    const auto authority_start = (scheme_pos == std::string_view::npos) ? 0U : scheme_pos + 3U;
    const auto slash_pos = find_unescaped(uri, authority_start, '/');
    const auto query_search_start = find_query_search_start(uri, authority_start, slash_pos);
    const auto query_pos = find_unescaped(uri, query_search_start, '?');
    if (query_pos == std::string_view::npos) {
        return slash_pos == std::string_view::npos ? "/?" : "?";
    }
    const bool needs_no_sep = (query_pos == uri.size() - 1U) || ends_with_unescaped_amp(uri);
    return needs_no_sep ? "" : "&";
}

static void append_uri_option(std::string& result, std::string_view& sep, std::string_view name, uint64_t value) {
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            value <= static_cast<uint64_t>(std::numeric_limits<int32_t>::max()),
            "MongoDB URI option {} value {} exceeds INT32_MAX",
            name,
            value
    );
    if (has_odd_trailing_backslashes(result)) {
        result.pop_back();
        result.append("%5C");
    }
    fmt::format_to(std::back_inserter(result), "{}{}={}", sep, name, value);
    sep = "&";
}

std::string get_connection_string(
        std::string_view uri, uint64_t min_pool_size, uint64_t max_pool_size, uint64_t selection_timeout_ms
) {
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            uri.find('\0') == std::string_view::npos, "MongoDB URI must not contain embedded NUL characters"
    );
    [[maybe_unused]] const auto instance = MongoInstance::instance();
    std::string result(uri);
    const mongocxx::uri parsed_uri(result);
    const auto uri_options = parsed_uri.options();

    std::string_view sep = initial_query_separator(result);
    const std::pair<std::string_view, uint64_t> defaults[] = {
            {"minPoolSize", min_pool_size},
            {"maxPoolSize", max_pool_size},
            {"serverSelectionTimeoutMS", selection_timeout_ms},
    };
    for (const auto& [name, value] : defaults) {
        if (!has_uri_option(uri_options, name)) {
            append_uri_option(result, sep, name, value);
        }
    }
    return result;
}
} // namespace detail

class MongoClientImpl {
    using Config = arcticdb::proto::mongo_storage::Config;

  public:
    explicit MongoClientImpl(
            const Config& config, uint64_t min_pool_size, uint64_t max_pool_size, uint64_t selection_timeout_ms
    ) :
        instance_(MongoInstance::instance()),
        connection_string_(
                detail::get_connection_string(config.uri(), min_pool_size, max_pool_size, selection_timeout_ms)
        ),
        pool_(mongocxx::uri(connection_string_)),
        client_retry_wait_min_ms_(ConfigsMap::instance()->get_int("MongoClient.RetryWaitMinMs", 100)),
        client_retry_wait_max_ms_(ConfigsMap::instance()->get_int("MongoClient.RetryWaitMaxMs", 2000)) {}

    bool write_segment(
            const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg
    );

    UpdateResult update_segment(
            const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg,
            bool upsert
    );

    std::optional<KeySegmentPair> read_segment(
            const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
    );

    DeleteResult remove_keyvalue(
            const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
    );

    std::vector<VariantKey> list_keys(
            const std::string& database_name, const std::string& collection_name, KeyType key_type,
            const std::optional<std::string>& prefix
    );

    void drop_collection(std::string database_name, std::string collection_name);

    bool key_exists(
            const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
    );

    MongoClientImpl(const MongoClientImpl&) = delete;
    MongoClientImpl(MongoClientImpl&&) = delete;
    MongoClientImpl& operator=(const MongoClientImpl&) = delete;
    MongoClientImpl& operator=(MongoClientImpl&&) = delete;

  private:
    auto get_client() {
        auto try_get = [&]() { return pool_.acquire(); };

        auto client = ExponentialBackoff<std::runtime_error>(client_retry_wait_min_ms_, client_retry_wait_max_ms_)
                              .go(std::move(try_get));
        util::check(bool(client), "Pool did not return a client");
        return client;
    }

    // It is important for the MongoInstance to be first so that it gets destructed last.
    std::shared_ptr<MongoInstance> instance_;
    std::string connection_string_;
    mongocxx::pool pool_;
    uint32_t client_retry_wait_min_ms_;
    uint32_t client_retry_wait_max_ms_;

    auto retry_mongo_operation(auto&& op, std::string_view object_name) {
        return ExponentialBackoff<MongoRetryableException>(client_retry_wait_min_ms_, client_retry_wait_max_ms_)
                .go([&]() {
                    try {
                        return op();
                    } catch (const mongocxx::operation_exception& e) {
                        raise_mongo_server_exception(e, object_name);
                        throw;
                    }
                });
    }
};

void raise_mongo_server_exception(const mongocxx::operation_exception& e, std::string_view object_name) {
    // error code is overloaded; It may belong to the server, mongoc, or libmongocrypt
    // https://jira.mongodb.org/browse/CXX-834
    if (const auto& category = e.code().category(); category == mongocxx::server_error_category()) {
        auto mongo_error_suffix = get_mongo_error_suffix(e, object_name);
        raise<ErrorCode::E_MONGO_RETRYABLE>(
                fmt::format("Mongo Server Error: {} {} {}", mongo_error_suffix, category.name(), e.code().message())
        );
    }
}

bool MongoClientImpl::write_segment(
        const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageWriteGetClient, 0)
    auto client = get_client();

    ARCTICDB_SUBSAMPLE(MongoStorageWriteBuildDoc, 0)
    auto doc = detail::build_document(key_seg);

    auto mongo_operation = [&, &key_seg = std::as_const(key_seg), &doc = std::as_const(doc)]() {
        ARCTICDB_SUBSAMPLE(MongoStorageWriteGetCol, 0)
        mongocxx::database database = client->database(database_name.c_str());
        auto collection = database[collection_name];

        ARCTICDB_SUBSAMPLE(MongoStorageWriteInsertOne, 0)
        ARCTICDB_DEBUG(
                log::storage(), "Mongo client writing data with key {}", variant_key_view(key_seg.variant_key())
        );
        if (std::holds_alternative<RefKey>(key_seg.variant_key())) {
            mongocxx::model::replace_one replace{
                    document{} << "key" << fmt::format("{}", key_seg.ref_key()) << finalize, doc.view()
            };
            replace.upsert(true);
            auto bulk_write = collection.create_bulk_write();
            bulk_write.append(replace);
            return bulk_write.execute().has_value();
        } else {
            return collection.insert_one(doc.view()).has_value();
        }
    };

    return retry_mongo_operation(std::move(mongo_operation), key_seg.key_view());
}

UpdateResult MongoClientImpl::update_segment(
        const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg,
        bool upsert
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageUpdateGetClient, 0)
    auto client = get_client();

    ARCTICDB_SUBSAMPLE(MongoStorageUpdateBuildDoc, 0)
    auto doc = detail::build_document(key_seg);
    ARCTICDB_SUBSAMPLE(MongoStorageUpdateInsertOne, 0)
    mongocxx::model::replace_one replace{
            document{} << "key" << fmt::format("{}", key_seg.variant_key()) << finalize, doc.view()
    };
    replace.upsert(upsert);

    auto mongo_operation = [&, &replace = std::as_const(replace)]() {
        ARCTICDB_SUBSAMPLE(MongoStorageUpdateGetCol, 0)
        mongocxx::database database = client->database(database_name.c_str());
        auto collection = database[collection_name];

        auto bulk_write = collection.create_bulk_write();
        bulk_write.append(replace);
        auto execute_result = bulk_write.execute();
        return UpdateResult{execute_result ? std::optional<int>(execute_result->modified_count()) : std::nullopt};
    };

    return retry_mongo_operation(std::move(mongo_operation), key_seg.key_view());
}

std::optional<KeySegmentPair> MongoClientImpl::read_segment(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageReadGetClient, 0)

    ARCTICDB_SUBSAMPLE(MongoStorageReadFindOne, 0)
    const auto stream_id = variant_key_id(key);
    if (StorageFailureSimulator::instance()->configured())
        StorageFailureSimulator::instance()->go(FailureType::READ);

    auto client = get_client();

    auto mongo_operation = [&, &key = std::as_const(key)]() -> std::optional<KeySegmentPair> {
        ARCTICDB_SUBSAMPLE(MongoStorageReadGetCol, 0)
        auto database = client->database(database_name); // TODO maybe cache
        auto collection = database[collection_name];

        if (auto find_result = collection.find_one(
                    document{} << "key" << fmt::format("{}", key) << "stream_id" << fmt::format("{}", stream_id)
                               << finalize
            );
            find_result) {
            const auto& doc = find_result->view();
            auto size = doc["total_size"].get_int64().value;
            entity::VariantKey stored_key{detail::variant_key_from_document(doc, key)};
            util::check(stored_key == key, "Key mismatch: {} != {}");
            return storage::KeySegmentPair(
                    std::move(stored_key),
                    Segment::from_bytes(
                            const_cast<uint8_t*>(find_result->view()["data"].get_binary().bytes),
                            std::size_t(size),
                            true
                    )
            );
        } else {
            // find_one returned nothing, returns null_opt which would be handled by the caller to throw a
            // KeyNotFoundException
            return std::nullopt;
        }
    };

    return retry_mongo_operation(std::move(mongo_operation), variant_key_view(key));
}

bool MongoClientImpl::key_exists(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageReadGetClient, 0)

    auto client = get_client();

    auto mongo_operation = [&]() {
        ARCTICDB_SUBSAMPLE(MongoStorageKeyExists, 0)
        auto database = client->database(database_name); // TODO maybe cache
        auto collection = database[collection_name];

        ARCTICDB_SUBSAMPLE(MongoStorageKeyExistsFindOne, 0)
        return static_cast<bool>(collection.find_one(document{} << "key" << fmt::format("{}", key) << finalize));
    };
    return retry_mongo_operation(std::move(mongo_operation), variant_key_view(key));
}

DeleteResult MongoClientImpl::remove_keyvalue(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageRemoveGetClient, 0)

    auto client = get_client();

    auto mongo_operation = [&, &key = std::as_const(key)]() {
        auto database = client->database(database_name); // TODO cache
        auto collection = database[collection_name];
        ARCTICDB_SUBSAMPLE(MongoStorageRemoveGetCol, 0)
        mongocxx::stdx::optional<mongocxx::result::delete_result> delete_result;
        if (std::holds_alternative<RefKey>(key)) {
            delete_result = collection.delete_many(
                    document{} << "key" << fmt::format("{}", key) << "stream_id"
                               << fmt::format("{}", variant_key_id(key)) << finalize
            );
        } else {
            delete_result = collection.delete_one(
                    document{} << "key" << fmt::format("{}", key) << "stream_id"
                               << fmt::format("{}", variant_key_id(key)) << finalize
            );
        }
        ARCTICDB_SUBSAMPLE(MongoStorageRemoveDelOne, 0)
        return DeleteResult{delete_result ? std::optional<int>(delete_result->deleted_count()) : std::nullopt};
    };
    return retry_mongo_operation(std::move(mongo_operation), variant_key_view(key));
}

std::vector<VariantKey> MongoClientImpl::list_keys(
        const std::string& database_name, const std::string& collection_name, KeyType key_type,
        const std::optional<std::string>& prefix
) {
    using namespace bsoncxx::builder::stream;
    using bsoncxx::builder::stream::document;
    ARCTICDB_SUBSAMPLE(MongoStorageItTypeGetClient, 0)
    auto client = get_client();

    auto mongo_operation = [&, key_type, &prefix = std::as_const(prefix)]() {
        std::vector<VariantKey> keys;
        ARCTICDB_SUBSAMPLE(MongoStorageItTypeGetCol, 0)
        auto collection = client->database(database_name)[collection_name];
        ARCTICDB_SUBSAMPLE(MongoStorageItTypeFindAll, 0)
        bool has_prefix = prefix.has_value() && (!prefix->empty());
        auto cursor =
                has_prefix ? collection.find(document{} << "stream_id" << *prefix << finalize) : collection.find({});

        for (auto& doc : cursor) {
            VariantKey key;
            if (!is_ref_key_class(key_type))
                key = detail::atom_key_from_document(doc, key_type);
            else
                key = detail::ref_key_from_document(doc, key_type);
            keys.emplace_back(key);
            ARCTICDB_SUBSAMPLE(MongoStorageItTypeNext, 0)
        }
        return keys;
    };
    auto object_name = prefix.has_value() ? fmt::format("prefix:{}", *prefix) : "all_keys";
    return retry_mongo_operation(std::move(mongo_operation), object_name);
}

void MongoClientImpl::drop_collection(std::string database_name, std::string collection_name) {
    using bsoncxx::builder::stream::document;
    using bsoncxx::builder::stream::finalize;

    auto client = get_client();
    try {
        auto collection = client->database(database_name)[collection_name];
        collection.drop();
    } catch (const std::exception& e) {
        log::storage().info(
                "Got an exception from Mongo: {} when trying to delete: {}:{}", e.what(), database_name, collection_name
        );
    }
}

/*
 * Pimpl idiom hides mongo headers from python code, and avoids problems with Mongo Cxx's
 * rather promiscuous namespace usage.
 */
MongoClient::MongoClient(
        const Config& config, uint64_t min_pool_size, uint64_t max_pool_size, uint64_t selection_timeout_ms
) :
    client_(new MongoClientImpl(config, min_pool_size, max_pool_size, selection_timeout_ms)) {}

MongoClient::~MongoClient() { delete client_; }

bool MongoClient::write_segment(
        const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg
) {
    return client_->write_segment(database_name, collection_name, key_seg);
}

UpdateResult MongoClient::update_segment(
        const std::string& database_name, const std::string& collection_name, storage::KeySegmentPair& key_seg,
        bool upsert
) {
    return client_->update_segment(database_name, collection_name, key_seg, upsert);
}

std::optional<KeySegmentPair> MongoClient::read_segment(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    return client_->read_segment(database_name, collection_name, key);
}

DeleteResult MongoClient::remove_keyvalue(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    return client_->remove_keyvalue(database_name, collection_name, key);
}

std::vector<VariantKey> MongoClient::list_keys(
        const std::string& database_name, const std::string& collection_name, KeyType key_type,
        const std::optional<std::string>& prefix
) {
    return client_->list_keys(database_name, collection_name, key_type, prefix);
}

void MongoClient::drop_collection(std::string database_name, std::string collection_name) {
    client_->drop_collection(database_name, collection_name);
}

bool MongoClient::key_exists(
        const std::string& database_name, const std::string& collection_name, const entity::VariantKey& key
) {
    return client_->key_exists(database_name, collection_name, key);
}

std::string get_mongo_error_suffix(const mongocxx::operation_exception& e, std::string_view object_name) {
    auto error_code = e.code().value();
    return fmt::format("MongoError#{}: {} for object {}", error_code, e.what(), object_name);
}

} // namespace arcticdb::storage::mongo
