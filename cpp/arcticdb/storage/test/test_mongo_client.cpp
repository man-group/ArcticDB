/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <gtest/gtest.h>

#include <arcticdb/storage/mongo/mongo_client.hpp>
#include <arcticdb/storage/mongo/mongo_instance.hpp>
#include <arcticdb/storage/mongo/mongo_storage.hpp>
#include <arcticdb/util/configs_map.hpp>
#include <arcticdb/util/error_code.hpp>

#include <bsoncxx/types.hpp>
#include <mongocxx/exception/logic_error.hpp>
#include <mongocxx/pool.hpp>
#include <mongocxx/uri.hpp>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace {

using arcticdb::UserInputException;
using arcticdb::storage::mongo::detail::get_connection_string;

std::string_view to_std_sv(bsoncxx::stdx::string_view sv) { return {sv.data(), sv.size()}; }

std::optional<int32_t> get_int32_option(const mongocxx::uri& parsed, const char* expected_key) {
    const std::span<const char> target(expected_key, std::char_traits<char>::length(expected_key));
    const auto options = parsed.options();
    for (const auto& elem : options) {
        if (std::ranges::equal(elem.key(), target, arcticdb::storage::mongo::detail::ascii_iequals_char)) {
            return elem.get_int32().value;
        }
    }
    return std::nullopt;
}

class MongoClientUriTest : public ::testing::Test {
  protected:
    static void SetUpTestSuite() { (void)arcticdb::storage::mongo::MongoInstance::instance(); }
};

struct UriShapeCase {
    std::string_view input;
    std::string_view expected_prefix;
    std::string_view expected_suffix;
    std::string_view expected_db;
};

constexpr std::string_view kBaseUri = "mongodb://127.0.0.1:27017/?";
constexpr std::string_view kDefaultOptions = "minPoolSize=100&maxPoolSize=1000&serverSelectionTimeoutMS=500";

std::string with_default_query(std::string_view trailing_query) {
    std::string out;
    out.reserve(kBaseUri.size() + kDefaultOptions.size() + 1U + trailing_query.size());
    out.append(kBaseUri);
    out.append(kDefaultOptions);
    out.push_back('&');
    out.append(trailing_query);
    return out;
}

void expect_default_options(const mongocxx::uri& parsed, int32_t min_pool, int32_t max_pool, int32_t timeout_ms) {
    EXPECT_EQ(get_int32_option(parsed, "minPoolSize"), min_pool);
    EXPECT_EQ(parsed.max_pool_size(), max_pool);
    EXPECT_EQ(parsed.server_selection_timeout_ms(), timeout_ms);
}

void verify_uri_shape(const UriShapeCase& tc) {
    SCOPED_TRACE(tc.input);
    const auto conn = get_connection_string(tc.input, 100, 1000, 500);

    std::string expected;
    expected.reserve(tc.expected_prefix.size() + kDefaultOptions.size() + tc.expected_suffix.size());
    expected.append(tc.expected_prefix);
    expected.append(kDefaultOptions);
    expected.append(tc.expected_suffix);
    EXPECT_EQ(conn, expected);

    const mongocxx::uri parsed(conn);
    EXPECT_EQ(parsed.database(), tc.expected_db);
    expect_default_options(parsed, 100, 1000, 500);
}

TEST_F(MongoClientUriTest, InsertsDefaultOptionsAcrossUriShapes) {
    constexpr UriShapeCase kCases[] = {
            {"mongodb://127.0.0.1:27017", "mongodb://127.0.0.1:27017/?", "", ""},
            {"mongodb://127.0.0.1", "mongodb://127.0.0.1/?", "", ""},
            {"mongodb://127.0.0.1:27017/", "mongodb://127.0.0.1:27017/?", "", ""},
            {"mongodb://127.0.0.1:27017/mydb", "mongodb://127.0.0.1:27017/mydb?", "", "mydb"},
            {"mongodb://127.0.0.1:27017/?tls=true", "mongodb://127.0.0.1:27017/?", "&tls=true", ""},
            {"mongodb://127.0.0.1:27017/mydb?tls=true", "mongodb://127.0.0.1:27017/mydb?", "&tls=true", "mydb"},
            {"mongodb://127.0.0.1:27017/?", "mongodb://127.0.0.1:27017/?", "", ""},
            {"mongodb://127.0.0.1:27017/?tls=true&", "mongodb://127.0.0.1:27017/?", "&tls=true&", ""},
            {"mongodb://127.0.0.1:27017/?appName=foo?", "mongodb://127.0.0.1:27017/?", "&appName=foo?", ""},
            {"mongodb+srv://cluster0.example.com", "mongodb+srv://cluster0.example.com/?", "", ""},
            {"mongodb+srv://cluster0.example.com/mydb", "mongodb+srv://cluster0.example.com/mydb?", "", "mydb"},
            {"mongodb://h1:27017,h2:27018", "mongodb://h1:27017,h2:27018/?", "", ""},
            {"mongodb://[::1]:27017", "mongodb://[::1]:27017/?", "", ""},
            {"mongodb://user:p%2Fss%3F@127.0.0.1:27017", "mongodb://user:p%2Fss%3F@127.0.0.1:27017/?", "", ""},
            {"mongodb://%2Ftmp%2Fmongodb-27017.sock", "mongodb://%2Ftmp%2Fmongodb-27017.sock/?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017", "mongodb://user:p?ss@127.0.0.1:27017/?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1", "mongodb://user:p?ss@127.0.0.1/?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017/mydb", "mongodb://user:p?ss@127.0.0.1:27017/mydb?", "", "mydb"},
            {"mongodb://user:p?ss@127.0.0.1:27017/?", "mongodb://user:p?ss@127.0.0.1:27017/?", "", ""},
            {"mongodb://user:p\\/ss@127.0.0.1:27017", "mongodb://user:p\\/ss@127.0.0.1:27017/?", "", ""},
            {"mongodb+srv://user:p?ss@cluster0.example.com", "mongodb+srv://user:p?ss@cluster0.example.com/?", "", ""},
            {"mongodb://127.0.0.1:27017/my@db", "mongodb://127.0.0.1:27017/my@db?", "", "my@db"},
            {"mongodb://127.0.0.1:27017/?appName=a@b", "mongodb://127.0.0.1:27017/?", "&appName=a@b", ""},
            {"mongodb://127.0.0.1:27017/mydb?appName=a@b", "mongodb://127.0.0.1:27017/mydb?", "&appName=a@b", "mydb"},
    };

    for (const auto& tc : kCases) {
        verify_uri_shape(tc);
    }
}

TEST_F(MongoClientUriTest, InsertsDefaultOptionsForSlashlessQueriesWhenSupported) {
    try {
        (void)mongocxx::uri("mongodb://127.0.0.1:27017?tls=true");
    } catch (const mongocxx::logic_error&) {
        GTEST_SKIP() << "Installed libmongoc requires '/' before '?'";
    }

    constexpr UriShapeCase kCases[] = {
            {"mongodb://127.0.0.1:27017?tls=true", "mongodb://127.0.0.1:27017?", "&tls=true", ""},
            {"mongodb://127.0.0.1:27017?", "mongodb://127.0.0.1:27017?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017?", "mongodb://user:p?ss@127.0.0.1:27017?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017?tls=true", "mongodb://user:p?ss@127.0.0.1:27017?", "&tls=true", ""},
    };

    for (const auto& tc : kCases) {
        verify_uri_shape(tc);
    }
}

TEST_F(MongoClientUriTest, PreservesBackslashEscapedDelimitersAndTrailingBackslashes) {
    struct AppNameCase {
        std::string_view query;
        std::string_view expected_appname;
    };

    constexpr AppNameCase kAppNameCases[] = {
            {"appName=foo\\&", "foo\\&"},
            {"appName=foo\\\\&", "foo\\\\"},
            {"appName=foo\\", "foo\\"},
            {"appName=foo\\\\", "foo\\\\"},
            {"appName=foo\\\\\\", "foo\\\\\\"},
    };

    for (const auto& tc : kAppNameCases) {
        SCOPED_TRACE(tc.query);
        const auto conn = get_connection_string(std::string(kBaseUri) + std::string(tc.query), 100, 1000, 500);
        EXPECT_EQ(conn, with_default_query(tc.query));
        const mongocxx::uri parsed(conn);
        ASSERT_TRUE(parsed.appname());
        EXPECT_EQ(to_std_sv(*parsed.appname()), tc.expected_appname);
        expect_default_options(parsed, 100, 1000, 500);
    }

    const auto ca_conn = get_connection_string("mongodb://127.0.0.1:27017/?tlsCAFile=C:\\certs\\", 100, 1000, 500);
    EXPECT_EQ(ca_conn, with_default_query("tlsCAFile=C:\\certs\\"));
    const mongocxx::uri ca_file(ca_conn);
    ASSERT_TRUE(ca_file.tls_ca_file());
    EXPECT_EQ(to_std_sv(*ca_file.tls_ca_file()), "C:\\certs\\");
    expect_default_options(ca_file, 100, 1000, 500);

    const auto key_pwd_conn =
            get_connection_string("mongodb://127.0.0.1:27017/?tlsCertificateKeyFilePassword=secret\\", 100, 1000, 500);
    EXPECT_EQ(key_pwd_conn, with_default_query("tlsCertificateKeyFilePassword=secret\\"));
    const mongocxx::uri key_pwd(key_pwd_conn);
    ASSERT_TRUE(key_pwd.tls_certificate_key_file_password());
    EXPECT_EQ(to_std_sv(*key_pwd.tls_certificate_key_file_password()), "secret\\");
    expect_default_options(key_pwd, 100, 1000, 500);

    const auto rs_conn = get_connection_string("mongodb://127.0.0.1:27017/?replicaSet=rs\\", 100, 1000, 500);
    EXPECT_EQ(rs_conn, with_default_query("replicaSet=rs\\"));
    const mongocxx::uri replica_set(rs_conn);
    EXPECT_EQ(replica_set.replica_set(), "rs\\");
    expect_default_options(replica_set, 100, 1000, 500);

    const std::string all_present_trailing_bs =
            "mongodb://127.0.0.1:27017/?minPoolSize=5&maxPoolSize=20&serverSelectionTimeoutMS=750&appName=foo\\";
    EXPECT_EQ(get_connection_string(all_present_trailing_bs, 100, 1000, 500), all_present_trailing_bs);

    const auto partial_conn =
            get_connection_string("mongodb://127.0.0.1:27017/?minPoolSize=5&appName=foo\\", 100, 1000, 500);
    EXPECT_EQ(
            partial_conn,
            "mongodb://127.0.0.1:27017/?maxPoolSize=1000&serverSelectionTimeoutMS=500&minPoolSize=5&appName=foo\\"
    );
    const mongocxx::uri partial_trailing_bs(partial_conn);
    ASSERT_TRUE(partial_trailing_bs.appname());
    EXPECT_EQ(to_std_sv(*partial_trailing_bs.appname()), "foo\\");
    expect_default_options(partial_trailing_bs, 5, 1000, 500);
}

TEST_F(MongoClientUriTest, PreservesParsedComponentsAndPoolConstruction) {
    const mongocxx::uri bare(get_connection_string("mongodb://127.0.0.1:27017", 100, 1000, 500));
    ASSERT_EQ(bare.hosts().size(), 1U);
    EXPECT_EQ(bare.hosts()[0].name, "127.0.0.1");
    EXPECT_EQ(bare.hosts()[0].port, 27017U);
    EXPECT_NO_THROW((void)mongocxx::pool(bare));

    const mongocxx::uri multi(get_connection_string("mongodb://h1:27017,h2:27018", 100, 1000, 500));
    ASSERT_EQ(multi.hosts().size(), 2U);

    const mongocxx::uri ipv6(get_connection_string("mongodb://[::1]:27017", 100, 1000, 500));
    ASSERT_EQ(ipv6.hosts().size(), 1U);
    EXPECT_EQ(ipv6.hosts()[0].name, "::1");

    const mongocxx::uri encoded_creds(get_connection_string("mongodb://user:p%2Fss%3F@127.0.0.1:27017", 100, 1000, 500)
    );
    EXPECT_EQ(encoded_creds.username(), "user");
    EXPECT_EQ(encoded_creds.password(), "p/ss?");

    const mongocxx::uri raw_q_creds(get_connection_string("mongodb://user:p?ss@127.0.0.1", 100, 1000, 500));
    ASSERT_EQ(raw_q_creds.hosts().size(), 1U);
    EXPECT_EQ(raw_q_creds.hosts()[0].name, "127.0.0.1");
    EXPECT_EQ(raw_q_creds.username(), "user");
    EXPECT_EQ(raw_q_creds.password(), "p?ss");
    EXPECT_NO_THROW((void)mongocxx::pool(raw_q_creds));

    const mongocxx::uri raw_q_trailing(get_connection_string("mongodb://user:p?ss@127.0.0.1:27017/?", 100, 1000, 500));
    EXPECT_NO_THROW((void)mongocxx::pool(raw_q_trailing));

    const mongocxx::uri tls_trailing_amp(get_connection_string("mongodb://127.0.0.1:27017/?tls=true&", 100, 1000, 500));
    EXPECT_TRUE(tls_trailing_amp.tls());

    const mongocxx::uri val_q(get_connection_string("mongodb://127.0.0.1:27017/?appName=foo?", 100, 1000, 500));
    ASSERT_TRUE(val_q.appname());
    EXPECT_EQ(to_std_sv(*val_q.appname()), "foo?");

    const mongocxx::uri val_at(get_connection_string("mongodb://127.0.0.1:27017/?appName=a@b", 100, 1000, 500));
    ASSERT_TRUE(val_at.appname());
    EXPECT_EQ(to_std_sv(*val_at.appname()), "a@b");
}

TEST_F(MongoClientUriTest, PreservesUserSuppliedOptionsCaseInsensitively) {
    // Regression: libmongoc lowercases keys in uri.options(), so camelCase lookups missed and duplicated options.
    // Also matches test_arctic.py (`/?maxPoolSize=10`) with default minPoolSize=100.
    struct OptionCase {
        std::string_view query;
        uint64_t arg_timeout_ms;
        std::string_view expected_inserted;
        int32_t expected_min;
        int32_t expected_max;
        int32_t expected_timeout;
        bool construct_pool = false;
    };

    constexpr OptionCase kCases[] = {
            {"maxPoolSize=10", 120000, "minPoolSize=100&serverSelectionTimeoutMS=120000&", 100, 10, 120000, true},
            {"minPoolSize=25", 120000, "maxPoolSize=1000&serverSelectionTimeoutMS=120000&", 25, 1000, 120000},
            {"serverSelectionTimeoutMS=250", 120000, "minPoolSize=100&maxPoolSize=1000&", 100, 1000, 250},
            {"maxPoolSize=0&serverSelectionTimeoutMS=0", 500, "minPoolSize=100&", 100, 0, 0},
            {"minPoolSize=0", 500, "maxPoolSize=1000&serverSelectionTimeoutMS=500&", 0, 1000, 500},
    };

    for (const auto& tc : kCases) {
        SCOPED_TRACE(tc.query);
        const auto conn =
                get_connection_string(std::string(kBaseUri) + std::string(tc.query), 100, 1000, tc.arg_timeout_ms);
        EXPECT_EQ(conn, std::string(kBaseUri) + std::string(tc.expected_inserted) + std::string(tc.query));
        const mongocxx::uri parsed(conn);
        expect_default_options(parsed, tc.expected_min, tc.expected_max, tc.expected_timeout);
        if (tc.construct_pool) {
            EXPECT_NO_THROW((void)mongocxx::pool(parsed));
        }
    }

    for (const std::string_view all_present : {
                 "mongodb://127.0.0.1:27017/?minpoolsize=5&maxpoolsize=20&serverselectiontimeoutms=750",
                 "mongodb://127.0.0.1:27017/?MINPOOLSIZE=5&MAXPOOLSIZE=20&SERVERSELECTIONTIMEOUTMS=750",
         }) {
        EXPECT_EQ(get_connection_string(all_present, 100, 1000, 120000), all_present);
    }
}

TEST_F(MongoClientUriTest, InvalidUriAndOptionBoundsThrow) {
    EXPECT_THROW((void)get_connection_string("not-a-valid-uri", 100, 1000, 500), mongocxx::logic_error);
    EXPECT_THROW((void)get_connection_string("", 100, 1000, 500), mongocxx::logic_error);
    EXPECT_THROW((void)get_connection_string("mongodb://127.0.0.1:27017//", 100, 1000, 500), mongocxx::logic_error);

    constexpr std::string_view kEmbeddedNul("mongodb://127.0.0.1:27017\0trailing", 34);
    EXPECT_THROW((void)get_connection_string(kEmbeddedNul, 100, 1000, 500), UserInputException);

    constexpr uint64_t kOverInt32Max = static_cast<uint64_t>(std::numeric_limits<int32_t>::max()) + 1U;
    EXPECT_THROW(
            (void)get_connection_string("mongodb://127.0.0.1:27017", kOverInt32Max, 1000, 500), UserInputException
    );
    EXPECT_THROW((void)get_connection_string("mongodb://127.0.0.1:27017", 100, kOverInt32Max, 500), UserInputException);
    EXPECT_THROW(
            (void)get_connection_string("mongodb://127.0.0.1:27017", 100, 1000, kOverInt32Max), UserInputException
    );
    EXPECT_THROW(
            (void)get_connection_string("mongodb://127.0.0.1:27017/?minPoolSize=5", kOverInt32Max, 1000, 500),
            UserInputException
    );
    EXPECT_THROW(
            (void)get_connection_string("mongodb://127.0.0.1:27017/?maxPoolSize=10", 100, kOverInt32Max, 500),
            UserInputException
    );
    EXPECT_THROW(
            (void
            )get_connection_string("mongodb://127.0.0.1:27017/?serverSelectionTimeoutMS=250", 100, 1000, kOverInt32Max),
            UserInputException
    );
}

TEST_F(MongoClientUriTest, NegativeMongoConfigsThrow) {
    arcticdb::proto::mongo_storage::Config cfg;
    cfg.set_uri("mongodb://127.0.0.1:27017");

    for (const char* key : {"MongoClient.MinPoolSize", "MongoClient.MaxPoolSize", "MongoClient.SelectionTimeoutMs"}) {
        SCOPED_TRACE(key);
        arcticdb::ScopedConfig negative(key, -1);
        EXPECT_THROW(
                (void)arcticdb::storage::mongo::MongoStorage(
                        arcticdb::storage::LibraryPath("lib", '/'), arcticdb::storage::OpenMode::DELETE, cfg
                ),
                UserInputException
        );
    }
}

} // namespace
