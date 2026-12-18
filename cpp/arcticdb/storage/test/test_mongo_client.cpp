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
#include <arcticdb/util/error_code.hpp>

#include <boost/algorithm/string/predicate.hpp>
#include <bsoncxx/types.hpp>
#include <mongocxx/exception/logic_error.hpp>
#include <mongocxx/pool.hpp>
#include <mongocxx/uri.hpp>

#include <cstdint>
#include <limits>
#include <locale>
#include <optional>
#include <string>
#include <string_view>

namespace {

using arcticdb::UserInputException;
using arcticdb::storage::mongo::detail::get_connection_string;

std::optional<int32_t> get_int32_option(const mongocxx::uri& parsed, std::string_view expected_key) {
    const auto options = parsed.options();
    for (const auto& elem : options) {
        const auto key = elem.key();
        if (boost::iequals(std::string_view(key.data(), key.size()), expected_key, std::locale::classic())) {
            return elem.get_int32().value;
        }
    }
    return std::nullopt;
}

std::string_view to_std_sv(bsoncxx::stdx::string_view sv) { return {sv.data(), sv.size()}; }

struct UriShapeCase {
    std::string_view input;
    std::string_view expected_sep;
    std::string_view expected_db;
};

constexpr std::string_view kDefaultOptions = "minPoolSize=100&maxPoolSize=1000&serverSelectionTimeoutMS=500";

void expect_default_options(const mongocxx::uri& parsed, int32_t min_pool, int32_t max_pool, int32_t timeout_ms) {
    EXPECT_EQ(get_int32_option(parsed, "minPoolSize"), min_pool);
    EXPECT_EQ(parsed.max_pool_size(), max_pool);
    EXPECT_EQ(parsed.server_selection_timeout_ms(), timeout_ms);
}

void verify_uri_shape(const UriShapeCase& tc) {
    SCOPED_TRACE(tc.input);
    const auto conn = get_connection_string(tc.input, 100, 1000, 500);

    std::string expected;
    expected.reserve(tc.input.size() + tc.expected_sep.size() + kDefaultOptions.size());
    expected.append(tc.input);
    expected.append(tc.expected_sep);
    expected.append(kDefaultOptions);
    EXPECT_EQ(conn, expected);

    const mongocxx::uri parsed(conn);
    EXPECT_EQ(parsed.database(), tc.expected_db);
    expect_default_options(parsed, 100, 1000, 500);
}

TEST(MongoClientUriTest, AppendsDefaultOptionsAcrossUriShapes) {
    constexpr UriShapeCase kCases[] = {
            {"mongodb://127.0.0.1:27017", "/?", ""},
            {"mongodb://127.0.0.1", "/?", ""},
            {"mongodb://127.0.0.1:27017/", "?", ""},
            {"mongodb://127.0.0.1:27017/mydb", "?", "mydb"},
            {"mongodb://127.0.0.1:27017/?tls=true", "&", ""},
            {"mongodb://127.0.0.1:27017/mydb?tls=true", "&", "mydb"},
            {"mongodb://127.0.0.1:27017/?", "", ""},
            {"mongodb://127.0.0.1:27017/?tls=true&", "", ""},
            {"mongodb://127.0.0.1:27017/?appName=foo?", "&", ""},
            {"mongodb+srv://cluster0.example.com", "/?", ""},
            {"mongodb+srv://cluster0.example.com/mydb", "?", "mydb"},
            {"mongodb://h1:27017,h2:27018", "/?", ""},
            {"mongodb://[::1]:27017", "/?", ""},
            {"mongodb://user:p%2Fss%3F@127.0.0.1:27017", "/?", ""},
            {"mongodb://%2Ftmp%2Fmongodb-27017.sock", "/?", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017", "/?", ""},
            {"mongodb://user:p?ss@127.0.0.1", "/?", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017/mydb", "?", "mydb"},
            {"mongodb://user:p?ss@127.0.0.1:27017/?", "", ""},
            {"mongodb://user:p\\/ss@127.0.0.1:27017", "/?", ""},
            {"mongodb+srv://user:p?ss@cluster0.example.com", "/?", ""},
            {"mongodb://127.0.0.1:27017/my@db", "?", "my@db"},
            {"mongodb://127.0.0.1:27017/?appName=a@b", "&", ""},
            {"mongodb://127.0.0.1:27017/mydb?appName=a@b", "&", "mydb"},
    };

    for (const auto& tc : kCases) {
        verify_uri_shape(tc);
    }
}

TEST(MongoClientUriTest, AppendsDefaultOptionsForSlashlessQueriesWhenSupported) {
    [[maybe_unused]] const auto instance = arcticdb::storage::mongo::MongoInstance::instance();
    try {
        (void)mongocxx::uri("mongodb://127.0.0.1:27017?tls=true");
    } catch (const mongocxx::logic_error&) {
        GTEST_SKIP() << "Installed libmongoc requires '/' before '?'";
    }

    constexpr UriShapeCase kCases[] = {
            {"mongodb://127.0.0.1:27017?tls=true", "&", ""},
            {"mongodb://127.0.0.1:27017?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017?", "", ""},
            {"mongodb://user:p?ss@127.0.0.1:27017?tls=true", "&", ""},
    };

    for (const auto& tc : kCases) {
        verify_uri_shape(tc);
    }
}

TEST(MongoClientUriTest, PreservesBackslashEscapedDelimitersAndTrailingBackslashes) {
    struct AppNameCase {
        std::string_view input;
        std::string_view expected_appname;
    };

    constexpr AppNameCase kAppNameCases[] = {
            {"mongodb://127.0.0.1:27017/?appName=foo\\&", "foo\\&"},
            {"mongodb://127.0.0.1:27017/?appName=foo\\\\&", "foo\\\\"},
            {"mongodb://127.0.0.1:27017/?appName=foo\\", "foo\\"},
            {"mongodb://127.0.0.1:27017/?appName=foo\\\\", "foo\\\\"},
            {"mongodb://127.0.0.1:27017/?appName=foo\\\\\\", "foo\\\\\\"},
    };

    for (const auto& tc : kAppNameCases) {
        SCOPED_TRACE(tc.input);
        const mongocxx::uri parsed(get_connection_string(tc.input, 100, 1000, 500));
        ASSERT_TRUE(parsed.appname());
        EXPECT_EQ(to_std_sv(*parsed.appname()), tc.expected_appname);
        expect_default_options(parsed, 100, 1000, 500);
    }

    const mongocxx::uri ca_file(
            get_connection_string("mongodb://127.0.0.1:27017/?tlsCAFile=C:\\certs\\", 100, 1000, 500)
    );
    ASSERT_TRUE(ca_file.tls_ca_file());
    EXPECT_EQ(to_std_sv(*ca_file.tls_ca_file()), "C:\\certs\\");
    expect_default_options(ca_file, 100, 1000, 500);

    const mongocxx::uri key_pwd(
            get_connection_string("mongodb://127.0.0.1:27017/?tlsCertificateKeyFilePassword=secret\\", 100, 1000, 500)
    );
    ASSERT_TRUE(key_pwd.tls_certificate_key_file_password());
    EXPECT_EQ(to_std_sv(*key_pwd.tls_certificate_key_file_password()), "secret\\");
    expect_default_options(key_pwd, 100, 1000, 500);

    const mongocxx::uri replica_set(get_connection_string("mongodb://127.0.0.1:27017/?replicaSet=rs\\", 100, 1000, 500)
    );
    EXPECT_EQ(replica_set.replica_set(), "rs\\");
    expect_default_options(replica_set, 100, 1000, 500);

    const mongocxx::uri host_odd_bs(get_connection_string("mongodb://myhost\\", 100, 1000, 500));
    ASSERT_EQ(host_odd_bs.hosts().size(), 1U);
    EXPECT_EQ(host_odd_bs.hosts()[0].name, "myhost\\");
    expect_default_options(host_odd_bs, 100, 1000, 500);

    const mongocxx::uri host_even_bs(get_connection_string("mongodb://myhost\\\\", 100, 1000, 500));
    ASSERT_EQ(host_even_bs.hosts().size(), 1U);
    EXPECT_EQ(host_even_bs.hosts()[0].name, "myhost\\\\");
    expect_default_options(host_even_bs, 100, 1000, 500);

    const mongocxx::uri srv_odd_bs(get_connection_string("mongodb+srv://cluster0.example.com\\", 100, 1000, 500));
    EXPECT_TRUE(srv_odd_bs.tls());
    expect_default_options(srv_odd_bs, 100, 1000, 500);

    const std::string all_present_trailing_bs =
            "mongodb://127.0.0.1:27017/?minPoolSize=5&maxPoolSize=20&serverSelectionTimeoutMS=750&appName=foo\\";
    EXPECT_EQ(get_connection_string(all_present_trailing_bs, 100, 1000, 500), all_present_trailing_bs);

    const mongocxx::uri partial_trailing_bs(
            get_connection_string("mongodb://127.0.0.1:27017/?minPoolSize=5&appName=foo\\", 100, 1000, 500)
    );
    ASSERT_TRUE(partial_trailing_bs.appname());
    EXPECT_EQ(to_std_sv(*partial_trailing_bs.appname()), "foo\\");
    expect_default_options(partial_trailing_bs, 5, 1000, 500);
}

TEST(MongoClientUriTest, PreservesParsedComponentsAndPoolConstruction) {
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

TEST(MongoClientUriTest, PreservesUserSuppliedOptionsCaseInsensitively) {
    // Regression: libmongoc lowercases keys in uri.options(), so camelCase lookups missed and duplicated options.
    // Also matches test_arctic.py (`/?maxPoolSize=10`) with default minPoolSize=100.
    const auto conn_max = get_connection_string("mongodb://127.0.0.1:27017/?maxPoolSize=10", 100, 1000, 120000);
    EXPECT_EQ(conn_max, "mongodb://127.0.0.1:27017/?maxPoolSize=10&minPoolSize=100&serverSelectionTimeoutMS=120000");
    const mongocxx::uri parsed_max(conn_max);
    EXPECT_EQ(parsed_max.max_pool_size(), 10);
    EXPECT_EQ(get_int32_option(parsed_max, "minPoolSize"), 100);
    EXPECT_EQ(parsed_max.server_selection_timeout_ms(), 120000);
    EXPECT_NO_THROW((void)mongocxx::pool(parsed_max));

    const auto conn_min = get_connection_string("mongodb://127.0.0.1:27017/?minPoolSize=25", 100, 1000, 120000);
    EXPECT_EQ(conn_min, "mongodb://127.0.0.1:27017/?minPoolSize=25&maxPoolSize=1000&serverSelectionTimeoutMS=120000");
    const mongocxx::uri parsed_min(conn_min);
    EXPECT_EQ(get_int32_option(parsed_min, "minPoolSize"), 25);
    EXPECT_EQ(parsed_min.max_pool_size(), 1000);
    EXPECT_EQ(parsed_min.server_selection_timeout_ms(), 120000);

    const auto conn_sel =
            get_connection_string("mongodb://127.0.0.1:27017/?serverSelectionTimeoutMS=250", 100, 1000, 120000);
    EXPECT_EQ(conn_sel, "mongodb://127.0.0.1:27017/?serverSelectionTimeoutMS=250&minPoolSize=100&maxPoolSize=1000");
    const mongocxx::uri parsed_sel(conn_sel);
    EXPECT_EQ(parsed_sel.server_selection_timeout_ms(), 250);
    EXPECT_EQ(get_int32_option(parsed_sel, "minPoolSize"), 100);
    EXPECT_EQ(parsed_sel.max_pool_size(), 1000);

    const auto conn_zero = get_connection_string(
            "mongodb://127.0.0.1:27017/?maxPoolSize=0&serverSelectionTimeoutMS=0", 100, 1000, 500
    );
    EXPECT_EQ(conn_zero, "mongodb://127.0.0.1:27017/?maxPoolSize=0&serverSelectionTimeoutMS=0&minPoolSize=100");
    const mongocxx::uri parsed_zero(conn_zero);
    EXPECT_EQ(parsed_zero.max_pool_size(), 0);
    EXPECT_EQ(parsed_zero.server_selection_timeout_ms(), 0);
    EXPECT_EQ(get_int32_option(parsed_zero, "minPoolSize"), 100);

    const auto conn_min_zero = get_connection_string("mongodb://127.0.0.1:27017/?minPoolSize=0", 100, 1000, 500);
    EXPECT_EQ(conn_min_zero, "mongodb://127.0.0.1:27017/?minPoolSize=0&maxPoolSize=1000&serverSelectionTimeoutMS=500");
    const mongocxx::uri parsed_min_zero(conn_min_zero);
    EXPECT_EQ(get_int32_option(parsed_min_zero, "minPoolSize"), 0);
    EXPECT_EQ(parsed_min_zero.max_pool_size(), 1000);
    EXPECT_EQ(parsed_min_zero.server_selection_timeout_ms(), 500);

    const std::string all_lower =
            "mongodb://127.0.0.1:27017/?minpoolsize=5&maxpoolsize=20&serverselectiontimeoutms=750";
    EXPECT_EQ(get_connection_string(all_lower, 100, 1000, 120000), all_lower);

    const std::string all_upper =
            "mongodb://127.0.0.1:27017/?MINPOOLSIZE=5&MAXPOOLSIZE=20&SERVERSELECTIONTIMEOUTMS=750";
    EXPECT_EQ(get_connection_string(all_upper, 100, 1000, 120000), all_upper);
}

TEST(MongoClientUriTest, InvalidUriAndOptionBoundsThrow) {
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
}

} // namespace
