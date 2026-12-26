/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/util/clock.hpp>

#include <boost/algorithm/string/replace.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>

#include <filesystem>

namespace arcticdb {

class TempDir {
  public:
    TempDir(const ::testing::TestInfo& info) {
        std::string subdir = fmt::format(
                "arcticdb_{}_{}_{}", info.test_suite_name(), info.name(), util::SysClock::nanos_since_epoch()
        );
        // Instantiated test suites contain slashes.
        boost::algorithm::replace_all(subdir, "/", "_");
        temp_path_ = std::filesystem::temp_directory_path() / subdir;
        std::filesystem::remove_all(temp_path_);
        std::filesystem::create_directories(temp_path_);
    }

    ~TempDir() {
        std::error_code error;
        std::filesystem::remove_all(temp_path_, error);
        if (error) {
            std::cerr << error.message() << '\n';
        }
    }

    const std::filesystem::path& get() const noexcept { return temp_path_; }

  private:
    std::filesystem::path temp_path_;
};

} // namespace arcticdb
