/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <any>
#include <memory>
#include <mutex>

namespace arcticdb {

struct DecodePathDataImpl {
    std::once_flag unique_string_map_flag_;
    std::any unique_string_map_;
    bool optimize_for_memory_ = false;
};

struct DecodePathData {
  public:
    template<typename MapType>
    [[nodiscard]] const std::shared_ptr<MapType>& unique_string_map() const {
        std::call_once(data_->unique_string_map_flag_, [this] {
            data_->unique_string_map_ = std::make_shared<MapType>();
        });
        return std::any_cast<const std::shared_ptr<MapType>&>(data_->unique_string_map_);
    }

    [[nodiscard]] bool optimize_for_memory() const { return data_->optimize_for_memory_; }

    void set_optimize_for_memory() { data_->optimize_for_memory_ = true; }

  private:
    std::shared_ptr<DecodePathDataImpl> data_ = std::make_shared<DecodePathDataImpl>();
};
} // namespace arcticdb
