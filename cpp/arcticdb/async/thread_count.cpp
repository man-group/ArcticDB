/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#include <arcticdb/async/task_scheduler.hpp>

namespace arcticdb::async {

size_t get_cpu_thread_count() { return TaskScheduler::instance()->cpu_thread_count(); }

size_t get_io_thread_count() { return TaskScheduler::instance()->io_thread_count(); }

} // namespace arcticdb::async
