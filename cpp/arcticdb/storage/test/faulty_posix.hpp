/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/storage/file_backed/posix_interface.hpp>

#include <atomic>
#include <cstdint>
#include <mutex>
#include <optional>
#include <queue>
#include <unordered_map>
#include <unordered_set>

namespace arcticdb::storage::file_backed {

enum class SyscallId : std::uint8_t {
    OPEN,
    OPENAT,
    CLOSE,
    WRITE,
    READ,
    SYNC,
    RENAME,
    LINK,
    MKDIR,
    RMDIR,
    STAT,
    UNLINK,
    OPENDIR,
    READDIR
};

using PosixError = int;

/**
 * Interface interacts with the file system, but has additional public APIs to inject faults.
 * Relying on a real filesystem means don't have to mock complex side effects such as files
 * lingering due to lack of cleanup on stack unwinds. There may be downsides too.
 */
class FaultyPosix : public PosixInterface {
  public:
    int open(const char* pathname, int flags, mode_t mode) const override;
    int openat(int dirfd, const char* pathname, int flags, mode_t mode) const override;
    int close(int fd) const override;
    ssize_t write(int fd, const void* buf, size_t count) const override;
    ssize_t read(int fd, void* buf, size_t count) const override;
    int fsync(int fd) const override;
    int rename(const char* oldpath, const char* newpath) const override;
    int renameat(int olddirfd, const char* oldpath, int newdirfd, const char* newpath) const override;
    int link(const char* oldpath, const char* newpath) const override;
    int mkdir(const char* pathname, mode_t mode) const override;
    int mkdirat(int fd, const char* pathname, mode_t mode) const override;
    int rmdir(const char* pathname) const override;
    int stat(const char* pathname, struct stat* statbuf) const override;
    int fstat(int fd, struct stat* statbuf) const override;
    int fstatat(int dirfd, const char* pathname, struct stat* statbuf, int flags) const override;
    DIR* opendir(const char* name) const override;
    struct dirent* readdir(DIR* dirp) const override;
    int closedir(DIR* dirp) const override;
    int unlink(const char* pathname) const override;
    int unlinkat(int dirfd, const char* pathname, int flags) const override;

  private:
    template<typename ResultType>
    ResultType propagate_fault_if_exists(SyscallId syscall_id, ResultType true_syscall_result) const;

    // Fault injection API
  public:
    void inject_fault(SyscallId, std::optional<PosixError>);
    void make_all_readdir_dt_unknown();
    void set_all_open_fds_to_stale() const;
    bool unconsumed_faults() const noexcept;
    size_t num_open_file_descriptors() const noexcept;
    size_t num_open_directories() const noexcept;
    bool file_descriptor_mishandled() const noexcept;
    bool directory_ptr_mishandled() const noexcept;

  private:
    // Need to protect class members since APIs will potentially be called from folly futures.
    mutable std::mutex data_mutex_;
    mutable std::unordered_map<SyscallId, std::queue<std::optional<PosixError>>> faults_;
    mutable std::unordered_set<int> open_file_descriptors_;
    mutable std::unordered_set<int> stale_file_descriptors_;
    mutable std::unordered_set<DIR*> open_directories_;
    mutable std::atomic<bool> should_set_all_dirents_to_unknown_ = false;

    mutable std::atomic<bool> file_descriptor_mishandled_ = false;
    mutable std::atomic<bool> directory_ptr_mishandled_ = false;
};

} // namespace arcticdb::storage::file_backed
