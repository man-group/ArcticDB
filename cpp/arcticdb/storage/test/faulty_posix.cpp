/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#ifdef __linux__

#include <arcticdb/storage/test/faulty_posix.hpp>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <queue>
#include <ranges>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

namespace arcticdb::storage::file_backed {

template<typename ResultType>
ResultType FaultyPosix::propagate_fault_if_exists(SyscallId syscall_id, ResultType true_syscall_result) const {
    std::unique_lock lock(data_mutex_);
    if (auto itr = faults_.find(syscall_id); itr != faults_.end() && !itr->second.empty()) {
        std::queue<std::optional<PosixError>>& fault_sequence = itr->second;
        const std::optional<PosixError> maybe_error = fault_sequence.front();
        fault_sequence.pop();
        if (!maybe_error)
            return true_syscall_result;
        errno = *maybe_error;
        if (errno == ESTALE) {
            // Make it especially difficult for the implementation because all file descriptors need to be
            // reopened. A retry on the failed syscall like a read() or write() wouldn't accomplish anything
            // under real circumstances.
            set_all_open_fds_to_stale();
        }
        return -1;
    }
    return true_syscall_result;
}

int FaultyPosix::open(const char* pathname, int flags, mode_t mode) const {
    int fault_res = propagate_fault_if_exists(SyscallId::OPEN, 0);
    if (fault_res != 0)
        return fault_res;

    int res = ::open(pathname, flags, mode);
    if (res >= 0)
        open_file_descriptors_.insert(res);

    return res;
}

int FaultyPosix::openat(int dirfd, const char* pathname, int flags, mode_t mode) const {
    int fault_res = propagate_fault_if_exists(SyscallId::OPENAT, 0);
    if (fault_res != 0)
        return fault_res;
    int res = ::openat(dirfd, pathname, flags, mode);
    if (res >= 0)
        open_file_descriptors_.insert(res);

    return res;
}

int FaultyPosix::close(int fd) const {
    int res = ::close(fd);
    auto open_fd_itr = open_file_descriptors_.find(fd);
    auto stale_fd_itr = stale_file_descriptors_.find(fd);
    if (open_fd_itr != open_file_descriptors_.end())
        open_file_descriptors_.erase(fd);
    else if (stale_fd_itr != stale_file_descriptors_.end())
        stale_file_descriptors_.erase(fd);
    else
        file_descriptor_mishandled_ = true;
    return propagate_fault_if_exists(SyscallId::CLOSE, res);
}

ssize_t FaultyPosix::write(int fd, const void* buf, size_t count) const {
    // Force buffered I/O by pretending the user supplied a maximum of 100 bytes of data.
    count = std::min(count, size_t{100});
    ssize_t res = ::write(fd, buf, count);
    return propagate_fault_if_exists(SyscallId::WRITE, res);
}

ssize_t FaultyPosix::read(int fd, void* buf, size_t count) const {
    // Force buffered I/O by pretending the user requested a maximum of 100 bytes of data.
    count = std::min(count, size_t{100});
    ssize_t res = ::read(fd, buf, count);
    return propagate_fault_if_exists(SyscallId::READ, res);
}

int FaultyPosix::fsync(int fd) const {
    int res = ::fsync(fd);
    return propagate_fault_if_exists(SyscallId::SYNC, res);
}

int FaultyPosix::rename(const char* oldpath, const char* newpath) const {
    int res = ::rename(oldpath, newpath);
    return propagate_fault_if_exists(SyscallId::RENAME, res);
}

int FaultyPosix::renameat(int olddirfd, const char* oldpath, int newdirfd, const char* newpath) const {
    int res = ::renameat(olddirfd, oldpath, newdirfd, newpath);
    return propagate_fault_if_exists(SyscallId::RENAME, res);
}

int FaultyPosix::link(const char* oldpath, const char* newpath) const {
    int res = ::link(oldpath, newpath);
    return propagate_fault_if_exists(SyscallId::LINK, res);
}

int FaultyPosix::mkdir(const char* pathname, mode_t mode) const {
    int res = ::mkdir(pathname, mode);
    return propagate_fault_if_exists(SyscallId::MKDIR, res);
}

int FaultyPosix::mkdirat(int fd, const char* pathname, mode_t mode) const {
    int res = ::mkdirat(fd, pathname, mode);
    return propagate_fault_if_exists(SyscallId::MKDIR, res);
}

int FaultyPosix::rmdir(const char* pathname) const {
    int res = ::rmdir(pathname);
    return propagate_fault_if_exists(SyscallId::RMDIR, res);
}

int FaultyPosix::stat(const char* pathname, struct stat* statbuf) const {
    int res = ::stat(pathname, statbuf);
    return propagate_fault_if_exists(SyscallId::STAT, res);
}

int FaultyPosix::fstat(int fd, struct stat* statbuf) const {
    int res = ::fstat(fd, statbuf);
    return propagate_fault_if_exists(SyscallId::STAT, res);
}

int FaultyPosix::fstatat(int dirfd, const char* pathname, struct stat* statbuf, int flags) const {
    int res = ::fstatat(dirfd, pathname, statbuf, flags);
    return propagate_fault_if_exists(SyscallId::STAT, res);
}

int FaultyPosix::unlink(const char* pathname) const {
    int res = ::unlink(pathname);
    return propagate_fault_if_exists(SyscallId::UNLINK, res);
}

int FaultyPosix::unlinkat(int dirfd, const char* pathname, int flags) const {
    int res = ::unlinkat(dirfd, pathname, flags);
    return propagate_fault_if_exists(SyscallId::UNLINK, res);
}

DIR* FaultyPosix::opendir(const char* name) const {
    int possible_errno = propagate_fault_if_exists(SyscallId::OPENDIR, 0);
    if (possible_errno != 0)
        return nullptr;

    DIR* result = ::opendir(name);
    if (!result)
        return result;

    std::unique_lock lock(data_mutex_);
    open_directories_.emplace(result);
    return result;
}

struct dirent* FaultyPosix::readdir(DIR* dirp) const {
    int possible_errno = propagate_fault_if_exists(SyscallId::READDIR, 0);
    if (possible_errno != 0)
        return nullptr;

    dirent* result = ::readdir(dirp);
    if (!result)
        return result;

    if (should_set_all_dirents_to_unknown_)
        result->d_type = DT_UNKNOWN;
    return result;
}

int FaultyPosix::closedir(DIR* dirp) const {
    {
        std::unique_lock lock(data_mutex_);
        auto itr = open_directories_.find(dirp);
        if (itr == open_directories_.end()) {
            directory_ptr_mishandled_ = true;
        } else {
            open_directories_.erase(itr);
        }
    }
    return ::closedir(dirp);
}

void FaultyPosix::inject_fault(SyscallId syscall, std::optional<PosixError> maybe_error) {
    std::unique_lock lock(data_mutex_);
    faults_[syscall].push(maybe_error);
}

void FaultyPosix::make_all_readdir_dt_unknown() { should_set_all_dirents_to_unknown_ = true; }

void FaultyPosix::set_all_open_fds_to_stale() const {
    stale_file_descriptors_.insert(open_file_descriptors_.begin(), open_file_descriptors_.end());
    open_file_descriptors_.clear();
}

bool FaultyPosix::unconsumed_faults() const noexcept {
    return !std::ranges::all_of(faults_ | std::ranges::views::values, &std::queue<std::optional<PosixError>>::empty);
}

size_t FaultyPosix::num_open_file_descriptors() const noexcept {
    return open_file_descriptors_.size() + stale_file_descriptors_.size();
}

size_t FaultyPosix::num_open_directories() const noexcept { return open_directories_.size(); }

bool FaultyPosix::file_descriptor_mishandled() const noexcept { return file_descriptor_mishandled_; }

bool FaultyPosix::directory_ptr_mishandled() const noexcept { return directory_ptr_mishandled_; }

} // namespace arcticdb::storage::file_backed

#endif
