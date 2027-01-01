/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <arcticdb/storage/file_backed/posix_interface.hpp>

namespace arcticdb::storage::file_backed {

class RealPosix : public PosixInterface {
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
};

} // namespace arcticdb::storage::file_backed
