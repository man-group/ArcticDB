/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#include <dirent.h>
#include <sys/stat.h>
#include <sys/types.h>

namespace arcticdb::storage::file_backed {

/**
 * Abstract away the low level OS I/O functions for testing purposes. Implementations can
 * inject faults and the implementation should copy in prescribed ways.
 */
class PosixInterface {
  public:
    virtual ~PosixInterface();
    [[nodiscard]] virtual int open(const char* pathname, int flags, mode_t mode) const = 0;
    [[nodiscard]] virtual int openat(int dirfd, const char* pathname, int flags, mode_t mode) const = 0;
    [[nodiscard]] virtual int close(int fd) const = 0;
    // Wow so I can feed 64 bits of buffer size but the function can only signal 63 bits of bytes written? Cool.
    [[nodiscard]] virtual ssize_t write(int fd, const void* buf, size_t count) const = 0;
    [[nodiscard]] virtual ssize_t read(int fd, void* buf, size_t count) const = 0;
    [[nodiscard]] virtual int fsync(int fd) const = 0;
    [[nodiscard]] virtual int rename(const char* oldpath, const char* newpath) const = 0;
    [[nodiscard]] virtual int renameat(int olddirfd, const char* oldpath, int newdirfd, const char* newpath) const = 0;
    [[nodiscard]] virtual int link(const char* oldpath, const char* newpath) const = 0;
    [[nodiscard]] virtual int mkdir(const char* pathname, mode_t mode) const = 0;
    [[nodiscard]] virtual int mkdirat(int fd, const char* pathname, mode_t mode) const = 0;
    [[nodiscard]] virtual int rmdir(const char* pathname) const = 0;
    [[nodiscard]] virtual int stat(const char* pathname, struct stat* statbuf) const = 0;
    [[nodiscard]] virtual int fstat(int fd, struct stat* statbuf) const = 0;
    [[nodiscard]] virtual int fstatat(int dirfd, const char* pathname, struct stat* statbuf, int flags) const = 0;
    [[nodiscard]] virtual DIR* opendir(const char* name) const = 0;
    [[nodiscard]] virtual struct dirent* readdir(DIR* dirp) const = 0;
    [[nodiscard]] virtual int closedir(DIR* dirp) const = 0;
    [[nodiscard]] virtual int unlink(const char* pathname) const = 0;
    [[nodiscard]] virtual int unlinkat(int dirfd, const char* pathname, int flags) const = 0;
};

} // namespace arcticdb::storage::file_backed
