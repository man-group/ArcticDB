/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#ifdef __linux__

#include <arcticdb/storage/file_backed/real_posix.hpp>

#include <cstdio>
#include <dirent.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

namespace arcticdb::storage::file_backed {

int RealPosix::open(const char* pathname, int flags, mode_t mode) const { return ::open(pathname, flags, mode); }

int RealPosix::openat(int dirfd, const char* pathname, int flags, mode_t mode) const {
    return ::openat(dirfd, pathname, flags, mode);
}

int RealPosix::close(int fd) const { return ::close(fd); }
ssize_t RealPosix::write(int fd, const void* buf, size_t count) const { return ::write(fd, buf, count); }
ssize_t RealPosix::read(int fd, void* buf, size_t count) const { return ::read(fd, buf, count); }
int RealPosix::fsync(int fd) const { return ::fsync(fd); }
int RealPosix::rename(const char* oldpath, const char* newpath) const { return ::rename(oldpath, newpath); }
int RealPosix::renameat(int olddirfd, const char* oldpath, int newdirfd, const char* newpath) const {
    return ::renameat(olddirfd, oldpath, newdirfd, newpath);
}
int RealPosix::link(const char* oldpath, const char* newpath) const { return ::link(oldpath, newpath); }
int RealPosix::mkdir(const char* pathname, mode_t mode) const { return ::mkdir(pathname, mode); }
int RealPosix::mkdirat(int fd, const char* pathname, mode_t mode) const { return ::mkdirat(fd, pathname, mode); }
int RealPosix::rmdir(const char* pathname) const { return ::rmdir(pathname); }
int RealPosix::stat(const char* pathname, struct stat* statbuf) const { return ::stat(pathname, statbuf); }
int RealPosix::fstat(int fd, struct stat* statbuf) const { return ::fstat(fd, statbuf); }
int RealPosix::fstatat(int dirfd, const char* pathname, struct stat* statbuf, int flags) const {
    return ::fstatat(dirfd, pathname, statbuf, flags);
}
DIR* RealPosix::opendir(const char* name) const { return ::opendir(name); }
struct dirent* RealPosix::readdir(DIR* dirp) const { return ::readdir(dirp); }
int RealPosix::closedir(DIR* dirp) const { return ::closedir(dirp); }
int RealPosix::unlink(const char* pathname) const { return ::unlink(pathname); }
int RealPosix::unlinkat(int dirfd, const char* pathname, int flags) const { return ::unlinkat(dirfd, pathname, flags); }

} // namespace arcticdb::storage::file_backed

#endif
