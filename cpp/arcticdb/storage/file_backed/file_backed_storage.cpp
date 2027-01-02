/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

// TODO: Windows will be an entirely separate implementation. Some of the Storage class implementations will be
//       platform independent, so perhaps it is prudent to introduce some separate TUs per platform.
// TODO: Because of Windows, all my usages of c_str() are bad. They return wchar_t*.

#ifdef __linux__

#include <arcticdb/entity/key.hpp>
#include <arcticdb/entity/variant_key.hpp>
#include <arcticdb/log/log.hpp>
#include <arcticdb/storage/file_backed/file_backed_storage.hpp>
#include <arcticdb/storage/file_backed/posix_interface.hpp>
#include <arcticdb/storage/file_backed/real_posix.hpp>
#include <arcticdb/storage/fs_layout.hpp>
#include <arcticdb/storage/storage.hpp>
#include <arcticdb/storage/storage_exceptions.hpp>
#include <arcticdb/storage/storage_utils.hpp>
#include <arcticdb/util/constructors.hpp>
#include <arcticdb/util/error_code.hpp>

#include <ankerl/unordered_dense.h>
#include <boost/iterator/iterator_facade.hpp>
#include <fmt/format.h>
#include <folly/hash/Hash.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <random>
#include <ranges>
#include <string_view>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>

namespace fs = std::filesystem;

template<>
struct ankerl::unordered_dense::hash<arcticdb::storage::fs_layout::ShardId> {
    using is_avalanching = void;

    [[nodiscard]] uint64_t operator()(const arcticdb::storage::fs_layout::ShardId& shard) const noexcept {
        const std::uint64_t key_hash = ankerl::unordered_dense::hash<arcticdb::entity::KeyType>{}(shard.key_type);
        const ankerl::unordered_dense::hash<std::uint16_t> small_int_hasher;
        const std::uint64_t stream_hash = small_int_hasher(shard.hashes.stream_id);
        const std::uint64_t content_hash = small_int_hasher(
                shard.hashes.content.has_value() ? *shard.hashes.content : arcticdb::storage::fs_layout::NUM_SHARDS
        );
        return folly::hash::hash_combine(key_hash, stream_hash, content_hash);
    }
};

namespace {

static const mode_t NEW_FILE_MODE = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;                     // 0644
static const mode_t DIR_MODE_MASK = S_ISUID | S_ISGID | S_ISVTX | S_IRWXU | S_IRWXG | S_IRWXO; // 07777
static constexpr std::string_view TMP_FILE_PREFIX(".tmp");
static constexpr std::string_view SILLY_RENAME_FILE_PREFIX(".nfs");

using namespace arcticdb;
using namespace arcticdb::entity;
using storage::file_backed::PosixInterface;

// This exception should never escape the TU. It will get translated.
struct FileNotFoundException : public std::runtime_error {
    FileNotFoundException(const std::string& msg) : std::runtime_error(msg) {}
};

[[noreturn]] void raise_io_error(int error_code, std::string_view message) {
    switch (error_code) {
    case EACCES:
    case EPERM:
    case EROFS:
        storage::raise<ErrorCode::E_PERMISSION>("{}: {}", message, std::strerror(error_code));
        break;
    case ENOSPC:
    case EDQUOT:
        storage::raise<ErrorCode::E_QUOTA_EXCEEDED>(message);
        break;
    case ENOENT:
        throw FileNotFoundException(std::string{message});
        break;
    case ESTALE:
        storage::raise<ErrorCode::E_STALE_FILE_DESCRIPTOR>(message);
        break;
    case ENOTDIR:
    default:
        storage::raise<ErrorCode::E_UNEXPECTED_FILE_STORAGE_ERROR>("{}: {}", message, std::strerror(error_code));
        break;
    }
}

// File name, which is unlikely to collide across consecutive function calls. The pid is useful because a
// forked process would inherit this particular generator's seed and produce an identical sequence of values.
std::string generate_tmp_file_name() {
    static thread_local std::mt19937_64 gen = [] {
        // random_device yields 32 bits per call, so draw twice to seed with 64 bits.
        std::random_device rd;
        std::seed_seq seed{rd(), rd()};
        return std::mt19937_64{seed};
    }();
    return fmt::format("{}_{}_{}", TMP_FILE_PREFIX, getpid(), gen());
}

bool is_tmp_file_name(std::string_view file_name) noexcept { return file_name.starts_with(TMP_FILE_PREFIX); }
bool is_silly_rename(std::string_view file_name) noexcept { return file_name.starts_with(SILLY_RENAME_FILE_PREFIX); }

bool is_dot_dir(std::string_view file_name) noexcept { return file_name == "." || file_name == ".."; }

bool is_skipped_name(std::string_view file_name) noexcept {
    return is_tmp_file_name(file_name) || is_silly_rename(file_name);
}

enum class FileType : std::uint8_t { DIRECTORY, NOT_DIRECTORY, MISSING };

FileType get_file_type(const PosixInterface& posix, int dirfd, const dirent* dir_entry, const fs::path& dir_path) {
    if (dir_entry->d_type == DT_DIR) {
        return FileType::DIRECTORY;
    }

    if (dir_entry->d_type == DT_UNKNOWN) {
        struct stat st;
        if (posix.fstatat(dirfd, dir_entry->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno != ENOENT)
                raise_io_error(errno, fmt::format("Could not stat file {}", dir_path / dir_entry->d_name));
            else
                return FileType::MISSING;
        }

        if (S_ISDIR(st.st_mode))
            return FileType::DIRECTORY;
    }

    return FileType::NOT_DIRECTORY;
}

// Try to open the directory and report success. Don't want to inject faults here.
bool refresh_directory(const fs::path& dir) {
    int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC, 0);
    if (fd >= 0) {
        (void)::close(fd);
        return true;
    }
    return false;
}

/**
 * Open all directories from `dir` up to `subpath`, inclusive. This forces NFS to purge caches and
 * eliminates spurious ENOENT responses for files, which actually exist.
 * The first successful directory re-open is a sufficient stopping condition.
 */
void refresh_ancestors(const fs::path& dir, const fs::path& subpath) {
    fs::path to_check = subpath;
    ARCTICDB_DEBUG_CHECK(
            ErrorCode::E_ASSERTION_FAILURE,
            to_check.has_parent_path() && dir.is_absolute() && subpath.is_absolute(),
            "Expected dir {} and subpath {} to be absolute paths, and dir should be a parent of subpath",
            dir.c_str(),
            subpath.c_str()
    );
    while (to_check != dir) {
        to_check = to_check.parent_path();
        if (refresh_directory(to_check))
            break;
    }
}

class Refresher {
  public:
    Refresher(const fs::path& storage_dir) : storage_dir_(storage_dir) {}
    void operator()(const fs::path& subpath) const { return refresh_ancestors(storage_dir_, subpath); }

  private:
    const fs::path& storage_dir_;
};

bool exists(const PosixInterface& posix, const fs::path& dir, const fs::path& subpath, bool allow_refresh = true) {
    struct stat key_st;
    fs::path to_check = dir / subpath;
    if (posix.stat(to_check.c_str(), &key_st) == 0)
        return true;

    if (errno != ENOENT)
        raise_io_error(errno, fmt::format("do_key_exists() failed to stat {}", to_check.c_str()));

    if (allow_refresh) {
        refresh_ancestors(dir, to_check);
        return exists(posix, dir, subpath, false);
    }

    return false;
}

int open_fd(
        const PosixInterface& posix, const fs::path& pathname, int flags, mode_t mode,
        const std::optional<Refresher>& refresher = std::nullopt
) {
    ARCTICDB_DEBUG_CHECK(
            ErrorCode::E_ASSERTION_FAILURE,
            (flags & O_CLOEXEC) != 0,
            "For fork safety, mode O_CLOEXEC should always be set"
    );
    int fd = posix.open(pathname.c_str(), flags, mode);
    if (fd >= 0)
        return fd;

    if (errno == ENOENT && refresher) {
        (*refresher)(pathname);
        fd = posix.open(pathname.c_str(), flags, mode);
        if (fd >= 0)
            return fd;
    }
    raise_io_error(errno, fmt::format("Failed to open {}", pathname.c_str()));
}

// Creates every level of `pathname` which is missing. `storage_dir` is expected to exist and is left alone.
void create_directories(
        const PosixInterface& posix, const fs::path& storage_dir, const fs::path& pathname, mode_t mode
) {
    // These will be ordered leaf first.
    std::vector<fs::path> maybe_missing;
    for (fs::path current = pathname; current != storage_dir && current.has_parent_path();
         current = current.parent_path())
        maybe_missing.push_back(current);

    // e.g. we want to create key_type/stream_shard/content_shard.
    // It's highly likely that key_type exists. It's also somewhat likely that stream_shard exists since that
    // corresponds to writing/updating an existing StreamId. As an optimization for the long run, try to
    // create shard2 -> shard1 -> key_type. Stop you create or if you discover the dir exists.
    auto from_leaf_itr = maybe_missing.begin();
    for (; from_leaf_itr != maybe_missing.end(); ++from_leaf_itr) {
        if (posix.mkdir(from_leaf_itr->c_str(), mode) == 0)
            break;
        const int error = errno;
        if (error == EEXIST)
            break;
        if (error != ENOENT)
            raise_io_error(error, fmt::format("Failed to create directory {}", from_leaf_itr->c_str()));
    }

    // Whatever we created or discovered exists above, reverse the direction and mkdir what's left.
    // e.g. if the above created key_type, this loop will create stream_shard and content_shard.
    for (auto it = std::make_reverse_iterator(from_leaf_itr); it != maybe_missing.rend(); ++it) {
        if (posix.mkdir(it->c_str(), mode) == 0)
            continue;
        const int error = errno;
        if (error == EEXIST)
            continue;
        raise_io_error(error, fmt::format("(second) Failed to create directory {}", it->c_str()));
    }
}

int open_dir(
        const PosixInterface& posix, const fs::path& storage_dir, const fs::path& pathname,
        std::optional<mode_t> mode_if_not_exist
) {
    const int flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
    if (mode_if_not_exist) {
        // If we intend to create the directory on missing, we don't delegate refreshing to open_fd.
        // The mkdir fallback acts as a refresher because it's not susceptible to cached ENOENT responses.
        try {
            // Opportunistically try to open, the path might exist.
            return open_fd(posix, pathname, flags, 0);
        } catch (const FileNotFoundException&) {
            // TODO: The need to create a directory is not that exceptional. There should be an exception-free
            // fallback.
            create_directories(posix, storage_dir, pathname, *mode_if_not_exist);
            return open_fd(posix, pathname, flags, 0);
        }
    } else
        return open_fd(posix, pathname, flags, 0, Refresher(storage_dir));
}

class FdHolder {
  protected:
    FdHolder(const PosixInterface& posix, int fd) : posix_(posix), fd_(fd) {}

    ~FdHolder() {
        if (fd_ >= 0)
            close_swallow_errors();
    }

    ARCTICDB_NO_MOVE_OR_COPY(FdHolder);

    void swap(FdHolder& other) noexcept {
        int other_fd = other.fd_;
        other.fd_ = fd_;
        fd_ = other_fd;
    }

  public:
    int fd() const noexcept { return fd_; }

    void close() {
        ARCTICDB_DEBUG_CHECK(
                ErrorCode::E_ASSERTION_FAILURE, fd_ >= 0, "Closing a file descriptor which was already closed"
        );
        int true_fd = fd_;
        fd_ = -1;
        if (posix_.close(true_fd) != 0)
            raise_io_error(errno, "Failed to close file descriptor");
    }

    // Ignore errors intentionally. This should only be used in exception handlers, where we can't throw any more
    // errors.
    void close_swallow_errors() {
        int res = posix_.close(fd_);
        if (res != 0)
            log::storage().warn("Failed to close file: {}", std::strerror(errno));
        fd_ = -1;
    }

    void sync() const {
        int res = posix_.fsync(fd_);
        if (res != 0) {
            if (errno == EINTR) {
                res = posix_.fsync(fd_);
            }
        }

        if (res != 0)
            raise_io_error(errno, "fsync failed");
    }

  protected:
    const PosixInterface& posix_;
    int fd_ = -1;
};

class Directory : public FdHolder {
  public:
    // storage_dir and pathname must stay alive while this object lives.
    Directory(
            const PosixInterface& posix, const fs::path& storage_dir, const fs::path& pathname,
            std::optional<mode_t> mode_if_not_exist = std::nullopt
    ) :
        FdHolder(posix, open_dir(posix, storage_dir, pathname, mode_if_not_exist)),
        storage_dir_(storage_dir),
        pathname_(pathname),
        mode_if_not_exist_(mode_if_not_exist) {}

    ARCTICDB_NO_MOVE_OR_COPY(Directory);

    // Returns true if the directory was created.
    bool mkdir(const fs::path& pathname, mode_t mode) const {
        int res = posix_.mkdirat(fd_, pathname.c_str(), mode);
        if (res != 0) {
            if (errno != EEXIST)
                raise_io_error(errno, fmt::format("failed to create subdir {}", pathname.c_str()));
            return false;
        }
        return true;
    }

    int unlinkat(const fs::path& pathname) const { return posix_.unlinkat(fd_, pathname.c_str(), 0); }

    // Ignore errors intentionally. This should only be used in exception handlers, where we can't throw any more
    // errors.
    void unlinkat_swallow_errors(const fs::path& pathname) const {
        int res = posix_.unlinkat(fd_, pathname.c_str(), 0);
        if (res != 0)
            log::storage().warn("Failed to delete file {}: {}", pathname.c_str(), std::strerror(errno));
    }

    // Can be used in the event of a file ENOENT in order to refresh the directory file descriptor. Code paths
    // which write would set a mode_if_not_exist since they need it to exist. reopen() will recreate the
    // directory if it's deleted, but we don't rely on that.
    void reopen() {
        close();
        Directory fresh(posix_, storage_dir_, pathname_, mode_if_not_exist_);
        swap(fresh);
    }

    const fs::path& pathname() const noexcept { return pathname_; }

  private:
    const fs::path& storage_dir_;
    const fs::path& pathname_;
    const std::optional<mode_t> mode_if_not_exist_;
};

int openat_fd(const PosixInterface& posix, Directory& dir, const fs::path& pathname, int flags, mode_t mode) {
    ARCTICDB_DEBUG_CHECK(
            ErrorCode::E_ASSERTION_FAILURE,
            (flags & O_CLOEXEC) != 0,
            "For fork safety, mode O_CLOEXEC should always be set"
    );
    int fd = posix.openat(dir.fd(), pathname.c_str(), flags, mode);
    if (fd >= 0)
        return fd;

    if (errno == ENOENT) {
        // Either the file doesn't exist, or the directory was deleted.
        dir.reopen();
        fd = posix.openat(dir.fd(), pathname.c_str(), flags, mode);
        if (fd >= 0)
            return fd;
    }
    raise_io_error(errno, fmt::format("Failed to open {}", pathname.c_str()));
}

class File : public FdHolder {
  public:
    File(const PosixInterface& posix, const fs::path& pathname, int flags, mode_t mode,
         const std::optional<Refresher>& refresher) :
        FdHolder(posix, open_fd(posix, pathname, flags, mode, refresher)) {}

    File(const PosixInterface& posix, Directory& dir, const fs::path& pathname, int flags, mode_t mode) :
        FdHolder(posix, openat_fd(posix, dir, pathname, flags, mode)) {}

    ARCTICDB_NO_MOVE_OR_COPY(File);

    void write_all(std::span<const std::uint8_t> buffer) {
        const size_t buffer_size = buffer.size();
        size_t written = 0;
        while (written < buffer_size) {
            const ssize_t n = posix_.write(fd_, buffer.data() + written, buffer_size - written);
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                raise_io_error(errno, "write failed");
            }
            written += static_cast<size_t>(n);
        }
    }

    std::shared_ptr<Buffer> read_all() const {
        struct stat st;
        int stat_res = posix_.fstat(fd_, &st);
        if (stat_res != 0)
            raise_io_error(errno, "stat failed");
        const size_t buffer_size = st.st_size;
        auto buffer = std::make_shared<Buffer>(buffer_size);
        size_t read = 0;
        while (read < buffer_size) {
            const ssize_t n = posix_.read(fd_, buffer->data() + read, buffer_size - read);
            if (n > 0)
                read += static_cast<size_t>(n);
            else if (n == 0)
                storage::raise<ErrorCode::E_UNEXPECTED_FILE_STORAGE_ERROR>(
                        "Unexpected EOF after {} of {} bytes", read, buffer_size
                );
            else if (errno != EINTR)
                raise_io_error(errno, "read failed");
        }

        return buffer;
    }
};

class TempFile {
  public:
    TempFile(const PosixInterface& posix, Directory& dir) :
        posix_(posix),
        dir_(dir),
        file_name_(generate_tmp_file_name()),
        file_(posix, dir, file_name_, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, NEW_FILE_MODE) {}

    ~TempFile() {
        if (!committed_) {
            dir_.unlinkat_swallow_errors(file_name_.c_str());
        }
    }

    void write_all(std::span<const std::uint8_t> buffer) { file_.write_all(buffer); }

    void commit_as(const char* dest) {
        file_.sync();
        file_.close();
        if (posix_.renameat(dir_.fd(), file_name_.c_str(), dir_.fd(), dest) != 0) {
            if (errno == ENOENT) {
                // The rename could have succeeded but the server crashed before it had a chance to notify us.
                // Then the client would resubmit the rename request and get an error because the tmp file is
                // no longer there. We should check that the target file exists, has the proper size, and
                // potentially could also check that the hash is correct, if it's in a segment header which
                // we can cheaply read off disk.
                // TODO: Implement me
            }
            raise_io_error(errno, fmt::format("Failed to move temp file to {}", dest));
        }
        committed_ = true;
        dir_.sync();
    }

  private:
    const PosixInterface& posix_;
    const Directory& dir_;
    std::string file_name_;
    File file_;
    bool committed_ = false;
};

class DirHandle {
  public:
    DirHandle(const PosixInterface& posix, DIR* dirp) : posix_(posix), dirp_(dirp) {}
    ~DirHandle() {
        if (posix_.closedir(dirp_) != 0)
            log::storage().warn("Failed to close directory: {}", std::strerror(errno));
    }

    ARCTICDB_NO_MOVE_OR_COPY(DirHandle);

    DIR* get() const noexcept { return dirp_; }

  private:
    const PosixInterface& posix_;
    DIR* dirp_;
};

// Borrowed reference to memory owned by FileTraversal.
struct FileEntry {
    std::string_view name;
    const fs::path& root_path;
    const fs::path& rel_path;
    bool have_entered_new_directory;

    FileEntry(
            std::string_view name, const fs::path& abs_path, const fs::path& rel_path, bool have_entered_new_directory
    ) :
        name(name),
        root_path(abs_path),
        rel_path(rel_path),
        have_entered_new_directory(have_entered_new_directory) {}

    ARCTICDB_NO_MOVE_OR_COPY(FileEntry);
};

// Traverses all files recursively under the directory root.
// Satisfies the single pass range concept.
// Its value type is `FileEntry`.
// Warning on lifetimes: The yielded `FileEntry` is invalidated if FileTraversal is destroyed
// or if the iterator is advanced. Entries can be processed within a loop body. Storing one
// elsewhere is impossible because FileEntry is not copyable or movable.
class FileTraversal {
  public:
    FileTraversal(
            const PosixInterface& posix, fs::path root, const std::optional<Refresher>& refresher = std::nullopt
    ) :
        posix_(posix),
        root_(std::move(root)) {
        push_directory("", refresher);
        advance();
        have_entered_new_directory_ = true;
    }

    ARCTICDB_NO_MOVE_OR_COPY(FileTraversal);

    class Iterator : public boost::iterator_facade<Iterator, FileEntry, boost::single_pass_traversal_tag, FileEntry> {
      public:
        // boost::iterator_facade falls back to its own single_pass_traversal_tag category when the value type is not
        // movable, and the ranges machinery rejects a category that is not a standard tag.
        using iterator_concept = std::input_iterator_tag;

        Iterator() = default;
        explicit Iterator(FileTraversal* traversal) : traversal_(traversal) {}

      private:
        friend class boost::iterator_core_access;

        void increment() {
            traversal_->advance();
            if (traversal_->current_name_.empty())
                traversal_ = nullptr;
        }

        bool equal(const Iterator& other) const { return traversal_ == other.traversal_; }

        FileEntry dereference() const {
            const DirLevel& cur_level = traversal_->stack_.back();
            return FileEntry{
                    traversal_->current_name_,
                    traversal_->root_,
                    cur_level.rel_path,
                    traversal_->have_entered_new_directory_

            };
        }

        // Null once the traversal is exhausted.
        FileTraversal* traversal_ = nullptr;
    };

    Iterator begin() { return Iterator{current_name_.empty() ? nullptr : this}; }
    Iterator end() { return Iterator{}; }

  private:
    struct DirLevel {
        fs::path rel_path;
        std::unique_ptr<DirHandle> handle;
    };

    // Throw an exception if there is any doubt that the listing would become inaccurate as a result of
    // file system errors. ENOENTs can be ignored, someone deleted the file or directory and we raced.
    void advance() {
        have_entered_new_directory_ = false;
        current_name_ = {};
        while (!stack_.empty()) {
            const DirLevel& level = stack_.back();
            DIR* dir = level.handle->get();
            errno = 0;
            struct dirent* dir_entry = posix_.readdir(dir);
            if (!dir_entry) {
                // If an error occurred in readdir() we can't recover. Reopening the directory exposes us to
                // inserting duplicates in the iteration.
                if (errno != 0 && errno != ENOENT)
                    raise_io_error(errno, fmt::format("Failed to list directory {}", (root_ / level.rel_path).c_str()));
                pop_directory();
                continue;
            }

            const std::string_view file_name(dir_entry->d_name);
            if (is_dot_dir(file_name))
                continue;

            // TODO: Error message will show relative path. Would prefer absolute.
            switch (get_file_type(posix_, dirfd(dir), dir_entry, level.rel_path)) {
            case FileType::DIRECTORY: {
                push_directory(level.rel_path / file_name);
                continue;
            }
            case FileType::MISSING:
                continue;
            case FileType::NOT_DIRECTORY:
                current_name_ = file_name;
                return;
            }
        }
    }

    void push_directory(const fs::path& rel_path, const std::optional<Refresher>& refresher = std::nullopt) {
        const fs::path new_dir_path = root_ / rel_path;
        DIR* dirp = posix_.opendir(new_dir_path.c_str());
        if (dirp) {
            stack_.push_back(DirLevel{rel_path, std::make_unique<DirHandle>(posix_, dirp)});
            have_entered_new_directory_ = true;
        } else if (errno != ENOENT)
            raise_io_error(errno, fmt::format("Failed to open directory {}", new_dir_path.c_str()));
        else if (refresher.has_value()) {
            (*refresher)(new_dir_path);
            push_directory(rel_path);
        }
    }

    void pop_directory() {
        stack_.pop_back();
        have_entered_new_directory_ = true;
    }

    const PosixInterface& posix_;
    const fs::path root_;
    std::vector<DirLevel> stack_;
    std::string_view current_name_;
    bool have_entered_new_directory_ = false;
};

class KeyParser {
  public:
    KeyParser(KeyType key_type) : key_type_(key_type) {}

    std::optional<VariantKey> operator()(const FileEntry& entry) const {
        if (entry.have_entered_new_directory)
            cur_shard_hashes_ = storage::fs_layout::try_parse_shard(entry.rel_path);

        if (is_skipped_name(entry.name))
            return std::nullopt;

        if (!cur_shard_hashes_) {
            log::storage().warn(
                    "Encountered file {} which does not conform to expected shard structure. The shard was {}. "
                    "Skipping.",
                    (entry.root_path / entry.rel_path / entry.name).c_str(),
                    entry.rel_path.c_str()
            );
            return std::nullopt;
        }

        try {
            return storage::fs_layout::key_from_file_name(entry.name, key_type_, cur_shard_hashes_);
        } catch (const ArcticCategorizedException<ErrorCategory::INTERNAL>& e) {
            return std::nullopt;
        }
    }

  private:
    KeyType key_type_;
    mutable std::optional<storage::fs_layout::ShardHashes> cur_shard_hashes_;
};

template<typename Op>
auto retry_on_estale(Op&& op, size_t max_attempts = 2) {
    Op&& forwarded_op = std::forward<Op>(op);
    for (size_t i = 0;; ++i) {
        try {
            return forwarded_op();
        } catch (const StaleFileDescriptor&) {
            if (i + 1 == max_attempts)
                throw;
        }
    }
}

Segment read_impl(const PosixInterface& posix, const fs::path& storage_dir, const VariantKey& variant_key) {
    const fs::path dest_path = storage_dir / storage::fs_layout::key_subpath(variant_key);
    return retry_on_estale([&]() {
        try {
            File file(posix, dest_path, O_RDONLY | O_CLOEXEC, 0, Refresher(storage_dir));
            Segment result = Segment::from_buffer(file.read_all());
            file.close();
            return result;
        } catch (const FileNotFoundException&) {
            throw storage::KeyNotFoundException(variant_key);
        }
    });
}

// Returns true if deletion succeeded and false otherwise. Can throw FileNotFoundException if `containing_dir` gets
// deleted.
bool remove_impl(Directory& containing_dir, const std::string& key_file_name) {
    if (containing_dir.unlinkat(key_file_name.c_str()) == 0)
        return true;

    if (errno == ENOENT) {
        containing_dir.reopen();
        if (containing_dir.unlinkat(key_file_name.c_str()) == 0)
            return true;

        if (errno == ENOENT)
            return false;
    }

    const fs::path full_path = containing_dir.pathname() / key_file_name;
    raise_io_error(errno, fmt::format("Failed to remove file {}: {}", full_path.c_str(), std::strerror(errno)));
}

} // namespace

namespace arcticdb::storage::file_backed {

FileBackedStorage::FileBackedStorage(
        const LibraryPath& library_path, OpenMode mode, const Config& conf,
        const std::shared_ptr<PosixInterface>& posix_interface
) :
    Storage(library_path, mode),
    posix_(posix_interface) {
    const std::string lib_path_str = library_path.to_delim_path();
    const fs::path root_path = fs::absolute(conf.dir_path());
    storage_dir_ = root_path / lib_path_str;

    struct stat st;
    // Root path is assumed to exist.
    if (::stat(root_path.c_str(), &st) == 0) {
        new_dir_mode_ = st.st_mode & DIR_MODE_MASK;
    } else
        storage::raise<ErrorCode::E_UNEXPECTED_FILE_STORAGE_ERROR>(
                "Could not fstat root directory {}: {}", root_path.c_str(), std::strerror(errno)
        );

    try {
        Directory root_path_fd(*posix_, root_path, root_path);
        if (mode > OpenMode::READ) {
            // TODO: It's important to set sensible permissions on these directories, so that group users have read
            // access.
            bool created = root_path_fd.mkdir(lib_path_str, new_dir_mode_);
            if (created)
                root_path_fd.sync();
        }
        // Ensure we can open the path as a directory.
        Directory storage_dir_fd(*posix_, root_path, storage_dir_);
        storage_dir_fd.close();
        root_path_fd.close();
    } catch (const FileNotFoundException& e) {
        storage::raise<ErrorCode::E_UNEXPECTED_FILE_STORAGE_ERROR>(e.what());
    }
}

FileBackedStorage::FileBackedStorage(const LibraryPath& library_path, OpenMode mode, const Config& conf) :
    FileBackedStorage(library_path, mode, conf, std::make_shared<RealPosix>()) {}

FileBackedStorage::~FileBackedStorage() = default;

std::string FileBackedStorage::name() const { return fmt::format("file_backed_storage-{}", storage_dir_.c_str()); }

void FileBackedStorage::do_write(KeySegmentPair& key_seg) {
    const VariantKey& key = key_seg.variant_key();
    const std::string key_file_name = storage::fs_layout::key_file_name(key);
    Segment& seg = *key_seg.segment_ptr();
    const fs::path key_dir = storage_dir_ / storage::fs_layout::shard_subpath(key);

    try {
        return retry_on_estale([&]() {
            Directory key_dir_fd(*posix_, storage_dir_, key_dir, new_dir_mode_);
            TempFile tmp_key_fd(*posix_, key_dir_fd);
            // TODO: Unnecessary copy
            std::vector<std::uint8_t> buffer(seg.calculate_size());
            seg.write_to(buffer.data());
            tmp_key_fd.write_all(buffer);
            tmp_key_fd.commit_as(key_file_name.c_str());
            key_dir_fd.close();
        });
    } catch (const FileNotFoundException& e) {
        storage::raise<ErrorCode::E_UNEXPECTED_FILE_STORAGE_ERROR>(e.what());
    }
}

void FileBackedStorage::do_write_if_none(KeySegmentPair& kv [[maybe_unused]]) {
    storage::raise<ErrorCode::E_UNSUPPORTED_ATOMIC_OPERATION>(
            "Atomic operations not yet supported on file backed storage"
    );
}

void FileBackedStorage::do_update(KeySegmentPair& key_seg, UpdateOpts opts) {
    if (!opts.upsert_ && !do_key_exists(key_seg.variant_key())) {
        // TODO: S3 implementations skip this check altogether according to s3::detail::do_update_impl().
        // The weird thing is that this doesn't fit with my mental model. I know that lib.update(upsert=True) is
        // necessary.
        throw KeyNotFoundException(
                key_seg.variant_key(),
                fmt::format("do_update called with upsert=false on non-existent key: {}", key_seg.variant_key())
        );
    }

    return do_write(key_seg);
}

void FileBackedStorage::do_read(VariantKey&& variant_key, const ReadVisitor& visitor, ReadKeyOpts) {
    visitor(variant_key, read_impl(*posix_, storage_dir_, VariantKey{variant_key}));
}

KeySegmentPair FileBackedStorage::do_read(VariantKey&& variant_key, ReadKeyOpts) {
    return {std::move(variant_key), read_impl(*posix_, storage_dir_, VariantKey{variant_key})};
}

void FileBackedStorage::do_remove(VariantKey&& key, RemoveOpts opts) {
    const fs::path shard_dir = storage_dir_ / storage::fs_layout::shard_subpath(key);
    try {
        Directory directory(*posix_, storage_dir_, shard_dir);
        const bool success = remove_impl(directory, storage::fs_layout::key_file_name(key));
        directory.sync();
        directory.close();
        if (!success && !opts.ignores_missing_key_)
            throw KeyNotFoundException(key);
    } catch (const FileNotFoundException&) {
        // Directory doesn't exist, which is okay. It implies the key is missing.
        if (!opts.ignores_missing_key_)
            throw KeyNotFoundException(key);
    }
}

void FileBackedStorage::do_remove(std::span<VariantKey> variant_keys, RemoveOpts opts) {
    // Group keys into buckets, so that we can cache the directory fd. This avoids path resolution
    // on potentially thousands of files, while also calling sync() once we're done.
    ankerl::unordered_dense::map<fs_layout::ShardId, std::vector<VariantKey>> keys_by_directory;
    for (const VariantKey& key : variant_keys) {
        fs_layout::ShardId bucket = fs_layout::to_shard_id(key);
        keys_by_directory[bucket].emplace_back(key);
    }

    std::vector<VariantKey> failed_deletes;
    for (auto&& [shard_id, keys] : keys_by_directory) {
        const fs::path shard_dir = storage_dir_ / fs_layout::shard_to_subpath(shard_id);
        auto cur_key = keys.begin();
        try {
            Directory directory(*posix_, storage_dir_, shard_dir);
            for (; cur_key != keys.end(); ++cur_key) {
                const bool success = remove_impl(directory, storage::fs_layout::key_file_name(*cur_key));
                if (!success && !opts.ignores_missing_key_)
                    failed_deletes.emplace_back(std::move(*cur_key));
            }
            directory.sync();
            directory.close();
        } catch (const FileNotFoundException&) {
            // Directory doesn't exist or stopped existing while we were iterating, which is okay.
            // It implies all remaining keys are missing.
            if (!opts.ignores_missing_key_)
                std::move(cur_key, keys.end(), std::back_inserter(failed_deletes));
        }
    }

    if (!failed_deletes.empty())
        throw KeyNotFoundException(std::move(failed_deletes));
}

bool FileBackedStorage::do_key_exists(const VariantKey& key) {
    return exists(*posix_, storage_dir_, fs_layout::key_subpath(key));
}

bool FileBackedStorage::do_fast_delete() { return false; }

bool FileBackedStorage::do_iterate_type_until_match(
        KeyType key_type, const IterateTypePredicate& visitor, const std::string& prefix
) {
    const auto prefix_matches = stream_id_prefix_matcher(prefix);
    KeyParser key_parser(key_type);
    FileTraversal traversal(*posix_, storage_dir_ / entity::key_type_long_name(key_type), Refresher(storage_dir_));
    for (const FileEntry& entry : traversal) {
        if (std::optional<VariantKey> key = key_parser(entry)) {
            if (prefix_matches(variant_key_id(*key)) && visitor(std::move(*key)))
                return true;
        }
    }
    return false;
}

void FileBackedStorage::do_visit_object_sizes(
        KeyType key_type, const std::string& prefix, const ObjectSizesVisitor& visitor
) {
    const auto prefix_matches = stream_id_prefix_matcher(prefix);
    KeyParser key_parser(key_type);
    for (const FileEntry& entry :
         FileTraversal(*posix_, storage_dir_ / entity::key_type_long_name(key_type), Refresher(storage_dir_))) {
        if (std::optional<VariantKey> key = key_parser(entry)) {
            struct stat st;
            // TODO: This *could* be an fstatat. I have an open file descriptor to the dir during traversal.
            if (posix_->stat((entry.root_path / entry.rel_path / entry.name).c_str(), &st) != 0) {
                log::storage().info("Could not stat file {}: {}. Skipping", entry.name, std::strerror(errno));
                continue;
            }
            if (prefix_matches(variant_key_id(*key)))
                visitor(*key, st.st_size);
        }
    }
}

[[nodiscard]] std::string FileBackedStorage::do_key_path(const VariantKey& key) const {
    return storage::fs_layout::key_subpath(key).generic_string();
}

[[nodiscard]] const std::set<char>& FileBackedStorage::do_unsupported_symbol_chars() const {
    return GLOBALLY_UNSUPPORTED_CHARS;
}

[[nodiscard]] const std::set<char>& FileBackedStorage::do_unsupported_library_chars() const {
    const std::set<char>& unsupported_symbol_characters = do_unsupported_symbol_chars();
    static const std::set<char> unsupported_characters = [&unsupported_symbol_characters]() {
        std::set<char> result = unsupported_symbol_characters;
        result.insert('/');
        return result;
    }();
    return unsupported_characters;
}

[[nodiscard]] std::optional<char> FileBackedStorage::do_verify_library_suffix([[maybe_unused]] std::string_view path
) const {
    // Shamelessly lifted off LMDB backend. The concept is the same.
#ifdef _WIN32
    // Windows directory names cannot end in '.' or whitespace.
    if (!path.empty() && (path.back() == '.' || std::isspace(path.back()))) {
        return path.back();
    }
#endif
    return std::nullopt;
}

size_t FileBackedStorage::get_num_temporary_files() const {
    return std::ranges::count_if(FileTraversal(*posix_, storage_dir_), is_tmp_file_name, &FileEntry::name);
}

} // namespace arcticdb::storage::file_backed

#endif
