#include "goblin/storage/persistent_head_store.hpp"

#include "goblin/storage/digest_directory.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <limits>
#include <optional>
#include <sys/stat.h>
#include <unistd.h>

namespace goblin::storage {

namespace {

bool published_name(const crypto::Digest& digest, char* out, std::size_t capacity) noexcept {
    return format_digest_basename(digest, {}, out, capacity);
}

bool published_path(const crypto::Digest& digest, char* out, std::size_t capacity) noexcept {
    return format_digest_path(digest, {}, out, capacity);
}

bool scratch_name(const crypto::Digest& digest, std::uint64_t generation,
                  char* out, std::size_t capacity) noexcept {
    char suffix[32];
    suffix[0] = '.';
    suffix[1] = 'g';
    const auto [end, ec] = std::to_chars(
        suffix + 2, suffix + sizeof suffix, generation);
    if (ec != std::errc{}) return false;
    return format_digest_path(
        digest,
        std::string_view(suffix, static_cast<std::size_t>(end - suffix)),
        out, capacity);
}

int hex_nibble(char value) noexcept {
    if (value >= '0' && value <= '9') return value - '0';
    if (value >= 'a' && value <= 'f') return value - 'a' + 10;
    return -1;
}

bool parse_published_name(std::string_view name, crypto::Digest& digest) noexcept {
    if (name.size() != crypto::Digest::kHexLen) return false;
    for (std::size_t i = 0; i < digest.bytes.size(); ++i) {
        const int high = hex_nibble(name[i * 2]);
        const int low = hex_nibble(name[i * 2 + 1]);
        if (high < 0 || low < 0) return false;
        digest.bytes[i] = static_cast<std::byte>((high << 4) | low);
    }
    return true;
}

Status write_all(int fd, ByteView body) {
    Size offset = 0;
    while (offset < body.size()) {
        const Size remaining = body.size() - offset;
        const Size bounded = std::min<Size>(
            remaining, static_cast<Size>(std::numeric_limits<ssize_t>::max()));
        const ssize_t written =
            ::pwrite(fd, body.data() + offset, static_cast<std::size_t>(bounded),
                     static_cast<off_t>(offset));
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) return err(Errc::io_error, "write persistent head");
        offset += static_cast<Size>(written);
    }
    return {};
}

} // namespace

Result<PersistentHeadStore> PersistentHeadStore::open(std::string path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return err(Errc::io_error, "open --heads-path directory: " + path);
    if (auto shards = ensure_digest_shards(fd); !shards) {
        ::close(fd);
        return std::unexpected(shards.error());
    }
    return PersistentHeadStore(std::move(path), fd);
}

PersistentHeadStore::~PersistentHeadStore() {
    if (dirfd_ >= 0) ::close(dirfd_);
}

PersistentHeadStore::PersistentHeadStore(PersistentHeadStore&& other) noexcept
    : path_(std::move(other.path_)), dirfd_(other.dirfd_) {
    other.dirfd_ = -1;
}

PersistentHeadStore& PersistentHeadStore::operator=(PersistentHeadStore&& other) noexcept {
    if (this != &other) {
        if (dirfd_ >= 0) ::close(dirfd_);
        path_ = std::move(other.path_);
        dirfd_ = other.dirfd_;
        other.dirfd_ = -1;
    }
    return *this;
}

Result<std::vector<PersistentHeadStore::Entry>> PersistentHeadStore::published_entries() const {
    std::vector<Entry> entries;
    const auto scan = [&](int scan_fd, std::optional<unsigned> shard) -> Status {
        DIR* directory = ::fdopendir(scan_fd);
        if (!directory) {
            ::close(scan_fd);
            return err(Errc::io_error, "scan --heads-path directory");
        }

        errno = 0;
        while (dirent* item = ::readdir(directory)) {
            const std::string_view name(item->d_name);
            crypto::Digest digest;
            if (!parse_published_name(name, digest) ||
                (shard && !digest_belongs_to_shard(digest, *shard)))
                continue;
            struct stat status {};
            if (::fstatat(::dirfd(directory), item->d_name, &status,
                          AT_SYMLINK_NOFOLLOW) != 0) {
                const int saved = errno;
                ::closedir(directory);
                errno = saved;
                return err(Errc::io_error,
                           "stat persistent head " + std::string(name));
            }
            if (!S_ISREG(status.st_mode) || status.st_size < 0) continue;
            entries.push_back({digest, static_cast<Size>(status.st_size)});
            errno = 0;
        }
        const int scan_error = errno;
        ::closedir(directory);
        if (scan_error != 0)
            return err(Errc::io_error, "read --heads-path directory");
        return {};
    };

    try {
        // Canonical sharded entries are scanned first. stable_sort + unique below therefore makes
        // them win over a same-digest legacy flat entry without requiring another hash table.
        for (unsigned shard = 0; shard < kDigestShardCount; ++shard) {
            char name[kDigestShardNameLength + 1];
            if (!format_digest_shard(shard, name, sizeof name))
                return err(Errc::invalid_argument, "format digest shard directory");
            const int fd = ::openat(
                dirfd_, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
            if (fd < 0) return err(Errc::io_error, "open persistent head shard");
            if (auto scanned = scan(fd, shard); !scanned)
                return std::unexpected(scanned.error());
        }
        const int legacy_fd = ::dup(dirfd_);
        if (legacy_fd < 0)
            return err(Errc::io_error, "dup --heads-path directory");
        if (auto scanned = scan(legacy_fd, std::nullopt); !scanned)
            return std::unexpected(scanned.error());
    } catch (const std::bad_alloc&) {
        return err(Errc::out_of_memory, "index persistent heads");
    }

    std::stable_sort(entries.begin(), entries.end(), [](const Entry& left, const Entry& right) {
        return left.digest.bytes < right.digest.bytes;
    });
    entries.erase(
        std::unique(entries.begin(), entries.end(), [](const Entry& left, const Entry& right) {
            return left.digest == right.digest;
        }),
        entries.end());
    return entries;
}

Status PersistentHeadStore::read(const crypto::Digest& digest, MutBytes exact_body) const {
    char path[kDigestShardPrefixLength + crypto::Digest::kHexLen + 1];
    char legacy[crypto::Digest::kHexLen + 1];
    if (!published_path(digest, path, sizeof path) ||
        !published_name(digest, legacy, sizeof legacy))
        return err(Errc::invalid_argument, "persistent head name too long");
    int fd = ::openat(dirfd_, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0 && errno == ENOENT)
        fd = ::openat(dirfd_, legacy, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return err(Errc::io_error, "open persistent head");
    Size offset = 0;
    while (offset < exact_body.size()) {
        const Size remaining = exact_body.size() - offset;
        const Size bounded = std::min<Size>(
            remaining, static_cast<Size>(std::numeric_limits<ssize_t>::max()));
        const ssize_t got =
            ::pread(fd, exact_body.data() + offset, static_cast<std::size_t>(bounded),
                    static_cast<off_t>(offset));
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) {
            ::close(fd);
            return err(Errc::io_error, "short persistent head");
        }
        offset += static_cast<Size>(got);
    }
    struct stat st {};
    const bool exact = ::fstat(fd, &st) == 0 && st.st_size >= 0 &&
                       static_cast<Size>(st.st_size) == exact_body.size();
    ::close(fd);
    if (!exact) return err(Errc::io_error, "persistent head changed during recovery");
    return {};
}

Status PersistentHeadStore::stage(const crypto::Digest& digest, std::uint64_t generation,
                                  ByteView body) const {
    char name[kDigestShardPrefixLength + crypto::Digest::kHexLen + 32];
    if (!scratch_name(digest, generation, name, sizeof name))
        return err(Errc::invalid_argument, "persistent head scratch name too long");
    const int fd = ::openat(dirfd_, name,
                            O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd < 0)
        return err(errno == ENOSPC || errno == EDQUOT ? Errc::out_of_space : Errc::io_error,
                   "create persistent head scratch");
    const Status status = write_all(fd, body);
    const int close_result = ::close(fd);
    if (!status || close_result != 0) {
        ::unlinkat(dirfd_, name, 0);
        if (!status) return status;
        return err(Errc::io_error, "close persistent head scratch");
    }
    return {};
}

Status PersistentHeadStore::publish(const crypto::Digest& digest,
                                    std::uint64_t generation) const {
    char scratch[kDigestShardPrefixLength + crypto::Digest::kHexLen + 32];
    char published[kDigestShardPrefixLength + crypto::Digest::kHexLen + 1];
    if (!scratch_name(digest, generation, scratch, sizeof scratch) ||
        !published_path(digest, published, sizeof published))
        return err(Errc::invalid_argument, "persistent head name too long");
    if (::renameat(dirfd_, scratch, dirfd_, published) != 0)
        return err(Errc::io_error, "publish persistent head");
    return {};
}

void PersistentHeadStore::unlink_scratch(const crypto::Digest& digest,
                                         std::uint64_t generation) const noexcept {
    char name[kDigestShardPrefixLength + crypto::Digest::kHexLen + 32];
    if (scratch_name(digest, generation, name, sizeof name))
        (void)::unlinkat(dirfd_, name, 0);
}

void PersistentHeadStore::unlink_published(const crypto::Digest& digest) const noexcept {
    char path[kDigestShardPrefixLength + crypto::Digest::kHexLen + 1];
    char legacy[crypto::Digest::kHexLen + 1];
    if (published_path(digest, path, sizeof path))
        (void)::unlinkat(dirfd_, path, 0);
    if (published_name(digest, legacy, sizeof legacy))
        (void)::unlinkat(dirfd_, legacy, 0);
}

} // namespace goblin::storage
