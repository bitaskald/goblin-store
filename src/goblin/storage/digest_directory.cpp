#include "goblin/storage/digest_directory.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>

namespace goblin::storage {

namespace {

constexpr char kHex[] = "0123456789abcdef";

unsigned first_byte(const crypto::Digest& digest) noexcept {
    return std::to_integer<unsigned>(digest.bytes.front());
}

} // namespace

bool format_digest_basename(const crypto::Digest& digest, std::string_view suffix,
                            char* output, std::size_t capacity) noexcept {
    constexpr std::size_t hex = crypto::Digest::kHexLen;
    if (capacity < hex + suffix.size() + 1) return false;
    digest.write_hex(output);
    if (!suffix.empty()) std::memcpy(output + hex, suffix.data(), suffix.size());
    output[hex + suffix.size()] = '\0';
    return true;
}

bool format_digest_shard(unsigned shard, char* output, std::size_t capacity) noexcept {
    if (shard >= kDigestShardCount || capacity < kDigestShardNameLength + 1) return false;
    output[0] = kHex[(shard >> 4) & 0xf];
    output[1] = kHex[shard & 0xf];
    output[2] = '\0';
    return true;
}

bool format_digest_path(const crypto::Digest& digest, std::string_view suffix,
                        char* output, std::size_t capacity) noexcept {
    constexpr std::size_t hex = crypto::Digest::kHexLen;
    if (capacity < kDigestShardPrefixLength + hex + suffix.size() + 1) return false;
    const unsigned shard = first_byte(digest);
    output[0] = kHex[(shard >> 4) & 0xf];
    output[1] = kHex[shard & 0xf];
    output[2] = '/';
    return format_digest_basename(
        digest, suffix, output + kDigestShardPrefixLength,
        capacity - kDigestShardPrefixLength);
}

bool digest_belongs_to_shard(const crypto::Digest& digest, unsigned shard) noexcept {
    return shard < kDigestShardCount && first_byte(digest) == shard;
}

Status ensure_digest_shards(int root_fd) {
    for (unsigned shard = 0; shard < kDigestShardCount; ++shard) {
        char name[kDigestShardNameLength + 1];
        if (!format_digest_shard(shard, name, sizeof name))
            return err(Errc::invalid_argument, "format digest shard directory");
        if (::mkdirat(root_fd, name, 0755) != 0 && errno != EEXIST)
            return err(errno == ENOSPC || errno == EDQUOT ? Errc::out_of_space
                                                          : Errc::io_error,
                       "create digest shard directory");
        struct stat status {};
        if (::fstatat(root_fd, name, &status, AT_SYMLINK_NOFOLLOW) != 0 ||
            !S_ISDIR(status.st_mode))
            return err(Errc::invalid_argument,
                       "digest shard path is not a directory");
    }
    return {};
}

} // namespace goblin::storage
