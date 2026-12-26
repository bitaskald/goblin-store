// Digest-prefix directory layout shared by RAM-head catalogs and disk object pools.
#pragma once

#include "goblin/common/error.hpp"
#include "goblin/crypto/sha256.hpp"

#include <cstddef>
#include <string_view>

namespace goblin::storage {

inline constexpr unsigned kDigestShardCount = 256;
inline constexpr std::size_t kDigestShardNameLength = 2;
inline constexpr std::size_t kDigestShardPrefixLength = kDigestShardNameLength + 1;

// Format the full 64-hex digest basename, optionally followed by a suffix.
bool format_digest_basename(const crypto::Digest&, std::string_view suffix,
                            char* output, std::size_t capacity) noexcept;

// Format "<first digest byte as hex>/<64-hex digest><suffix>".
bool format_digest_path(const crypto::Digest&, std::string_view suffix,
                        char* output, std::size_t capacity) noexcept;

// Format one two-hex-digit shard directory name.
bool format_digest_shard(unsigned shard, char* output, std::size_t capacity) noexcept;

bool digest_belongs_to_shard(const crypto::Digest&, unsigned shard) noexcept;

// Create all 256 shard directories below an already-open root directory. Existing real
// directories are accepted; symlinks and non-directory entries are rejected.
Status ensure_digest_shards(int root_fd);

} // namespace goblin::storage
