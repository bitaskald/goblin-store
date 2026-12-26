// Generationless persistent RAM-head catalog used by --heads-path.
#pragma once

#include "goblin/common/error.hpp"
#include "goblin/common/types.hpp"
#include "goblin/crypto/sha256.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace goblin::storage {

class PersistentHeadStore {
public:
    struct Entry {
        crypto::Digest digest;
        Size bytes = 0;
    };

    static Result<PersistentHeadStore> open(std::string path);
    ~PersistentHeadStore();
    PersistentHeadStore(PersistentHeadStore&&) noexcept;
    PersistentHeadStore& operator=(PersistentHeadStore&&) noexcept;
    PersistentHeadStore(const PersistentHeadStore&) = delete;
    PersistentHeadStore& operator=(const PersistentHeadStore&) = delete;

    std::string_view path() const noexcept { return path_; }
    Result<std::vector<Entry>> published_entries() const;
    Status read(const crypto::Digest&, MutBytes exact_body) const;

    // A SET first writes a private generation file. Publication renames it to
    // <first-byte>/<exact-64-hex-digest> only after the SSD/HDD components are ready; the head name is the restart commit
    // marker. Empty values deliberately create an empty head file.
    Status stage(const crypto::Digest&, std::uint64_t generation, ByteView body) const;
    Status publish(const crypto::Digest&, std::uint64_t generation) const;
    void unlink_scratch(const crypto::Digest&, std::uint64_t generation) const noexcept;
    void unlink_published(const crypto::Digest&) const noexcept;

private:
    PersistentHeadStore(std::string path, int dirfd) : path_(std::move(path)), dirfd_(dirfd) {}

    std::string path_;
    int dirfd_ = -1;
};

} // namespace goblin::storage
