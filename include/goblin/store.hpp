// Embedded Goblin Store storage API.
//
// This is the protocol-free boundary for C++ applications that want Goblin's RAM-head / disk-tail
// engine without TCP, HTTP, memcache framing, or a child server process.  Stores are shared and
// thread-safe.  Readers are deliberately per-thread: each owns its aligned scratch buffer and, on
// Linux builds where it is available, its own io_uring.
#pragma once

#include "goblin/common/config.hpp"
#include "goblin/common/error.hpp"
#include "goblin/common/types.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace goblin {

struct StoreOptions {
    TierSizes tiers;
    MemoryConfig memory;
    PoolConfig ssd;
    PoolConfig hdd;
    EvictionConfig eviction;
    AccessScoreConfig access_score;

    Size read_chunk_bytes = 256 * KiB;
    Size write_chunk_bytes = 256 * KiB;
    unsigned file_handle_cache = 128;
    unsigned write_buffers = 8;
    Size max_object_size = kMaxObjectSize;
    bool direct_io = true;
    // Opt-in restart recovery. Omitted stores remain ephemeral and wipe marked disk pools on open.
    std::optional<std::string> heads_path;
};

struct PutOptions {
    std::uint32_t flags = 0;
    // Absolute Unix time. Zero means no expiration.
    std::uint32_t expiry = 0;
    WriteMode write_mode = WriteMode::evict;
};

struct ObjectInfo {
    Size size = 0;
    std::uint32_t flags = 0;
    std::uint32_t expiry = 0;
    std::uint64_t etag = 0;
};

class Store;

class StoreWriter {
public:
    StoreWriter(StoreWriter&&) noexcept;
    StoreWriter& operator=(StoreWriter&&) noexcept;
    ~StoreWriter();
    StoreWriter(const StoreWriter&) = delete;
    StoreWriter& operator=(const StoreWriter&) = delete;

    Status write(ByteView bytes);
    Result<ObjectInfo> commit();

private:
    struct Impl;
    explicit StoreWriter(std::unique_ptr<Impl>) noexcept;
    std::unique_ptr<Impl> impl_;
    friend class Store;
};

class StoreReader {
public:
    // A block remains valid only for the duration of the callback. Callbacks run synchronously on
    // the stream() caller's thread, strictly in object order, and never overlap. Returning an error
    // stops delivery and passes that error to the caller. For a resident object, the first callback
    // receives the RAM head after the reader has submitted the disk-tail read-ahead.
    using ChunkSink = std::function<Status(const std::byte* data, std::size_t length)>;

    StoreReader(StoreReader&&) noexcept;
    StoreReader& operator=(StoreReader&&) noexcept;
    ~StoreReader();
    StoreReader(const StoreReader&) = delete;
    StoreReader& operator=(const StoreReader&) = delete;

    Result<ObjectInfo> stream(std::string_view key, const ChunkSink& sink,
                              bool record_access = true);
    bool uses_io_uring() const noexcept;

private:
    struct Impl;
    explicit StoreReader(std::unique_ptr<Impl>) noexcept;
    std::unique_ptr<Impl> impl_;
    friend class Store;
};

class Store {
public:
    // The directory must be empty. This writes Goblin's safety marker; open() will only wipe a
    // marked directory, matching the server's protection against destructive path mistakes.
    static Status prepare_directory(const std::string& path);

    // Without heads_path, opens a new empty store and wipes every marked pool directory. With
    // heads_path, verifies rather than wipes those pools and rebuilds the index from persistent
    // digest-sharded head/SSD/HDD components.
    static Result<Store> open(StoreOptions options);

    Result<StoreWriter> begin_put(std::string_view key, Size size,
                                  PutOptions options = {});
    Status put(std::string_view key, ByteView value, PutOptions options = {});
    Result<ObjectInfo> info(std::string_view key) const;
    bool erase(std::string_view key);
    void flush_all(std::uint32_t delay_seconds = 0);

    // A reader is single-threaded and reusable. Create one per application worker. Disk-backed
    // reads default to four 256 KiB buffers: up to `in_flight_reads` pieces are submitted ahead
    // while callbacks remain serial. Passing io_uring_entries=0 selects the synchronous fallback.
    Result<StoreReader> make_reader(Size chunk_bytes = 0,
                                    unsigned io_uring_entries = 512,
                                    unsigned in_flight_reads = 4) const;

private:
    struct Impl;
    explicit Store(std::shared_ptr<Impl>) noexcept;
    std::shared_ptr<Impl> impl_;
    friend class StoreWriter;
    friend class StoreReader;
};

} // namespace goblin
