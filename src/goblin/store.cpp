#include "goblin/store.hpp"

#include "goblin/core/reactor.hpp"
#include "goblin/crypto/sha256.hpp"
#include "goblin/storage/index.hpp"
#include "goblin/storage/pool_dir.hpp"
#include "goblin/storage/tier_manager.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <new>
#include <optional>
#include <utility>
#include <vector>

namespace goblin {

namespace {

ObjectInfo public_info(const storage::ObjectMeta& meta) noexcept {
    return {meta.size, meta.flags, meta.expiry, meta.etag};
}

Status validate_store_options(const StoreOptions& options) {
    ServerConfig config;
    config.tiers = options.tiers;
    config.memory = options.memory;
    config.ssd = options.ssd;
    config.hdd = options.hdd;
    config.eviction = options.eviction;
    config.access_score = options.access_score;
    config.io_chunk_bytes = options.read_chunk_bytes;
    config.write_io_chunk_bytes = options.write_chunk_bytes;
    config.file_handle_cache = options.file_handle_cache;
    config.io_buffers = options.write_buffers;
    config.max_object_size = options.max_object_size;
    config.cache_bypass = options.direct_io ? CacheBypass::o_direct : CacheBypass::buffered;
    config.heads_path = options.heads_path;
    return validate(config);
}

} // namespace

struct Store::Impl {
    explicit Impl(StoreOptions configured) : options(std::move(configured)) {}

    StoreOptions options;
    storage::Index index;
    std::optional<storage::TierManager> tiers;
};

struct StoreWriter::Impl {
    Impl(std::shared_ptr<Store::Impl> owner,
         storage::TierManager::StoreHandle pending,
         Size object_size, PutOptions configured)
        : store(std::move(owner)), handle(std::move(pending)), size(object_size),
          options(configured) {}

    std::shared_ptr<Store::Impl> store;
    std::optional<storage::TierManager::StoreHandle> handle;
    Size size = 0;
    PutOptions options;
};

struct StoreReader::Impl {
    Impl(std::shared_ptr<Store::Impl> owner, Size requested_chunk,
         unsigned requested_depth, unsigned requested_ring_entries,
         std::optional<core::Reactor> ring)
        : store(std::move(owner)), chunk_bytes(requested_chunk),
          in_flight_reads(requested_depth), ring_entries(requested_ring_entries),
          reactor(std::move(ring)) {}

    ~Impl() {
        for (auto& slot : slots) std::free(slot.allocation);
    }

    struct Slot {
        void* allocation = nullptr;
        storage::TierManager::ReadStream::Plan plan;
        Size offset = 0;
        Size length = 0;
        std::size_t pending = 0;
        unsigned tier_mask = 0;
        std::array<int, 2> tier_errno{};
        bool active = false;
        bool ready = false;
        bool failed = false;
        std::chrono::steady_clock::time_point started{};
    };

    Status ensure_slots(unsigned count) {
        try {
            slots.resize(count);
        } catch (const std::bad_alloc&) {
            return err(Errc::out_of_memory, "allocate embedded-reader slot metadata");
        }
        for (auto& slot : slots) {
            if (slot.allocation) continue;
            if (::posix_memalign(&slot.allocation, static_cast<std::size_t>(kDeviceBlock),
                                 static_cast<std::size_t>(chunk_bytes)) != 0)
                return err(Errc::out_of_memory, "allocate embedded-reader read-ahead buffer");
        }
        return {};
    }

    std::shared_ptr<Store::Impl> store;
    Size chunk_bytes = 0;
    unsigned in_flight_reads = 4;
    unsigned ring_entries = 0;
    std::atomic<bool> streaming{false};
    std::vector<Slot> slots;
    std::optional<core::Reactor> reactor;
};

StoreWriter::StoreWriter(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
StoreWriter::StoreWriter(StoreWriter&&) noexcept = default;
StoreWriter& StoreWriter::operator=(StoreWriter&&) noexcept = default;
StoreWriter::~StoreWriter() = default;

Status StoreWriter::write(ByteView bytes) {
    if (!impl_ || !impl_->handle)
        return err(Errc::invalid_argument, "writer is no longer active");
    return impl_->handle->write(bytes);
}

Result<ObjectInfo> StoreWriter::commit() {
    if (!impl_ || !impl_->handle)
        return err(Errc::invalid_argument, "writer is no longer active");
    auto etag = impl_->handle->commit(impl_->options.flags, impl_->options.expiry);
    if (!etag) return std::unexpected(etag.error());
    impl_->handle.reset();
    return ObjectInfo{impl_->size, impl_->options.flags, impl_->options.expiry, *etag};
}

StoreReader::StoreReader(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
StoreReader::StoreReader(StoreReader&&) noexcept = default;
StoreReader& StoreReader::operator=(StoreReader&&) noexcept = default;
StoreReader::~StoreReader() = default;

Result<ObjectInfo> StoreReader::stream(std::string_view key, const ChunkSink& sink,
                                       bool record_access) {
    if (!impl_ || !sink)
        return err(Errc::invalid_argument, "reader and chunk callback must be valid");
    bool idle = false;
    if (!impl_->streaming.compare_exchange_strong(
            idle, true, std::memory_order_acquire, std::memory_order_relaxed))
        return err(Errc::invalid_argument, "reader callbacks cannot re-enter the same reader");
    struct StreamGuard {
        std::atomic<bool>* active;
        ~StreamGuard() { active->store(false, std::memory_order_release); }
    } stream_guard{&impl_->streaming};

    auto& tiers = *impl_->store->tiers;
    const auto digest = crypto::hash_key(key);
    auto snapshot = tiers.open_snapshot(digest, record_access);
    if (!snapshot) return err(Errc::not_found, "object not found");
    if (record_access)
        tiers.touch_policies(digest, snapshot->meta.size, snapshot->pin.valid);

    struct PinGuard {
        storage::TierManager* tiers;
        storage::TierManager::HeadPin pin;
        ~PinGuard() {
            if (pin.valid) tiers->unpin_head(pin);
        }
    } pin_guard{&tiers, snapshot->pin};

    const ObjectInfo result = public_info(snapshot->meta);
    Size offset = 0;
    ByteView head;
    if (snapshot->pin.valid) {
        head = tiers.pinned_bytes(snapshot->pin).first(
            static_cast<std::size_t>(std::min<Size>(snapshot->pin.len, snapshot->meta.size)));
        offset = head.size();
    }

    if (offset >= snapshot->meta.size) {
        if (!head.empty()) {
            if (auto accepted = sink(head.data(), head.size()); !accepted)
                return std::unexpected(accepted.error());
        }
        return result;
    }
    if (!snapshot->rs)
        return err(Errc::io_error, "object tail has no readable storage snapshot");

    // A kernel or policy may reject io_uring creation even when liburing is installed. Preserve a
    // functional, bounded synchronous fallback; the pipelined path below is used whenever the ring
    // exists.
    if (!impl_->reactor) {
        if (auto allocated = impl_->ensure_slots(1); !allocated)
            return std::unexpected(allocated.error());
        if (!head.empty()) {
            if (auto accepted = sink(head.data(), head.size()); !accepted)
                return std::unexpected(accepted.error());
        }
        MutBytes scratch(static_cast<std::byte*>(impl_->slots[0].allocation),
                         static_cast<std::size_t>(impl_->chunk_bytes));
        while (offset < snapshot->meta.size) {
            auto read = snapshot->rs->read_sync(offset, scratch);
            if (!read) return std::unexpected(read.error());
            if (*read == 0 || *read > snapshot->meta.size - offset)
                return err(Errc::io_error, "invalid object-tail read length");
            if (auto accepted = sink(scratch.data(), *read); !accepted)
                return std::unexpected(accepted.error());
            offset += *read;
        }
        return result;
    }

    if (auto allocated = impl_->ensure_slots(impl_->in_flight_reads); !allocated)
        return std::unexpected(allocated.error());

    auto& reactor = *impl_->reactor;
    auto& read_stream = *snapshot->rs;
    Size plan_offset = offset;
    Size deliver_offset = offset;
    std::size_t active_slots = 0;
    std::size_t outstanding_segments = 0;
    std::size_t queued_segments = 0;
    bool disk_failed = false;
    std::optional<Error> failure;

    const auto flush_submissions = [&]() -> Status {
        while (queued_segments > 0) {
            const int submitted = reactor.submit();
            if (submitted <= 0)
                return err(Errc::io_error, "submit embedded read-ahead batch");
            const auto count = std::min<std::size_t>(
                queued_segments, static_cast<std::size_t>(submitted));
            queued_segments -= count;
        }
        return {};
    };

    const auto queue_slot = [&](std::size_t slot_index) -> Result<bool> {
        auto& slot = impl_->slots[slot_index];
        const Size logical =
            std::min<Size>(impl_->chunk_bytes, snapshot->meta.size - plan_offset);
        const MutBytes target(static_cast<std::byte*>(slot.allocation),
                              static_cast<std::size_t>(impl_->chunk_bytes));
        auto plan = read_stream.plan(plan_offset, target, logical);
        if (plan.total != logical || plan.nsegs == 0)
            return err(Errc::io_error, "cannot map complete embedded read-ahead block");
        if (plan.nsegs > impl_->ring_entries)
            return err(Errc::invalid_argument,
                       "io_uring has too few entries for one striped read block");
        if (outstanding_segments + plan.nsegs > impl_->ring_entries)
            return false;
        if (plan.nsegs > reactor.submission_space()) {
            if (auto flushed = flush_submissions(); !flushed)
                return std::unexpected(flushed.error());
            if (plan.nsegs > reactor.submission_space())
                return err(Errc::io_error, "io_uring submission queue is unexpectedly full");
        }

        slot.plan = plan;
        slot.offset = plan_offset;
        slot.length = logical;
        slot.pending = 0;
        slot.tier_mask = 0;
        slot.tier_errno = {};
        slot.active = true;
        slot.ready = false;
        slot.failed = false;
        slot.started = std::chrono::steady_clock::now();
        ++active_slots;

        for (std::size_t segment_index = 0; segment_index < slot.plan.nsegs;
             ++segment_index) {
            const auto& segment = slot.plan.segs[segment_index];
            if (segment.out_off > target.size()) {
                slot.failed = true;
                return err(Errc::io_error, "striped read block has an invalid output offset");
            }
            const Size read_length = std::min<Size>(
                align_up(segment.len, kDeviceBlock), target.size() - segment.out_off);
            if (read_length < segment.len || !is_aligned(read_length, kDeviceBlock)) {
                slot.failed = true;
                return err(Errc::io_error, "read-ahead buffer lacks O_DIRECT tail padding");
            }
            const std::uint64_t tag =
                (static_cast<std::uint64_t>(slot_index + 1) << 32) |
                static_cast<std::uint64_t>(segment_index + 1);
            if (!reactor.submit_read(
                    segment.fd, segment.file_off,
                    target.subspan(segment.out_off, static_cast<std::size_t>(read_length)), tag)) {
                slot.failed = true;
                return err(Errc::io_error, "queue embedded read-ahead segment");
            }
            slot.tier_mask |= segment.tier == storage::Tier::ssd ? 1u : 2u;
            ++slot.pending;
            ++outstanding_segments;
            ++queued_segments;
        }
        plan_offset += logical;
        return true;
    };

    const auto fill_slots = [&]() -> Status {
        while (plan_offset < snapshot->meta.size &&
               active_slots < impl_->slots.size()) {
            auto free = std::find_if(impl_->slots.begin(), impl_->slots.end(),
                                     [](const auto& slot) { return !slot.active; });
            if (free == impl_->slots.end()) break;
            const auto slot_index =
                static_cast<std::size_t>(std::distance(impl_->slots.begin(), free));
            auto queued = queue_slot(slot_index);
            if (!queued) return std::unexpected(queued.error());
            if (!*queued) break; // ring-entry bound reached; completions will make room
        }
        return flush_submissions();
    };

    const auto finish_slot_read = [&](StoreReader::Impl::Slot& slot) {
        const auto elapsed = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - slot.started).count());
        if (slot.tier_mask & 1u)
            tiers.note_disk_read(storage::Tier::ssd, elapsed, slot.tier_errno[0]);
        if (slot.tier_mask & 2u)
            tiers.note_disk_read(storage::Tier::hdd, elapsed, slot.tier_errno[1]);
        slot.ready = true;
        if (slot.failed) disk_failed = true;
    };

    const auto reap_completions = [&]() -> Status {
        if (outstanding_segments == 0)
            return err(Errc::io_error, "read-ahead pipeline stalled without pending I/O");
        const int waited = reactor.submit_and_wait(1);
        if (waited < 0)
            return err(Errc::io_error, "wait for embedded read-ahead completion");
        std::array<core::Completion, 256> completions{};
        unsigned count = reactor.reap(completions);
        if (count == 0)
            return err(Errc::io_error, "io_uring reported no readable completion");
        for (unsigned index = 0; index < count; ++index) {
            const auto tag = completions[index].user_data;
            const std::uint64_t encoded_slot = tag >> 32;
            const std::uint64_t encoded_segment = tag & 0xffffffffu;
            if (encoded_slot == 0 || encoded_slot > impl_->slots.size() ||
                encoded_segment == 0) {
                disk_failed = true;
                if (outstanding_segments) --outstanding_segments;
                continue;
            }
            auto& slot = impl_->slots[static_cast<std::size_t>(encoded_slot - 1)];
            const std::size_t segment_index =
                static_cast<std::size_t>(encoded_segment - 1);
            if (!slot.active || segment_index >= slot.plan.nsegs || slot.pending == 0) {
                disk_failed = true;
                if (outstanding_segments) --outstanding_segments;
                continue;
            }
            const auto& segment = slot.plan.segs[segment_index];
            const int completion_errno = completions[index].res < 0
                ? -completions[index].res
                : (static_cast<Size>(completions[index].res) >= segment.len ? 0 : EIO);
            tiers.note_device_read(segment.device, completion_errno);
            if (completion_errno != 0) {
                slot.failed = true;
                const std::size_t tier_index =
                    segment.tier == storage::Tier::ssd ? 0 : 1;
                if (slot.tier_errno[tier_index] == 0)
                    slot.tier_errno[tier_index] = completion_errno;
            }
            --slot.pending;
            --outstanding_segments;
            if (slot.pending == 0) finish_slot_read(slot);
        }
        return {};
    };

    if (auto filled = fill_slots(); !filled)
        failure = filled.error();
    if (!failure && !head.empty()) {
        if (auto accepted = sink(head.data(), head.size()); !accepted)
            failure = accepted.error();
    }

    while (!failure && !disk_failed && deliver_offset < snapshot->meta.size) {
        bool delivered = false;
        for (auto& slot : impl_->slots) {
            if (!slot.active || !slot.ready || slot.offset != deliver_offset) continue;
            if (slot.failed) {
                disk_failed = true;
                break;
            }
            if (auto accepted = sink(static_cast<const std::byte*>(slot.allocation),
                                     static_cast<std::size_t>(slot.length));
                !accepted) {
                failure = accepted.error();
                break;
            }
            // Callback return releases this exact buffer. Only now may the read-ahead queue reuse
            // it, which guarantees callbacks never observe memory being filled concurrently.
            deliver_offset += slot.length;
            slot.active = false;
            slot.ready = false;
            --active_slots;
            delivered = true;
            if (auto filled = fill_slots(); !filled) {
                failure = filled.error();
                break;
            }
            break;
        }
        if (failure || disk_failed || deliver_offset >= snapshot->meta.size) break;
        if (delivered) continue;
        if (auto reaped = reap_completions(); !reaped) {
            failure = reaped.error();
            break;
        }
    }

    // A callback can stop while later reads are outstanding. Drain every completion before the
    // snapshot closes its descriptors or the reader reuses/frees its buffers.
    while (outstanding_segments > 0) {
        if (auto reaped = reap_completions(); !reaped) {
            if (!failure) failure = reaped.error();
            break;
        }
    }
    if (disk_failed)
        (void)tiers.quarantine_object(digest, read_stream.generation());
    for (auto& slot : impl_->slots) {
        slot.active = false;
        slot.ready = false;
        slot.pending = 0;
    }
    if (failure) return std::unexpected(std::move(*failure));
    if (disk_failed)
        return err(Errc::io_error, "stream read failed; object quarantined");
    if (deliver_offset != snapshot->meta.size)
        return err(Errc::io_error, "read-ahead pipeline ended before the object");
    return result;
}

bool StoreReader::uses_io_uring() const noexcept {
    return impl_ && impl_->reactor.has_value();
}

Store::Store(std::shared_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}

Status Store::prepare_directory(const std::string& path) {
    return storage::prepare_pool_dir(path);
}

Result<Store> Store::open(StoreOptions options) {
    if (auto valid = validate_store_options(options); !valid)
        return std::unexpected(valid.error());
    if (options.heads_path) {
        auto marked = storage::has_marker(*options.heads_path);
        if (!marked) return std::unexpected(marked.error());
        if (!*marked)
            return err(Errc::invalid_argument,
                       "head catalog lacks .goblin-store-marker: " + *options.heads_path);
    }
    const auto prepare_pool = [&](const std::string& path) -> Status {
        if (!options.heads_path) return storage::wipe_pool_dir(path);
        auto marked = storage::has_marker(path);
        if (!marked) return std::unexpected(marked.error());
        if (!*marked)
            return err(Errc::invalid_argument,
                       "persistent pool lacks .goblin-store-marker: " + path);
        return {};
    };
    for (const auto& path : options.ssd.dirs)
        if (auto ready = prepare_pool(path); !ready)
            return std::unexpected(ready.error());
    for (const auto& path : options.hdd.dirs)
        if (auto ready = prepare_pool(path); !ready)
            return std::unexpected(ready.error());

    auto impl = std::make_shared<Impl>(std::move(options));
    auto tiers = storage::TierManager::open(
        impl->options.tiers, impl->options.memory, impl->options.eviction,
        impl->options.ssd, impl->options.hdd, impl->index,
        impl->options.read_chunk_bytes, impl->options.write_buffers,
        impl->options.direct_io, impl->options.access_score,
        impl->options.write_chunk_bytes, impl->options.max_object_size,
        impl->options.file_handle_cache, impl->options.heads_path);
    if (!tiers) return std::unexpected(tiers.error());
    impl->tiers.emplace(std::move(*tiers));
    return Store(std::move(impl));
}

Result<StoreWriter> Store::begin_put(std::string_view key, Size size, PutOptions options) {
    if (!impl_ || !impl_->tiers) return err(Errc::invalid_argument, "store is not open");
    auto handle = impl_->tiers->begin_store(crypto::hash_key(key), size, options.write_mode);
    if (!handle) return std::unexpected(handle.error());
    return StoreWriter(std::make_unique<StoreWriter::Impl>(
        impl_, std::move(*handle), size, options));
}

Status Store::put(std::string_view key, ByteView value, PutOptions options) {
    auto writer = begin_put(key, value.size(), options);
    if (!writer) return std::unexpected(writer.error());
    if (auto written = writer->write(value); !written) return written;
    auto committed = writer->commit();
    if (!committed) return std::unexpected(committed.error());
    return {};
}

Result<ObjectInfo> Store::info(std::string_view key) const {
    if (!impl_ || !impl_->tiers) return err(Errc::invalid_argument, "store is not open");
    const auto found = impl_->tiers->lookup_live(crypto::hash_key(key));
    if (!found) return err(Errc::not_found, "object not found");
    return public_info(*found);
}

bool Store::erase(std::string_view key) {
    return impl_ && impl_->tiers && impl_->tiers->remove(crypto::hash_key(key));
}

void Store::flush_all(std::uint32_t delay_seconds) {
    if (impl_ && impl_->tiers) impl_->tiers->flush_all(delay_seconds);
}

Result<StoreReader> Store::make_reader(Size chunk_bytes, unsigned io_uring_entries,
                                       unsigned in_flight_reads) const {
    if (!impl_ || !impl_->tiers) return err(Errc::invalid_argument, "store is not open");
    if (chunk_bytes == 0) chunk_bytes = impl_->options.read_chunk_bytes;
    if (chunk_bytes == 0 ||
        chunk_bytes > std::numeric_limits<std::size_t>::max() - (kDeviceBlock - 1))
        return err(Errc::invalid_argument, "reader chunk size is invalid");
    chunk_bytes = align_up(chunk_bytes, kDeviceBlock);
    if (in_flight_reads == 0)
        return err(Errc::invalid_argument, "reader in-flight depth must be at least one");
    if (io_uring_entries != 0 && in_flight_reads > io_uring_entries)
        return err(Errc::invalid_argument,
                   "reader in-flight depth cannot exceed io_uring entries");

    std::optional<core::Reactor> reactor;
    if (io_uring_entries != 0 && core::Reactor::available()) {
        auto created = core::Reactor::create(io_uring_entries);
        if (created) reactor.emplace(std::move(*created));
        // An installed liburing with a kernel/policy that rejects queue creation is a supported
        // deployment: the embedded reader falls back to aligned pread rather than failing open.
    }

    const unsigned usable_ring_entries = reactor ? io_uring_entries : 0;
    auto reader = std::make_unique<StoreReader::Impl>(
        impl_, chunk_bytes, in_flight_reads, usable_ring_entries, std::move(reactor));
    return StoreReader(std::move(reader));
}

} // namespace goblin
