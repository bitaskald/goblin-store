#include "mini_test.hpp"

#include "goblin/store.hpp"

#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using namespace goblin;

TEST("embedded store: streaming writer and head-first reader round-trip without networking") {
    const fs::path base = fs::temp_directory_path() /
        ("goblin-embedded-" + std::to_string(::getpid()));
    const fs::path disk = base / "disk";
    fs::remove_all(base);
    CHECK(Store::prepare_directory(disk.string()).has_value());

    StoreOptions options;
    options.ssd.dirs = {disk.string()};
    options.ssd.stripe_unit = 4 * KiB;
    options.tiers.ram_head = 4 * KiB;
    options.tiers.ssd_prefix = 64 * KiB;
    // Keep this API test on the platform's default HugeTLB geometry. Arm/Apple builds use a
    // larger geometry than x86 even when the test disables actual huge-page allocation.
    options.memory.total_bytes = options.memory.block_bytes;
    options.memory.lock_memory = false;
    options.memory.use_hugepages = false;
    options.read_chunk_bytes = 8 * KiB;
    options.write_chunk_bytes = 8 * KiB;
    options.write_buffers = 2;
    options.direct_io = false;

    auto opened = Store::open(options);
    CHECK(opened.has_value());
    if (!opened) {
        std::println("    (open failed: {}: {})",
                     to_string(opened.error().code), opened.error().detail);
        fs::remove_all(base);
        return;
    }
    Store store = std::move(*opened);

    std::vector<std::byte> expected(37 * KiB);
    for (std::size_t i = 0; i < expected.size(); ++i)
        expected[i] = static_cast<std::byte>((i * 29 + 7) & 0xff);
    auto writer = store.begin_put("large", expected.size(), PutOptions{.flags = 42});
    CHECK(writer.has_value());
    if (writer) {
        CHECK(writer->write(ByteView(expected.data(), 3 * KiB)).has_value());
        CHECK(writer->write(ByteView(expected.data() + 3 * KiB,
                                    expected.size() - 3 * KiB)).has_value());
        auto committed = writer->commit();
        CHECK(committed.has_value());
        if (committed) {
            CHECK_EQ(committed->size, Size(expected.size()));
            CHECK_EQ(committed->flags, std::uint32_t(42));
        }
    }

    auto reader = store.make_reader();
    CHECK(reader.has_value());
    if (reader) {
        std::vector<std::byte> actual;
        std::vector<std::size_t> chunks;
        std::vector<const std::byte*> chunk_addresses;
        const auto calling_thread = std::this_thread::get_id();
        auto streamed = reader->stream("large",
                                       [&](const std::byte* data, std::size_t length) -> Status {
            const ByteView piece(data, length);
            CHECK(std::this_thread::get_id() == calling_thread);
            chunks.push_back(piece.size());
            chunk_addresses.push_back(data);
            actual.insert(actual.end(), piece.begin(), piece.end());
            return {};
        });
        CHECK(streamed.has_value());
        CHECK(!chunks.empty());
        if (!chunks.empty()) CHECK_EQ(chunks.front(), std::size_t(4 * KiB));
        for (std::size_t i = 1; i < chunks.size(); ++i)
            CHECK(chunks[i] <= std::size_t(8 * KiB));
        if (reader->uses_io_uring() && chunk_addresses.size() >= 6) {
            // The first pointer is the pinned RAM head. The first four disk blocks occupy four
            // distinct read-ahead slots; the fifth may reuse slot zero only after its callback
            // returned.
            for (std::size_t left = 1; left <= 4; ++left)
                for (std::size_t right = left + 1; right <= 4; ++right)
                    CHECK(chunk_addresses[left] != chunk_addresses[right]);
            CHECK(chunk_addresses[5] == chunk_addresses[1]);
        }
        CHECK(actual == expected);
        if (streamed) {
            CHECK_EQ(streamed->size, expected.size());
            CHECK_EQ(streamed->flags, std::uint32_t(42));
        }

        std::vector<std::byte> small(1 * KiB, std::byte{0x5a});
        CHECK(store.put("small", ByteView(small.data(), small.size())).has_value());
        std::size_t small_callbacks = 0;
        auto small_streamed = reader->stream(
            "small", [&](const std::byte* data, std::size_t length) -> Status {
            const ByteView piece(data, length);
            ++small_callbacks;
            CHECK(piece.size() == small.size());
            CHECK(std::equal(piece.begin(), piece.end(), small.begin()));
            return {};
        });
        CHECK(small_streamed.has_value());
        CHECK_EQ(small_callbacks, std::size_t(1));

        std::vector<std::byte> larger(75 * KiB + 17);
        for (std::size_t i = 0; i < larger.size(); ++i)
            larger[i] = static_cast<std::byte>((i * 11 + 3) & 0xff);
        CHECK(store.put("larger", ByteView(larger.data(), larger.size())).has_value());
        std::size_t offset = 0;
        auto larger_streamed = reader->stream(
            "larger", [&](const std::byte* data, std::size_t length) -> Status {
            const ByteView piece(data, length);
            CHECK(piece.size() <= std::size_t(8 * KiB));
            CHECK(offset + piece.size() <= larger.size());
            if (offset + piece.size() <= larger.size())
                CHECK(std::equal(piece.begin(), piece.end(), larger.begin() + offset));
            offset += piece.size();
            return {};
        });
        CHECK(larger_streamed.has_value());
        CHECK_EQ(offset, larger.size());

        std::size_t stopped_after = 0;
        auto stopped = reader->stream(
            "large", [&](const std::byte*, std::size_t length) -> Status {
            stopped_after += length;
            return err(Errc::would_block, "consumer backpressure");
        });
        CHECK(!stopped.has_value());
        if (!stopped) CHECK_EQ(stopped.error().code, Errc::would_block);
        CHECK(stopped_after > 0);
        CHECK(stopped_after <= std::size_t(8 * KiB));

        bool missing_called = false;
        auto missing = reader->stream("missing", [&](const std::byte*, std::size_t) -> Status {
            missing_called = true;
            return {};
        });
        CHECK(!missing.has_value());
        if (!missing) CHECK_EQ(missing.error().code, Errc::not_found);
        CHECK(!missing_called);
    }

    CHECK(store.erase("large"));
    CHECK(!store.info("large").has_value());
    fs::remove_all(base);
}

TEST("embedded store: heads_path preserves values across open") {
    const fs::path base = fs::temp_directory_path() /
        ("goblin-embedded-persistent-" + std::to_string(::getpid()));
    const fs::path disk = base / "disk";
    const fs::path heads = base / "heads";
    fs::remove_all(base);
    CHECK(Store::prepare_directory(disk.string()).has_value());
    CHECK(Store::prepare_directory(heads.string()).has_value());

    const auto options = [&] {
        StoreOptions configured;
        configured.ssd.dirs = {disk.string()};
        configured.ssd.stripe_unit = 4 * KiB;
        configured.heads_path = heads.string();
        configured.tiers.ram_head = 4 * KiB;
        configured.tiers.ssd_prefix = 64 * KiB;
        configured.memory.total_bytes = 2 * kDefaultMemoryBlock;
        configured.memory.block_bytes = kDefaultMemoryBlock;
        configured.memory.lock_memory = false;
        configured.memory.use_hugepages = false;
        configured.read_chunk_bytes = 8 * KiB;
        configured.write_chunk_bytes = 8 * KiB;
        configured.write_buffers = 2;
        configured.direct_io = false;
        return configured;
    };

    std::vector<std::byte> expected(23 * KiB + 19);
    for (std::size_t i = 0; i < expected.size(); ++i)
        expected[i] = static_cast<std::byte>((i * 17 + 9) & 0xff);
    {
        auto opened = Store::open(options());
        CHECK(opened.has_value());
        if (!opened) {
            fs::remove_all(base);
            return;
        }
        CHECK(opened->put("survives-restart",
                          ByteView(expected.data(), expected.size())).has_value());
    }
    {
        auto opened = Store::open(options());
        CHECK(opened.has_value());
        if (!opened) {
            fs::remove_all(base);
            return;
        }
        const auto info = opened->info("survives-restart");
        CHECK(info.has_value());
        if (info) CHECK_EQ(info->size, expected.size());
        auto reader = opened->make_reader();
        CHECK(reader.has_value());
        if (reader) {
            std::vector<std::byte> actual;
            const auto streamed = reader->stream(
                "survives-restart",
                [&](const std::byte* data, std::size_t length) -> Status {
                    actual.insert(actual.end(), data, data + length);
                    return {};
                });
            CHECK(streamed.has_value());
            CHECK(actual == expected);
        }
        CHECK(opened->erase("survives-restart"));
    }
    {
        auto opened = Store::open(options());
        CHECK(opened.has_value());
        if (opened) CHECK(!opened->info("survives-restart").has_value());
    }
    fs::remove_all(base);
}
