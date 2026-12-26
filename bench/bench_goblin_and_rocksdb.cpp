// Sequential object-cache comparison: embedded Goblin Store versus ordinary RocksDB.
//
// The harness owns both databases' complete lifecycle. For each selected engine it creates an empty
// database, loads every key from --prefetch in file order, then replays --schedule one key at a
// time. Timed retrievals never overlap. The request clock stops before its result row is appended,
// so incremental disk-backed bookkeeping cannot enter TTFB or completion latency.

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/table.h>
#include <rocksdb/version.h>
#include <rocksdb/write_buffer_manager.h>

#include "goblin/store.hpp"

#include <fcntl.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {
namespace fs = std::filesystem;

constexpr std::uint64_t KiB = 1024;
constexpr std::uint64_t MiB = 1024 * KiB;
constexpr std::uint64_t GiB = 1024 * MiB;
constexpr std::size_t kCopyBuffer = 1 * MiB;
constexpr std::size_t kRocksdbMemtableBytes = 512 * MiB;
constexpr int kRocksdbMaxWriteBuffers = 8;
constexpr int kRocksdbMinWriteBuffersToMerge = 2;
constexpr int kRocksdbBackgroundJobs = 2;

#if defined(CLOCK_MONOTONIC_RAW)
constexpr clockid_t kBenchmarkClock = CLOCK_MONOTONIC_RAW;
constexpr std::string_view kBenchmarkClockName = "CLOCK_MONOTONIC_RAW";
#else
constexpr clockid_t kBenchmarkClock = CLOCK_MONOTONIC;
constexpr std::string_view kBenchmarkClockName = "CLOCK_MONOTONIC";
#endif

enum class IoMode { direct };
enum class SelectedCase { all, goblin, rocksdb };

std::string_view mode_name(IoMode) {
    return "direct";
}

std::string_view selected_case_name(SelectedCase selected) {
    switch (selected) {
        case SelectedCase::all: return "all";
        case SelectedCase::goblin: return "goblin";
        case SelectedCase::rocksdb: return "rocksdb";
    }
    return "unknown";
}

std::string rocksdb_version() {
    return std::to_string(ROCKSDB_MAJOR) + '.' + std::to_string(ROCKSDB_MINOR) + '.' +
           std::to_string(ROCKSDB_PATCH);
}

bool ends_with(std::string_view value, std::string_view suffix) {
    return value.size() >= suffix.size() &&
           value.substr(value.size() - suffix.size()) == suffix;
}

struct Args {
    fs::path data;
    fs::path scratch;
    fs::path prefetch;
    fs::path schedule;
    fs::path output;
    // Sized for the fixed corpus on an 8 GiB host while leaving room for the index, benchmark
    // catalog, filesystem metadata, descriptor cache, kernel, and daemons.
    std::uint64_t goblin_small_memory = 1120 * MiB;
    std::uint64_t goblin_large_memory = 4100 * MiB;
    std::uint64_t goblin_head_size = 16 * KiB;
    std::uint64_t goblin_read_chunk = 256 * KiB;
    std::uint64_t goblin_read_depth = 4;
    std::uint64_t goblin_file_handles = 256 * KiB;
    std::uint64_t goblin_population_workers = 4;
    std::uint64_t rocksdb_buffer = 5220 * MiB;
    SelectedCase selected_case = SelectedCase::all;
    bool keep_databases = false;
    bool drop_source_cache = true;
};

struct Object {
    std::string key;
    fs::path path;
    std::uint64_t bytes = 0;
};

struct ScheduledKey {
    std::size_t object_index = 0;
};

enum class ReadStatus { ok, missing, error };

std::string_view status_name(ReadStatus status) {
    switch (status) {
        case ReadStatus::ok: return "ok";
        case ReadStatus::missing: return "missing";
        case ReadStatus::error: return "error";
    }
    return "error";
}

struct ChunkLatency {
    std::uint64_t size_bytes = 0;
    std::uint64_t latency_ns = 0;
};

struct RunSummary {
    std::string engine;
    IoMode mode = IoMode::direct;
    std::uint64_t population_ns = 0;
    std::uint64_t population_ingest_ns = 0;
    std::uint64_t population_flush_ns = 0;
    std::uint64_t population_settle_ns = 0;
    std::uint64_t populated_objects = 0;
    std::uint64_t populated_bytes = 0;
    std::uint64_t read_ns = 0;
    std::uint64_t read_requests = 0;
    std::uint64_t read_bytes = 0;
};

std::uint64_t now_ns() {
    timespec value{};
    if (::clock_gettime(kBenchmarkClock, &value) != 0)
        throw std::runtime_error(std::string("clock_gettime: ") + std::strerror(errno));
    return static_cast<std::uint64_t>(value.tv_sec) * 1'000'000'000ULL +
           static_cast<std::uint64_t>(value.tv_nsec);
}

[[noreturn]] void usage(const char* argv0, std::string_view error = {}) {
    if (!error.empty()) std::cerr << "error: " << error << "\n\n";
    std::cerr
        << "usage: " << argv0
        << " --data DIR --scratch DIR --prefetch FILE --schedule FILE [options]\n"
        << "\n"
        << "Required inputs:\n"
        << "  --data DIR                    source tree to load (--source alias)\n"
        << "  --scratch DIR                 parent for disposable engine databases\n"
        << "  --prefetch FILE              keys to preload, one per line\n"
        << "  --schedule FILE               one relative key per line (--keys alias)\n"
        << "\n"
        << "Memory and execution:\n"
        << "  --goblin-small-memory SIZE    dedicated packed-object pool [1120M]\n"
        << "  --goblin-large-memory SIZE    fixed-head pool [4100M]\n"
        << "  --goblin-head-size SIZE       per-object resident head [16K]\n"
        << "  --goblin-read-chunk SIZE      aligned tail-read quantum [256K]\n"
        << "  --goblin-read-depth N         ordered read-ahead buffers [4]\n"
        << "  --goblin-file-handles N       read descriptor cache, power of two [262144]\n"
        << "  --goblin-population-workers N bounded concurrent source/store workers [4]\n"
        << "  --rocksdb-buffer SIZE         RocksDB write-buffer ceiling [5220M]\n"
        << "  --case CASE                   all|goblin|rocksdb [all]\n"
        << "\n"
        << "Artifacts and cleanup:\n"
        << "  --output DIR                  result directory [timestamped in cwd]\n"
        << "  --keep-databases              retain disposable database directories\n"
        << "  --keep-source-cache           do not POSIX_FADV_DONTNEED source files\n"
        << "  --help                        show this text\n"
        << "\n"
        << "SIZE accepts a decimal number and K, M, G, KiB, MiB, or GiB suffix. Goblin\n"
        << "pool sizes must resolve to a multiple of its 2 MiB x86 allocation block.\n";
    std::exit(error.empty() ? 0 : 2);
}

std::uint64_t parse_u64(std::string_view input, std::string_view option) {
    std::uint64_t value = 0;
    const auto [end, ec] =
        std::from_chars(input.data(), input.data() + input.size(), value);
    if (input.empty() || ec != std::errc{} || end != input.data() + input.size())
        throw std::runtime_error("invalid " + std::string(option) + ": " + std::string(input));
    return value;
}

std::uint64_t parse_size(std::string_view input, std::string_view option) {
    std::string lower(input);
    for (char& ch : lower) {
        if (ch >= 'A' && ch <= 'Z') ch = static_cast<char>(ch + ('a' - 'A'));
    }

    std::uint64_t multiplier = 1;
    auto remove_suffix = [&](std::string_view suffix, std::uint64_t value) {
        if (ends_with(lower, suffix)) {
            lower.resize(lower.size() - suffix.size());
            multiplier = value;
            return true;
        }
        return false;
    };
    if (!remove_suffix("gib", GiB) && !remove_suffix("mib", MiB) &&
        !remove_suffix("kib", KiB) && !remove_suffix("gb", GiB) &&
        !remove_suffix("mb", MiB) && !remove_suffix("kb", KiB) &&
        !remove_suffix("g", GiB) && !remove_suffix("m", MiB))
        (void)remove_suffix("k", KiB);

    double number = 0.0;
    const auto [end, ec] =
        std::from_chars(lower.data(), lower.data() + lower.size(), number,
                        std::chars_format::general);
    if (lower.empty() || ec != std::errc{} || end != lower.data() + lower.size() ||
        !std::isfinite(number) || number <= 0.0)
        throw std::runtime_error("invalid " + std::string(option) + ": " + std::string(input));
    const long double bytes = static_cast<long double>(number) * multiplier;
    if (bytes > static_cast<long double>(std::numeric_limits<std::uint64_t>::max()))
        throw std::runtime_error(std::string(option) + " is too large");
    return static_cast<std::uint64_t>(std::floor(bytes + 0.5L));
}

std::string timestamp_name() {
    const std::time_t current = std::time(nullptr);
    std::tm utc{};
    if (::gmtime_r(&current, &utc) == nullptr) return "goblin-rocksdb-results";
    std::array<char, 64> buffer{};
    if (std::strftime(buffer.data(), buffer.size(),
                      "goblin-rocksdb-%Y%m%dT%H%M%SZ", &utc) == 0)
        return "goblin-rocksdb-results";
    return buffer.data();
}

Args parse_args(int argc, char** argv) {
    Args args;
    for (int index = 1; index < argc; ++index) {
        const std::string_view option(argv[index]);
        auto next = [&]() -> std::string_view {
            if (++index >= argc) usage(argv[0], std::string(option) + " needs an argument");
            return argv[index];
        };
        if (option == "--data" || option == "--source") args.data = next();
        else if (option == "--scratch") args.scratch = next();
        else if (option == "--prefetch") args.prefetch = next();
        else if (option == "--schedule" || option == "--keys") args.schedule = next();
        else if (option == "--output") args.output = next();
        else if (option == "--goblin-small-memory")
            args.goblin_small_memory = parse_size(next(), option);
        else if (option == "--goblin-large-memory")
            args.goblin_large_memory = parse_size(next(), option);
        else if (option == "--goblin-head-size")
            args.goblin_head_size = parse_size(next(), option);
        else if (option == "--goblin-read-chunk")
            args.goblin_read_chunk = parse_size(next(), option);
        else if (option == "--goblin-read-depth")
            args.goblin_read_depth = parse_u64(next(), option);
        else if (option == "--goblin-file-handles")
            args.goblin_file_handles = parse_u64(next(), option);
        else if (option == "--goblin-population-workers")
            args.goblin_population_workers = parse_u64(next(), option);
        else if (option == "--rocksdb-buffer")
            args.rocksdb_buffer = parse_size(next(), option);
        else if (option == "--case") {
            const auto value = next();
            if (value == "all") args.selected_case = SelectedCase::all;
            else if (value == "goblin") args.selected_case = SelectedCase::goblin;
            else if (value == "rocksdb") args.selected_case = SelectedCase::rocksdb;
            else usage(argv[0], "--case must be all, goblin, or rocksdb");
        } else if (option == "--keep-databases") args.keep_databases = true;
        else if (option == "--keep-source-cache") args.drop_source_cache = false;
        else if (option == "--help" || option == "-h") usage(argv[0]);
        else usage(argv[0], "unknown option " + std::string(option));
    }

    if (args.data.empty()) usage(argv[0], "--data is required");
    if (args.scratch.empty()) usage(argv[0], "--scratch is required");
    if (args.prefetch.empty()) usage(argv[0], "--prefetch is required");
    if (args.schedule.empty()) usage(argv[0], "--schedule is required");
    if (args.output.empty()) args.output = fs::current_path() / timestamp_name();
    constexpr std::uint64_t block = 2 * MiB;
    if (args.goblin_small_memory % block != 0 || args.goblin_large_memory % block != 0)
        usage(argv[0], "Goblin memory pools must be multiples of 2 MiB on x86");
    if ((args.goblin_head_size & (args.goblin_head_size - 1)) != 0 ||
        args.goblin_head_size > block)
        usage(argv[0], "--goblin-head-size must be a power of two no larger than 2 MiB");
    if (args.goblin_read_chunk < 4 * KiB ||
        (args.goblin_read_chunk & (args.goblin_read_chunk - 1)) != 0)
        usage(argv[0], "--goblin-read-chunk must be a power of two at least 4 KiB");
    if (args.goblin_read_depth == 0 ||
        args.goblin_read_depth > std::numeric_limits<unsigned>::max())
        usage(argv[0], "--goblin-read-depth must be between 1 and UINT_MAX");
    if (args.goblin_file_handles == 0 ||
        (args.goblin_file_handles & (args.goblin_file_handles - 1)) != 0 ||
        args.goblin_file_handles > std::numeric_limits<unsigned>::max())
        usage(argv[0], "--goblin-file-handles must be a nonzero power of two fitting unsigned");
    if (args.goblin_population_workers == 0 || args.goblin_population_workers > 64)
        usage(argv[0], "--goblin-population-workers must be between 1 and 64");
    if (args.rocksdb_buffer > std::numeric_limits<std::size_t>::max())
        usage(argv[0], "--rocksdb-buffer does not fit size_t");
    return args;
}

void raise_file_descriptor_limit(std::uint64_t cache_capacity) {
    constexpr rlim_t overhead = 4096;
    if (cache_capacity > static_cast<std::uint64_t>(RLIM_INFINITY - overhead))
        throw std::runtime_error("Goblin file-handle cache is too large for RLIMIT_NOFILE");
    const rlim_t needed = static_cast<rlim_t>(cache_capacity) + overhead;
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0)
        throw std::runtime_error(std::string("getrlimit(RLIMIT_NOFILE): ") +
                                 std::strerror(errno));
    if (limit.rlim_cur >= needed || limit.rlim_cur == RLIM_INFINITY) return;
    if (limit.rlim_max != RLIM_INFINITY && limit.rlim_max < needed)
        throw std::runtime_error(
            "RLIMIT_NOFILE hard limit is too low for --goblin-file-handles; run `ulimit -n " +
            std::to_string(needed) + "` before the benchmark");
    limit.rlim_cur = needed;
    if (::setrlimit(RLIMIT_NOFILE, &limit) != 0)
        throw std::runtime_error(
            std::string("setrlimit(RLIMIT_NOFILE) failed: ") + std::strerror(errno) +
            "; run `ulimit -n " + std::to_string(needed) + "` before the benchmark");
}

bool path_prefix(const fs::path& parent, const fs::path& child) {
    auto left = parent.begin();
    auto right = child.begin();
    for (; left != parent.end() && right != child.end(); ++left, ++right) {
        if (*left != *right) return false;
    }
    return left == parent.end();
}

fs::path canonical_existing(const fs::path& path, std::string_view description) {
    std::error_code error;
    const fs::path result = fs::canonical(path, error);
    if (error)
        throw std::runtime_error("cannot resolve " + std::string(description) + " " +
                                 path.string() + ": " + error.message());
    return result;
}

std::string normalize_key(std::string key, std::size_t line = 0,
                          std::string_view list_name = "key list") {
    if (!key.empty() && key.back() == '\r') key.pop_back();
    while (!key.empty() && key.front() == '/') key.erase(key.begin());
    const std::string where = line == 0 ? std::string{} :
        " on " + std::string(list_name) + " line " + std::to_string(line);
    if (key.empty()) throw std::runtime_error("empty key" + where);
    if (key.size() > 250) throw std::runtime_error("key exceeds 250 bytes" + where + ": " + key);
    for (const unsigned char ch : key) {
        if (ch <= 0x20 || ch == 0x7f)
            throw std::runtime_error("key contains whitespace/control bytes" + where + ": " + key);
    }
    const fs::path as_path(key);
    if (as_path.is_absolute()) throw std::runtime_error("absolute key is not allowed" + where);
    for (const auto& component : as_path) {
        if (component == "..") throw std::runtime_error("key escapes --data" + where + ": " + key);
    }
    return as_path.lexically_normal().generic_string();
}

std::vector<Object> inventory(const fs::path& root) {
    std::vector<Object> objects;
    std::error_code error;
    fs::recursive_directory_iterator iterator(
        root, fs::directory_options::skip_permission_denied, error);
    const fs::recursive_directory_iterator end;
    while (!error && iterator != end) {
        const auto entry = *iterator;
        iterator.increment(error);
        std::error_code item_error;
        if (!entry.is_regular_file(item_error) || item_error) continue;
        const auto relative = fs::relative(entry.path(), root, item_error);
        if (item_error) throw std::runtime_error("cannot make source path relative");
        const auto size = entry.file_size(item_error);
        if (item_error)
            throw std::runtime_error("cannot stat " + entry.path().string() + ": " +
                                     item_error.message());
        objects.push_back({normalize_key(relative.generic_string()), entry.path(), size});
    }
    if (error) throw std::runtime_error("cannot walk --data: " + error.message());
    std::sort(objects.begin(), objects.end(), [](const Object& left, const Object& right) {
        return left.key < right.key;
    });
    for (std::size_t index = 1; index < objects.size(); ++index) {
        if (objects[index - 1].key == objects[index].key)
            throw std::runtime_error("duplicate normalized source key: " + objects[index].key);
    }
    if (objects.empty()) throw std::runtime_error("--data contains no regular files");
    return objects;
}

std::vector<ScheduledKey> load_key_list(const fs::path& path,
                                        const std::vector<Object>& objects,
                                        std::string_view list_name,
                                        bool reject_duplicates) {
    std::unordered_map<std::string, std::size_t> indexes;
    indexes.reserve(objects.size());
    for (std::size_t index = 0; index < objects.size(); ++index)
        indexes.emplace(objects[index].key, index);

    std::ifstream input(path);
    if (!input) throw std::runtime_error("cannot open schedule " + path.string());
    std::vector<ScheduledKey> result;
    std::vector<bool> selected;
    if (reject_duplicates) selected.resize(objects.size());
    std::string line;
    std::size_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty() || line.front() == '#') continue;
        std::string key = normalize_key(std::move(line), line_number, list_name);
        const auto found = indexes.find(key);
        if (found == indexes.end())
            throw std::runtime_error(std::string(list_name) +
                                     " key is absent from --data on line " +
                                     std::to_string(line_number) + ": " + key);
        if (reject_duplicates && selected[found->second])
            throw std::runtime_error("duplicate " + std::string(list_name) +
                                     " key on line " + std::to_string(line_number) + ": " + key);
        if (reject_duplicates) selected[found->second] = true;
        result.push_back({found->second});
    }
    if (result.empty())
        throw std::runtime_error("--" + std::string(list_name) + " has no keys");
    return result;
}

void validate_schedule_is_prefetched(const std::vector<ScheduledKey>& prefetch,
                                     const std::vector<ScheduledKey>& schedule,
                                     const std::vector<Object>& objects) {
    std::vector<bool> loaded(objects.size());
    for (const auto& entry : prefetch) loaded[entry.object_index] = true;
    for (const auto& entry : schedule) {
        if (!loaded[entry.object_index])
            throw std::runtime_error("scheduled key was not preloaded: " +
                                     objects[entry.object_index].key);
    }
}

std::uint64_t sum_bytes(const std::vector<Object>& objects) {
    std::uint64_t result = 0;
    for (const auto& object : objects) {
        if (object.bytes > std::numeric_limits<std::uint64_t>::max() - result)
            throw std::runtime_error("source byte count overflows uint64_t");
        result += object.bytes;
    }
    return result;
}

std::uint64_t sum_selected_bytes(const std::vector<Object>& objects,
                                 const std::vector<ScheduledKey>& selected) {
    std::uint64_t result = 0;
    for (const auto& entry : selected) {
        const std::uint64_t bytes = objects[entry.object_index].bytes;
        if (bytes > std::numeric_limits<std::uint64_t>::max() - result)
            throw std::runtime_error("selected source byte count overflows uint64_t");
        result += bytes;
    }
    return result;
}

struct GoblinResidentFootprint {
    std::uint64_t small_bytes = 0;
    std::uint64_t fixed_head_bytes = 0;
    std::uint64_t small_objects = 0;
    std::uint64_t fixed_head_objects = 0;
};

GoblinResidentFootprint goblin_resident_footprint(
    const std::vector<Object>& objects, const std::vector<ScheduledKey>& selected,
    std::uint64_t head_size) {
    GoblinResidentFootprint result;
    for (const auto& entry : selected) {
        const std::uint64_t bytes = objects[entry.object_index].bytes;
        if (bytes == 0) continue;
        if (bytes < head_size) {
            const std::uint64_t aligned = (bytes + 7) & ~std::uint64_t{7};
            if (aligned > std::numeric_limits<std::uint64_t>::max() - result.small_bytes)
                throw std::runtime_error("Goblin small-pool footprint overflows uint64_t");
            result.small_bytes += aligned;
            ++result.small_objects;
        } else {
            if (head_size >
                std::numeric_limits<std::uint64_t>::max() - result.fixed_head_bytes)
                throw std::runtime_error("Goblin fixed-head footprint overflows uint64_t");
            result.fixed_head_bytes += head_size;
            ++result.fixed_head_objects;
        }
    }
    return result;
}

void validate_goblin_resident_capacity(const Args& args,
                                       const GoblinResidentFootprint& footprint) {
    if (footprint.small_bytes > args.goblin_small_memory)
        throw std::runtime_error("prefetched RAM-only objects require " +
                                 std::to_string(footprint.small_bytes) +
                                 " small-pool bytes, exceeding --goblin-small-memory " +
                                 std::to_string(args.goblin_small_memory));
    if (footprint.fixed_head_bytes > args.goblin_large_memory)
        throw std::runtime_error("prefetched fixed heads require " +
                                 std::to_string(footprint.fixed_head_bytes) +
                                 " bytes, exceeding --goblin-large-memory " +
                                 std::to_string(args.goblin_large_memory));
}

std::uint64_t goblin_disk_object_count(const std::vector<Object>& objects,
                                       const std::vector<ScheduledKey>& selected,
                                       std::uint64_t head_size) {
    return static_cast<std::uint64_t>(std::count_if(
        selected.begin(), selected.end(), [&](const ScheduledKey& entry) {
            return objects[entry.object_index].bytes > head_size;
        }));
}

std::uint64_t largest_selected_object(const std::vector<Object>& objects,
                                      const std::vector<ScheduledKey>& selected) {
    std::uint64_t largest = 0;
    for (const auto& entry : selected)
        largest = std::max(largest, objects[entry.object_index].bytes);
    return largest;
}

void ensure_directory(const fs::path& path) {
    std::error_code error;
    fs::create_directories(path, error);
    if (error) throw std::runtime_error("cannot create " + path.string() + ": " + error.message());
}

void remove_database(const fs::path& path) {
    std::error_code error;
    fs::remove_all(path, error);
    if (error) throw std::runtime_error("cannot remove " + path.string() + ": " + error.message());
}

class FileDescriptor {
public:
    explicit FileDescriptor(int value = -1) : value_(value) {}
    FileDescriptor(const FileDescriptor&) = delete;
    FileDescriptor& operator=(const FileDescriptor&) = delete;
    FileDescriptor(FileDescriptor&& other) noexcept : value_(std::exchange(other.value_, -1)) {}
    ~FileDescriptor() { if (value_ >= 0) ::close(value_); }
    int get() const noexcept { return value_; }

private:
    int value_;
};

FileDescriptor open_source(const Object& object) {
    const int fd = ::open(object.path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        throw std::runtime_error("cannot open " + object.path.string() + ": " +
                                 std::strerror(errno));
    return FileDescriptor(fd);
}

void discard_source_cache(int fd, std::uint64_t size, bool enabled) {
#if defined(POSIX_FADV_DONTNEED)
    if (enabled) (void)::posix_fadvise(fd, 0, static_cast<off_t>(size), POSIX_FADV_DONTNEED);
#else
    (void)fd;
    (void)size;
    (void)enabled;
#endif
}

void discard_selected_source_cache(const std::vector<Object>& objects,
                                   const std::vector<ScheduledKey>& selected,
                                   bool enabled) {
    if (!enabled) return;
    for (const auto& entry : selected) {
        const auto& object = objects[entry.object_index];
        auto fd = open_source(object);
        discard_source_cache(fd.get(), object.bytes, true);
    }
}

std::string read_source(const Object& object, bool drop_cache) {
    if (object.bytes > std::string{}.max_size())
        throw std::runtime_error("object is too large to materialize for RocksDB: " + object.key);
    auto fd = open_source(object);
    std::string value(static_cast<std::size_t>(object.bytes), '\0');
    std::size_t offset = 0;
    while (offset < value.size()) {
        const ssize_t got = ::read(fd.get(), value.data() + offset, value.size() - offset);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) throw std::runtime_error("short read from " + object.path.string());
        offset += static_cast<std::size_t>(got);
    }
    discard_source_cache(fd.get(), object.bytes, drop_cache);
    return value;
}

[[noreturn]] void throw_goblin_error(std::string_view operation, const goblin::Error& error) {
    std::string message(operation);
    message += ": ";
    message += goblin::to_string(error.code);
    if (!error.detail.empty()) message += " (" + error.detail + ')';
    throw std::runtime_error(std::move(message));
}

void goblin_store_file(goblin::Store& store, const Object& object,
                       std::vector<std::byte>& copy_buffer, bool drop_cache) {
    auto pending = store.begin_put(object.key, object.bytes);
    if (!pending) throw_goblin_error("begin Goblin put for " + object.key, pending.error());
    auto source = open_source(object);
    std::uint64_t remaining = object.bytes;
    while (remaining != 0) {
        const std::size_t wanted = static_cast<std::size_t>(
            std::min<std::uint64_t>(remaining, copy_buffer.size()));
        ssize_t got = 0;
        do {
            got = ::read(source.get(), copy_buffer.data(), wanted);
        } while (got < 0 && errno == EINTR);
        if (got <= 0) throw std::runtime_error("short read from " + object.path.string());
        const auto written = pending->write(
            goblin::ByteView(copy_buffer.data(), static_cast<std::size_t>(got)));
        if (!written) throw_goblin_error("write Goblin value for " + object.key, written.error());
        remaining -= static_cast<std::uint64_t>(got);
    }
    discard_source_cache(source.get(), object.bytes, drop_cache);
    const auto committed = pending->commit();
    if (!committed) throw_goblin_error("commit Goblin value for " + object.key,
                                       committed.error());
}

void populate_goblin(goblin::Store& store, const std::vector<Object>& objects,
                     const std::vector<ScheduledKey>& prefetch,
                     unsigned worker_count, bool drop_cache) {
    std::atomic<std::size_t> next{0};
    std::atomic<std::size_t> completed{0};
    std::atomic<bool> stop{false};
    std::mutex error_mutex;
    std::mutex progress_mutex;
    std::exception_ptr first_error;

    const auto worker = [&] {
        try {
            std::vector<std::byte> copy_buffer(kCopyBuffer);
            while (!stop.load(std::memory_order_acquire)) {
                const std::size_t position =
                    next.fetch_add(1, std::memory_order_relaxed);
                if (position >= prefetch.size()) break;
                goblin_store_file(
                    store, objects[prefetch[position].object_index],
                    copy_buffer, drop_cache);
                const std::size_t count =
                    completed.fetch_add(1, std::memory_order_relaxed) + 1;
                if (count % 10000 == 0 || count == prefetch.size()) {
                    std::lock_guard<std::mutex> lock(progress_mutex);
                    std::cerr << "\r  Goblin loaded " << count << '/'
                              << prefetch.size() << std::flush;
                }
            }
        } catch (...) {
            stop.store(true, std::memory_order_release);
            std::lock_guard<std::mutex> lock(error_mutex);
            if (!first_error) first_error = std::current_exception();
        }
    };

    std::vector<std::thread> workers;
    workers.reserve(worker_count);
    try {
        for (unsigned index = 0; index < worker_count; ++index)
            workers.emplace_back(worker);
    } catch (...) {
        stop.store(true, std::memory_order_release);
        for (auto& thread : workers)
            if (thread.joinable()) thread.join();
        throw;
    }
    for (auto& thread : workers) thread.join();
    std::cerr << '\n';
    if (first_error) std::rethrow_exception(first_error);
    if (completed.load(std::memory_order_relaxed) != prefetch.size())
        throw std::runtime_error("Goblin population stopped before every object completed");
}

void append_read(std::ofstream& output, std::string_view engine, IoMode mode,
                 std::size_t sequence, const Object& request,
                 std::uint64_t returned_bytes, std::uint64_t time_to_first_byte_ns,
                 std::uint64_t time_to_end_ns,
                 const std::vector<ChunkLatency>& chunk_latencies,
                 ReadStatus status);

void append_phase(std::ofstream& output, std::string_view engine, IoMode mode,
                  std::string_view phase, std::uint64_t elapsed_ns,
                  std::uint64_t cumulative_ns, std::uint64_t objects,
                  std::uint64_t bytes);

RunSummary run_goblin(
    const Args& args, const std::vector<Object>& objects,
    const std::vector<ScheduledKey>& prefetch,
    const std::vector<ScheduledKey>& schedule,
    std::ofstream& reads, std::ofstream& phases) {
    constexpr IoMode mode = IoMode::direct;
    const fs::path database = args.scratch / "goblin";
    const fs::path ssd = database / "ssd";
    const fs::path heads = database / "heads";
    remove_database(database);
    const auto prepared_ssd = goblin::Store::prepare_directory(ssd.string());
    if (!prepared_ssd)
        throw_goblin_error("prepare Goblin SSD directory", prepared_ssd.error());
    const auto prepared_heads = goblin::Store::prepare_directory(heads.string());
    if (!prepared_heads)
        throw_goblin_error("prepare Goblin head directory", prepared_heads.error());
    discard_selected_source_cache(objects, prefetch, args.drop_source_cache);

    RunSummary summary{"goblin", mode};
    summary.populated_objects = prefetch.size();
    summary.populated_bytes = sum_selected_bytes(objects, prefetch);

    {
        goblin::StoreOptions options;
        options.ssd.dirs = {ssd.string()};
        options.heads_path = heads.string();
        options.tiers.ram_head = args.goblin_head_size;
        options.memory.total_bytes = args.goblin_large_memory;
        options.memory.small_total_bytes = args.goblin_small_memory;
        options.eviction.reclaim_interval_ms = 0;
        options.read_chunk_bytes = args.goblin_read_chunk;
        options.write_buffers =
            static_cast<unsigned>(args.goblin_population_workers);
        options.file_handle_cache = static_cast<unsigned>(args.goblin_file_handles);
        options.max_object_size = std::max<std::uint64_t>(
            1, largest_selected_object(objects, prefetch));
        options.direct_io = true;
        raise_file_descriptor_limit(args.goblin_file_handles);
        auto opened = goblin::Store::open(std::move(options));
        if (!opened) throw_goblin_error("open embedded Goblin store", opened.error());
        goblin::Store store = std::move(*opened);

        const std::uint64_t start = now_ns();
        populate_goblin(
            store, objects, prefetch,
            static_cast<unsigned>(args.goblin_population_workers),
            args.drop_source_cache);
        summary.population_ns = now_ns() - start;
        summary.population_ingest_ns = summary.population_ns;
        append_phase(phases, "goblin", mode, "population_ingest",
                     summary.population_ingest_ns, summary.population_ingest_ns,
                     summary.populated_objects, summary.populated_bytes);
        append_phase(phases, "goblin", mode, "population_complete",
                     summary.population_ns, summary.population_ns,
                     summary.populated_objects, summary.populated_bytes);

        constexpr std::uint64_t max_segments_per_chunk = 128;
        if (args.goblin_read_depth >
            std::numeric_limits<unsigned>::max() / max_segments_per_chunk)
            throw std::runtime_error("--goblin-read-depth is too large for io_uring");
        const auto ring_entries = static_cast<unsigned>(std::max<std::uint64_t>(
            512, args.goblin_read_depth * max_segments_per_chunk));
        auto made_reader = store.make_reader(
            args.goblin_read_chunk, ring_entries,
            static_cast<unsigned>(args.goblin_read_depth));
        if (!made_reader) throw_goblin_error("create embedded Goblin reader",
                                             made_reader.error());
        goblin::StoreReader reader = std::move(*made_reader);
        std::vector<ChunkLatency> chunk_latencies;
        const auto largest = largest_selected_object(objects, schedule);
        const auto largest_tail = largest > args.goblin_head_size
            ? largest - args.goblin_head_size
            : 0;
        chunk_latencies.reserve(static_cast<std::size_t>(
            1 + (largest_tail + args.goblin_read_chunk - 1) / args.goblin_read_chunk));
        for (std::size_t sequence = 0; sequence < schedule.size(); ++sequence) {
            const auto& scheduled = schedule[sequence];
            const auto& request = objects[scheduled.object_index];
            const std::uint64_t request_start = now_ns();
            std::uint64_t returned = 0;
            chunk_latencies.clear();
            auto streamed = reader.stream(
                request.key,
                [&](const std::byte*, std::size_t length) -> goblin::Status {
                    const std::uint64_t arrived = now_ns();
                    returned += length;
                    chunk_latencies.push_back(
                        {static_cast<std::uint64_t>(length), arrived - request_start});
                    return {};
                });
            const std::uint64_t completion = now_ns() - request_start;
            ReadStatus status = ReadStatus::ok;
            if (!streamed && streamed.error().code == goblin::Errc::not_found) {
                status = ReadStatus::missing;
            } else {
                if (!streamed)
                    throw_goblin_error("read embedded Goblin key " + request.key,
                                       streamed.error());
                if (returned != request.bytes || streamed->size != request.bytes)
                    throw std::runtime_error("Goblin value size mismatch for " + request.key);
            }
            const std::uint64_t time_to_first_byte =
                chunk_latencies.empty() ? completion : chunk_latencies.front().latency_ns;
            append_read(reads, "goblin", mode, sequence, request,
                        status == ReadStatus::ok ? returned : 0,
                        time_to_first_byte, completion, chunk_latencies, status);
            summary.read_ns += completion;
            ++summary.read_requests;
            if (status == ReadStatus::ok) summary.read_bytes += returned;
            if ((sequence + 1) % 100000 == 0 || sequence + 1 == schedule.size())
                std::cerr << "\r  Goblin read " << sequence + 1
                          << '/' << schedule.size() << std::flush;
        }
        std::cerr << '\n';
    }
    if (!args.keep_databases) remove_database(database);
    return summary;
}

void rocksdb_check(const rocksdb::Status& status, std::string_view operation) {
    if (!status.ok())
        throw std::runtime_error(std::string(operation) + ": " + status.ToString());
}

RunSummary run_rocksdb(
    const Args& args, const std::vector<Object>& objects,
    const std::vector<ScheduledKey>& prefetch,
    const std::vector<ScheduledKey>& schedule,
    std::ofstream& reads, std::ofstream& phases) {
    constexpr IoMode mode = IoMode::direct;
    const fs::path database = args.scratch / "rocksdb";
    remove_database(database);
    discard_selected_source_cache(objects, prefetch, args.drop_source_cache);

    rocksdb::BlockBasedTableOptions table_options;
    table_options.no_block_cache = true;

    rocksdb::Options options;
    options.create_if_missing = true;
    options.compression = rocksdb::kNoCompression;
    options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));
    options.write_buffer_manager = std::make_shared<rocksdb::WriteBufferManager>(
        static_cast<std::size_t>(args.rocksdb_buffer), std::shared_ptr<rocksdb::Cache>{}, true);
    options.db_write_buffer_size = 0;
    options.write_buffer_size = kRocksdbMemtableBytes;
    options.max_write_buffer_number = kRocksdbMaxWriteBuffers;
    options.min_write_buffer_number_to_merge = kRocksdbMinWriteBuffersToMerge;
    options.max_background_jobs = kRocksdbBackgroundJobs;
    options.use_direct_reads = true;
    options.use_direct_io_for_flush_and_compaction = true;
    options.allow_mmap_reads = false;
    options.max_open_files = 4096;

    std::unique_ptr<rocksdb::DB> db;
#if ROCKSDB_MAJOR >= 11
    rocksdb_check(rocksdb::DB::Open(options, database.string(), &db), "open RocksDB");
#else
    rocksdb::DB* raw = nullptr;
    rocksdb_check(rocksdb::DB::Open(options, database.string(), &raw), "open RocksDB");
    db.reset(raw);
#endif

    RunSummary summary{"rocksdb", mode};
    summary.populated_objects = prefetch.size();
    summary.populated_bytes = sum_selected_bytes(objects, prefetch);
    rocksdb::WriteOptions write;
    write.disableWAL = true; // both products are populated as disposable caches, not durable DBs
    rocksdb::FlushOptions flush;
    flush.wait = true;
    const std::uint64_t ingest_start = now_ns();
    for (std::size_t index = 0; index < prefetch.size(); ++index) {
        const auto& object = objects[prefetch[index].object_index];
        std::string value = read_source(object, args.drop_source_cache);
        rocksdb_check(db->Put(write, object.key, value), "populate RocksDB key " + object.key);
        if ((index + 1) % 10000 == 0 || index + 1 == prefetch.size())
            std::cerr << "\r  RocksDB direct loaded " << index + 1
                      << '/' << prefetch.size() << std::flush;
    }
    std::cerr << '\n';
    summary.population_ingest_ns = now_ns() - ingest_start;
    append_phase(phases, "rocksdb", mode, "population_ingest",
                 summary.population_ingest_ns, summary.population_ingest_ns,
                 summary.populated_objects, summary.populated_bytes);

    const std::uint64_t flush_start = now_ns();
    rocksdb_check(db->Flush(flush), "flush populated RocksDB");
    summary.population_flush_ns = now_ns() - flush_start;
    append_phase(phases, "rocksdb", mode, "population_flush",
                 summary.population_flush_ns,
                 summary.population_ingest_ns + summary.population_flush_ns,
                 summary.populated_objects, summary.populated_bytes);

    std::cerr << "  RocksDB settling background compaction ..." << std::flush;
    const std::uint64_t settle_start = now_ns();
#if ROCKSDB_MAJOR >= 8
    rocksdb::WaitForCompactOptions wait;
    wait.wait_for_purge = true;
    rocksdb_check(db->WaitForCompact(wait), "wait for populated RocksDB");
#else
    rocksdb_check(db->PauseBackgroundWork(), "quiesce populated RocksDB");
#endif
    summary.population_settle_ns = now_ns() - settle_start;
    summary.population_ns = summary.population_ingest_ns +
                            summary.population_flush_ns +
                            summary.population_settle_ns;
    append_phase(phases, "rocksdb", mode, "population_settle",
                 summary.population_settle_ns, summary.population_ns,
                 summary.populated_objects, summary.populated_bytes);
    append_phase(phases, "rocksdb", mode, "population_complete",
                 summary.population_ns, summary.population_ns,
                 summary.populated_objects, summary.populated_bytes);
    std::cerr << " done\n";

    rocksdb::ReadOptions read;
    read.fill_cache = false;
    std::string value;
    std::vector<ChunkLatency> chunk_latencies;
    chunk_latencies.reserve(1);
    for (std::size_t sequence = 0; sequence < schedule.size(); ++sequence) {
        const auto& scheduled = schedule[sequence];
        const auto& request = objects[scheduled.object_index];
        value.clear();
        chunk_latencies.clear();
        const std::uint64_t start = now_ns();
        const rocksdb::Status status = db->Get(read, request.key, &value);
        const std::uint64_t completion = now_ns() - start;
        // DB::Get is synchronous: no part of the value is observable until the call returns.
        // RocksDB's first-byte and complete-value measurements are therefore identical.
        ReadStatus result = ReadStatus::ok;
        if (status.IsNotFound()) {
            result = ReadStatus::missing;
        } else {
            rocksdb_check(status, "read RocksDB key " + request.key);
            if (value.size() != request.bytes)
                throw std::runtime_error("RocksDB value size mismatch for " + request.key);
            summary.read_bytes += value.size();
            chunk_latencies.push_back(
                {static_cast<std::uint64_t>(value.size()), completion});
        }
        append_read(reads, "rocksdb", mode, sequence, request,
                    result == ReadStatus::ok ? value.size() : 0,
                    completion, completion, chunk_latencies, result);
        summary.read_ns += completion;
        ++summary.read_requests;
        if ((sequence + 1) % 100000 == 0 || sequence + 1 == schedule.size())
            std::cerr << "\r  RocksDB read " << sequence + 1
                      << '/' << schedule.size() << std::flush;
    }
    std::cerr << '\n';

#if ROCKSDB_MAJOR < 8
    rocksdb_check(db->ContinueBackgroundWork(), "resume RocksDB background work");
#endif
    db.reset();
    if (!args.keep_databases) remove_database(database);
    return summary;
}

std::string csv_quote(std::string_view input) {
    std::string result;
    result.reserve(input.size() + 2);
    result.push_back('"');
    for (const char ch : input) {
        if (ch == '"') result.push_back('"');
        result.push_back(ch);
    }
    result.push_back('"');
    return result;
}

void append_read(std::ofstream& output, std::string_view engine, IoMode mode,
                 std::size_t sequence, const Object& request,
                 std::uint64_t returned_bytes, std::uint64_t time_to_first_byte_ns,
                 std::uint64_t time_to_end_ns,
                 const std::vector<ChunkLatency>& chunk_latencies,
                 ReadStatus status) {
    output << engine << ',' << mode_name(mode) << ',' << sequence << ','
           << csv_quote(request.key) << ',' << request.bytes << ','
           << returned_bytes << ',' << time_to_first_byte_ns << ','
           << time_to_end_ns << ',';
    for (std::size_t chunk = 0; chunk < chunk_latencies.size(); ++chunk) {
        if (chunk != 0) output << ';';
        output << chunk_latencies[chunk].size_bytes << ':'
               << chunk_latencies[chunk].latency_ns;
    }
    output << ',' << status_name(status) << '\n';
    output.flush();
    if (!output) throw std::runtime_error("failed writing reads.csv");
}

void append_phase(std::ofstream& output, std::string_view engine, IoMode mode,
                  std::string_view phase, std::uint64_t elapsed_ns,
                  std::uint64_t cumulative_ns, std::uint64_t objects,
                  std::uint64_t bytes) {
    output << engine << ',' << mode_name(mode) << ',' << phase << ','
           << elapsed_ns << ',' << cumulative_ns << ',' << objects << ','
           << bytes << '\n';
    output.flush();
    if (!output) throw std::runtime_error("failed writing phases.csv");
}

void settle_output_file(const fs::path& path) {
    const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    if (fd < 0)
        throw std::runtime_error("cannot reopen result " + path.string() + ": " +
                                 std::strerror(errno));
    if (::fsync(fd) != 0) {
        const int saved = errno;
        ::close(fd);
        throw std::runtime_error("cannot sync result " + path.string() + ": " +
                                 std::strerror(saved));
    }
#if defined(POSIX_FADV_DONTNEED)
    (void)::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
#endif
    ::close(fd);
}

void append_summary(std::ofstream& output, const RunSummary& summary) {
    output << summary.engine << ',' << mode_name(summary.mode) << ','
           << summary.population_ns << ',' << summary.population_ingest_ns << ','
           << summary.population_flush_ns << ',' << summary.population_settle_ns << ','
           << summary.populated_objects << ',' << summary.populated_bytes << ','
           << summary.read_ns << ','
           << summary.read_requests << ',' << summary.read_bytes << '\n';
    output.flush();
    if (!output) throw std::runtime_error("failed writing summary.csv");
}

void write_metadata(const Args& args, const std::vector<Object>& objects,
                    const std::vector<ScheduledKey>& prefetch,
                    const std::vector<ScheduledKey>& schedule,
                    const GoblinResidentFootprint& footprint) {
    std::ofstream output(args.output / "metadata.txt");
    if (!output) throw std::runtime_error("cannot create metadata.txt");
    output << "benchmark=bench_goblin_and_rocksdb\n"
           << "selected_case=" << selected_case_name(args.selected_case) << '\n'
           << "clock=" << kBenchmarkClockName << '\n'
           << "data=" << args.data.string() << '\n'
           << "scratch=" << args.scratch.string() << '\n'
           << "prefetch=" << args.prefetch.string() << '\n'
           << "schedule=" << args.schedule.string() << '\n'
           << "goblin_interface=embedded_cpp\n"
           << "goblin_network_protocol=none\n"
           << "goblin_read_api=incremental_chunk_callback\n"
           << "goblin_whole_object_materialization=false\n"
           << "result_logging=one_buffered_csv_flush_after_each_timed_request\n"
           << "read_phase_ns=sum_of_timed_storage_calls_excluding_result_logging\n"
           << "goblin_small_memory_bytes=" << args.goblin_small_memory << '\n'
           << "goblin_large_memory_bytes=" << args.goblin_large_memory << '\n'
           << "goblin_head_size_bytes=" << args.goblin_head_size << '\n'
           << "goblin_read_chunk_bytes=" << args.goblin_read_chunk << '\n'
           << "goblin_read_depth=" << args.goblin_read_depth << '\n'
           << "goblin_file_handle_cache=" << args.goblin_file_handles << '\n'
           << "goblin_population_workers=" << args.goblin_population_workers << '\n'
           << "goblin_population_pipeline=bounded_one_object_per_worker\n"
           << "goblin_persistent_heads=true\n"
           << "goblin_heads_directory=" << (args.scratch / "goblin" / "heads").string() << '\n'
           << "goblin_ssd_directory=" << (args.scratch / "goblin" / "ssd").string() << '\n'
           << "goblin_heads_and_ssd_directories_are_distinct=true\n"
           << "goblin_reopen_before_reads=false\n"
           << "goblin_small_footprint_bytes=" << footprint.small_bytes << '\n'
           << "goblin_small_objects=" << footprint.small_objects << '\n'
           << "goblin_fixed_head_footprint_bytes=" << footprint.fixed_head_bytes << '\n'
           << "goblin_fixed_head_objects=" << footprint.fixed_head_objects << '\n'
           << "goblin_disk_objects="
           << goblin_disk_object_count(objects, prefetch, args.goblin_head_size) << '\n'
           << "rocksdb_write_buffer_bytes=" << args.rocksdb_buffer << '\n'
           << "rocksdb_blob_files=false\n"
           << "rocksdb_block_cache=false\n"
           << "rocksdb_prepare_for_bulk_load=false\n"
           << "rocksdb_automatic_leveled_compaction=true\n"
           << "rocksdb_write_buffer_manager=true\n"
           << "rocksdb_write_buffer_manager_allow_stall=true\n"
           << "rocksdb_memtable_bytes=" << kRocksdbMemtableBytes << '\n'
           << "rocksdb_flush_after_each_put=false\n"
           << "rocksdb_final_flush=true\n"
           << "rocksdb_final_compact_range=false\n"
           << "rocksdb_wait_for_compact="
#if ROCKSDB_MAJOR >= 8
           << "true\n"
#else
           << "false\n"
#endif
           << "rocksdb_max_write_buffer_number=" << kRocksdbMaxWriteBuffers << '\n'
           << "rocksdb_min_write_buffer_number_to_merge="
           << kRocksdbMinWriteBuffersToMerge << '\n'
           << "rocksdb_max_background_jobs=" << kRocksdbBackgroundJobs << '\n'
           << "rocksdb_max_open_files=4096\n"
           << "rocksdb_wal=false\n"
           << "rocksdb_compression=false\n"
           << "rocksdb_use_direct_reads=true\n"
           << "rocksdb_use_direct_io_for_flush_and_compaction=true\n"
           << "largest_prefetched_object_bytes="
           << largest_selected_object(objects, prefetch) << '\n'
           << "rocksdb_version=" << rocksdb_version() << '\n'
           << "rocksdb_background_work_during_reads=settled_before_reads\n"
           << "source_objects=" << objects.size() << '\n'
           << "source_bytes=" << sum_bytes(objects) << '\n'
           << "prefetched_objects=" << prefetch.size() << '\n'
           << "prefetched_bytes=" << sum_selected_bytes(objects, prefetch) << '\n'
           << "scheduled_requests=" << schedule.size() << '\n'
           << "source_cache_advice="
           << (args.drop_source_cache
                   ? "POSIX_FADV_DONTNEED before each population and after every source read"
                   : "retained") << '\n';
}

void print_summary(const RunSummary& summary) {
    const double population_seconds = static_cast<double>(summary.population_ns) / 1e9;
    const double read_seconds = static_cast<double>(summary.read_ns) / 1e9;
    const double population_mib = static_cast<double>(summary.populated_bytes) / MiB;
    const double read_mib = static_cast<double>(summary.read_bytes) / MiB;
    std::cerr << "  " << summary.engine << ' ' << mode_name(summary.mode)
              << ": populated " << summary.populated_objects << " objects in "
              << population_seconds << " s ("
              << (population_seconds == 0.0 ? 0.0 : population_mib / population_seconds)
              << " MiB/s); read " << summary.read_requests << " requests in "
              << read_seconds << " s ("
              << (read_seconds == 0.0 ? 0.0 : read_mib / read_seconds) << " MiB/s)\n";
}

} // namespace

int main(int argc, char** argv) {
    try {
        Args args = parse_args(argc, argv);
        args.data = canonical_existing(args.data, "--data");
        args.prefetch = canonical_existing(args.prefetch, "--prefetch");
        args.schedule = canonical_existing(args.schedule, "--schedule");
        ensure_directory(args.scratch);
        args.scratch = canonical_existing(args.scratch, "--scratch");
        ensure_directory(args.output);
        args.output = canonical_existing(args.output, "--output");
        if (!fs::is_directory(args.data)) throw std::runtime_error("--data is not a directory");
        if (!fs::is_regular_file(args.prefetch))
            throw std::runtime_error("--prefetch is not a regular file");
        if (!fs::is_regular_file(args.schedule))
            throw std::runtime_error("--schedule is not a regular file");
        if (path_prefix(args.data, args.scratch) || path_prefix(args.scratch, args.data))
            throw std::runtime_error("--data and --scratch must not contain one another");
        if (path_prefix(args.data, args.output) || path_prefix(args.output, args.data) ||
            path_prefix(args.scratch, args.output) || path_prefix(args.output, args.scratch))
            throw std::runtime_error(
                "--output must be separate from both --data and --scratch");

        // Clear every selected engine up front. In an all-engine run this prevents a stale,
        // half-populated database from consuming scratch capacity while the other engine runs.
        if (args.selected_case == SelectedCase::all ||
            args.selected_case == SelectedCase::goblin)
            remove_database(args.scratch / "goblin");
        if (args.selected_case == SelectedCase::all ||
            args.selected_case == SelectedCase::rocksdb)
            remove_database(args.scratch / "rocksdb");

        std::cerr << "Inventorying " << args.data << " ...\n";
        const auto objects = inventory(args.data);
        const auto prefetch = load_key_list(args.prefetch, objects, "prefetch", true);
        const auto schedule = load_key_list(args.schedule, objects, "schedule", false);
        validate_schedule_is_prefetched(prefetch, schedule, objects);
        const auto footprint =
            goblin_resident_footprint(objects, prefetch, args.goblin_head_size);
        if (args.selected_case != SelectedCase::rocksdb)
            validate_goblin_resident_capacity(args, footprint);
        const auto goblin_disk_objects =
            goblin_disk_object_count(objects, prefetch, args.goblin_head_size);
        if ((args.selected_case == SelectedCase::all ||
             args.selected_case == SelectedCase::goblin) &&
            args.goblin_file_handles < goblin_disk_objects)
            throw std::runtime_error(
                "--goblin-file-handles is smaller than the " +
                std::to_string(goblin_disk_objects) +
                " disk-backed prefetched objects; choose the next power of two to avoid churn");
        std::cerr << "Found " << objects.size() << " objects (" << sum_bytes(objects)
                  << " bytes); prefetch has " << prefetch.size() << " objects ("
                  << sum_selected_bytes(objects, prefetch) << " bytes); schedule has "
                  << schedule.size() << " reads.\n"
                  << "Goblin resident footprint: " << footprint.small_bytes
                  << " small-pool bytes and " << footprint.fixed_head_bytes
                  << " fixed-head bytes at " << args.goblin_head_size << " bytes/head.\n"
                  << "Results: " << args.output << '\n';
        write_metadata(args, objects, prefetch, schedule, footprint);

        std::ofstream reads(args.output / "reads.csv");
        std::ofstream phases(args.output / "phases.csv");
        std::ofstream summaries(args.output / "summary.csv");
        if (!reads || !phases || !summaries)
            throw std::runtime_error("cannot create result CSV files");
        reads << "engine,io_mode,sequence,key,expected_bytes,returned_bytes,"
                 "time_to_first_byte_ns,time_to_end_ns,chunk_latencies,status\n";
        phases << "engine,io_mode,phase,elapsed_ns,cumulative_ns,objects,bytes\n";
        summaries << "engine,io_mode,population_ns,population_ingest_ns,"
                     "population_flush_ns,population_settle_ns,populated_objects,"
                     "populated_bytes,read_phase_ns,read_requests,read_bytes\n";
        reads.flush();
        phases.flush();
        summaries.flush();
        if (!reads || !phases || !summaries)
            throw std::runtime_error("cannot initialize result CSV files");

        if (args.selected_case == SelectedCase::all ||
            args.selected_case == SelectedCase::goblin) {
            std::cerr << "\n=== Goblin Store (O_DIRECT) ===\n";
            auto goblin_summary =
                run_goblin(args, objects, prefetch, schedule, reads, phases);
            append_summary(summaries, goblin_summary);
            settle_output_file(args.output / "reads.csv");
            settle_output_file(args.output / "phases.csv");
            settle_output_file(args.output / "summary.csv");
            print_summary(goblin_summary);
        }

        if (args.selected_case == SelectedCase::all ||
            args.selected_case == SelectedCase::rocksdb) {
            std::cerr << "\n=== RocksDB (direct I/O, no block cache) ===\n";
            auto rocks_summary =
                run_rocksdb(args, objects, prefetch, schedule, reads, phases);
            append_summary(summaries, rocks_summary);
            settle_output_file(args.output / "reads.csv");
            settle_output_file(args.output / "phases.csv");
            settle_output_file(args.output / "summary.csv");
            print_summary(rocks_summary);
        }

        std::cerr << "\nComplete. Artifacts: " << args.output << '\n';
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "benchmark failed: " << error.what() << '\n';
        return 1;
    }
}
