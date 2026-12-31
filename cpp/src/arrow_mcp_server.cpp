// A federated Arrow MCP server: SQL through ADBC and dataset scans over object storage, answered with handles.
//
// MCP is the control channel, in ordinary JSON over stdio, in the stateless 2026-07-28 protocol and in the
// 2025 handshake. A tool answers with a summary and a handle. The rows wait in sealed shared memory or
// behind an Arrow Flight ticket, exactly as docs/data-plane.md specifies, so the DataClient in this
// repository fetches from this server as it does from the Python one.
//
// What follows Arrow's own security guidance (arrow.apache.org/docs/format/Security.html and
// docs/cpp/security.html):
//   * Every batch is validated in full before this server reads it or hands it on. The Parquet and IPC
//     readers do not do that themselves.
//   * Scans allocate from a pool with a limit, because compressed files can expand without bound.
//   * A driver is native code. Which one gets loaded is decided by what is installed on this machine and
//     by this file, never by a name in a request.

#include "adbc_ingest.hpp"
#include "jsonld_arrow.hpp"

#include <arrow/api.h>
#include <arrow/array/array_dict.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/initialize.h>
#include <arrow/dataset/api.h>
#include <arrow/filesystem/api.h>
#include <arrow/flight/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/config.h>
#include <arrow/util/thread_pool.h>
#include <arrow/util/uri.h>

#include <parquet/properties.h>

#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/eventfd.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#ifndef ARROW_MCP_SERVER_VERSION
#define ARROW_MCP_SERVER_VERSION "0.0.0"
#endif

namespace mcp::hyperplane {

using namespace mcp::jsonld_arrow;  // NOLINT: the JSON writer and the JSON-LD layouts
using mcp::adbc::Lower;
using mcp::adbc::SchemeOf;
namespace dom = simdjson::dom;
using arrow::Result;
using arrow::Status;
using Clock = std::chrono::system_clock;
using Steady = std::chrono::steady_clock;
using BatchVector = std::vector<std::shared_ptr<arrow::RecordBatch>>;

constexpr std::string_view kServerName = "arrow-mcp-hyperplane";
constexpr std::string_view kServerVersion = ARROW_MCP_SERVER_VERSION;

// The data plane of this repository. See docs/data-plane.md.
constexpr std::string_view kExt = "io.github.josaum/arrow";
constexpr std::string_view kReleaseMethod = "io.github.josaum/arrow/release";
constexpr std::string_view kExtendLeaseMethod = "io.github.josaum/arrow/extendLease";
/// Where a host puts the envelopes of handles that another server issued, by handle id.
constexpr std::string_view kInputsMeta = "io.github.josaum/arrow-inputs";
constexpr std::string_view kEnvelopeVersion = "1.0.0";
/// The longest JSON-LD document export_handle_jsonld returns. An export is for reading; the table is behind the handle.
constexpr size_t kExportBytes = 256 * 1024;
constexpr std::string_view kShmMemfd = "shm-memfd";
constexpr std::string_view kFlightUds = "flight-uds";
constexpr std::string_view kFlightGrpc = "flight-grpc";
// MCP.
constexpr std::string_view kModernVersion = "2026-07-28";
constexpr std::array<std::string_view, 4> kHandshakeVersions = {"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"};
constexpr std::string_view kProtocolVersionKey = "io.modelcontextprotocol/protocolVersion";
constexpr std::string_view kClientCapabilitiesKey = "io.modelcontextprotocol/clientCapabilities";
constexpr std::string_view kServerInfoKey = "io.modelcontextprotocol/serverInfo";
constexpr int kParseError = -32700, kInvalidRequest = -32600, kMethodNotFound = -32601, kInvalidParams = -32602;
constexpr int kUnsupportedProtocolVersion = -32022;

/// Where the plain terms of a result's structuredContent are defined, when it is read as JSON-LD.
constexpr std::string_view kResultVocab = "https://github.com/josaum/mcp-arrow/blob/main/docs/data-plane.md#";

struct Config {
  std::string flight_uri = "grpc+tcp://127.0.0.1:0";
  std::string flight_advertise;
  /// Whether a handle id is itself a Flight ticket, and results say where to redeem it.
  bool handle_tickets = true;
  int64_t lease_seconds = 180;
  int64_t inline_threshold = 32 * 1024;
  int64_t max_result_bytes = int64_t{1} << 30;
  int64_t max_held_bytes = int64_t{4} << 30;
  /// When not empty, the only sources tools may open. An entry ending in '/' or ':' allows everything under it.
  std::vector<std::string> allow;
  /// Hosts besides this machine that another server's Flight ticket may send this one to. "*" is any host.
  std::vector<std::string> flight_hosts;
  /// Addresses of JSON-LD contexts that a table's own context may refer to.
  std::vector<std::string> contexts;
};

// ============================================================================================ small things

std::string Iso(Clock::time_point time) {
  return std::format("{:%FT%T}Z", std::chrono::floor<std::chrono::milliseconds>(time));
}

/// Bytes nobody can guess. Tokens, ticket keys and handle ids are all made of these.
void RandomBytes(std::span<uint8_t> out) {
  if (RAND_bytes(out.data(), static_cast<int>(out.size())) != 1) {
    std::fputs("arrow_mcp_server: the system has no secure random numbers\n", stderr);
    std::abort();
  }
}

/// "hdl_" and a ULID: sortable by time, with 80 random bits.
std::string NewHandleId() {
  static constexpr char kCrockford[] = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
  auto ms = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now().time_since_epoch()).count());
  std::string id = "hdl_";
  id.resize(30);
  for (int i = 9; i >= 0; --i) {
    id[4 + i] = kCrockford[ms & 31];
    ms >>= 5;
  }
  std::array<uint8_t, 10> random{};
  RandomBytes(random);
  uint64_t bits = 0;
  int count = 0;
  size_t at = 14;
  for (const uint8_t byte : random) {
    bits = (bits << 8) | byte;
    count += 8;
    while (count >= 5) {
      id[at++] = kCrockford[(bits >> (count - 5)) & 31];
      count -= 5;
    }
  }
  return id;
}

bool LooksLikeHandle(std::string_view text) {
  if (text.size() != 30 || !text.starts_with("hdl_")) return false;
  return std::all_of(text.begin() + 4, text.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z' && c != 'I' && c != 'L' && c != 'O' && c != 'U');
  });
}

/// Identifies this machine, boot and user, as mcp_arrow.envelope.host_id does. Shared memory and Unix
/// sockets only reach a client whose id is the same.
std::string HostId() {
  char name[256] = {};
  (void)::gethostname(name, sizeof(name) - 1);
  std::string boot;
  if (std::ifstream file("/proc/sys/kernel/random/boot_id"); file) std::getline(file, boot);
  return detail::Sha256HexString(std::format("{}|{}|{}", name, boot, ::getuid())).substr(0, 16);
}

std::string Grouped(int64_t number) {
  std::string text = std::to_string(number);
  for (int at = static_cast<int>(text.size()) - 3; at > (number < 0 ? 1 : 0); at -= 3) text.insert(static_cast<size_t>(at), ",");
  return text;
}

std::string HumanBytes(int64_t size) {
  if (size < 1000) return std::format("{} bytes", size);
  double value = static_cast<double>(size);
  for (const char* unit : {"kB", "MB"}) {
    value /= 1000;
    if (value < 1000) return std::format("{:.1f} {}", value, unit);
  }
  return std::format("{:.1f} GB", value / 1000);
}

bool IsSecretName(std::string_view name) {
  static constexpr std::array<std::string_view, 16> kNames = {
      "password", "pwd", "pass", "token", "access_token", "auth_token", "secret", "client_secret", "secret_key",
      "secret_access_key", "access_key", "account_key", "api_key", "apikey", "sas_token", "sig"};
  const std::string lower = Lower(name);
  return std::find(kNames.begin(), kNames.end(), lower) != kNames.end();
}

/// The passwords and tokens a URI carries: the part of user:password@ after the colon, and the values
/// of query parameters whose names say they are secret.
std::vector<std::string> SecretsIn(std::string_view uri) {
  std::vector<std::string> secrets;
  const size_t scheme_end = uri.find("://");
  if (scheme_end == std::string_view::npos) return secrets;
  const size_t start = scheme_end + 3;
  const size_t authority_end = std::min(uri.find_first_of("/?#", start), uri.size());
  const std::string_view authority = uri.substr(start, authority_end - start);
  if (const size_t at = authority.rfind('@'); at != std::string_view::npos) {
    const std::string_view user = authority.substr(0, at);
    if (const size_t colon = user.find(':'); colon != std::string_view::npos && colon + 1 < user.size()) {
      secrets.emplace_back(user.substr(colon + 1));
    }
  }
  if (const size_t query = uri.find('?', authority_end); query != std::string_view::npos) {
    std::string_view rest = uri.substr(query + 1, std::min(uri.find('#', query), uri.size()) - query - 1);
    while (!rest.empty()) {
      const size_t amp = std::min(rest.find('&'), rest.size());
      const std::string_view pair = rest.substr(0, amp);
      if (const size_t eq = pair.find('='); eq != std::string_view::npos && eq + 1 < pair.size() && IsSecretName(pair.substr(0, eq))) {
        secrets.emplace_back(pair.substr(eq + 1));
      }
      rest.remove_prefix(std::min(amp + 1, rest.size()));
    }
  }
  return secrets;
}

/// `text` with every secret of `uri` replaced by "***". Used on anything that is shown to a model.
std::string Redact(std::string text, std::string_view uri) {
  for (const auto& secret : SecretsIn(uri)) {
    for (size_t at = text.find(secret); at != std::string::npos; at = text.find(secret, at + 3)) text.replace(at, secret.size(), "***");
  }
  return text;
}

// ============================================================================================ memory

/// Arrow's default pool with a limit on what may be allocated through it at one time. Compressed Parquet
/// and IPC files can expand by orders of magnitude, so the size of a file says nothing about the memory
/// it needs. The pool is never destroyed: the buffers it hands out live as long as the tables that use them.
class BudgetPool final : public arrow::MemoryPool {
 public:
  static BudgetPool* Instance(int64_t limit = 0) {
    static auto* pool = new BudgetPool(arrow::default_memory_pool());
    if (limit > 0) pool->limit_ = limit;
    return pool;
  }

  Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
    if (!Reserve(size)) return Refuse(size);
    const Status status = inner_->Allocate(size, alignment, out);
    if (!status.ok()) used_ -= size;
    return status;
  }

  Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
    if (new_size > old_size && !Reserve(new_size - old_size)) return Refuse(new_size - old_size);
    const Status status = inner_->Reallocate(old_size, new_size, alignment, ptr);
    if (!status.ok() && new_size > old_size) used_ -= new_size - old_size;
    if (status.ok() && new_size < old_size) used_ -= old_size - new_size;
    return status;
  }

  void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
    inner_->Free(buffer, size, alignment);
    used_ -= size;
  }

  int64_t bytes_allocated() const override { return used_.load(); }
  int64_t max_memory() const override { return inner_->max_memory(); }
  int64_t total_bytes_allocated() const override { return inner_->total_bytes_allocated(); }
  int64_t num_allocations() const override { return inner_->num_allocations(); }
  std::string backend_name() const override { return inner_->backend_name(); }

 private:
  explicit BudgetPool(arrow::MemoryPool* inner) : inner_(inner) {}

  bool Reserve(int64_t size) {
    if (used_.fetch_add(size) + size <= limit_.load()) return true;
    used_ -= size;
    return false;
  }

  Status Refuse(int64_t size) const {
    return Status::OutOfMemory("Reading this would take more memory than the server allows (", HumanBytes(limit_.load()),
                               " for all scans together; ", HumanBytes(size), " more was asked for). Ask for fewer columns or rows.");
  }

  arrow::MemoryPool* inner_;
  std::atomic<int64_t> used_{0};
  std::atomic<int64_t> limit_{std::numeric_limits<int64_t>::max()};
};

// ============================================================================================ handles

/// A table a tool produced, and where a client can find it.
struct Handle {
  std::string id;
  std::shared_ptr<arrow::Schema> schema;
  BatchVector batches;
  int64_t rows = 0;
  int64_t bytes = 0;  // what this handle keeps in memory
  // Sealed shared memory, when the calling client could map it. `batches` then point into it.
  int memfd = -1;
  std::string token;  // 16 random bytes; whoever sends them to the claim socket gets the descriptor
  std::string digest_hex;

  Handle() = default;
  Handle(const Handle&) = delete;
  Handle& operator=(const Handle&) = delete;
  ~Handle() {
    if (memfd >= 0) ::close(memfd);  // clients that mapped the memory keep their pages
  }
};

bool HasDictionary(const arrow::DataType& type) {
  if (type.id() == arrow::Type::DICTIONARY) return true;
  return std::any_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return HasDictionary(*field->type()); });
}

Result<int64_t> WriteIpcFile(const std::shared_ptr<arrow::Schema>& schema, const BatchVector& batches, arrow::io::OutputStream* sink) {
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  options.alignment = 64;  // the columnar format asks for 8 and prefers 64
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeFileWriter(sink, schema, options));
  for (const auto& batch : batches) ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
  ARROW_RETURN_NOT_OK(writer->Close());
  return sink->Tell();
}

#if defined(__linux__)
#ifndef MFD_NOEXEC_SEAL
#define MFD_NOEXEC_SEAL 0x0008U
#endif

/// Writes the handle's table into an anonymous, sealed piece of RAM as an Arrow IPC file, and makes the
/// handle point at that one copy. Nothing about the handle changes if any step fails.
Status ShareSealed(Handle& handle) {
  arrow::io::MockOutputStream counter;
  ARROW_ASSIGN_OR_RAISE(const int64_t size, WriteIpcFile(handle.schema, handle.batches, &counter));

  int fd = ::memfd_create("mcp-arrow", MFD_CLOEXEC | MFD_ALLOW_SEALING | MFD_NOEXEC_SEAL);
  if (fd < 0 && errno == EINVAL) fd = ::memfd_create("mcp-arrow", MFD_CLOEXEC | MFD_ALLOW_SEALING);  // kernels before 6.3
  if (fd < 0) return Status::IOError("memfd_create: ", std::strerror(errno));
  struct Closer {
    int fd;
    ~Closer() {
      if (fd >= 0) ::close(fd);
    }
  } closer{fd};

  if (::ftruncate(fd, size) != 0) return Status::IOError("Could not size the shared memory: ", std::strerror(errno));
  // Reserve the pages now. Otherwise running out of memory would not fail here: it would kill the
  // process with SIGBUS at the first write into the mapping.
  if (const int error = ::posix_fallocate(fd, 0, size); error != 0) {
    return Status::IOError("Not enough shared memory for ", size, " bytes: ", std::strerror(error));
  }
  void* memory = ::mmap(nullptr, static_cast<size_t>(size), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (memory == MAP_FAILED) return Status::IOError("Could not map the shared memory: ", std::strerror(errno));
  Result<int64_t> written = [&]() -> Result<int64_t> {
    arrow::io::FixedSizeBufferWriter sink(std::make_shared<arrow::MutableBuffer>(static_cast<uint8_t*>(memory), size));
    return WriteIpcFile(handle.schema, handle.batches, &sink);
  }();
  ::munmap(memory, static_cast<size_t>(size));  // a writable mapping would stop the write seal
  ARROW_RETURN_NOT_OK(written.status());
  if (*written != size) return Status::Invalid("The table changed size while it was written");

  // Immutable for every holder, this process included, and for good.
  if (::fcntl(fd, F_ADD_SEALS, F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) != 0) {
    return Status::IOError("Could not seal the shared memory: ", std::strerror(errno));
  }
  memory = ::mmap(nullptr, static_cast<size_t>(size), PROT_READ, MAP_SHARED, fd, 0);
  if (memory == MAP_FAILED) return Status::IOError("Could not map the sealed memory: ", std::strerror(errno));
  auto region = std::make_shared<mcp::adbc::MmapSealedBuffer>(static_cast<const uint8_t*>(memory), size);

  // Read the file back in place: these batches are views of the shared pages, so the heap copy can go.
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchFileReader::Open(std::make_shared<arrow::io::BufferReader>(region)));
  BatchVector shared;
  for (int i = 0; i < reader->num_record_batches(); ++i) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->ReadRecordBatch(i));
    shared.push_back(std::move(batch));
  }
  ARROW_ASSIGN_OR_RAISE(auto digest, mcp::adbc::IpcFileDigest(std::string_view(reinterpret_cast<const char*>(region->data()), static_cast<size_t>(size))));

  std::array<uint8_t, 16> token{};
  RandomBytes(token);
  handle.token.assign(reinterpret_cast<const char*>(token.data()), token.size());
  handle.digest_hex = std::move(digest);
  handle.schema = reader->schema();
  handle.batches = std::move(shared);
  handle.bytes = size;
  handle.memfd = std::exchange(closer.fd, -1);
  return Status::OK();
}
#endif  // __linux__

/// Every live handle, with its lease. Expired handles are freed without anyone asking.
class HandleStore {
 public:
  struct Lease {
    Clock::time_point issued, expires;
  };

  HandleStore(std::chrono::milliseconds ttl, int64_t max_held_bytes)
      : ttl_(ttl), max_held_bytes_(max_held_bytes), reaper_([this](std::stop_token stop) { Reap(stop); }) {}

  ~HandleStore() {
    reaper_.request_stop();
    wake_.notify_all();
  }

  [[nodiscard]] std::chrono::milliseconds ttl() const { return ttl_; }

  /// Starts a handle's lease. To stay within the memory limit, the oldest handles are freed first.
  Lease Add(std::shared_ptr<Handle> handle) {
    std::vector<std::shared_ptr<Handle>> dropped;  // freed after the lock is released
    std::unique_lock lock(mutex_);
    while (!entries_.empty() && held_bytes_ + handle->bytes > max_held_bytes_) dropped.push_back(Drop(entries_.begin()));
    const Lease lease{Clock::now(), Clock::now() + ttl_};
    held_bytes_ += handle->bytes;
    if (!handle->token.empty()) tokens_[handle->token] = handle->id;
    const std::string id = handle->id;
    entries_[id] = Entry{std::move(handle), Steady::now() + ttl_, lease.expires};
    changed_ = true;
    wake_.notify_all();
    return lease;
  }

  std::shared_ptr<const Handle> Find(std::string_view id, Clock::time_point* expires = nullptr) {
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(id);
    if (it == entries_.end() || it->second.deadline <= Steady::now()) return nullptr;
    if (expires != nullptr) *expires = it->second.expires;
    return it->second.handle;
  }

  /// A new descriptor for the sealed memory behind a transfer token, or -1.
  int Claim(const std::string& token) {
    std::unique_lock lock(mutex_);
    const auto owner = tokens_.find(token);
    if (owner == tokens_.end()) return -1;
    const auto it = entries_.find(owner->second);
    if (it == entries_.end() || it->second.deadline <= Steady::now() || it->second.handle->memfd < 0) return -1;
    return ::fcntl(it->second.handle->memfd, F_DUPFD_CLOEXEC, 3);
  }

  int64_t Release(const std::vector<std::string>& ids) {
    std::vector<std::shared_ptr<Handle>> dropped;
    std::unique_lock lock(mutex_);
    for (const auto& id : ids) {
      if (const auto it = entries_.find(id); it != entries_.end()) dropped.push_back(Drop(it));
    }
    return static_cast<int64_t>(dropped.size());
  }

  /// Moves a lease's end to `ttl` from now (the default lease when not given, and at most ten of them).
  std::optional<Clock::time_point> Extend(std::string_view id, std::optional<int64_t> ttl_ms) {
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(id);
    if (it == entries_.end() || it->second.deadline <= Steady::now()) return std::nullopt;
    const auto ttl = ttl_ms ? std::chrono::milliseconds(std::clamp<int64_t>(*ttl_ms, 0, ttl_.count() * 10)) : ttl_;
    it->second.deadline = Steady::now() + ttl;
    it->second.expires = Clock::now() + ttl;
    changed_ = true;
    wake_.notify_all();
    return it->second.expires;
  }

  void Clear() {
    std::vector<std::shared_ptr<Handle>> dropped;
    std::unique_lock lock(mutex_);
    while (!entries_.empty()) dropped.push_back(Drop(entries_.begin()));
  }

 private:
  struct Entry {
    std::shared_ptr<Handle> handle;
    Steady::time_point deadline;  // leases run on a clock that cannot be set back
    Clock::time_point expires;    // the same moment, as clients are told
  };
  using Entries = std::map<std::string, Entry, std::less<>>;  // ids start with their time, so this is oldest first

  std::shared_ptr<Handle> Drop(Entries::iterator it) {
    std::shared_ptr<Handle> handle = std::move(it->second.handle);
    held_bytes_ -= handle->bytes;
    if (!handle->token.empty()) tokens_.erase(handle->token);
    entries_.erase(it);
    return handle;
  }

  void Reap(std::stop_token stop) {
    std::unique_lock lock(mutex_);
    while (!stop.stop_requested()) {
      std::vector<std::shared_ptr<Handle>> dropped;
      const auto now = Steady::now();
      auto soonest = Steady::time_point::max();
      for (auto it = entries_.begin(); it != entries_.end();) {
        if (it->second.deadline <= now) {
          dropped.push_back(Drop(it++));
        } else {
          soonest = std::min(soonest, (it++)->second.deadline);
        }
      }
      if (!dropped.empty()) {
        lock.unlock();
        dropped.clear();  // unmapping can take a while
        lock.lock();
        continue;
      }
      changed_ = false;
      if (soonest == Steady::time_point::max()) {
        wake_.wait(lock, stop, [this] { return changed_; });
      } else {
        wake_.wait_until(lock, stop, soonest, [this] { return changed_; });
      }
    }
  }

  const std::chrono::milliseconds ttl_;
  const int64_t max_held_bytes_;
  std::mutex mutex_;
  std::condition_variable_any wake_;
  Entries entries_;
  std::unordered_map<std::string, std::string> tokens_;
  int64_t held_bytes_ = 0;
  bool changed_ = false;
  std::jthread reaper_;  // last: it uses everything above
};

#if defined(__linux__)
/// The side socket of shm-memfd. A client sends the 16 token bytes and receives one status byte (0 is
/// success) with the descriptor of the sealed memory attached (SCM_RIGHTS). One thread serves every
/// client, and a client that sends nothing is dropped after five seconds.
class ClaimSocket {
 public:
  ClaimSocket(std::string path, std::shared_ptr<HandleStore> store) : path_(std::move(path)), store_(std::move(store)) {}

  ~ClaimSocket() {
    if (worker_.joinable()) {
      worker_.request_stop();
      const uint64_t one = 1;
      (void)!::write(wake_fd_, &one, sizeof(one));
      worker_.join();
    }
    if (listen_fd_ >= 0) ::close(listen_fd_);
    if (wake_fd_ >= 0) ::close(wake_fd_);
  }

  [[nodiscard]] const std::string& path() const { return path_; }

  Status Start() {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (path_.size() >= sizeof(address.sun_path)) return Status::IOError("The socket path is too long: ", path_);
    std::memcpy(address.sun_path, path_.data(), path_.size());
    listen_fd_ = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    wake_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (listen_fd_ < 0 || wake_fd_ < 0) return Status::IOError("socket: ", std::strerror(errno));
    // The directory is ours alone (mode 0700), so nobody else can reach the socket at any point.
    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 || ::chmod(path_.c_str(), 0600) != 0 ||
        ::listen(listen_fd_, 64) != 0) {
      return Status::IOError("Could not listen on ", path_, ": ", std::strerror(errno));
    }
    worker_ = std::jthread([this](std::stop_token stop) { Serve(stop); });
    return Status::OK();
  }

 private:
  struct Peer {
    int fd;
    std::string token;
    Steady::time_point deadline;
  };

  void Serve(std::stop_token stop) {
    std::vector<Peer> peers;
    while (!stop.stop_requested()) {
      std::vector<pollfd> watched = {{listen_fd_, POLLIN, 0}, {wake_fd_, POLLIN, 0}};
      auto soonest = Steady::time_point::max();
      for (const auto& peer : peers) {
        watched.push_back({peer.fd, POLLIN, 0});
        soonest = std::min(soonest, peer.deadline);
      }
      int wait_ms = -1;
      if (!peers.empty()) {
        wait_ms = static_cast<int>(std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::milliseconds>(soonest - Steady::now()).count()) + 1);
      }
      if (::poll(watched.data(), watched.size(), wait_ms) < 0 && errno != EINTR) break;
      if (stop.stop_requested()) break;

      std::vector<Peer> waiting;
      for (size_t i = 0; i < peers.size(); ++i) {
        Peer& peer = peers[i];
        bool done = Steady::now() >= peer.deadline;
        if (!done && (watched[i + 2].revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
          char buffer[16];
          const ssize_t got = ::recv(peer.fd, buffer, 16 - peer.token.size(), 0);
          if (got > 0) {
            peer.token.append(buffer, static_cast<size_t>(got));
            if (peer.token.size() == 16) {
              Answer(peer);
              done = true;
            }
          } else if (got == 0 || (errno != EAGAIN && errno != EINTR)) {
            done = true;
          }
        }
        if (done) {
          ::close(peer.fd);
        } else {
          waiting.push_back(std::move(peer));
        }
      }
      peers = std::move(waiting);

      if ((watched[0].revents & POLLIN) != 0) {
        while (true) {
          const int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
          if (fd < 0) break;
          if (peers.size() >= 64) {
            ::close(fd);  // more than anyone needs at once
          } else {
            peers.push_back({fd, {}, Steady::now() + std::chrono::seconds(5)});
          }
        }
      }
    }
    for (const auto& peer : peers) ::close(peer.fd);
  }

  void Answer(const Peer& peer) {
    const int fd = store_->Claim(peer.token);
    if (fd < 0) {
      const char refused = 1;
      (void)!::send(peer.fd, &refused, 1, MSG_NOSIGNAL);
      return;
    }
    char ok = 0;
    iovec data{&ok, 1};
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
    msghdr message{};
    message.msg_iov = &data;
    message.msg_iovlen = 1;
    message.msg_control = control;
    message.msg_controllen = sizeof(control);
    cmsghdr* header = CMSG_FIRSTHDR(&message);
    header->cmsg_level = SOL_SOCKET;
    header->cmsg_type = SCM_RIGHTS;
    header->cmsg_len = CMSG_LEN(sizeof(int));
    std::memcpy(CMSG_DATA(header), &fd, sizeof(int));
    (void)!::sendmsg(peer.fd, &message, MSG_NOSIGNAL);
    ::close(fd);  // the client has its own copy now
  }

  std::string path_;
  std::shared_ptr<HandleStore> store_;
  int listen_fd_ = -1;
  int wake_fd_ = -1;
  std::jthread worker_;
};
#endif  // __linux__

// ============================================================================================ Flight

/// Makes and checks the tickets that go into envelopes: "<handle>.<part>.<HMAC-SHA256>", as the Python
/// data plane writes them. A ticket proves its holder was sent the envelope, not just the handle id.
class TicketSigner {
 public:
  TicketSigner() { RandomBytes(key_); }

  [[nodiscard]] std::string Sign(std::string_view handle) const {
    const std::string body = std::format("{}.0", handle);
    return body + "." + Mac(body);
  }

  /// The handle a ticket was signed for, if this server signed it.
  [[nodiscard]] std::optional<std::string> Verify(std::string_view ticket) const {
    const size_t last = ticket.rfind('.');
    if (last == std::string_view::npos || !ticket.substr(0, last).ends_with(".0")) return std::nullopt;
    const std::string expected = Mac(ticket.substr(0, last));
    const std::string_view given = ticket.substr(last + 1);
    if (given.size() != expected.size() || CRYPTO_memcmp(given.data(), expected.data(), expected.size()) != 0) return std::nullopt;
    return std::string(ticket.substr(0, last - 2));
  }

 private:
  [[nodiscard]] std::string Mac(std::string_view body) const {
    std::array<uint8_t, EVP_MAX_MD_SIZE> mac{};
    unsigned int length = 0;
    HMAC(EVP_sha256(), key_.data(), static_cast<int>(key_.size()), reinterpret_cast<const unsigned char*>(body.data()), body.size(), mac.data(), &length);
    return detail::HexLower(std::span<const uint8_t>(mac.data(), length));
  }

  std::array<uint8_t, 32> key_{};
};

/// Serves the rows behind tickets. A ticket is good for as long as its handle is, and may be redeemed
/// more than once (which is what FlightEndpoint.expiration_time promises a Flight client).
class HandleFlightService final : public arrow::flight::FlightServerBase {
 public:
  HandleFlightService(std::shared_ptr<HandleStore> store, std::shared_ptr<const TicketSigner> signer, bool handle_tickets)
      : store_(std::move(store)), signer_(std::move(signer)), handle_tickets_(handle_tickets) {}

  Status DoGet(const arrow::flight::ServerCallContext&, const arrow::flight::Ticket& request,
               std::unique_ptr<arrow::flight::FlightDataStream>* stream) override {
    std::string id;
    if (auto owner = signer_->Verify(request.ticket)) {
      id = std::move(*owner);
    } else if (handle_tickets_ && LooksLikeHandle(request.ticket)) {
      id = request.ticket;
    } else {
      return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unauthenticated, "This ticket was not issued by this server");
    }
    const auto handle = store_->Find(id);
    if (!handle) return Status::KeyError("This ticket's handle has expired or was released");
    // The reader shares the batches, so a stream that has started outlives a release.
    ARROW_ASSIGN_OR_RAISE(auto reader, arrow::RecordBatchReader::Make(handle->batches, handle->schema));
    *stream = std::make_unique<arrow::flight::RecordBatchStream>(std::move(reader));
    return Status::OK();
  }

  /// For plain Flight clients that were given a handle id: the schema, the size, and one endpoint with
  /// no locations, which the specification reads as "on this server".
  Status GetFlightInfo(const arrow::flight::ServerCallContext&, const arrow::flight::FlightDescriptor& request,
                       std::unique_ptr<arrow::flight::FlightInfo>* info) override {
    const std::string id = request.type == arrow::flight::FlightDescriptor::PATH ? (request.path.empty() ? std::string() : request.path.back()) : request.cmd;
    Clock::time_point expires;
    const auto handle = handle_tickets_ && LooksLikeHandle(id) ? store_->Find(id, &expires) : nullptr;
    if (!handle) return Status::KeyError("Unknown or expired Arrow handle");
    arrow::flight::FlightEndpoint endpoint{arrow::flight::Ticket{handle->id}, {}, expires, ""};
    // One endpoint: a query's row order must survive clients that ignore FlightInfo.ordered.
    ARROW_ASSIGN_OR_RAISE(auto made, arrow::flight::FlightInfo::Make(*handle->schema, request, {std::move(endpoint)}, handle->rows, handle->bytes, true));
    *info = std::make_unique<arrow::flight::FlightInfo>(std::move(made));
    return Status::OK();
  }

 private:
  std::shared_ptr<HandleStore> store_;
  std::shared_ptr<const TicketSigner> signer_;
  bool handle_tickets_;
};

// ============================================================================================ results

struct Limits {
  int64_t max_rows;
  int64_t max_bytes;
};

/// What a source returned, before it becomes a handle.
struct Fetched {
  std::shared_ptr<arrow::Schema> schema;
  BatchVector batches;
  int64_t rows = 0;
  int64_t bytes = 0;
  bool truncated = false;      // the source had more than the limits let through
  int64_t rows_affected = -1;  // for statements that change data, when the driver says
};

/// Collects batches up to the limits. Add() returns false once it turns a batch away; reading can stop then.
class Collector {
 public:
  explicit Collector(Limits limits) : limits_(limits) {}

  bool Add(std::shared_ptr<arrow::RecordBatch> batch) {
    if (batch->num_rows() == 0) return true;
    if (out_.rows >= limits_.max_rows || out_.bytes >= limits_.max_bytes) {
      out_.truncated = true;
      return false;
    }
    if (out_.rows + batch->num_rows() > limits_.max_rows) {
      batch = batch->Slice(0, limits_.max_rows - out_.rows);
      out_.truncated = true;
    }
    out_.rows += batch->num_rows();
    out_.bytes += arrow::util::TotalBufferSize(*batch);
    out_.batches.push_back(std::move(batch));
    return !out_.truncated;
  }

  Fetched Finish(std::shared_ptr<arrow::Schema> schema) {
    out_.schema = std::move(schema);
    return std::move(out_);
  }

 private:
  Limits limits_;
  Fetched out_;
};

/// Checks what a source returned and makes it fit every transport. Nothing reaches a handle without this.
Status Admit(Fetched& fetched) {
  for (const auto& batch : fetched.batches) {
    if (!batch->schema()->Equals(*fetched.schema, false)) return Status::Invalid("The source changed its columns between batches");
    // Offsets that point outside their buffer would make this process, and every client, read memory
    // that is not part of the table. Readers and drivers do not check for that; this does.
    if (const Status valid = batch->ValidateFull(); !valid.ok()) {
      return Status::Invalid("The source returned data that is not valid Arrow (", valid.message(),
                             "). If a text column holds bytes that are not UTF-8, read it as binary instead.");
    }
  }
  // An Arrow IPC file holds one dictionary per column, so batches that each bring their own must share one.
  if (fetched.batches.size() > 1 && std::any_of(fetched.schema->fields().begin(), fetched.schema->fields().end(), [](const auto& field) {
        return HasDictionary(*field->type());
      })) {
    ARROW_ASSIGN_OR_RAISE(auto table, arrow::Table::FromRecordBatches(fetched.schema, fetched.batches));
    ARROW_ASSIGN_OR_RAISE(auto unified, arrow::DictionaryUnifier::UnifyTable(*table));
    ARROW_ASSIGN_OR_RAISE(fetched.batches, arrow::TableBatchReader(*unified).ToRecordBatches());
  }
  return Status::OK();
}

// ============================================================================================ ADBC

/// Reads a result stream to its end, or to the limits. The batches outlive the stream: the C stream
/// interface gives each its own lifetime.
Result<Fetched> Drain(ArrowArrayStream* stream, Limits limits) {
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ImportRecordBatchReader(stream));
  Collector collector(limits);
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch || !collector.Add(std::move(batch))) break;
  }
  auto schema = reader->schema();
  ARROW_RETURN_NOT_OK(reader->Close());
  return collector.Finish(std::move(schema));
}

/// One partition of a result, on a connection of its own. Runs on a worker thread.
Result<Fetched> ReadPartition(const std::shared_ptr<mcp::adbc::Database>& database, const uint8_t* descriptor, size_t length, Limits limits) {
  ARROW_ASSIGN_OR_RAISE(const auto connection, mcp::adbc::Connection::Open(database));
  mcp::adbc::Problem problem;
  ArrowArrayStream stream{};
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionReadPartition(connection->get(), descriptor, length, &stream, problem.slot()), "Could not read a partition"));
  return Drain(&stream, limits);  // the stream is finished before the connection goes
}

/// Runs SQL through whichever ADBC driver the URI names.
///
/// A driver that can split its result (Flight SQL, and the warehouses built on it) has its partitions read
/// side by side, each on its own connection. Every other driver streams the result once.
Result<Fetched> ExecuteSql(std::string_view uri, const std::string& sql, Limits limits) {
  ARROW_ASSIGN_OR_RAISE(const auto target, mcp::adbc::ResolveTarget(uri));
  ARROW_ASSIGN_OR_RAISE(const auto database, mcp::adbc::Database::Open(target));
  ARROW_ASSIGN_OR_RAISE(const auto connection, mcp::adbc::Connection::Open(database));
  ARROW_ASSIGN_OR_RAISE(const auto statement, mcp::adbc::Statement::Make(*connection));
  mcp::adbc::Problem problem;
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementSetSqlQuery(statement->get(), sql.c_str(), problem.slot()), "Could not prepare the statement"));

  ArrowSchema c_schema{};
  AdbcPartitions partitions{};
  int64_t rows_affected = -1;
  const AdbcStatusCode partitioned = AdbcStatementExecutePartitions(statement->get(), &c_schema, &partitions, &rows_affected, problem.slot());
  if (partitioned == ADBC_STATUS_OK) {
    // The statement has run. Whatever happens next, it must not be run a second time.
    struct Release {
      ArrowSchema* schema;
      AdbcPartitions* partitions;
      ~Release() {
        if (schema->release != nullptr) schema->release(schema);
        if (partitions->release != nullptr) partitions->release(partitions);
      }
    } release{&c_schema, &partitions};
    std::shared_ptr<arrow::Schema> schema;
    if (c_schema.release != nullptr) ARROW_ASSIGN_OR_RAISE(schema, arrow::ImportSchema(&c_schema));

    const size_t count = partitions.num_partitions;
    std::vector<Result<Fetched>> parts(count);
    std::atomic<size_t> next{0};
    std::atomic<bool> failed{false};
    const auto work = [&] {
      for (size_t i = next.fetch_add(1); i < count && !failed.load(); i = next.fetch_add(1)) {
        // No partition can contribute more than the whole result may hold.
        parts[i] = ReadPartition(database, partitions.partitions[i], partitions.partition_lengths[i], limits);
        if (!parts[i].ok()) failed.store(true);
      }
    };
    {
      const size_t threads = std::min<size_t>({count, std::max(2U, std::thread::hardware_concurrency()), 16});
      std::vector<std::jthread> workers;
      for (size_t i = 1; i < threads; ++i) workers.emplace_back(work);
      work();
    }  // every worker has finished here, so the database outlives all of them

    Collector collector(limits);
    bool more = true, cut = false;
    for (auto& part : parts) {
      if (failed.load()) {
        for (auto& other : parts) {
          if (other.status().code() != arrow::StatusCode::UnknownError) ARROW_RETURN_NOT_OK(other.status());
        }
      }
      ARROW_RETURN_NOT_OK(part.status());
      if (!schema) schema = part->schema;
      cut = cut || part->truncated;
      for (auto& batch : part->batches) {
        if (more) {
          more = collector.Add(std::move(batch));
        } else {
          cut = true;
        }
      }
    }
    Fetched fetched = collector.Finish(schema ? schema : arrow::schema({}));
    fetched.truncated = fetched.truncated || cut;
    fetched.rows_affected = rows_affected;
    return fetched;
  }
  if (partitioned != ADBC_STATUS_NOT_IMPLEMENTED) return problem.ToStatus(partitioned, "The query failed");

  ArrowArrayStream stream{};
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), &stream, &rows_affected, problem.slot()), "The query failed"));
  ARROW_ASSIGN_OR_RAISE(Fetched fetched, Drain(&stream, limits));
  fetched.rows_affected = rows_affected;
  return fetched;
}

// ============================================================================================ object storage

/// Arrow 26 moved S3, and Arrow 27 moved Azure and Google Cloud Storage, out of libarrow into libraries of
/// their own, which register themselves when loaded. Each is loaded the first time its scheme is used, so
/// the server starts without them and runs where they are not installed.
void LoadFilesystemFor(std::string_view scheme) {
  static std::once_flag s3, azure, gcs;
  const auto load = [](const char* module) {
    const std::string name = std::string("libarrow_") + module;
    for (const std::string& file : {name + ".so." ARROW_SO_VERSION, name + ".so", name + "." ARROW_SO_VERSION ".dylib", name + ".dylib"}) {
      if (arrow::fs::LoadFileSystemFactories(file.c_str()).ok()) return;
    }
  };
  if (scheme == "s3") std::call_once(s3, load, "s3");
  if (scheme == "abfs" || scheme == "abfss") std::call_once(azure, load, "azure");
  if (scheme == "gs" || scheme == "gcs") std::call_once(gcs, load, "gcs");
}

/// Reads Parquet, Arrow IPC or CSV, from one file or from every file under a prefix, on S3, Azure or disk.
///
/// A prefix is read as one dataset, many files at a time, and its key=value directories become columns.
Result<Fetched> ScanStorage(std::string uri, std::string_view format_name, const std::vector<std::string>& columns, Limits limits) {
  if (uri.starts_with("azure://")) uri.replace(0, 8, "abfss://");  // Arrow knows Azure as abfs:// and abfss://
  const std::string scheme = SchemeOf(uri);
  LoadFilesystemFor(scheme);
  std::string path;
  auto opened = arrow::fs::FileSystemFromUriOrPath(uri, &path);
  if (!opened.ok()) {
    std::string hint;
    if (scheme == "s3" || scheme == "abfs" || scheme == "abfss" || scheme == "gs" || scheme == "gcs") {
      hint = std::format(" (reading {}:// needs Arrow's module for it, such as libarrow_{}.so." ARROW_SO_VERSION ")", scheme,
                         scheme == "s3" ? "s3" : scheme.starts_with("abfs") ? "azure" : "gcs");
    }
    return Status::Invalid(opened.status().message(), hint);
  }
  const std::shared_ptr<arrow::fs::FileSystem> filesystem = *opened;

  std::string kind(format_name);
  if (kind.empty()) {
    const std::string lower = Lower(path);
    kind = lower.ends_with(".csv") ? "csv" : lower.ends_with(".arrow") || lower.ends_with(".feather") || lower.ends_with(".ipc") ? "ipc" : "parquet";
  }
  std::shared_ptr<arrow::dataset::FileFormat> format;
  if (kind == "ipc") {
    format = std::make_shared<arrow::dataset::IpcFileFormat>();
  } else if (kind == "csv") {
    format = std::make_shared<arrow::dataset::CsvFileFormat>();
  } else if (kind == "parquet") {
    auto parquet = std::make_shared<arrow::dataset::ParquetFileFormat>();
    // On object storage every read is a request. Read the column chunks a batch needs in few, large
    // ranges, and only when the batch is asked for.
    auto options = std::make_shared<arrow::dataset::ParquetFragmentScanOptions>();
    options->arrow_reader_properties->set_pre_buffer(true);
    options->arrow_reader_properties->set_cache_options(arrow::io::CacheOptions::LazyDefaults());
    parquet->default_fragment_scan_options = std::move(options);
    format = std::move(parquet);
  } else {
    return Status::Invalid("'format' must be parquet, ipc or csv");
  }

  ARROW_ASSIGN_OR_RAISE(const auto info, filesystem->GetFileInfo(path));
  std::shared_ptr<arrow::dataset::DatasetFactory> factory;
  if (info.type() == arrow::fs::FileType::NotFound) {
    return Status::Invalid("There is nothing at that location");
  } else if (info.type() == arrow::fs::FileType::File) {
    ARROW_ASSIGN_OR_RAISE(factory, arrow::dataset::FileSystemDatasetFactory::Make(filesystem, std::vector<std::string>{path}, format, {}));
  } else {
    arrow::fs::FileSelector selector;
    selector.base_dir = path;
    selector.recursive = true;
    arrow::dataset::FileSystemFactoryOptions options;
    options.partitioning = arrow::dataset::HivePartitioning::MakeFactory();
    options.partition_base_dir = path;
    ARROW_ASSIGN_OR_RAISE(factory, arrow::dataset::FileSystemDatasetFactory::Make(filesystem, selector, format, options));
  }
  ARROW_ASSIGN_OR_RAISE(const auto dataset, factory->Finish());
  for (const auto& name : columns) {
    if (dataset->schema()->GetFieldIndex(name) >= 0) continue;
    std::string known;
    for (int i = 0; i < std::min(dataset->schema()->num_fields(), 200); ++i) known += (i == 0 ? "" : ", ") + dataset->schema()->field(i)->name();
    return Status::Invalid("There is no single column named '", name, "' there. The columns are: ", known);
  }
  ARROW_ASSIGN_OR_RAISE(const auto builder, dataset->NewScan());
  ARROW_RETURN_NOT_OK(builder->Pool(BudgetPool::Instance()));
  ARROW_RETURN_NOT_OK(builder->UseThreads(true));
  ARROW_RETURN_NOT_OK(builder->BatchSize(65536));
  if (!columns.empty()) ARROW_RETURN_NOT_OK(builder->Project(columns));
  ARROW_ASSIGN_OR_RAISE(const auto scanner, builder->Finish());
  ARROW_ASSIGN_OR_RAISE(const auto reader, scanner->ToRecordBatchReader());

  Collector collector(limits);
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch || !collector.Add(std::move(batch))) break;
  }
  ARROW_RETURN_NOT_OK(reader->Close());
  return collector.Finish(reader->schema());
}

// ============================================================================================ MCP

/// What a client said it can fetch out of band: on this call, or else in its capabilities.
struct Offer {
  bool present = false;
  std::vector<std::string> transports;
  int64_t inline_threshold = 0;
  std::optional<std::string> host_id;

  [[nodiscard]] bool Accepts(std::string_view kind) const { return std::find(transports.begin(), transports.end(), kind) != transports.end(); }
};

/// One JSON-RPC request being answered.
struct Call {
  std::string id;       // as JSON text
  bool modern = false;  // 2026-07-28: every request carries its own protocol envelope
  Offer offer;
  /// Envelopes of handles that other servers issued, by handle id. They live as long as the message does.
  dom::element inputs;
  bool has_inputs = false;
};

/// A line from the client, parsed. The parser owns what `doc` points into.
struct Message {
  explicit Message(std::string_view line) : text(line) { ok = parser.parse(text).get(doc) == simdjson::SUCCESS; }
  simdjson::padded_string text;
  dom::parser parser;
  dom::element doc;
  bool ok = false;
};

bool Has(simdjson::simdjson_result<dom::element> value, dom::element* out) {
  return value.get(*out) == simdjson::SUCCESS && !out->is_null();
}

enum class Arg { kMissing, kGiven, kWrong };

Arg StringArg(dom::element args, std::string_view key, std::string_view* out) {
  dom::element value;
  if (!Has(args.at_key(key), &value)) return Arg::kMissing;
  return value.get_string().get(*out) == simdjson::SUCCESS ? Arg::kGiven : Arg::kWrong;
}

Arg IntArg(dom::element args, std::string_view key, int64_t* out) {
  dom::element value;
  if (!Has(args.at_key(key), &value)) return Arg::kMissing;
  if (value.get_int64().get(*out) == simdjson::SUCCESS) return Arg::kGiven;
  double number = 0;  // some clients write 5 as 5.0
  if (value.is_double() && value.get_double().get(number) == simdjson::SUCCESS && number == std::floor(number) && std::abs(number) < 9e15) {
    *out = static_cast<int64_t>(number);
    return Arg::kGiven;
  }
  return Arg::kWrong;
}

Offer OfferIn(simdjson::simdjson_result<dom::element> value) {
  Offer offer;
  dom::element object;
  dom::array transports;
  if (!Has(value, &object) || object.at_key("transports").get_array().get(transports) != simdjson::SUCCESS) return offer;
  std::string_view version;
  if (object.at_key("version").get_string().get(version) == simdjson::SUCCESS && version.substr(0, version.find('.')) != "1") return offer;
  offer.present = true;
  for (const dom::element item : transports) {
    std::string_view kind;
    if (item.get_string().get(kind) == simdjson::SUCCESS) offer.transports.emplace_back(kind);
  }
  (void)IntArg(object, "inlineThresholdBytes", &offer.inline_threshold);
  std::string_view host;
  if (StringArg(object, "hostId", &host) == Arg::kGiven) offer.host_id = std::string(host);
  return offer;
}

std::string Minified(std::string_view json) {
  std::string out(json.size(), '\0');
  size_t length = out.size();
  if (simdjson::minify(json.data(), json.size(), out.data(), length) != simdjson::SUCCESS) {
    std::fputs("arrow_mcp_server: a built-in JSON text is broken\n", stderr);
    std::abort();
  }
  out.resize(length);
  return out;
}

// The tools, as tools/list returns them. Written to be read; sent on one line.
constexpr std::string_view kTools = R"json([
  {
    "name": "query_database",
    "title": "Query a database",
    "description": "Runs SQL through Arrow ADBC and keeps the whole result as an Arrow table behind a handle. The answer has the schema, the first rows and a handleId; pass the handleId to other tools instead of copying rows. 'uri' is profile://<name> for a connection profile saved on this machine, or a database URI: postgresql://, mssql://, mysql://, databricks://, duckdb:///path/to/file.db (duckdb:// alone is an in-memory database), sqlite:///path/to/file.db, flightsql://host:port.",
    "annotations": {"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "required": ["uri", "sql"],
      "properties": {
        "uri": {"type": "string", "description": "profile://<name>, or a database URI"},
        "sql": {"type": "string", "description": "One SQL statement, in the database's own dialect"},
        "maxRows": {"type": "integer", "minimum": 1, "default": 1000000, "description": "Keep at most this many rows. The answer says when the result was cut."},
        "previewRows": {"type": "integer", "minimum": 0, "maximum": 50, "default": 5, "description": "How many rows to show in the answer"},
        "jsonldLayout": {"type": "string", "enum": ["framed_entities", "rdf_quads"], "default": "framed_entities", "description": "How the result reads as JSON-LD. framed_entities: every row is a node and every column a property. rdf_quads: every row is a statement, in text columns named subject, predicate and object, with optional object_datatype, object_language and graph."},
        "jsonldSubjectTemplate": {"type": "string", "description": "For framed_entities. An RFC 6570 template over column names, such as https://example.org/customer/{id}. It names each row for export_handle_jsonld."},
        "jsonldContext": {"type": ["object", "array"], "description": "For framed_entities. The JSON-LD @context for export_handle_jsonld, written out in full: a context that refers to another one by URL is refused. Without one, columns become properties under urn:mcp:arrow:column:"},
        "jsonldType": {"type": "string", "description": "For framed_entities. The JSON-LD @type of every row"}
      }
    }
  },
  {
    "name": "scan_object_storage",
    "title": "Read files from object storage",
    "description": "Reads Parquet, Arrow IPC or CSV into an Arrow table behind a handle: one file, or every file under a prefix as one dataset, where key=value directories become columns. Works on Amazon S3 and compatible stores (s3://bucket/prefix), Azure Blob Storage and ADLS Gen2 (abfss://container@account.dfs.core.windows.net/path, or azure://), and local files (file:///path or /path). The answer has the schema, the first rows and a handleId.",
    "annotations": {"readOnlyHint": true, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "required": ["uri"],
      "properties": {
        "uri": {"type": "string", "description": "A file or a prefix. Options go in the query, for example ?region=us-east-1"},
        "format": {"type": "string", "enum": ["parquet", "ipc", "csv"], "description": "Defaults to what the file name says, and to parquet for a prefix"},
        "columns": {"type": "array", "items": {"type": "string"}, "description": "Read only these columns"},
        "maxRows": {"type": "integer", "minimum": 1, "default": 5000000, "description": "Keep at most this many rows. The answer says when the result was cut."},
        "previewRows": {"type": "integer", "minimum": 0, "maximum": 50, "default": 5, "description": "How many rows to show in the answer"}
      }
    }
  },
  {
    "name": "ingest_arrow_handle",
    "title": "Write a handle into a database table",
    "description": "Writes the table behind a handleId into a database table through Arrow ADBC, without the rows passing through this conversation: a query result or a file scan goes straight into PostgreSQL, DuckDB, SQL Server, MySQL, Databricks or SQLite. 'uri' names the destination as in query_database. By default the whole write is one transaction, so a failure leaves nothing behind. The answer says how many rows were written.",
    "annotations": {"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "required": ["handleId", "uri", "table"],
      "properties": {
        "handleId": {"type": "string", "description": "The handleId of the table to write"},
        "uri": {"type": "string", "description": "The destination: profile://<name>, or a database URI"},
        "table": {"type": "string", "description": "The table to write to"},
        "schema": {"type": "string", "description": "The database schema of the table, when it is not the default one"},
        "catalog": {"type": "string", "description": "The catalog of the table, when it is not the default one"},
        "mode": {"type": "string", "enum": ["create", "append", "replace", "create_append"], "default": "create", "description": "create fails if the table exists. append needs it to exist. replace drops it first. create_append makes it when it is missing."},
        "columns": {"type": "array", "items": {"type": "string"}, "description": "Write only these columns, in this order"},
        "rename": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Column names in the handle, and what to call them in the table"},
        "maxRows": {"type": "integer", "minimum": 1, "description": "Write at most this many rows"},
        "parallelConnections": {"type": "integer", "minimum": 1, "maximum": 16, "default": 1, "description": "More than 1 writes over several connections at once. That is faster on a database server, but it is not one transaction: rows written before a failure stay, and row order is not kept."},
        "releaseSourceHandle": {"type": "boolean", "default": false, "description": "Free the handle once its rows are written"}
      }
    }
  },
  {
    "name": "export_handle_jsonld",
    "title": "Export rows as JSON-LD",
    "description": "Returns the first rows behind a handleId as a JSON-LD 1.1 document of at most 256 kB; a second text block says so when the table has more. A framed_entities table gives one node per row, named by its subject template or else blank. An rdf_quads table gives its statements in expanded form, grouped by graph and subject.",
    "annotations": {"readOnlyHint": true, "openWorldHint": false},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "required": ["handleId"],
      "properties": {
        "handleId": {"type": "string", "description": "A handleId from an earlier answer"},
        "maxRows": {"type": "integer", "minimum": 1, "maximum": 1000, "default": 50}
      }
    }
  }
])json";

constexpr std::string_view kInstructions =
    "Tables stay on this server. query_database and scan_object_storage answer with a schema, a few rows and a handleId; "
    "the rows behind a handle expire after a few minutes. Ask for the columns and rows you need in the SQL itself, "
    "and pass handleId values between tools instead of copying rows: ingest_arrow_handle writes a handle into a "
    "database table, and export_handle_jsonld returns its first rows as JSON-LD.";

class Server {
 public:
  Server(Config config, std::shared_ptr<HandleStore> store, std::shared_ptr<const TicketSigner> signer, std::string tcp_location,
         std::string uds_location, std::string claim_path)
      : config_(std::move(config)),
        store_(std::move(store)),
        signer_(std::move(signer)),
        tcp_location_(std::move(tcp_location)),
        uds_location_(std::move(uds_location)),
        claim_path_(std::move(claim_path)),
        host_id_(HostId()),
        tools_(Minified(kTools)) {}

  /// Whether answering this message can take long. Those run on a worker; the rest are answered in turn.
  static bool IsToolCall(const Message& message) {
    std::string_view method;
    return message.ok && message.doc.is_object() && message.doc.at_key("method").get_string().get(method) == simdjson::SUCCESS && method == "tools/call";
  }

  /// The response to one message, as one line of JSON. Empty when the message needs no answer.
  std::string Dispatch(const Message& message) {
    if (!message.ok) return Error("null", kParseError, "Parse error");
    if (message.doc.is_array()) return Error("null", kInvalidRequest, "JSON-RPC batches are not part of MCP: send one message per line");
    if (!message.doc.is_object()) return Error("null", kInvalidRequest, "Expected a JSON-RPC object");

    dom::element id;
    const bool has_id = message.doc.at_key("id").get(id) == simdjson::SUCCESS;
    const bool usable_id = has_id && (id.is_string() || id.is_int64() || id.is_uint64());
    std::string_view method;
    if (message.doc.at_key("method").get_string().get(method) != simdjson::SUCCESS) {
      dom::element unused;
      const bool response = message.doc.at_key("result").get(unused) == simdjson::SUCCESS || message.doc.at_key("error").get(unused) == simdjson::SUCCESS;
      // This server sends no requests, so a response answers nothing, and needs no answer.
      return response ? std::string() : Error(usable_id ? simdjson::minify(id) : "null", kInvalidRequest, "The message has no method");
    }
    if (!has_id) return {};  // a notification: nothing this server keeps needs to hear about any of them
    if (!usable_id) return Error("null", kInvalidRequest, "A request id must be a string or an integer");

    Call call;
    call.id = simdjson::minify(id);
    dom::element params, meta;
    const bool has_params = Has(message.doc.at_key("params"), &params) && params.is_object();
    const bool has_meta = has_params && Has(params.at_key("_meta"), &meta) && meta.is_object();

    // The protocol-version key exists only in 2026-07-28 envelopes. `initialize` is the 2025 handshake
    // whatever it carries.
    dom::element version;
    if (has_meta && method != "initialize" && meta.at_key(kProtocolVersionKey).get(version) == simdjson::SUCCESS) {
      std::string_view requested;
      if (version.get_string().get(requested) != simdjson::SUCCESS) {
        return Error(call.id, kInvalidParams, std::format("params._meta['{}'] must be a string", kProtocolVersionKey));
      }
      if (requested != kModernVersion) {
        FastJsonWriter data;
        data.WriteRaw("{\"supported\":[");
        data.WriteJsonString(kModernVersion);
        for (const auto older : kHandshakeVersions) {
          data.WriteByte(',');
          data.WriteJsonString(older);
        }
        data.WriteRaw("],\"requested\":");
        data.WriteJsonString(requested);
        data.WriteByte('}');
        return Error(call.id, kUnsupportedProtocolVersion, "Unsupported protocol version", data.Finish());
      }
      dom::element capabilities;
      if (meta.at_key(kClientCapabilitiesKey).get(capabilities) != simdjson::SUCCESS) {
        return Error(call.id, kInvalidParams, std::format("params._meta is missing the required envelope key(s): {}", kClientCapabilitiesKey));
      }
      call.modern = true;
      call.offer = OfferIn(capabilities.at_key("extensions").at_key(kExt));
    }
    if (has_meta) {
      if (Offer offer = OfferIn(meta.at_key(kExt)); offer.present) call.offer = std::move(offer);
      call.has_inputs = Has(meta.at_key(kInputsMeta), &call.inputs) && call.inputs.is_object();
    }
    if (!call.offer.present && !call.modern) {
      const std::lock_guard lock(mutex_);
      call.offer = handshake_offer_;  // a 2025 client says what it can do once, in `initialize`
    }

    if (method == "server/discover") return Discover(call);
    if (method == "initialize") return Initialize(call, has_params ? &params : nullptr);
    if (method == "ping") return End(Begin(call), call);
    if (method == "tools/list") return ToolsList(call);
    if (method == "tools/call") return has_params ? ToolsCall(call, params) : Error(call.id, kInvalidParams, "tools/call needs params");
    if (method == kReleaseMethod) return has_params ? Release(call, params) : Error(call.id, kInvalidParams, "handleIds is required");
    if (method == kExtendLeaseMethod) return has_params ? ExtendLease(call, params) : Error(call.id, kInvalidParams, "handleId is required");
    return Error(call.id, kMethodNotFound, std::format("Method not found: {}", method));
  }

 private:
  // ------------------------------------------------------------------------------------------ framing

  static std::string Error(std::string_view id, int code, std::string_view message, std::string_view data = {}) {
    FastJsonWriter w;
    w.WriteRaw("{\"jsonrpc\":\"2.0\",\"id\":");
    w.WriteRaw(id);
    w.WriteRaw(",\"error\":{\"code\":");
    w.WriteInt64(code);
    w.WriteRaw(",\"message\":");
    w.WriteJsonString(message);
    if (!data.empty()) {
      w.WriteRaw(",\"data\":");
      w.WriteRaw(data);
    }
    w.WriteRaw("}}");
    return w.Finish();
  }

  /// Opens a result. Every member after this starts with a comma.
  static FastJsonWriter Begin(const Call& call, size_t reserve = 512) {
    FastJsonWriter w(reserve);
    w.WriteRaw("{\"jsonrpc\":\"2.0\",\"id\":");
    w.WriteRaw(call.id);
    w.WriteRaw(",\"result\":{\"_\":0");  // replaced by End(): lets every member be written the same way
    return w;
  }

  /// Closes a result. On 2026-07-28 it is tagged complete and says who answered; `meta` adds more to _meta.
  static std::string End(FastJsonWriter w, const Call& call, std::string_view meta = {}) {
    if (call.modern) w.WriteRaw(",\"resultType\":\"complete\"");
    if (call.modern || !meta.empty()) {
      w.WriteRaw(",\"_meta\":{");
      if (call.modern) {
        w.WriteKey(kServerInfoKey);
        w.WriteRaw("{\"name\":");
        w.WriteJsonString(kServerName);
        w.WriteRaw(",\"version\":");
        w.WriteJsonString(kServerVersion);
        w.WriteByte('}');
        if (!meta.empty()) w.WriteByte(',');
      }
      w.WriteRaw(meta);
      w.WriteByte('}');
    }
    w.WriteRaw("}}");
    std::string text = w.Finish();
    // Drop the placeholder member, and the comma that follows it when there is one.
    constexpr std::string_view placeholder = "\"_\":0";
    const size_t at = text.find(placeholder);
    text.erase(at, placeholder.size() + (text[at + placeholder.size()] == ',' ? 1 : 0));
    return text;
  }

  /// A tool result that says what went wrong, for the model to read and correct.
  static std::string ToolError(const Call& call, std::string_view text) {
    FastJsonWriter w = Begin(call);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(text);
    w.WriteRaw("}],\"isError\":true");
    return End(std::move(w), call);
  }

  // ------------------------------------------------------------------------------------------ lifecycle

  void WriteCapabilities(FastJsonWriter& w) const {
    w.WriteRaw("{\"tools\":{\"listChanged\":false},\"extensions\":{");
    w.WriteKey(kExt);
    w.WriteRaw("{\"version\":");
    w.WriteJsonString(kEnvelopeVersion);
    w.WriteRaw(",\"transports\":[");
    bool first = true;
    for (const auto kind : Transports()) {
      if (!std::exchange(first, false)) w.WriteByte(',');
      w.WriteJsonString(kind);
    }
    w.WriteRaw("],\"compression\":[\"none\"],\"ipcMetadataVersion\":\"V5\",\"alignmentBytes\":8,\"inlineThresholdBytes\":");
    w.WriteInt64(config_.inline_threshold);
    w.WriteRaw(",\"defaultLeaseTtlMs\":");
    w.WriteInt64(store_->ttl().count());
    w.WriteRaw(",\"arrowVersion\":\"" ARROW_VERSION_STRING "\"}}}");
  }

  /// What this server can offer, best first.
  [[nodiscard]] std::vector<std::string_view> Transports() const {
    std::vector<std::string_view> kinds;
    if (!claim_path_.empty()) kinds.push_back(kShmMemfd);
    if (!uds_location_.empty()) kinds.push_back(kFlightUds);
    if (!tcp_location_.empty()) kinds.push_back(kFlightGrpc);
    return kinds;
  }

  std::string Discover(const Call& call) const {
    Call modern = call;
    modern.modern = true;  // this method exists only in the 2026-07-28 protocol
    FastJsonWriter w = Begin(modern, 1024);
    w.WriteRaw(",\"supportedVersions\":[");
    w.WriteJsonString(kModernVersion);
    w.WriteRaw("],\"capabilities\":");
    WriteCapabilities(w);
    w.WriteRaw(",\"instructions\":");
    w.WriteJsonString(kInstructions);
    w.WriteRaw(",\"ttlMs\":300000,\"cacheScope\":\"public\"");
    return End(std::move(w), modern);
  }

  std::string Initialize(const Call& call, const dom::element* params) {
    std::string_view requested;
    std::string_view version = kHandshakeVersions.front();
    if (params != nullptr && params->at_key("protocolVersion").get_string().get(requested) == simdjson::SUCCESS &&
        std::find(kHandshakeVersions.begin(), kHandshakeVersions.end(), requested) != kHandshakeVersions.end()) {
      version = requested;  // otherwise the client is told the newest handshake version, and decides
    }
    if (params != nullptr) {
      Offer offer = OfferIn(params->at_key("capabilities").at_key("extensions").at_key(kExt));
      const std::lock_guard lock(mutex_);
      handshake_offer_ = std::move(offer);
    }
    Call legacy = call;
    legacy.modern = false;
    FastJsonWriter w = Begin(legacy, 1024);
    w.WriteRaw(",\"protocolVersion\":");
    w.WriteJsonString(version);
    w.WriteRaw(",\"capabilities\":");
    WriteCapabilities(w);
    w.WriteRaw(",\"serverInfo\":{\"name\":");
    w.WriteJsonString(kServerName);
    w.WriteRaw(",\"version\":");
    w.WriteJsonString(kServerVersion);
    w.WriteRaw("},\"instructions\":");
    w.WriteJsonString(kInstructions);
    return End(std::move(w), legacy);
  }

  std::string ToolsList(const Call& call) const {
    FastJsonWriter w = Begin(call, tools_.size() + 256);
    w.WriteRaw(",\"tools\":");
    w.WriteRaw(tools_);
    if (call.modern) w.WriteRaw(",\"ttlMs\":300000,\"cacheScope\":\"public\"");
    return End(std::move(w), call);
  }

  // ------------------------------------------------------------------------------------------ leases

  std::string Release(const Call& call, dom::element params) {
    dom::array given;
    if (params.at_key("handleIds").get_array().get(given) != simdjson::SUCCESS) return Error(call.id, kInvalidParams, "handleIds must be a list of handle ids");
    std::vector<std::string> ids;
    for (const dom::element item : given) {
      std::string_view id;
      if (item.get_string().get(id) == simdjson::SUCCESS) ids.emplace_back(id);
    }
    FastJsonWriter w = Begin(call);
    w.WriteRaw(",\"released\":");
    w.WriteInt64(store_->Release(ids));
    return End(std::move(w), call);
  }

  std::string ExtendLease(const Call& call, dom::element params) {
    std::string_view id;
    int64_t ttl_ms = 0;
    if (StringArg(params, "handleId", &id) != Arg::kGiven) return Error(call.id, kInvalidParams, "handleId must be a handle id");
    const Arg ttl = IntArg(params, "ttlMs", &ttl_ms);
    if (ttl == Arg::kWrong) return Error(call.id, kInvalidParams, "ttlMs must be a number of milliseconds");
    const auto expires = store_->Extend(id, ttl == Arg::kGiven ? std::optional<int64_t>(ttl_ms) : std::nullopt);
    if (!expires) {
      FastJsonWriter data;
      data.WriteRaw("{\"reason\":\"handle_expired\",\"handleId\":");
      data.WriteJsonString(id);
      data.WriteByte('}');
      return Error(call.id, kInvalidParams, "Unknown or expired Arrow handle", data.Finish());
    }
    FastJsonWriter w = Begin(call);
    w.WriteRaw(",\"handleId\":");
    w.WriteJsonString(id);
    w.WriteRaw(",\"expiresAt\":");
    w.WriteJsonString(Iso(*expires));
    return End(std::move(w), call);
  }

  // ------------------------------------------------------------------------------------------ tools

  std::string ToolsCall(const Call& call, dom::element params) {
    std::string_view name;
    if (params.at_key("name").get_string().get(name) != simdjson::SUCCESS) return Error(call.id, kInvalidParams, "tools/call needs the name of a tool");
    dom::element args;
    const bool has_args = Has(params.at_key("arguments"), &args);
    if (has_args && !args.is_object()) return Error(call.id, kInvalidParams, "arguments must be an object");
    if (name != "query_database" && name != "scan_object_storage" && name != "export_handle_jsonld" && name != "ingest_arrow_handle") {
      return Error(call.id, kInvalidParams, std::format("Unknown tool: {}", name));
    }
    if (!has_args) return ToolError(call, "This tool needs arguments");
    // Nothing a tool does may take the server down: a C++ exception here becomes an answer.
    try {
      if (name == "query_database") return QueryDatabase(call, args);
      if (name == "scan_object_storage") return ScanObjectStorage(call, args);
      if (name == "ingest_arrow_handle") return IngestHandle(call, args);
      return ExportJsonLd(call, args);
    } catch (const std::exception& error) {
      return ToolError(call, std::format("The tool failed: {}", error.what()));
    }
  }

  /// Checks the sizes every table tool takes. Returns what is wrong, or nothing.
  static std::optional<std::string> ReadSizes(dom::element args, int64_t* max_rows, int64_t* preview_rows) {
    if (IntArg(args, "maxRows", max_rows) == Arg::kWrong || *max_rows < 1) return "maxRows must be an integer of at least 1";
    if (IntArg(args, "previewRows", preview_rows) == Arg::kWrong || *preview_rows < 0 || *preview_rows > 50) {
      return "previewRows must be an integer from 0 to 50";
    }
    return std::nullopt;
  }

  /// Whether tools may open this source at all.
  [[nodiscard]] Status CheckSource(std::string_view uri) const {
    if (config_.allow.empty()) return Status::OK();
    // An allowed prefix must not be left through "..", in either spelling.
    const std::string lower = Lower(uri);
    if (lower.find("..") != std::string::npos || lower.find("%2e") != std::string::npos || lower.find("%2f") != std::string::npos ||
        lower.find("%5c") != std::string::npos || lower.find('\\') != std::string::npos) {
      return Status::Invalid("This server only opens the sources it was started with, and this one is not written plainly enough to check");
    }
    for (const auto& allowed : config_.allow) {
      const bool prefix = allowed.ends_with('/') || allowed.ends_with(':');
      if (uri == allowed || (prefix && uri.starts_with(allowed))) return Status::OK();
    }
    return Status::Invalid("This server was started with a list of sources it may open, and this is not one of them");
  }

  std::string QueryDatabase(const Call& call, dom::element args) {
    std::string_view uri, sql;
    if (StringArg(args, "uri", &uri) != Arg::kGiven || StringArg(args, "sql", &sql) != Arg::kGiven) return ToolError(call, "'uri' and 'sql' are required, as strings");
    int64_t max_rows = 1'000'000, preview_rows = 5;
    if (const auto wrong = ReadSizes(args, &max_rows, &preview_rows)) return ToolError(call, *wrong);

    // Optional: how the rows read as JSON-LD. Checked before the query runs.
    std::string_view subject, type, layout;
    const Arg has_subject = StringArg(args, "jsonldSubjectTemplate", &subject), has_type = StringArg(args, "jsonldType", &type);
    const Arg has_layout = StringArg(args, "jsonldLayout", &layout);
    if (has_subject == Arg::kWrong || has_type == Arg::kWrong) return ToolError(call, "jsonldSubjectTemplate and jsonldType must be strings");
    if (has_layout == Arg::kWrong || (has_layout == Arg::kGiven && layout != kLayoutFramedEntities && layout != kLayoutRdfQuads)) {
      return ToolError(call, "jsonldLayout is framed_entities or rdf_quads");
    }
    std::optional<Rfc6570Template> subject_template;
    if (has_subject == Arg::kGiven) {
      auto parsed = Rfc6570Template::Parse(subject);
      if (!parsed.ok()) return ToolError(call, parsed.status().message());
      subject_template = std::move(*parsed);
    }
    std::optional<VerifiedContext> context;
    if (dom::element given; Has(args.at_key("jsonldContext"), &given)) {
      auto verified = VerifyContext(simdjson::minify(given), std::nullopt, ContextPolicy{true, config_.contexts});
      if (!verified.ok()) return ToolError(call, verified.status().message());
      context = std::move(*verified);
    }

    if (const Status allowed = CheckSource(uri); !allowed.ok()) return ToolError(call, allowed.message());
    auto fetched = ExecuteSql(uri, std::string(sql), {max_rows, config_.max_result_bytes});
    if (!fetched.ok()) return ToolError(call, Redact(fetched.status().message(), uri));

    if (subject_template || context || has_type == Arg::kGiven || has_layout == Arg::kGiven) {
      // The description goes into the schema's metadata, where it travels with the table on every transport.
      auto metadata = fetched->schema->metadata() ? fetched->schema->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
      const auto set = [&](std::string_view key, std::string value) {
        if (const int at = metadata->FindKey(std::string(key)); at >= 0) (void)metadata->Delete(at);
        metadata->Append(std::string(key), std::move(value));
      };
      set(kMetaLayout, std::string(has_layout == Arg::kGiven ? layout : kLayoutFramedEntities));
      if (has_layout == Arg::kGiven && layout == kLayoutRdfQuads) {
        std::vector<RdfQuadView> none;  // with no rows, this checks that the columns are there and are text
        const auto empty = arrow::RecordBatch::MakeEmpty(fetched->schema);
        if (!empty.ok()) return ToolError(call, empty.status().message());
        if (const Status shaped = DecodeRdfQuads(**empty, &none); !shaped.ok()) return ToolError(call, shaped.message());
      }
      if (subject_template) {
        for (const auto& name : subject_template->variables()) {
          if (fetched->schema->GetFieldIndex(name) < 0) {
            return ToolError(call, std::format("jsonldSubjectTemplate uses '{}', and the result has no single column of that name", name));
          }
        }
        set(kMetaSubjectTemplate, std::string(subject));
      }
      if (context) {
        set(kMetaContext, context->json);
        set(kMetaContextSha256, context->sha256);  // whoever reads the table later can tell that it was not swapped
      }
      if (has_type == Arg::kGiven) set(kMetaType, std::string(type));
      fetched->schema = fetched->schema->WithMetadata(metadata);
      for (auto& batch : fetched->batches) batch = batch->ReplaceSchemaMetadata(metadata);
    }
    return Answer(call, uri, std::move(*fetched), preview_rows, max_rows);
  }

  std::string ScanObjectStorage(const Call& call, dom::element args) {
    std::string_view uri, format;
    if (StringArg(args, "uri", &uri) != Arg::kGiven) return ToolError(call, "'uri' is required, as a string");
    if (StringArg(args, "format", &format) == Arg::kWrong) return ToolError(call, "'format' must be parquet, ipc or csv");
    int64_t max_rows = 5'000'000, preview_rows = 5;
    if (const auto wrong = ReadSizes(args, &max_rows, &preview_rows)) return ToolError(call, *wrong);
    std::vector<std::string> columns;
    dom::element given;
    if (Has(args.at_key("columns"), &given)) {
      dom::array list;
      if (given.get_array().get(list) != simdjson::SUCCESS) return ToolError(call, "'columns' must be a list of column names");
      for (const dom::element item : list) {
        std::string_view column;
        if (item.get_string().get(column) != simdjson::SUCCESS) return ToolError(call, "'columns' must be a list of column names");
        columns.emplace_back(column);
      }
    }
    if (const Status allowed = CheckSource(uri); !allowed.ok()) return ToolError(call, allowed.message());
    auto fetched = ScanStorage(std::string(uri), format, columns, {max_rows, config_.max_result_bytes});
    if (!fetched.ok()) return ToolError(call, Redact(fetched.status().message(), uri));
    return Answer(call, uri, std::move(*fetched), preview_rows, max_rows);
  }

  /// A table to read: one of this server's own, or one that another server holds.
  struct Source {
    std::shared_ptr<arrow::RecordBatchReader> reader;
    std::shared_ptr<const Handle> local;  // set when the table is this server's own, and so already checked
  };

  /// Finds the table behind a handle id.
  ///
  /// A handle this server issued costs nothing: the table is already here. One that another server
  /// issued is read from that server's data plane, when the host passed its envelope along with the call
  /// (params._meta["io.github.josaum/arrow-inputs"][handleId]). The rows then never pass through the host.
  Result<Source> OpenSource(const Call& call, std::string_view id) const {
    if (!LooksLikeHandle(id)) return Status::Invalid("That is not an Arrow handle: ", id);
    if (auto handle = store_->Find(id)) {
      ARROW_ASSIGN_OR_RAISE(auto reader, arrow::RecordBatchReader::Make(handle->batches, handle->schema));
      return Source{std::move(reader), std::move(handle)};
    }
    dom::element envelope;
    if (!call.has_inputs || call.inputs.at_key(id).get(envelope) != simdjson::SUCCESS || !envelope.is_object()) {
      return Status::KeyError("Unknown or expired Arrow handle: ", id, ". Run the query again to get a new one.");
    }
    // The envelope has to be this handle's own: what is recorded as used must be what was read.
    std::string_view described;
    if (envelope.at_key("handleId").get_string().get(described) != simdjson::SUCCESS || described != id) {
      return Status::KeyError("Unknown or expired Arrow handle: ", id, ". The descriptor passed along with this call is for another handle.");
    }
    auto reader = OpenEnvelope(envelope);
    if (!reader.ok()) return Status::IOError("Could not fetch Arrow handle ", id, " from the server that holds it: ", reader.status().message());
    return Source{std::move(*reader), nullptr};
  }

  /// Opens what an envelope from another server describes: sealed shared memory, or Flight tickets.
  Result<std::shared_ptr<arrow::RecordBatchReader>> OpenEnvelope(dom::element envelope) const {
    std::string_view version, kind;
    dom::element transport;
    if (envelope.at_key("version").get_string().get(version) != simdjson::SUCCESS || version.substr(0, version.find('.')) != "1") {
      return Status::Invalid("its envelope is not version 1 of ", kExt);
    }
    if (envelope.at_key("transport").get(transport) != simdjson::SUCCESS || transport.at_key("kind").get_string().get(kind) != simdjson::SUCCESS) {
      return Status::Invalid("its envelope names no transport");
    }
    if (kind == kShmMemfd) {
#if defined(__linux__)
      std::string_view path, token, digest, algorithm;
      int64_t offset = 0, length = 0;
      if (StringArg(transport, "udsAncillaryPath", &path) != Arg::kGiven || StringArg(transport, "transferToken", &token) != Arg::kGiven ||
          IntArg(transport, "lengthBytes", &length) != Arg::kGiven || IntArg(transport, "offsetBytes", &offset) == Arg::kWrong) {
        return Status::Invalid("its shared-memory description is incomplete");
      }
      dom::element integrity;
      if (Has(envelope.at_key("integrity"), &integrity)) {
        if (StringArg(integrity, "algorithm", &algorithm) != Arg::kGiven || algorithm != "sha256" || StringArg(integrity, "footerDigestHex", &digest) != Arg::kGiven) {
          return Status::Invalid("its digest is not one this server can check");
        }
      }
      return mcp::adbc::ClaimSealedMemfdReader(std::string(path), token, offset, length, digest, BudgetPool::Instance());
#else
      return Status::Invalid("sealed shared memory needs Linux");
#endif
    }
    if (kind == "flight") {
      dom::array endpoints;
      if (transport.at_key("endpoints").get_array().get(endpoints) != simdjson::SUCCESS || endpoints.size() == 0) return Status::Invalid("its Flight description has no endpoints");
      // A result can be split over several tickets. They are read one after the other, in their order.
      std::vector<std::pair<std::vector<std::string>, std::string>> parts;
      for (const dom::element endpoint : endpoints) {
        std::string_view ticket;
        dom::array locations;
        if (StringArg(endpoint, "ticketBase64", &ticket) != Arg::kGiven || endpoint.at_key("locations").get_array().get(locations) != simdjson::SUCCESS) {
          return Status::Invalid("its Flight description is incomplete");
        }
        std::vector<std::string> uris;
        for (const dom::element location : locations) {
          std::string_view uri;
          if (location.get_string().get(uri) == simdjson::SUCCESS) uris.emplace_back(uri);
        }
        auto decoded = arrow::util::base64_decode(ticket);
        if (!decoded.ok()) return Status::Invalid("its Flight ticket is not base64");
        parts.emplace_back(std::move(uris), std::move(*decoded));
      }
      ARROW_ASSIGN_OR_RAISE(auto first, mcp::adbc::OpenFlightReader(parts[0].first, parts[0].second, config_.flight_hosts));
      if (parts.size() == 1) return first;
      return std::make_shared<FlightParts>(std::move(first), std::move(parts), config_.flight_hosts);
    }
    return Status::Invalid("this server reads shm-memfd and flight, not '", kind, "'");
  }

  /// Several Flight tickets as one stream.
  class FlightParts final : public arrow::RecordBatchReader {
   public:
    FlightParts(std::shared_ptr<arrow::RecordBatchReader> first, std::vector<std::pair<std::vector<std::string>, std::string>> parts, std::vector<std::string> hosts)
        : schema_(first->schema()), current_(std::move(first)), parts_(std::move(parts)), hosts_(std::move(hosts)) {}
    std::shared_ptr<arrow::Schema> schema() const override { return schema_; }
    Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
      while (true) {
        ARROW_RETURN_NOT_OK(current_->ReadNext(out));
        if (*out || ++at_ >= parts_.size()) return Status::OK();
        ARROW_ASSIGN_OR_RAISE(current_, mcp::adbc::OpenFlightReader(parts_[at_].first, parts_[at_].second, hosts_));
        if (!current_->schema()->Equals(*schema_, false)) return Status::Invalid("The parts of the table do not have the same columns");
      }
    }

   private:
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<arrow::RecordBatchReader> current_;
    std::vector<std::pair<std::vector<std::string>, std::string>> parts_;
    std::vector<std::string> hosts_;
    size_t at_ = 0;
  };

  std::string ExportJsonLd(const Call& call, dom::element args) {
    std::string_view id;
    if (StringArg(args, "handleId", &id) != Arg::kGiven) return ToolError(call, "'handleId' is required, as a string");
    DecodeOptions options;
    options.context_policy = ContextPolicy{true, config_.contexts};
    if (IntArg(args, "maxRows", &options.max_rows) == Arg::kWrong || options.max_rows < 1 || options.max_rows > 1000) {
      return ToolError(call, "maxRows must be an integer from 1 to 1000");
    }
    auto source = OpenSource(call, id);
    if (!source.ok()) return ToolError(call, source.status().message());
    BatchVector fetched;
    const BatchVector* batches = &fetched;
    if (source->local) {
      batches = &source->local->batches;
    } else {  // another server's table: read only the rows that will be written, and check them first
      int64_t rows = 0;
      while (rows < options.max_rows) {
        std::shared_ptr<arrow::RecordBatch> batch;
        if (const Status read = source->reader->ReadNext(&batch); !read.ok()) return ToolError(call, read.message());
        if (!batch) break;
        if (const Status valid = batch->ValidateFull(); !valid.ok()) return ToolError(call, std::format("The other server sent data that is not valid Arrow ({})", valid.message()));
        rows += batch->num_rows();
        fetched.push_back(std::move(batch));
      }
    }
    options.max_bytes = kExportBytes;
    mcp::jsonld_arrow::DecodeReport report;
    auto document = DecodeJsonLd(*source->reader->schema(), *batches, options, &report);
    if (!document.ok()) {
      return ToolError(call, document.status().IsCapacityError() ? document.status().message() + ". Read the table by its handle instead." : document.status().message());
    }
    // The document is the first block, whole and alone, so that it parses. What it leaves out is said after it.
    std::string note;
    if (report.cut_by_size) {
      note = std::format("This document has the first {} {} of the table: more did not fit in the {} an export may be. Read the rest by the handle.",
                         Grouped(report.rows), report.rows == 1 ? "row" : "rows", HumanBytes(kExportBytes));
    } else if (source->local && report.rows < source->local->rows) {
      note = std::format("This document has the first {} of the table's {} rows (maxRows).", Grouped(report.rows), Grouped(source->local->rows));
    }
    FastJsonWriter w = Begin(call, document->size() + 512);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(*document);
    w.WriteByte('}');
    if (!note.empty()) {
      w.WriteRaw(",{\"type\":\"text\",\"text\":");
      w.WriteJsonString(note);
      w.WriteByte('}');
    }
    w.WriteRaw("],\"isError\":false");
    return End(std::move(w), call);
  }

  /// Writes the table behind a handle into a database table, as Arrow from end to end.
  std::string IngestHandle(const Call& call, dom::element args) {
    std::string_view id, uri, table, text;
    if (StringArg(args, "handleId", &id) != Arg::kGiven || StringArg(args, "uri", &uri) != Arg::kGiven || StringArg(args, "table", &table) != Arg::kGiven) {
      return ToolError(call, "'handleId', 'uri' and 'table' are required, as strings");
    }
    mcp::adbc::IngestOptions options;
    options.table = std::string(table);
    if (options.table.empty()) return ToolError(call, "'table' cannot be empty");
    if (const Arg given = StringArg(args, "mode", &text); given == Arg::kGiven) {
      options.mode = std::string(text);
    } else if (given == Arg::kWrong) {
      return ToolError(call, "'mode' is create, append, replace or create_append");
    }
    if (mcp::adbc::IngestModeOption(options.mode) == nullptr) return ToolError(call, "'mode' is create, append, replace or create_append");
    if (const Arg given = StringArg(args, "schema", &text); given == Arg::kGiven) {
      options.db_schema = std::string(text);
    } else if (given == Arg::kWrong) {
      return ToolError(call, "'schema' must be a string");
    }
    if (const Arg given = StringArg(args, "catalog", &text); given == Arg::kGiven) {
      options.catalog = std::string(text);
    } else if (given == Arg::kWrong) {
      return ToolError(call, "'catalog' must be a string");
    }
    dom::element given;
    if (Has(args.at_key("columns"), &given)) {
      dom::array list;
      if (given.get_array().get(list) != simdjson::SUCCESS) return ToolError(call, "'columns' must be a list of column names");
      for (const dom::element item : list) {
        if (item.get_string().get(text) != simdjson::SUCCESS) return ToolError(call, "'columns' must be a list of column names");
        options.columns.emplace_back(text);
      }
    }
    if (Has(args.at_key("rename"), &given)) {
      dom::object names;
      if (given.get_object().get(names) != simdjson::SUCCESS) return ToolError(call, "'rename' must be an object of old name to new name");
      for (const auto name : names) {
        if (name.value.get_string().get(text) != simdjson::SUCCESS) return ToolError(call, "'rename' must be an object of old name to new name");
        options.rename.emplace_back(std::string(name.key), std::string(text));
      }
    }
    if (IntArg(args, "maxRows", &options.max_rows) == Arg::kWrong || options.max_rows < 1) return ToolError(call, "maxRows must be an integer of at least 1");
    int64_t connections = 1;
    if (IntArg(args, "parallelConnections", &connections) == Arg::kWrong || connections < 1 || connections > 16) {
      return ToolError(call, "parallelConnections must be an integer from 1 to 16");
    }
    options.parallel_connections = static_cast<int>(connections);
    bool release = false;
    if (Has(args.at_key("releaseSourceHandle"), &given) && given.get_bool().get(release) != simdjson::SUCCESS) {
      return ToolError(call, "releaseSourceHandle must be true or false");
    }

    if (const Status allowed = CheckSource(uri); !allowed.ok()) return ToolError(call, allowed.message());
    const auto target = mcp::adbc::ResolveTarget(uri);
    if (!target.ok()) return ToolError(call, target.status().message());
    auto source = OpenSource(call, id);
    if (!source.ok()) return ToolError(call, source.status().message());

    const auto started = Clock::now();
    // What another process sent is checked batch by batch on its way to the driver.
    const auto outcome = mcp::adbc::IngestStream(*target, source->reader, options, /*validate=*/!source->local, BudgetPool::Instance());
    if (!outcome.ok()) return ToolError(call, Redact(outcome.status().message(), uri));
    const auto ended = Clock::now();
    const bool released = release && source->local && store_->Release({std::string(id)}) > 0;

    std::string summary = std::format("Wrote {} {} from {} into table {} ({}) of {}", Grouped(outcome->rows_written), outcome->rows_written == 1 ? "row" : "rows", id,
                                      options.table, options.mode, Redact(std::string(uri), uri));
    summary += outcome->connections > 1 ? std::format(", over {} connections and without a transaction.", outcome->connections)
               : outcome->transactional ? std::string(", in one transaction.") : std::string(". The database did not offer a transaction.");
    if (outcome->truncated) summary += std::format(" The source has more: only the first {} rows were written (maxRows).", Grouped(options.max_rows));
    if (released) summary += " The source handle was released.";
    if (release && !source->local) summary += " The source handle belongs to another server, which keeps it until its lease ends.";

    FastJsonWriter w = Begin(call, 2048);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(summary);
    w.WriteRaw(",\"annotations\":{\"audience\":[\"assistant\"],\"priority\":0.9}}]");
    // What happened, as a PROV-O activity: which table was used, what was generated, and when.
    w.WriteRaw(",\"structuredContent\":{\"@context\":{\"@version\":1.1,\"@vocab\":");
    w.WriteJsonString(kResultVocab);
    w.WriteRaw(",\"dcat\":\"http://www.w3.org/ns/dcat#\",\"prov\":\"http://www.w3.org/ns/prov#\",\"dcterms\":\"http://purl.org/dc/terms/\"},\"@id\":");
    w.WriteJsonString("urn:mcp:arrow:activity:" + NewHandleId().substr(4));
    w.WriteRaw(",\"@type\":[\"prov:Activity\",\"AdbcBindStreamIngest\"],\"prov:used\":{\"@id\":");
    w.WriteJsonString(std::format("urn:mcp:arrow:{}", id));
    w.WriteRaw("},\"prov:generated\":{\"@type\":[\"dcat:Dataset\",\"prov:Entity\"],\"dcterms:title\":");
    w.WriteJsonString(options.table);
    w.WriteRaw(",\"prov:atLocation\":");
    w.WriteJsonString(Redact(std::string(uri), uri));
    w.WriteRaw("},\"prov:startedAtTime\":");
    w.WriteJsonString(Iso(started));
    w.WriteRaw(",\"prov:endedAtTime\":");
    w.WriteJsonString(Iso(ended));
    w.WriteRaw(",\"handleId\":");
    w.WriteJsonString(id);
    w.WriteRaw(",\"table\":");
    w.WriteJsonString(options.table);
    w.WriteRaw(",\"mode\":");
    w.WriteJsonString(options.mode);
    w.WriteRaw(",\"rowsWritten\":");
    w.WriteInt64(outcome->rows_written);
    if (outcome->rows_affected >= 0) {
      w.WriteRaw(",\"rowsAffected\":");
      w.WriteInt64(outcome->rows_affected);
    }
    w.WriteRaw(",\"columns\":[");
    for (int i = 0; i < outcome->schema->num_fields(); ++i) {
      if (i > 0) w.WriteByte(',');
      w.WriteRaw("{\"name\":");
      w.WriteJsonString(outcome->schema->field(i)->name());
      w.WriteRaw(",\"arrowType\":");
      w.WriteJsonString(outcome->schema->field(i)->type()->ToString());
      w.WriteRaw(",\"nullable\":");
      w.WriteBool(outcome->schema->field(i)->nullable());
      w.WriteByte('}');
    }
    w.WriteRaw("],\"truncated\":");
    w.WriteBool(outcome->truncated);
    w.WriteRaw(",\"transactional\":");
    w.WriteBool(outcome->transactional);
    w.WriteRaw(",\"connections\":");
    w.WriteInt64(outcome->connections);
    if (!outcome->vendor.empty()) {
      w.WriteRaw(",\"vendor\":");
      w.WriteJsonString(outcome->vendor);
    }
    w.WriteRaw(",\"sourceReleased\":");
    w.WriteBool(released);
    w.WriteRaw("},\"isError\":false");
    return End(std::move(w), call);
  }

  // ------------------------------------------------------------------------------------------ answers

  enum class Route { kSummary, kInline, kSharedMemory, kFlightUds, kFlightTcp };

  /// Turns what a source returned into a handle and the tool result that describes it.
  ///
  /// The result has three readers. `content` is for the model: a summary with the first rows.
  /// `structuredContent` is the same description as data. `_meta` carries the envelope that tells the
  /// client program where the bytes are; it is only written for clients that said they can fetch.
  std::string Answer(const Call& call, std::string_view source, Fetched fetched, int64_t preview_rows, int64_t max_rows) {
    if (const Status admitted = Admit(fetched); !admitted.ok()) return ToolError(call, admitted.message());
    auto handle = std::make_shared<Handle>();
    handle->id = NewHandleId();
    handle->schema = std::move(fetched.schema);
    handle->batches = std::move(fetched.batches);
    handle->rows = fetched.rows;
    handle->bytes = fetched.bytes;

    // Where this client gets the rows. The first way on this server's list that the client accepts wins;
    // small results go in the message itself.
    Route route = Route::kSummary;
    if (call.offer.present) {
      const bool same_machine = !call.offer.host_id || *call.offer.host_id == host_id_;
      if (handle->bytes < std::max(config_.inline_threshold, call.offer.inline_threshold)) {
        route = Route::kInline;
      } else {
#if defined(__linux__)
        if (same_machine && !claim_path_.empty() && call.offer.Accepts(kShmMemfd)) {
          if (const Status shared = ShareSealed(*handle); shared.ok()) {
            route = Route::kSharedMemory;
          } else {
            std::fprintf(stderr, "arrow_mcp_server: shared memory was not used: %s\n", shared.ToString().c_str());
          }
        }
#endif
        if (route == Route::kSummary && same_machine && !uds_location_.empty() && call.offer.Accepts(kFlightUds)) route = Route::kFlightUds;
        if (route == Route::kSummary && !tcp_location_.empty() && call.offer.Accepts(kFlightGrpc)) route = Route::kFlightTcp;
      }
    }

    const std::shared_ptr<const Handle> held = handle;
    const HandleStore::Lease lease = store_->Add(std::move(handle));
    const std::vector<std::string> names = UniqueFieldNames(*held->schema);

    // ---- content: what the model reads in place of the data
    std::string text;
    if (held->schema->num_fields() == 0) {
      text = fetched.rows_affected >= 0 ? std::format("The statement ran and changed {} rows. It returned no table.", Grouped(fetched.rows_affected))
                                        : std::string("The statement ran. It returned no table.");
    } else {
      text = std::format("{} {} in {} {} ({}), held as Arrow handle {} until {}.", Grouped(held->rows), held->rows == 1 ? "row" : "rows",
                         held->schema->num_fields(), held->schema->num_fields() == 1 ? "column" : "columns", HumanBytes(held->bytes), held->id,
                         Iso(lease.expires));
      if (fetched.truncated) {
        text += held->rows >= max_rows ? std::format(" The source has more: the result was cut at maxRows={}.", max_rows)
                                       : std::format(" The source has more: the result was cut at this server's limit of {}.", HumanBytes(config_.max_result_bytes));
      }
      std::string fields;
      for (int i = 0; i < held->schema->num_fields(); ++i) {
        if (i > 0) fields += ", ";
        fields += names[i] + ": " + held->schema->field(i)->type()->ToString();
      }
      if (fields.size() > 2000) fields = fields.substr(0, 1997) + "...";
      text += "\nSchema: [" + fields + "]";

      // The first rows, one JSON object a line. Long values are cut: this is to look at, not to compute with.
      FastJsonWriter rows;
      int64_t shown = 0;
      const JsonValueOptions brief{200, 16, 4};
      for (const auto& batch : held->batches) {
        for (int64_t row = 0; row < batch->num_rows() && shown < preview_rows && rows.size() < 16 * 1024; ++row, ++shown) {
          rows.WriteByte('\n');
          if (const Status written = WriteJsonRow(*batch, row, names, rows, brief); !written.ok()) return ToolError(call, written.message());
        }
      }
      if (shown > 0) {
        text += shown == held->rows ? (shown == 1 ? std::string("\nThe row:") : std::format("\nAll {} rows:", shown)) : std::format("\nFirst {} rows:", shown);
        text += rows.Finish();
      }
      if (route == Route::kInline) {
        text += "\nEvery row is in structuredContent.rows.";
      } else if (shown < held->rows) {
        text += "\nThe other rows are not in this message. Pass the handle to a tool that accepts one";
        if (config_.handle_tickets && !tcp_location_.empty()) {
          text += std::format(", or read them all with Arrow Flight: DoGet at {} with the handle as the ticket", tcp_location_);
        }
        text += ".";
      }
    }

    FastJsonWriter w = Begin(call, text.size() + 2048);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(text);
    w.WriteRaw(",\"annotations\":{\"audience\":[\"assistant\"],\"priority\":0.9}}]");

    // ---- structuredContent: the same description as data, which also reads as a JSON-LD 1.1 node
    w.WriteRaw(",\"structuredContent\":{\"@context\":{\"@version\":1.1,\"@vocab\":");
    w.WriteJsonString(kResultVocab);
    w.WriteRaw(",\"dcat\":\"http://www.w3.org/ns/dcat#\",\"prov\":\"http://www.w3.org/ns/prov#\",\"dcterms\":\"http://purl.org/dc/terms/\"},\"@id\":");
    w.WriteJsonString("urn:mcp:arrow:" + held->id);
    w.WriteRaw(",\"@type\":[\"dcat:Dataset\",\"prov:Entity\"],\"handleId\":");
    w.WriteJsonString(held->id);
    w.WriteRaw(",\"rowCount\":");
    w.WriteInt64(held->rows);
    w.WriteRaw(",\"byteSize\":");
    w.WriteInt64(held->bytes);
    w.WriteRaw(",\"columns\":[");
    for (int i = 0; i < held->schema->num_fields(); ++i) {
      if (i > 0) w.WriteByte(',');
      w.WriteRaw("{\"name\":");
      w.WriteJsonString(held->schema->field(i)->name());
      w.WriteRaw(",\"arrowType\":");
      w.WriteJsonString(held->schema->field(i)->type()->ToString());
      w.WriteRaw(",\"nullable\":");
      w.WriteBool(held->schema->field(i)->nullable());
      w.WriteByte('}');
    }
    w.WriteRaw("],\"expiresAt\":");
    w.WriteJsonString(Iso(lease.expires));
    w.WriteRaw(",\"truncated\":");
    w.WriteBool(fetched.truncated);
    if (fetched.rows_affected >= 0) {
      w.WriteRaw(",\"rowsAffected\":");
      w.WriteInt64(fetched.rows_affected);
    }
    w.WriteRaw(",\"prov:hadPrimarySource\":");
    w.WriteJsonString(Redact(std::string(source), source));
    w.WriteRaw(",\"prov:generatedAtTime\":");
    w.WriteJsonString(Iso(lease.issued));
    w.WriteRaw(",\"dcterms:valid\":");
    w.WriteJsonString(Iso(lease.expires));
    if (config_.handle_tickets && !tcp_location_.empty()) {
      w.WriteRaw(",\"flightLocation\":");
      w.WriteJsonString(tcp_location_);
    }
    if (route == Route::kInline) {
      w.WriteRaw(",\"rows\":[");
      bool first = true;
      for (const auto& batch : held->batches) {
        for (int64_t row = 0; row < batch->num_rows(); ++row) {
          if (!std::exchange(first, false)) w.WriteByte(',');
          if (const Status written = WriteJsonRow(*batch, row, names, w); !written.ok()) return ToolError(call, written.message());
        }
      }
      w.WriteByte(']');
    }
    w.WriteRaw("},\"isError\":false");

    // ---- _meta: where the bytes are. Socket paths, tokens and signed tickets appear only here.
    if (route == Route::kSummary || route == Route::kInline) return End(std::move(w), call);
    FastJsonWriter envelope(1024);
    envelope.WriteKey(kExt);
    WriteEnvelope(envelope, *held, lease, route);
    return End(std::move(w), call, envelope.Finish());
  }

  void WriteEnvelope(FastJsonWriter& w, const Handle& handle, HandleStore::Lease lease, Route route) const {
    const bool shared = route == Route::kSharedMemory;
    w.WriteRaw("{\"version\":");
    w.WriteJsonString(kEnvelopeVersion);
    w.WriteRaw(",\"handleId\":");
    w.WriteJsonString(handle.id);
    w.WriteRaw(shared ? ",\"format\":{\"ipcFraming\":\"file\"" : ",\"format\":{\"ipcFraming\":\"stream\"");
    w.WriteRaw(",\"metadataVersion\":\"V5\",\"compression\":\"none\"");
    if (const auto schema = arrow::ipc::SerializeSchema(*handle.schema); schema.ok()) {
      w.WriteRaw(",\"schemaIpcBase64\":");
      w.WriteJsonString(arrow::util::base64_encode(std::string_view(**schema)));
    }
    w.WriteRaw("},\"stats\":{\"numRows\":");
    w.WriteInt64(handle.rows);
    w.WriteRaw(",\"numBatches\":");
    w.WriteUint64(handle.batches.size());
    w.WriteRaw(",\"totalBytes\":");
    w.WriteInt64(handle.bytes);
    w.WriteRaw("},\"lease\":{\"issuedAt\":");
    w.WriteJsonString(Iso(lease.issued));
    w.WriteRaw(",\"expiresAt\":");
    w.WriteJsonString(Iso(lease.expires));
    w.WriteRaw(",\"releasePolicy\":\"explicit_or_ttl\"}");
    if (shared) {
      w.WriteRaw(",\"integrity\":{\"algorithm\":\"sha256\",\"footerDigestHex\":");
      w.WriteJsonString(handle.digest_hex);
      w.WriteRaw("},\"transport\":{\"kind\":\"shm-memfd\",\"udsAncillaryPath\":");
      w.WriteJsonString(claim_path_);
      w.WriteRaw(",\"transferToken\":");
      w.WriteJsonString(detail::HexLower(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(handle.token.data()), handle.token.size())));
      w.WriteRaw(",\"offsetBytes\":0,\"lengthBytes\":");
      w.WriteInt64(handle.bytes);
      w.WriteRaw(",\"seals\":[\"F_SEAL_WRITE\",\"F_SEAL_SHRINK\",\"F_SEAL_GROW\",\"F_SEAL_SEAL\"]}}");
      return;
    }
    w.WriteRaw(",\"transport\":{\"kind\":\"flight\",\"descriptor\":{\"type\":\"PATH\",\"path\":[\"mcp-arrow\",");
    w.WriteJsonString(handle.id);
    w.WriteRaw("]},\"ordered\":true,\"endpoints\":[{\"ticketBase64\":");
    w.WriteJsonString(arrow::util::base64_encode(signer_->Sign(handle.id)));
    w.WriteRaw(",\"locations\":[");
    w.WriteJsonString(route == Route::kFlightUds ? uds_location_ : tcp_location_);
    w.WriteRaw("],\"expirationTime\":");
    w.WriteJsonString(Iso(lease.expires));
    w.WriteRaw("}]}}");
  }

  const Config config_;
  const std::shared_ptr<HandleStore> store_;
  const std::shared_ptr<const TicketSigner> signer_;
  const std::string tcp_location_, uds_location_, claim_path_;
  const std::string host_id_;
  const std::string tools_;
  std::mutex mutex_;
  Offer handshake_offer_;
};

// ============================================================================================ stdio

/// Writes responses to the client, one JSON document a line, whole lines at a time.
class Output {
 public:
  explicit Output(int fd) : fd_(fd) {}

  void Send(std::string line) {
    if (line.empty()) return;
    line.push_back('\n');
    const std::lock_guard lock(mutex_);
    size_t sent = 0;
    while (sent < line.size()) {
      const ssize_t wrote = ::write(fd_, line.data() + sent, line.size() - sent);
      if (wrote < 0 && errno == EINTR) continue;
      if (wrote <= 0) return;  // the client is gone; reading stdin will say so too
      sent += static_cast<size_t>(wrote);
    }
  }

 private:
  int fd_;
  std::mutex mutex_;
};

/// Reads newline-delimited messages, until the client closes the stream or a signal says to stop.
class LineReader {
 public:
  enum class Next { kLine, kTooLong, kEnd, kStopped };

  LineReader(int fd, int stop_fd, size_t max_line) : fd_(fd), stop_fd_(stop_fd), max_line_(max_line) {}

  Next Read(std::string* line) {
    while (true) {
      if (const size_t newline = buffer_.find('\n', scanned_); newline != std::string::npos) {
        const bool skipped = std::exchange(skipping_, false);
        line->assign(buffer_, 0, newline);
        buffer_.erase(0, newline + 1);
        scanned_ = 0;
        if (skipped) return Next::kTooLong;
        if (!line->empty() && line->back() == '\r') line->pop_back();
        if (line->empty()) continue;
        return Next::kLine;
      }
      scanned_ = buffer_.size();
      if (buffer_.size() > max_line_) {  // drop what there is, and the rest of the line as it comes
        buffer_.clear();
        scanned_ = 0;
        skipping_ = true;
      }
      if (ended_) return Next::kEnd;
      pollfd watched[2] = {{fd_, POLLIN, 0}, {stop_fd_, POLLIN, 0}};
      if (::poll(watched, 2, -1) < 0) {
        if (errno == EINTR) continue;
        return Next::kEnd;
      }
      if ((watched[1].revents & POLLIN) != 0) return Next::kStopped;
      char chunk[65536];
      const ssize_t got = ::read(fd_, chunk, sizeof(chunk));
      if (got < 0 && (errno == EINTR || errno == EAGAIN)) continue;
      if (got <= 0) {
        ended_ = true;
        if (!buffer_.empty() && !skipping_) buffer_.push_back('\n');  // a last message without its newline
        continue;
      }
      buffer_.append(chunk, static_cast<size_t>(got));
    }
  }

 private:
  int fd_, stop_fd_;
  size_t max_line_;
  std::string buffer_;
  size_t scanned_ = 0;
  bool skipping_ = false, ended_ = false;
};

int g_stop_pipe[2] = {-1, -1};

extern "C" void OnStopSignal(int) {
  const char byte = 1;
  (void)!::write(g_stop_pipe[1], &byte, 1);
}

/// A private directory for this process's sockets: in $XDG_RUNTIME_DIR, or else in the temporary directory.
std::string MakeRuntimeDirectory() {
  std::vector<std::string> bases;
  if (const char* runtime = std::getenv("XDG_RUNTIME_DIR"); runtime != nullptr && ::access(runtime, W_OK) == 0) bases.emplace_back(runtime);
  std::error_code ignored;
  bases.push_back(std::filesystem::temp_directory_path(ignored).string());
  bases.emplace_back("/tmp");
  for (const auto& base : bases) {
    std::string path = base + "/mcpa-XXXXXX";
    if (path.size() + sizeof("/flight.sock") > sizeof(sockaddr_un{}.sun_path)) continue;  // a Unix socket path is short
    if (::mkdtemp(path.data()) != nullptr) return path;  // mode 0700
  }
  return {};
}

constexpr std::string_view kUsage = R"(Usage: arrow_mcp_server [options]

An MCP server on stdin and stdout. It runs SQL through Arrow ADBC, reads Parquet, Arrow IPC and CSV
from object storage, and writes either into a database table. Tools answer with a summary and a handle;
the rows are served from sealed shared memory and over Arrow Flight.

  --flight-uri URI         Where Flight listens for TCP. Default grpc+tcp://127.0.0.1:0 (any free port).
  --flight-advertise URI   The address clients should use, if it differs from where Flight listens.
  --private-tickets        Do not accept a handle id as a Flight ticket, and do not tell the model where
                           Flight is. Only clients that speak the io.github.josaum/arrow extension can
                           then fetch rows.
  --allow SOURCE           Only open this source, to read or to write. Repeat for more. A SOURCE ending in
                           '/' or ':' allows everything under it: --allow profile:// --allow s3://reports/
  --allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Repeat for more;
                           '*' is any host. Without it, only this machine.
  --allow-context URL      A table's JSON-LD context may refer to the context at URL. Repeat for more.
                           Without it, a context has to be written out in full.
  --lease-seconds N        How long a handle lives unless its client extends it. Default 180.
  --inline-threshold N     Results smaller than N bytes go to data-plane clients as plain rows. Default 32768.
  --max-result-bytes N     One result keeps at most about this much; the answer says when it was cut. Default 1 GiB.
  --max-held-bytes N       All handles together keep at most this much; the oldest go first. Default 4 GiB.
  --version, --help
)";

Result<Config> ParseArguments(int argc, char** argv) {
  Config config;
  const auto number = [](std::string_view name, const char* text, int64_t minimum, int64_t* out) -> Status {
    char* end = nullptr;
    errno = 0;
    const long long value = std::strtoll(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < minimum) return Status::Invalid(name, " needs a whole number of at least ", minimum);
    *out = value;
    return Status::OK();
  };
  for (int i = 1; i < argc; ++i) {
    const std::string_view name = argv[i];
    if (name == "--private-tickets") {
      config.handle_tickets = false;
      continue;
    }
    if (i + 1 >= argc) return Status::Invalid(name, name.starts_with("--") ? " needs a value, or is not an option" : " is not an option");
    const char* value = argv[++i];
    if (name == "--flight-uri") {
      config.flight_uri = value;
    } else if (name == "--flight-advertise") {
      config.flight_advertise = value;
    } else if (name == "--allow") {
      config.allow.emplace_back(value);
    } else if (name == "--allow-flight-host") {
      config.flight_hosts.emplace_back(value);
    } else if (name == "--allow-context") {
      config.contexts.emplace_back(value);
    } else if (name == "--lease-seconds") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, &config.lease_seconds));
    } else if (name == "--inline-threshold") {
      ARROW_RETURN_NOT_OK(number(name, value, 0, &config.inline_threshold));
    } else if (name == "--max-result-bytes") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, &config.max_result_bytes));
    } else if (name == "--max-held-bytes") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, &config.max_held_bytes));
    } else {
      return Status::Invalid(name, " is not an option");
    }
  }
  return config;
}

/// Starts Flight on TCP. Returns the server and the address to give clients.
Result<std::pair<std::unique_ptr<HandleFlightService>, std::string>> StartTcpFlight(const Config& config, const std::shared_ptr<HandleStore>& store,
                                                                                    const std::shared_ptr<const TicketSigner>& signer) {
  arrow::util::Uri uri;
  ARROW_RETURN_NOT_OK(uri.Parse(config.flight_uri));
  if (uri.scheme() != "grpc" && uri.scheme() != "grpc+tcp") {
    return Status::Invalid("--flight-uri must be grpc://host:port or grpc+tcp://host:port. Flight is also served on a Unix socket by itself; TLS is not built in.");
  }
  ARROW_ASSIGN_OR_RAISE(const auto location, arrow::flight::Location::Parse(config.flight_uri));
  auto service = std::make_unique<HandleFlightService>(store, signer, config.handle_tickets);
  ARROW_RETURN_NOT_OK(service->Init(arrow::flight::FlightServerOptions(location)));
  const std::string host = uri.host();
  if (host != "127.0.0.1" && host != "localhost" && host != "::1") {
    std::fprintf(stderr, "arrow_mcp_server: Flight listens on %s without TLS or sign-in. Anyone who can reach it and holds a ticket can read the rows.\n",
                 host.c_str());
  }
  std::string advertise = config.flight_advertise;
  if (advertise.empty()) {
    advertise = std::format("{}://{}:{}", uri.scheme(), host.find(':') != std::string::npos ? "[" + host + "]" : host, service->port());
  }
  return std::make_pair(std::move(service), std::move(advertise));
}

int Run(const Config& config) {
  // Responses go to the client on the descriptor stdout had. Anything a driver or library prints on
  // stdout would corrupt the protocol, so from here on stdout is stderr.
  const int out_fd = ::fcntl(STDOUT_FILENO, F_DUPFD_CLOEXEC, 3);
  if (out_fd < 0 || ::dup2(STDERR_FILENO, STDOUT_FILENO) < 0) {
    std::perror("arrow_mcp_server: stdout");
    return 1;
  }
  ::signal(SIGPIPE, SIG_IGN);
  if (::pipe(g_stop_pipe) != 0) return 1;
  for (const int fd : g_stop_pipe) ::fcntl(fd, F_SETFD, FD_CLOEXEC);
  ::fcntl(g_stop_pipe[1], F_SETFL, O_NONBLOCK);
  struct sigaction action {};
  action.sa_handler = OnStopSignal;
  ::sigaction(SIGTERM, &action, nullptr);
  ::sigaction(SIGINT, &action, nullptr);

  const auto fail = [](std::string_view what, const Status& status) {
    std::fprintf(stderr, "arrow_mcp_server: %s: %s\n", std::string(what).c_str(), status.ToString().c_str());
    return 1;
  };
  if (const Status st = arrow::compute::Initialize(); !st.ok()) return fail("Arrow could not start", st);
  // Reading object storage is waiting on many requests at once: give Arrow's I/O pool the threads for it.
  const int cores = static_cast<int>(std::max(4U, std::thread::hardware_concurrency()));
  (void)arrow::SetCpuThreadPoolCapacity(cores);
  (void)arrow::io::SetIOThreadPoolCapacity(std::max(64, cores * 4));
  BudgetPool::Instance(config.max_held_bytes + config.max_result_bytes);

  auto store = std::make_shared<HandleStore>(std::chrono::seconds(config.lease_seconds), config.max_held_bytes);
  auto signer = std::make_shared<const TicketSigner>();

  auto tcp = StartTcpFlight(config, store, signer);
  if (!tcp.ok()) return fail("Flight could not start", tcp.status());

  // Same-machine transports live in a directory only this user can enter.
  const std::string directory = MakeRuntimeDirectory();
  std::unique_ptr<HandleFlightService> uds_flight;
  std::string uds_location, claim_path;
  if (directory.empty()) {
    std::fputs("arrow_mcp_server: no private directory for sockets; shared memory and Flight over Unix sockets are off\n", stderr);
  } else {
    const std::string socket = directory + "/flight.sock";
    auto service = std::make_unique<HandleFlightService>(store, signer, config.handle_tickets);
    const auto location = arrow::flight::Location::ForGrpcUnix(socket);
    if (const Status st = location.ok() ? service->Init(arrow::flight::FlightServerOptions(*location)) : location.status(); st.ok()) {
      uds_flight = std::move(service);
      uds_location = "grpc+unix://" + socket;
    } else {
      std::fprintf(stderr, "arrow_mcp_server: Flight over a Unix socket is off: %s\n", st.ToString().c_str());
    }
  }
#if defined(__linux__)
  std::unique_ptr<ClaimSocket> claims;
  if (!directory.empty()) {
    claims = std::make_unique<ClaimSocket>(directory + "/fd.sock", store);
    if (const Status st = claims->Start(); st.ok()) {
      claim_path = claims->path();
    } else {
      std::fprintf(stderr, "arrow_mcp_server: shared memory is off: %s\n", st.ToString().c_str());
      claims.reset();
    }
  }
#endif

  Server server(config, store, signer, tcp->second, uds_location, claim_path);
  Output output(out_fd);
  auto workers = arrow::internal::ThreadPool::Make(8);
  if (!workers.ok()) return fail("Could not start worker threads", workers.status());

  // Tool calls run side by side; everything else is answered in the order it arrives, so that a
  // handshake is always finished before the calls that follow it.
  std::mutex running_mutex;
  std::condition_variable running_changed;
  int running = 0;
  LineReader reader(STDIN_FILENO, g_stop_pipe[0], size_t{64} << 20);
  std::string line;
  bool stopped = false;
  while (true) {
    const LineReader::Next next = reader.Read(&line);
    stopped = next == LineReader::Next::kStopped;
    if (stopped || next == LineReader::Next::kEnd) break;
    if (next == LineReader::Next::kTooLong) {
      output.Send(R"({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"The message is longer than 64 MiB"}})");
      continue;
    }
    auto message = std::make_shared<Message>(line);
    if (!Server::IsToolCall(*message)) {
      output.Send(server.Dispatch(*message));
      continue;
    }
    {
      const std::lock_guard lock(running_mutex);
      ++running;
    }
    const Status spawned = (*workers)->Spawn([&, message] {
      output.Send(server.Dispatch(*message));
      const std::lock_guard lock(running_mutex);
      --running;
      running_changed.notify_all();
    });
    if (!spawned.ok()) {
      const std::lock_guard lock(running_mutex);
      --running;
    }
  }

  // No more requests will come. Calls that are running may still be answered: a client that closed its
  // end can go on reading. But a query that never returns must not keep this process alive, and a signal
  // means go now.
  bool idle;
  {
    std::unique_lock lock(running_mutex);
    idle = running_changed.wait_for(lock, std::chrono::seconds(stopped ? 3 : 30), [&] { return running == 0; });
  }
#if defined(__linux__)
  claims.reset();
#endif
  std::error_code ignored;
  if (!directory.empty()) std::filesystem::remove_all(directory, ignored);
  if (!idle) std::_Exit(0);
  (void)(*workers)->Shutdown();
  (void)tcp->first->Shutdown();
  if (uds_flight) (void)uds_flight->Shutdown();
  store->Clear();
  arrow::fs::EnsureFinalized();  // S3 has to be shut down before the process ends
  return 0;
}

}  // namespace mcp::hyperplane

int main(int argc, char** argv) {
  using namespace mcp::hyperplane;
  for (int i = 1; i < argc; ++i) {
    const std::string_view argument = argv[i];
    if (argument == "--help" || argument == "-h") {
      std::fwrite(kUsage.data(), 1, kUsage.size(), stdout);
      return 0;
    }
    if (argument == "--version") {
      std::printf("arrow_mcp_server %s (Apache Arrow %s, MCP %s)\n", std::string(kServerVersion).c_str(), ARROW_VERSION_STRING,
                  std::string(kModernVersion).c_str());
      return 0;
    }
  }
  const auto config = ParseArguments(argc, argv);
  if (!config.ok()) {
    std::fprintf(stderr, "arrow_mcp_server: %s\n\n%s", config.status().message().c_str(), std::string(kUsage).c_str());
    return 2;
  }
  return Run(*config);
}
