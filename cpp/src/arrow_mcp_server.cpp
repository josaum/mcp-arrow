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
#include "result_limits.hpp"

#include <arrow/api.h>
#include <arrow/array/array_dict.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api.h>
#include <arrow/compute/initialize.h>
#include <arrow/dataset/api.h>
#include <arrow/filesystem/api.h>
#include <arrow/flight/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/async_generator.h>
#include <arrow/util/cancel.h>
#include <arrow/util/config.h>
#include <arrow/util/thread_pool.h>
#include <arrow/util/uri.h>

#include <parquet/properties.h>

#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/resource.h>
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
#include <charconv>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <functional>
#include <list>
#include <future>
#include <iterator>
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
using mcp::results::BatchVector;
using mcp::results::Collector;
using mcp::results::Fetched;
using mcp::results::Limits;
using mcp::results::OrderedParts;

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
constexpr size_t kExportBytes = 256'000;
/// The most that the rows of a small result may take in a message, where there is another way to pass them,
/// and the most they may take at all.
constexpr int64_t kInlineRowsBytes = 1 << 20, kMessageRowsBytes = 16 << 20;
constexpr std::string_view kShmMemfd = "shm-memfd";
constexpr std::string_view kFlightUds = "flight-uds";
constexpr std::string_view kFlightGrpc = "flight-grpc";
/// How the address of Flight on a Unix socket starts.
constexpr std::string_view kUnixScheme = "grpc+unix:";
// MCP.
constexpr std::string_view kModernVersion = "2026-07-28";
constexpr std::array<std::string_view, 4> kHandshakeVersions = {"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"};
/// The one version of MCP that has JSON-RPC batches, and asks every server to accept them.
constexpr std::string_view kBatchVersion = "2025-03-26";
constexpr std::string_view kProtocolVersionKey = "io.modelcontextprotocol/protocolVersion";
constexpr std::string_view kClientCapabilitiesKey = "io.modelcontextprotocol/clientCapabilities";
constexpr std::string_view kServerInfoKey = "io.modelcontextprotocol/serverInfo";
constexpr int kParseError = -32700, kInvalidRequest = -32600, kMethodNotFound = -32601, kInvalidParams = -32602;
constexpr int kUnsupportedProtocolVersion = -32022;

/// The JSON-LD context of a result's structuredContent. Its plain terms are defined where the data plane is
/// described. The columns keep their order. The rows are data and nothing else: they are a JSON literal, so
/// that no column of theirs is read as a term, or as a keyword such as "@context". What a table was derived
/// from and where it is are references, not texts, so that the answers of several calls make one graph.
constexpr std::string_view kResultContext =
    R"({"@version":1.1,"@vocab":"https://github.com/josaum/mcp-arrow/blob/main/docs/data-plane.md#","dcat":"http://www.w3.org/ns/dcat#",)"
    R"("prov":"http://www.w3.org/ns/prov#","dcterms":"http://purl.org/dc/terms/","columns":{"@container":"@list"},"rows":{"@type":"@json"},)"
    R"("prov:wasDerivedFrom":{"@type":"@id"},"prov:hadPrimarySource":{"@type":"@id"},"prov:atLocation":{"@type":"@id"},)"
    R"("prov:generatedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},"prov:startedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},)"
    R"("prov:endedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},"dcterms:valid":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"}})";

struct Config {
  std::string flight_uri = "grpc+tcp://127.0.0.1:0";
  std::string flight_advertise;
  /// Whether a handle id is itself a Flight ticket, and results say where to redeem it.
  bool handle_tickets = true;
  int64_t lease_seconds = 180;
  /// How long running calls and clients fetching rows may go on after the input has ended.
  int64_t drain_seconds = 30;
  int64_t inline_threshold = 32 * 1024;
  int64_t max_result_bytes = int64_t{1} << 30;
  int64_t max_held_bytes = int64_t{4} << 30;
  /// When not empty, the only sources tools may open. An entry ending in '/' allows everything under it, and one
  /// that is a scheme everything of its kind. See Server::CheckSource.
  std::vector<std::string> allow;
  /// Hosts besides this machine that another server's Flight ticket may send this one to. "*" is any host.
  std::vector<std::string> flight_hosts;
  /// Addresses of JSON-LD contexts that a table's own context may refer to.
  std::vector<std::string> contexts;
  /// How long the server that holds a handle may send nothing before this one gives up on it.
  int64_t input_timeout_seconds = 60;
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

/// Whether a parameter of a database or storage URI only says what to look at in the source, or how to go
/// about it. Any other may lead to another server, for all this program can tell.
bool StaysInSource(std::string_view name) {
  return mcp::adbc::OneOf(Lower(name), {"region", "database", "catalog", "schema", "warehouse", "access_mode", "mode", "cache", "application_name", "connect_timeout", "timeout", "charset"});
}

/// Whether the value of a parameter may be shown. The ones left out may be secrets: nobody has a list of the
/// names those go by.
bool CanBeShown(std::string_view name) {
  return StaysInSource(name) || mcp::adbc::OneOf(Lower(name), {"host", "hostaddr", "port", "dbname", "user", "scheme", "endpoint_override", "blob_storage_authority",
                                                               "dfs_storage_authority", "enable_tls", "credential_kind", "sslmode", "tls", "encrypt"});
}

/// The password in scheme://user:password@host. Empty when there is none.
std::string_view PasswordIn(std::string_view uri) {
  const std::string scheme = SchemeOf(uri);
  if (scheme.empty()) return {};
  uri.remove_prefix(scheme.size() + 3);
  const std::string_view authority = uri.substr(0, uri.find_first_of("/?#"));
  const size_t colon = authority.find(':');
  size_t at = authority.rfind('@');
  // A "/", "@" or "?" in a password has to be percent-encoded. Where it is not, the password goes on after it all
  // the same. The paths of files and buckets are left alone: they may have an "@" of their own.
  if (colon != std::string_view::npos && !mcp::adbc::OneOf(scheme, {"s3", "abfs", "abfss", "azure", "gs", "gcs", "file", "duckdb", "sqlite"})) {
    const bool port = authority.find_first_not_of("0123456789", colon + 1) == std::string_view::npos;
    if (at != std::string_view::npos) at = uri.substr(0, uri.find('?')).rfind('@');
    if (at == std::string_view::npos && !port) at = uri.rfind('@');
  }
  return at == std::string_view::npos || colon > at ? std::string_view() : uri.substr(colon + 1, at - colon - 1);
}

/// The parameters of a URI, as written: what follows its first "?" from `from` on. Some drivers know no "#", so it ends
/// nothing here.
std::vector<std::pair<std::string_view, std::string_view>> ParametersOf(std::string_view uri, size_t from = 0) {
  std::vector<std::pair<std::string_view, std::string_view>> found;
  const size_t question = SchemeOf(uri).empty() ? std::string_view::npos : uri.find('?', from);
  if (question == std::string_view::npos) return found;
  uri.remove_prefix(question + 1);
  while (!uri.empty()) {
    const std::string_view pair = uri.substr(0, uri.find('&'));
    const size_t equals = std::min(pair.find('='), pair.size());
    if (!pair.empty()) found.emplace_back(pair.substr(0, equals), pair.substr(std::min(equals + 1, pair.size())));
    uri.remove_prefix(std::min(pair.size() + 1, uri.size()));
  }
  return found;
}

/// Where the password of a URI ends. One that is not percent-encoded may have a "?", which starts no parameters.
size_t EndOfPassword(std::string_view uri) {
  const std::string_view password = PasswordIn(uri);
  return password.empty() ? 0 : static_cast<size_t>(password.data() - uri.data()) + password.size();
}

/// The path of a source that is a file or a directory on this machine. Nothing for any other source.
std::optional<std::string> LocalPath(std::string_view uri) {
  const std::string scheme = SchemeOf(uri);
  if (scheme.empty()) return std::string(uri);
  if (!mcp::adbc::OneOf(scheme, {"file", "duckdb", "sqlite"})) return std::nullopt;
  uri.remove_prefix(scheme.size() + 3);
  return mcp::adbc::PercentDecoded(uri.substr(0, uri.find('?')));
}

/// Whether `path` is in the directory `root` once every link on the way is followed.
bool Inside(const std::string& root, const std::string& path) {
  const auto top = mcp::adbc::WholePath(root), place = mcp::adbc::WholePath(path);
  if (!top || !place) return false;
  const auto way = std::filesystem::path(*place).lexically_relative(*top);
  return !way.empty() && *way.begin() != "..";
}

/// `uri` as it may be shown: "***" for its password, and for the value of every parameter that may be a secret.
std::string Shown(std::string_view uri) {
  std::string out;
  const auto hide = [&](std::string_view secret) {  // which is a part of `uri`
    if (secret.empty()) return;
    const size_t at = static_cast<size_t>(secret.data() - uri.data());
    out.append(uri.substr(0, at)).append("***");
    uri.remove_prefix(at + secret.size());
  };
  const auto parameters = ParametersOf(uri, EndOfPassword(uri));
  hide(PasswordIn(uri));
  for (const auto& [name, value] : parameters) {
    if (!CanBeShown(name)) hide(value);
  }
  return out.append(uri);
}

/// Where `word` next stands in `text` by itself, and not as a part of a longer word.
size_t FindWord(std::string_view text, std::string_view word, size_t from = 0) {
  const auto part = [&](size_t at) { return at < text.size() && (std::isalnum(static_cast<unsigned char>(text[at])) != 0 || text[at] == '_'); };
  size_t at = text.find(word, from);
  while (at != std::string_view::npos && ((at > 0 && part(at - 1)) || part(at + word.size()))) at = text.find(word, at + 1);
  return at;
}

/// `text` without the secrets of `uri`. Used on anything about a source that is shown to a model.
std::string Redact(std::string text, std::string_view uri) {
  if (SchemeOf(uri) == "profile" && text.find("SQLSTATE") == std::string::npos) {
    // Some drivers connect only when a statement runs, and then quote the address that a profile is to keep to itself.
    for (const char* sign : {"dial tcp", "connection error", "transport:", "lookup ", "no such host", "connection refused"}) {
      if (text.find(sign) == std::string::npos) continue;
      std::fprintf(stderr, "arrow_mcp_server: %s: %s\n", std::string(uri).c_str(), text.c_str());
      return std::format("Could not reach the database that {} names. Why is in the error output of this server, and not here, because it may quote the address and the password", uri);
    }
  }
  const std::string shown = Shown(uri);
  for (size_t at = uri.empty() ? std::string::npos : text.find(uri); at != std::string::npos; at = text.find(uri, at + shown.size())) text.replace(at, uri.size(), shown);
  const auto hide = [&](std::string_view written) {
    for (const std::string& secret : {std::string(written), mcp::adbc::PercentDecoded(written)}) {
      // In postgres:postgres@host the user and the database can be read, and are no secret. To cut the word out
      // wherever it stands would hide those, and tell what the password is.
      if (secret.empty() || FindWord(shown, secret) != std::string::npos) continue;
      const bool long_enough = secret.size() >= 8;  // to be nothing else wherever it stands
      const auto next = [&](size_t from) { return long_enough ? text.find(secret, from) : FindWord(text, secret, from); };
      for (size_t at = next(0); at != std::string::npos; at = next(at + 3)) text.replace(at, secret.size(), "***");
    }
  };
  hide(PasswordIn(uri));
  for (const auto& [name, value] : ParametersOf(uri, EndOfPassword(uri))) {
    if (!CanBeShown(name) && value.size() > 2) hide(value);  // a shorter one is part of many words, and no secret
  }
  // Of a password that is not percent-encoded a driver quotes the pieces that it took for a port or a host.
  for (std::string_view rest = PasswordIn(uri); !rest.empty();) {
    const std::string_view piece = rest.substr(0, rest.find_first_of("/@?#"));
    if (piece.size() > 2) hide(piece);
    rest.remove_prefix(std::min(piece.size() + 1, rest.size()));
  }
  return text;
}

// ============================================================================================ memory

/// Arrow's default pool with a limit on what may be allocated through it at one time. Compressed Parquet
/// and IPC files can expand by orders of magnitude, so the size of a file says nothing about the memory
/// it needs. The pool is never destroyed: the buffers it hands out live as long as the tables that use them.
class BudgetPool final : public arrow::MemoryPool {
 public:
  static BudgetPool* Instance() {
    static auto* pool = new BudgetPool(arrow::default_memory_pool());
    return pool;
  }

  /// Called once, before anything is allocated. `make_room` is asked when a request does not fit, with the bytes
  /// that are missing. It returns true if it has freed that much.
  void Limit(int64_t limit, std::function<bool(int64_t)> make_room) {
    limit_ = limit;
    make_room_ = std::move(make_room);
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
    // What does not fit is never counted, not even for a moment: other threads would be refused because of it.
    int64_t used = used_.load();
    while (true) {
      const int64_t missing = size - (limit_.load() - used);
      if (missing > 0) {
        if (make_room_ == nullptr || !make_room_(missing)) return false;
        used = used_.load();
      } else if (used_.compare_exchange_weak(used, used + size)) {
        return true;
      }
    }
  }

  Status Refuse(int64_t size) const {
    return Status::OutOfMemory("Reading this would take more memory than the server allows (", HumanBytes(limit_.load()),
                               " for all scans together; ", HumanBytes(size), " more was asked for). Ask for fewer columns or rows.");
  }

  arrow::MemoryPool* inner_;
  std::atomic<int64_t> used_{0};
  std::atomic<int64_t> limit_{std::numeric_limits<int64_t>::max()};
  std::function<bool(int64_t)> make_room_;
};

// ============================================================================================ handles

/// A table a tool produced, and where a client can find it.
struct Handle {
  std::string id;
  std::shared_ptr<arrow::Schema> schema;
  BatchVector batches;
  int64_t rows = 0;
  bool truncated = false;  // the source had more rows than these
  int64_t bytes = 0;  // what this handle keeps in memory
  bool pooled = false;  // and that memory came from BudgetPool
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

/// Writes a table as an Arrow IPC file, and returns its size.
///
/// Its buffers are at multiples of 8 bytes, which the format requires, and not at multiples of 64, which it
/// recommends. Arrow's IpcWriteOptions::alignment does not change that: it pads the head of each message, while
/// the first message starts 8 bytes into the file, and the buffers of a body are padded to 8.
Result<int64_t> WriteIpcFile(const std::shared_ptr<arrow::Schema>& schema, const BatchVector& batches, arrow::io::OutputStream* sink) {
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeFileWriter(sink, schema));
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
  handle.pooled = false;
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

  /// Every handle in shared memory keeps a descriptor, and everything else in this process needs some too:
  /// `max_descriptors` is how many the handles may have.
  HandleStore(std::chrono::milliseconds ttl, int64_t max_held_bytes, int64_t max_descriptors)
      : ttl_(ttl), max_held_bytes_(max_held_bytes), max_descriptors_(max_descriptors), reaper_([this](std::stop_token stop) { Reap(stop); }) {}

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
    while (handle->memfd >= 0 && !tokens_.empty() && static_cast<int64_t>(tokens_.size()) >= max_descriptors_) {
      dropped.push_back(Drop(std::find_if(entries_.begin(), entries_.end(), [](const auto& entry) { return entry.second.handle->memfd >= 0; })));
    }
    const Lease lease{Clock::now(), Clock::now() + ttl_};
    held_bytes_ += handle->bytes;
    if (!handle->token.empty()) tokens_[handle->token] = handle->id;
    const std::string id = handle->id;
    entries_[id] = Entry{std::move(handle), Steady::now() + ttl_, lease.expires};
    changed_ = true;
    wake_.notify_all();
    return lease;
  }

  /// Whether handles in shared memory have all the descriptors that they may have.
  bool Crowded() {
    const std::lock_guard lock(mutex_);
    return static_cast<int64_t>(tokens_.size()) >= max_descriptors_;
  }

  /// Frees the oldest handles whose memory counts in BudgetPool, until that is `size` bytes. If all of them are not
  /// enough, or nearly all are in use, it frees none and returns false.
  bool MakeRoom(int64_t size) {
    std::vector<std::shared_ptr<Handle>> dropped;
    std::unique_lock lock(mutex_);
    const auto idle = [](const Entry& entry) { return entry.handle->pooled && entry.handle.use_count() == 1; };
    int64_t found = 0;
    for (const auto& [id, entry] : entries_) found += idle(entry) ? entry.handle->bytes : 0;
    if (found < size) return false;
    for (auto it = entries_.begin(); it != entries_.end() && size > 0;) {
      const auto next = std::next(it);
      if (idle(it->second)) {
        size -= it->second.handle->bytes;
        dropped.push_back(Drop(it));
      }
      it = next;
    }
    return true;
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
  const int64_t max_held_bytes_, max_descriptors_;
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
        ::listen(listen_fd_, SOMAXCONN) != 0) {
      return Status::IOError("Could not listen on ", path_, ": ", std::strerror(errno));
    }
    worker_ = std::jthread([this](std::stop_token stop) { Serve(stop); });
    return Status::OK();
  }

 private:
  static constexpr size_t kMostPeers = 64;  // that are waited for at one time

  struct Peer {
    int fd;
    std::string token;
    Steady::time_point deadline;
  };

  void Serve(std::stop_token stop) {
    std::vector<Peer> peers;
    bool exhausted = false;  // there was no descriptor for a connection that waits
    while (!stop.stop_requested()) {
      // Who comes while there are many, or while there are no descriptors, waits in the socket's own queue.
      const bool open = peers.size() < kMostPeers && !std::exchange(exhausted, false);
      std::vector<pollfd> watched = {{open ? listen_fd_ : -1, POLLIN, 0}, {wake_fd_, POLLIN, 0}};
      auto soonest = open || peers.size() >= kMostPeers ? Steady::time_point::max() : Steady::now() + std::chrono::milliseconds(100);
      for (const auto& peer : peers) {
        watched.push_back({peer.fd, POLLIN, 0});
        soonest = std::min(soonest, peer.deadline);
      }
      int wait_ms = -1;
      if (soonest != Steady::time_point::max()) {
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
        while (peers.size() < kMostPeers) {
          const int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
          if (fd < 0) {
            exhausted = errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM;
            break;
          }
          peers.push_back({fd, {}, Steady::now() + std::chrono::seconds(5)});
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
    // The stream lets go of its reader when it ends, in whichever way it does.
    ++sending_;
    const std::shared_ptr<arrow::RecordBatchReader> counted(reader.get(), [this, reader](arrow::RecordBatchReader*) { --sending_; });
    *stream = std::make_unique<arrow::flight::RecordBatchStream>(counted);
    return Status::OK();
  }

  /// How many streams of rows are on their way to clients.
  [[nodiscard]] int sending() const { return sending_.load(); }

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
  std::atomic<int> sending_{0};
};

// ============================================================================================ results

/// Refuses a batch that is not what it says it is. Offsets that point outside their buffer would make this
/// process, and every client, read memory that is not part of the table, and neither Arrow's readers nor
/// drivers check for that. Every batch comes through here before it is measured, cut or converted: all of
/// that follows its offsets.
Status CheckBatch(const arrow::RecordBatch& batch) {
  const Status valid = batch.ValidateFull();
  if (valid.ok()) return valid;
  return Status::Invalid("The source returned data that is not valid Arrow (", valid.message(), ")",
                         valid.message().find("UTF8") == std::string::npos ? "" : ". A text column that holds other bytes than UTF-8 can be read as binary instead");
}

/// A schema with its columns in layouts that every Arrow library reads. JavaScript's, for one, knows neither
/// run ends nor list views.
std::shared_ptr<arrow::Schema> Portable(const arrow::Schema& schema) {
  arrow::FieldVector fields = schema.fields();
  for (auto& field : fields) field = field->WithType(mcp::adbc::NormalizedType(field->type(), mcp::adbc::Layouts::kPortable));
  return arrow::schema(std::move(fields), schema.metadata());
}

/// A batch that a source returned, checked, and with its columns as `schema` has them, which is Portable.
Result<std::shared_ptr<arrow::RecordBatch>> Accept(const std::shared_ptr<arrow::RecordBatch>& batch, const std::shared_ptr<arrow::Schema>& schema) {
  ARROW_RETURN_NOT_OK(CheckBatch(*batch));
  if (batch->schema()->Equals(*schema, false)) return batch;
  arrow::ArrayVector columns;
  for (const auto& column : batch->columns()) {
    ARROW_ASSIGN_OR_RAISE(auto portable, mcp::adbc::Normalize(column, BudgetPool::Instance(), mcp::adbc::Layouts::kPortable));
    columns.push_back(std::move(portable));
  }
  auto accepted = arrow::RecordBatch::Make(schema, batch->num_rows(), std::move(columns));
  ARROW_RETURN_NOT_OK(accepted->Validate());  // that the columns are of the types the schema says
  return accepted;
}

/// Whether two arrays of one type use the same dictionaries, at every depth.
bool SameDictionaries(const arrow::ArrayData& a, const arrow::ArrayData& b) {
  if (a.dictionary != b.dictionary) {
    const auto exact = arrow::EqualOptions::Defaults().nans_equal(true).signed_zeros_equal(false);
    if (a.dictionary == nullptr || b.dictionary == nullptr || !arrow::MakeArray(a.dictionary)->Equals(*arrow::MakeArray(b.dictionary), exact)) return false;
  }
  return std::equal(a.child_data.begin(), a.child_data.end(), b.child_data.begin(), b.child_data.end(),
                    [](const auto& x, const auto& y) { return SameDictionaries(*x, *y); });
}

/// `data` with the dictionaries of `other` in place of its own, which hold the same values.
std::shared_ptr<arrow::ArrayData> WithDictionariesOf(const arrow::ArrayData& data, const arrow::ArrayData& other) {
  auto copy = data.Copy();
  if (copy->dictionary != nullptr) copy->dictionary = other.dictionary;
  for (size_t i = 0; i < copy->child_data.size(); ++i) copy->child_data[i] = WithDictionariesOf(*copy->child_data[i], *other.child_data[i]);
  return copy;
}

bool HasHalfFloatDictionary(const arrow::DataType& type) {
  if (type.id() == arrow::Type::DICTIONARY) return static_cast<const arrow::DictionaryType&>(type).value_type()->id() == arrow::Type::HALF_FLOAT;
  return std::any_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return HasHalfFloatDictionary(*field->type()); });
}

/// The parts of one dictionary column with one dictionary for all of them, as an Arrow IPC file needs it.
///
/// Arrow merges dictionaries, but not all of them: not when the merged one has more values than the indices
/// can count, nor with a null or a list among the values, and half floats come out as other numbers (Arrow
/// 27.0.0). Wider indices solve the first. In the other cases the column becomes a plain one.
Result<arrow::ArrayVector> OneDictionary(arrow::ArrayVector parts) {
  const auto first = parts[0]->data();
  if (std::all_of(parts.begin(), parts.end(), [&](const auto& part) { return SameDictionaries(*part->data(), *first); })) {
    for (auto& part : parts) part = arrow::MakeArray(WithDictionariesOf(*part->data(), *first));
    return parts;
  }
  auto* pool = BudgetPool::Instance();
  if (!HasHalfFloatDictionary(*parts[0]->type())) {
    auto merged = arrow::DictionaryUnifier::UnifyChunkedArray(std::make_shared<arrow::ChunkedArray>(parts), pool);
    if (!merged.ok() && parts[0]->type_id() == arrow::Type::DICTIONARY) {
      const auto& type = static_cast<const arrow::DictionaryType&>(*parts[0]->type());
      if (type.index_type()->byte_width() < 4) {
        const auto wide = arrow::dictionary(arrow::int32(), type.value_type(), type.ordered());
        arrow::compute::ExecContext context(pool);
        arrow::ArrayVector widened;
        for (const auto& part : parts) {
          const auto& coded = static_cast<const arrow::DictionaryArray&>(*part);
          ARROW_ASSIGN_OR_RAISE(const auto indices, arrow::compute::Cast(*coded.indices(), arrow::int32(), arrow::compute::CastOptions::Safe(), &context));
          widened.push_back(std::make_shared<arrow::DictionaryArray>(wide, indices, coded.dictionary()));
        }
        merged = arrow::DictionaryUnifier::UnifyChunkedArray(std::make_shared<arrow::ChunkedArray>(std::move(widened)), pool);
      }
    }
    if (merged.ok()) return (*merged)->chunks();
    if (merged.status().IsOutOfMemory()) return merged.status();
  }
  for (auto& part : parts) ARROW_ASSIGN_OR_RAISE(part, mcp::adbc::Normalize(part, pool));
  return parts;
}

/// Makes one table of the batches a source returned. A column is nullable if it is in any of them.
Status Admit(Fetched& fetched) {
  arrow::FieldVector common = fetched.schema->fields();
  for (const auto& batch : fetched.batches) {
    const arrow::FieldVector& own = batch->schema()->fields();
    bool same = own.size() == common.size();
    for (size_t i = 0; i < common.size() && same; ++i) {
      same = own[i]->name() == common[i]->name() && own[i]->type()->Equals(*common[i]->type());
      if (own[i]->nullable() && !common[i]->nullable()) common[i] = common[i]->WithNullable(true);
    }
    if (!same) return Status::Invalid("The source changed its columns between batches");
  }
  fetched.schema = arrow::schema(std::move(common), fetched.schema->metadata());
  for (auto& batch : fetched.batches) {
    if (!batch->schema()->Equals(*fetched.schema, false)) batch = arrow::RecordBatch::Make(fetched.schema, batch->num_rows(), batch->columns());
  }
  if (fetched.batches.size() < 2) return Status::OK();
  arrow::FieldVector fields = fetched.schema->fields();
  bool changed = false;
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    auto& field = fields[static_cast<size_t>(c)];
    if (!HasDictionary(*field->type())) continue;
    arrow::ArrayVector parts;
    for (const auto& batch : fetched.batches) parts.push_back(batch->column(c));
    ARROW_ASSIGN_OR_RAISE(parts, OneDictionary(std::move(parts)));
    field = field->WithType(parts[0]->type());
    for (size_t b = 0; b < parts.size(); ++b) ARROW_ASSIGN_OR_RAISE(fetched.batches[b], fetched.batches[b]->SetColumn(c, field, parts[b]));
    changed = true;
  }
  if (!changed) return Status::OK();
  fetched.schema = arrow::schema(std::move(fields), fetched.schema->metadata());
  fetched.pooled = true;
  mcp::results::BufferLedger ledger;
  fetched.bytes = 0;
  for (const auto& batch : fetched.batches) fetched.bytes += ledger.Add(*batch);
  return Status::OK();
}

// ============================================================================================ ADBC

/// What to do with the rows of a result that are not wanted any more.
enum class Rest {
  kCancel,  // the statement only asks: stop it. Some drivers read to the end when a stream is let go
  kRead,    // the statement changes data: a database undoes a statement whose rows are not all taken
};

/// What there is of a statement that has changed data and whose rows cannot be read. To say that it failed would
/// have it run a second time.
Fetched WithoutRows(const Status& why) { return {.schema = arrow::schema({}), .lost = why.message()}; }

/// Whether SQLite's driver has met a value that is not of the type it took the column for.
bool ChangedType(const Status& status) { return status.message().find("Type mismatch in column") != std::string::npos; }

/// Reads a result stream to its end, or to the limits. The batches outlive the stream: the C stream
/// interface gives each its own lifetime. `row_bytes` is set to what a row takes, once one has been read.
Result<Fetched> Drain(ArrowArrayStream* stream, Limits limits, Rest rest, mcp::adbc::Statement& statement, int64_t* row_bytes) {
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ImportRecordBatchReader(stream));
  const auto schema = Portable(*reader->schema());
  Collector collector(limits, BudgetPool::Instance());
  const auto finish = [&] {
    Fetched fetched = collector.Finish(schema);
    fetched.pooled = fetched.pooled || !schema->Equals(*reader->schema(), false);
    return fetched;
  };
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch) break;
    auto accepted = Accept(batch, schema);
    if (accepted.ok() && batch->num_rows() > 0) *row_bytes = std::max<int64_t>(1, mcp::results::BufferLedger().Add(**accepted) / batch->num_rows());
    if (!accepted.ok() && rest == Rest::kRead) {
      while (batch) ARROW_ASSIGN_OR_RAISE(batch, reader->Next());
      ARROW_RETURN_NOT_OK(reader->Close());
      return WithoutRows(accepted.status());
    }
    ARROW_RETURN_NOT_OK(accepted.status());
    if (collector.Add(std::move(*accepted))) continue;
    if (rest == Rest::kCancel) {
      statement.Cancel();
      (void)reader->Close();  // which may say that the statement was cancelled
      return finish();
    }
    while (batch) {
      auto next = reader->Next();
      if (!next.ok() && ChangedType(next.status())) return finish();  // of rows that nobody wants
      ARROW_ASSIGN_OR_RAISE(batch, std::move(next));
    }
    break;
  }
  ARROW_RETURN_NOT_OK(reader->Close());
  return finish();
}

/// Reads one partition of a result, for as long as its rows are wanted. Runs on a worker thread. True if the
/// connection can go on to another partition: one that was told to stop may not be good for that. `unreadable` is
/// set when the statement changes data, and has run, and its rows cannot be taken.
Result<bool> ReadPartition(mcp::adbc::Connection& connection, const uint8_t* descriptor, size_t length, size_t index, Rest rest, OrderedParts& parts,
                           std::shared_ptr<arrow::Schema>* schema, Status* unreadable, const std::stop_token& over) {
  mcp::adbc::Problem problem;
  ArrowArrayStream stream{};
  const mcp::adbc::ArrowArrayStreamGuard guard(&stream);
  if (over.stop_requested()) return Status::Cancelled("The rows are not wanted any more");
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionReadPartition(connection.get(), descriptor, length, &stream, problem.slot()), "Could not read a partition"));
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ImportRecordBatchReader(&stream));
  *schema = Portable(*reader->schema());
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch) break;
    if (over.stop_requested()) return Status::Cancelled("The rows are not wanted any more");
    auto accepted = Accept(batch, *schema);
    if (!accepted.ok()) *unreadable = accepted.status();
    if (!accepted.ok() && rest == Rest::kCancel) return accepted.status();
    if (accepted.ok() && parts.Add(index, std::move(*accepted))) continue;
    if (rest == Rest::kCancel) {
      connection.Cancel();
      (void)reader->Close();
      return false;
    }
    while (batch) ARROW_ASSIGN_OR_RAISE(batch, reader->Next());
    break;
  }
  ARROW_RETURN_NOT_OK(reader->Close());  // the stream is finished before the connection goes on to the next
  return true;
}

/// Reads the partitions of a result side by side, on several connections.
Result<Fetched> ReadPartitions(const std::shared_ptr<mcp::adbc::Database>& database, const AdbcPartitions& partitions, std::shared_ptr<arrow::Schema> schema, Limits limits,
                               Rest rest, const std::stop_token& stop) {
  // The partitions share what one result may hold: see OrderedParts.
  const size_t count = partitions.num_partitions;
  OrderedParts parts(count, limits);
  std::vector<std::shared_ptr<arrow::Schema>> schemas(count);
  std::atomic<size_t> next{0};
  std::stop_source over;  // the call was cancelled, or one partition failed and nobody needs the others
  const std::stop_callback cancelled(stop, [&over] { over.request_stop(); });
  std::mutex failure_mutex;
  Status failure, unreadable;
  const auto work = [&] {
    std::unique_ptr<mcp::adbc::Connection> connection;
    for (size_t i = next.fetch_add(1); i < count && !over.stop_requested(); i = next.fetch_add(1)) {
      if (rest == Rest::kCancel && !parts.Wanted(i)) continue;
      Status rows;
      const Status outcome = [&]() -> Status {
        if (connection == nullptr) ARROW_ASSIGN_OR_RAISE(connection, mcp::adbc::Connection::Open(database));
        bool reusable = false;
        {
          const std::stop_callback on_stop(over.get_token(), [&connection] { connection->Cancel(); });
          ARROW_ASSIGN_OR_RAISE(reusable, ReadPartition(*connection, partitions.partitions[i], partitions.partition_lengths[i], i, rest, parts, &schemas[i], &rows,
                                                         over.get_token()));
        }
        if (!reusable) connection.reset();
        return Status::OK();
      }();
      {
        const std::lock_guard lock(failure_mutex);
        if (unreadable.ok()) unreadable = rows;
        if (outcome.ok()) continue;
        if (!over.stop_requested()) failure = outcome;  // the first one: the others fail because of it
      }
      over.request_stop();
    }
  };
  {
    const size_t threads = std::min<size_t>({count, std::max(2U, std::thread::hardware_concurrency()), 16});
    std::vector<std::jthread> workers;
    try {
      for (size_t i = 1; i < threads; ++i) workers.emplace_back(work);
    } catch (const std::system_error&) {  // there are no more threads: those there are read all of it
    }
    work();
  }  // every worker has finished here, so the database outlives all of them

  if (stop.stop_requested()) return Status::Cancelled("The call was cancelled");
  if (!failure.ok() && rest == Rest::kRead) {  // some of these servers run a statement when they are asked for it, others when its rows are fetched
    return failure.WithMessage(failure.message(), ". Whether the statement has changed anything is not known");
  }
  ARROW_RETURN_NOT_OK(failure);
  if (!unreadable.ok()) return WithoutRows(unreadable);
  // The streams say what the rows are. What was said before they came may differ in details, and counts when there are none.
  const auto read = std::find_if(schemas.begin(), schemas.end(), [](const auto& each) { return each != nullptr; });
  Fetched fetched = parts.Finish(read != schemas.end() ? *read : schema ? Portable(*schema) : arrow::schema({}), BudgetPool::Instance());
  fetched.pooled = true;  // or a part of it: some of the columns may have been converted
  return fetched;
}

/// What a reader has to know about the columns of a PostgreSQL result, whose driver hands some types out as it gets them.
std::string PostgresRemarks(const arrow::Schema& schema) {
  std::string money, raw;
  const auto list = [](std::string& names, const std::string& name) { names += (names.empty() ? "" : ", ") + name; };
  for (const auto& field : schema.fields()) {
    std::string type = mcp::adbc::detail::FieldMetadata(*field, "POSTGRESQL:type");
    if (type.starts_with('_')) type.erase(0, 1);  // an array of it
    if (type == "money") list(money, field->name());
    if (mcp::adbc::IsOpaqueBytes(*field->type())) list(raw, std::format("{} ({})", field->name(), type));
  }
  std::string out;
  if (!money.empty()) out += std::format(" Money is counted in the smallest unit of its currency, so 1234 is 12.34: {}. Cast it to numeric in the SQL to get the amount.", money);
  if (!raw.empty()) out += std::format(" The driver knows these types only as the bytes that PostgreSQL sends: {}. Cast them to text in the SQL.", raw);
  return out;
}

/// What to say when a question was stopped that calls functions which may change data: the database then undid that.
std::string UndoneRemark(const std::shared_ptr<mcp::adbc::Database>& database, mcp::adbc::Dialect dialect, const std::string& sql) {
  std::string names;
  for (const std::string& name : mcp::adbc::CalledFunctions(sql)) names += (names.empty() ? "'" : ", '") + name + "'";
  if (names.empty() || (dialect != mcp::adbc::Dialect::kPostgres && dialect != mcp::adbc::Dialect::kMySql)) return {};
  const auto connection = mcp::adbc::Connection::Open(database);  // the one that was stopped may still be busy with that
  if (!connection.ok()) return {};
  const std::string found = (*connection)->TextOf(dialect == mcp::adbc::Dialect::kPostgres
      ? "select string_agg(distinct proname, ', ') from pg_catalog.pg_proc where provolatile = 'v' and pronamespace <> 'pg_catalog'::regnamespace and lower(proname) in (" + names + ")"
      : "select cast(group_concat(distinct routine_name separator ', ') as char) from information_schema.routines where routine_type = 'FUNCTION' and is_deterministic = 'NO' and "
        "lower(routine_name) in (" + names + ")");
  if (found.empty()) return {};
  return std::format(" The statement was stopped there. If a function in it changes data ({}), that was undone. With a larger maxRows it runs to its end.", found);
}

/// SQLite's driver takes the type of a column from the rows of the first batch. When a text follows real numbers there, it
/// writes those numbers with "%e": 1234567.89 becomes the text 1.234568e+06. Says which columns that has happened to.
Status CheckRounding(mcp::adbc::Connection& connection, const std::string& sql, bool can_ask, Fetched& fetched) {
  const auto looks_rounded = [](std::string_view text) {
    if (text.starts_with('-')) text.remove_prefix(1);
    const auto digit = [&](size_t i) { return text[i] >= '0' && text[i] <= '9'; };
    return text.size() >= 12 && text.size() <= 13 && digit(0) && text[1] == '.' && std::all_of(text.begin() + 2, text.begin() + 8, [](char c) { return c >= '0' && c <= '9'; }) &&
           text[8] == 'e' && (text[9] == '+' || text[9] == '-');
  };
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    if (fetched.schema->field(c)->type()->id() != arrow::Type::STRING) continue;
    bool rounded = false, other = false;
    for (const auto& batch : fetched.batches) {
      const auto& texts = static_cast<const arrow::StringArray&>(*batch->column(c));
      for (int64_t i = 0; i < texts.length() && !(rounded && other); ++i) {
        if (texts.IsValid(i)) (looks_rounded(texts.GetView(i)) ? rounded : other) = true;
      }
    }
    if (!rounded || !other) continue;  // only texts, or none
    std::string name = "\"";
    for (const char letter : fetched.schema->field(c)->name()) name += letter == '"' ? std::string("\"\"") : std::string(1, letter);
    name += '"';
    const std::string found = !can_ask ? std::string() : connection.TextOf(std::format("select coalesce((select 'number' from ({}\n) where typeof({}) = 'real' limit 1), 'text')", mcp::adbc::WithoutEnd(sql), name));
    if (found == "text") continue;
    if (found == "number") {
      return Status::Invalid("Column ", name, " has numbers and texts, and SQLite's driver rounds the numbers to 7 digits then. CAST(", name, " AS TEXT) in the SQL gives them whole");
    }
    fetched.remark += std::format(" Column {} has texts, and numbers among them may have been rounded to 7 digits by SQLite's driver.", name);
  }
  return Status::OK();
}

/// Runs SQL through the ADBC driver of `target`.
///
/// A driver that can split its result (Flight SQL, and the warehouses built on it) has its partitions read
/// side by side. Every other driver streams the result once.
Result<Fetched> ExecuteSql(mcp::adbc::Target target, const std::string& sql, Limits limits, const std::stop_token& stop) {
  using mcp::adbc::Dialect;
  target.attaches = mcp::adbc::Mentions(sql, "attach");
  ARROW_ASSIGN_OR_RAISE(const auto database, mcp::adbc::Database::Open(target, stop));
  ARROW_ASSIGN_OR_RAISE(const auto connection, mcp::adbc::Connection::Open(database));
  const Dialect dialect = connection->dialect();
  const bool changes = mcp::adbc::MayChangeData(sql), sqlite = dialect == Dialect::kSqlite;
  const Rest rest = changes ? Rest::kRead : Rest::kCancel;
  if (sqlite && mcp::adbc::HasSeveralStatements(sql)) {
    return Status::Invalid("One statement per call: SQLite runs the first and leaves out the others without a word");
  }
  const std::string first = mcp::adbc::SqlWords(sql).Next();
  // PostgreSQL's driver reads results with COPY (...), which PostgreSQL has for these statements only.
  const bool copies = dialect == Dialect::kPostgres && mcp::adbc::OneOf(first, {"select", "with", "values", "table", "insert", "update", "delete", "merge"});
  const std::string text = copies ? std::string(mcp::adbc::WithoutEnd(sql)) + "\n" : sql;  // the bracket has to come after a comment at the end

  // SQLite has no types for its columns. The driver takes them from the rows of the first batch, and gives up when a
  // later one does not fit. A question can be asked again with a first batch as large as the result may be. A change
  // cannot, and SQLite has made all of it before the first row comes back. The driver keeps a batch in memory that
  // nobody else counts, so it has no more rows than are wanted.
  constexpr int64_t kFirst = 1024, kLargest = 65536;
  const int64_t wanted = std::min(limits.max_rows, kLargest) + 1;
  int64_t batch_rows = changes ? std::clamp<int64_t>(wanted, kFirst, 8 * kFirst) : std::min(wanted, kFirst), row_bytes = 1;
  Status mismatch;
  for (const bool again : {false, true}) {
    ARROW_ASSIGN_OR_RAISE(const auto statement, mcp::adbc::Statement::Make(*connection));
    const std::stop_callback on_stop(stop, [&statement] { statement->Cancel(); });
    ARROW_RETURN_NOT_OK(statement->SetQuery(text));
    if (dialect == Dialect::kPostgres && !copies) ARROW_RETURN_NOT_OK(statement->SetOption("adbc.postgresql.use_copy", "false"));
    if (sqlite) ARROW_RETURN_NOT_OK(statement->SetOption("adbc.sqlite.query.batch_rows", std::to_string(batch_rows)));
    if (stop.stop_requested()) return Status::Cancelled("The call was cancelled");  // before there was anything to stop

    // What a driver makes is released here on every path. One that fails may have made something already.
    mcp::adbc::Problem problem;
    ArrowSchema c_schema{};
    AdbcPartitions partitions{};
    struct Release {
      ArrowSchema* schema;
      AdbcPartitions* partitions;
      ~Release() {
        if (schema->release != nullptr) schema->release(schema);
        if (partitions->release != nullptr) partitions->release(partitions);
      }
    } release{&c_schema, &partitions};
    int64_t rows_affected = -1;
    const AdbcStatusCode partitioned = AdbcStatementExecutePartitions(statement->get(), &c_schema, &partitions, &rows_affected, problem.slot());
    if (partitioned == ADBC_STATUS_OK) {
      // The statement may have run. Whatever happens next, it must not be run a second time.
      std::shared_ptr<arrow::Schema> schema;
      if (c_schema.release != nullptr) ARROW_ASSIGN_OR_RAISE(schema, arrow::ImportSchema(&c_schema));
      auto fetched = ReadPartitions(database, partitions, std::move(schema), limits, rest, stop);
      if (fetched.ok() && changes) {  // it has run: that its rows make no table does not undo it
        if (const Status admitted = Admit(*fetched); !admitted.ok()) fetched = WithoutRows(admitted);
      }
      if (fetched.ok() && fetched->schema->num_fields() == 0) fetched->rows_affected = rows_affected;  // of a result with columns, this is its size
      return fetched;
    }
    if (partitioned != ADBC_STATUS_NOT_IMPLEMENTED) return problem.ToStatus(partitioned, "The query failed");

    ArrowArrayStream stream{};
    const mcp::adbc::ArrowArrayStreamGuard guard(&stream);
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), &stream, &rows_affected, problem.slot()), "The query failed"));
    auto fetched = stream.release == nullptr ? Fetched{.schema = arrow::schema({})} : Drain(&stream, limits, rest, *statement, &row_bytes);  // a comment has no stream
    if (!fetched.ok() && sqlite && ChangedType(fetched.status())) {
      mismatch = fetched.status();
      if (changes) {
        fetched = WithoutRows(mismatch);
      } else {
        // Whole numbers and nulls stay what they are when a text follows them. Real numbers would be rounded: see CheckRounding.
        if (again || mismatch.message().find("expected INT64") == std::string::npos) break;
        batch_rows = std::min(wanted, limits.max_bytes / row_bytes + 1);
        continue;
      }
    }
    if (!fetched.ok()) return fetched;
    fetched->rows_affected = rows_affected;
    if (sqlite && fetched->rows == 0 && fetched->schema->num_fields() > 0) {
      fetched->remark = " SQLite has no types for its columns, and without rows they all read as int64.";
    }
    if (sqlite) ARROW_RETURN_NOT_OK(CheckRounding(*connection, sql, !changes, *fetched));
    if (dialect == Dialect::kPostgres) fetched->remark += PostgresRemarks(*fetched->schema);
    if (fetched->truncated && !changes) fetched->remark += UndoneRemark(database, dialect, sql);
    if (dialect == Dialect::kMySql && first == "call" && fetched->schema->num_fields() > 0) {
      fetched->remark += " If the procedure returned more than one result, this is the first of them: the driver drops the others.";
    }
    return fetched;
  }
  return mismatch.WithMessage(mismatch.message(), ". SQLite columns hold values of any type, and this one changes after its first rows. A CAST in the SQL settles it");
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

/// Whether Arrow's scanner can pick rows out of a column of this type. It cannot (27.0.0) where text or bytes are
/// views, or rows are stored as runs, so a scan with a filter reads such a column as its NormalizedType.
bool Selectable(const arrow::DataType& type) {
  switch (type.id()) {
    case arrow::Type::STRING_VIEW:
    case arrow::Type::BINARY_VIEW:
    case arrow::Type::RUN_END_ENCODED: return false;
    case arrow::Type::DICTIONARY: return Selectable(*static_cast<const arrow::DictionaryType&>(type).value_type());
    default: return std::all_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return Selectable(*field->type()); });
  }
}

/// Arrow's reader of IPC files, with CheckBatch before anything else. Such a file is taken at its word: its
/// buffers become the table's as they are. And the scanner converts a file whose columns have other types than
/// those of the dataset, before this program sees a batch. Columns that are not Selectable are converted here,
/// because the scanner cannot do that for all of them.
class CheckedIpcFormat final : public arrow::dataset::IpcFileFormat {
 public:
  Result<arrow::RecordBatchGenerator> ScanBatchesAsync(const std::shared_ptr<arrow::dataset::ScanOptions>& options,
                                                       const std::shared_ptr<arrow::dataset::FileFragment>& file) const override {
    ARROW_ASSIGN_OR_RAISE(auto batches, IpcFileFormat::ScanBatchesAsync(options, file));
    return arrow::MakeMappedGenerator(std::move(batches), [options](std::shared_ptr<arrow::RecordBatch> batch) -> Result<std::shared_ptr<arrow::RecordBatch>> {
      ARROW_RETURN_NOT_OK(CheckBatch(*batch));
      for (int i = 0; i < batch->num_columns(); ++i) {
        const auto type = batch->column(i)->type();
        const auto field = options->dataset_schema->GetFieldByName(batch->column_name(i));
        if (Selectable(*type) || field == nullptr || !field->type()->Equals(mcp::adbc::NormalizedType(type))) continue;
        ARROW_ASSIGN_OR_RAISE(const auto plain, mcp::adbc::Normalize(batch->column(i), options->pool));
        ARROW_ASSIGN_OR_RAISE(batch, batch->SetColumn(i, field, plain));
      }
      return batch;
    });
  }
};

/// The most rows a scanner puts in one batch.
constexpr int64_t kBatchRows = 65536;

/// Which rows a scan keeps: those where every column named here has one of the values given for it. The values stay
/// JSON until the type of their column is known.
using RowFilter = std::vector<std::pair<std::string, std::vector<dom::element>>>;

/// Refuses the name of a column that is not there, or is there more than once.
Status CheckColumn(const arrow::Schema& schema, const std::string& name) {
  if (schema.GetFieldIndex(name) >= 0) return Status::OK();
  std::string known;
  for (int i = 0; i < std::min(schema.num_fields(), 200); ++i) known += (i == 0 ? "" : ", ") + schema.field(i)->name();
  return Status::Invalid("There is no single column named '", name, "' there. The columns are: ", known);
}

/// A value of a filter as one of `type`. It is written the way answers show such a value: what JSON has no form for is
/// text, and bytes are base64. NotImplemented for a type whose values are not read from text.
Result<std::shared_ptr<arrow::Scalar>> ReadValue(dom::element value, const std::shared_ptr<arrow::DataType>& type) {
  if (value.is_null()) return arrow::MakeNullScalar(type);
  const bool bytes = arrow::is_binary(type->id()) || type->id() == arrow::Type::FIXED_SIZE_BINARY;
  std::string text;
  std::string_view given;
  double number = 0;
  if (value.get_string().get(given) == simdjson::SUCCESS) {
    text = given;
  } else if (bytes || mcp::jsonld_arrow::detail::IsText(*type)) {
    return Status::Invalid("not text");  // the column may say 7 as "7", "07" or "7.0", and a wrong guess finds nothing
  } else if (value.is_double() && value.get_double().get(number) == simdjson::SUCCESS && number == std::floor(number) && std::abs(number) < 9e15) {
    text = std::format("{:.0f}", number);  // some clients write 5 as 5.0
  } else {
    text = simdjson::minify(value);
  }
  if (bytes) ARROW_ASSIGN_OR_RAISE(text, arrow::util::base64_decode(text));
  if (arrow::is_time(type->id())) return arrow::Scalar::Parse(type, text);  // no cast makes a time of day from text
  ARROW_ASSIGN_OR_RAISE(const arrow::Datum read, arrow::compute::Cast(arrow::Datum(std::move(text)), type));
  return read.scalar();
}

/// The condition that column `name` has one of `values`. NotImplemented for a type that Arrow does not look up.
Result<arrow::compute::Expression> HasOneOf(const arrow::Schema& schema, const std::string& name, const std::vector<dom::element>& values) {
  auto type = schema.GetFieldByName(name)->type();
  if (type->id() == arrow::Type::DICTIONARY) type = static_cast<const arrow::DictionaryType&>(*type).value_type();
  std::unique_ptr<arrow::ArrayBuilder> set;
  ARROW_RETURN_NOT_OK(arrow::MakeBuilder(arrow::default_memory_pool(), type, &set));
  for (const dom::element value : values) {
    const auto read = ReadValue(value, type);
    if (read.status().IsNotImplemented()) return read.status();
    if (!read.ok()) {
      return Status::Invalid("'filter' has ", simdjson::minify(value), " for '", name, "', and that is not a value of type ", type->ToString(),
                             ". Write values the way an answer shows them.");
    }
    ARROW_RETURN_NOT_OK(set->AppendScalar(**read));
    if (arrow::is_floating(type->id())) {  // the lookup tells 0.0 from -0.0
      ARROW_ASSIGN_OR_RAISE(const arrow::Datum negated, arrow::compute::Negate(*read));
      if (negated.scalar()->Equals(**read)) ARROW_RETURN_NOT_OK(set->AppendScalar(*negated.scalar()));
    }
  }
  ARROW_ASSIGN_OR_RAISE(auto looked_up, set->Finish());
  return arrow::compute::call("is_in", {arrow::compute::field_ref(name)}, arrow::compute::SetLookupOptions(std::move(looked_up))).Bind(schema);
}

/// `filter` as an expression over the columns of a dataset. Arrow also holds it against the names of key=value
/// directories and the statistics in Parquet files, and does not read what cannot have a row that is wanted.
Result<arrow::compute::Expression> RowsWanted(const RowFilter& filter, const arrow::Schema& schema) {
  std::vector<arrow::compute::Expression> conditions;
  for (const auto& [name, values] : filter) {
    ARROW_RETURN_NOT_OK(CheckColumn(schema, name));
    auto condition = HasOneOf(schema, name, values);
    if (condition.status().IsNotImplemented()) {
      return Status::Invalid("'filter' does not work on '", name, "', a column of type ", schema.GetFieldByName(name)->type()->ToString(),
                             ". Choose the rows by another column.");
    }
    ARROW_ASSIGN_OR_RAISE(conditions.emplace_back(), std::move(condition));
  }
  return arrow::compute::and_(conditions).Bind(schema);
}

/// How many files of a remote store to read at a time. A file takes a few requests, one after the other, and most of
/// that is waiting, so small files are read many at a time: Arrow's default, 4, is meant for disks. It stays the number
/// where fewer files have the rows that are wanted, because the others would be read for nothing, and where files are
/// large, because what is read ahead is in memory together with the result. `columns` is how many columns are read.
Result<int32_t> FilesAtOnce(arrow::dataset::Dataset& dataset, const std::shared_ptr<arrow::dataset::ScanOptions>& options, size_t columns, Limits limits) {
  constexpr int32_t kFew = arrow::dataset::kDefaultFragmentReadahead, kMany = 32;
  if (limits.max_rows <= kBatchRows) return kFew;
  std::shared_ptr<arrow::dataset::Fragment> largest;
  int64_t bytes = 1;
  ARROW_ASSIGN_OR_RAISE(auto files, dataset.GetFragments(options->filter));
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto file, files.Next());
    if (!file) break;
    const int64_t size = static_cast<const arrow::dataset::FileFragment&>(*file).source().Size();
    if (size <= bytes) continue;
    bytes = size;
    largest = std::move(file);
  }
  // All files together may take an eighth of what a result may.
  const int64_t room = limits.max_bytes / 8;
  int64_t files_at_once = std::min(limits.max_rows / kBatchRows, room / bytes);
  if (largest && largest->type_name() == arrow::dataset::kParquetTypeName) {
    // A Parquet file can be a hundred times larger in memory, where a value takes about 8 bytes. Its footer says how many
    // rows it has, and is kept for the scan. A file that cannot be read is reported when its turn comes.
    const auto counted = largest->CountRows(arrow::compute::literal(true), options).result();
    if (counted.ok() && *counted) {
      const int64_t rows = std::max<int64_t>(**counted, 1), row_bytes = 8 * static_cast<int64_t>(std::max<size_t>(columns, 1));
      files_at_once = std::min({limits.max_rows / rows, room / bytes, room / row_bytes / rows});
    }
  }
  return static_cast<int32_t>(std::clamp<int64_t>(files_at_once, kFew, kMany));
}

/// Reads Parquet, Arrow IPC or CSV, from one file or from every file under a prefix, on S3, Azure or disk.
///
/// A prefix is read as one dataset, many files at a time, and its key=value directories become columns. The limits
/// apply to the rows that `filter` keeps. `may_open` is asked about every file below a local directory, if it is set.
Result<Fetched> ScanStorage(std::string uri, std::string_view format_name, const std::vector<std::string>& columns, const RowFilter& filter, Limits limits,
                            const std::stop_token& stop, const std::function<bool(const std::string&)>& may_open) {
  if (uri.starts_with("azure://")) uri.replace(0, 8, "abfss://");  // Arrow knows Azure as abfs:// and abfss://
  const std::string scheme = SchemeOf(uri);
  const bool remote = scheme == "s3" || scheme == "abfs" || scheme == "abfss" || scheme == "gs" || scheme == "gcs";
  LoadFilesystemFor(scheme);
  // The bytes of a file count against the memory limit, as what is decoded from them does. A call that is cancelled
  // starts no more reads.
  arrow::StopSource reads;
  const std::stop_callback on_stop(stop, [&reads] { reads.RequestStop(); });
  const arrow::io::IOContext io(BudgetPool::Instance(), reads.token());
  std::string path;
  auto opened = arrow::fs::FileSystemFromUriOrPath(uri, io, &path);
  if (!opened.ok()) {
    std::string hint;
    if (remote) {
      hint = std::format(" (reading {}:// needs Arrow's module for it, such as libarrow_{}.so." ARROW_SO_VERSION ")", scheme,
                         scheme == "s3" ? "s3" : scheme.starts_with("abfs") ? "azure" : "gcs");
    }
    return Status::Invalid(opened.status().message(), hint);
  }
  // Given a path and not a URI, Arrow (27.0.0) opens the filesystem without the context.
  const std::shared_ptr<arrow::fs::FileSystem> filesystem = uri.starts_with('/') ? std::make_shared<arrow::fs::LocalFileSystem>(io) : *opened;

  std::string kind(format_name);
  if (kind.empty()) {
    const std::string lower = Lower(path);
    kind = lower.ends_with(".csv") ? "csv" : lower.ends_with(".arrow") || lower.ends_with(".feather") || lower.ends_with(".ipc") ? "ipc" : "parquet";
  }
  std::shared_ptr<arrow::dataset::FileFormat> format;
  if (kind == "ipc") {
    format = std::make_shared<CheckedIpcFormat>();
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
    if (may_open != nullptr && !remote) {
      ARROW_ASSIGN_OR_RAISE(const auto entries, filesystem->GetFileInfo(selector));
      for (const auto& entry : entries) {
        if (!may_open(entry.path())) {
          return Status::Invalid("This server only opens the sources it was started with, and there is a link in this directory that leads out of them: ", entry.base_name());
        }
      }
    }
    arrow::dataset::FileSystemFactoryOptions options;
    arrow::dataset::HivePartitioningFactoryOptions hive;
    hive.null_fallback = "__HIVE_DEFAULT_PARTITION__";  // what the directory of a null is called
    options.partitioning = arrow::dataset::HivePartitioning::MakeFactory(hive);
    options.partition_base_dir = path;
    ARROW_ASSIGN_OR_RAISE(factory, arrow::dataset::FileSystemDatasetFactory::Make(filesystem, selector, format, options));
  }
  ARROW_ASSIGN_OR_RAISE(auto schema, factory->Inspect());
  if (!filter.empty()) {
    for (int i = 0; i < schema->num_fields(); ++i) {
      const auto field = schema->field(i);
      if (!Selectable(*field->type())) ARROW_ASSIGN_OR_RAISE(schema, schema->SetField(i, field->WithType(mcp::adbc::NormalizedType(field->type()))));
    }
  }
  for (const auto& name : columns) ARROW_RETURN_NOT_OK(CheckColumn(*schema, name));
  ARROW_ASSIGN_OR_RAISE(const auto wanted, RowsWanted(filter, *schema));
  ARROW_ASSIGN_OR_RAISE(const auto dataset, factory->Finish(schema));
  ARROW_ASSIGN_OR_RAISE(const auto builder, dataset->NewScan());
  ARROW_RETURN_NOT_OK(builder->Pool(BudgetPool::Instance()));
  ARROW_RETURN_NOT_OK(builder->UseThreads(true));
  ARROW_RETURN_NOT_OK(builder->BatchSize(kBatchRows));
  if (!columns.empty()) ARROW_RETURN_NOT_OK(builder->Project(columns));
  ARROW_RETURN_NOT_OK(builder->Filter(wanted));
  if (remote && info.type() == arrow::fs::FileType::Directory) {
    const size_t read = columns.empty() ? schema->fields().size() : columns.size() + filter.size();
    ARROW_ASSIGN_OR_RAISE(const auto options, builder->GetScanOptions());
    ARROW_ASSIGN_OR_RAISE(const int32_t at_once, FilesAtOnce(*dataset, options, read, limits));
    ARROW_RETURN_NOT_OK(builder->FragmentReadahead(at_once));
  }
  ARROW_ASSIGN_OR_RAISE(const auto scanner, builder->Finish());
  ARROW_ASSIGN_OR_RAISE(const auto reader, scanner->ToRecordBatchReader());

  const auto portable = Portable(*reader->schema());
  Collector collector(limits, BudgetPool::Instance());
  while (true) {
    auto next = reader->Next();
    if (stop.stop_requested()) return Status::Cancelled("The call was cancelled");
    if (next.status().IsNotImplemented() && !filter.empty()) {
      return Status::Invalid("'filter' does not work on these files, perhaps because a column does not have the same type in all of them (", next.status().message(),
                             "). Read them without it.");
    }
    ARROW_ASSIGN_OR_RAISE(auto batch, std::move(next));
    if (!batch) break;
    ARROW_ASSIGN_OR_RAISE(auto accepted, Accept(batch, portable));
    if (!collector.Add(std::move(accepted))) break;
  }
  // No Close() here: this reader closes by reading everything that is left.
  Fetched fetched = collector.Finish(portable);
  fetched.pooled = true;
  return fetched;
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
  std::stop_token stop = {};  // the client does not want the answer any more
  std::shared_ptr<const Handle> named = {};  // the handle that a tool call names, if it was there when the call arrived
  bool modern = false;  // 2026-07-28: every request carries its own protocol envelope
  Offer offer;
  /// Envelopes of handles that other servers issued, by handle id. They live as long as the message does.
  dom::element inputs;
  bool has_inputs = false;
};

/// True for a number as JSON writes it that neither 64 bits nor a double can hold.
bool IsLargeNumber(std::string_view token) {
  const auto digits = [&token] {
    const size_t count = std::min(token.find_first_not_of("0123456789"), token.size());
    token.remove_prefix(count);
    return count;
  };
  const std::string_view whole = token;
  if (token.starts_with('-')) token.remove_prefix(1);
  const bool zero = token.starts_with('0');
  if (const size_t count = digits(); count == 0 || (zero && count > 1)) return false;  // not a number in JSON
  const bool integer = token.empty();
  if (token.starts_with('.')) {
    token.remove_prefix(1);
    if (digits() == 0) return false;
  }
  if (token.starts_with('e') || token.starts_with('E')) {
    token.remove_prefix(1);
    if (token.starts_with('+') || token.starts_with('-')) token.remove_prefix(1);
    if (digits() == 0) return false;
  }
  if (!token.empty()) return false;
  const auto fits = [&whole](auto number) { return std::from_chars(whole.data(), whole.data() + whole.size(), number).ec == std::errc(); };
  return integer ? !fits(int64_t{0}) && !fits(uint64_t{0}) : !fits(double{0});
}

/// `json` with null in place of its large numbers.
std::string WithoutLargeNumbers(std::string_view json) {
  std::string out;
  out.reserve(json.size());
  for (size_t i = 0, end = 0; i < json.size(); i = end) {
    end = i + 1;
    bool large = false;
    if (json[i] == '"') {
      while (end < json.size() && json[end] != '"') end += json[end] == '\\' ? 2 : 1;
      end = std::min(end + 1, json.size());
    } else if (json[i] == '-' || (json[i] >= '0' && json[i] <= '9')) {
      end = std::min(json.find_first_not_of("0123456789+-.eE", i), json.size());
      large = IsLargeNumber(json.substr(i, end - i));
    }
    out.append(large ? std::string_view("null") : json.substr(i, end - i));
  }
  return out;
}

/// A line from the client, parsed, or one message of a batch. The parser owns what `doc` points into.
struct Message {
  explicit Message(std::string_view line) : text(line) {
    const auto error = parser.parse(text).get(doc);
    ok = error == simdjson::SUCCESS;
    if (error == simdjson::NUMBER_ERROR) {
      // JSON does not limit its numbers, and the parser does. The line may well be a request whose sender
      // waits for an answer, so it is read without those numbers: enough to say what is wrong, and to whom.
      text = simdjson::padded_string(WithoutLargeNumbers(line));
      ok = large_numbers = parser.parse(text).get(doc) == simdjson::SUCCESS;
    }
  }
  /// `part` of a batch, which stays in memory for as long as this does.
  Message(std::shared_ptr<const Message> whole, dom::element part) : doc(part), ok(true), large_numbers(whole->large_numbers), batch(std::move(whole)) {}

  simdjson::padded_string text;
  dom::parser parser;
  dom::element doc;
  bool ok = false;
  bool large_numbers = false;  // `doc` has null where the line had a number that cannot be read
  std::shared_ptr<const Message> batch;  // the one this is a part of, if any
};

/// Whether some text in `value` has a NUL character. Drivers and file systems take texts that end at the first one.
bool HasNul(dom::element value) {
  std::string_view text;
  dom::array list;
  dom::object object;
  if (value.get_string().get(text) == simdjson::SUCCESS) return text.find('\0') != std::string_view::npos;
  if (value.get_array().get(list) == simdjson::SUCCESS) return std::any_of(list.begin(), list.end(), HasNul);
  if (value.get_object().get(object) != simdjson::SUCCESS) return false;
  return std::any_of(object.begin(), object.end(), [](const auto member) { return member.key.find('\0') != std::string_view::npos || HasNul(member.value); });
}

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
    "description": "Runs SQL through Arrow ADBC and keeps the whole result as an Arrow table behind a handle. The answer has the schema, the first rows and a handleId; pass the handleId to other tools instead of copying rows. 'uri' is profile://<name> for a connection profile saved on this machine, or a database URI: postgresql://, mssql://, mysql://, databricks://, duckdb:///path/to/file.db (duckdb:// alone is a database in memory that lasts for this one call), sqlite:///path/to/file.db, flightsql://host:port.",
    "annotations": {"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "additionalProperties": false,
      "required": ["uri", "sql"],
      "properties": {
        "uri": {"type": "string", "description": "profile://<name>, or a database URI"},
        "sql": {"type": "string", "description": "One SQL statement, in the database's own dialect"},
        "maxRows": {"type": "integer", "minimum": 1, "default": 1000000, "description": "Keep at most this many rows. The answer says when the result was cut."},
        "previewRows": {"type": "integer", "minimum": 0, "maximum": 50, "default": 5, "description": "How many rows to show in the answer"},
        "jsonldLayout": {"type": "string", "enum": ["framed_entities", "rdf_quads"], "default": "framed_entities", "description": "How the result reads as JSON-LD. framed_entities: every row is a node and every column a property. rdf_quads: every row is a statement, in text columns named subject, predicate and object, with optional object_datatype, object_language and graph."},
        "jsonldSubjectTemplate": {"type": "string", "description": "For framed_entities. An RFC 6570 template over column names, such as https://example.org/customer/{id}. It names each row for export_handle_jsonld. What is not a letter, a digit or _ in a name is percent-encoded: {first%20name}."},
        "jsonldContext": {"type": ["object", "array"], "description": "For framed_entities. The JSON-LD @context for export_handle_jsonld, written out in full: a context that refers to another one by URL is refused. Without one, columns become properties under urn:mcp:arrow:column:"},
        "jsonldType": {"type": "string", "description": "For framed_entities. The JSON-LD @type of every row"}
      }
    }
  },
  {
    "name": "scan_object_storage",
    "title": "Read files from object storage",
    "description": "Reads Parquet, Arrow IPC or CSV into an Arrow table behind a handle: one file, or every file under a prefix as one dataset, where key=value directories become columns. Works on Amazon S3 and compatible stores (s3://bucket/prefix), Azure Blob Storage and ADLS Gen2 (abfss://container@account.dfs.core.windows.net/path, or azure://), and local files (file:///path or /path). Name the 'columns' you need, and in 'filter' the values you want: what cannot match is not read. The answer has the schema, the first rows and a handleId.",
    "annotations": {"readOnlyHint": true, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "additionalProperties": false,
      "required": ["uri"],
      "properties": {
        "uri": {"type": "string", "description": "A file or a prefix. Options go in the query, for example ?region=us-east-1"},
        "format": {"type": "string", "enum": ["parquet", "ipc", "csv"], "description": "Defaults to what the file name says, and to parquet for a prefix"},
        "columns": {"type": "array", "items": {"type": "string"}, "description": "Read only these columns"},
        "filter": {"type": "object", "additionalProperties": {"type": ["string", "number", "boolean", "null", "array"], "items": {"type": ["string", "number", "boolean", "null"]}}, "description": "Keep only the rows where every column named here has the value given for it, or one of a list of values: {\"year\": 2024, \"region\": [\"eu\", \"us\"]}. null stands for a missing value. Dates, times and decimals are text, as an answer shows them: \"2024-01-31\". key=value directories and parts of Parquet files that cannot have such a row are not read."},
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
      "additionalProperties": false,
      "required": ["handleId", "uri", "table"],
      "properties": {
        "handleId": {"type": "string", "description": "The handleId of the table to write"},
        "uri": {"type": "string", "description": "The destination: profile://<name>, or a database URI"},
        "table": {"type": "string", "description": "The table to write to"},
        "schema": {"type": "string", "description": "The database schema of the table, when it is not the default one"},
        "catalog": {"type": "string", "description": "The catalog of the table, when it is not the default one"},
        "mode": {"type": "string", "enum": ["create", "append", "replace", "create_append"], "default": "create", "description": "create fails if the table exists. append adds to a table that is there: columns are matched by name, and a value that the table cannot hold is refused. replace puts a new table in its place. create_append appends, and makes the table when it is missing."},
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
      "additionalProperties": false,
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

/// The names of the arguments each tool takes, by the tool's name.
using ArgumentNames = std::map<std::string, std::vector<std::string>, std::less<>>;

/// Reads them from the tools' own schemas, so that what a tool accepts is what it says it accepts.
ArgumentNames ArgumentsOf(std::string_view tools) {
  ArgumentNames names;
  dom::parser parser;
  dom::array list;
  if (parser.parse(tools.data(), tools.size()).get_array().get(list) != simdjson::SUCCESS) return names;
  for (const dom::element tool : list) {
    std::string_view name;
    dom::object arguments;
    if (tool.at_key("name").get_string().get(name) != simdjson::SUCCESS) continue;
    if (tool.at_key("inputSchema").at_key("properties").get_object().get(arguments) != simdjson::SUCCESS) continue;
    for (const auto& [argument, schema] : arguments) names[std::string(name)].emplace_back(argument);
  }
  return names;
}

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
        tools_(Minified(kTools)),
        arguments_(ArgumentsOf(tools_)) {}

  /// Whether answering this message can take long. Those run on a worker; the rest are answered in turn.
  static bool IsToolCall(const Message& message) {
    std::string_view method;
    return message.ok && message.doc.is_object() && message.doc.at_key("method").get_string().get(method) == simdjson::SUCCESS && method == "tools/call";
  }

  /// The id of the request that a message wants stopped, as JSON text. Empty for every other message.
  static std::string Cancels(const Message& message) {
    std::string_view method;
    dom::element id;
    if (!message.ok || !message.doc.is_object() || message.doc.at_key("method").get_string().get(method) != simdjson::SUCCESS || method != "notifications/cancelled" ||
        message.doc.at_key("params").at_key("requestId").get(id) != simdjson::SUCCESS) {
      return {};
    }
    return simdjson::minify(id);
  }

  /// The id of a request as JSON text, or an empty text.
  static std::string IdOf(const Message& message) {
    dom::element id;
    return message.ok && message.doc.is_object() && message.doc.at_key("id").get(id) == simdjson::SUCCESS ? simdjson::minify(id) : std::string();
  }

  /// The handle that a tool call names, if this server has it. Taken when the call arrives and kept for as long as it
  /// lasts: it may wait for its turn until the lease has ended, and a release that was sent after it is answered before.
  std::shared_ptr<const Handle> Named(const Message& message) const {
    std::string_view id;
    if (!message.ok || message.doc.at_key("params").at_key("arguments").at_key("handleId").get_string().get(id) != simdjson::SUCCESS) return nullptr;
    return store_->Find(id);
  }

  /// Whether this is a batch that the client may send, and the messages in it. Dispatch answers those one by one, and
  /// refuses every other array.
  bool IsBatch(const Message& message, dom::array* parts) const {
    return batches_ && message.ok && message.doc.get_array().get(*parts) == simdjson::SUCCESS && parts->size() > 0;
  }

  /// The response to one message, as one line of JSON. Empty when the message needs no answer.
  std::string Dispatch(const Message& message, std::stop_token stop = {}, std::shared_ptr<const Handle> named = nullptr) {
    if (!message.ok) return Error("null", kParseError, "Parse error");
    if (message.doc.is_array() && !batches_) return Error("null", kInvalidRequest, "JSON-RPC batches are not part of MCP: send one message per line");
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
    if (!has_id) return {};  // a notification: the one that matters here, Cancels, was seen to before
    if (!usable_id) return Error("null", kInvalidRequest, "A request id must be a string or an integer");
    if (message.large_numbers) {
      return Error(simdjson::minify(id), kInvalidParams, "The message has a number that cannot be read here: an integer beyond 64 bits, or one too large for a double");
    }

    Call call;
    call.id = simdjson::minify(id);
    call.stop = std::move(stop);
    call.named = std::move(named);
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
    if (method == "initialize" && message.batch) return Error(call.id, kInvalidRequest, "initialize cannot be part of a batch");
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

  /// Where a Flight client goes that was only given a handle: the address of --flight-uri, on TCP or on a Unix socket.
  [[nodiscard]] const std::string& FlightLocation() const { return tcp_location_.empty() ? uds_location_ : tcp_location_; }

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
    batches_ = version == kBatchVersion;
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
    dom::object given;
    const bool has_args = Has(params.at_key("arguments"), &args);
    if (has_args && args.get_object().get(given) != simdjson::SUCCESS) return Error(call.id, kInvalidParams, "arguments must be an object");
    const auto tool = arguments_.find(name);
    if (tool == arguments_.end()) return Error(call.id, kInvalidParams, std::format("Unknown tool: {}", name));
    if (!has_args) return ToolError(call, "This tool needs arguments");
    if (HasNul(args)) return ToolError(call, "The arguments have a NUL character in a text. No name and no statement can have one");
    // Nothing a tool does may take the server down: a C++ exception here becomes an answer.
    try {
      if (const auto wrong = UnknownArgument(tool->first, tool->second, given)) return ToolError(call, *wrong);
      if (name == "query_database") return QueryDatabase(call, args);
      if (name == "scan_object_storage") return ScanObjectStorage(call, args);
      if (name == "ingest_arrow_handle") return IngestHandle(call, args);
      return ExportJsonLd(call, args);
    } catch (const std::exception& error) {
      return ToolError(call, std::format("The tool failed: {}", error.what()));
    }
  }

  /// Looks for an argument the tool does not have. It was meant to do something, and if nothing were said, the caller
  /// would believe that it did. Returns what is wrong, or nothing.
  static std::optional<std::string> UnknownArgument(std::string_view tool, const std::vector<std::string>& known, dom::object given) {
    for (const auto& [name, value] : given) {
      if (std::find(known.begin(), known.end(), name) != known.end()) continue;
      std::string names;
      for (const auto& each : known) names += (names.empty() ? "" : ", ") + each;
      return std::format("{} has no argument '{}'. Its arguments are: {}", tool, name, names);
    }
    return std::nullopt;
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
    if (config_.allow.empty() || std::find(config_.allow.begin(), config_.allow.end(), uri) != config_.allow.end()) return Status::OK();
    // An allowed prefix must not be left through "..", in either spelling.
    const std::string lower = Lower(uri);
    if (lower.find("..") != std::string::npos || lower.find("%2e") != std::string::npos || lower.find("%2f") != std::string::npos ||
        lower.find("%5c") != std::string::npos || lower.find('\\') != std::string::npos) {
      return Status::Invalid("This server only opens the sources it was started with, and this one is not written plainly enough to check");
    }
    Status refused = Status::Invalid("This server was started with a list of sources it may open, and this is not one of them");
    for (const std::string_view allowed : config_.allow) {
      const bool scheme = allowed.ends_with("://") || allowed.find(':') == allowed.size() - 1;  // everything of one kind
      if ((!scheme && !allowed.ends_with('/')) || !uri.starts_with(allowed)) continue;
      if (scheme) return Status::OK();
      // Nor through a parameter that names another server, as "host" and "endpoint_override" do.
      const auto parameters = ParametersOf(uri);
      const auto leaves = std::find_if(parameters.begin(), parameters.end(), [](const auto& parameter) { return !StaysInSource(parameter.first); });
      if (leaves != parameters.end()) {
        refused = Status::Invalid("This server only opens the sources it was started with, and '", leaves->first, "' in the URI could lead to another one");
        continue;
      }
      // Nor through a link.
      const auto path = LocalPath(uri), root = LocalPath(allowed);
      if (!path || !root || Inside(*root, *path)) return Status::OK();
      refused = Status::Invalid("This server only opens the sources it was started with, and a link on this path leads out of them");
    }
    return refused;
  }

  /// Whether a file is in one of the local directories that tools may read.
  [[nodiscard]] bool Listed(const std::string& path) const {
    return std::any_of(config_.allow.begin(), config_.allow.end(), [&](const std::string& allowed) {
      const std::string scheme = SchemeOf(allowed);
      return allowed.ends_with('/') && (scheme.empty() || scheme == "file") && Inside(*LocalPath(allowed), path);
    });
  }

  /// The database that `uri` names, as this server may open it.
  Result<mcp::adbc::Target> TargetFor(std::string_view uri) const {
    ARROW_RETURN_NOT_OK(CheckSource(uri));
    ARROW_ASSIGN_OR_RAISE(auto target, mcp::adbc::ResolveTarget(uri));
    // SQL in DuckDB reads and writes other files, and loads extensions from the network. Where there is a list
    // of sources, what is not on it is not for a statement to open.
    if (!config_.allow.empty() && SchemeOf(uri) == "duckdb") target.options.emplace_back("enable_external_access", "false");
    return target;
  }

  /// Whether a statement stays in the file that it is for. SQLite opens others with ATTACH and VACUUM INTO, and has no
  /// setting against that. So with --allow only a statement whose first word is known to do nothing of the kind is
  /// let through, and not everything but those two: SQLite may read a text in another way than this program does.
  [[nodiscard]] Status CheckSql(std::string_view uri, std::string_view sql) const {
    if (config_.allow.empty() || SchemeOf(uri) != "sqlite") return Status::OK();
    mcp::adbc::SqlWords words(sql, {.brackets = true});
    std::string word = words.Next();
    while (word == ";") word = words.Next();
    if (word.empty() || mcp::adbc::OneOf(word, {"select", "with", "values", "insert", "replace", "update", "delete", "create", "drop", "alter", "pragma", "explain", "analyze", "reindex",
                                                "begin", "commit", "end", "rollback", "savepoint", "release", "detach"})) {
      return Status::OK();
    }
    if (word == "vacuum") {
      while (!word.empty() && word != "into") word = words.Next();
      if (word.empty()) return Status::OK();
    }
    return Status::Invalid("This server only opens the sources it was started with, and this statement may open another file");
  }

  std::string QueryDatabase(const Call& call, dom::element args) {
    std::string_view uri, sql;
    if (StringArg(args, "uri", &uri) != Arg::kGiven || StringArg(args, "sql", &sql) != Arg::kGiven) return ToolError(call, "'uri' and 'sql' are required, as strings");
    int64_t max_rows = 1'000'000, preview_rows = 5;
    if (const auto wrong = ReadSizes(args, &max_rows, &preview_rows)) return ToolError(call, *wrong);

    // Optional: how the rows read as JSON-LD. What can be checked without the result is checked before the query runs.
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
      if (context->json.size() >= kExportBytes) {
        return ToolError(call, std::format("jsonldContext takes {}, and an export may be no longer than {} with its rows", HumanBytes(static_cast<int64_t>(context->json.size())),
                                           HumanBytes(kExportBytes)));
      }
    }
    if (has_type == Arg::kGiven && LooksLikeKeyword(type)) return ToolError(call, std::format("'{}' is a JSON-LD keyword, not a type", type));

    const auto target = TargetFor(uri);
    if (!target.ok()) return ToolError(call, target.status().message());
    if (const Status allowed = CheckSql(uri, sql); !allowed.ok()) return ToolError(call, allowed.message());
    auto fetched = ExecuteSql(*target, std::string(sql), {max_rows, config_.max_result_bytes}, call.stop);
    if (!fetched.ok()) return ToolError(call, Redact(fetched.status().message(), uri));

    std::string remark = fetched->remark;
    if (subject_template || context || has_type == Arg::kGiven || has_layout == Arg::kGiven) {
      // The statement has run, and may have changed the database: a description that does not fit its result is
      // no reason to call it failed. The table is then held without one, and the answer says why.
      const bool quads = has_layout == Arg::kGiven && layout == kLayoutRdfQuads;
      if (const Status fits = Describes(*fetched->schema, quads, subject_template); !fits.ok()) {
        remark += std::format(" It is held without the JSON-LD description, which does not fit it: {}.", fits.message());
      } else {
        // The description goes into the schema's metadata, where it travels with the table on every transport.
        auto metadata = fetched->schema->metadata() ? fetched->schema->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
        const auto set = [&](std::string_view key, std::string value) {
          if (const int at = metadata->FindKey(std::string(key)); at >= 0) (void)metadata->Delete(at);
          metadata->Append(std::string(key), std::move(value));
        };
        set(kMetaLayout, std::string(quads ? kLayoutRdfQuads : kLayoutFramedEntities));
        if (subject_template) set(kMetaSubjectTemplate, std::string(subject));
        if (context) {
          set(kMetaContext, context->json);
          set(kMetaContextSha256, context->sha256);  // whoever reads the table later can tell that it was not swapped
        }
        if (has_type == Arg::kGiven) set(kMetaType, std::string(type));
        fetched->schema = fetched->schema->WithMetadata(metadata);
        for (auto& batch : fetched->batches) batch = batch->ReplaceSchemaMetadata(metadata);
      }
    }
    return Answer(call, uri, std::move(*fetched), preview_rows, max_rows, remark);
  }

  /// Whether a table with this schema can be read the way the caller of query_database says.
  static Status Describes(const arrow::Schema& schema, bool quads, const std::optional<Rfc6570Template>& subject) {
    if (quads) {
      std::vector<RdfQuadView> none;  // with no rows, this checks that the columns are there and are text
      ARROW_ASSIGN_OR_RAISE(const auto empty, arrow::RecordBatch::MakeEmpty(arrow::schema(schema.fields())));
      ARROW_RETURN_NOT_OK(DecodeRdfQuads(*empty, &none));
    }
    if (!subject) return Status::OK();
    for (const auto& name : subject->variables()) {
      const int column = schema.GetFieldIndex(name);
      if (column < 0) return Status::Invalid("jsonldSubjectTemplate uses '", name, "', and the result has no single column of that name");
      if (!mcp::jsonld_arrow::detail::HasIriText(*schema.field(column)->type())) {
        return Status::Invalid("jsonldSubjectTemplate uses '", name, "', and a value of type ", schema.field(column)->type()->ToString(), " has no text for an IRI");
      }
    }
    return Status::OK();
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
    RowFilter filter;
    if (Has(args.at_key("filter"), &given)) {
      constexpr std::string_view kShape = "'filter' must be an object of column name to a value or a list of values";
      dom::object by_column;
      if (given.get_object().get(by_column) != simdjson::SUCCESS) return ToolError(call, kShape);
      for (const auto& [column, value] : by_column) {
        std::vector<dom::element> values = {value};
        if (dom::array list; value.get_array().get(list) == simdjson::SUCCESS) values.assign(list.begin(), list.end());
        if (std::any_of(values.begin(), values.end(), [](dom::element item) { return item.is_array() || item.is_object(); })) return ToolError(call, kShape);
        filter.emplace_back(column, std::move(values));
      }
    }
    if (const Status allowed = CheckSource(uri); !allowed.ok()) return ToolError(call, allowed.message());
    std::function<bool(const std::string&)> may_open;
    if (const auto root = LocalPath(uri); root && !config_.allow.empty()) may_open = [this, root](const std::string& path) { return Inside(*root, path) || Listed(path); };
    auto fetched = ScanStorage(std::string(uri), format, columns, filter, {max_rows, config_.max_result_bytes}, call.stop, may_open);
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
    if (auto handle = call.named != nullptr && call.named->id == id ? call.named : store_->Find(id)) {
      ARROW_ASSIGN_OR_RAISE(auto reader, arrow::RecordBatchReader::Make(handle->batches, handle->schema));
      return Source{std::move(reader), std::move(handle)};
    }
    dom::element envelope;
    if (!call.has_inputs || call.inputs.at_key(id).get(envelope) != simdjson::SUCCESS || !envelope.is_object()) {
      return Status::KeyError("Unknown or expired Arrow handle: ", id, ". Run the query again to get a new one. If another server issued it, this client has to pass its envelope along with the call, and did not.");
    }
    // The envelope has to be this handle's own: what is recorded as used must be what was read.
    std::string_view described;
    if (envelope.at_key("handleId").get_string().get(described) != simdjson::SUCCESS || described != id) {
      return Status::KeyError("Unknown or expired Arrow handle: ", id, ". The descriptor passed along with this call is for another handle.");
    }
    auto reader = OpenEnvelope(envelope, {std::chrono::seconds(config_.input_timeout_seconds), call.stop});
    if (!reader.ok()) return Status::IOError("Could not fetch Arrow handle ", id, " from the server that holds it: ", reader.status().message());
    return Source{std::move(*reader), nullptr};
  }

  /// Opens what an envelope from another server describes: sealed shared memory, or Flight tickets.
  Result<std::shared_ptr<arrow::RecordBatchReader>> OpenEnvelope(dom::element envelope, const mcp::adbc::Patience& patience) const {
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
      ARROW_ASSIGN_OR_RAISE(auto first, mcp::adbc::OpenFlightReader(parts[0].first, parts[0].second, config_.flight_hosts, BudgetPool::Instance(), patience));
      if (parts.size() == 1) return first;
      return std::make_shared<FlightParts>(std::move(first), std::move(parts), config_.flight_hosts, patience);
    }
    return Status::Invalid("this server reads shm-memfd and flight, not '", kind, "'");
  }

  /// Several Flight tickets as one stream.
  class FlightParts final : public arrow::RecordBatchReader {
   public:
    FlightParts(std::shared_ptr<arrow::RecordBatchReader> first, std::vector<std::pair<std::vector<std::string>, std::string>> parts, std::vector<std::string> hosts,
                mcp::adbc::Patience patience)
        : schema_(first->schema()), current_(std::move(first)), parts_(std::move(parts)), hosts_(std::move(hosts)), patience_(std::move(patience)) {}
    std::shared_ptr<arrow::Schema> schema() const override { return schema_; }
    Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
      while (true) {
        ARROW_RETURN_NOT_OK(current_->ReadNext(out));
        if (*out || ++at_ >= parts_.size()) return Status::OK();
        ARROW_ASSIGN_OR_RAISE(current_, mcp::adbc::OpenFlightReader(parts_[at_].first, parts_[at_].second, hosts_, BudgetPool::Instance(), patience_));
        if (!current_->schema()->Equals(*schema_, false)) return Status::Invalid("The parts of the table do not have the same columns");
      }
    }

   private:
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<arrow::RecordBatchReader> current_;
    std::vector<std::pair<std::vector<std::string>, std::string>> parts_;
    std::vector<std::string> hosts_;
    mcp::adbc::Patience patience_;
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
    int64_t rows = 0;  // of the table, or as many of them as were read
    if (source->local) {
      batches = &source->local->batches;
      rows = source->local->rows;
    } else {
      // Another server's table: read no more than tells whether it goes on after the rows to write, check it first, and
      // hold no more of it than of any result.
      Collector collector({options.max_rows + 1, config_.max_result_bytes}, BudgetPool::Instance());
      for (bool room = true; room && rows <= options.max_rows;) {
        std::shared_ptr<arrow::RecordBatch> batch;
        if (const Status read = source->reader->ReadNext(&batch); !read.ok()) return ToolError(call, read.message());
        if (!batch) break;
        if (const Status valid = batch->ValidateFull(); !valid.ok()) return ToolError(call, std::format("The other server sent data that is not valid Arrow ({})", valid.message()));
        rows += batch->num_rows();
        room = collector.Add(std::move(batch));
      }
      fetched = collector.Finish(source->reader->schema()).batches;
      if (fetched.empty() && rows > 0) return ToolError(call, "The first row alone takes more memory than a result may take here. Read the table by its handle instead");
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
    } else if (report.rows < rows) {
      note = source->local ? std::format("This document has the first {} of the table's {} rows (maxRows).", Grouped(report.rows), Grouped(rows))
                           : std::format("This document has the first {} {} of the table, and the table has more ({}).", Grouped(report.rows), report.rows == 1 ? "row" : "rows",
                                         report.rows < options.max_rows ? "what is read of it is limited by --max-result-bytes" : "maxRows");
    }
    if (source->local && source->local->truncated) {
      note += std::format("{}The table itself was cut when it was made: its source has more rows.", note.empty() ? "" : " ");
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
    // An empty name is a way to say that there is none.
    if (const Arg given = StringArg(args, "schema", &text); given == Arg::kGiven) {
      if (!text.empty()) options.db_schema = std::string(text);
    } else if (given == Arg::kWrong) {
      return ToolError(call, "'schema' must be a string");
    }
    if (const Arg given = StringArg(args, "catalog", &text); given == Arg::kGiven) {
      if (!text.empty()) options.catalog = std::string(text);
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

    const auto target = TargetFor(uri);
    if (!target.ok()) return ToolError(call, target.status().message());
    if (target->in_memory) {
      return ToolError(call, std::format("'uri' names a database in memory, which is gone when this call ends, and the table with it. Name a file, as in {}:///path/to/file.db", SchemeOf(uri)));
    }
    options.stop = call.stop;
    auto source = OpenSource(call, id);
    if (!source.ok()) return ToolError(call, source.status().message());

    const auto started = Clock::now();
    // What another process sent is checked batch by batch on its way to the driver.
    const auto outcome = mcp::adbc::IngestStream(*target, source->reader, options, /*validate=*/!source->local, BudgetPool::Instance());
    if (!outcome.ok()) return ToolError(call, Redact(outcome.status().message(), uri));
    const auto ended = Clock::now();
    const bool released = release && source->local && store_->Release({std::string(id)}) > 0;

    // The table is named with the catalog and the schema that were given, in words and as a part of the database's IRI.
    std::string within, part = "#";
    for (const auto& [kind, given] : {std::pair("catalog", options.catalog), std::pair("schema", options.db_schema)}) {
      if (!given) continue;
      within += *given + ".";
      part += std::format("{}={}&", kind, ForIri(*given, "%#[]&="));
    }
    part += "table=" + ForIri(options.table, "%#[]&=");
    std::string summary = std::format("Wrote {} {} from {} into table {}{} ({}) of {}", Grouped(outcome->rows_written), outcome->rows_written == 1 ? "row" : "rows", id, within,
                                      options.table, options.mode, Redact(std::string(uri), uri));
    if (outcome->connections > 1) summary += std::format(", over {} connections", outcome->connections);
    summary += outcome->staged ? ". It was written beside the table of that name, and took its place when it was complete."
               : outcome->transactional ? ", in one transaction." : outcome->connections > 1 ? " and without a transaction." : ". The database did not offer a transaction.";
    summary += outcome->remark;
    if (outcome->truncated) summary += std::format(" The source has more: only the first {} rows were written (maxRows).", Grouped(options.max_rows));
    if (source->local && source->local->truncated) {
      summary += " The source handle itself was cut when it was made, and its source has more rows. To copy those too, query or scan again with a larger maxRows, or in parts.";
    }
    if (released) summary += " The source handle was released.";
    if (release && !source->local) summary += " The source handle belongs to another server, which keeps it until its lease ends.";

    FastJsonWriter w = Begin(call, 2048);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(summary);
    w.WriteRaw(",\"annotations\":{\"audience\":[\"assistant\"],\"priority\":0.9}}]");
    // What happened, as a PROV-O activity: which table was used, what was generated, and when.
    w.WriteRaw(",\"structuredContent\":{\"@context\":");
    w.WriteRaw(kResultContext);
    w.WriteRaw(",\"@id\":");
    w.WriteJsonString("urn:mcp:arrow:activity:" + NewHandleId().substr(4));
    const std::string used = std::format("urn:mcp:arrow:{}", id), location = SourceIri(uri);
    w.WriteRaw(",\"@type\":[\"prov:Activity\",\"AdbcBindStreamIngest\"],\"prov:used\":{\"@id\":");
    w.WriteJsonString(used);
    w.WriteRaw("},\"prov:generated\":{\"@id\":");
    w.WriteJsonString(ForIri(location, "#") + part);
    w.WriteRaw(",\"@type\":[\"dcat:Dataset\",\"prov:Entity\"],\"dcterms:title\":");
    w.WriteJsonString(within + options.table);
    w.WriteRaw(",\"prov:wasDerivedFrom\":");
    w.WriteJsonString(used);
    w.WriteRaw(",\"prov:atLocation\":");
    w.WriteJsonString(location);
    w.WriteRaw("},\"prov:startedAtTime\":");
    w.WriteJsonString(Iso(started));
    w.WriteRaw(",\"prov:endedAtTime\":");
    w.WriteJsonString(Iso(ended));
    w.WriteRaw(",\"handleId\":");
    w.WriteJsonString(id);
    w.WriteRaw(",\"table\":");
    w.WriteJsonString(options.table);
    if (options.db_schema) {
      w.WriteRaw(",\"schema\":");
      w.WriteJsonString(*options.db_schema);
    }
    if (options.catalog) {
      w.WriteRaw(",\"catalog\":");
      w.WriteJsonString(*options.catalog);
    }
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
    if (source->local) {  // the envelope of another server's handle does not say
      w.WriteRaw(",\"sourceTruncated\":");
      w.WriteBool(source->local->truncated);
    }
    w.WriteRaw(",\"transactional\":");
    w.WriteBool(outcome->transactional);
    if (outcome->staged) w.WriteRaw(",\"staged\":true");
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

  /// What a client gets besides the description of a table: nothing, its rows alone, or an envelope that says where they
  /// are. The rows of a small table can come with an envelope too.
  enum class Route { kSummary, kInline, kSharedMemory, kFlightUds, kFlightTcp };

  /// `text` as a part of an IRI. Characters that no IRI has are percent-encoded, and so are those in `also`.
  static std::string ForIri(std::string_view text, std::string_view also = {}) {
    std::string out;
    for (size_t i = 0; i < text.size(); ++i) {
      const auto c = static_cast<unsigned char>(text[i]);
      const bool escape = c == '%' && i + 2 < text.size() && detail::kHexValue[static_cast<unsigned char>(text[i + 1])] >= 0 &&
                          detail::kHexValue[static_cast<unsigned char>(text[i + 2])] >= 0;
      if ((c >= 0x80 || detail::kUriClass[c] != 0 || escape) && also.find(text[i]) == std::string_view::npos) {
        out.push_back(text[i]);
      } else {
        out.append({'%', detail::kUpperHex[c >> 4], detail::kUpperHex[c & 15]});
      }
    }
    return out;
  }

  /// The database, file or prefix that a tool was given, as an IRI without its secrets. Every answer names it the
  /// same way, so the record of a table that was written and that of a later query of its database meet there.
  static std::string SourceIri(std::string_view source) {
    const std::string shown = Shown(source);
    return source.starts_with('/') ? "file://" + ForIri(shown, "%?#[]") : ForIri(shown);  // a path, or else a URI
  }

  /// Every row as a list of JSON objects, or nothing when that is longer than `limit`: how much a table takes
  /// in Arrow says little about how much it takes as text.
  static Result<std::optional<std::string>> AllRows(const Handle& table, const std::vector<std::string>& names, int64_t limit) {
    FastJsonWriter w;
    JsonValueOptions options;
    options.max_bytes = static_cast<size_t>(limit);
    w.WriteByte('[');
    for (const auto& batch : table.batches) {
      for (int64_t row = 0; row < batch->num_rows(); ++row) {
        if (w.size() > 1) w.WriteByte(',');
        const Status written = WriteJsonRow(*batch, row, names, w, options);
        if (written.IsCapacityError()) return std::nullopt;
        ARROW_RETURN_NOT_OK(written);
      }
    }
    w.WriteByte(']');
    return w.Finish();
  }

  /// The first way on this server's list that the client accepts, and that reaches it. kSummary if there is none.
  ///
  /// Shared memory is first on the list, as nothing is copied to read it. But it is written now, and takes a file
  /// descriptor for as long as the handle lives. Flight costs nothing until somebody comes for the rows. So it is
  /// preferred for a client that has them in the message already.
  Route TransportFor(const Offer& offer, Handle& handle, bool in_message) const {
    const bool same_machine = !offer.host_id || *offer.host_id == host_id_;
    const Route flight = same_machine && !uds_location_.empty() && offer.Accepts(kFlightUds) ? Route::kFlightUds
                         : !tcp_location_.empty() && offer.Accepts(kFlightGrpc)              ? Route::kFlightTcp
                                                                                             : Route::kSummary;
    if (in_message && flight != Route::kSummary) return flight;
#if defined(__linux__)
    // Where handles have all the descriptors that they may have, another one takes the oldest one's. For rows that the
    // client has already that is too much.
    if (same_machine && !claim_path_.empty() && offer.Accepts(kShmMemfd) && !(in_message && store_->Crowded())) {
      const Status shared = ShareSealed(handle);
      if (shared.ok()) return Route::kSharedMemory;
      std::fprintf(stderr, "arrow_mcp_server: shared memory was not used: %s\n", shared.ToString().c_str());
    }
#endif
    return flight;
  }

  /// Turns what a source returned into a handle and the tool result that describes it.
  ///
  /// The result has three readers. `content` is for the model: a summary with the first rows.
  /// `structuredContent` is the same description as data. `_meta` carries the envelope that tells the
  /// client program where the bytes are; it is only written for clients that said they can fetch.
  std::string Answer(const Call& call, std::string_view source, Fetched fetched, int64_t preview_rows, int64_t max_rows, std::string_view remark = {}) {
    if (call.stop.stop_requested()) return {};  // nobody will learn of the handle, which would hold memory until its lease ends
    if (const Status admitted = Admit(fetched); !admitted.ok()) return ToolError(call, admitted.message());
    auto handle = std::make_shared<Handle>();
    handle->id = NewHandleId();
    handle->schema = std::move(fetched.schema);
    handle->batches = std::move(fetched.batches);
    handle->rows = fetched.rows;
    handle->truncated = fetched.truncated;
    handle->bytes = fetched.bytes;
    handle->pooled = fetched.pooled;
    const std::vector<std::string> names = UniqueFieldNames(handle->schema->fields());

    // Where this client gets the rows. Those of a small result go in the message itself. Every result also comes
    // with the first way to fetch it that reaches the client: a host needs that to pass the handle to another
    // server. If none does, the rows of a larger result go in the message too, within reason.
    Route route = Route::kSummary;
    std::string rows;
    if (call.offer.present) {
      const auto fits = [&](int64_t limit) -> Result<bool> {
        ARROW_ASSIGN_OR_RAISE(auto all, AllRows(*handle, names, limit));
        if (all) rows = std::move(*all);
        return all.has_value();
      };
      const int64_t threshold = std::max(config_.inline_threshold, call.offer.inline_threshold);
      Result<bool> in_message = false;
      if (handle->bytes < threshold) in_message = fits(8 * std::clamp(threshold, kInlineRowsBytes / 8, kMessageRowsBytes / 8));
      if (in_message.ok()) {
        route = TransportFor(call.offer, *handle, *in_message);
        if (route == Route::kSummary && !*in_message) in_message = fits(kMessageRowsBytes);
      }
      if (!in_message.ok()) return ToolError(call, in_message.status().message());
      if (route == Route::kSummary && *in_message) route = Route::kInline;
    }

    const std::shared_ptr<const Handle> held = handle;
    const HandleStore::Lease lease = store_->Add(std::move(handle));

    // ---- content: what the model reads in place of the data
    std::string text;
    if (held->schema->num_fields() == 0) {
      text = fetched.rows_affected >= 0 ? std::format("The statement ran and changed {} rows.", Grouped(fetched.rows_affected)) : std::string("The statement ran.");
      text += fetched.lost.empty() ? " It returned no table." : std::format(" What it changed stays changed, but the rows it returned cannot be shown: {}", fetched.lost);
      text += remark;
    } else {
      text = std::format("{} {} in {} {} ({}), held as Arrow handle {} until {}.", Grouped(held->rows), held->rows == 1 ? "row" : "rows",
                         held->schema->num_fields(), held->schema->num_fields() == 1 ? "column" : "columns", HumanBytes(held->bytes), held->id,
                         Iso(lease.expires));
      if (fetched.truncated) {
        text += held->rows >= max_rows ? std::format(" The source has more: the result was cut at maxRows={}.", max_rows)
                                       : std::format(" The source has more: the result was cut at this server's limit of {}.", HumanBytes(config_.max_result_bytes));
      }
      text += remark;
      std::string fields;
      for (int i = 0; i < held->schema->num_fields(); ++i) {
        if (i > 0) fields += ", ";
        fields += names[i] + ": " + held->schema->field(i)->type()->ToString();
      }
      if (fields.size() > 2000) fields = std::string(detail::StartOf(fields, 1997)) + "...";
      text += "\nSchema: [" + fields + "]";

      // The first rows, one JSON object a line. Long values are cut: this is to look at, not to compute with.
      FastJsonWriter preview;
      int64_t shown = 0;
      JsonValueOptions brief{200, 16, 4};
      brief.max_bytes = 64 * 1024;
      bool full = false;
      for (const auto& batch : held->batches) {
        for (int64_t row = 0; row < batch->num_rows() && shown < preview_rows && !full; ++row) {
          const size_t before = preview.size();
          preview.WriteByte('\n');
          const Status written = WriteJsonRow(*batch, row, names, preview, brief);
          if (!written.ok() && !written.IsCapacityError()) return ToolError(call, written.message());
          if (written.ok()) {
            ++shown;
          } else {
            preview.Truncate(before);
          }
          full = !written.ok() || preview.size() >= 16 * 1024;
        }
      }
      if (shown > 0) {
        text += shown == held->rows ? (shown == 1 ? std::string("\nThe row:") : std::format("\nAll {} rows:", shown)) : std::format("\nFirst {} rows:", shown);
        text += preview.Finish();
      } else if (full) {
        text += "\nThe first row is too long to show here.";
      }
      if (!rows.empty()) {
        text += "\nEvery row is in structuredContent.rows.";
      } else if (shown < held->rows) {
        text += call.offer.present && route == Route::kSummary ? "\nThis client accepts no way of passing rows that this server has for it, and they are too long for this message."
                                                               : "\nThe other rows are not in this message.";
        text += " Pass the handle to a tool that accepts one";
        if (config_.handle_tickets && !FlightLocation().empty()) {
          text += std::format(", or read them all with Arrow Flight: DoGet at {} with the handle as the ticket", FlightLocation());
        }
        text += ".";
      }
    }

    FastJsonWriter w = Begin(call, text.size() + 2048);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(text);
    w.WriteRaw(",\"annotations\":{\"audience\":[\"assistant\"],\"priority\":0.9}}]");

    // ---- structuredContent: the same description as data, which also reads as a JSON-LD 1.1 node
    w.WriteRaw(",\"structuredContent\":{\"@context\":");
    w.WriteRaw(kResultContext);
    w.WriteRaw(",\"@id\":");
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
    const std::string from = SourceIri(source);
    w.WriteRaw(",\"prov:wasDerivedFrom\":");
    w.WriteJsonString(from);
    w.WriteRaw(",\"prov:hadPrimarySource\":");
    w.WriteJsonString(from);
    w.WriteRaw(",\"prov:generatedAtTime\":");
    w.WriteJsonString(Iso(lease.issued));
    w.WriteRaw(",\"dcterms:valid\":");
    w.WriteJsonString(Iso(lease.expires));
    if (config_.handle_tickets && !FlightLocation().empty()) {
      w.WriteRaw(",\"flightLocation\":");
      w.WriteJsonString(FlightLocation());
    }
    if (!rows.empty()) {
      w.WriteRaw(",\"rows\":");
      w.WriteRaw(rows);
    }
    w.WriteRaw("},\"isError\":false");

    // ---- _meta: where the bytes are. This server's own sockets, tokens and signed tickets appear only here.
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
  const ArgumentNames arguments_;
  std::mutex mutex_;
  Offer handshake_offer_;
  std::atomic<bool> batches_{false};  // whether the client may send them: decided in `initialize`
};

// ============================================================================================ stdio

/// Writes responses to the client, one JSON document a line, whole lines at a time.
///
/// A client that does not read fills the pipe. Whoever writes then waits for it, but not once a signal has said to
/// stop (`stop_fd` can be read): a client that sends one may have stopped reading for good.
class Output {
 public:
  Output(int fd, int stop_fd) : fd_(fd), stop_fd_(stop_fd) {}

  void Send(std::string line) {
    if (line.empty()) return;
    line.push_back('\n');
    const std::lock_guard lock(mutex_);
    for (size_t sent = 0; sent < line.size() && !over_;) {
      pollfd watched[2] = {{fd_, POLLOUT, 0}, {stop_fd_, POLLIN, 0}};
      if (::poll(watched, 2, -1) < 0) continue;
      if (watched[0].revents == 0 && ::poll(watched, 1, 1000) <= 0) {
        over_ = true;
        break;
      }
      // This much fits into a pipe that can be written to, so the write does not wait where the poll above cannot see it.
      const ssize_t wrote = ::write(fd_, line.data() + sent, std::min<size_t>(line.size() - sent, PIPE_BUF));
      if (wrote > 0) sent += static_cast<size_t>(wrote);
      over_ = wrote == 0 || (wrote < 0 && errno != EINTR && errno != EAGAIN);  // the client is gone: reading stdin will say so too
    }
  }

 private:
  const int fd_, stop_fd_;
  std::mutex mutex_;
  bool over_ = false;  // a line may have ended in the middle, so nothing can follow it
};

/// Collects the answers to the messages of a batch, and sends them as one array when the last one is there.
class BatchAnswers {
 public:
  BatchAnswers(Output& output, int64_t messages) : output_(output), missing_(messages) {}

  /// Takes the answer to one of the messages: empty when that message needs none.
  void Add(std::string_view answer) {
    const std::lock_guard lock(mutex_);
    if (!answer.empty()) (answers_ += answers_.empty() ? '[' : ',') += answer;
    if (--missing_ == 0 && !answers_.empty()) output_.Send(std::move(answers_ += ']'));
  }

 private:
  Output& output_;
  std::mutex mutex_;
  int64_t missing_;
  std::string answers_;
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

/// The tool calls that run or wait to run, each with the id of its request.
///
/// A call that is told to stop asks its database to stop, and that can take a while. So it happens on threads
/// of its own, and while a call has not stopped yet another one gets a thread in its place: calls that nobody
/// waits for any more, and that never end, do not keep others from running.
class RunningCalls {
 public:
  Status Start() {
    ARROW_ASSIGN_OR_RAISE(workers_, arrow::internal::ThreadPool::Make(kWorkers));
    ARROW_ASSIGN_OR_RAISE(stoppers_, arrow::internal::ThreadPool::Make(4));
    return Status::OK();
  }

  /// Runs `call` on a thread of its own, as soon as there is one.
  void Run(std::string id, std::function<void(const std::stop_token&)> call) {
    std::list<Running>::iterator entry;
    {
      const std::lock_guard lock(mutex_);
      entry = running_.insert(running_.end(), Running{std::move(id)});
    }
    const auto run = [this, entry, call = std::move(call)] {
      {
        const std::lock_guard lock(mutex_);
        entry->started = true;
      }
      call(entry->stop.get_token());
      const std::lock_guard lock(mutex_);
      running_.erase(entry);
      Resize();
      changed_.notify_all();
    };
    if (!workers_->Spawn(run).ok()) run();  // the system has no more threads: this one does it
  }

  /// Tells the call with this id to stop, or every call when there is no id.
  void Stop(const std::optional<std::string>& id = std::nullopt) {
    const std::lock_guard lock(mutex_);
    for (Running& call : running_) {
      if (call.stopping || (id && call.id != *id)) continue;
      call.stopping = true;
      // One that waits for its turn has nothing to stop yet, and must not begin.
      if (!call.started || !stoppers_->Spawn([stop = call.stop]() mutable { stop.request_stop(); }).ok()) call.stop.request_stop();
    }
    Resize();
  }

  /// Waits until every call is over, but not longer than this. Returns how many are not.
  size_t Wait(std::chrono::milliseconds longest) {
    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, longest, [this] { return running_.empty(); });
    return running_.size();
  }

  void Shutdown() {
    (void)workers_->Shutdown();
    (void)stoppers_->Shutdown();
  }

 private:
  static constexpr int kWorkers = 8, kMostReplaced = 64;

  struct Running {
    std::string id;
    std::stop_source stop = {};
    bool started = false, stopping = false;
  };

  void Resize() {
    const auto stopping = std::count_if(running_.begin(), running_.end(), [](const Running& call) { return call.stopping; });
    (void)workers_->SetCapacity(kWorkers + static_cast<int>(std::min<std::ptrdiff_t>(stopping, kMostReplaced)));
  }

  std::mutex mutex_;
  std::condition_variable changed_;
  std::list<Running> running_;
  std::shared_ptr<arrow::internal::ThreadPool> workers_, stoppers_;
};

int g_stop_pipe[2] = {-1, -1};

extern "C" void OnStopSignal(int) {
  const char byte = 1;
  (void)!::write(g_stop_pipe[1], &byte, 1);
}

/// Whether a signal has said to stop. The byte it wrote stays where it is, so the answer does not change back.
bool StopRequested() {
  pollfd stop{g_stop_pipe[0], POLLIN, 0};
  return ::poll(&stop, 1, 0) > 0;
}

/// Whether anyone listens on the Unix socket at `path`. Only a refusal says that nobody does: a server that is too
/// busy for another connection is there, and so is one that this user may not use.
bool IsAnswered(const std::string& path) {
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  if (path.size() >= sizeof(address.sun_path)) return false;
  std::memcpy(address.sun_path, path.data(), path.size());
  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  ::fcntl(fd, F_SETFL, O_NONBLOCK);
  const bool refused = ::connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0 && (errno == ECONNREFUSED || errno == ENOENT);
  if (fd >= 0) ::close(fd);
  return !refused;
}

/// Removes the socket directories that killed servers of this user left in `base`: what MakeRuntimeDirectory made, with
/// a socket in it that nobody answers. A symbolic link is not followed, whatever it is called.
///
/// Nobody answers yet in the directory of a server that is just starting, so one is left alone until it is a minute old.
/// Those of the Python data plane have longer names, and are its own to remove.
void RemoveAbandoned(const std::string& base) {
  const auto now = Clock::to_time_t(Clock::now());
  std::error_code failed;
  for (std::filesystem::directory_iterator entry(base, failed), end; !failed && entry != end; entry.increment(failed)) {
    const std::string path = entry->path().string(), name = entry->path().filename().string();
    if (!name.starts_with("mcpa-") || name.size() != std::string_view("mcpa-XXXXXX").size()) continue;
    struct stat found {};
    if (::lstat(path.c_str(), &found) != 0 || !S_ISDIR(found.st_mode) || found.st_uid != ::geteuid() || found.st_mtime > now - 60) continue;
    const std::string claims = path + "/fd.sock", flight = path + "/flight.sock";
    if (IsAnswered(claims) || IsAnswered(flight)) continue;
    const bool had_claims = ::unlink(claims.c_str()) == 0, had_flight = ::unlink(flight.c_str()) == 0;
    if (had_claims || had_flight) ::rmdir(path.c_str());  // which fails if there is anything else in it
  }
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
    if (::mkdtemp(path.data()) == nullptr) continue;  // mode 0700
    RemoveAbandoned(base);
    return path;
  }
  return {};
}

constexpr std::string_view kUsage = R"(Usage: arrow_mcp_server [options]

An MCP server on stdin and stdout. It runs SQL through Arrow ADBC, reads Parquet, Arrow IPC and CSV
from object storage, and writes either into a database table. Tools answer with a summary and a handle;
the rows are served from sealed shared memory and over Arrow Flight.

  --flight-uri URI         Where Flight listens: grpc+tcp://host:port, or grpc+unix:///path for a Unix socket that
                           only this user can reach. Default grpc+tcp://127.0.0.1:0 (any free port).
  --flight-advertise URI   The address clients should use, if it differs from where Flight listens.
  --private-tickets        Do not accept a handle id as a Flight ticket, and do not tell the model where
                           Flight is. Only clients that speak the io.github.josaum/arrow extension can
                           then fetch rows.
  --allow SOURCE           Only open this source, to read or to write. Repeat for more. A SOURCE ending in '/'
                           allows everything under it, and a scheme everything of its kind:
                           --allow s3://reports/ --allow profile://
  --allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Repeat for more;
                           '*' is any host. Without it, only this machine.
  --allow-context URL      A table's JSON-LD context may refer to the context at URL. Repeat for more.
                           Without it, a context has to be written out in full.
  --lease-seconds N        How long a handle lives unless its client extends it. Default 180.
  --drain-seconds N        How long running calls and clients fetching rows may go on after the input has ended.
                           Default 30.
  --inline-threshold N     Results smaller than N bytes go to data-plane clients as plain rows. Default 32768.
  --max-result-bytes N     One result keeps at most about this much; the answer says when it was cut. Default 1 GiB.
  --max-held-bytes N       All handles together keep at most this much; the oldest go first. Default 4 GiB.
  --input-timeout-seconds N
                           Give up on a handle of another server that sends nothing for so long. Default 60.
  --version, --help
)";

Result<Config> ParseArguments(int argc, char** argv) {
  Config config;
  const auto number = [](std::string_view name, const char* text, int64_t minimum, int64_t maximum, int64_t* out) -> Status {
    char* end = nullptr;
    errno = 0;
    const long long value = std::strtoll(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < minimum || value > maximum) {
      return Status::Invalid(name, " needs a whole number from ", minimum, " to ", maximum);
    }
    *out = value;
    return Status::OK();
  };
  // Leases are added to clocks that count nanoseconds in 64 bits, and the two sizes to each other.
  constexpr int64_t kTenYears = int64_t{3652} * 24 * 3600, kExbibyte = int64_t{1} << 60;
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
      ARROW_RETURN_NOT_OK(number(name, value, 1, kTenYears, &config.lease_seconds));
    } else if (name == "--drain-seconds") {
      ARROW_RETURN_NOT_OK(number(name, value, 0, 3600, &config.drain_seconds));
    } else if (name == "--inline-threshold") {
      ARROW_RETURN_NOT_OK(number(name, value, 0, kExbibyte, &config.inline_threshold));
    } else if (name == "--max-result-bytes") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, kExbibyte, &config.max_result_bytes));
    } else if (name == "--max-held-bytes") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, kExbibyte, &config.max_held_bytes));
    } else if (name == "--input-timeout-seconds") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, 86'400, &config.input_timeout_seconds));
    } else {
      return Status::Invalid(name, " is not an option");
    }
  }
  config.max_result_bytes = std::min(config.max_result_bytes, config.max_held_bytes);  // a result is held as a handle
  return config;
}

/// Whether another program has this TCP port, on any of the addresses that `host` stands for.
bool IsTaken(const std::string& host, int port) {
  addrinfo wanted{};
  wanted.ai_socktype = SOCK_STREAM;
  addrinfo* addresses = nullptr;
  if (::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &wanted, &addresses) != 0) return false;
  bool taken = false;
  for (const addrinfo* address = addresses; address != nullptr && !taken; address = address->ai_next) {
    const int fd = ::socket(address->ai_family, SOCK_STREAM, 0);
    const int on = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));  // as gRPC does: connections that are over take nothing
    taken = ::bind(fd, address->ai_addr, address->ai_addrlen) != 0 && errno == EADDRINUSE;
    if (fd >= 0) ::close(fd);
  }
  ::freeaddrinfo(addresses);
  return taken;
}

/// Whether `host` stands for every address of this machine: 0.0.0.0, [::], and the other ways to write them.
bool IsWildcard(const std::string& host) {
  in_addr v4{};
  in6_addr v6{};
  return (::inet_aton(host.c_str(), &v4) != 0 && v4.s_addr == INADDR_ANY) || (::inet_pton(AF_INET6, host.c_str(), &v6) == 1 && IN6_IS_ADDR_UNSPECIFIED(&v6));
}

/// Flight where --flight-uri says it is.
struct Listener {
  std::unique_ptr<HandleFlightService> service;
  std::string location;  // for clients
  std::string socket;    // the path it listens at, when that is not TCP
};

/// Starts Flight on TCP: where --flight-uri says or, when that port is taken, on a free one.
Result<Listener> StartTcpFlight(const Config& config, const std::shared_ptr<HandleStore>& store, const std::shared_ptr<const TicketSigner>& signer) {
  arrow::util::Uri uri;
  ARROW_RETURN_NOT_OK(uri.Parse(config.flight_uri));
  if ((uri.scheme() != "grpc" && uri.scheme() != "grpc+tcp") || uri.port() < 0) {
    return Status::Invalid("--flight-uri must be grpc://host:port, grpc+tcp://host:port or grpc+unix:///path. TLS is not built in.");
  }
  const std::string host = uri.host();
  const auto address = [&uri](const std::string& at, int port) { return std::format("{}://{}:{}", uri.scheme(), arrow::util::UriEncodeHost(at), port); };
  std::unique_ptr<HandleFlightService> service;
  const auto listen = [&](int port) {
    const auto location = arrow::flight::Location::Parse(address(host, port));
    service = std::make_unique<HandleFlightService>(store, signer, config.handle_tickets);
    return location.ok() && service->Init(arrow::flight::FlightServerOptions(*location)).ok();
  };

  // Flight says only that it did not start, after gRPC has printed errors of its own. So the usual reason is looked for
  // first, and once more if Flight did not start: another program may have been faster.
  const bool everywhere = IsWildcard(host);
  const auto taken_now = [&] { return IsTaken(everywhere ? "0.0.0.0" : host, uri.port()); };
  bool taken = taken_now();
  bool listens = !taken && listen(uri.port());
  if (!listens && !taken) taken = taken_now();
  if (taken && !config.flight_advertise.empty()) {
    return Status::IOError(config.flight_uri, " is taken by another program, and --flight-advertise tells clients that this server is there. ",
                           "Stop the other program, or use another port.");
  }
  if (taken) listens = listen(0);
  if (!listens) return Status::IOError("cannot listen at ", config.flight_uri, ". Is that an address of this machine, and may this user listen on that port?");
  if (taken) {
    std::fprintf(stderr, "arrow_mcp_server: %s is taken by another program. Flight listens on port %d instead, and clients learn that from the answers.\n",
                 config.flight_uri.c_str(), service->port());
  }

  if (host != "127.0.0.1" && host != "localhost" && host != "::1") {
    std::fprintf(stderr, "arrow_mcp_server: Flight listens on %s without TLS or sign-in. Anyone who can reach it and holds a ticket can read the rows.\n",
                 host.c_str());
  }
  std::string advertise = config.flight_advertise;
  if (advertise.empty()) {
    // No client can go to a wildcard address. For both of them gRPC listens on IPv4 as well, whether or not there is IPv6.
    advertise = address(everywhere ? "127.0.0.1" : host, service->port());
    if (everywhere) {
      std::fprintf(stderr, "arrow_mcp_server: clients are sent to %s, which only this machine can reach. For others, give the address to use with --flight-advertise.\n",
                   advertise.c_str());
    }
  }
  return Listener{std::move(service), std::move(advertise), {}};
}

/// Starts Flight on a Unix socket that only this user can connect to.
Result<Listener> StartUnixFlight(const Config& config, const std::shared_ptr<HandleStore>& store, const std::shared_ptr<const TicketSigner>& signer) {
  arrow::util::Uri uri;
  const auto location = arrow::flight::Location::Parse(config.flight_uri);
  if (!location.ok() || !uri.Parse(config.flight_uri).ok() || !uri.host().empty() || !uri.path().starts_with('/')) {
    return Status::Invalid("--flight-uri must be a URI with the full path of the socket, as in grpc+unix:///run/user/1000/flight.sock");
  }
  const std::string path = uri.path();
  const std::string directory = path.substr(0, path.rfind('/') + 1);
  if (::access(directory.c_str(), W_OK | X_OK) != 0) return Status::IOError("cannot make a socket in the directory that --flight-uri names: ", std::strerror(errno));

  // gRPC replaces a socket that it finds at its path. That is right for one that a killed server left, and only for that.
  // Servers that start at the same moment take turns, by a lock on the directory: otherwise each would find nobody there,
  // and one of them would lose its socket to the other.
  const int turn = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  for (int tries = 0; turn >= 0 && tries < 200 && ::flock(turn, LOCK_EX | LOCK_NB) != 0; ++tries) std::this_thread::sleep_for(std::chrono::milliseconds(10));
  auto service = std::make_unique<HandleFlightService>(store, signer, config.handle_tickets);
  const bool taken = IsAnswered(path);
  bool listens = false;
  if (!taken) {
    const mode_t usual = ::umask(0177);  // gRPC leaves the mode to this. Set before, there is no moment in which others can connect.
    listens = service->Init(arrow::flight::FlightServerOptions(*location)).ok();
    ::umask(usual);
  }
  if (turn >= 0) ::close(turn);
  if (taken) return Status::IOError("another program listens at the path that --flight-uri names. Stop it, or use another path.");
  if (!listens) return Status::IOError("cannot listen at the path that --flight-uri names. A path has at most 107 characters, and nothing but a socket may be there.");
  return Listener{std::move(service), config.flight_advertise.empty() ? config.flight_uri : config.flight_advertise, path};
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
    std::fprintf(stderr, "arrow_mcp_server: %s: %s\n", std::string(what).c_str(), status.message().c_str());
    return 1;
  };
  if (const Status st = arrow::compute::Initialize(); !st.ok()) return fail("Arrow could not start", st);
  // Reading object storage is waiting on many requests at once: give Arrow's I/O pool the threads for it.
  const int cores = static_cast<int>(std::max(4U, std::thread::hardware_concurrency()));
  (void)arrow::SetCpuThreadPoolCapacity(cores);
  (void)arrow::io::SetIOThreadPoolCapacity(std::max(64, cores * 4));
  // Half of the descriptors are for handles in shared memory, the rest for drivers, files and connections.
  rlimit descriptors{};
  if (::getrlimit(RLIMIT_NOFILE, &descriptors) == 0 && descriptors.rlim_cur < descriptors.rlim_max) {
    descriptors.rlim_cur = descriptors.rlim_max;
    (void)::setrlimit(RLIMIT_NOFILE, &descriptors);
    (void)::getrlimit(RLIMIT_NOFILE, &descriptors);
  }
  const auto most = static_cast<int64_t>(std::clamp<rlim_t>(descriptors.rlim_cur / 2, 16, 1 << 20));
  auto store = std::make_shared<HandleStore>(std::chrono::seconds(config.lease_seconds), config.max_held_bytes, most);
  BudgetPool::Instance()->Limit(config.max_held_bytes + config.max_result_bytes, [store](int64_t size) { return store->MakeRoom(size); });
  auto signer = std::make_shared<const TicketSigner>();

  auto flight = config.flight_uri.starts_with(kUnixScheme) ? StartUnixFlight(config, store, signer) : StartTcpFlight(config, store, signer);
  if (!flight.ok()) return fail("Flight could not start", flight.status());
  // A client that only accepts flight-grpc expects an address on TCP, and is never sent to a Unix socket.
  std::string tcp_location, uds_location, claim_path;
  (flight->location.starts_with(kUnixScheme) ? uds_location : tcp_location) = flight->location;

  // Same-machine transports live in a directory only this user can enter.
  const std::string directory = MakeRuntimeDirectory();
  std::unique_ptr<HandleFlightService> uds_flight;
  if (directory.empty()) {
    std::fputs("arrow_mcp_server: no private directory for sockets; shared memory and Flight over Unix sockets are off\n", stderr);
  } else if (uds_location.empty()) {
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

  Server server(config, store, signer, tcp_location, uds_location, claim_path);
  Output output(out_fd, g_stop_pipe[0]);
  RunningCalls calls;
  if (const Status st = calls.Start(); !st.ok()) return fail("Could not start worker threads", st);

  // Tool calls run side by side; everything else is answered in the order it arrives, so that a
  // handshake is always finished before the calls that follow it.
  const auto answer = [&](const std::shared_ptr<const Message>& message, const std::function<void(std::string)>& send) {
    if (std::string id = Server::Cancels(*message); !id.empty()) {
      calls.Stop(std::move(id));
      return send({});
    }
    if (!Server::IsToolCall(*message)) return send(server.Dispatch(*message));
    calls.Run(Server::IdOf(*message), [&server, message, send, named = server.Named(*message)](const std::stop_token& stop) {
      std::string text = stop.stop_requested() ? std::string() : server.Dispatch(*message, stop, named);
      if (stop.stop_requested()) text.clear();  // who cancels a request does not wait for its answer
      send(std::move(text));
    });
  };
  LineReader reader(STDIN_FILENO, g_stop_pipe[0], size_t{64} << 20);
  std::string line;
  while (true) {
    const LineReader::Next next = reader.Read(&line);
    if (next == LineReader::Next::kStopped || next == LineReader::Next::kEnd) break;
    if (next == LineReader::Next::kTooLong) {
      output.Send(R"({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"The message is longer than 64 MiB"}})");
      continue;
    }
    const auto message = std::make_shared<const Message>(line);
    dom::array parts;
    if (!server.IsBatch(*message, &parts)) {
      answer(message, [&output](std::string text) { output.Send(std::move(text)); });
      continue;
    }
    const auto answers = std::make_shared<BatchAnswers>(output, std::distance(parts.begin(), parts.end()));
    for (const dom::element part : parts) {
      answer(std::make_shared<const Message>(message, part), [answers](const std::string& text) { answers->Add(text); });
    }
  }

  // No more requests will come. Calls that are running may still be answered: a client that closed its
  // end can go on reading. But a query that never returns must not keep this process alive, and a signal
  // means go now.
  auto deadline = Steady::now() + std::chrono::seconds(config.drain_seconds);
  const auto remove_sockets = [&] {
#if defined(__linux__)
    claims.reset();
#endif
    std::error_code ignored;
    if (!directory.empty()) std::filesystem::remove_all(directory, ignored);
  };
  // Whether to go on waiting. A signal is heard here whenever it came. The sockets then go first, because whoever sent it
  // may not wait for the rest.
  bool signalled = false;
  const auto time_left = [&] {
    if (!signalled && StopRequested()) {
      signalled = true;
      remove_sockets();
      deadline = std::min(deadline, Steady::now() + std::chrono::seconds(3));
    }
    return Steady::now() < deadline;
  };
  constexpr auto kLook = std::chrono::milliseconds(100);  // from one look at the above to the next
  const auto leave_now = [&](int code) {
    if (!flight->socket.empty()) ::unlink(flight->socket.c_str());  // Flight does this itself when it is shut down
    std::_Exit(code);
  };
  size_t running = calls.Wait(std::chrono::milliseconds(0));
  while (running > 0 && time_left() && !signalled) running = calls.Wait(kLook);
  remove_sockets();
  if (running > 0) {
    // What still runs is told to stop, and has a moment to undo what it began.
    calls.Stop();
    const size_t left = calls.Wait(std::chrono::seconds(3));
    const std::string when = signalled ? "when the signal to stop came" : std::format("{} s after the input ended (--drain-seconds)", config.drain_seconds);
    std::fprintf(stderr, "arrow_mcp_server: %zu %s still running %s, and got no answer. %zu did not stop.\n", running, running == 1 ? "call was" : "calls were", when.c_str(), left);
    if (left > 0) leave_now(1);
  }
  const int code = running > 0 && !signalled ? 1 : 0;
  calls.Shutdown();
  // Rows that clients are still reading get the rest of the time, too. Only then is Flight shut down: it would wait without
  // end for a client that has stopped reading, and it sometimes closes a connection before the last rows have arrived.
  const auto sending = [&] { return flight->service->sending() > 0 || (uds_flight && uds_flight->sending() > 0); };
  if (sending()) {
    while (sending() && time_left()) std::this_thread::sleep_for(kLook);
    std::this_thread::sleep_for(kLook);  // for the last rows to arrive: their stream ends when they are on their way
    if (sending()) leave_now(code);
  }
  // Shutting Flight down takes milliseconds, except after a large table was sent: then gRPC can sleep for ten seconds over
  // it, with nothing left to wait for.
  const auto gone = std::async(std::launch::async, [&] {
    (void)flight->service->Shutdown();
    if (uds_flight) (void)uds_flight->Shutdown();
    flight->service.reset();
    uds_flight.reset();
  });
  if (gone.wait_for(std::chrono::milliseconds(500)) != std::future_status::ready) std::_Exit(code);
  store->Clear();
  // A scan that failed, or that was cut, may have left reads and decoding behind in Arrow's threads. On the ordinary way
  // out those would meet what they use while it is destroyed.
#if defined(__SANITIZE_ADDRESS__)  // which looks for leaks on the ordinary way out
  if (mcp::adbc::ThreadsLeftWaiting() == 0) {
    static_cast<arrow::internal::ThreadPool*>(arrow::io::default_io_context().executor())->WaitForIdle();
    arrow::internal::GetCpuThreadPool()->WaitForIdle();
    arrow::fs::EnsureFinalized();
    return code;
  }
#endif
  std::_Exit(code);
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
