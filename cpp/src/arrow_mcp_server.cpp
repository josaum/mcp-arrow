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
#include <arrow/csv/api.h>
#include <arrow/dataset/api.h>
#include <arrow/filesystem/api.h>
#include <arrow/flight/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/cancel.h>
#include <arrow/util/config.h>
#include <arrow/util/decimal.h>
#include <arrow/util/thread_pool.h>
#include <arrow/util/uri.h>

#include <parquet/arrow/reader.h>
#include <parquet/exception.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>
#include <parquet/properties.h>
#include <parquet/schema.h>
#include <parquet/size_statistics.h>

#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#if defined(__linux__)
#include <sys/prctl.h>
#endif
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/eventfd.h>
#else
#define POLLRDHUP 0  // only Linux has it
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
#include <deque>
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
#include <set>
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

#if defined(ARROW_MCP_COVERAGE)
extern "C" void __gcov_dump(void);  // NOLINT: the name that GCC gives it
#endif

namespace mcp::hyperplane {

/// Ends the process without destroying anything. A build that counts which lines ran writes its counts first: it would
/// do that on the ordinary way out only.
[[noreturn]] inline void LeaveAtOnce(int code) {
#if defined(ARROW_MCP_COVERAGE)
  __gcov_dump();
#endif
  std::_Exit(code);
}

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
using mcp::results::Origin;

constexpr std::string_view kServerName = "arrow-mcp-hyperplane";
constexpr std::string_view kServerVersion = ARROW_MCP_SERVER_VERSION;

// The data plane of this repository. See docs/data-plane.md.
constexpr std::string_view kExt = "io.github.josaum/arrow";
constexpr std::string_view kReleaseMethod = "io.github.josaum/arrow/release";
constexpr std::string_view kExtendLeaseMethod = "io.github.josaum/arrow/extendLease";
/// Where a host puts the envelopes of handles that another server issued, by handle id.
constexpr std::string_view kInputsMeta = "io.github.josaum/arrow-inputs";
/// Where the answer of a tool has its first rows as data, for the page that shows them. See Server::Answer.
constexpr std::string_view kPreviewMeta = "io.github.josaum/arrow-preview";
constexpr std::string_view kEnvelopeVersion = "1.0.0";
/// The longest JSON-LD document export_handle_jsonld returns. An export is for reading; the table is behind the handle.
constexpr size_t kExportBytes = 256'000;
/// What one answer to the page's own tool holds at most: the owner's figures (docs/specs/live-table.md).
constexpr int64_t kViewRows = 200;
constexpr size_t kViewBytes = 256'000;
constexpr std::string_view kViewTool = "query_table_view";
/// The most that the rows of a small result may take in a message, where there is another way to pass them,
/// and the most they may take at all.
constexpr int64_t kInlineRowsBytes = 1 << 20, kMessageRowsBytes = 16 << 20;
/// What the rest of a message with many rows may take: the summary, the columns and the envelope.
constexpr int64_t kAroundRows = 256 << 10;
/// The most tables that one statement of query_handles may be given.
constexpr size_t kMostTables = 32;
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
/// What the versions of MCP before 2026-07-28 answer for a resource that is not there. From then on it is kInvalidParams.
constexpr int kResourceNotFound = -32002;
// MCP Apps (io.modelcontextprotocol/ui, its specification of 2026-01-26): a client says with this extension that it
// shows pages, and of which type. The one page of this server is ui/table.html, which the build compiles in as it is.
constexpr std::string_view kUiExt = "io.modelcontextprotocol/ui";
constexpr std::string_view kPageType = "text/html;profile=mcp-app";
constexpr char kTablePageBytes[] = {
#include "table_page.inc"
};
constexpr std::string_view kTablePage(kTablePageBytes, sizeof(kTablePageBytes));
constexpr int kUnsupportedProtocolVersion = -32022;

/// The JSON-LD context of a result's structuredContent. Its plain terms are defined in docs/data-plane.md, under
/// "The terms of a result". The columns keep their order. The rows are data and nothing else: they are a JSON literal, so
/// that no column of theirs is read as a term, or as a keyword such as "@context". What a table was derived
/// from and where it is are references, not texts, so that the answers of several calls make one graph.
constexpr std::string_view kResultContext =
    R"({"@version":1.1,"@vocab":"https://github.com/josaum/mcp-arrow/blob/main/docs/data-plane.md#","dcat":"http://www.w3.org/ns/dcat#",)"
    R"("prov":"http://www.w3.org/ns/prov#","dcterms":"http://purl.org/dc/terms/","columns":{"@container":"@list"},"rows":{"@type":"@json"},)"
    R"("prov:wasDerivedFrom":{"@type":"@id"},"prov:hadPrimarySource":{"@type":"@id"},"prov:atLocation":{"@type":"@id"},)"
    R"("prov:generatedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},"prov:startedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},)"
    R"("prov:endedAtTime":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"},"dcterms:valid":{"@type":"http://www.w3.org/2001/XMLSchema#dateTime"}})";

/// What a budget for the whole process sets aside for the process itself before the rest goes to data: the program and its
/// libraries, the drivers that are loaded (some bring the runtime of Go), and gRPC.
///
/// PROVISIONAL. An idle server was measured at 41 MB, and at 118 MB with the drivers of SQLite, DuckDB and Flight SQL
/// loaded. The drivers written in Go were not measured under load, and the rest of the 256 MiB is for them. The usage text
/// and cpp/README.md name the value too.
/// About what a CSV file takes while it is read, beside its rows: the blocks that wait, and what is made of them.
constexpr int64_t kCsvQueuedBytes = int64_t{16} << 20;
constexpr int64_t kProvisionalFixedOverheadBytes = int64_t{256} << 20;
/// Of what is left, handles get four parts and one result one.
constexpr int64_t kHeldParts = 4, kResultParts = 1;
/// The budget that the limits come from when no option says anything. It is the same on every machine.
constexpr int64_t kDefaultBudgetBytes = int64_t{8} << 30;
constexpr int64_t kDefaultResultBytes = (kDefaultBudgetBytes - kProvisionalFixedOverheadBytes) / (kHeldParts + kResultParts) * kResultParts;
constexpr int64_t kDefaultHeldBytes = kDefaultBudgetBytes - kProvisionalFixedOverheadBytes - kDefaultResultBytes;

/// Who is offered the page that shows a result as a table (MCP Apps): --table-view.
enum class TableView {
  kDeclared,  ///< the clients that say that they show such pages
  kAll,       ///< every client: a host can show such pages and not say so
  kNone,      ///< nobody, and the server has no resources
};

struct Config {
  std::string flight_uri = "grpc+tcp://127.0.0.1:0";
  std::string flight_advertise;
  /// Whether a handle id is itself a Flight ticket, and results say where to redeem it.
  bool handle_tickets = true;
  TableView table_view = TableView::kDeclared;
  int64_t lease_seconds = 180;
  /// How long running calls and clients fetching rows may go on after the input has ended.
  int64_t drain_seconds = 30;
  int64_t inline_threshold = 32 * 1024;
  int64_t max_result_bytes = kDefaultResultBytes;
  int64_t max_held_bytes = kDefaultHeldBytes;
  /// --memory-limit: what the operator gives the process as a whole, or 0 if it was not given. The two limits above
  /// have to fit into it, and are worked out from it where they were not given themselves. See FitMemoryLimit.
  int64_t memory_limit = 0;
  bool held_derived = false, result_derived = false;
  /// The only sources tools may open. An entry ending in '/' allows everything under it, and one that is a scheme
  /// everything of its kind. With none, only databases in memory are open. See Server::CheckSource.
  std::vector<std::string> allow;
  /// Set by --allow '*': tools may open whatever this process can reach.
  bool everything = false;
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

/// Whether a parameter of an Azure URI says who is asking: the fields of a SAS token as Arrow (27.0.0) knows them, and what
/// a service principal signs in with. The account that is asked is not among them.
bool SignsIn(std::string_view scheme, std::string_view name) {
  return mcp::adbc::OneOf(scheme, {"abfs", "abfss", "azure"}) &&
         mcp::adbc::OneOf(name, {"credential_kind", "tenant_id", "client_id", "client_secret", "sv", "ss", "sr", "st", "se", "sp", "si", "sip", "spr", "skoid", "sktid", "srt",
                                 "skt", "ske", "skv", "sks", "saoid", "suoid", "scid", "sdd", "ses", "sig", "rscc", "rscd", "rsce", "rscl", "rsct"});
}

/// Whether a parameter says how a connection is encrypted, or how the server at its other end is checked.
bool IsAboutTls(std::string_view name) {
  const std::string lower = Lower(name);
  return lower.starts_with("ssl") || mcp::adbc::OneOf(lower, {"tls", "encrypt", "trustservercertificate", "certificate", "hostnameincertificate"});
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
  if (colon != std::string_view::npos && !mcp::adbc::OneOf(scheme, {"file", "duckdb", "sqlite"})) {
    const bool port = authority.find_first_not_of("0123456789", colon + 1) == std::string_view::npos;
    if (mcp::adbc::OneOf(scheme, {"s3", "abfs", "abfss", "azure", "gs", "gcs"})) {
      // The keys of a store have a "/" at times, and never an "@".
      if (at == std::string_view::npos && !port) at = uri.find('@');
    } else {
      if (at != std::string_view::npos) at = uri.substr(0, uri.find('?')).rfind('@');
      if (at == std::string_view::npos && !port) at = uri.rfind('@');
    }
  }
  return at == std::string_view::npos || colon > at ? std::string_view() : uri.substr(colon + 1, at - colon - 1);
}

/// The parameters of a URI, as written: what follows its first "?" from `from` on. If there is one before that only, they may
/// have begun there already. Some drivers know no "#", so it ends nothing here.
std::vector<std::pair<std::string_view, std::string_view>> ParametersOf(std::string_view uri, size_t from = 0) {
  std::vector<std::pair<std::string_view, std::string_view>> found;
  if (SchemeOf(uri).empty() || uri.find('?') == std::string_view::npos) return found;
  const size_t question = uri.find('?', from);
  uri.remove_prefix(question == std::string_view::npos ? from : question + 1);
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
  // Arrow leaves out what follows a "#". To DuckDB and SQLite it is a part of the name.
  return mcp::adbc::PercentDecoded(uri.substr(0, scheme == "file" ? uri.find_first_of("?#") : uri.find('?')));
}

/// Where a source is, so that two can be compared: without parameters, and without a "/" at its end. A path and a file://
/// URI of the same file are one place, and a database in that file is another.
std::string PlaceOf(std::string_view source) {
  const std::string scheme = SchemeOf(source);
  const auto path = LocalPath(source);
  std::string place = path ? (scheme.empty() ? "file" : scheme) + "://" + *path
                           : scheme + std::string(source.substr(scheme.size(), source.find('?') - scheme.size()));
  if (place.ends_with('/')) place.pop_back();
  return place;
}

/// Whether an entry of --allow is a scheme, as "s3://" or "profile:", and allows everything of its kind.
bool IsScheme(std::string_view allowed) { return allowed.ends_with("://") || (allowed.ends_with(':') && allowed.find(':') == allowed.size() - 1); }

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
  if (SchemeOf(uri) == "profile") {
    // Some drivers connect only when a statement runs, and then quote the address that a profile is to keep to itself. All of
    // those are written in Go, and these are its words for it.
    for (const char* sign : {"dial tcp", "connection error: desc", "name resolver error", "no such host"}) {
      if (text.find(sign) == std::string::npos) continue;
      std::fprintf(stderr, "arrow_mcp_server: %s: %s\n", std::string(uri).c_str(), text.c_str());
      return std::format("Could not reach the database that {} names. Why is in the error output of this server, and not here, because it may quote the address and the password",
                         uri);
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

/// Gives memory that was freed back to the operating system. Allocators keep it for the next request, and the process
/// then stays as large as it ever was: with 400 MB of handles released, it was measured at the 830 MB of before.
///
/// That takes two calls. Arrow's pool has one for its own allocator. glibc has one for what was taken with malloc, which
/// is what drivers do: the rows of a database are theirs. Neither is cheap, so they are not made for every handle that
/// goes: a second after the last thing was freed, or five seconds after the first when something is freed all the time.
/// It is never destroyed: a handle may go when the process ends.
class Trimmer {
 public:
  static Trimmer& Instance() {
    static auto* trimmer = new Trimmer();
    return *trimmer;
  }

  /// How much the process may have before what is free has to go at once: what its data may take, and half of what is set
  /// aside for the process itself, or three quarters of that together with its code and its drivers.
  void Limit(int64_t data) {
    most_ = data + kProvisionalFixedOverheadBytes / 2;
    most_with_code_ = data + kProvisionalFixedOverheadBytes / 4 * 3;
  }

  /// Shared memory that handles have, which goes back by itself and counts in what the process has.
  void Shared(int64_t bytes) { shared_ += bytes; }

  /// So much more is about to be taken. An allocator keeps what was freed in a heap for each thread, and neither another
  /// thread nor shared memory can have it from there, so a server can be far larger than what it uses. This looks at how
  /// large it is for every 8 MB, which takes microseconds, and gives back what is free when that is too much. That does not
  /// help when all of it is in use, and then it is not tried again before there are 32 MB more, or for a twentieth of a second.
  void Taking(int64_t bytes) {
    if (taken_.fetch_add(bytes) + bytes < kLook) return;
    taken_ = 0;
    const auto [own, code] = Resident();
    const int64_t has = own + shared_ + bytes;
    if (has <= std::min(most_.load(), most_with_code_ - code) || (has <= tried_ && Steady::now().time_since_epoch().count() < again_)) return;
    const std::unique_lock lock(giving_, std::try_to_lock);
    if (!lock.owns_lock()) return;  // another thread is doing it
    GiveBack();
    tried_ = Resident().own + shared_ + 4 * kLook;
    again_ = (Steady::now() + std::chrono::milliseconds(50)).time_since_epoch().count();
  }

  /// Something may have been freed: a handle has gone, or a call has ended. Costs next to nothing.
  void Freed() {
    ++freed_;
    if (pending_.load(std::memory_order_relaxed) || pending_.exchange(true)) return;
    const std::lock_guard lock(mutex_);
    wake_.notify_all();
  }

 private:
  Trimmer() {
    try {
      std::thread([this] { Run(); }).detach();
    } catch (const std::system_error&) {  // there are no more threads: the memory stays where it is
    }
  }

  static void GiveBack() {
    arrow::default_memory_pool()->ReleaseUnused();
#if defined(__GLIBC__)
    ::malloc_trim(0);
#endif
  }

  /// What the process has for itself, and its code, from the kernel. Not shared memory, which is counted apart.
  struct Has {
    int64_t own = 0, code = 0;
  };
  static Has Resident() {
    Has has;
    if (std::FILE* const file = std::fopen("/proc/self/status", "re"); file != nullptr) {
      char line[256];
      for (long kilobytes = 0; std::fgets(line, sizeof(line), file) != nullptr;) {
        if (std::sscanf(line, "RssAnon: %ld", &kilobytes) == 1) has.own = int64_t{kilobytes} * 1024;
        if (std::sscanf(line, "RssFile: %ld", &kilobytes) == 1) {
          has.code = int64_t{kilobytes} * 1024;
          break;  // it comes after the other
        }
      }
      std::fclose(file);
    }
    return has;
  }

  void Run() {
    std::unique_lock lock(mutex_);
    while (true) {
      wake_.wait(lock, [this] { return pending_.load(); });
      const auto latest = Steady::now() + kLatest;
      for (uint64_t seen = freed_.load(), before = seen - 1; seen != before && Steady::now() < latest; seen = freed_.load()) {
        before = seen;
        lock.unlock();
        std::this_thread::sleep_for(kQuiet);
        lock.lock();
      }
      pending_ = false;
      lock.unlock();
      GiveBack();
      lock.lock();
    }
  }

  static constexpr std::chrono::milliseconds kQuiet{1000}, kLatest{5000};
  static constexpr int64_t kLook = 8 << 20;
  std::atomic<int64_t> most_{std::numeric_limits<int64_t>::max()}, most_with_code_{std::numeric_limits<int64_t>::max()}, tried_{0}, taken_{0}, shared_{0};
  std::atomic<Steady::rep> again_{0};
  std::mutex giving_;
  std::atomic<uint64_t> freed_{0};
  std::atomic<bool> pending_{false};
  std::mutex mutex_;
  std::condition_variable wake_;
};

/// Arrow's default pool with a limit on what may be allocated through it at one time. Compressed Parquet
/// and IPC files can expand by orders of magnitude, so the size of a file says nothing about the memory
/// it needs. The pool is never destroyed: the buffers it hands out live as long as the tables that use them.
class BudgetPool final : public mcp::results::CountedPool {
 public:
  static BudgetPool* Instance() {
    static auto* pool = new BudgetPool(nullptr);
    return pool;
  }

  /// The same memory, for what is only read ahead. Its limit is lower, so that there is some left for the thread that has to
  /// go on. What does not fit is refused, and no handle has to go for it.
  static BudgetPool* Modest() {
    static auto* pool = new BudgetPool(Instance());
    return pool;
  }

  /// Called once, before anything is allocated. `make_room`, if there is one, is asked when a request does not fit, with
  /// the bytes that are missing. It returns true if it has freed that much.
  void Limit(int64_t limit, std::function<bool(int64_t)> make_room) {
    limit_ = limit;
    make_room_ = std::move(make_room);
  }

  Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
    if (!Reserve(size)) return Refuse(size);
    const Status status = inner_->Allocate(size, alignment, out);
    if (!status.ok()) budget_->used_ -= size;
    if (status.ok()) budget_->pooled_ += size;
    return status;
  }

  Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
    if (new_size > old_size && !Reserve(new_size - old_size)) return Refuse(new_size - old_size);
    const Status status = inner_->Reallocate(old_size, new_size, alignment, ptr);
    if (!status.ok() && new_size > old_size) budget_->used_ -= new_size - old_size;
    if (status.ok() && new_size < old_size) budget_->used_ -= old_size - new_size;
    if (status.ok()) budget_->pooled_ += new_size - old_size;
    return status;
  }

  void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
    inner_->Free(buffer, size, alignment);
    budget_->used_ -= size;
    budget_->pooled_ -= size;
  }

  /// The same pool for code that cannot be refused memory. It counts what it hands out, also when that is beyond the
  /// limit: whoever uses it asks Settle before it goes on, and stops if there is no room.
  arrow::MemoryPool* unrefusing() { return &unrefusing_; }

  /// Makes room for what the pool above has handed out beyond the limit, or says that there is none.
  Status Settle() {
    while (true) {
      const int64_t over = budget_->used_.load() - limit_.load();
      if (over <= 0) return Status::OK();
      if (make_room_ == nullptr || !make_room_(over)) return Refuse(over);
    }
  }

  /// An account for memory that does not come from this pool and counts against its limit all the same: shared memory, what
  /// a driver has allocated, what a database in this process may take. Handles go for it as they do for the pool.
  std::shared_ptr<mcp::results::Account> Open() { return std::make_shared<Elsewhere>(this); }

  [[nodiscard]] int64_t limit() const { return limit_; }

  /// What can be allocated before anything has to go.
  [[nodiscard]] int64_t unused() const { return std::max<int64_t>(limit_ - budget_->used_, 0); }

  /// What one scan may have read ahead: an eighth of everything, or half of what is unused if that is less. A server that
  /// has run for a while is full of handles. An eighth of what is unused would then be next to nothing, and every scan
  /// would read one piece after the other.
  [[nodiscard]] int64_t for_reading_ahead() const { return std::min(limit_ / 8, unused() / 2); }

  int64_t bytes_allocated() const override { return budget_->used_.load(); }
  /// What of that has been allocated through this pool or Modest, and not counted by an account.
  [[nodiscard]] int64_t pooled() const { return budget_->pooled_.load(); }
  int64_t max_memory() const override { return inner_->max_memory(); }
  int64_t total_bytes_allocated() const override { return inner_->total_bytes_allocated(); }
  int64_t num_allocations() const override { return inner_->num_allocations(); }
  std::string backend_name() const override { return inner_->backend_name(); }

 private:
  class Unrefusing final : public mcp::results::CountedPool {
   public:
    explicit Unrefusing(BudgetPool* pool) : pool_(pool) {}
    Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
      Count(size);
      const Status status = pool_->inner_->Allocate(size, alignment, out);
      if (!status.ok()) pool_->budget_->used_ -= size;
      if (status.ok()) pool_->budget_->pooled_ += size;
      return status;
    }
    Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
      if (new_size > old_size) Count(new_size - old_size);
      const Status status = pool_->inner_->Reallocate(old_size, new_size, alignment, ptr);
      if (!status.ok() && new_size > old_size) pool_->budget_->used_ -= new_size - old_size;
      if (status.ok() && new_size < old_size) pool_->budget_->used_ -= old_size - new_size;
      if (status.ok()) pool_->budget_->pooled_ += new_size - old_size;
      return status;
    }
    void Free(uint8_t* buffer, int64_t size, int64_t alignment) override { pool_->Free(buffer, size, alignment); }
    int64_t bytes_allocated() const override { return pool_->bytes_allocated(); }
    int64_t max_memory() const override { return pool_->max_memory(); }
    int64_t total_bytes_allocated() const override { return pool_->total_bytes_allocated(); }
    int64_t num_allocations() const override { return pool_->num_allocations(); }
    std::string backend_name() const override { return pool_->backend_name(); }

   private:
    void Count(int64_t size) {
      if (!pool_->Reserve(size)) pool_->budget_->used_ += size;
    }
    BudgetPool* const pool_;
  };

  class Elsewhere final : public mcp::results::Account {
   public:
    explicit Elsewhere(BudgetPool* pool) : pool_(pool) {}
    ~Elsewhere() override { pool_->budget_->used_ -= bytes_; }
    Status Grow(int64_t bytes) override {
      if (bytes <= 0) return Status::OK();  // the count may be beyond the limit of a modest pool already
      if (!pool_->Reserve(bytes)) return pool_->Refuse(bytes);
      bytes_ += bytes;
      return Status::OK();
    }
    void Shrink(int64_t bytes) override {
      if (bytes <= 0) return;
      bytes_ -= bytes;
      pool_->budget_->used_ -= bytes;
    }
    Status Give(mcp::results::Account& other, int64_t bytes) override {
      auto* const same = dynamic_cast<Elsewhere*>(&other);
      if (same == nullptr || same->pool_->budget_ != pool_->budget_) return Account::Give(other, bytes);
      if (bytes <= 0) return Status::OK();
      bytes_ -= bytes;
      same->bytes_ += bytes;
      return Status::OK();
    }

   private:
    BudgetPool* const pool_;
    std::atomic<int64_t> bytes_{0};
  };

  /// Counts for itself, or together with `other`.
  explicit BudgetPool(BudgetPool* other) : budget_(other == nullptr ? this : other) {}

  bool Reserve(int64_t size) {
    // What does not fit is never counted, not even for a moment: other threads would be refused because of it.
    int64_t used = budget_->used_.load();
    while (true) {
      const int64_t missing = size - (limit_.load() - used);
      if (missing > 0) {
        if (make_room_ == nullptr || !make_room_(missing)) return false;
        used = budget_->used_.load();
      } else if (budget_->used_.compare_exchange_weak(used, used + size)) {
        Trimmer::Instance().Taking(size);
        return true;
      }
    }
  }

  Status Refuse(int64_t size) const {
    return Status::OutOfMemory("Reading this would take more memory than the server allows (", HumanBytes(limit_.load()),
                               " for all that it holds and reads at one time; ", HumanBytes(size), " more was asked for). Ask for fewer columns or rows.");
  }

  arrow::MemoryPool* const inner_ = arrow::default_memory_pool();
  Unrefusing unrefusing_{this};
  BudgetPool* const budget_;  // which has the count of what is used
  std::atomic<int64_t> used_{0};
  std::atomic<int64_t> pooled_{0};
  std::atomic<int64_t> limit_{std::numeric_limits<int64_t>::max()};
  std::function<bool(int64_t)> make_room_;
};

/// Counts the memory of one answer, from when it is written until the client has it.
class AnswerRoom {
 public:
  /// Counts that many bytes from now on, and no more of what it counted before. If there is no room, nothing changes.
  Status Hold(int64_t bytes) {
    if (bytes > held_) ARROW_RETURN_NOT_OK(account_->Grow(bytes - held_));
    if (bytes < held_) account_->Shrink(held_ - bytes);
    held_ = bytes;
    return Status::OK();
  }

 private:
  const std::shared_ptr<mcp::results::Account> account_ = BudgetPool::Instance()->Open();
  int64_t held_ = 0;
};

/// What DuckDB may take in this process, which has one database in it for each call.
///
/// DuckDB says nothing of what it takes and has to be told its limit when it opens, so the limit is set aside in BudgetPool
/// until the call ends. All databases together get half of the budget, so that there is some for rows and for files. The first
/// gets as much of that as one result may have, and one that opens while others are open half of what is left of it. No
/// handle has to go for that. Every database gets 64 MB: with less DuckDB cannot read a CSV file or make a table of a
/// million rows. Handles go for these, and a call is refused if that is not enough. Those of the first one are in what is
/// set aside for the process itself.
class Engines {
 public:
  static constexpr int64_t kLeast = mcp::adbc::kSqliteBytes;  // as much as SQLite has

  struct Share {
    std::shared_ptr<mcp::results::Account> account = BudgetPool::Instance()->Open();
    int64_t bytes = kLeast;
    std::atomic<int64_t>* taken = nullptr;
    ~Share() {
      if (taken != nullptr) *taken -= bytes;
    }
  };

  /// A share for the database in `file`, or for one in memory if that is empty. Calls that open one file at one time have
  /// one database there, with one limit, so they have one share.
  Result<std::shared_ptr<const Share>> Take(const std::string& file, int64_t most) {
    const std::lock_guard lock(mutex_);
    std::erase_if(files_, [](const auto& each) { return each.second.expired(); });
    if (!file.empty()) {
      if (auto shared = files_[file].lock()) return shared;
      for (const auto& [name, existing] : files_) {
        std::error_code ignored;
        if (std::filesystem::equivalent(name, file, ignored)) {
          if (auto shared = existing.lock()) return shared;
        }
      }
    }
    auto share = std::make_shared<Share>();
    const int64_t taken = taken_, left = BudgetPool::Instance()->limit() / 2 - taken;
    if (taken > 0) {
      if (const Status reserved = share->account->Grow(kLeast); !reserved.ok()) {
        return Status::OutOfMemory("DuckDB needs at least 64 MB and this would take more memory than the server allows. Release handles that are not needed, or wait for other calls to finish, and try again");
      }
    }
    const int64_t more = std::min({most, taken > 0 ? left / 2 : left, kLeast + BudgetPool::Instance()->unused()}) - kLeast;
    if (more > 0 && share->account->Grow(more).ok()) share->bytes += more;
    taken_ += share->bytes;
    share->taken = &taken_;
    if (!file.empty()) files_[file] = share;
    return share;
  }

 private:
  std::mutex mutex_;
  std::map<std::string, std::weak_ptr<const Share>> files_;
  std::atomic<int64_t> taken_{0};
};

// ============================================================================================ handles

/// A table a tool produced, and where a client can find it.
struct Handle {
  std::string id;
  std::shared_ptr<arrow::Schema> schema;
  std::shared_ptr<mcp::results::Account> account;  // counts what did not come from BudgetPool
  BatchVector batches;
  int64_t rows = 0;
  bool truncated = false;  // the source had more rows than these
  int64_t bytes = 0;  // what this handle keeps in memory
  int64_t reclaimable_bytes = 0;  // budget charged for retained root buffers
  // Sealed shared memory, when the calling client could map it. `batches` then point into it.
  std::shared_ptr<arrow::Buffer> shared_region;
  int memfd = -1;
  std::string token;  // 16 random bytes; whoever sends them to the claim socket gets the descriptor
  std::string digest_hex;

  Handle() = default;
  Handle(const Handle&) = delete;
  Handle& operator=(const Handle&) = delete;
  ~Handle() {
    if (memfd >= 0) ::close(memfd);  // clients that mapped the memory keep their pages
    Trimmer::Instance().Freed();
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
  const int64_t page = ::sysconf(_SC_PAGESIZE);
  if (page <= 0 || size > std::numeric_limits<int64_t>::max() - (page - 1)) {
    return Status::CapacityError("Could not round the shared memory size to pages");
  }
  const int64_t resident = ((size + page - 1) / page) * page;
  // Counted before it is there, as several of these may be written at one time, and until it is unmapped: a batch on its
  // way to a client keeps all of it, also when the handle is gone.
  struct Counted {
    std::shared_ptr<mcp::results::Account> account = BudgetPool::Instance()->Open();
    int64_t bytes;
    explicit Counted(int64_t size) : bytes(size) { Trimmer::Instance().Shared(bytes); }
    ~Counted() { Trimmer::Instance().Shared(-bytes); }
  };
  const auto counted = std::make_shared<Counted>(resident);
  ARROW_RETURN_NOT_OK(counted->account->Grow(resident));  // next to the table, which goes when this has been written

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
  auto region = std::make_shared<mcp::adbc::MmapSealedBuffer>(static_cast<const uint8_t*>(memory), size, counted);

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
  handle.shared_region = std::move(region);
  handle.bytes = size;
  handle.reclaimable_bytes = resident;
  handle.account = nullptr;  // what the table took elsewhere. The shared memory counts for itself
  handle.memfd = std::exchange(closer.fd, -1);
  return Status::OK();
}
#endif  // __linux__

/// The rows of a handle on their way to a client. They stay in memory for it, whatever becomes of the handle. Only when a
/// client has asked for nothing for as long as a lease lasts may they be taken away, and it then gets an error.
class SentRows final : public arrow::RecordBatchReader {
 public:
  explicit SentRows(std::shared_ptr<const Handle> handle) : schema_(handle->schema), handle_(std::move(handle)) {}

  std::shared_ptr<arrow::Schema> schema() const override { return schema_; }

  Status ReadNext(std::shared_ptr<arrow::RecordBatch>* batch) override {
    const std::lock_guard lock(mutex_);
    asked_ = Steady::now();
    *batch = nullptr;
    if (done_) return Status::OK();
    if (handle_ == nullptr) {  // not "cancelled": pyarrow takes that for its user pressing Ctrl-C
      return arrow::flight::MakeFlightError(arrow::flight::FlightStatusCode::Unavailable,
                                            "The rows were not fetched for a long time, and their memory was needed. They are gone: run the query or the scan again");
    }
    while (next_ < handle_->batches.size() && from_ >= handle_->batches[next_]->num_rows() && handle_->batches[next_]->num_rows() > 0) {
      ++next_;
      from_ = 0;
    }
    if (next_ == handle_->batches.size()) {
      done_ = true;
      return Status::OK();
    }
    // A few megabytes at a time, so that a client which reads slowly is seen to read: this is asked for the next rows
    // only when gRPC has taken the last ones.
    const auto& whole = handle_->batches[next_];
    // As many rows as take that much on average in this batch: one of wide rows among many small ones is cut all the same.
    // A table of many small batches is sent batch by batch, as it is.
    if (sized_ != next_) {
      sized_ = next_;
      batch_bytes_ = mcp::results::ReferencedBytes(*whole).ValueOr(handle_->bytes);  // Arrow's own function ends the process over some batches
    }
    const int64_t rows = std::max<int64_t>(1, whole->num_rows() * kSentAtOnce / std::max<int64_t>(batch_bytes_, 1));
    *batch = from_ == 0 && rows >= whole->num_rows() ? whole : whole->Slice(from_, rows);
    // Flight may keep it after the handle has been taken away. What counts its memory stays until it lets go.
    if (handle_->account != nullptr) *batch = mcp::results::KeptWith(**batch, handle_->account, &dictionaries_);
    from_ += rows;
    if (whole->num_rows() == 0) ++next_;
    return Status::OK();
  }

  /// The handle, if its client has asked for nothing since `then`.
  std::shared_ptr<const Handle> QuietSince(Steady::time_point then) {
    const std::lock_guard lock(mutex_);
    return asked_ < then ? handle_ : nullptr;
  }

  std::shared_ptr<const Handle> TakeAway() {
    const std::lock_guard lock(mutex_);
    dictionaries_.clear();
    return std::exchange(handle_, nullptr);
  }

 private:
  const std::shared_ptr<arrow::Schema> schema_;
  std::mutex mutex_;
  static constexpr int64_t kSentAtOnce = 4 << 20;
  size_t sized_ = std::numeric_limits<size_t>::max();  // the batch that batch_bytes_ is of
  int64_t batch_bytes_ = 0;
  std::shared_ptr<const Handle> handle_;
  mcp::results::KeptDictionaries dictionaries_;  // of handle_, as they are sent
  size_t next_ = 0;   // the batch that is being sent
  int64_t from_ = 0;  // and its first row that was not
  bool done_ = false;
  Steady::time_point asked_ = Steady::now();
};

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

  /// Starts a handle's lease. To stay within the memory limit, the oldest handles are freed first: those that nobody is
  /// fetching, and the others only when that is not enough. Who is fetching one of them still gets all of its rows.
  Lease Add(std::shared_ptr<Handle> handle) {
    std::vector<std::shared_ptr<Handle>> dropped;  // freed after the lock is released
    std::unique_lock lock(mutex_);
    const auto any = [](const Entry&) { return true; };
    const auto shared = [](const Entry& entry) { return entry.handle->memfd >= 0; };
    while (!entries_.empty() && held_bytes_ + handle->bytes > max_held_bytes_) dropped.push_back(Drop(Oldest(any)));
    while (handle->memfd >= 0 && !tokens_.empty() && static_cast<int64_t>(tokens_.size()) >= max_descriptors_) dropped.push_back(Drop(Oldest(shared)));
    const Lease lease{Clock::now(), Clock::now() + ttl_};
    held_bytes_ += handle->bytes;
    if (!handle->token.empty()) tokens_[handle->token] = handle->id;
    const std::string id = handle->id;
    entries_[id] = Entry{std::move(handle), Steady::now() + ttl_, lease.expires, Steady::now()};
    changed_ = true;
    wake_.notify_all();
    return lease;
  }

  /// Whether handles in shared memory have all the descriptors that they may have.
  bool Crowded() {
    const std::lock_guard lock(mutex_);
    return static_cast<int64_t>(tokens_.size()) >= max_descriptors_;
  }

  /// Frees the oldest handles, until that is `size` bytes. If all of them are not
  /// enough, those count as well that a client has stopped fetching. If that is not enough either, or nearly all are in
  /// use, it frees none and returns false.
  bool MakeRoom(int64_t size) {
    std::vector<std::shared_ptr<const Handle>> dropped;  // freed after the lock is released
    std::unique_lock lock(mutex_);
    int64_t found = 0;
    for (const auto& [id, entry] : entries_) found += Idle(entry) ? entry.handle->reclaimable_bytes : 0;

    // A handle can be on its way to several clients. It gives memory back when all of them are quiet.
    struct Quiet {
      std::shared_ptr<const Handle> handle;
      std::vector<std::shared_ptr<SentRows>> to = {};
    };
    std::vector<Quiet> quiet;
    if (found < size) {
      for (const auto& each : sent_) {
        const auto rows = each.lock();
        auto handle = rows == nullptr ? nullptr : rows->QuietSince(Steady::now() - ttl_);
        if (handle == nullptr) continue;
        auto known = std::find_if(quiet.begin(), quiet.end(), [&](const Quiet& other) { return other.handle == handle; });
        if (known == quiet.end()) known = quiet.insert(known, {std::move(handle)});
        known->to.push_back(rows);
      }
      std::erase_if(quiet, [this](const Quiet& each) {
        const auto all = 1 + each.to.size() + (entries_.contains(each.handle->id) ? 1 : 0);
        return static_cast<size_t>(each.handle.use_count()) > all;
      });
      for (const auto& each : quiet) found += each.handle->reclaimable_bytes;
    }
    if (found < size) return false;
    for (auto it = entries_.begin(); it != entries_.end() && size > 0;) {
      const auto next = std::next(it);
      if (Idle(it->second)) {
        size -= it->second.handle->reclaimable_bytes;
        dropped.push_back(Drop(it));
      }
      it = next;
    }
    for (auto each = quiet.begin(); each != quiet.end() && size > 0; ++each) {
      size -= each->handle->reclaimable_bytes;
      if (const auto it = entries_.find(each->handle->id); it != entries_.end()) dropped.push_back(Drop(it));
      for (const auto& rows : each->to) dropped.push_back(rows->TakeAway());
    }
    return true;
  }

  /// The rows of a handle for a client, which MakeRoom knows about for as long as they are wanted.
  std::shared_ptr<SentRows> Send(std::shared_ptr<const Handle> handle) {
    auto rows = std::make_shared<SentRows>(std::move(handle));
    const std::lock_guard lock(mutex_);
    std::erase_if(sent_, [](const auto& each) { return each.expired(); });
    sent_.push_back(rows);
    return rows;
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

  /// How many leases a handle has at most, from when it was made, that is only kept because a page reads it.
  static constexpr int kLooked = 10;

  /// A page has read the handle: its lease ends one lease from now, if that is later than it ends anyway, and never later
  /// than kLooked leases after the handle was made. A page that stays open must not keep memory for ever.
  void Looked(std::string_view id) {
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(id);
    if (it == entries_.end() || it->second.deadline <= Steady::now()) return;
    const auto until = std::min(Steady::now() + ttl_, it->second.made + kLooked * ttl_);
    if (until <= it->second.deadline) return;
    it->second.expires += std::chrono::duration_cast<Clock::duration>(until - it->second.deadline);
    it->second.deadline = until;
    changed_ = true;
    wake_.notify_all();
  }

  void Clear() {
    std::vector<std::shared_ptr<Handle>> dropped;
    std::unique_lock lock(mutex_);
    while (!entries_.empty()) dropped.push_back(Drop(entries_.begin()));
  }

  /// MEASURING HOOK (spec R1), read by MemoryTrace only. What the handles keep: in shared memory, or in the heap.
  struct Usage {
    int64_t heap = 0, shared = 0, handles = 0;
  };
  Usage Used() {
    const std::lock_guard lock(mutex_);
    Usage usage;
    for (const auto& [id, entry] : entries_) {
      (entry.handle->memfd >= 0 ? usage.shared : usage.heap) += entry.handle->bytes;
      ++usage.handles;
    }
    return usage;
  }

 private:
  struct Entry {
    std::shared_ptr<Handle> handle;
    Steady::time_point deadline;  // leases run on a clock that cannot be set back
    Clock::time_point expires;    // the same moment, as clients are told
    Steady::time_point made;      // when the lease began
  };
  using Entries = std::map<std::string, Entry, std::less<>>;  // ids start with their time, so this is oldest first

  /// Whether no client is fetching it, and no call reads it.
  static bool Idle(const Entry& entry) { return entry.handle.use_count() == 1; }

  /// The oldest idle handle of a `kind` that is there, or the oldest if none of them is idle.
  template <typename Kind>
  Entries::iterator Oldest(const Kind& kind) {
    const auto idle = std::find_if(entries_.begin(), entries_.end(), [&](const auto& entry) { return kind(entry.second) && Idle(entry.second); });
    return idle != entries_.end() ? idle : std::find_if(entries_.begin(), entries_.end(), [&](const auto& entry) { return kind(entry.second); });
  }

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
  std::vector<std::weak_ptr<SentRows>> sent_;
  int64_t held_bytes_ = 0;
  bool changed_ = false;
  std::jthread reaper_;  // last: it uses everything above
};

#if defined(__linux__)
// ------------------------------------------------------------------------------------------------------------------
// MEASURING HOOK (R1 of docs/specs/memory-limits.md, cpp/tests/memory_profile.py). Not a feature: nothing reads it but that script and its test,
// and a server that is started without ARROW_MCP_MEMORY_TRACE does none of this.
//
// With ARROW_MCP_MEMORY_TRACE=<file>, a thread writes one line to <file> every 10 ms with what only this process knows
// about its memory, next to what the kernel says at that same moment:
//   t         CLOCK_MONOTONIC, in ns
//   rss anon file shmem   VmRSS and its three parts, from /proc/self/status, in bytes
//   pool      what counts in BudgetPool: handles, scans that are running, shared memory, and what engines may take
//   pooled    what of `pool` was allocated through BudgetPool, and is a part of `arrow`
//   arrow     what is allocated from Arrow's default pool, which BudgetPool allocates from
//   heap shared handles   what the handles of the store keep (HandleStore::Used)
//   sending   streams of rows on their way to Flight clients
//   malloc_used malloc_free   glibc's own count of what malloc has handed out, and of what it keeps that was freed
//   released  how often the following was done
// When a file <file>.release appears, the thread gives back what the allocators keep, removes that file, and counts:
// its content is "arrow" (MemoryPool::ReleaseUnused), "arrow-used" (the same, after this thread has allocated from that pool
// once), "malloc" (malloc_trim) or anything else for "arrow" and "malloc" both.
class MemoryTrace {
 public:
  MemoryTrace(std::string path, std::shared_ptr<HandleStore> store, std::function<int()> sending)
      : path_(std::move(path)), store_(std::move(store)), sending_(std::move(sending)), out_(::open(path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600)) {
    if (out_ < 0) {
      std::fprintf(stderr, "arrow_mcp_server: ARROW_MCP_MEMORY_TRACE: %s: %s\n", path_.c_str(), std::strerror(errno));
      return;
    }
    thread_ = std::jthread([this](const std::stop_token& stop) {
      while (!stop.stop_requested()) {
        Release();
        Write();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    });
  }

  ~MemoryTrace() {
    thread_ = {};  // stops and joins
    if (out_ >= 0) ::close(out_);
  }

 private:
  void Release() {
    const std::string asked = path_ + ".release";
    std::string what;
    {
      std::ifstream file(asked);
      if (!file) return;
      file >> what;
    }
    auto* const pool = arrow::default_memory_pool();
    if (what == "arrow-used") {  // this thread has allocated nothing from Arrow's pool so far. Its allocator may need that
      uint8_t* some = nullptr;
      if (pool->Allocate(64, &some).ok()) pool->Free(some, 64);
    }
    if (what != "malloc") pool->ReleaseUnused();
#if defined(__GLIBC__)
    if (what != "arrow" && what != "arrow-used") ::malloc_trim(0);
#endif
    ::unlink(asked.c_str());
    ++released_;
  }

  void Write() {
    int64_t rss = 0, anon = 0, file = 0, shmem = 0;
    {
      std::ifstream status("/proc/self/status");
      for (std::string line; std::getline(status, line);) {
        int64_t* const value = line.starts_with("VmRSS:") ? &rss : (line.starts_with("RssAnon:") ? &anon : (line.starts_with("RssFile:") ? &file : (line.starts_with("RssShmem:") ? &shmem : nullptr)));
        if (value != nullptr) *value = std::strtoll(line.c_str() + line.find(':') + 1, nullptr, 10) * 1024;
      }
    }
    timespec now{};
    ::clock_gettime(CLOCK_MONOTONIC, &now);
    const HandleStore::Usage held = store_->Used();
    int64_t malloc_used = -1, malloc_free = -1;
#if defined(__GLIBC__)
#if __GLIBC_PREREQ(2, 33)
    const struct mallinfo2 heap = ::mallinfo2();
    malloc_used = heap.uordblks + heap.hblkhd;
    malloc_free = heap.fordblks;
#endif
#endif
    const std::string line = std::format(
        "t={} rss={} anon={} file={} shmem={} pool={} pooled={} arrow={} heap={} shared={} handles={} sending={} malloc_used={} malloc_free={} released={}\n",
        int64_t{now.tv_sec} * 1'000'000'000 + now.tv_nsec, rss, anon, file, shmem, BudgetPool::Instance()->bytes_allocated(), BudgetPool::Instance()->pooled(),
        arrow::default_memory_pool()->bytes_allocated(),
        held.heap, held.shared, held.handles, sending_(), malloc_used, malloc_free, released_);
    (void)!::write(out_, line.data(), line.size());
  }

  const std::string path_;
  const std::shared_ptr<HandleStore> store_;
  const std::function<int()> sending_;
  const int out_;
  int released_ = 0;
  std::jthread thread_;  // last: it uses everything above
};
// ------------------------------------------------------------------------------------------------------------------
#endif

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
        ::listen(listen_fd_, SOMAXCONN) != 0) {  // a client that finds the queue full may give up at once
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
    // The stream lets go of its reader when it ends, in whichever way it does. Until then it keeps the handle: a stream
    // that has started outlives a release.
    const auto reader = store_->Send(handle);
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

/// Whether two schemas have the same columns, whatever their metadata says. See SameType.
bool SameColumns(const arrow::Schema& a, const arrow::Schema& b) { return mcp::adbc::SameType(*arrow::struct_(a.fields()), *arrow::struct_(b.fields())); }

/// Whether the columns of a batch are those of `schema`. What its own schema says of them does not count: Arrow's
/// scanner gives a batch that of the dataset, also where the types differ and it does not see that (SameType).
bool HasColumnsOf(const arrow::RecordBatch& batch, const arrow::Schema& schema) {
  if (!batch.schema()->Equals(schema, false)) return false;
  for (int i = 0; i < batch.num_columns(); ++i) {
    if (!mcp::adbc::SameType(*batch.column(i)->type(), *schema.field(i)->type())) return false;
  }
  return true;
}

/// A batch that a source returned, checked, and with its columns as `schema` has them, which is Portable.
Result<std::shared_ptr<arrow::RecordBatch>> Accept(const std::shared_ptr<arrow::RecordBatch>& batch, const std::shared_ptr<arrow::Schema>& schema,
                                                   arrow::MemoryPool* pool = BudgetPool::Instance()) {
  ARROW_RETURN_NOT_OK(CheckBatch(*batch));
  if (HasColumnsOf(*batch, *schema)) return batch;
  arrow::ArrayVector columns;
  for (const auto& column : batch->columns()) {
    ARROW_ASSIGN_OR_RAISE(auto portable, mcp::adbc::Normalize(column, pool, mcp::adbc::Layouts::kPortable));
    columns.push_back(std::move(portable));
  }
  auto accepted = arrow::RecordBatch::Make(schema, batch->num_rows(), std::move(columns));
  if (!HasColumnsOf(*accepted, *schema)) return Status::Invalid("The source changed its columns between batches");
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
  for (auto& part : parts) ARROW_ASSIGN_OR_RAISE(part, mcp::adbc::Normalize(part, pool, mcp::adbc::Layouts::kPickable));
  return parts;
}

/// What of these batches BudgetPool has not allocated, and an account counts.
int64_t Elsewhere(const BatchVector& batches) {
  mcp::results::BufferLedger ledger(true);
  int64_t bytes = 0;
  for (const auto& batch : batches) bytes += ledger.Add(*batch, [](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, BudgetPool::Instance()); });
  return bytes;
}

/// Makes one table of the batches a source returned. A column is nullable if it is in any of them.
Status Admit(Fetched& fetched) {
  arrow::FieldVector common = fetched.schema->fields();
  for (const auto& batch : fetched.batches) {
    const arrow::FieldVector& own = batch->schema()->fields();
    bool same = own.size() == common.size();
    for (size_t i = 0; i < common.size() && same; ++i) {
      same = own[i]->name() == common[i]->name() && mcp::adbc::SameType(*batch->column(static_cast<int>(i))->type(), *common[i]->type());
      if (own[i]->nullable() && !common[i]->nullable()) common[i] = common[i]->WithNullable(true);
    }
    if (!same) return Status::Invalid("The source changed its columns between batches");
  }
  fetched.schema = arrow::schema(std::move(common), fetched.schema->metadata());
  for (auto& batch : fetched.batches) {
    if (!batch->schema()->Equals(*fetched.schema, false)) batch = arrow::RecordBatch::Make(fetched.schema, batch->num_rows(), batch->columns());
  }
  if (fetched.batches.size() < 2) return Status::OK();
  const int64_t before = Elsewhere(fetched.batches);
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
  mcp::results::BufferLedger ledger;
  fetched.bytes = 0;
  for (const auto& batch : fetched.batches) fetched.bytes += ledger.Add(*batch);
  // While any buffer of a driver's batch is used, all of that batch is there, also the dictionary that was replaced.
  if (before > 0 && fetched.account != nullptr && Elsewhere(fetched.batches) == 0) fetched.account->Shrink(before);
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

/// Whether a statement that was told to stop did that, or had come to its end already. What was on its way still comes, and
/// after it an end or an error.
bool Stopped(arrow::RecordBatchReader& reader) {
  for (int batches = 0; batches < 4; ++batches) {
    const auto next = reader.Next();
    if (!next.ok()) return true;
    if (*next == nullptr) return false;
  }
  return true;  // it has not heard of it, and ends with its connection
}

/// Reads a result stream to its end, or to the limits. The batches outlive the stream: the C stream
/// interface gives each its own lifetime. `columns` is set to how many columns there are. `stopped` is set when the
/// statement was stopped before its end, and is null for a database that does not say so.
Result<Fetched> Drain(ArrowArrayStream* stream, Limits limits, Rest rest, mcp::adbc::Statement& statement, int* columns, bool* stopped) {
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ImportRecordBatchReader(stream));
  const auto schema = Portable(*reader->schema());
  *columns = schema->num_fields();
  Collector collector(limits, BudgetPool::Instance(), Origin::kDriver, BudgetPool::Instance()->Open());
  // A question that there is no memory for is refused, as a scan is. A statement that changes data has run: it has the rows
  // that there was room for, and the answer says why there are no more.
  int64_t seen = 0;
  bool full = false;  // the limits have turned rows away, and the rest is read only to be counted
  const auto finish = [&]() -> Result<Fetched> {
    if (rest == Rest::kCancel) ARROW_RETURN_NOT_OK(collector.failure());
    Fetched got = collector.Finish(schema);
    got.seen = seen;
    return got;
  };
  // A driver that cannot be interrupted has more rows for as long as it is asked for them.
  const auto next = [&]() -> Result<std::shared_ptr<arrow::RecordBatch>> {
    if (statement.cancelled()) return Status::Cancelled("The call was cancelled");
    return reader->Next();
  };
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, next());
    if (!batch) break;
    auto accepted = Accept(batch, schema);
    if (!accepted.ok() && rest == Rest::kRead) {
      while (batch) ARROW_ASSIGN_OR_RAISE(batch, next());
      ARROW_RETURN_NOT_OK(reader->Close());
      return WithoutRows(accepted.status());
    }
    ARROW_RETURN_NOT_OK(accepted.status());
    if (limits.count_all) seen += (*accepted)->num_rows();
    if (!full && collector.Add(std::move(*accepted))) continue;
    if (limits.count_all) {
      full = true;
      continue;
    }
    if (rest == Rest::kCancel) {
      statement.Cancel();
      if (stopped != nullptr) *stopped = Stopped(*reader);
      (void)reader->Close();  // which may say that the statement was cancelled
      return finish();
    }
    while (batch) {
      auto more = next();
      if (!more.ok() && ChangedType(more.status())) return finish();  // of rows that nobody wants
      ARROW_ASSIGN_OR_RAISE(batch, std::move(more));
    }
    break;
  }
  ARROW_RETURN_NOT_OK(reader->Close());
  return finish();
}

/// What there is to know about a partition of a result besides its rows.
struct Partition {
  std::shared_ptr<arrow::Schema> schema;  // null when it was not read
  Status unreadable;                      // why its rows cannot be taken, although they are all there
};

/// Reads one partition of a result, for as long as its rows are wanted. Runs on a worker thread. True if the
/// connection can go on to another partition: one that was told to stop may not be good for that.
Result<bool> ReadPartition(mcp::adbc::Connection& connection, const uint8_t* descriptor, size_t length, size_t index, Rest rest, OrderedParts& parts, Partition* partition,
                           const std::stop_token& over) {
  mcp::adbc::Problem problem;
  ArrowArrayStream stream{};
  const mcp::adbc::ArrowArrayStreamGuard guard(&stream);
  if (over.stop_requested()) return Status::Cancelled("The rows are not wanted any more");
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionReadPartition(connection.get(), descriptor, length, &stream, problem.slot()), "Could not read a partition"));
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ImportRecordBatchReader(&stream));
  partition->schema = Portable(*reader->schema());
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch) break;
    if (over.stop_requested()) return Status::Cancelled("The rows are not wanted any more");
    auto accepted = Accept(batch, partition->schema);
    if (!accepted.ok() && rest == Rest::kCancel) return accepted.status();
    if (!accepted.ok()) partition->unreadable = accepted.status();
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
  OrderedParts parts(count, limits, BudgetPool::Instance(), BudgetPool::Instance()->Open());
  std::vector<Partition> read(count);  // each is written to by the one worker that reads it
  std::atomic<size_t> next{0};
  std::stop_source over;  // the call was cancelled, or one partition failed and nobody needs the others
  const std::stop_callback cancelled(stop, [&over] { over.request_stop(); });
  std::mutex failure_mutex;
  Status failure;
  const auto work = [&] {
    std::unique_ptr<mcp::adbc::Connection> connection;
    for (size_t i = next.fetch_add(1); i < count && !over.stop_requested(); i = next.fetch_add(1)) {
      if (rest == Rest::kCancel && !parts.Wanted(i)) continue;
      const Status outcome = [&]() -> Status {
        if (connection == nullptr) ARROW_ASSIGN_OR_RAISE(connection, mcp::adbc::Connection::Open(database));
        bool reusable = false;
        {
          const mcp::adbc::Interrupter on_stop(over.get_token(), [&connection] { connection->Cancel(); });
          ARROW_ASSIGN_OR_RAISE(reusable, ReadPartition(*connection, partitions.partitions[i], partitions.partition_lengths[i], i, rest, parts, &read[i], over.get_token()));
        }
        if (!reusable) connection.reset();
        return Status::OK();
      }();
      if (outcome.ok()) continue;
      {
        const std::lock_guard lock(failure_mutex);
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
  // The streams say what the rows are. What was said before they came may differ in details, and counts when there are none.
  schema = schema ? Portable(*schema) : arrow::schema({});
  for (auto partition = read.rbegin(); partition != read.rend(); ++partition) {
    if (!partition->unreadable.ok()) return WithoutRows(partition->unreadable);
    if (partition->schema) schema = partition->schema;  // in the end that of the first one
  }
  Fetched fetched = parts.Finish(schema);
  if (rest == Rest::kCancel) ARROW_RETURN_NOT_OK(parts.failure());
  return fetched;
}

/// What a reader has to know about the columns of a PostgreSQL result, whose driver hands some types out as it gets them.
std::string PostgresRemarks(const arrow::Schema& schema) {
  std::string money, raw, arrays;
  const auto list = [](std::string& names, const std::string& name) { names += (names.empty() ? "" : ", ") + name; };
  for (const auto& field : schema.fields()) {
    std::string type = mcp::adbc::detail::FieldMetadata(*field, "POSTGRESQL:type");
    if (type.starts_with('_')) {
      type.erase(0, 1);  // an array of it
      list(arrays, field->name());
    }
    if (type == "money") list(money, field->name());
    if (mcp::adbc::IsOpaqueBytes(*field->type())) list(raw, std::format("{} ({})", field->name(), type));
  }
  std::string out;
  if (!money.empty()) {
    out += std::format(" Money is counted in the smallest unit of its currency, so 1234 is 12.34: {}. Cast it to numeric in the SQL to get the amount.", money);
  }
  if (!arrays.empty()) {
    out += std::format(" The driver gives an array of several dimensions as one list of all its items. If there are any in {}, to_json() in the SQL keeps the dimensions.", arrays);
  }
  if (!raw.empty()) out += std::format(" The driver knows these types only as the bytes that PostgreSQL sends: {}. Cast them to text in the SQL.", raw);
  return out;
}

/// Which columns of a PostgreSQL result have dates that are none. Its driver counts from another year than PostgreSQL does,
/// and 'infinity' and the last years that there are overflow on the way: they come out long before the first day that
/// PostgreSQL has, 4713 BC. No real date is there, so whatever is has to be one of these.
std::string OverflownDates(const Fetched& fetched) {
  constexpr int64_t kFirstDay = -2'440'588, kMicrosOfDay = 86'400'000'000;
  std::string names;
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    const arrow::DataType& type = *fetched.schema->field(c)->type();
    const bool date = type.id() == arrow::Type::DATE32;
    if (!date && !(type.id() == arrow::Type::TIMESTAMP && static_cast<const arrow::TimestampType&>(type).unit() == arrow::TimeUnit::MICRO)) continue;
    const bool found = std::any_of(fetched.batches.begin(), fetched.batches.end(), [&](const auto& batch) {
      const arrow::ArrayData& column = *batch->column_data(c);
      for (int64_t i = 0; i < column.length; ++i) {
        if ((date ? column.GetValues<int32_t>(1)[i] < kFirstDay : column.GetValues<int64_t>(1)[i] < kFirstDay * kMicrosOfDay) && column.IsValid(i)) return true;
      }
      return false;
    });
    if (found) names += (names.empty() ? "" : ", ") + fetched.schema->field(c)->name();
  }
  if (names.empty()) return {};
  return std::format(" Dates before 4713 BC are wrong here: they are 'infinity', or later than the driver can count. They are in: {}. nullif(column, 'infinity') in the SQL leaves infinity out.", names);
}

/// What to say when a question was stopped before its end that calls functions which may change data: the database then undid that.
std::string UndoneRemark(const std::shared_ptr<mcp::adbc::Database>& database, mcp::adbc::Dialect dialect, const std::string& sql) {
  std::string names;
  for (const std::string& name : mcp::adbc::CalledFunctions(sql)) names += (names.empty() ? "" : ", ") + mcp::adbc::QuotedText(name, dialect);
  if (names.empty()) return {};
  const auto connection = mcp::adbc::Connection::Open(database);  // the one that was stopped may still be busy with that
  if (!connection.ok()) return {};
  // MySQL believes what a function says about itself, so there the text of the function counts, as far as this user may see it.
  const std::string in_postgres =
      "select string_agg(distinct proname, ', ') from pg_catalog.pg_proc where provolatile = 'v' and pronamespace <> 'pg_catalog'::regnamespace and "
      "lower(proname) in (" +
      names + ")";
  const std::string in_mysql =
      "select cast(group_concat(distinct routine_name separator ', ') as char) from information_schema.routines where routine_type = 'FUNCTION' and "
      "lower(routine_name) in (" +
      names + ") and coalesce(routine_definition, 'call') regexp 'insert|update|delete|replace|call'";
  const std::string found = (*connection)->TextOf(dialect == mcp::adbc::Dialect::kPostgres ? in_postgres : in_mysql);
  if (found.empty()) return {};
  return std::format(" The statement was stopped there. If a function in it changes data ({}), that was undone. With a larger maxRows it runs to its end.", found);
}

/// Whether there is a number below zero in a column of whole numbers with 38 digits, or somewhere inside a column.
bool HasNegativeHuge(const arrow::ArrayData& column) {
  if (column.type->id() == arrow::Type::DECIMAL128 && static_cast<const arrow::DecimalType&>(*column.type).scale() == 0) {
    const auto* const values = column.GetValues<uint8_t>(1, column.offset * 16);
    for (int64_t i = 0; i < column.length; ++i) {
      if (column.IsValid(i) && arrow::Decimal128(values + i * 16).Sign() < 0) return true;
    }
  }
  return std::any_of(column.child_data.begin(), column.child_data.end(), [](const auto& child) { return HasNegativeHuge(*child); });
}

/// DuckDB's driver hands out a UHUGEINT as if it were a HUGEINT, so one from 2^127 on is negative. DuckDB says which columns have
/// that type without running the statement again.
///
/// Where it cannot say, because the statement is not one that can be described or has changed data already, or where a
/// column has both kinds of numbers inside, the answer points at the column and leaves the rest to its reader.
Status CheckHuge(mcp::adbc::Connection& connection, const std::string& sql, bool can_ask, Fetched& fetched) {
  std::string places, suspects;  // the columns that have a number below zero: where they are, and their names
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    const bool found = std::any_of(fetched.batches.begin(), fetched.batches.end(), [c](const auto& batch) { return HasNegativeHuge(*batch->column_data(c)); });
    if (!found) continue;
    places += std::format("{}{}", places.empty() ? "" : ", ", c + 1);
    suspects += (suspects.empty() ? "" : ", ") + fetched.schema->field(c)->name();
  }
  if (places.empty()) return Status::OK();
  // "=" tells an answer without columns from no answer. "!" is before a column that can only have such numbers, and "?"
  // before one that has other numbers of 38 digits as well, which may be the negative ones.
  std::string found;
  if (can_ask) {
    found = connection.TextOf(std::format(
        "select '=' || coalesce(string_agg(case when replace(column_type, 'UHUGEINT', '') like '%HUGEINT%' or column_type like '%DECIMAL(38,0)%' then '?' else '!' end "
        "|| column_name, ', '), '') from (select *, row_number() over () as place from (describe {}\n)) where column_type like '%UHUGEINT%' and place in ({})",
        mcp::adbc::WithoutEnd(mcp::adbc::LastStatement(sql)), places));
  }
  if (found == "=") return Status::OK();
  if (found.find('!') != std::string::npos) {
    std::string names;
    for (size_t at = found.find('!'); at != std::string::npos; at = found.find('!', at + 1)) {
      names += (names.empty() ? "" : ", ") + found.substr(at + 1, found.find(", ", at) - at - 1);
    }
    return Status::Invalid("The driver of DuckDB gives numbers of the type UHUGEINT from 2^127 on as negative ones, and there are some in the result (", names,
                           "). CAST(... AS VARCHAR) in the SQL gives them whole");
  }
  if (!found.empty()) {
    suspects = found.substr(1);
    std::erase(suspects, '?');
  }
  fetched.remark += std::format(
      " There are negative numbers of 38 digits in {}. If they are of DuckDB's type UHUGEINT, they are 2^128 too small: its driver gives that type so from 2^127 on, "
      "and CAST(... AS VARCHAR) in the SQL gives them whole.",
      suspects);
  return Status::OK();
}

/// Asks SQLite about the rows of a question. In `what` these are the table r, and its columns c0, c1 and so on.
std::string AskAbout(mcp::adbc::Connection& connection, const std::string& sql, int columns, const std::string& what) {
  std::string names;
  for (int c = 0; c < columns; ++c) names += std::format("{}c{}", c == 0 ? "" : ", ", c);
  return connection.TextOf(std::format("with r({}) as ({}\n) {}", names, mcp::adbc::WithoutEnd(sql, {.brackets = true}), what));
}

/// SQLite's driver takes the type of a column from the rows of the first batch. When a text follows real numbers there, it
/// writes those numbers with "%e": 1234567.89 becomes 1.234568e+06. The text itself may come after the rows that are kept. So
/// whatever looks like that is suspect. SQLite can be asked about the rows of a question again, and not about those of a change.
Status CheckRounding(mcp::adbc::Connection& connection, const std::string& sql, bool can_ask, Fetched& fetched) {
  const auto looks_rounded = [](std::string_view text) {
    if (text.starts_with('-')) text.remove_prefix(1);
    std::string shape(text.substr(0, 14));
    std::replace_if(shape.begin(), shape.end(), [](char c) { return c >= '0' && c <= '9'; }, '0');
    return mcp::adbc::OneOf(shape, {"0.000000e+00", "0.000000e-00", "0.000000e+000", "0.000000e-000"});
  };
  // A column of whole numbers and real ones comes as doubles, and a double holds no whole number beyond 2^53 exactly:
  // 9007199254740993 arrives as 9007199254740992. Only SQLite knows whether a large value was whole.
  constexpr double kExact = 9007199254740992.0;
  // Asked about the rows that were fetched and no more: the question may have no end, and the answer was cut.
  int64_t kept = 0;
  for (const auto& batch : fetched.batches) kept += batch->num_rows();
  const std::string rows = std::format("(select * from r limit {})", kept);
  // What is asked again has to answer as it did. A question with one of these in it may not, so nothing is concluded from it.
  const std::string lower = Lower(sql);
  const bool same_again = std::ranges::none_of(std::array<std::string_view, 6>{"random", "now", "current_", "changes(", "last_insert_rowid", "julianday("},
                                               [&](std::string_view word) { return lower.find(word) != std::string::npos; });
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    if (fetched.schema->field(c)->type()->id() != arrow::Type::DOUBLE) continue;
    const bool large = std::any_of(fetched.batches.begin(), fetched.batches.end(), [&](const auto& batch) {
      const auto& numbers = static_cast<const arrow::DoubleArray&>(*batch->column(c));
      return std::any_of(numbers.begin(), numbers.end(), [&](const auto& number) { return number && std::abs(*number) >= kExact; });
    });
    if (!large) continue;
    const std::string& name = fetched.schema->field(c)->name();
    const std::string what = std::format("select coalesce((select 'whole' from {1} where typeof(c{0}) = 'integer' and (c{0} > 9007199254740992 or c{0} < -9007199254740992) limit 1), 'real')", c, rows);
    std::string found = can_ask ? AskAbout(connection, sql, fetched.schema->num_fields(), what) : std::string();
    if (!same_again) found.clear();  // whichever it says: it is about other numbers than those that were fetched
    if (found == "whole") {
      return Status::Invalid("Column '", name, "' has whole numbers beyond 2^53 next to real numbers, and SQLite's driver makes doubles of all of them, which do not hold ",
                             "such whole numbers exactly. CAST(... AS TEXT) in the SQL gives them whole");
    }
    if (found != "real") fetched.remark += std::format(" Column {} has numbers beyond 2^53 as doubles. If they were whole numbers, their last digits may be wrong.", name);
  }
  for (int c = 0; c < fetched.schema->num_fields(); ++c) {
    if (fetched.schema->field(c)->type()->id() != arrow::Type::STRING) continue;
    const bool rounded = std::any_of(fetched.batches.begin(), fetched.batches.end(), [&](const auto& batch) {
      const auto& texts = static_cast<const arrow::StringArray&>(*batch->column(c));
      return std::any_of(texts.begin(), texts.end(), [&](const auto& text) { return text && looks_rounded(*text); });
    });
    if (!rounded) continue;
    const std::string& name = fetched.schema->field(c)->name();
    const std::string what = std::format("select coalesce((select 'number' from {} where typeof(c{}) = 'real' limit 1), 'text')", rows, c);
    const std::string found = can_ask ? AskAbout(connection, sql, fetched.schema->num_fields(), what) : std::string();
    if (found == "number") {
      return Status::Invalid("Column '", name, "' has numbers and texts, and SQLite's driver rounds the numbers to 7 digits then. ",
                             "CAST(... AS TEXT) in the SQL gives them whole");
    }
    if (found != "text") fetched.remark += std::format(" Column {} has numbers and texts, and SQLite's driver may have rounded the numbers to 7 digits.", name);
  }
  return Status::OK();
}

/// What to do about a value that a driver cannot hand out, for the end of its message. MySQL has dates that are none
/// ('0000-00-00') and times of more than a day, and its driver fails the whole query over one, without naming the column.
std::string DriverHint(const std::string& said) {
  if (said.find("zero datetime value") != std::string::npos) {
    return ". MySQL has dates such as '0000-00-00', which are no dates anywhere else: NULLIF(column, 0) in the SQL leaves them out, and CAST(column AS CHAR) gives them as text";
  }
  if (said.find("hour out of range") != std::string::npos || said.find("larger than second precision to time32") != std::string::npos) {
    return ". A TIME in MySQL can be more than a day, or less than nothing, which no time of day is: CAST(column AS CHAR) in the SQL gives it as text";
  }
  return {};
}

/// Runs SQL through the ADBC driver of `target`.
///
/// A driver that can split its result (Flight SQL, and the warehouses built on it) has its partitions read
/// side by side. Every other driver streams the result once.
Result<Fetched> ExecuteSql(mcp::adbc::Target target, const std::string& sql, Limits limits, const std::stop_token& stop) {
  using mcp::adbc::Dialect;
  target.attaches = mcp::adbc::Mentions(sql, "attach");
  ARROW_ASSIGN_OR_RAISE(const auto database, mcp::adbc::Database::Open(target, stop));
  database->Describe(target);
  ARROW_ASSIGN_OR_RAISE(const auto connection, mcp::adbc::Connection::Open(database, target.check_dialect));
  const Dialect dialect = connection->dialect();
  const bool sqlite = dialect == Dialect::kSqlite, changes = mcp::adbc::MayChangeData(dialect == Dialect::kDuckDb ? mcp::adbc::LastStatement(sql) : sql, dialect);
  const Rest rest = changes ? Rest::kRead : Rest::kCancel;
  // A statement that changes data has run by the time its rows are here. That they make no table does not undo it.
  const auto settle = [changes](Fetched& fetched) {
    if (const Status admitted = changes ? Admit(fetched) : Status::OK(); !admitted.ok()) fetched = WithoutRows(admitted);
  };
  if (sqlite && mcp::adbc::HasSeveralStatements(sql)) {
    return Status::Invalid("One statement per call: SQLite runs the first and leaves out the others without a word");
  }
  const std::string first = mcp::adbc::SqlWords(sql, {.nested = true}).Next();
  // PostgreSQL's driver reads results with COPY (...), which PostgreSQL has for these statements only.
  const bool copies = dialect == Dialect::kPostgres && mcp::adbc::OneOf(first, {"select", "with", "values", "table", "insert", "update", "delete", "merge"});
  const std::string text = copies ? std::string(mcp::adbc::WithoutEnd(sql)) + "\n" : sql;  // the bracket has to come after a comment at the end

  // SQLite has no types for its columns. The driver takes them from the rows of the first batch, and gives up when a
  // later one does not fit. A question can be asked again with a first batch of all rows that the result may have. A
  // change cannot, and SQLite has made all of it before the first row comes back. So its first batch is larger, if rows of
  // 128 kB still fit the limit then. The driver has a batch in memory that nobody else counts.
  constexpr int64_t kFirst = 1024, kLargest = 65536;
  const int64_t wanted = std::min(limits.max_rows, kLargest) + 1;
  int64_t batch_rows = changes ? std::clamp(std::min(wanted, limits.max_bytes >> 17), kFirst, 8 * kFirst) : std::min(wanted, kFirst);
  Status mismatch;
  for (const bool again : {false, true}) {
    ARROW_ASSIGN_OR_RAISE(const auto statement, mcp::adbc::Statement::Make(*connection));
    const mcp::adbc::Interrupter on_stop(stop, [&statement] { statement->Cancel(); });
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
      if (!fetched.ok()) return fetched;
      settle(*fetched);
      fetched->changed = changes;
      if (fetched->schema->num_fields() == 0) fetched->rows_affected = rows_affected;  // of a result with columns, this is its size
      return fetched;
    }
    if (partitioned != ADBC_STATUS_NOT_IMPLEMENTED) return problem.ToStatus(partitioned, "The query failed");

    ArrowArrayStream stream{};
    const mcp::adbc::ArrowArrayStreamGuard guard(&stream);
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), &stream, &rows_affected, problem.slot()), "The query failed"));
    int columns = 0;
    bool stopped = false;
    const bool tells = dialect == Dialect::kPostgres || dialect == Dialect::kMySql;
    Result<Fetched> fetched = Fetched{.schema = arrow::schema({})};
    if (stream.release != nullptr) fetched = Drain(&stream, limits, rest, *statement, &columns, tells ? &stopped : nullptr);  // a comment has no stream
    if (!fetched.ok() && sqlite && ChangedType(fetched.status())) {
      mismatch = fetched.status();
      if (changes) {
        fetched = WithoutRows(mismatch);
      } else {
        // Whole numbers and nulls stay what they are when a text follows them. Real numbers would be rounded: see CheckRounding.
        if (again || mismatch.message().find("expected INT64") == std::string::npos) break;
        std::string size = "0";
        for (int c = 0; c < columns; ++c) size += std::format(" + 8 + iif(typeof(c{0}) in ('text', 'blob'), length(cast(c{0} as blob)), 0)", c);
        const std::string filled = std::format("select sum(size) over (rows unbounded preceding) as bytes from (select {} as size from r limit {})", size, wanted);
        const std::string rows = AskAbout(*connection, sql, columns, std::format("select cast(count(*) as text) from ({}) where bytes <= {}", filled, limits.max_bytes));
        int64_t fit = 0;
        if (std::from_chars(rows.data(), rows.data() + rows.size(), fit).ec != std::errc()) break;
        batch_rows = std::min(wanted, fit + 1);
        continue;
      }
    }
    if (!fetched.ok()) return fetched;
    settle(*fetched);
    fetched->changed = changes;
    fetched->rows_affected = rows_affected;
    if (sqlite && fetched->rows == 0 && fetched->schema->num_fields() > 0) {
      fetched->remark = " SQLite has no types for its columns, and without rows they all read as int64.";
    }
    if (sqlite) ARROW_RETURN_NOT_OK(CheckRounding(*connection, sql, !changes, *fetched));
    if (dialect == Dialect::kDuckDb) ARROW_RETURN_NOT_OK(CheckHuge(*connection, sql, !changes, *fetched));
    if (dialect == Dialect::kPostgres) fetched->remark += PostgresRemarks(*fetched->schema) + OverflownDates(*fetched);
    if (stopped) fetched->remark += UndoneRemark(database, dialect, sql);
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
/// the server starts without them and runs where they are not installed. Returns the name of a module that is needed
/// and is not there, or nothing.
std::string LoadFilesystemFor(std::string_view scheme) {
  const auto load = [](const char* module) -> std::string {
    const std::string name = std::string("libarrow_") + module;
    for (const std::string& file : {name + ".so." ARROW_SO_VERSION, name + ".so", name + "." ARROW_SO_VERSION ".dylib", name + ".dylib"}) {
      if (arrow::fs::LoadFileSystemFactories(file.c_str()).ok()) return {};
    }
    return name + ".so." ARROW_SO_VERSION;
  };
  if (scheme == "s3") {
    static const std::string s3 = load("s3");
    return s3;
  }
  if (scheme == "abfs" || scheme == "abfss") {
    static const std::string azure = load("azure");
    return azure;
  }
  if (scheme == "gs" || scheme == "gcs") {
    static const std::string gcs = load("gcs");
    return gcs;
  }
  return {};
}

/// The threads that wait for a store: a pool for each scan that runs at one time. Requests can take long, or never end,
/// and nobody else waits behind them, neither a scan of local files nor one of another store.
///
/// A pool serves another scan once nothing is left of the one that had it. None is ever destroyed, because a scan that
/// was cut or cancelled can leave reads behind.
class StoreThreads {
 public:
  using Pool = std::shared_ptr<arrow::internal::ThreadPool>;

  static Result<Pool> Take() {
    StoreThreads& stores = All();
    const std::lock_guard lock(stores.mutex_);
    for (const auto& pool : stores.pools_) {
      if (pool.use_count() == 1 && pool->GetNumTasks() == 0) return pool;
    }
    ARROW_ASSIGN_OR_RAISE(auto made, arrow::internal::ThreadPool::MakeEternal(64));
    return stores.pools_.emplace_back(std::move(made));
  }

  /// Whether any store is still waited for.
  static bool Busy() {
    const std::lock_guard lock(All().mutex_);
    return std::any_of(All().pools_.begin(), All().pools_.end(), [](const auto& pool) { return pool->GetNumTasks() > 0; });
  }

  static void WaitForIdle() {
    for (const auto& pool : All().pools_) pool->WaitForIdle();
  }

 private:
  static StoreThreads& All() {
    static auto* stores = new StoreThreads;
    return *stores;
  }

  std::mutex mutex_;
  std::vector<Pool> pools_;
};

/// Whether Arrow's scanner can pick rows out of a column of this type. It cannot (27.0.0) where text or bytes are
/// views, or rows are stored as runs, so a scan with a filter reads such a column as its NormalizedType for kPickable.
bool Selectable(const arrow::DataType& type) {
  switch (type.id()) {
    case arrow::Type::STRING_VIEW:
    case arrow::Type::BINARY_VIEW:
    case arrow::Type::RUN_END_ENCODED: return false;
    case arrow::Type::DICTIONARY: return Selectable(*static_cast<const arrow::DictionaryType&>(type).value_type());
    case arrow::Type::EXTENSION: return Selectable(*static_cast<const arrow::ExtensionType&>(type).storage_type());
    default: return std::all_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return Selectable(*field->type()); });
  }
}

/// Whether rows are stored as runs somewhere inside a column, below its top. Arrow (27.0.0) cannot make an array of nulls
/// of such a type that is valid, and it makes one for every file that lacks the column.
bool HasRunsInside(const arrow::DataType& type, bool inside = false) {
  switch (type.id()) {
    case arrow::Type::RUN_END_ENCODED: return inside || HasRunsInside(*static_cast<const arrow::RunEndEncodedType&>(type).value_type(), true);
    case arrow::Type::DICTIONARY: return HasRunsInside(*static_cast<const arrow::DictionaryType&>(type).value_type(), true);
    case arrow::Type::EXTENSION: return HasRunsInside(*static_cast<const arrow::ExtensionType&>(type).storage_type(), inside);
    default: return std::any_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return HasRunsInside(*field->type(), true); });
  }
}

/// The most rows that are read at a time.
constexpr int64_t kBatchRows = 65536;
/// How many files of a store are read at a time, where a few rows are wanted and where many are. It is also many that are
/// asked for their columns at a time: that is nearly all waiting.
constexpr int32_t kFewFiles = 4, kManyFiles = 32;
/// The most files of a store that are asked for their columns. Each is a request or two, so this many take two rounds of
/// kManyFiles, which is a fifth of a second where a request takes 50 ms.
constexpr size_t kAskedFiles = 64;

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

/// The files of a dataset.
using Files = std::vector<std::shared_ptr<arrow::dataset::FileFragment>>;

/// Lets scans run side by side, and one by itself when it needs all the memory there is.
///
/// A store that does not answer can keep a scan for ever. So nobody waits for a scan that has got nowhere for kPatience: it
/// is not one that takes more and more memory.
class ScanTurns {
 public:
  static constexpr std::chrono::seconds kPatience{5};

  /// The turn of one scan, which lasts for as long as this is there.
  struct Turn {
    const bool alone;
    std::atomic<Steady::time_point> moved = Steady::now();

    /// Says that the scan has got further.
    void Moved() { moved = Steady::now(); }
  };

  /// Waits for a turn. Null if `stop` comes first.
  std::shared_ptr<Turn> Take(bool alone, const std::stop_token& stop) {
    std::unique_lock lock(mutex_);
    while (true) {
      const auto now = Steady::now();
      std::optional<Steady::time_point> look;  // when one of those that this scan waits for may have got nowhere for too long
      for (const Turn* other : running_) {
        const auto given_up = other->moved.load() + kPatience;
        if ((alone || other->alone) && given_up > now) look = std::min(look.value_or(given_up), given_up);
      }
      if (!look) break;
      changed_.wait_until(lock, stop, *look, [this, seen = changes_] { return changes_ != seen; });
      if (stop.stop_requested()) return nullptr;
    }
    std::shared_ptr<Turn> turn(new Turn{alone}, [this](Turn* over) {
      {
        const std::lock_guard ending(mutex_);
        std::erase(running_, over);
        ++changes_;
      }
      changed_.notify_all();
      delete over;
    });
    running_.push_back(turn.get());
    return turn;
  }

 private:
  std::mutex mutex_;
  std::condition_variable_any changed_;
  uint64_t changes_ = 0;
  std::vector<const Turn*> running_;
};

/// How the files of one scan are read.
/// What the readers of a scan found that its answer has to say. They may be several threads.
struct ScanNotes {
  std::mutex mutex;
  std::set<std::string> cut;    // the Arrow streams that have no end
  std::set<std::string> other;  // those that another stream follows, with other columns
  bool streams = false;         // an Arrow stream was read, and not only files

  /// Takes in what was noted of a part of the scan.
  void Add(ScanNotes& more) {
    const std::scoped_lock lock(mutex, more.mutex);
    cut.insert(more.cut.begin(), more.cut.end());
    other.insert(more.other.begin(), more.other.end());
    streams = streams || more.streams;
  }
};

struct Reading {
  std::shared_ptr<arrow::Schema> schema;                 // of the dataset: what the columns of every file become
  std::shared_ptr<arrow::Schema> result;                 // the columns that are wanted, as clients get them
  std::shared_ptr<arrow::dataset::ScanOptions> options;  // which rows and columns are wanted, and the pool for them
  std::set<std::string, std::less<>> columns;            // the names of those to read: a filter may need more than are wanted
  Limits batch;                                          // the most to decode at a time
  int64_t room;                                          // what the bytes of a row group may take before they are decoded
  bool remote;
  ScanTurns::Turn* turn;
  std::stop_token stop;
  std::shared_ptr<ScanNotes> notes;                      // what the readers found that the answer has to say
};

/// What an Arrow stream is read through. It gives out no more bytes than the file has, whatever a length in the file says:
/// Arrow (27.0.0) sets memory aside for a whole message before it reads it. And it knows whether its reader ran out of
/// bytes, which is how a stream ends that has no end marker. The last bytes of the file do not tell: data can look like
/// a marker, and a whole stream can have an older kind of marker, or something after it.
class StreamInput final : public arrow::io::InputStream {
 public:
  StreamInput(std::shared_ptr<arrow::io::InputStream> from, int64_t size) : from_(std::move(from)), left_(size) {}

  [[nodiscard]] bool ran_out() const { return ran_out_; }
  [[nodiscard]] int64_t left() const { return left_; }

  Result<std::string_view> Peek(int64_t size) override { return from_->Peek(std::min(size, left_)); }
  Status Close() override { return from_->closed() ? Status::OK() : from_->Close(); }
  bool closed() const override { return from_->closed(); }
  Result<int64_t> Tell() const override { return from_->Tell(); }
  Result<int64_t> Read(int64_t size, void* out) override {
    ARROW_ASSIGN_OR_RAISE(const int64_t read, from_->Read(std::min(size, left_), out));
    return Count(size, read);
  }
  Result<std::shared_ptr<arrow::Buffer>> Read(int64_t size) override {
    ARROW_ASSIGN_OR_RAISE(auto read, from_->Read(std::min(size, left_)));
    Count(size, read->size());
    return read;
  }

 private:
  int64_t Count(int64_t asked, int64_t read) {
    left_ -= read;
    if (read < asked) ran_out_ = true;
    return read;
  }

  const std::shared_ptr<arrow::io::InputStream> from_;
  int64_t left_;
  bool ran_out_ = false;
};

/// An Arrow file as its reader sees it. It knows what the reader has asked for in the background and not been given
/// yet, so that one can wait until all of that is there and Arrow has done with it what it does: Settle().
///
/// Arrow's generator for some of the columns of a file (27.0.0) asks, as soon as it is made, for what says where the
/// columns of every batch are, and what then runs on Arrow's threads for each batch goes by a pointer to the reader. A
/// scan that had enough rows let the reader go, and the program ended there: after a few scans of a file of some hundred
/// batches. The requests are still made side by side, each of them to a store where the file is on one.
class ArrowFileInput final : public arrow::io::RandomAccessFile {
 public:
  using Coming = arrow::Future<std::shared_ptr<arrow::Buffer>>;

  /// `context` has the threads that the file is to be read on in the background: those of its scan, where it is on a store.
  ArrowFileInput(std::shared_ptr<arrow::io::RandomAccessFile> file, arrow::io::IOContext context) : file_(std::move(file)), context_(std::move(context)) {}

  /// Waits for what has been asked for so far. What is asked for afterwards is not looked after here.
  void Settle() {
    std::unique_lock lock(asked_->mutex);
    asked_->changed.wait(lock, [this] { return asked_->pending == 0; });
    asked_->counted = false;
  }

  Status Close() override { return file_->Close(); }
  bool closed() const override { return file_->closed(); }
  Result<int64_t> Tell() const override { return file_->Tell(); }
  Status Seek(int64_t position) override { return file_->Seek(position); }
  Result<int64_t> Read(int64_t size, void* out) override { return file_->Read(size, out); }
  Result<std::shared_ptr<arrow::Buffer>> Read(int64_t size) override { return file_->Read(size); }
  Result<int64_t> GetSize() override { return file_->GetSize(); }
  Result<int64_t> ReadAt(int64_t position, int64_t size, bool may_be_short, void* out) override { return file_->ReadAt(position, size, may_be_short, out); }
  Result<int64_t> ReadAt(int64_t position, int64_t size, void* out) override { return file_->ReadAt(position, size, out); }
  Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position, int64_t size, bool may_be_short) override { return file_->ReadAt(position, size, may_be_short); }
  Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position, int64_t size) override { return file_->ReadAt(position, size); }
  // On the threads of the scan, whatever the reader names. Arrow's reader of some columns (27.0.0) asks the file which
  // threads to use and is told those that all scans share, if the file does not know better: a store that did not
  // answer then kept every other scan of an Arrow file waiting, also of one on the local disk.
  Coming ReadAsync(const arrow::io::IOContext&, int64_t position, int64_t size, bool may_be_short) override {
    return Counted(file_->ReadAsync(context_, position, size, may_be_short));
  }
  Coming ReadAsync(const arrow::io::IOContext&, int64_t position, int64_t size) override { return Counted(file_->ReadAsync(context_, position, size)); }
  std::vector<Coming> ReadManyAsync(const arrow::io::IOContext&, const std::vector<arrow::io::ReadRange>& ranges) override {
    auto read = file_->ReadManyAsync(context_, ranges);
    for (auto& one : read) one = Counted(std::move(one));
    return read;
  }
  Status WillNeed(const std::vector<arrow::io::ReadRange>& ranges) override { return file_->WillNeed(ranges); }
  Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() override { return file_->ReadMetadata(); }
  const arrow::io::IOContext& io_context() const override { return context_; }

 private:
  struct Asked {
    std::mutex mutex;
    std::condition_variable changed;
    int pending = 0;
    bool counted = true;
  };

  /// What the reader is given in place of `real`. It is there when `real` is, and counts as given only when all that
  /// waited for it has run: Arrow runs that where it is marked as finished.
  Coming Counted(Coming real) {
    {
      const std::lock_guard lock(asked_->mutex);
      if (!asked_->counted) return real;
      ++asked_->pending;
    }
    auto given = Coming::Make();
    real.AddCallback([given, asked = asked_](const Result<std::shared_ptr<arrow::Buffer>>& read) mutable {
      given.MarkFinished(read);
      const std::lock_guard lock(asked->mutex);
      --asked->pending;
      asked->changed.notify_all();
    });
    return given;
  }

  const std::shared_ptr<arrow::io::RandomAccessFile> file_;
  const arrow::io::IOContext context_;
  const std::shared_ptr<Asked> asked_ = std::make_shared<Asked>();
};

/// An Arrow file, or an Arrow stream, open. A stream has the same batches as a file, one after the other, and no footer
/// that says where each of them is: it is what a program writes that cannot go back in what it has written.
struct OpenArrow {
  std::shared_ptr<arrow::io::RandomAccessFile> raw;
  std::shared_ptr<arrow::ipc::RecordBatchFileReader> file;  // one of these two
  std::shared_ptr<arrow::ipc::RecordBatchStreamReader> stream;
  std::shared_ptr<ArrowFileInput> read;  // what the reader of the file reads through
  std::shared_ptr<StreamInput> input;    // of the stream

  [[nodiscard]] std::shared_ptr<arrow::Schema> schema() const { return file != nullptr ? file->schema() : stream->schema(); }

  /// Opens what is at `source`. It is tried as a file first, which costs a file nothing. What does not begin as a file
  /// does is read as a stream, through at most `buffer_bytes` of `options.memory_pool`: a stream is read in many small
  /// steps, and each would be a request to a store.
  static Result<OpenArrow> Open(const arrow::dataset::FileSource& source, const arrow::ipc::IpcReadOptions& options, int64_t buffer_bytes = 64 << 10) {
    OpenArrow open;
    ARROW_ASSIGN_OR_RAISE(open.raw, source.Open());
    open.read = std::make_shared<ArrowFileInput>(open.raw, source.filesystem() != nullptr ? source.filesystem()->io_context() : arrow::io::default_io_context());
    auto file = arrow::ipc::RecordBatchFileReader::Open(open.read, options);
    if (file.ok()) {
      open.file = std::move(*file);
      return open;
    }
    const std::string& name = source.path();  // all of it: under key=value directories many files have one name
    // What a store said of a read that failed is the cause, and may be gone at the next try. It says nothing of what the file is.
    const auto unread = [&name](const Status& status) { return status.WithMessage("'", name, "' could not be read: ", status.message()); };
    if (file.status().IsOutOfMemory() || file.status().IsCancelled()) return file.status();
    if (file.status().IsIOError()) return unread(file.status());
    ARROW_ASSIGN_OR_RAISE(const int64_t size, open.raw->GetSize());
    const auto start = open.raw->ReadAt(0, 8);
    if (!start.ok()) return unread(start.status());
    const auto begins = static_cast<size_t>((*start)->size());
    if (begins == 0) return Status::Invalid("'", name, "' is empty");
    if (std::string_view(**start).starts_with("ARROW1")) {
      const std::string& said = file.status().message();  // Arrow's advice is for a stream, which this is not
      return Status::Invalid("'", name, "' begins as an Arrow file does, and cannot be read as one (", said.substr(0, said.find(". If this is")),
                             "). It may have been cut short, or is still being written");
    }
    // A stream begins with the length of the message that has its columns, after a marker in all but the oldest ones. What is
    // no stream has anything there: the first letters of a Parquet file are 827 MB as a length, and memory would be set aside for it.
    int32_t first[2] = {0, 0};
    std::memcpy(first, (*start)->data(), std::min(begins, sizeof(first)));
    const bool marked = begins >= sizeof(int32_t) && first[0] == -1;
    const int64_t columns = marked ? first[1] : first[0];
    if (marked && (begins < sizeof(first) || (columns > size - static_cast<int64_t>(sizeof(first)) && columns <= kMostStreamSchema))) {
      return Status::Invalid("The Arrow stream '", name, "' ends in its first message, which says what its columns are. It may have been cut short, or is still being written");
    }
    if (columns <= 0 || columns > std::min<int64_t>(size, kMostStreamSchema)) {
      return Status::Invalid("'", name, "' is neither an Arrow file nor an Arrow stream: it begins as neither does");
    }
    ARROW_RETURN_NOT_OK(open.raw->Seek(0));
    // No more than the stream is long: many small streams are read side by side.
    ARROW_ASSIGN_OR_RAISE(const auto buffered, arrow::io::BufferedInputStream::Create(std::min(buffer_bytes, size), options.memory_pool, open.raw));
    open.input = std::make_shared<StreamInput>(buffered, size);
    auto stream = arrow::ipc::RecordBatchStreamReader::Open(open.input, options);
    if (stream.status().IsOutOfMemory() || stream.status().IsCancelled()) return stream.status();
    if (stream.status().IsIOError()) return unread(stream.status());
    if (!stream.ok()) return Status::Invalid("'", name, "' is neither an Arrow file nor an Arrow stream (read as a stream: ", stream.status().message(), ")");
    open.stream = std::move(*stream);
    return open;
  }

  /// Whether a stream that has been read to its end ended with a marker, as a writer ends one, and not because there were
  /// no more bytes. A stream that was cut between two of its messages reads like a whole one.
  [[nodiscard]] bool HasEnd() const { return !input->ran_out(); }

  /// Opens the stream that follows the one that has ended, if one does: a file that streams were added to one after
  /// the other has several, and each has its own end. With the columns of `whole`, which are those of the first one, it
  /// is more rows of the same table. With other columns it is not read, and `other` says that it is there. One that ends
  /// in its first message was cut, and `cut` says so: its rows are missing. Bytes that are no stream, as padding is, are
  /// left alone.
  Result<bool> Following(const arrow::Schema& whole, const arrow::ipc::IpcReadOptions& options, bool* other, bool* cut) {
    int32_t first[2] = {0, 0};
    if (input->ran_out() || input->left() < 1) return false;
    ARROW_ASSIGN_OR_RAISE(std::string_view next, input->Peek(sizeof(first)));
    if (next.size() < sizeof(int32_t)) {
      // Less than the marker of a message. Bytes that a marker has are the beginning of one, and zeros are padding.
      if (!next.empty() && std::ranges::all_of(next, [](char byte) { return byte == '\xff'; })) *cut = true;
      return false;
    }
    std::memcpy(first, next.data(), std::min(next.size(), sizeof(first)));
    const bool marked = first[0] == -1;
    // What begins with the marker of a message and ends before the message does: a stream that was being added.
    if (marked && (next.size() < sizeof(first) || (first[1] > 0 && first[1] <= kMostStreamSchema && first[1] + static_cast<int64_t>(sizeof(first)) > input->left()))) {
      *cut = true;
      return false;
    }
    if (next.size() < sizeof(first)) return false;
    const int64_t message = (marked ? first[1] : first[0]) + static_cast<int64_t>(marked ? sizeof(first) : sizeof(int32_t));
    if (message <= static_cast<int64_t>(sizeof(first)) || message > std::min<int64_t>(input->left(), kMostStreamSchema)) return false;
    // Its columns are looked at before it is read: a reader cannot be asked for the third column of a stream that has two.
    ARROW_ASSIGN_OR_RAISE(next, input->Peek(message));
    if (static_cast<int64_t>(next.size()) < message) return false;
    arrow::io::BufferReader look(arrow::Buffer::FromString(std::string(next)));
    arrow::ipc::DictionaryMemo memo;
    const auto schema = arrow::ipc::ReadSchema(&look, &memo);
    if (!schema.ok()) return false;
    if (!(*schema)->Equals(whole, /*check_metadata=*/false)) {
      *other = true;
      return false;
    }
    ARROW_ASSIGN_OR_RAISE(stream, arrow::ipc::RecordBatchStreamReader::Open(input, options));
    return true;
  }

  static constexpr int64_t kMostStreamSchema = 64 << 20;
};

/// Arrow's format for files, which reads streams as well. The dataset layer of Arrow (27.0.0) knows files only.
class ArrowFileOrStream final : public arrow::dataset::IpcFileFormat {
 public:
  Result<std::shared_ptr<arrow::Schema>> Inspect(const arrow::dataset::FileSource& source) const override {
    arrow::ipc::IpcReadOptions options;
    options.memory_pool = BudgetPool::Instance();
    ARROW_ASSIGN_OR_RAISE(const auto open, OpenArrow::Open(source, options));
    return open.schema();
  }
  Result<bool> IsSupported(const arrow::dataset::FileSource& source) const override { return Inspect(source).ok(); }
};

/// The same rows in memory of their own. The batches of a stream are pieces of the message that they came in, and keep
/// all of it: also the columns that nobody asked for. What is no piece of a larger buffer is left where it is: what was
/// decompressed has memory of its own already, and so has a dictionary, which the batches of a stream share.
Result<std::shared_ptr<arrow::RecordBatch>> Detached(const arrow::RecordBatch& batch, arrow::MemoryPool* pool) {
  arrow::ArrayVector columns;
  columns.reserve(static_cast<size_t>(batch.num_columns()));
  for (const auto& column : batch.columns()) {
    ARROW_ASSIGN_OR_RAISE(auto own, mcp::results::OwnBuffers(*column->data(), pool, /*pieces_only=*/true));
    columns.push_back(arrow::MakeArray(std::move(own)));
  }
  return arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns));
}

/// A batch of a stream whose dictionaries have only the values that its rows use, where they are not the ones of the
/// batch before it. After a delta, Arrow (27.0.0) gives the next batch a new dictionary with all values so far, and the
/// same one to every batch until the next delta: a stream that gets a delta with every batch keeps as many dictionaries
/// as it has batches, each longer than the one before. So the first batch after a change gets a short one of its own,
/// and the later ones share theirs. `before` has the dictionaries of the last batch, column by column. Columns that
/// are dictionaries themselves are looked at, and not those inside other columns. What Arrow cannot cut down is left
/// as it is: values that are views, and a dictionary with as many values as its indices can count.
Result<std::shared_ptr<arrow::RecordBatch>> WithShortDictionaries(std::shared_ptr<arrow::RecordBatch> batch, std::vector<std::shared_ptr<arrow::ArrayData>>* before,
                                                                  arrow::MemoryPool* pool) {
  before->resize(static_cast<size_t>(batch->num_columns()));
  for (int i = 0; i < batch->num_columns(); ++i) {
    if (batch->column(i)->type_id() != arrow::Type::DICTIONARY) continue;
    const auto values = batch->column(i)->data()->dictionary;
    const bool changed = (*before)[static_cast<size_t>(i)] != nullptr && (*before)[static_cast<size_t>(i)] != values;
    (*before)[static_cast<size_t>(i)] = values;
    if (!changed) continue;
    auto shorter = static_cast<const arrow::DictionaryArray&>(*batch->column(i)).Compact(pool);
    if (shorter.status().IsOutOfMemory()) return shorter.status();
    if (shorter.ok()) ARROW_ASSIGN_OR_RAISE(batch, batch->SetColumn(i, batch->schema()->field(i), *shorter));
  }
  return batch;
}

/// A part of a dataset that one thread reads: a row group of a Parquet file, or a whole file.
struct Piece {
  std::shared_ptr<arrow::dataset::FileFragment> file;
  std::optional<int> group = {};
  int64_t rows = 0;   // that it certainly has in the result, if that is known
  int64_t bytes = 0;  // about what it takes in memory
};

/// Which of the columns that a Parquet file stores belong to those that are read. A column with parts is stored as several.
std::vector<int> StoredColumns(const parquet::FileMetaData& file, const Reading& reading) {
  std::vector<int> found;
  for (int i = 0; i < file.num_columns(); ++i) {
    if (reading.columns.contains(file.schema()->GetColumnRoot(i)->name())) found.push_back(i);
  }
  return found;
}

/// What a row group takes: as it is in the file, and about what its rows become.
struct GroupSize {
  int64_t rows, stored, decoded;
};

Result<GroupSize> SizeOf(const parquet::FileMetaData& file, int group, const std::vector<int>& columns) {
  BEGIN_PARQUET_CATCH_EXCEPTIONS
  const auto metadata = file.RowGroup(group);
  GroupSize size{metadata->num_rows(), 0, 0};
  for (const int i : columns) {
    const auto column = metadata->ColumnChunk(i);
    const auto whole = column->size_statistics();
    size.stored += column->total_compressed_size();
    // Values that repeat take next to nothing in the file. In memory one takes about 8 bytes, and a text its length, which
    // newer files say.
    size.decoded += std::max({column->total_uncompressed_size(), 8 * column->num_values(), whole ? whole->unencoded_byte_array_data_bytes.value_or(0) : 0});
  }
  return size;
  END_PARQUET_CATCH_EXCEPTIONS
}

/// The rows of a Parquet file, or of one of its row groups, a batch at a time.
///
/// Arrow's scanner reads and decodes row groups as a whole, and several ahead. One of them can take more memory than there
/// is, and all that is wanted may be ten rows. This has a page or so of every column in memory, and one batch.
class ParquetRows {
 public:
  ParquetRows(const Reading& reading, const Piece& piece) : reading_(reading), file_(piece.file) {
    if (piece.group) groups_.push_back(*piece.group);
  }

  /// The next rows, or null at the end.
  Result<std::shared_ptr<arrow::RecordBatch>> Next() {
    if (metadata_ == nullptr) ARROW_RETURN_NOT_OK(Open());
    while (true) {
      std::shared_ptr<arrow::RecordBatch> batch;
      if (rows_ != nullptr) ARROW_ASSIGN_OR_RAISE(batch, rows_->Next());
      if (batch != nullptr) return WithOneDictionary(std::move(batch));
      if (groups_.empty()) return nullptr;
      ARROW_RETURN_NOT_OK(OpenGroup(groups_.front()));
      groups_.pop_front();
    }
  }

 private:
  Status Open() {
    auto& file = static_cast<arrow::dataset::ParquetFileFragment&>(*file_);
    ARROW_RETURN_NOT_OK(file.EnsureCompleteMetadata());
    if (groups_.empty()) {
      ARROW_ASSIGN_OR_RAISE(const auto wanted, file.SplitByRowGroup(reading_.options->filter));
      for (const auto& group : wanted) groups_.push_back(static_cast<const arrow::dataset::ParquetFileFragment&>(*group).row_groups().front());
    }
    metadata_ = file.metadata();
    return Status::OK();
  }

  Status OpenGroup(int group) {
    rows_.reset();
    // A row group without rows has nothing to give, and Arrow (27.0.0) ends the process over one whose column is a
    // dictionary of an extension type: it makes a column of no chunks and no type.
    if (metadata_->RowGroup(group)->num_rows() == 0) return Status::OK();
    const auto columns = StoredColumns(*metadata_, reading_);
    ARROW_ASSIGN_OR_RAISE(const auto size, SizeOf(*metadata_, group, columns));
    auto options = std::make_shared<arrow::dataset::ScanOptions>(*reading_.options);
    const int64_t row_bytes = std::max<int64_t>(size.decoded / std::max<int64_t>(size.rows, 1), 1);
    options->batch_size = std::clamp<int64_t>(reading_.batch.max_bytes / row_bytes, 1, reading_.batch.max_rows);
    options->use_threads = size.decoded > 1 << 20;  // to hand out small columns takes longer than to read them
    // On disk, columns are read in small parts. On a store every part is a request, so all that is needed is fetched before
    // any of it is decoded, unless that takes too much memory, or is a lot for a few rows.
    const bool few = reading_.batch.max_rows < kBatchRows;
    const int64_t count = std::max<int64_t>(static_cast<int64_t>(columns.size()), 1);
    const int64_t part = std::clamp<int64_t>(reading_.room / count, 64 << 10, !reading_.remote ? 64 << 10 : (few ? 1 << 20 : 8 << 20));
    const bool in_parts = size.stored > (reading_.remote && !few ? reading_.room : part * count);
    const auto how = std::make_shared<arrow::dataset::ParquetFragmentScanOptions>();
    how->arrow_reader_properties->set_pre_buffer(false);
    how->arrow_reader_properties->set_arrow_extensions_enabled(true);  // as in ScanFiles, where the columns are asked for
    if (in_parts) {
      how->reader_properties->enable_buffered_stream();
      how->reader_properties->set_buffer_size(part);
    }
    options->fragment_scan_options = how;
    rows_.reset();  // which uses the reader
    ARROW_ASSIGN_OR_RAISE(reader_, static_cast<const arrow::dataset::ParquetFileFormat&>(*file_->format()).GetReader(file_->source(), options, metadata_));
    if (reading_.remote && !in_parts) {
      BEGIN_PARQUET_CATCH_EXCEPTIONS
      reader_->parquet_reader()->PreBuffer({group}, columns, file_->source().filesystem()->io_context(), arrow::io::CacheOptions::Defaults());
      END_PARQUET_CATCH_EXCEPTIONS
      ARROW_RETURN_NOT_OK(reader_->parquet_reader()->WhenBuffered({group}, columns).status());
    }
    ARROW_ASSIGN_OR_RAISE(rows_, reader_->GetRecordBatchReader({group}, columns));
    return Status::OK();
  }

  /// Every batch comes with a copy of the dictionaries of its row group, and those can be larger than the rows. This lets
  /// batches with the same ones share them.
  std::shared_ptr<arrow::RecordBatch> WithOneDictionary(std::shared_ptr<arrow::RecordBatch> batch) {
    if (!std::any_of(batch->schema()->fields().begin(), batch->schema()->fields().end(), [](const auto& field) { return HasDictionary(*field->type()); })) return batch;
    arrow::ArrayVector columns = batch->columns();
    for (int i = 0; i < batch->num_columns() && last_ != nullptr; ++i) {
      const auto& known = *last_->column_data(i);
      if (HasDictionary(*known.type) && SameDictionaries(*columns[static_cast<size_t>(i)]->data(), known)) {
        columns[static_cast<size_t>(i)] = arrow::MakeArray(WithDictionariesOf(*columns[static_cast<size_t>(i)]->data(), known));
      }
    }
    last_ = arrow::RecordBatch::Make(batch->schema(), batch->num_rows(), std::move(columns));
    return last_;
  }

  const Reading& reading_;
  const std::shared_ptr<arrow::dataset::FileFragment> file_;
  std::shared_ptr<parquet::FileMetaData> metadata_;
  std::deque<int> groups_;  // to read
  std::shared_ptr<parquet::arrow::FileReader> reader_;
  std::unique_ptr<arrow::RecordBatchReader> rows_;  // of one row group
  std::shared_ptr<arrow::RecordBatch> last_;        // if it has dictionaries
};

/// The record batches of an Arrow file or stream, checked. Such a file is taken at its word otherwise: its buffers become the
/// table's as they are, and columns that have other types than those of the dataset are converted before this program
/// sees them. Columns that are not Selectable are converted here, because the scanner cannot do that for all of them.
///
/// Arrow's scanner has at least three record batches in memory. This has one, unless there is room for more.
class ArrowRows {
 public:
  ArrowRows(const Reading& reading, const Piece& piece) : reading_(reading), file_(piece.file) {}
  ArrowRows(const ArrowRows&) = delete;
  ArrowRows& operator=(const ArrowRows&) = delete;

  /// The batches that were asked for and are not there yet go by a pointer to the reader as well (Arrow 27.0.0): it stays
  /// until the last of them is. Nobody waits for that, as a request to a store can take long.
  ~ArrowRows() {
    for (auto& read : coming_) {
      read.AddCallback([reader = open_.file, generator = next_](const Result<std::shared_ptr<arrow::RecordBatch>>&) {});
    }
  }

  /// The next record batch, or null at the end.
  Result<std::shared_ptr<arrow::RecordBatch>> Next() {
    if (ended_) return nullptr;
    if (open_.raw == nullptr) ARROW_RETURN_NOT_OK(Open());
    std::shared_ptr<arrow::RecordBatch> batch;
    if (open_.stream != nullptr) {
      const std::string& path = file_->source().path();
      while (batch == nullptr) {
        if (const Status read = open_.stream->ReadNext(&batch); !read.ok()) {
          if (read.IsOutOfMemory() || read.IsCancelled()) return read;
          return read.WithMessage("The Arrow stream '", path, "' could not be read to its end (", read.message(), "). It may have been cut short, or is still being written");
        }
        if (batch != nullptr) break;
        bool other = false, cut = false;
        ARROW_ASSIGN_OR_RAISE(const bool more, open_.Following(*whole_, options_, &other, &cut));
        if (more) continue;
        ended_ = true;
        const std::lock_guard lock(reading_.notes->mutex);
        if (cut || !open_.HasEnd()) reading_.notes->cut.insert(path);
        if (other) reading_.notes->other.insert(path);
        return nullptr;
      }
      ARROW_RETURN_NOT_OK(CheckBatch(*batch));
      // Before the columns are copied: a dictionary is none of what is copied then.
      if (open_.stream->stats().num_dictionary_deltas > 0 || !dictionaries_.empty()) {
        ARROW_ASSIGN_OR_RAISE(batch, WithShortDictionaries(std::move(batch), &dictionaries_, reading_.options->pool));
      }
      if (partial_) ARROW_ASSIGN_OR_RAISE(batch, Detached(*batch, reading_.options->pool));
    } else {
      for (; unread_ > 0 && coming_.size() <= ahead_; --unread_) coming_.push_back(next_());
      if (coming_.empty()) return nullptr;
      const auto read = std::move(coming_.front());
      coming_.pop_front();
      ARROW_ASSIGN_OR_RAISE(batch, read.result());
      ARROW_RETURN_NOT_OK(CheckBatch(*batch));
    }
    for (int i = 0; i < batch->num_columns(); ++i) {
      const auto type = batch->column(i)->type();
      const auto field = reading_.schema->GetFieldByName(batch->column_name(i));
      if (Selectable(*type) || field == nullptr || !field->type()->Equals(mcp::adbc::NormalizedType(type, mcp::adbc::Layouts::kPickable))) continue;
      ARROW_ASSIGN_OR_RAISE(const auto plain, mcp::adbc::Normalize(batch->column(i), reading_.options->pool, mcp::adbc::Layouts::kPickable));
      ARROW_ASSIGN_OR_RAISE(batch, batch->SetColumn(i, field, plain));
    }
    return batch;
  }

 private:
  Status Open() {
    arrow::ipc::IpcReadOptions& options = options_;
    options.memory_pool = reading_.options->pool;
    ARROW_ASSIGN_OR_RAISE(const auto schema, file_->ReadPhysicalSchema());
    whole_ = schema;
    for (int i = 0; i < schema->num_fields(); ++i) {
      if (reading_.columns.contains(schema->field(i)->name())) options.included_fields.push_back(i);
    }
    if (options.included_fields.empty() && schema->num_fields() > 0) {
      // Nothing of the file is wanted but the number of its rows. Arrow takes an empty list for all columns, so one is
      // read: the narrowest of those whose width is known.
      const auto width = [&schema](int i) {
        const auto* const fixed = dynamic_cast<const arrow::FixedWidthType*>(schema->field(i)->type().get());
        return fixed == nullptr || fixed->id() == arrow::Type::DICTIONARY ? std::numeric_limits<int>::max() : fixed->bit_width();
      };
      int narrowest = 0;
      for (int i = 1; i < schema->num_fields(); ++i) narrowest = width(i) < width(narrowest) ? i : narrowest;
      options.included_fields.push_back(narrowest);
    }
    partial_ = std::ssize(options.included_fields) < schema->num_fields();
    // A store is asked for a stream a few megabytes at a time, and not for every message and its length.
    const int64_t buffer = reading_.remote ? std::clamp<int64_t>(reading_.room, 64 << 10, 8 << 20) : 64 << 10;
    ARROW_ASSIGN_OR_RAISE(open_, OpenArrow::Open(file_->source(), options, buffer));
    if (open_.stream != nullptr) {  // it is read message by message, in its order
      const std::lock_guard lock(reading_.notes->mutex);
      reading_.notes->streams = true;
      return Status::OK();
    }
    const auto& reader = open_.file;
    unread_ = reader->num_record_batches();
    if (reading_.remote && reading_.batch.max_rows >= kBatchRows) {  // each is a request, and to wait for them one by one takes long
      const int64_t batch_bytes = 2 * file_->source().Size() / std::max(unread_, 1) + 1;  // as it is in the file, and decompressed
      ahead_ = static_cast<size_t>(std::clamp<int64_t>(reading_.room / batch_bytes, 0, arrow::dataset::kDefaultBatchReadahead));
    }
    auto generator = reader->GetRecordBatchGenerator(false, file_->source().filesystem()->io_context());
    open_.read->Settle();  // see ArrowFileInput: whatever came of it, what it asked for while it was made is there now
    ARROW_ASSIGN_OR_RAISE(next_, std::move(generator));
    return Status::OK();
  }

  const Reading& reading_;
  const std::shared_ptr<arrow::dataset::FileFragment> file_;
  arrow::ipc::IpcReadOptions options_;
  std::shared_ptr<arrow::Schema> whole_;  // all columns of the file
  std::vector<std::shared_ptr<arrow::ArrayData>> dictionaries_;  // of the last batch of a stream, once one of them has grown
  OpenArrow open_;
  arrow::RecordBatchGenerator next_;  // of a file
  std::deque<arrow::Future<std::shared_ptr<arrow::RecordBatch>>> coming_;  // that have been asked for
  int unread_ = 0;
  size_t ahead_ = 0;
  bool partial_ = false;  // some columns are not wanted
  bool ended_ = false;    // a stream has been read to its end
};

/// What a CSV file is read through: a stream whose bytes come from the pool they are to count in, and which goes no
/// further ahead than `most` bytes of what is used. It is refused more when there is no room for what has been made of the
/// bytes before.
///
/// Arrow (27.0.0) reads 32 blocks of 1 MiB ahead of its parser, however slowly that is emptied. This has whoever reads for
/// it wait until older blocks are gone. The parser needs three to go on. When there is no memory for more than those, they
/// have to do.
class CsvInput final : public arrow::io::InputStream {
 public:
  static constexpr int64_t kNeeded = 3;  // blocks

  CsvInput(std::shared_ptr<arrow::io::InputStream> from, int64_t most, BudgetPool* pool) : from_(std::move(from)), most_(most), pool_(pool) {}
  ~CsvInput() override { (void)CsvInput::Close(); }

  /// Nobody wants more of it: who waits for room stops, and gets nothing.
  void GiveUp() {
    const std::lock_guard lock(room_->mutex);
    room_->over = true;
    room_->changed.notify_all();
  }

  Status Close() override { return from_->closed() ? Status::OK() : from_->Close(); }
  bool closed() const override { return from_->closed(); }
  Result<int64_t> Tell() const override { return from_->Tell(); }
  Result<int64_t> Read(int64_t size, void* out) override { return from_->Read(size, out); }

  Result<std::shared_ptr<arrow::Buffer>> Read(int64_t size) override {
    for (int tries = 0;; ++tries) {
      int64_t waiting = 0;
      {
        std::unique_lock lock(room_->mutex);
        // Not for ever: to go further ahead than that does no harm, as it is counted.
        room_->changed.wait_for(lock, kPatience, [&] { return room_->over || room_->bytes == 0 || room_->bytes + size <= most_; });
        if (room_->over) return Status::Cancelled("The rest of the file is not wanted");
        waiting = room_->bytes;
      }
      const Status settled = pool_->Settle();
      auto made = settled.ok() ? arrow::AllocateResizableBuffer(size, pool_) : settled;
      if (made.status().IsOutOfMemory() && waiting > kNeeded * size && tries < kTries) {
        most_ = kNeeded * size;
        continue;
      }
      ARROW_ASSIGN_OR_RAISE(auto block, std::move(made));
      ARROW_ASSIGN_OR_RAISE(const int64_t read, from_->Read(size, block->mutable_data()));
      if (read < size) ARROW_RETURN_NOT_OK(block->Resize(read));
      return std::make_shared<Block>(std::move(block), room_);
    }
  }

 private:
  static constexpr int kTries = 50;
  static constexpr std::chrono::milliseconds kPatience{100};

  struct Room {
    std::mutex mutex;
    std::condition_variable changed;
    int64_t bytes = 0;  // of the blocks that are there
    bool over = false;
  };

  /// Says when it is gone.
  class Block final : public arrow::Buffer {
   public:
    Block(std::shared_ptr<arrow::Buffer> of, std::shared_ptr<Room> room) : Buffer(of->data(), of->size()), of_(std::move(of)), room_(std::move(room)) {
      const std::lock_guard lock(room_->mutex);
      room_->bytes += size_;
    }
    ~Block() override {
      of_ = nullptr;
      const std::lock_guard lock(room_->mutex);
      room_->bytes -= size_;
      room_->changed.notify_all();
    }

   private:
    std::shared_ptr<arrow::Buffer> of_;
    const std::shared_ptr<Room> room_;
  };

  const std::shared_ptr<arrow::io::InputStream> from_;
  int64_t most_;
  BudgetPool* const pool_;
  const std::shared_ptr<Room> room_ = std::make_shared<Room>();
};

/// The rows of a CSV file. Arrow's scanner takes all that it needs for one from Arrow's own pool, where nobody counts it:
/// with ten scans at once that was more than all that is set aside for the process. This reads it with the same parser
/// and the same conversions, out of the pool of the scan. That parser ends the process when it is refused memory (27.0.0),
/// so it never is, and what it took beyond the limit is settled before its next block and its next rows.
class CsvRows {
 public:
  CsvRows(const Reading& reading, const Piece& piece) : reading_(reading), file_(piece.file) {}
  ~CsvRows() {
    if (input_ != nullptr) input_->GiveUp();
  }
  CsvRows(const CsvRows&) = delete;
  CsvRows& operator=(const CsvRows&) = delete;

  /// The next rows, or null at the end.
  Result<std::shared_ptr<arrow::RecordBatch>> Next() {
    if (rows_ == nullptr) ARROW_RETURN_NOT_OK(Open());
    ARROW_ASSIGN_OR_RAISE(auto batch, rows_->Next());
    ARROW_RETURN_NOT_OK(pool_->Settle());
    return batch;
  }

 private:
  Status Open() {
    const auto& format = static_cast<const arrow::dataset::CsvFileFormat&>(*file_->format());
    const auto how = std::dynamic_pointer_cast<arrow::dataset::CsvFragmentScanOptions>(format.default_fragment_scan_options);
    arrow::csv::ReadOptions read = how == nullptr ? arrow::csv::ReadOptions::Defaults() : how->read_options;
    read.use_threads = false;  // one block after the other. Only so can it say in which row something is wrong
    arrow::csv::ConvertOptions convert = how == nullptr ? arrow::csv::ConvertOptions::Defaults() : how->convert_options;
    ARROW_ASSIGN_OR_RAISE(const auto schema, file_->ReadPhysicalSchema());
    for (const auto& field : schema->fields()) {
      const auto wanted = reading_.columns.contains(field->name()) ? reading_.schema->GetFieldByName(field->name()) : nullptr;
      if (wanted == nullptr) continue;
      convert.include_columns.push_back(field->name());
      convert.column_types[field->name()] = wanted->type();
    }
    if (convert.include_columns.empty() && schema->num_fields() > 0) {  // only the number of rows is wanted, and an empty list means all columns
      convert.include_columns.push_back(schema->field(0)->name());
      convert.column_types[schema->field(0)->name()] = arrow::binary();
    }
    ARROW_ASSIGN_OR_RAISE(auto file, file_->source().OpenCompressed());
    if (how != nullptr && how->stream_transform_func) ARROW_ASSIGN_OR_RAISE(file, how->stream_transform_func(std::move(file)));
    // A few more than it needs, so that it does not wait for the file. Where a few rows are wanted, the first block has them.
    const int64_t blocks = reading_.batch.max_rows < kBatchRows ? CsvInput::kNeeded : 2 * CsvInput::kNeeded;
    input_ = std::make_shared<CsvInput>(std::move(file), blocks * read.block_size, pool_);
    const auto& own = arrow::io::default_io_context();
    const arrow::io::IOContext io(pool_->unrefusing(), own.executor(), file_->source().filesystem()->io_context().stop_token());
    ARROW_ASSIGN_OR_RAISE(rows_, arrow::csv::StreamingReader::Make(io, input_, read, format.parse_options, convert));
    return Status::OK();
  }

  const Reading& reading_;
  const std::shared_ptr<arrow::dataset::FileFragment> file_;
  BudgetPool* const pool_ = reading_.options->pool == BudgetPool::Modest() ? BudgetPool::Modest() : BudgetPool::Instance();
  std::shared_ptr<CsvInput> input_;
  std::shared_ptr<arrow::csv::StreamingReader> rows_;
};

/// Another way to read a file that a scan cannot, for the end of a message: SQL in DuckDB. It is not offered for a store,
/// where that takes more than the path.
std::string OrInSql(const arrow::dataset::FileFragment& file, std::string_view function, std::string_view options = "") {
  if (file.source().filesystem()->type_name() != "local") return {};
  return std::format(", or read the file in SQL on duckdb://, if this server may: select * from {}('{}'{})", function, file.source().path(), options);
}

/// What to say about a CSV file whose lines do not all have as many values as the first: with one name there, the values
/// are probably separated by something else, and a comma in one of them makes two of it.
std::string SeparatorHint(const Status& status, const arrow::dataset::FileFragment& file) {
  if (status.message().find("Expected 1 columns, got") == std::string::npos) return {};
  return ". The first line has one name, so these values may be separated by something else than commas. A .tsv file is read with tabs" + OrInSql(file, "read_csv");
}

/// Why a CSV file could not be read, where that is about its rows as a whole: what separates the values, and how long a row is.
Status ExplainCsvShape(const Status& status, const arrow::dataset::FileFragment& file) {
  if (const std::string hint = SeparatorHint(status, file); !hint.empty()) return status.WithMessage(status.message(), hint);
  if (status.message().find("straddling object straddles") != std::string::npos) {  // Arrow's advice is for an option that a caller does not have
    return Status::Invalid("A row of ", std::filesystem::path(file.source().path()).filename().string(),
                           " is longer than the megabyte of a CSV file that is read at a time, which cannot be read here",
                           OrInSql(file, "read_csv", ", max_line_size = 1000000000"));
  }
  return status;
}

/// Why a CSV file could not be read. When a value is not of the type that its column was taken for, this names the column,
/// which Arrow only counts, and says what can be done: the caller has no way to give another type.
Status ExplainCsv(const Status& status, arrow::dataset::FileFragment& file) {
  constexpr std::string_view kColumn = "In CSV column #";
  const std::string& said = status.message();
  const size_t at = said.find(kColumn);
  const auto schema = file.ReadPhysicalSchema();
  if (const Status shape = ExplainCsvShape(status, file); !shape.Equals(status)) return shape;
  if (at == std::string::npos || said.find("conversion error") == std::string::npos || !schema.ok()) return status;
  int column = -1;
  const char* const after = std::from_chars(said.data() + at + kColumn.size(), said.data() + said.size(), column).ptr;
  if (column < 0 || column >= (*schema)->num_fields()) return status;
  return status.WithMessage("Column '", (*schema)->field(column)->name(), "' of ", std::filesystem::path(file.source().path()).filename().string(), " looked like ",
                            (*schema)->field(column)->type()->ToString(), " in the first megabyte, and has something else further on", after,
                            ". Leave the column out with 'columns'", OrInSql(file, "read_csv", ", all_varchar = true"));
}

/// Calls `take` with the rows of a piece that are wanted, batch by batch, until it returns false.
Status ReadPiece(const Reading& reading, const Piece& piece, const std::function<bool(std::shared_ptr<arrow::RecordBatch>)>& take) {
  std::function<Result<std::shared_ptr<arrow::RecordBatch>>()> next;
  if (piece.file->type_name() == arrow::dataset::kParquetTypeName) {
    next = [rows = std::make_shared<ParquetRows>(reading, piece)] { return rows->Next(); };
  } else if (piece.file->type_name() == arrow::dataset::kIpcTypeName) {
    next = [rows = std::make_shared<ArrowRows>(reading, piece)] { return rows->Next(); };
  } else {
    next = [rows = std::make_shared<CsvRows>(reading, piece), &piece]() -> Result<std::shared_ptr<arrow::RecordBatch>> {
      auto batch = rows->Next();
      return batch.ok() ? batch : ExplainCsv(batch.status(), *piece.file);
    };
  }
  while (true) {
    if (reading.stop.stop_requested()) return Status::Cancelled("The call was cancelled");
    ARROW_ASSIGN_OR_RAISE(auto batch, next());
    if (batch == nullptr) return Status::OK();
    if (batch->num_rows() == 0) continue;  // a file may have a record batch without rows
    // Arrow makes the rows of a file those of the dataset: it adds the columns of the directories, and nulls for those that
    // this file does not have, converts what is of another type, and leaves out what is not wanted.
    const auto fragment = std::make_shared<arrow::dataset::InMemoryFragment>(arrow::RecordBatchVector{std::move(batch)}, piece.file->partition_expression());
    arrow::dataset::ScannerBuilder builder(reading.schema, fragment, std::make_shared<arrow::dataset::ScanOptions>(*reading.options));
    ARROW_ASSIGN_OR_RAISE(const auto scanner, builder.Finish());
    ARROW_ASSIGN_OR_RAISE(const auto wanted, scanner->ToRecordBatchReader());
    while (true) {
      ARROW_ASSIGN_OR_RAISE(auto rows, wanted->Next());
      if (rows == nullptr) break;
      reading.turn->Moved();
      ARROW_ASSIGN_OR_RAISE(rows, Accept(rows, reading.result, reading.options->pool));
      if (!take(std::move(rows))) return Status::OK();
    }
  }
}

/// The pieces that a file is read in. The footer of a Parquet file says which of its row groups cannot have a row that is
/// wanted, and those are left out. `every_row` says that every other row is wanted.
Result<std::vector<Piece>> PiecesOf(const Reading& reading, const std::shared_ptr<arrow::dataset::FileFragment>& file, bool every_row) {
  const int64_t size = file->source().Size();
  if (file->type_name() != arrow::dataset::kParquetTypeName) {  // text becomes numbers, and an Arrow file may be compressed
    return std::vector<Piece>{{.file = file, .bytes = (file->type_name() == arrow::dataset::kCsvTypeName ? 8 : 2) * size}};
  }
  auto& parquet = static_cast<arrow::dataset::ParquetFileFragment&>(*file);
  // To ask a store for the footers of small files here would be one request after the other. Whoever reads the file asks.
  if (reading.remote && parquet.metadata() == nullptr && size < 32 << 20) return std::vector<Piece>{{.file = file, .bytes = 8 * size}};
  ARROW_RETURN_NOT_OK(parquet.EnsureCompleteMetadata());
  ARROW_ASSIGN_OR_RAISE(const auto wanted, parquet.SplitByRowGroup(reading.options->filter));
  const auto columns = StoredColumns(*parquet.metadata(), reading);
  std::vector<Piece> pieces;
  for (const auto& each : wanted) {
    const int group = static_cast<const arrow::dataset::ParquetFileFragment&>(*each).row_groups().front();
    ARROW_ASSIGN_OR_RAISE(const auto takes, SizeOf(*parquet.metadata(), group, columns));
    pieces.push_back({file, group, every_row ? takes.rows : 0, takes.decoded + (reading.remote ? takes.stored : 0)});
  }
  return pieces;
}

/// Reads files one after the other, up to the limits. While this thread reads a piece, others read the next ones, so that
/// there are up to `at_once`: as many as BudgetPool::for_reading_ahead allows, and may become a part of the result. `every_row` says that the filter leaves out no row of these files.
Result<Fetched> ReadFiles(const Reading& reading, Files files, Limits limits, size_t at_once, bool every_row) {
  struct Rows {
    std::shared_ptr<mcp::results::Account> account;  // for those of their buffers that did not come from BudgetPool
    BatchVector batches;
    std::shared_ptr<ScanNotes> notes;  // of this piece alone: it may not become a part of the result
  };
  struct Ahead {
    Piece piece;
    std::future<Result<Rows>> rows;
  };
  std::stop_source over;  // the call was cancelled, or what is read ahead is not needed any more
  const std::stop_callback cancelled(reading.stop, [&over] { over.request_stop(); });
  Reading others = reading;
  others.stop = over.get_token();
  others.options = std::make_shared<arrow::dataset::ScanOptions>(*reading.options);
  others.options->pool = BudgetPool::Modest();
  // However small a CSV file is when compressed.
  const auto queued = [](const Piece& piece) { return piece.file->type_name() == "csv" ? kCsvQueuedBytes : int64_t{0}; };
  const auto read_ahead = [&others](const Piece& piece) -> Result<Rows> {
    Rows rows{.account = BudgetPool::Modest()->Open(), .batches = {}, .notes = std::make_shared<ScanNotes>()};
    Reading own = others;
    own.notes = rows.notes;
    mcp::results::BufferLedger counted(true);
    Status room;
    ARROW_RETURN_NOT_OK(ReadPiece(own, piece, [&](std::shared_ptr<arrow::RecordBatch> batch) {
      room = rows.account->Grow(counted.Add(*batch, [&](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, others.options->pool); }));
      rows.batches.push_back(std::move(batch));
      return room.ok();
    }));
    ARROW_RETURN_NOT_OK(room);
    return rows;
  };
  std::deque<Ahead> ahead;  // in the order of the files. The end of this function waits for the threads that read them
  const struct Ending {
    std::stop_source& over;
    ~Ending() { over.request_stop(); }
  } ending{over};

  Collector collector(limits, reading.options->pool, Origin::kArrow, BudgetPool::Instance()->Open());
  bool full = false;
  const auto take = [&](std::shared_ptr<arrow::RecordBatch> batch) {
    full = !collector.Add(std::move(batch));
    return !full;
  };
  std::deque<Piece> waiting;  // the pieces after those
  size_t opened = 0;
  int64_t rows = 0, ahead_bytes = 0, ahead_queued = 0;
  while (!full) {
    const auto enough = [&] { return rows > limits.max_rows; };
    while (waiting.size() + ahead.size() < at_once && opened < files.size() && !enough()) {
      const auto file = std::move(files[opened++]);  // the footer goes with the last piece
      auto pieces = PiecesOf(reading, file, every_row);
      if (!pieces.ok()) pieces = std::vector<Piece>{{.file = file}};  // what is wrong with it is said when its turn comes, if it comes
      for (size_t i = 0; i < pieces->size() && !enough(); ++i) {
        rows += (*pieces)[i].rows;
        waiting.push_back(std::move((*pieces)[i]));
      }
    }
    if (waiting.empty() && ahead.empty()) break;

    const size_t own = ahead.empty() ? 1 : 0;  // nobody has begun with the next piece, so this thread reads it
    while (waiting.size() > own && ahead.size() + 1 < at_once) {
      const Piece& next = waiting[own];
      if (ahead_bytes + next.bytes + ahead_queued + queued(next) > BudgetPool::Instance()->for_reading_ahead() || (every_row && collector.bytes() + ahead_bytes > limits.max_bytes)) break;
      try {
        ahead.push_back({next, std::async(std::launch::async, read_ahead, next)});
      } catch (const std::system_error&) {  // there are no more threads
        break;
      }
      ahead_bytes += next.bytes;
      ahead_queued += queued(next);
      waiting.erase(waiting.begin() + static_cast<std::ptrdiff_t>(own));
    }
    if (own == 1) {
      const Piece piece = std::move(waiting.front());
      waiting.pop_front();
      ARROW_RETURN_NOT_OK(ReadPiece(reading, piece, take));
    } else {
      Ahead next = std::move(ahead.front());
      ahead.pop_front();
      ahead_bytes -= next.piece.bytes;
      ahead_queued -= queued(next.piece);
      auto rows = next.rows.get();
      if (rows.status().IsOutOfMemory()) {  // it takes more than its file says. This thread can do with one batch at a time
        at_once = 1;
        ARROW_RETURN_NOT_OK(ReadPiece(reading, next.piece, take));
      } else {
        ARROW_RETURN_NOT_OK(rows.status());
        // Batches can share buffers. The collector counts one with the first batch that has it, so that is when it is handed over.
        mcp::results::BufferLedger handed(true);
        for (size_t i = 0; i < rows->batches.size() && !full; ++i) {
          Collector::Counted counted{*rows->account, handed.Add(*rows->batches[i], [&](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, reading.options->pool); })};
          full = !collector.Add(std::move(rows->batches[i]), &counted);
          rows->account->Shrink(counted.bytes);
        }
        if (!full) reading.notes->Add(*rows->notes);  // all of it is in the result
      }
    }
    ARROW_RETURN_NOT_OK(collector.failure());
  }
  return collector.Finish(reading.result);
}

/// A type that holds the values of both, for a column that has type `a` in some files and `b` in others. Null if there is
/// none. All that a CSV file has can be read as text.
std::shared_ptr<arrow::DataType> CommonType(const std::shared_ptr<arrow::DataType>& a, const std::shared_ptr<arrow::DataType>& b, bool csv) {
  if (a->Equals(*b) && !mcp::adbc::SameType(*a, *b)) return nullptr;  // Arrow would take one for the other
  const auto merged = arrow::field("", a)->MergeWith(*arrow::field("", b), arrow::Field::MergeOptions::Permissive());
  if (!merged.ok()) {
    if (csv) return a->id() == arrow::Type::BINARY || b->id() == arrow::Type::BINARY ? arrow::binary() : arrow::utf8();
    // A timestamp holds a date as well. A date would lose the time of day of a timestamp.
    const auto is_local = [](const arrow::DataType& type) {
      return type.id() == arrow::Type::TIMESTAMP && static_cast<const arrow::TimestampType&>(type).timezone().empty();
    };
    return arrow::is_date(a->id()) && is_local(*b) ? b : (arrow::is_date(b->id()) && is_local(*a) ? a : nullptr);
  }
  const auto type = (*merged)->type();
  for (const auto& given : {a, b}) {
    // For whole numbers and decimals Arrow (27.0.0) names a decimal with fewer digits than its own conversion asks for.
    if (!arrow::is_decimal(type->id()) || !arrow::is_integer(given->id())) continue;
    const auto& decimal = static_cast<const arrow::DecimalType&>(*type);
    const int32_t digits = std::min(arrow::MaxDecimalDigitsForInteger(given->id()).ValueOr(0) + decimal.scale(), arrow::Decimal256Type::kMaxPrecision);
    if (digits <= decimal.precision()) continue;
    return digits <= arrow::Decimal128Type::kMaxPrecision ? arrow::decimal128(digits, decimal.scale()) : arrow::decimal256(digits, decimal.scale());
  }
  return type;
}

/// The names that more than one column of a file has, as a list. Arrow (27.0.0) does not scan such files.
std::string RepeatedNames(const arrow::Schema& schema) {
  std::map<std::string, int> count;
  for (const auto& field : schema.fields()) ++count[field->name()];
  std::string names;
  for (const auto& [name, times] : count) {
    if (times > 1) names += (names.empty() ? "'" : ", '") + name + "'";
  }
  return names;
}

/// The schemas of files, asked `at_once` at a time, or why one could not be read. One that is as `first` is that very one.
/// `keep` keeps the footers of Parquet files in memory for the scan.
std::vector<Result<std::shared_ptr<arrow::Schema>>> SchemasOf(const Files& files, const std::shared_ptr<arrow::Schema>& first, size_t at_once, bool keep,
                                                              ScanTurns::Turn* turn, const std::stop_token& stop) {
  std::vector<Result<std::shared_ptr<arrow::Schema>>> schemas(files.size(), Status::Cancelled("The call was cancelled"));
  std::atomic<size_t> next{0};
  const auto work = [&] {
    for (size_t i = next.fetch_add(1); i < files.size() && !stop.stop_requested(); i = next.fetch_add(1)) {
      schemas[i] = files[i]->ReadPhysicalSchema();
      turn->Moved();
      if (schemas[i].ok() && SameColumns(**schemas[i], *first)) schemas[i] = first;
      if (!keep) (void)files[i]->ClearCachedMetadata();
    }
  };
  std::vector<std::jthread> workers;
  try {
    for (size_t i = 1; i < std::min(at_once, files.size()); ++i) workers.emplace_back(work);
  } catch (const std::system_error&) {  // there are no more threads: those there are ask all of them
  }
  work();
  workers.clear();  // which waits for them
  return schemas;
}

/// The columns of a dataset.
struct Columns {
  std::shared_ptr<arrow::Schema> schema;
  std::set<std::string> differ = {};  // the names of those with types in the files that no type holds together
  size_t answered = 0;                // how many of the files say what they have
};

/// The columns of files that need not agree: every one that any of them has, with a type that holds the values of all.
/// `places` are the columns of the directories. They count before ones of the same name in the files.
///
/// On disk every file is asked. On a store that takes requests, so of more than kAskedFiles some are, from the first to the
/// last: a column that was added at some time is in the later ones. `first` is the schema of the first file of the dataset,
/// which need not be one of these.
Result<Columns> ColumnsOf(const Files& files, const std::shared_ptr<arrow::Schema>& first, const arrow::Schema& places, bool csv, bool remote, size_t at_once,
                          ScanTurns::Turn* turn, const std::stop_token& stop) {
  Files asked;
  const size_t count = remote ? std::min(files.size(), kAskedFiles) : files.size();
  for (size_t i = 0; i < count; ++i) asked.push_back(files[count > 1 ? i * (files.size() - 1) / (count - 1) : 0]);

  Columns columns;
  arrow::FieldVector fields = first->fields();
  std::map<std::string, size_t> at;  // where the column of a name is in `fields`
  for (size_t i = 0; i < fields.size(); ++i) at.emplace(fields[i]->name(), i);
  bool complete = files.size() == 1;  // no file lacks a column
  for (const auto& schema : SchemasOf(asked, first, at_once, remote, turn, stop)) {
    if (stop.stop_requested()) return Status::Cancelled("The call was cancelled");
    if (schema.status().IsOutOfMemory()) return schema.status();
    if (!schema.ok() || (*schema != first && !RepeatedNames(**schema).empty())) continue;  // which is said when its turn to be read comes
    ++columns.answered;
    if (*schema == first) continue;
    complete = false;
    for (const auto& field : (*schema)->fields()) {
      const auto [known, is_new] = at.try_emplace(field->name(), fields.size());
      if (is_new) {
        fields.push_back(field);
      } else if (auto& column = fields[known->second]; !mcp::adbc::SameType(*column->type(), *field->type())) {
        if (const auto type = CommonType(column->type(), field->type(), csv)) {
          column = column->WithType(type);
        } else {
          columns.differ.insert(field->name());
        }
      }
    }
  }
  for (const auto& place : places.fields()) {
    const auto [known, is_new] = at.try_emplace(place->name(), fields.size());
    if (is_new) {
      fields.push_back(place);
    } else {
      fields[known->second] = place;
      columns.differ.erase(place->name());
    }
  }
  if (!complete) {  // a column is null in the files that do not have it
    for (auto& field : fields) field = field->WithNullable(true);
  }
  columns.schema = arrow::schema(std::move(fields), first->metadata());
  return columns;
}

/// The name of a file in small letters, without the ending that says how it is compressed, and that ending.
std::pair<std::string, std::string> NameOf(const std::string& path) {
  std::string name = Lower(path), packed;
  for (const char* ending : {".gz", ".bz2", ".lz4", ".zst", ".zstd"}) {
    if (packed.empty() && name.ends_with(ending)) packed = ending;
  }
  name.erase(name.size() - packed.size());
  return {std::move(name), std::move(packed)};
}

/// Has CSV read the way the name of a file says.
void ReadAsNamed(const std::string& path, arrow::dataset::CsvFileFormat* csv) {
  const auto [name, packed] = NameOf(path);
  csv->parse_options.newlines_in_values = true;  // without this, a file is refused when a quoted line break falls on the end of a block
  if (name.ends_with(".tsv")) csv->parse_options.delimiter = '\t';
  if (packed != ".zst") return;
  // Arrow (27.0.0) decompresses the others by itself. It knows this ending as ".zstd" only.
  const auto how = std::make_shared<arrow::dataset::CsvFragmentScanOptions>();
  how->stream_transform_func = [](std::shared_ptr<arrow::io::InputStream> raw) -> Result<std::shared_ptr<arrow::io::InputStream>> {
    ARROW_ASSIGN_OR_RAISE(static const std::shared_ptr<arrow::util::Codec> codec, arrow::util::Codec::Create(arrow::Compression::ZSTD));
    return arrow::io::CompressedInputStream::Make(codec.get(), raw);
  };
  csv->default_fragment_scan_options = how;
}

/// Reads Parquet, Arrow IPC or CSV, from one file or from every file under a prefix, on S3, Azure or disk.
///
/// A prefix is read as one dataset, many files at a time, and its key=value directories become columns. The limits
/// apply to the rows that `filter` keeps. `may_open` is asked about every file before one is opened, if it is set.
/// The second try of a scan that ran out of memory has a turn alone, and reads as little at a time as it can.
Result<Fetched> ScanFiles(std::string uri, std::string_view format_name, const std::vector<std::string>& columns, const RowFilter& filter, Limits limits,
                          const std::stop_token& stop, bool may_descend, const std::function<bool(const std::string&)>& may_open, ScanTurns::Turn* turn) {
  if (uri.starts_with("azure://")) uri.replace(0, 8, "abfss://");  // Arrow knows Azure as abfs:// and abfss://
  const std::string scheme = SchemeOf(uri);
  const bool remote = scheme == "s3" || scheme == "abfs" || scheme == "abfss" || scheme == "gs" || scheme == "gcs";
  const std::string missing = LoadFilesystemFor(scheme);
  // The bytes of a file count against the memory limit, as what is decoded from them does. A call that is cancelled
  // starts no more reads, and neither does one that has the rows it wants.
  arrow::StopSource reads;
  const std::stop_callback on_stop(stop, [&reads] { reads.RequestStop(); });
  const struct Ending {
    arrow::StopSource& reads;
    ~Ending() { reads.RequestStop(); }
  } ending{reads};
  StoreThreads::Pool threads;
  if (remote) ARROW_ASSIGN_OR_RAISE(threads, StoreThreads::Take());
  const arrow::io::IOContext io(BudgetPool::Instance(), remote ? threads.get() : arrow::io::default_io_context().executor(), reads.token());
  std::string path;
  auto opened = arrow::fs::FileSystemFromUriOrPath(uri, io, &path);
  if (!opened.ok()) {
    const std::string& said = opened.status().message();
    if (!missing.empty()) return Status::Invalid(said, " (reading ", scheme, ":// needs Arrow's module for it, ", missing, ")");
    const bool escapes = said.starts_with("Cannot parse URI") || said.starts_with("Unexpected query parameter");
    return Status::Invalid(said, escapes ? ". In a URI a space is %20, a % is %25, a ? in a name is %3F and a / in a key is %2F" : "");
  }
  // Given a path and not a URI, Arrow (27.0.0) opens the filesystem without the context.
  const std::shared_ptr<arrow::fs::FileSystem> filesystem = uri.starts_with('/') ? std::make_shared<arrow::fs::LocalFileSystem>(io) : *opened;

  std::string kind(format_name);
  if (kind.empty()) {
    const std::string name = NameOf(path).first;
    kind = name.ends_with(".csv") || name.ends_with(".tsv") ? "csv" : (name.ends_with(".arrow") || name.ends_with(".arrows") || name.ends_with(".feather") || name.ends_with(".ipc") ? "ipc" : "parquet");
  }
  std::shared_ptr<arrow::dataset::FileFormat> format;
  const auto csv = std::make_shared<arrow::dataset::CsvFileFormat>();
  if (kind == "ipc") {
    format = std::make_shared<ArrowFileOrStream>();
  } else if (kind == "csv") {
    format = csv;
  } else if (kind == "parquet") {
    // A UUID or JSON column of a file that was not written by Arrow says what it is in Parquet's own words. Arrow (27.0.0)
    // reads those as sixteen bytes and as text unless it is asked to know them.
    const auto parquet = std::make_shared<arrow::dataset::ParquetFileFormat>();
    const auto as_written = std::make_shared<arrow::dataset::ParquetFragmentScanOptions>();
    as_written->arrow_reader_properties->set_arrow_extensions_enabled(true);
    parquet->default_fragment_scan_options = as_written;
    format = parquet;
  } else {
    return Status::Invalid("'format' must be parquet, ipc or csv");
  }

  ARROW_ASSIGN_OR_RAISE(const auto info, filesystem->GetFileInfo(path));
  std::shared_ptr<arrow::dataset::DatasetFactory> factory;
  if (info.type() == arrow::fs::FileType::NotFound) {
    return Status::Invalid("There is nothing at that location");
  } else if (info.type() == arrow::fs::FileType::File) {
    ARROW_ASSIGN_OR_RAISE(factory, arrow::dataset::FileSystemDatasetFactory::Make(filesystem, std::vector<arrow::fs::FileInfo>{info}, format, {}));
  } else {
    if (!may_descend) return Status::Invalid("This server only opens the sources it was started with, and scanning this directory needs a recursive grant (a source ending in '/' or a scheme)");
    arrow::fs::FileSelector selector;
    selector.base_dir = path;
    selector.recursive = true;
    arrow::dataset::FileSystemFactoryOptions options;
    arrow::dataset::HivePartitioningFactoryOptions hive;
    hive.null_fallback = "__HIVE_DEFAULT_PARTITION__";  // what the directory of a null is called
    options.partitioning = arrow::dataset::HivePartitioning::MakeFactory(hive);
    options.partition_base_dir = path;
    ARROW_ASSIGN_OR_RAISE(factory, arrow::dataset::FileSystemDatasetFactory::Make(filesystem, selector, format, options));
  }

  // The files, and the columns that their directories stand for. No file has been opened for that.
  ARROW_ASSIGN_OR_RAISE(const auto places, factory->Inspect({.fragments = 0}));
  ARROW_ASSIGN_OR_RAISE(const auto dataset, factory->Finish(places));
  const auto files_with = [&dataset](const arrow::compute::Expression& rows) -> Result<Files> {
    ARROW_ASSIGN_OR_RAISE(auto found, dataset->GetFragments(rows));
    Files files;
    while (true) {
      ARROW_ASSIGN_OR_RAISE(auto file, found.Next());
      if (!file) return files;
      files.push_back(std::static_pointer_cast<arrow::dataset::FileFragment>(std::move(file)));
    }
  };
  ARROW_ASSIGN_OR_RAISE(const auto all, files_with(arrow::compute::literal(true)));
  if (all.empty()) return Status::Invalid("There are no files to read at that location. Files and directories whose names start with . or _ are skipped");
  for (const auto& file : all) {
    if (may_open != nullptr && !may_open(file->source().path())) {
      return Status::Invalid("This server only opens the sources it was started with, and there is a link in this directory that leads out of them: ",
                             std::filesystem::path(file->source().path()).filename().string());
    }
  }
  ReadAsNamed(all.front()->source().path(), csv.get());
  // The first file says what there is, also where the filter leaves nothing of it.
  const auto inspected = all.front()->ReadPhysicalSchema();
  if (!inspected.ok()) return kind == "csv" ? ExplainCsvShape(inspected.status(), *all.front()) : inspected.status();
  const auto& first = *inspected;
  if (const std::string names = RepeatedNames(*first); !names.empty()) {
    return Status::Invalid("A file that has several columns of one name cannot be read here, and in this one that is ", names, ". Rename them where it is made",
                           kind == "parquet" ? OrInSql(*all.front(), "read_parquet") : "");
  }
  // Of the others only those count whose directories can have a row that is wanted.
  RowFilter by_place;
  std::copy_if(filter.begin(), filter.end(), std::back_inserter(by_place), [&](const auto& condition) { return places->GetFieldIndex(condition.first) >= 0; });
  ARROW_ASSIGN_OR_RAISE(const auto place, RowsWanted(by_place, *places));
  ARROW_ASSIGN_OR_RAISE(auto files, files_with(place));
  const size_t at_once = static_cast<size_t>(!remote ? arrow::GetCpuThreadPoolCapacity() : (turn->alone ? kFewFiles : kManyFiles));
  ARROW_ASSIGN_OR_RAISE(const auto known, ColumnsOf(files, first, *places, kind == "csv", remote, at_once, turn, stop));
  std::string remark;
  if (known.answered < files.size()) {
    remark = std::format(" The columns are those of {} of the {} files. One that only others have is left out.", Grouped(static_cast<int64_t>(known.answered)),
                         Grouped(static_cast<int64_t>(files.size())));
  }
  auto schema = known.schema;
  if (schema->num_fields() == 0) return Status::Invalid("The files at that location have no columns");
  for (int i = 0; i < schema->num_fields(); ++i) {
    const auto field = schema->field(i);
    if ((filter.empty() || Selectable(*field->type())) && !HasRunsInside(*field->type())) continue;
    ARROW_ASSIGN_OR_RAISE(schema, schema->SetField(i, field->WithType(mcp::adbc::NormalizedType(field->type(), mcp::adbc::Layouts::kPickable))));
  }
  for (const auto& name : columns) {
    if (const Status there = CheckColumn(*schema, name); !there.ok()) return there.WithMessage(there.message(), remark.empty() ? "" : ".", remark);
  }
  if (!columns.empty()) remark.clear();  // what was asked for is there
  ARROW_ASSIGN_OR_RAISE(const auto wanted, RowsWanted(filter, *schema));
  // Whether every row of these files is wanted: their directories decide about the filter, if there is one.
  const bool every_row = filter.empty() || (by_place.size() == filter.size() && std::all_of(files.begin(), files.end(), [&wanted](const auto& file) {
    const auto left = arrow::compute::SimplifyWithGuarantee(wanted, file->partition_expression());
    return left.ok() && *left == arrow::compute::literal(true);
  }));

  arrow::dataset::ScannerBuilder builder(std::make_shared<arrow::dataset::InMemoryDataset>(schema, arrow::RecordBatchVector{}));
  ARROW_RETURN_NOT_OK(builder.Pool(BudgetPool::Instance()));
  ARROW_RETURN_NOT_OK(builder.UseThreads(false));  // it gets one batch at a time
  ARROW_RETURN_NOT_OK(builder.BatchSize(kBatchRows));
  if (!columns.empty()) ARROW_RETURN_NOT_OK(builder.Project(columns));
  ARROW_RETURN_NOT_OK(builder.Filter(wanted));
  ARROW_ASSIGN_OR_RAISE(const auto options, builder.GetScanOptions());
  std::set<std::string, std::less<>> read(columns.begin(), columns.end());
  for (const auto& condition : filter) read.insert(condition.first);
  if (columns.empty()) {
    for (const auto& field : schema->fields()) read.insert(field->name());
  }
  const bool few = limits.max_rows < kBatchRows;
  const Reading reading{
      .schema = schema,
      .result = Portable(*options->projected_schema),
      .options = options,
      .columns = std::move(read),
      // One row more than is wanted tells whether there are more.
      .batch = {every_row && few ? limits.max_rows + 1 : kBatchRows, std::max<int64_t>(limits.max_bytes / 64, 1)},
      .room = turn->alone ? limits.max_bytes / 16 : BudgetPool::Instance()->for_reading_ahead(),
      .remote = remote,
      .turn = turn,
      .stop = stop,
      .notes = std::make_shared<ScanNotes>(),
  };
  // Where a few rows are wanted, the first pieces have them. Otherwise memory says how many are read side by side.
  const size_t readers = turn->alone || (few && !remote) ? 1 : (!remote ? at_once : (few ? kFewFiles : kManyFiles));
  auto fetched = ReadFiles(reading, std::move(files), limits, readers, every_row);
  if (fetched.status().IsNotImplemented() && !filter.empty()) {
    return Status::Invalid("'filter' does not work on these files, perhaps because a column does not have the same type in all of them (", fetched.status().message(),
                           "). Read them without it.");
  }
  if (fetched.status().IsOutOfMemory() && kind == "ipc") {
    const std::lock_guard lock(reading.notes->mutex);
    // Of a stream nothing can be left out before it is read: a batch of it is one message with all its columns.
    return fetched.status().WithMessage(fetched.status().message(), reading.notes->streams
                                                                        ? " An Arrow stream is read in whole record batches with all their columns, so to ask for less may not help: "
                                                                          "write it with smaller batches, or as an Arrow file or as Parquet, of which only what is wanted is read."
                                                                        : " An Arrow file is read in whole record batches, so fewer rows may not help.");
  }
  ARROW_RETURN_NOT_OK(fetched.status());
  std::string differ;
  for (const auto& name : known.differ) {
    if (reading.columns.contains(name)) differ += std::format("{}'{}' as {}", differ.empty() ? "" : ", ", name, schema->GetFieldByName(name)->type()->ToString());
  }
  if (differ.size() > 500) differ = std::string(detail::StartOf(differ, 497)) + "...";
  if (!differ.empty()) remark += std::format(" These columns do not have the same type in all files, and are read as in the first: {}.", differ);
  if (const std::string& name = first->num_fields() == 1 ? first->field(0)->name() : std::string(); kind == "csv" && name.find_first_of(";|\t") != std::string::npos) {
    remark += " There is one column, and its name looks like several: these values are not separated by commas. A .tsv file is read with tabs" +
              OrInSql(*all.front(), "read_csv") + ".";
  }
  {
    const std::lock_guard lock(reading.notes->mutex);
    // By the name of the file, and with as many of its directories as tell it from every other file of the scan.
    std::vector<std::string> every;
    for (const auto& file : all) every.push_back(file->source().path());
    const auto named = [&every](const std::set<std::string>& paths) {
      const auto end_of = [](const std::string& path, size_t parts) {
        size_t from = path.size();
        for (; parts > 0 && from != std::string::npos && from > 0; --parts) from = path.rfind('/', from - 1);
        return from == std::string::npos || parts > 0 ? path : path.substr(from + 1);
      };
      std::string names;
      for (auto path = paths.begin(); path != paths.end() && std::distance(paths.begin(), path) < 3; ++path) {
        std::string name = *path;
        for (size_t parts = 1; parts < 64; ++parts) {
          const std::string end = end_of(*path, parts);
          if (end == *path || std::ranges::count_if(every, [&](const std::string& other) { return end_of(other, parts) == end; }) <= 1) {
            name = end;
            break;
          }
        }
        names += (names.empty() ? "" : ", ") + name;
      }
      return paths.size() > 3 ? names + std::format(" and {} more", paths.size() - 3) : names;
    };
    if (const auto& cut = reading.notes->cut; !cut.empty()) {
      remark += std::format(" {} no end marker, so {} may have been cut short and lack rows: {}.", cut.size() == 1 ? "An Arrow stream has" : "Some Arrow streams have",
                            cut.size() == 1 ? "it" : "they", named(cut));
    }
    if (const auto& other = reading.notes->other; !other.empty()) {
      remark += std::format(" After the Arrow stream that was read, {} another one with other columns, which was not read: {}.", other.size() == 1 ? "a file has" : "some files have",
                            named(other));
    }
  }
  fetched->remark = std::move(remark);
  return fetched;
}

/// Waits until what scans had asked for that ended early is there, and is let go. A store may never send it, so not for long.
void WaitForLeftovers(const std::stop_token& stop) {
  auto* const files = static_cast<arrow::internal::ThreadPool*>(arrow::io::default_io_context().executor());
  const auto busy = [&] { return files->GetNumTasks() > 0 || arrow::internal::GetCpuThreadPool()->GetNumTasks() > 0 || StoreThreads::Busy(); };
  for (const auto enough = Steady::now() + ScanTurns::kPatience; busy() && Steady::now() < enough && !stop.stop_requested();) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

/// Reads files as ScanFiles does. A scan that runs out of memory next to others is tried once more when it is alone, so that
/// whether it works does not depend on which others are running.
///
/// `turn` is to be kept until the table is a handle. Only then can its memory be had by a scan that needs all there is.
Result<Fetched> ScanStorage(const std::string& uri, std::string_view format_name, const std::vector<std::string>& columns, const RowFilter& filter, Limits limits,
                            const std::stop_token& stop, bool may_descend, const std::function<bool(const std::string&)>& may_open, std::shared_ptr<void>* turn) {
  static ScanTurns turns;
  for (const bool alone : {false, true}) {
    turn->reset();  // that of the first try
    const auto own = turns.Take(alone, stop);
    if (own == nullptr) break;
    *turn = own;
    if (alone) WaitForLeftovers(stop);
    auto fetched = ScanFiles(uri, format_name, columns, filter, limits, stop, may_descend, may_open, own.get());
    if (alone || !fetched.status().IsOutOfMemory()) return fetched;
  }
  return Status::Cancelled("The call was cancelled");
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
  std::vector<std::shared_ptr<const Handle>> named = {};  // the handles that a tool call names, of those that were there when it arrived
  std::string* made = nullptr;  // where to write the id of a handle that the call makes, for whoever throws its answer away
  AnswerRoom* room = nullptr;   // what counts the answer. Every call of a tool has one
  bool modern = false;  // 2026-07-28: every request carries its own protocol envelope
  Offer offer;
  bool pages = false;  // the client shows pages of MCP Apps, and this server has one: see ShowsPages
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

enum class Arg {
  kMissing,
  kGiven,
  kWrong
};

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

/// Whether a client shows the page of this server: the extension of MCP Apps is among its capabilities, and names the type
/// of the page among the types that it shows.
bool ShowsPages(simdjson::simdjson_result<dom::element> capabilities) {
  dom::array types;
  if (capabilities.at_key("extensions").at_key(kUiExt).at_key("mimeTypes").get_array().get(types) != simdjson::SUCCESS) return false;
  for (const dom::element type : types) {
    std::string_view name;
    if (type.get_string().get(name) == simdjson::SUCCESS && name == kPageType) return true;
  }
  return false;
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

/// The tools that answer with a table, and so with the page that shows one.
constexpr std::array<std::string_view, 3> kToolsWithPage = {"query_database", "scan_object_storage", "query_handles"};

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
        "maxRows": {"type": "integer", "minimum": 1, "default": 1000000, "description": "Keep at most this many rows. The answer says when the result was cut. A question is then stopped in the database, and a statement that changes data runs to its end all the same."},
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
    "description": "Reads Parquet, Arrow IPC (files and streams) or CSV into an Arrow table behind a handle: one file, or every file under a prefix as one dataset with the columns of all of them, where key=value directories become columns. Works on Amazon S3 and compatible stores (s3://bucket/prefix), Azure Blob Storage and ADLS Gen2 (abfss://container@account.dfs.core.windows.net/path, or azure://), and local files (file:///path or /path). Name the 'columns' you need, and in 'filter' the values you want: what cannot match is not read. The answer has the schema, the first rows and a handleId.",
    "annotations": {"readOnlyHint": true, "openWorldHint": true},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "additionalProperties": false,
      "required": ["uri"],
      "properties": {
        "uri": {"type": "string", "description": "A file or a prefix. Options go in the query, for example ?region=us-east-1. In a URI, percent-encode spaces, %, #, ? and letters outside ASCII in names. A local path is taken as it is."},
        "format": {"type": "string", "enum": ["parquet", "ipc", "csv"], "description": "Defaults to what the file name says, and to parquet for a prefix. ipc reads Arrow files and Arrow streams (.arrow, .arrows, .feather, .ipc). csv means commas, or tabs in a .tsv file, and a first line with the names."},
        "columns": {"type": "array", "items": {"type": "string"}, "description": "Read only these columns"},
        "filter": {"type": "object", "additionalProperties": {"type": ["string", "number", "boolean", "null", "array"], "items": {"type": ["string", "number", "boolean", "null"]}}, "description": "Keep only the rows where every column named here has the value given for it, or one of a list of values: {\"year\": 2024, \"region\": [\"eu\", \"us\"]}. null stands for a missing value. Dates, times and decimals are text, as an answer shows them: \"2024-01-31\". NaN and infinity, which answers show as null, are \"NaN\", \"inf\" and \"-inf\". key=value directories and parts of Parquet files that cannot have such a row are not read."},
        "maxRows": {"type": "integer", "minimum": 1, "default": 5000000, "description": "Keep at most this many rows. The answer says when the result was cut."},
        "previewRows": {"type": "integer", "minimum": 0, "maximum": 50, "default": 5, "description": "How many rows to show in the answer"}
      }
    }
  },
  {
    "name": "query_handles",
    "title": "Query tables behind handles",
    "description": "Runs SQL over tables that earlier calls left behind handles, and keeps the result behind a new handle. This is how to join, filter or sum up data from different places: get a table from each with query_database or scan_object_storage, then name them here. 'tables' gives each handleId a name, and 'sql' is one DuckDB statement that uses those names: {\"tables\": {\"orders\": \"hdl_...\", \"refunds\": \"hdl_...\"}, \"sql\": \"select region, sum(amount) as total from orders join refunds using (order_id) group by region order by total desc\"}. It reads nothing but those tables: no files and no other database. The handles stay as they are.",
    "annotations": {"readOnlyHint": true, "openWorldHint": false},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "additionalProperties": false,
      "required": ["tables", "sql"],
      "properties": {
        "tables": {"type": "object", "minProperties": 1, "maxProperties": 32, "additionalProperties": {"type": "string"}, "description": "The handleId of each table, under the name that the SQL has for it"},
        "sql": {"type": "string", "description": "One SQL statement in the dialect of DuckDB"},
        "maxRows": {"type": "integer", "minimum": 1, "default": 1000000, "description": "Keep at most this many rows. The answer says when the result was cut."},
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
        "schema": {"type": "string", "description": "The database schema of the table, when it is not the one that SQL finds without it"},
        "catalog": {"type": "string", "description": "The catalog of the table, when it is not the default one"},
        "mode": {"type": "string", "enum": ["create", "append", "replace", "create_append"], "default": "create", "description": "create fails if the table exists. append adds to a table that is there: columns are matched by name, those that the rows do not have get their defaults, and a value that would lose something in the table is refused. replace puts a new table in its place. create_append appends, and makes the table when it is missing."},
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

// The one tool that only a page may call. It is in tools/list for clients that show pages, after the others.
constexpr std::string_view kViewToolListed = R"json(
  {
    "name": "query_table_view",
    "title": "Rows for the table page",
    "description": "What the page of a table calls to page, sort and filter: one SQL statement over tables behind handles, run as query_handles runs it. Answers with the first rows, at most 200, and with how many there are, and keeps nothing. It is for the page: a model calls query_handles.",
    "annotations": {"readOnlyHint": true, "openWorldHint": false},
    "inputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "additionalProperties": false,
      "required": ["tables", "sql"],
      "properties": {
        "tables": {"type": "object", "minProperties": 1, "maxProperties": 32, "additionalProperties": {"type": "string"}, "description": "The handleId of each table, under the name that the SQL has for it"},
        "sql": {"type": "string", "description": "One SQL statement in the dialect of DuckDB"}
      }
    },
    "_meta": {"ui": {"visibility": ["app"]}}
  })json";

constexpr std::string_view kInstructions =
    "Tables stay on this server. query_database and scan_object_storage answer with a schema, a few rows and a handleId; "
    "the rows behind a handle expire after a few minutes. Ask for the columns and rows you need in the SQL itself, "
    "and pass handleId values between tools instead of copying rows: query_handles runs SQL over the tables behind one or "
    "more handles, which joins data from different places, ingest_arrow_handle writes a handle into a "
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

/// The address of the page. It has a hash of the page in it (FNV-1a, 64 bits): a host may keep a page by its address, and
/// would go on showing the page of one version of this server beside the answers of another.
std::string PageUri(std::string_view page) {
  uint64_t hash = 0xCBF29CE484222325ULL;
  for (const char byte : page) hash = (hash ^ static_cast<unsigned char>(byte)) * 0x100000001B3ULL;
  return std::format("ui://mcp-arrow/table-{:016x}.html", hash);
}

/// The tools as a client is told of them that shows pages. Each gets the `_meta.ui` of MCP Apps: those of `with_page` name
/// the page, under both keys that hosts read, and none may be called by a page, which a host has to see to.
/// `tools` is the minified list, whose text stays as it is.
std::string ToolsForPages(std::string_view tools, std::string_view uri, std::span<const std::string_view> with_page) {
  std::vector<std::string_view> names;
  simdjson::dom::parser parser;
  dom::array listed;
  if (parser.parse(tools.data(), tools.size()).get_array().get(listed) == simdjson::SUCCESS) {
    for (const dom::element tool : listed) {
      std::string_view name;
      if (tool.at_key("name").get_string().get(name) == simdjson::SUCCESS) names.push_back(name);
    }
  }
  FastJsonWriter link;
  link.WriteJsonString(uri);
  const std::string quoted = link.Finish();
  std::string out;
  out.reserve(tools.size() + names.size() * (2 * quoted.size() + 96));
  size_t tool = 0;
  int depth = 0;
  for (size_t i = 0; i < tools.size(); ++i) {
    const char c = tools[i];
    if (c == '"') {  // a string goes over as it is: a brace in a description closes nothing
      const size_t start = i;
      for (++i; i < tools.size() && tools[i] != '"'; ++i) i += tools[i] == '\\' ? 1 : 0;
      out.append(tools, start, i - start + 1);
      continue;
    }
    if (c == '{' || c == '[') ++depth;
    if (c == '}' || c == ']') --depth;
    if (c == '}' && depth == 1 && tool < names.size()) {  // the end of one tool
      const bool has_page = std::find(with_page.begin(), with_page.end(), names[tool++]) != with_page.end();
      out += has_page ? std::format(",\"_meta\":{{\"ui\":{{\"resourceUri\":{0},\"visibility\":[\"model\"]}},\"ui/resourceUri\":{0}}}", quoted)
                      : std::string(",\"_meta\":{\"ui\":{\"visibility\":[\"model\"]}}");
    }
    out += c;
  }
  return out;
}

/// Adds row `row` of `batch`, as the list of its values, to `cells`: a list of such rows that is still open, for a page.
/// False, and nothing is added, if that would take `cells` past options.max_bytes.
Result<bool> AddPageRow(const arrow::RecordBatch& batch, int64_t row, FastJsonWriter& cells, const JsonValueOptions& options) {
  const size_t before = cells.size();
  cells.WriteByte(before == 0 ? '[' : ',');
  for (int column = 0; column < batch.num_columns(); ++column) {
    cells.WriteByte(column == 0 ? '[' : ',');
    const Status cell = WriteJsonValue(*batch.column(column), row, cells, options);
    if (cell.IsCapacityError()) {
      cells.Truncate(before);
      return false;
    }
    ARROW_RETURN_NOT_OK(cell);
  }
  cells.WriteByte(']');
  if (cells.size() <= options.max_bytes) return true;  // a number is written without a look at the size
  cells.Truncate(before);
  return false;
}

/// `tool` added at the end of the list `tools`.
std::string WithTool(std::string tools, std::string_view tool) {
  tools.pop_back();  // the bracket that ends the list
  return tools + "," + std::string(tool) + "]";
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
        page_uri_(PageUri(kTablePage)),
        tools_for_pages_(WithTool(ToolsForPages(tools_, page_uri_, kToolsWithPage), Minified(kViewToolListed))),
        arguments_(ArgumentsOf(tools_for_pages_)) {}

  /// Whether answering this message can take long. Those run on a worker; the rest are answered in turn.
  /// A tools/call without an id that can be answered does not run: Dispatch turns it down at once, or ignores a notification.
  static bool IsToolCall(const Message& message) {
    std::string_view method;
    dom::element id;
    return message.ok && message.doc.is_object() && message.doc.at_key("method").get_string().get(method) == simdjson::SUCCESS && method == "tools/call" &&
           message.doc.at_key("id").get(id) == simdjson::SUCCESS && (id.is_string() || id.is_int64() || id.is_uint64());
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
    if (!message.ok || !message.doc.is_object() || message.doc.at_key("id").get(id) != simdjson::SUCCESS ||
        (!id.is_string() && !id.is_int64() && !id.is_uint64())) {
      return {};
    }
    return simdjson::minify(id);
  }

  /// The handles that a tool call names, of those that this server has. Taken when the call arrives and kept for as long as it
  /// lasts: it may wait for its turn until the lease has ended, and a release that was sent after it is answered before.
  std::vector<std::shared_ptr<const Handle>> Named(const Message& message) const {
    std::vector<std::shared_ptr<const Handle>> named;
    if (!message.ok) return named;
    const auto add = [&](simdjson::simdjson_result<dom::element> given) {
      std::string_view id;
      if (given.get_string().get(id) != simdjson::SUCCESS) return;
      if (auto handle = store_->Find(id)) named.push_back(std::move(handle));
    };
    const auto arguments = message.doc.at_key("params").at_key("arguments");
    add(arguments.at_key("handleId"));
    dom::object tables;
    if (arguments.at_key("tables").get_object().get(tables) == simdjson::SUCCESS) {
      for (const auto table : tables) {
        if (named.size() > kMostTables) break;
        add(dom::element(table.value));
      }
    }
    return named;
  }

  /// Whether this is a batch that the client may send, and the messages in it. Dispatch answers those one by one, and
  /// refuses every other array.
  bool IsBatch(const Message& message, dom::array* parts) const {
    return batches_ && message.ok && message.doc.get_array().get(*parts) == simdjson::SUCCESS && parts->size() > 0;
  }

  /// The response to one message, as one line of JSON. Empty when the message needs no answer.
  /// Lets go of a handle that no client was told of.
  void Forget(const std::string& id) { (void)store_->Release({id}); }

  /// The handle with this id, which no one drops to make room for as long as it is used.
  std::shared_ptr<const Handle> Use(const std::string& id) const { return store_->Find(id); }

  std::string Dispatch(const Message& message, std::stop_token stop = {}, std::vector<std::shared_ptr<const Handle>> named = {}, std::string* made = nullptr, AnswerRoom* room = nullptr) {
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
    call.made = made;
    call.room = room;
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
      call.pages = Offered(ShowsPages(meta.at_key(kClientCapabilitiesKey)));
    }
    if (has_meta) {
      if (Offer offer = OfferIn(meta.at_key(kExt)); offer.present) call.offer = std::move(offer);
      call.has_inputs = Has(meta.at_key(kInputsMeta), &call.inputs) && call.inputs.is_object();
    }
    if (!call.modern) {
      const std::lock_guard lock(mutex_);  // a 2025 client says what it can do once, in `initialize`
      if (!call.offer.present) call.offer = handshake_offer_;
      call.pages = Offered(handshake_pages_);
    }

    if (method == "server/discover") return Discover(call);
    if (method == "initialize" && message.batch) return Error(call.id, kInvalidRequest, "initialize cannot be part of a batch");
    if (method == "initialize") return Initialize(call, has_params ? &params : nullptr);
    if (method == "ping") return End(Begin(call), call);
    if (method == "tools/list") return ToolsList(call);
    if (const bool page = config_.table_view != TableView::kNone; page && method == "resources/list") {
      return ResourcesList(call);
    } else if (page && method == "resources/templates/list") {
      return ResourceTemplatesList(call);
    } else if (page && method == "resources/read") {
      return ResourcesRead(call, has_params ? &params : nullptr);
    }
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

  /// `pages`: the client shows pages, and is told that this server has resources, which is where its page is.
  void WriteCapabilities(FastJsonWriter& w, bool pages) const {
    w.WriteRaw("{\"tools\":{\"listChanged\":false},");
    if (pages) w.WriteRaw("\"resources\":{\"listChanged\":false},");
    w.WriteRaw("\"extensions\":{");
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
    WriteCapabilities(w, call.pages);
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
    bool pages = false;
    {
      Offer offer = params != nullptr ? OfferIn(params->at_key("capabilities").at_key("extensions").at_key(kExt)) : Offer{};
      const bool shows = params != nullptr && ShowsPages(params->at_key("capabilities"));
      const std::lock_guard lock(mutex_);
      if (params != nullptr) {
        handshake_offer_ = std::move(offer);
        handshake_pages_ = shows;
      }
      pages = Offered(handshake_pages_);  // what the requests that follow are answered by
    }
    Call legacy = call;
    legacy.modern = false;
    FastJsonWriter w = Begin(legacy, 1024);
    w.WriteRaw(",\"protocolVersion\":");
    w.WriteJsonString(version);
    w.WriteRaw(",\"capabilities\":");
    WriteCapabilities(w, pages);
    w.WriteRaw(",\"serverInfo\":{\"name\":");
    w.WriteJsonString(kServerName);
    w.WriteRaw(",\"version\":");
    w.WriteJsonString(kServerVersion);
    w.WriteRaw("},\"instructions\":");
    w.WriteJsonString(kInstructions);
    return End(std::move(w), legacy);
  }

  /// Whether a client is given what is there for a page: --table-view decides, and `shows` is whether the client says
  /// that it shows such pages.
  bool Offered(bool shows) const {
    return config_.table_view == TableView::kAll || (config_.table_view == TableView::kDeclared && shows);
  }

  std::string ToolsList(const Call& call) const {
    const std::string& tools = call.pages ? tools_for_pages_ : tools_;
    FastJsonWriter w = Begin(call, tools.size() + 256);
    w.WriteRaw(",\"tools\":");
    w.WriteRaw(tools);
    if (call.modern) w.WriteRaw(",\"ttlMs\":300000,\"cacheScope\":\"public\"");
    return End(std::move(w), call);
  }

  // ------------------------------------------------------------------------------------------ the page

  // The three requests for resources answer every client, and not only one that said that it shows pages: a host of
  // 2026-07-28 says with each request what matters for that request, and may say nothing of pages when it asks for one.

  /// resources/list: the page, which is the one resource that this server has.
  std::string ResourcesList(const Call& call) const {
    FastJsonWriter w = Begin(call, 1024);
    w.WriteRaw(",\"resources\":[{\"uri\":");
    w.WriteJsonString(page_uri_);
    w.WriteRaw(",\"name\":\"table\",\"title\":\"A result as a table\",\"description\":");
    w.WriteJsonString(
        "The page that a host of MCP Apps shows beside a result of query_database, scan_object_storage or query_handles: the rows of the "
        "answer as a table. It is no data, and it says nothing to a model.");
    w.WriteRaw(",\"mimeType\":");
    w.WriteJsonString(kPageType);
    w.WriteRaw(",\"annotations\":{\"audience\":[\"user\"]}}]");
    if (call.modern) w.WriteRaw(",\"ttlMs\":300000,\"cacheScope\":\"public\"");
    return End(std::move(w), call);
  }

  /// resources/templates/list: there is none. A client that was told of resources may ask.
  static std::string ResourceTemplatesList(const Call& call) {
    FastJsonWriter w = Begin(call);
    w.WriteRaw(",\"resourceTemplates\":[]");
    if (call.modern) w.WriteRaw(",\"ttlMs\":300000,\"cacheScope\":\"public\"");
    return End(std::move(w), call);
  }

  /// resources/read: the page as it is in the repository, with nothing that asks the host for a domain or a permission.
  std::string ResourcesRead(const Call& call, const dom::element* params) const {
    std::string_view uri;
    if (params == nullptr || params->at_key("uri").get_string().get(uri) != simdjson::SUCCESS) {
      return Error(call.id, kInvalidParams, "uri must be the address of a resource, as resources/list gives it");
    }
    if (uri != page_uri_) {
      const std::string named = uri.size() > 200 ? std::string(detail::StartOf(uri, 197)) + "..." : std::string(uri);
      return Error(call.id, call.modern ? kInvalidParams : kResourceNotFound, std::format("There is no resource {}. resources/list has the one that there is.", named));
    }
    FastJsonWriter w = Begin(call, kTablePage.size() + kTablePage.size() / 8 + 512);
    w.WriteRaw(",\"contents\":[{\"uri\":");
    w.WriteJsonString(page_uri_);
    w.WriteRaw(",\"mimeType\":");
    w.WriteJsonString(kPageType);
    w.WriteRaw(",\"text\":");
    w.WriteJsonString(kTablePage);
    w.WriteRaw("}]");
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
    if (tool == arguments_.end() || (name == kViewTool && !call.pages)) return Error(call.id, kInvalidParams, std::format("Unknown tool: {}", name));
    if (!has_args) return ToolError(call, "This tool needs arguments");
    if (HasNul(args)) return ToolError(call, "The arguments have a NUL character in a text. No name and no statement can have one");
    // What a call took and did not keep is free when it ends: what it read ahead, and the memory of a database that ran in this process.
    const struct Ended {
      ~Ended() { Trimmer::Instance().Freed(); }
    } ended;
    // Nothing a tool does may take the server down: a C++ exception here becomes an answer.
    try {
      if (const auto wrong = UnknownArgument(tool->first, tool->second, given)) return ToolError(call, *wrong);
      if (name == "query_database") return QueryDatabase(call, args);
      if (name == "scan_object_storage") return ScanObjectStorage(call, args);
      if (name == "query_handles") return QueryHandles(call, args);
      if (name == kViewTool) return QueryHandles(call, args, /*view=*/true);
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
  [[nodiscard]] Status CheckSource(std::string_view uri, bool descendants = false) const {
    if (config_.everything || ((!descendants || uri.ends_with('/') || IsScheme(uri)) &&
                               std::find(config_.allow.begin(), config_.allow.end(), uri) != config_.allow.end())) return Status::OK();
    if (config_.allow.empty()) {
      // Nobody has said what this server is for. A database in memory is gone with its call, and SQL there is kept
      // from files (see TargetFor and CheckSql), so that much is always open: under these names and no others. A name
      // with parameters in it, or one that SQLite reads in a way of its own, has to be listed like any other.
      if (mcp::adbc::OneOf(uri, {"sqlite://", "sqlite://:memory:", "duckdb://", "duckdb://:memory:"})) return Status::OK();
      return Status::Invalid("This server was started without a list of sources it may open, so it only opens databases in memory (sqlite:// and duckdb://). ",
                             "Whoever starts it names the others with --allow");
    }
    // An allowed prefix must not be left through "..", in either spelling.
    const std::string lower = Lower(uri);
    if (lower.find("..") != std::string::npos || lower.find("%2e") != std::string::npos || lower.find("%2f") != std::string::npos ||
        lower.find("%5c") != std::string::npos || lower.find('\\') != std::string::npos) {
      return Status::Invalid("This server only opens the sources it was started with, and this one is not written plainly enough to check");
    }
    Status refused = Status::Invalid("This server was started with a list of sources it may open, and this is not one of them");
    const std::string scheme = SchemeOf(uri), place = PlaceOf(uri);
    const auto parameters = ParametersOf(uri);
    for (const std::string_view allowed : config_.allow) {
      if (IsScheme(allowed)) {
        if (uri.starts_with(allowed) || (allowed.starts_with("file:") && uri.starts_with('/'))) return Status::OK();
        continue;
      }
      const std::string root = PlaceOf(allowed);
      if (!allowed.ends_with('/')) {  // this source and no other, but it can be written in more than one way
        if (descendants) continue;
        // with nothing in it but what stays in that source, as "access_mode=read_only" does
        const bool stays = std::all_of(parameters.begin(), parameters.end(), [&](const auto& parameter) { return StaysInSource(parameter.first) || SignsIn(scheme, parameter.first); });
        if (place == root && stays && ParametersOf(allowed).empty()) return Status::OK();
        continue;
      }
      if (place != root && !place.starts_with(root + "/")) continue;
      // Nor through a parameter that names another server, as "host" and "endpoint_override" do.
      const auto leaves = std::find_if(parameters.begin(), parameters.end(), [&scheme](const auto& parameter) {
        return !StaysInSource(parameter.first) && !SignsIn(scheme, parameter.first);
      });
      if (leaves != parameters.end()) {
        refused = Status::Invalid("This server only opens the sources it was started with, and '", leaves->first, "' in the URI could ",
                                  IsAboutTls(leaves->first) ? "make the connection less secure" : "lead to another one, for all it knows");
        continue;
      }
      // Nor through a link.
      const auto path = LocalPath(uri), directory = LocalPath(allowed);
      if (!path || !directory || Inside(*directory, *path)) return Status::OK();
      refused = Status::Invalid("This server only opens the sources it was started with, and a link on this path leads out of them");
    }
    return refused;
  }

  /// Whether a file is in one of the local directories that tools may read.
  [[nodiscard]] bool Listed(const std::string& path) const {
    return std::any_of(config_.allow.begin(), config_.allow.end(), [&](const std::string& allowed) {
      if (IsScheme(allowed)) return allowed.starts_with("file:");
      const std::string scheme = SchemeOf(allowed);
      return allowed.ends_with('/') && (scheme.empty() || scheme == "file") && Inside(*LocalPath(allowed), path);
    });
  }

  /// What went wrong, with more about it when a database in this process says that it is out of memory. The limit is this
  /// server's, and what helps is to ask for less. DuckDB goes on for lines about settings that are refused here.
  [[nodiscard]] static std::string WithEngineHint(std::string_view uri, const mcp::adbc::Target& target, std::string said,
                                                  std::string_view most = "as much as one result may have (--max-result-bytes)") {
    size_t full = said.find("Out of Memory Error");
    for (const char* words : {"could not allocate block of size", "failed to allocate data of size", "failed to pin block of size"}) full = std::min(full, said.find(words));  // while it writes rows into a table
    if ((target.share != nullptr || !target.profile.empty()) && full != std::string::npos) {
      if (target.own_limits != nullptr && *target.own_limits) return said;  // it is not this server's limit
      const int64_t bytes = target.granted != nullptr ? target.granted->load() : target.engine_bytes;  // 0 if another call has opened the database
      return said.substr(0, said.find('\n', full)) +
             std::format(
                 ". This server gave DuckDB {} for this call: {}, less while other calls need memory, and 64 MB at least. "
                 "It has no directory for temporary files. A statement that sorts, groups or joins fewer rows at a time needs less.",
                 bytes > 0 ? HumanBytes(bytes) : "a share of its memory", most);
    }
    if (SchemeOf(uri) == "sqlite" && said.find("out of memory") != std::string::npos) {
      return said + std::format(". This server gives SQLite {} for all that it does at one time. A database in memory counts as a whole: put less into it, or use a file",
                                HumanBytes(target.engine_bytes));
    }
    return said;
  }

  /// Keeps the SQL of a DuckDB from everything outside its database. DuckDB (2.0.1) still lets a database write its own
  /// log beside itself. Of one in memory, which is named ":memory:", that is ":memory:.wal", with ".checkpoint" and
  /// ".recovery", in the directory that this process was started in: files that a statement could write with COPY and
  /// that a later call could read. Such a database needs no file at all, so it gets no file system.
  static void KeepInside(mcp::adbc::Target& target) {
    target.options.emplace_back("enable_external_access", "false");
    target.no_files = target.in_memory;
  }

  /// The database that `uri` names, as this server may open it.
  Result<mcp::adbc::Target> TargetFor(std::string_view uri) {
    ARROW_RETURN_NOT_OK(CheckSource(uri));
    ARROW_ASSIGN_OR_RAISE(auto target, mcp::adbc::ResolveTarget(uri));
    // SQL in DuckDB reads and writes other files, and loads extensions from the network. Unless every source is
    // open, what is not on the list is not for a statement to open.
    if (!config_.everything && SchemeOf(uri) == "duckdb") KeepInside(target);
    // SQLite and DuckDB run in this process. DuckDB would take four fifths of the memory of this machine, and then write
    // what does not fit to a directory .tmp where this process was started. Neither is for it to decide: it has its share,
    // and no directory. What does not fit then fails, and DuckDB says so. SQLite has one limit for all its connections,
    // which can only be lowered, so it is the same each time. It is in what is set aside for the process itself.
    target.engine_bytes = target.profile.empty() ? Engines::kLeast : 0;
    const bool duckdb = SchemeOf(uri) == "duckdb";
    if (!target.profile.empty()) {
      target.granted = std::make_shared<std::atomic<int64_t>>(0);
      target.own_limits = std::make_shared<std::atomic<bool>>(false);
      target.reserve_engine = [this, granted = target.granted, most = config_.max_result_bytes](std::string_view file) -> Result<std::pair<int64_t, std::shared_ptr<const void>>> {
        ARROW_ASSIGN_OR_RAISE(auto share, engines_.Take(std::string(file), most));
        *granted = share->bytes;
        return std::pair<int64_t, std::shared_ptr<const void>>(share->bytes, share);
      };
    }
    if (duckdb) target.options.emplace_back("temp_directory", "");
    return target;
  }

  /// Sets memory aside for the database that `uri` names, if that runs in this process and takes much. Handles may go for
  /// that, so it comes after all that can be wrong with a call, and after the handle that the call is about has been found.
  Status SetAside(std::string_view uri, mcp::adbc::Target& target, std::optional<int64_t> most = std::nullopt) {
    if (SchemeOf(uri) != "duckdb") return Status::OK();
    ARROW_ASSIGN_OR_RAISE(auto share, engines_.Take(target.file, most.value_or(config_.max_result_bytes)));
    target.engine_bytes = share->bytes;
    target.share = std::move(share);
    target.options.emplace_back("memory_limit", mcp::adbc::DuckDbMemory(target.engine_bytes));
    return Status::OK();
  }

  /// Whether a statement stays in the file that it is for. SQLite opens others with ATTACH and VACUUM INTO, and has no
  /// setting against that. So unless every source is open, only a statement whose first word is known to do nothing of the kind is
  /// let through, and not everything but those two: SQLite may read a text in another way than this program does.
  [[nodiscard]] Status CheckSql(std::string_view uri, std::string_view sql) const {
    if (config_.everything || SchemeOf(uri) != "sqlite") return Status::OK();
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

  /// Refuses SQL that changes what a database in this process may take. DuckDB's own error says to do that when its memory
  /// is full, and then the limit of this server would be none, or the rows would go to disk. SQLite has one limit for this
  /// process, and a statement can lower it for every call to come.
  [[nodiscard]] static Status CheckMemory(mcp::adbc::Dialect dialect, std::string_view sql) {
    if (!mcp::adbc::ChangesMemory(dialect, sql)) return Status::OK();
    if (dialect == mcp::adbc::Dialect::kSqlite) return Status::Invalid("How much memory SQLite may take here is for this server to say");
    return Status::Invalid("How much memory DuckDB may take here, and that it writes nothing to a temporary directory, is for this server to say (--max-result-bytes). ",
                           "A statement that sorts, groups or joins fewer rows at a time needs less");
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

    // Before memory is set aside for it, and handles go for that.
    if (const Status allowed = CheckMemory(mcp::adbc::DialectOf(SchemeOf(uri)), sql); !allowed.ok()) return ToolError(call, allowed.message());
    auto target = TargetFor(uri);
    if (!target.ok()) return ToolError(call, target.status().message());
    if (const Status allowed = CheckSql(uri, sql); !allowed.ok()) return ToolError(call, allowed.message());
    if (const Status room = SetAside(uri, *target); !room.ok()) return ToolError(call, room.message());
    target->check_dialect = [sql = std::string(sql)](mcp::adbc::Dialect dialect) { return CheckMemory(dialect, sql); };  // a profile may lead to either
    auto fetched = ExecuteSql(*target, std::string(sql), {max_rows, config_.max_result_bytes}, call.stop);
    if (!fetched.ok()) {
      std::string said = WithEngineHint(uri, *target, Redact(fetched.status().message(), uri) + DriverHint(fetched.status().message()));
      // DuckDB runs them one by one. Whoever asks for less has to know that, or they would be run a second time.
      const bool memory = fetched.status().IsOutOfMemory() || said.find("Out of Memory Error") != std::string::npos;
      if (memory && mcp::adbc::ChangesBeforeTheLast(sql)) said += " Statements before the last one may have run, and what they changed stays: look before you send them again.";
      return ToolError(call, said);
    }

    target->share.reset();  // the database is closed, and the rows may need the memory
    std::string remark = fetched->remark;
    if (subject_template || context || has_type == Arg::kGiven || has_layout == Arg::kGiven) {
      // The statement has run, and may have changed the database: a description that does not fit its result is
      // no reason to call it failed. The table is then held without one, and the answer says why.
      const bool quads = has_layout == Arg::kGiven && layout == kLayoutRdfQuads;
      if (const Status fits = Describes(*fetched->schema, quads, subject_template, type, context); !fits.ok()) {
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
        if (subject_template && subject_template->variables().empty() && fetched->rows > 1) {
          remark += " jsonldSubjectTemplate names no column, so all rows are about one thing. With a column in it, such as {id}, each is about its own.";
        }
      }
    }
    return Answer(call, uri, std::move(*fetched), preview_rows, max_rows, remark);
  }

  /// The fields with names that DuckDB can tell apart: to it "ID" and "id" are one name, and a table has each name once. Nothing if they are as they should be.
  static std::shared_ptr<arrow::Schema> WithDistinctNames(const arrow::Schema& schema) {
    std::set<std::string> all, taken;
    for (const auto& field : schema.fields()) all.insert(Lower(field->name()));
    if (std::ssize(all) == schema.num_fields()) return nullptr;
    arrow::FieldVector fields;
    for (const auto& field : schema.fields()) {
      std::string name = field->name();
      for (int n = 2; !taken.insert(Lower(name)).second;) {
        do name = std::format("{}_{}", field->name(), n++);
        while (all.contains(Lower(name)));
      }
      fields.push_back(field->WithName(name));
    }
    return arrow::schema(std::move(fields), schema.metadata());
  }

  /// A column of numerics that PostgreSQL's driver gave as text, and what it is in the DuckDB of query_handles: a decimal
  /// with these digits, or the text that it is, with the reason.
  ///
  /// A numeric without declared digits has no Arrow type, so it comes as text, and as text 10 is before 2: a MIN or an ORDER
  /// BY over it would be wrong without a word. What PostgreSQL adds up or averages is such a numeric.
  struct Numeric {
    int column = 0;
    int32_t whole = 0, scale = 0;  // digits before and after the point: of its values, or as its table declares them
    bool declared = false;  // then it is what the table says, and is not given up for another column
    std::string text = {};  // why it stays text, if it does

    [[nodiscard]] int32_t precision() const { return std::max(1, whole + scale); }
    [[nodiscard]] std::shared_ptr<arrow::DataType> type() const { return arrow::decimal128(precision(), scale); }
  };

  /// The text of a column that the driver gave as text, or as text under a type of its own that says what PostgreSQL calls it.
  static std::shared_ptr<arrow::Array> TextOf(const arrow::Array& column) {
    return column.type_id() == arrow::Type::EXTENSION ? static_cast<const arrow::ExtensionArray&>(column).storage() : arrow::MakeArray(column.data());
  }

  static bool IsNumericText(const arrow::Field& field) {
    const auto& stored = field.type()->id() == arrow::Type::EXTENSION ? static_cast<const arrow::ExtensionType&>(*field.type()).storage_type() : field.type();
    return stored->id() == arrow::Type::STRING && mcp::adbc::detail::FieldMetadata(field, "ADBC:postgresql:typname") == "numeric";
  }

  /// What the numerics of a table are to be. Every value is looked at, whatever the table declares: PostgreSQL has NaN in
  /// a numeric(12, 2) as well, and what a file says of its columns need not be so. A column becomes the decimal that was
  /// declared if its values fit that, and the narrowest one that holds them otherwise. A wider one, with digits to
  /// spare, would have no room left for a product or a sum.
  static std::vector<Numeric> NumericsOf(const Handle& table) {
    std::vector<Numeric> found;
    for (int c = 0; c < table.schema->num_fields(); ++c) {
      const auto& field = table.schema->field(c);
      if (!IsNumericText(*field)) continue;
      Numeric numeric{.column = c};
      bool numbers = true;
      for (size_t b = 0; b < table.batches.size() && numbers; ++b) {
        const auto column = TextOf(*table.batches[b]->column(c));
        const auto& texts = static_cast<const arrow::StringArray&>(*column);
        for (int64_t i = 0; i < texts.length() && numbers; ++i) {
          if (texts.IsNull(i)) continue;
          std::string_view digits = texts.GetView(i);
          if (digits.starts_with('-')) digits.remove_prefix(1);
          const size_t point = std::min(digits.find('.'), digits.size());
          const std::string_view before = digits.substr(0, point), after = digits.substr(std::min(point + 1, digits.size()));
          const auto all_digits = [](std::string_view text) { return std::ranges::all_of(text, [](char d) { return d >= '0' && d <= '9'; }); };
          numbers = !before.empty() && all_digits(before) && all_digits(after) && (point == digits.size() || !after.empty());
          // A number of any length is a number: what no decimal holds is said to be that, and not to be NaN.
          numeric.whole = std::max(numeric.whole, before == "0" ? 0 : static_cast<int32_t>(std::min<size_t>(before.size(), 1000)));
          numeric.scale = std::max(numeric.scale, static_cast<int32_t>(std::min<size_t>(after.size(), 1000)));
        }
      }
      const auto limits = mcp::adbc::detail::NumericLimits(mcp::adbc::detail::ModifierOf(*field));
      if (!numbers) {
        numeric.text = "it has a value that is no number, as NaN is";
      } else if (limits && limits->first <= arrow::Decimal128Type::kMaxPrecision && limits->second >= 0 && limits->second <= limits->first &&
                 numeric.whole <= limits->first - limits->second && numeric.scale <= limits->second) {
        numeric.whole = limits->first - limits->second;
        numeric.scale = limits->second;
        numeric.declared = true;
      } else if (numeric.whole + numeric.scale > arrow::Decimal128Type::kMaxPrecision) {
        numeric.text = "it has more digits than a decimal holds";
      }
      found.push_back(std::move(numeric));
    }
    return found;
  }

  /// The digits before and after the point of the widest decimals that a table has without anything done here: columns
  /// that are decimals, and those that the load makes of numerics that were declared, in a table of another server.
  static void DecimalsOf(const arrow::Schema& schema, bool local, int32_t* whole, int32_t* scale) {
    for (const auto& field : schema.fields()) {
      if (local && IsNumericText(*field)) continue;  // NumericsOf has those
      const auto made = mcp::adbc::detail::NumericType(*field, mcp::adbc::Dialect::kDuckDb);
      const auto& type = made != nullptr ? made : field->type();
      if (!arrow::is_decimal(type->id())) continue;
      const auto& decimal = static_cast<const arrow::DecimalType&>(*type);
      if (decimal.precision() > arrow::Decimal128Type::kMaxPrecision || decimal.scale() < 0 || decimal.scale() > decimal.precision()) continue;  // no decimal in DuckDB
      *whole = std::max(*whole, decimal.precision() - decimal.scale());
      *scale = std::max(*scale, decimal.scale());
    }
  }

  /// Two decimals that meet in a UNION, an IN or a COALESCE get one type that holds both. Where that takes more digits
  /// than a decimal has, DuckDB (2.0.1) drops digits after the point and says nothing. (A whole number that does not fit
  /// beside a decimal is refused, which is no harm.) So the decimal columns of all tables of a call fit one decimal
  /// together. Those that are decimals anyway, with `whole` and `scale` digits at most, and those that were declared
  /// stay what they are. The ones that are made here from values give way, and stay text: those with the most digits
  /// before the point, or those with the most after it, whichever leaves the rest closer to fitting.
  static void KeepApart(std::vector<std::vector<Numeric>>* tables, int32_t whole, int32_t scale) {
    for (const auto& table : *tables) {
      for (const auto& numeric : table) {
        if (!numeric.declared || !numeric.text.empty()) continue;
        whole = std::max(whole, numeric.whole);
        scale = std::max(scale, numeric.scale);
      }
    }
    for (;;) {
      std::vector<Numeric*> made;
      for (auto& table : *tables) {
        for (auto& numeric : table) {
          if (!numeric.declared && numeric.text.empty()) made.push_back(&numeric);
        }
      }
      // What they need together, with those left out for which `out` says so.
      const auto together = [&](const auto& out) {
        int32_t most_whole = whole, most_scale = scale;
        for (const Numeric* numeric : made) {
          if (out(*numeric)) continue;
          most_whole = std::max(most_whole, numeric->whole);
          most_scale = std::max(most_scale, numeric->scale);
        }
        return std::pair(most_whole, most_scale);
      };
      const auto [most_whole, most_scale] = together([](const Numeric&) { return false; });
      if (most_whole + most_scale <= arrow::Decimal128Type::kMaxPrecision) return;
      const auto widest = [&](const Numeric& numeric) { return numeric.whole == most_whole && most_whole > whole; };
      const auto finest = [&](const Numeric& numeric) { return numeric.scale == most_scale && most_scale > scale; };
      const bool any_widest = std::ranges::any_of(made, [&](const Numeric* numeric) { return widest(*numeric); });
      const bool any_finest = std::ranges::any_of(made, [&](const Numeric* numeric) { return finest(*numeric); });
      if (!any_widest && !any_finest) return;  // what is left is what it is
      const auto [a, b] = together(widest);
      const auto [c, d] = together(finest);
      const bool give_widest = any_widest && (!any_finest || a + b <= c + d);
      for (Numeric* numeric : made) {
        if (give_widest ? widest(*numeric) : finest(*numeric)) numeric->text = "with the other decimals here it has more digits than one decimal holds";
      }
    }
  }

  /// The batches of a table with its numerics as NumericsOf says: each is made when it is asked for, so that there is one
  /// of them at a time beside the table. A column that stays text is the text alone, without what says that it is a
  /// numeric: the load would make the declared decimal of it, and fail on the first NaN.
  class WithNumbers final : public arrow::RecordBatchReader {
   public:
    WithNumbers(const Handle& table, std::vector<Numeric> numerics) : batches_(table.batches), numerics_(std::move(numerics)) {
      arrow::FieldVector fields = table.schema->fields();
      for (const auto& numeric : numerics_) {
        const auto& field = fields[static_cast<size_t>(numeric.column)];
        fields[static_cast<size_t>(numeric.column)] = arrow::field(field->name(), numeric.text.empty() ? numeric.type() : arrow::utf8(), field->nullable());
      }
      schema_ = arrow::schema(std::move(fields), table.schema->metadata());
    }

    std::shared_ptr<arrow::Schema> schema() const override { return schema_; }

    Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
      out->reset();
      if (next_ == batches_.size()) return Status::OK();
      const auto batch = std::exchange(batches_[next_++], nullptr);
      arrow::ArrayVector columns = batch->columns();
      for (const auto& numeric : numerics_) {
        auto& column = columns[static_cast<size_t>(numeric.column)];
        column = TextOf(*column);
        if (numeric.text.empty()) ARROW_ASSIGN_OR_RAISE(column, arrow::compute::Cast(*column, numeric.type(), arrow::compute::CastOptions::Safe(), &context_));
      }
      *out = arrow::RecordBatch::Make(schema_, batch->num_rows(), std::move(columns));
      return Status::OK();
    }

   private:
    BatchVector batches_;
    std::vector<Numeric> numerics_;
    std::shared_ptr<arrow::Schema> schema_;
    size_t next_ = 0;
    arrow::compute::ExecContext context_{BudgetPool::Instance()};
  };

  /// The batches of a reader under other names for their columns, each when it is asked for.
  class Renamed final : public arrow::RecordBatchReader {
   public:
    Renamed(std::shared_ptr<arrow::RecordBatchReader> from, std::shared_ptr<arrow::Schema> schema) : from_(std::move(from)), schema_(std::move(schema)) {}

    std::shared_ptr<arrow::Schema> schema() const override { return schema_; }

    Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
      ARROW_RETURN_NOT_OK(from_->ReadNext(out));
      if (*out != nullptr) *out = arrow::RecordBatch::Make(schema_, (*out)->num_rows(), (*out)->columns());
      return Status::OK();
    }

   private:
    const std::shared_ptr<arrow::RecordBatchReader> from_;
    const std::shared_ptr<arrow::Schema> schema_;
  };

  /// The numerics that are inside another column, as "order.total": a field of a struct, or an item of a list in one.
  /// Nothing makes decimals of them. A list of numerics that is a column of its own is the load's to speak of.
  static void NumericsInside(const arrow::Field& field, const std::string& path, bool top, std::vector<std::string>* found) {
    const auto& type = *field.type();
    if (type.id() == arrow::Type::EXTENSION || type.num_fields() == 0) {
      if (!top && IsNumericText(field)) found->push_back(path);
      return;
    }
    const bool list = arrow::is_list_like(type.id()) || arrow::is_list_view(type.id());
    for (const auto& child : type.fields()) NumericsInside(*child, list ? path : path + "." + child->name(), top && list, found);
  }

  /// What an answer says of the numerics of a table: which are decimals, and which are text and why.
  static void RemarkOnNumbers(const std::string& name, const arrow::Schema& schema, const std::vector<Numeric>& numerics, std::string* decimals, std::string* texts) {
    std::string made;
    for (const auto& numeric : numerics) {
      const std::string& column = schema.field(numeric.column)->name();
      if (numeric.text.empty()) {
        made += std::format("{}{} (DECIMAL({},{}))", made.empty() ? "" : ", ", column, numeric.precision(), numeric.scale);
      } else {
        *texts += std::format(" In '{}', {} is a numeric of PostgreSQL and text here: {}.", name, column, numeric.text);
      }
    }
    std::vector<std::string> inside;
    for (const auto& field : schema.fields()) NumericsInside(*field, field->name(), true, &inside);
    for (const auto& path : inside) *texts += std::format(" In '{}', {} is a numeric of PostgreSQL inside another column, and text here.", name, path);
    if (!made.empty()) *decimals += std::format(" In '{}', what PostgreSQL has as numeric is a decimal here: {}.", name, made);
  }

  static constexpr std::string_view kAsText = " What is text compares and sorts as text there, so 10 comes before 2: CAST it in the SQL, to DOUBLE or to a DECIMAL.";
  // Whoever saw such a table before saw text in it, and would write '10' for a number.
  static constexpr std::string_view kAsDecimal =
      " Text that meets such a decimal in the SQL, a number in quotes or a column of text: where the two are compared or joined, the text "
      "becomes the decimal's type, and is rounded to that or refused. In a UNION the decimal becomes text. Write numbers without quotes, "
      "and CAST a column of text to DOUBLE or to a DECIMAL that holds its digits.";

  /// Runs SQL over tables that are behind handles, whatever sources they came from: this is how those are joined.
  ///
  /// The tables are written into a DuckDB in memory that is only there for this call. It can reach no file, no network and
  /// nothing of another call, also when this server may open every source, so this needs no entry of --allow.
  /// A time as a person reads it: "90 seconds", "3 minutes", "2 hours".
  static std::string Seconds(int64_t seconds) {
    const auto [count, unit] = seconds % 3600 == 0 ? std::pair{seconds / 3600, "hour"} : seconds % 60 == 0 ? std::pair{seconds / 60, "minute"}
                                                                                                           : std::pair{seconds, "second"};
    return std::format("{} {}{}", Grouped(count), unit, count == 1 ? "" : "s");
  }

  /// query_handles, and with `view` the page's own tool: the same statement over the same tables, of which the answer has
  /// the first rows only and the number of all, and nothing is kept.
  std::string QueryHandles(const Call& call, dom::element args, bool view = false) {
    std::string_view sql;
    dom::object given;
    if (StringArg(args, "sql", &sql) != Arg::kGiven || args.at_key("tables").get_object().get(given) != simdjson::SUCCESS || given.size() == 0) {
      return ToolError(call, "'sql' and 'tables' are required: a statement, and an object with the handleId of each table under the name that the statement has for it");
    }
    if (given.size() > kMostTables) return ToolError(call, std::format("'tables' may have at most {} tables", kMostTables));
    int64_t max_rows = view ? kViewRows : 1'000'000, preview_rows = 5;
    if (const auto wrong = ReadSizes(args, &max_rows, &preview_rows); wrong && !view) return ToolError(call, *wrong);
    if (const Status allowed = CheckMemory(mcp::adbc::Dialect::kDuckDb, sql); !allowed.ok()) return ToolError(call, allowed.message());

    struct Table {
      std::string name;
      Source source;
      std::string same = {};  // the table that has these rows already, if the handle is there under another name
    };
    std::vector<Table> tables;
    std::vector<std::string> ids;
    std::set<std::string> names;
    std::string remark, typed;  // and what is said of the types of columns, also when the statement fails
    int64_t bytes = 0;
    for (const auto table : given) {
      const std::string name(table.key);
      std::string_view id;
      if (name.empty() || table.value.get_string().get(id) != simdjson::SUCCESS) return ToolError(call, "'tables' must have a handleId, as a string, under every name");
      if (!names.insert(Lower(name)).second) return ToolError(call, std::format("'tables' has the name '{}' twice. Capitals make no difference in SQL", name));
      auto source = OpenSource(call, id);
      if (!source.ok() && view && source.status().IsKeyError()) {
        // What a person reads, who has no query to run again. Looking keeps a table, and only for so long: HandleStore::Looked.
        const auto lease = std::chrono::duration_cast<std::chrono::seconds>(store_->ttl()).count();
        return ToolError(call, std::format("The table is gone: this server keeps a result for {}, and for as long as a page reads it, {} at most. Ask for it again.",
                                           Seconds(lease), Seconds(lease * HandleStore::kLooked)));
      }
      if (!source.ok()) return ToolError(call, std::format("Table '{}': {}", name, source.status().message()));
      if (view && source->local != nullptr) store_->Looked(id);
      const auto known = std::find(ids.begin(), ids.end(), "urn:mcp:arrow:" + std::string(id));
      if (known != ids.end() && source->local != nullptr) {
        tables.push_back({name, {}, tables[static_cast<size_t>(known - ids.begin())].name});
        ids.push_back(*known);
        continue;
      }
      if (source->local != nullptr) {
        bytes += source->local->bytes;
        // What is counted or added up in a table that was cut is wrong, and nothing in the result would show it.
        if (source->local->truncated) remark += std::format(" '{}' does not have all rows of its source: it was cut when it was made.", name);
      }
      ids.emplace_back("urn:mcp:arrow:" + std::string(id));
      tables.push_back({name, std::move(*source)});
    }

    // What the numerics of PostgreSQL are to be is settled for all tables before the first one is loaded: see KeepApart.
    std::vector<std::vector<Numeric>> numbers(tables.size());
    for (size_t t = 0; t < tables.size(); ++t) {
      if (tables[t].same.empty() && tables[t].source.local != nullptr) numbers[t] = NumericsOf(*tables[t].source.local);
    }
    {
      int32_t whole = 0, scale = 0;
      for (const auto& table : tables) {
        if (table.same.empty()) DecimalsOf(table.source.local != nullptr ? *table.source.local->schema : *table.source.reader->schema(), table.source.local != nullptr, &whole, &scale);
      }
      KeepApart(&numbers, whole, scale);
    }
    {
      std::string decimals, texts;
      for (size_t t = 0; t < tables.size(); ++t) {
        const auto& [name, source, same] = tables[t];
        if (!same.empty()) continue;
        if (source.local != nullptr) {
          // By the names that the statement has for them: two columns of one name get others below.
          const auto distinct = WithDistinctNames(*source.local->schema);
          RemarkOnNumbers(name, distinct != nullptr ? *distinct : *source.local->schema, numbers[t], &decimals, &texts);
          continue;
        }
        // Of a table of another server nothing is looked at before it is loaded. The load makes the decimals that were
        // declared, which are named here, and says itself which numerics it wrote as text.
        std::string made;
        for (const auto& field : source.reader->schema()->fields()) {
          const auto type = IsNumericText(*field) ? mcp::adbc::detail::NumericType(*field, mcp::adbc::Dialect::kDuckDb) : nullptr;
          if (type == nullptr || !arrow::is_decimal(type->id())) continue;
          const auto& decimal = static_cast<const arrow::DecimalType&>(*type);
          made += std::format("{}{} (DECIMAL({},{}))", made.empty() ? "" : ", ", field->name(), decimal.precision(), decimal.scale());
        }
        if (!made.empty()) decimals += std::format(" In '{}', what PostgreSQL has as numeric is a decimal here: {}.", name, made);
      }
      if (!decimals.empty()) decimals += kAsDecimal;
      if (!texts.empty()) texts += kAsText;
      // What is said of the decimals is how to write SQL that meets them, which the page knows. That a column stayed text
      // is for the person too: it is sorted and compared as text.
      typed = view ? texts : decimals + texts;
    }

    auto target = mcp::adbc::ResolveTarget("duckdb://");
    if (!target.ok()) return ToolError(call, target.status().message());
    KeepInside(*target);
    target->options.emplace_back("temp_directory", "");
    // The tables are in there beside the handles, and a join makes tables of its own of them. Engines says how much of that it gets.
    if (const Status room = SetAside("duckdb://", *target, std::max(config_.max_result_bytes, 4 * bytes)); !room.ok()) return ToolError(call, room.message());
    auto fetched = [&]() -> Result<Fetched> {
      ARROW_ASSIGN_OR_RAISE(target->opened, mcp::adbc::Database::Open(*target, call.stop));
      for (size_t t = 0; t < tables.size(); ++t) {
        auto& [name, source, same] = tables[t];
        if (!same.empty()) {
          const auto quoted = [](const std::string& text) { return mcp::adbc::QuotedName(text, mcp::adbc::Dialect::kDuckDb); };
          ARROW_ASSIGN_OR_RAISE(const auto connection, mcp::adbc::Connection::Open(target->opened));
          ARROW_RETURN_NOT_OK(mcp::adbc::Execute(*connection, std::format("create view {} as select * from {}", quoted(name), quoted(same)), call.stop));
          continue;
        }
        mcp::adbc::IngestOptions options;
        options.table = name;
        options.stop = call.stop;
        if (!numbers[t].empty()) source.reader = std::make_shared<WithNumbers>(*source.local, numbers[t]);
        if (const auto distinct = WithDistinctNames(*source.reader->schema())) {
          // The names of a stream cannot be changed, and those of a table can.
          if (source.local == nullptr) return Status::Invalid("Table '", name, "' has two columns of one name. Give them different names where it is made");
          source.reader = std::make_shared<Renamed>(std::move(source.reader), distinct);  // batch by batch: decimals may be made of each
          std::string now;
          for (const auto& column : distinct->fields()) now += (now.empty() ? "" : ", ") + column->name();
          remark += std::format(" '{}' has columns of one name, and they are called {} here.", name, now);
        }
        const auto written = mcp::adbc::IngestStream(*target, source.reader, options, /*validate=*/source.local == nullptr, BudgetPool::Instance());
        if (!written.ok()) return written.status().WithMessage("Table '", name, "': ", written.status().message());
        // What the table is not as it was has to be said: the statement is about what is there now.
        if (!written->remark.empty()) {
          remark += std::format(" In '{}':{}", name, written->remark);
          if (written->remark.find("written as text") != std::string::npos && typed.find(kAsText) == std::string::npos && remark.find(kAsText) == std::string::npos) remark += kAsText;
        }
      }
      return ExecuteSql(*target, std::string(sql), {max_rows, config_.max_result_bytes, view}, call.stop);
    }();
    if (!fetched.ok()) return ToolError(call, WithEngineHint("duckdb://", *target, fetched.status().message(),
                                                             "four times what the tables take, and at most half of --max-held-bytes and --max-result-bytes together. Tables with fewer rows or columns need less") +
                                                  typed);
    target->opened.reset();
    target->share.reset();  // the database is closed, and the rows may need the memory
    tables.clear();
    fetched->changed = false;  // whatever it has changed is gone
    fetched->rows_affected = fetched->schema->num_fields() > 0 ? -1 : fetched->rows_affected;
    std::vector<std::string> sources;
    for (const auto& id : ids) {
      if (std::find(sources.begin(), sources.end(), id) == sources.end()) sources.push_back(id);
    }
    remark.insert(0, fetched->remark + typed);  // before the result is given away: in which order arguments are made is up to the compiler
    if (view) return ViewAnswer(call, std::move(*fetched), remark);
    return Answer(call, {}, std::move(*fetched), preview_rows, max_rows, remark, sources);
  }

  /// What the page's own tool answers: the columns, how many rows there are, and the first of them for the page. The whole
  /// answer is no more than kViewBytes. It makes no handle.
  std::string ViewAnswer(const Call& call, Fetched fetched, std::string_view remark) const {
    const arrow::Schema& schema = *fetched.schema;
    FastJsonWriter columns;
    columns.WriteByte('[');
    for (int i = 0; i < schema.num_fields(); ++i) {
      if (i > 0) columns.WriteByte(',');
      columns.WriteRaw("{\"name\":");
      columns.WriteJsonString(schema.field(i)->name());
      columns.WriteRaw(",\"arrowType\":");
      columns.WriteJsonString(schema.field(i)->type()->ToString());
      columns.WriteByte('}');
    }
    columns.WriteByte(']');
    const std::string listed = columns.Finish();
    std::string said = !fetched.lost.empty()      ? std::format(" Its rows cannot be shown: {}", fetched.lost)
                       : schema.num_fields() == 0 ? std::string(" It returned no table.")
                                                  : std::string();
    said += remark;
    said.erase(0, said.find_first_not_of(' '));
    // What the answer has beside the rows, as it is written: the columns, what is said, and some hundred bytes of names.
    FastJsonWriter quoted;
    if (!said.empty()) quoted.WriteJsonString(said);
    const std::string said_written = quoted.Finish();
    const size_t around = listed.size() + said_written.size() + 1024;
    if (around >= kViewBytes) {
      return ToolError(call, std::format("The result has too many columns to show here, or too much is to be said of it: that alone is more than one answer may have, {}. "
                                         "Choose fewer columns, or shorter names for the tables.",
                                         HumanBytes(kViewBytes)));
    }
    JsonValueOptions shown{200, 16, 4};
    shown.name_not_finite = true;
    shown.max_bytes = kViewBytes - around - 1;  // and the bracket that closes the rows
    FastJsonWriter cells;
    int64_t rows = 0;
    bool full = schema.num_fields() == 0;
    for (const auto& batch : fetched.batches) {
      for (int64_t row = 0; row < batch->num_rows() && !full; ++row) {
        const auto added = AddPageRow(*batch, row, cells, shown);
        if (!added.ok()) return ToolError(call, added.status().message());
        full = !*added;
        rows += *added ? 1 : 0;
      }
    }
    const std::string page_rows = cells.size() == 0 ? std::string("[]") : cells.Finish() + "]";
    const std::string text = schema.num_fields() == 0 ? std::string("The statement ran. It returned no table.")
                                                      : std::format("{} {} in {} {}. This answer has {} of them, for the page.", Grouped(fetched.seen), fetched.seen == 1 ? "row" : "rows", schema.num_fields(),
                                                                    schema.num_fields() == 1 ? "column" : "columns", rows);
    FastJsonWriter w = Begin(call, page_rows.size() + listed.size() + 512);
    w.WriteRaw(",\"content\":[{\"type\":\"text\",\"text\":");
    w.WriteJsonString(text);
    w.WriteRaw("}],\"structuredContent\":{\"columns\":");
    w.WriteRaw(listed);
    w.WriteRaw(",\"rowCount\":");
    w.WriteInt64(fetched.seen);
    w.WriteRaw(",\"truncated\":false},\"isError\":false");
    FastJsonWriter meta(page_rows.size() + said_written.size() + 128);
    meta.WriteKey(kPreviewMeta);
    meta.WriteRaw("{\"rows\":");
    meta.WriteRaw(page_rows);
    if (!said_written.empty()) {
      meta.WriteRaw(",\"remark\":");
      meta.WriteRaw(said_written);
    }
    meta.WriteByte('}');
    return End(std::move(w), call, meta.Finish());
  }

  /// Whether a table has the columns that a description of it needs, and with types that this can read.
  static Status HasColumnsFor(const arrow::Schema& schema, bool quads, const std::optional<Rfc6570Template>& subject) {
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

  /// Whether a table with this schema can be read the way the caller of query_database says. `type` is empty if none was given.
  static Status Describes(const arrow::Schema& schema, bool quads, const std::optional<Rfc6570Template>& subject, std::string_view type,
                          const std::optional<VerifiedContext>& context) {
    if (!context && !detail::HasOnlyIriCharacters(type)) {
      return Status::Invalid("jsonldType has a space or another character that no IRI has. Write it without, or define it in jsonldContext");
    }
    if (subject && !detail::IsNodeName(subject->Example()) && !(context && HasBase(*context))) {
      return Status::Invalid("jsonldSubjectTemplate cannot give an absolute IRI, and JSON-LD readers drop rows with any other name. ",
                             "Start it with one, as in https://example.org/{id}");
    }
    if (context && !quads) {
      const std::vector<std::string> names = UniqueFieldNames(schema.fields()), inside = FieldNamesInside(schema, JsonLiteralTerms(*context));
      ARROW_RETURN_NOT_OK(NoColumnIsAKeyword(TermsOfColumns(*context, names), names));
      ARROW_RETURN_NOT_OK(NoColumnIsAKeyword(TermsOfColumns(*context, inside), inside, "field"));
    }
    return HasColumnsFor(schema, quads, subject);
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
    if (const auto root = LocalPath(uri); root && !config_.everything) may_open = [this, root](const std::string& path) { return Inside(*root, path) || Listed(path); };
    std::shared_ptr<void> turn;
    auto fetched = ScanStorage(std::string(uri), format, columns, filter, {max_rows, config_.max_result_bytes}, call.stop, CheckSource(uri, true).ok(), may_open, &turn);
    if (!fetched.ok()) return ToolError(call, Redact(fetched.status().message(), uri));
    std::string remark = fetched->remark;
    const Status fits = columns.empty() ? Status::OK() : OwnDescription(*fetched->schema);
    if (!fits.ok()) {
      const auto given = fetched->schema->metadata();
      const auto rest = std::make_shared<arrow::KeyValueMetadata>();
      for (int64_t i = 0; i < given->size(); ++i) {
        if (!given->key(i).starts_with("jsonld:")) rest->Append(given->key(i), given->value(i));
      }
      fetched->schema = fetched->schema->WithMetadata(rest);
      for (auto& batch : fetched->batches) batch = batch->ReplaceSchemaMetadata(rest);
      remark += std::format(" It is held without the JSON-LD description of the files, which does not fit it: {}.", fits.message());
    }
    return Answer(call, uri, std::move(*fetched), preview_rows, max_rows, remark);
  }

  /// Whether a table has the columns that its own metadata needs to read it as JSON-LD. Files can bring such metadata, and a
  /// scan can leave out a column of theirs. Whatever else is wrong with it is said when the table is exported.
  static Status OwnDescription(const arrow::Schema& schema) {
    std::optional<Rfc6570Template> subject;
    if (const auto text = detail::FindMetadata(schema.metadata(), kMetaSubjectTemplate)) ARROW_ASSIGN_OR_RAISE(subject, Rfc6570Template::Parse(*text));
    const auto layout = detail::FindMetadata(schema.metadata(), kMetaLayout);
    return HasColumnsFor(schema, layout && *layout == kLayoutRdfQuads, subject);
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
    const auto named = std::find_if(call.named.begin(), call.named.end(), [id](const auto& handle) { return handle->id == id; });
    if (auto handle = named != call.named.end() ? *named : store_->Find(id)) {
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
        if (!SameColumns(*current_->schema(), *schema_)) return Status::Invalid("The parts of the table do not have the same columns");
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
    Fetched fetched;  // and what counts it, until the document is written
    const BatchVector* batches = &fetched.batches;
    int64_t rows = 0;  // of the table, or as many of them as were read
    if (source->local) {
      batches = &source->local->batches;
      rows = source->local->rows;
    } else {
      // Another server's table: read no more than tells whether it goes on after the rows to write, check it first, and
      // hold no more of it than of any result.
      Collector collector({options.max_rows + 1, config_.max_result_bytes}, BudgetPool::Instance(), Origin::kArrow, BudgetPool::Instance()->Open());
      for (bool room = true; room && rows <= options.max_rows;) {
        std::shared_ptr<arrow::RecordBatch> batch;
        if (const Status read = source->reader->ReadNext(&batch); !read.ok()) return ToolError(call, read.message());
        if (!batch) break;
        if (const Status valid = batch->ValidateFull(); !valid.ok()) return ToolError(call, std::format("The other server sent data that is not valid Arrow ({})", valid.message()));
        rows += batch->num_rows();
        room = collector.Add(std::move(batch));
      }
      if (!collector.failure().ok()) return ToolError(call, collector.failure().message());
      fetched = collector.Finish(source->reader->schema());
      if (fetched.batches.empty() && rows > 0) return ToolError(call, "The first row alone takes more memory than a result may take here. Read the table by its handle instead");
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
    if (report.not_finite > 0) {
      note += std::format("{}{} of the numbers in lists, structs and maps {} NaN or infinite. JSON has no such numbers, and the document has null there.",
                          note.empty() ? "" : " ", Grouped(report.not_finite), report.not_finite == 1 ? "is" : "are");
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

    auto target = TargetFor(uri);
    if (!target.ok()) return ToolError(call, target.status().message());
    if (target->in_memory) {
      return ToolError(call, std::format("'uri' names a database in memory, which is gone when this call ends, and the table with it. Name a file, as in {}:///path/to/file.db", SchemeOf(uri)));
    }
    options.stop = call.stop;
    auto source = OpenSource(call, id);
    if (!source.ok()) return ToolError(call, source.status().message());
    if (const Status room = SetAside(uri, *target); !room.ok()) return ToolError(call, room.message());

    const auto started = Clock::now();
    // What another process sent is checked batch by batch on its way to the driver.
    const auto outcome = mcp::adbc::IngestStream(*target, source->reader, options, /*validate=*/!source->local, BudgetPool::Instance());
    const std::string failure = outcome.ok() ? std::string() : Redact(outcome.status().message(), uri);
    if (call.stop.stop_requested()) {  // nobody gets the answer
      const std::string became = outcome.ok() ? ", but it was complete already" : ": " + failure;
      std::fprintf(stderr, "arrow_mcp_server: a load into table %s was cancelled%s\n", options.table.c_str(), became.c_str());
    }
    if (!outcome.ok()) return ToolError(call, WithEngineHint(uri, *target, failure));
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
    summary += outcome->staged            ? ". It was written beside the table of that name, and took its place when it was complete."
               : outcome->transactional   ? ", in one transaction."
               : outcome->connections > 1 ? " and without a transaction."
                                          : ". The database did not offer a transaction.";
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
  enum class Route {
    kSummary,
    kInline,
    kSharedMemory,
    kFlightUds,
    kFlightTcp
  };

  /// `text` as a part of an IRI. Characters that no IRI has are percent-encoded, and so are white space and those in `also`.
  static std::string ForIri(std::string_view text, std::string_view also = {}) {
    std::string out;
    for (size_t i = 0, space_end = 0; i < text.size(); ++i) {
      const auto c = static_cast<unsigned char>(text[i]);
      const bool escape = c == '%' && i + 2 < text.size() && detail::kHexValue[static_cast<unsigned char>(text[i + 1])] >= 0 &&
                          detail::kHexValue[static_cast<unsigned char>(text[i + 2])] >= 0;
      space_end = std::max(space_end, i + detail::WideSpaceLength(text, i));
      if (i >= space_end && (c >= 0x80 || detail::kUriClass[c] != 0 || escape) && also.find(text[i]) == std::string_view::npos) {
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
  /// in Arrow says little about how much it takes as text. `room` counts the text while it gets longer, and the rest of the
  /// answer with it. Short texts do not count: there are no more of them than threads.
  static Result<std::optional<std::string>> AllRows(const Handle& table, const std::vector<std::string>& names, int64_t limit, AnswerRoom& room) {
    constexpr int64_t kShort = 64 << 10, kStep = 1 << 20;
    int64_t least = 2;  // that a row takes, with the comma after it: {"a":1,"b":2},
    for (const auto& name : names) least += static_cast<int64_t>(name.size()) + 5;
    if (table.rows > limit / least) return std::nullopt;
    FastJsonWriter w;
    JsonValueOptions options;
    w.WriteByte('[');
    int64_t may_take = std::min(limit, kShort), step = kStep;
    for (const auto& batch : table.batches) {
      for (int64_t row = 0; row < batch->num_rows();) {
        const size_t before = w.size();
        if (before > 1) w.WriteByte(',');
        options.max_bytes = static_cast<size_t>(may_take);
        const Status written = WriteJsonRow(*batch, row, names, w, options);
        if (written.IsCapacityError() && may_take < limit) {  // once more, when there is room for it
          w.Truncate(before);
          may_take = std::min(limit, may_take + step);
          step *= 2;  // for one long row
          ARROW_RETURN_NOT_OK(room.Hold(may_take + kAroundRows));
          // So that it is never there twice: this much is set aside now, and takes no memory before it is written to.
          w.Reserve(static_cast<size_t>(limit + kAroundRows));
          continue;
        }
        if (written.IsCapacityError()) return std::nullopt;
        ARROW_RETURN_NOT_OK(written);
        step = kStep;
        ++row;
      }
    }
    w.WriteByte(']');
    if (may_take > kShort) ARROW_RETURN_NOT_OK(room.Hold(static_cast<int64_t>(w.size()) + kAroundRows));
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
  /// `derived` are the IRIs of the tables that this one was made of, when it did not come from `source`.
  std::string Answer(const Call& call, std::string_view source, Fetched fetched, int64_t preview_rows, int64_t max_rows, std::string_view remark = {},
                     const std::vector<std::string>& derived = {}) {
    if (call.stop.stop_requested()) return {};  // nobody will learn of the handle, which would hold memory until its lease ends
    if (const Status admitted = Admit(fetched); !admitted.ok()) return ToolError(call, admitted.message());
    auto handle = std::make_shared<Handle>();
    handle->id = NewHandleId();
    handle->schema = std::move(fetched.schema);
    handle->batches = std::move(fetched.batches);
    handle->rows = fetched.rows;
    handle->truncated = fetched.truncated;
    handle->bytes = fetched.bytes;
    mcp::results::BufferLedger retained(true);
    for (const auto& batch : handle->batches) handle->reclaimable_bytes += retained.Add(*batch);
    handle->account = std::move(fetched.account);
    const std::vector<std::string> names = UniqueFieldNames(handle->schema->fields());

    // Where this client gets the rows. Those of a small result go in the message itself. Every result also comes
    // with the first way to fetch it that reaches the client: a host needs that to pass the handle to another
    // server. If none does, the rows of a larger result go in the message too, within reason.
    Route route = Route::kSummary;
    std::string rows;
    Status no_room;  // for the rows in the message, which would not be too long for it
    if (call.offer.present) {
      const auto fits = [&](int64_t limit) -> Result<bool> {
        auto all = AllRows(*handle, names, limit, *call.room);
        if (!all.ok() || !all->has_value()) (void)call.room->Hold(0);
        no_room = all.status().IsOutOfMemory() ? all.status() : Status::OK();
        if (!no_room.ok()) return false;
        ARROW_RETURN_NOT_OK(all.status());
        if (*all) rows = std::move(**all);
        return all->has_value();
      };
      const int64_t threshold = std::max(config_.inline_threshold, call.offer.inline_threshold);
      Result<bool> in_message = false;
      if (handle->bytes < threshold) in_message = fits(8 * std::clamp(threshold, kInlineRowsBytes / 8, kMessageRowsBytes / 8));
      if (in_message.ok()) {
        route = TransportFor(call.offer, *handle, *in_message);
        if (route == Route::kSummary && !*in_message) in_message = fits(kMessageRowsBytes);
      }
      if (!in_message.ok()) return ToolError(call, in_message.status().message());
      if (route == Route::kSummary && !no_room.ok() && !fetched.changed) return ToolError(call, no_room.message());
      if (route == Route::kSummary && *in_message) route = Route::kInline;
    }

    // The memory may just have been shared, which takes as long as the table is large. A call that was cancelled
    // meanwhile keeps nothing: nobody would be told of the handle, and it would push out those that are in use.
    if (call.stop.stop_requested()) return {};
    const std::shared_ptr<const Handle> held = handle;
    const HandleStore::Lease lease = store_->Add(std::move(handle));
    if (call.made != nullptr) *call.made = held->id;

    // ---- content: what the model reads in place of the data
    std::string text;
    std::string page_rows;  // the rows that the text shows, as a JSON list of lists. Empty where there is no table, or no page
    // What the text says of the result beyond its numbers, for the page too: that a table it was made of was cut, that a
    // driver rounded, that the rows of a change cannot be shown. A person would take a part for the whole without it.
    std::string beside;
    if (held->schema->num_fields() == 0) {
      text = fetched.rows_affected >= 0 ? std::format("The statement ran and changed {} rows.", Grouped(fetched.rows_affected)) : std::string("The statement ran.");
      std::string said = fetched.lost.empty() ? std::string(" It returned no table.") : std::format(" What it changed stays changed, but the rows it returned cannot be shown: {}", fetched.lost);
      said += remark;
      text += said;
      if (!fetched.lost.empty() || !remark.empty()) beside = std::move(said);
    } else {
      text = std::format("{} {} in {} {} ({}), held as Arrow handle {} until {}.", Grouped(held->rows), held->rows == 1 ? "row" : "rows",
                         held->schema->num_fields(), held->schema->num_fields() == 1 ? "column" : "columns", HumanBytes(held->bytes), held->id,
                         Iso(lease.expires));
      if (fetched.truncated && held->rows >= max_rows) {
        text += std::format(" The source has more: the result was cut at maxRows={}.", max_rows);
      } else if (fetched.truncated && fetched.no_memory) {
        text +=
            " The source has more: the result was cut here because the memory of this server is full."
            " The statement's changes remain; only its returned rows are incomplete.";
      } else if (fetched.truncated) {
        text += std::format(" The source has more: the result was cut at this server's limit of {}.", HumanBytes(config_.max_result_bytes));
      }
      text += remark;
      beside = remark;
      std::string fields;
      for (int i = 0; i < held->schema->num_fields(); ++i) {
        if (i > 0) fields += ", ";
        fields += names[i] + ": " + held->schema->field(i)->type()->ToString();
      }
      if (fields.size() > 2000) fields = std::string(detail::StartOf(fields, 1997)) + "...";
      text += "\nSchema: [" + fields + "]";

      // The first rows, one JSON object a line. Long values are cut: this is to look at, not to compute with.
      // A client that shows pages gets the same rows as data too, each as the list of its values: see `_meta` below.
      FastJsonWriter preview, cells;
      int64_t shown = 0;
      JsonValueOptions brief{200, 16, 4};
      brief.max_bytes = 64 * 1024;
      // The cells for the page: as the text has them, but with NaN and infinity by name, since a person takes null for a
      // value that is missing. The names are longer than null, so these rows can be longer than those of the text. Then
      // the page gets fewer of them. Two bytes are for the brackets that close them.
      JsonValueOptions named = brief;
      named.name_not_finite = true;
      named.max_bytes -= 1;  // and the bracket that closes the rows
      bool full = false, page_full = false;
      for (const auto& batch : held->batches) {
        for (int64_t row = 0; row < batch->num_rows() && shown < preview_rows && !full; ++row) {
          const size_t before = preview.size();
          preview.WriteByte('\n');
          const Status written = WriteJsonRow(*batch, row, names, preview, brief);
          if (!written.ok() && !written.IsCapacityError()) return ToolError(call, written.message());
          if (written.ok()) {
            if (call.pages && !page_full) {
              const auto added = AddPageRow(*batch, row, cells, named);
              if (!added.ok()) return ToolError(call, added.status().message());
              page_full = !*added;
            }
            ++shown;
          } else {
            preview.Truncate(before);
          }
          full = !written.ok() || preview.size() >= 16 * 1024;
        }
      }
      if (call.pages) page_rows = cells.size() == 0 ? std::string("[]") : cells.Finish() + "]";
      if (shown > 0) {
        text += shown == held->rows ? (shown == 1 ? std::string("\nThe row:") : std::format("\nAll {} rows:", shown)) : std::format("\nFirst {} rows:", shown);
        text += preview.Finish();
      } else if (full) {
        text += "\nThe first row is too long to show here.";
      }
      if (!rows.empty()) {
        text += "\nEvery row is in structuredContent.rows.";
      } else if (shown < held->rows) {
        text += !no_room.ok() && route == Route::kSummary        ? "\nThe other rows are not in this message, because the memory of this server is full."
                : call.offer.present && route == Route::kSummary ? "\nThis client accepts no way of passing rows that this server has for it, and they are too long for this message."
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
    w.WriteRaw(",\"prov:wasDerivedFrom\":");
    if (derived.empty()) {
      const std::string from = SourceIri(source);
      w.WriteJsonString(from);
      w.WriteRaw(",\"prov:hadPrimarySource\":");
      w.WriteJsonString(from);
    } else {
      for (size_t i = 0; i < derived.size(); ++i) {
        w.WriteByte(i == 0 ? '[' : ',');
        w.WriteJsonString(derived[i]);
      }
      w.WriteByte(']');
    }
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
      rows.insert(0, w.Finish());  // and not the other way round: the rows may be most of the memory that this answer may take
      w = FastJsonWriter(std::move(rows));
    }
    w.WriteRaw("},\"isError\":false");

    // ---- _meta: what a host reads and a model does not. The rows of the text for the page of a client that shows pages:
    // a page that read them out of the text could be told by the name of a column where the rows begin. And where the
    // bytes are: this server's own sockets, tokens and signed tickets appear only here.
    FastJsonWriter meta(page_rows.size() + beside.size() + 1024);
    const size_t said_from = call.pages ? beside.find_first_not_of(' ') : std::string::npos;
    const bool previewed = !page_rows.empty() || said_from != std::string::npos;
    if (previewed) {
      meta.WriteKey(kPreviewMeta);
      meta.WriteByte('{');
      if (!page_rows.empty()) {
        meta.WriteRaw("\"rows\":");
        meta.WriteRaw(page_rows);
      }
      if (said_from != std::string::npos) {
        if (!page_rows.empty()) meta.WriteByte(',');
        meta.WriteRaw("\"remark\":");
        meta.WriteJsonString(std::string_view(beside).substr(said_from));
      }
      meta.WriteByte('}');
    }
    if (route != Route::kSummary && route != Route::kInline) {
      if (previewed) meta.WriteByte(',');
      meta.WriteKey(kExt);
      WriteEnvelope(meta, *held, lease, route);
    }
    return End(std::move(w), call, meta.Finish());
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
  Engines engines_;
  const std::shared_ptr<const TicketSigner> signer_;
  const std::string tcp_location_, uds_location_, claim_path_;
  const std::string host_id_;
  const std::string tools_;
  const std::string page_uri_;
  const std::string tools_for_pages_;
  const ArgumentNames arguments_;
  std::mutex mutex_;
  Offer handshake_offer_;
  bool handshake_pages_ = false;  // whether that client said that it shows pages. Under mutex_, as the offer
  std::atomic<bool> batches_{false};  // whether the client may send them: decided in `initialize`
};

// ============================================================================================ stdio

/// Writes responses to the client, one JSON document a line, whole lines at a time.
///
/// A client that does not read fills the pipe, and whoever writes then waits for it. Not without end, though, once the
/// client may have stopped reading for good: a signal has said to stop (`stop_fd` can be read), or the client has closed
/// its end of the input (`in_fd`). The thread that reads the input hears of neither while it waits here itself.
class Output {
 public:
  Output(int fd, int stop_fd, int in_fd, std::chrono::milliseconds patience)
      : fd_(fd), stop_fd_(stop_fd), in_fd_(in_fd), patience_ms_(static_cast<int>(std::max<int64_t>(patience.count(), kAtLeastMs))) {}

  void Send(std::string line) {
    if (line.empty()) return;
    line.push_back('\n');
    const std::lock_guard lock(mutex_);
    Write(line);
  }

  /// The same for the members of an array, each of which goes when it has been written.
  void SendAll(std::vector<std::string> members) {
    if (members.empty()) return;
    const std::lock_guard lock(mutex_);
    for (bool first = true; auto& member : members) {
      Write(std::exchange(first, false) ? "[" : ",");
      Write(std::exchange(member, {}));
    }
    Write("]\n");
  }

 private:
  void Write(std::string_view line) {
    for (size_t sent = 0; sent < line.size() && !over_;) {
      pollfd watched[3] = {{fd_, POLLOUT, 0}, {stop_fd_, POLLIN, 0}, {in_fd_, POLLRDHUP, 0}};
      if (::poll(watched, 3, -1) < 0) continue;
      if (watched[0].revents == 0) {
        const bool stopped = watched[1].revents != 0;
        const int ready = ::poll(watched, stopped ? 1 : 2, stopped ? kAtLeastMs : patience_ms_);
        over_ = ready == 0 || (stopped && ready < 0);
        if (watched[0].revents == 0) continue;
      }
      // This much fits into a pipe that can be written to, so the write does not wait where the poll above cannot see it.
      const ssize_t wrote = ::write(fd_, line.data() + sent, std::min<size_t>(line.size() - sent, PIPE_BUF));
      if (wrote > 0) sent += static_cast<size_t>(wrote);
      over_ = wrote == 0 || (wrote < 0 && errno != EINTR && errno != EAGAIN);  // the client is gone: reading stdin will say so too
    }
  }

  static constexpr int kAtLeastMs = 1000;

  const int fd_, stop_fd_, in_fd_, patience_ms_;
  std::mutex mutex_;
  bool over_ = false;  // a line may have ended in the middle, so nothing can follow it
};

/// Collects the answers to the messages of a batch, and sends them as one array when the last one is there. They are
/// memory of this server until then, and count as such.
class BatchAnswers {
 public:
  BatchAnswers(Output& output, int64_t messages) : output_(output), missing_(messages) {}

  /// Takes the answer to one of the messages, and what counts it: empty when that message needs none. False when there is no
  /// memory to keep it in. The request `id` is then answered with an error.
  bool Add(std::string answer, std::shared_ptr<AnswerRoom> counts, std::string_view id = "null") {
    if (answer.size() < 64 << 10) answer.shrink_to_fit();  // a long one is where memory was set aside for it, and has taken none that it does not use
    const bool room = answer.empty() || counts->Hold(static_cast<int64_t>(answer.size()) + 1).ok();
    if (!room) {
      answer = std::format(
          R"({{"jsonrpc":"2.0","id":{},"error":{{"code":-32000,"message":"The answers of this batch take more memory than the server allows. What the call )"
          R"(may have changed stays, but its answer is lost: the call may have run, so check before you send it again, and send calls one per message"}}}})",
          id);
      (void)counts->Hold(0);
    }
    const std::lock_guard lock(mutex_);
    if (!answer.empty()) {
      answers_.push_back(std::move(answer));
      counts_.push_back(std::move(counts));
    }
    if (--missing_ == 0) output_.SendAll(std::move(answers_));
    return room;
  }

 private:
  Output& output_;
  std::mutex mutex_;
  int64_t missing_;
  std::vector<std::shared_ptr<AnswerRoom>> counts_;
  std::vector<std::string> answers_;
};

/// Reads newline-delimited messages, until the client closes the stream or a signal says to stop.
class LineReader {
 public:
  enum class Next {
    kLine,
    kTooLong,
    kEnd,
    kStopped
  };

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
/// A call that is told to stop can take a while to do so. Another one gets a thread in its place meanwhile: calls that
/// nobody waits for any more, and that never end, do not keep others from running.
class RunningCalls {
 public:
  /// All of the threads start here. Where the system has no more of them later on, calls run all the same, and not on
  /// the thread that hears of cancellations and signals.
  Status Start() {
    ARROW_ASSIGN_OR_RAISE(workers_, arrow::internal::ThreadPool::Make(kWorkers));
    std::promise<void> all_there;
    const std::shared_future<void> start = all_there.get_future().share();
    for (int i = 0; i < kWorkers; ++i) (void)workers_->Spawn([start] { start.wait(); });
    all_there.set_value();
    return Status::OK();
  }

  /// Runs `call` on a thread of its own, as soon as there is one, and sends what it returns.
  void Run(std::string id, std::function<std::string(const std::stop_token&)> call, std::function<void(std::string)> send) {
    std::list<Running>::iterator entry;
    {
      const std::lock_guard lock(mutex_);
      entry = running_.insert(running_.end(), Running{std::move(id)});
    }
    const auto run = [this, entry, call = std::move(call), send = std::move(send)] {
      std::string answer = call(entry->stop.get_token());
      {
        const std::lock_guard lock(mutex_);
        entry->answered = true;  // before the client can know: it may end this process as soon as it does
      }
      send(std::move(answer));
      const std::lock_guard lock(mutex_);
      running_.erase(entry);
      Resize();
      changed_.notify_all();
    };
    if (!workers_->Spawn(run).ok()) run();  // the system has no more threads: this one does it
  }

  /// Tells the call with this id to stop, or every call when there is no id.
  void Stop(const std::optional<std::string>& id = std::nullopt) {
    std::vector<std::stop_source> told;
    {
      const std::lock_guard lock(mutex_);
      for (Running& call : running_) {
        if (call.stopping || (id && call.id != *id)) continue;
        call.stopping = true;
        told.push_back(call.stop);
      }
      Resize();
    }
    for (auto& call : told) call.request_stop();
  }

  /// Waits until every call is over, but not longer than this. Returns how many have no answer yet. Without
  /// `cancelled_too`, calls that were told to stop do not count: their client does not wait for them either.
  size_t Wait(std::chrono::milliseconds longest, bool cancelled_too = true) {
    const auto awaited = [cancelled_too](const Running& call) { return cancelled_too || !call.stopping; };
    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, longest, [&] { return std::none_of(running_.begin(), running_.end(), awaited); });
    return static_cast<size_t>(std::count_if(running_.begin(), running_.end(), [&](const Running& call) { return !call.answered && awaited(call); }));
  }

  /// Waits until the last answers are sent. For when no call is without one.
  void Shutdown() { (void)workers_->Shutdown(); }

 private:
  static constexpr int kWorkers = 8, kMostReplaced = 64;

  struct Running {
    std::string id;
    std::stop_source stop = {};
    bool stopping = false, answered = false;
  };

  void Resize() {
    const auto stopping = std::count_if(running_.begin(), running_.end(), [](const Running& call) { return call.stopping; });
    (void)workers_->SetCapacity(kWorkers + static_cast<int>(std::min<std::ptrdiff_t>(stopping, kMostReplaced)));
  }

  std::mutex mutex_;
  std::condition_variable changed_;
  std::list<Running> running_;
  std::shared_ptr<arrow::internal::ThreadPool> workers_;
};

/// Bounds the requests that wait for a thread or run: they are kept as they came, and parsed, until they are answered.
class Requests {
 public:
  static constexpr int64_t kBytes = int64_t{64} << 20;  // of all their messages
  static constexpr int64_t kEach = 4096;                // what one takes beside its message

  /// Room for a message of `bytes`, until the last copy of it is gone. Null when there is none.
  std::shared_ptr<const void> Take(int64_t bytes, bool single) {
    int64_t taken = taken_->load();
    do {
      if (bytes > kBytes && !(single && taken == 0 && bytes <= kBytes + kEach)) return nullptr;
      if (taken > 0 && (bytes > kBytes || taken > kBytes - bytes)) return nullptr;
    } while (!taken_->compare_exchange_weak(taken, taken + bytes));
    return {taken_.get(), [count = taken_, bytes](const void*) { *count -= bytes; }};
  }

 private:
  const std::shared_ptr<std::atomic<int64_t>> taken_ = std::make_shared<std::atomic<int64_t>>(0);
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
  --flight-advertise URI   The address clients should use, if it differs from where Flight listens:
                           grpc+tcp://data.example:9000, for example.
  --private-tickets        Do not accept a handle id as a Flight ticket, and do not tell the model where
                           Flight is. Only clients that speak the io.github.josaum/arrow extension can
                           then fetch rows.
  --allow SOURCE           Open this source, to read or to write. Repeat for more. A SOURCE ending in '/'
                           allows everything under it, and a scheme everything of its kind:
                           --allow s3://reports/ --allow profile://
                           Without it, only databases in memory are open (sqlite:// and duckdb://).
                           --allow '*' opens every database and path that this process can reach.
  --allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Repeat for more;
                           '*' is any host. Without it, only this machine.
  --allow-context URL      A table's JSON-LD context may refer to the context at URL. Repeat for more.
                           Without it, a context has to be written out in full.
  --lease-seconds N        How long a handle lives unless its client extends it. Default 180. Where a host shows
                           a result as a table, each time its page reads the handle keeps it for that long
                           again, and for 10 times that long at most from when it was made.
  --drain-seconds N        How long running calls and clients fetching rows may go on after the input has ended.
                           Default 30.
  --inline-threshold N     Results smaller than N bytes go to data-plane clients as plain rows. Default 32768.
                           The larger of this and the client's applies.
  --max-result-bytes N     One result keeps at most about this much; the answer says when it was cut. Default 1.55 GiB.
                           The batch that crosses it is cut, and partitions read side by side share it.
  --max-held-bytes N       All handles together keep at most this much; the oldest go first. Default 6.2 GiB.
                           One result can have no more than this either.
  --memory-limit N         A budget in bytes for the process as a whole. 256 MiB of it are set aside for the process
                           itself. --max-held-bytes and --max-result-bytes have to fit into the rest, or the server
                           does not start. Where they are not given, they are worked out from the rest, four parts
                           for handles to one for a result, and stderr says what they are. Without it, the two
                           options stand alone.
  --input-timeout-seconds N
                           Give up on a handle of another server that sends nothing for so long. Default 60.
  --table-view WHO         Who is offered the page that shows a result as a table in a host of MCP Apps.
                           declared: the clients that say that they show such pages. This is the default.
                           all: every client. Some hosts show such pages and do not say so.
                           none: nobody. The server then has no resources, and nothing for a page with the
                           tools or in their answers.
  --version, --help
)";

/// Whether a Flight client can go to this address. One without its scheme, such as data.example:9000, looks right as well.
bool IsFlightAddress(const std::string& address) {
  arrow::util::Uri uri;
  if (!uri.Parse(address).ok()) return false;
  if (uri.scheme() == "grpc+unix") return uri.path().starts_with('/');
  return mcp::adbc::OneOf(uri.scheme(), {"grpc", "grpc+tcp", "grpc+tls"}) && !uri.host().empty() && uri.port() > 0;
}

/// The least that a limit may be which the server works out. Rows go to clients about 4 MB at a time and a batch of a
/// Parquet file takes a few megabytes, so with much less most results would be cut at their first batch. Limits that are
/// given are the operator's, and may be smaller.
constexpr int64_t kSmallestDerivedLimit = int64_t{16} << 20;

/// Checks the two older limits against --memory-limit, and works out those that were not given. Nothing else follows
/// from the option so far: the pool is bounded by the two limits as before.
Status FitMemoryLimit(bool held_given, bool result_given, Config* config) {
  constexpr int64_t overhead = kProvisionalFixedOverheadBytes;
  const int64_t ceiling = config->memory_limit, budget = ceiling - overhead;  // below 1 if the ceiling is that small
  if (held_given && result_given) {
    const bool lowered = config->max_result_bytes > config->max_held_bytes;  // a result is held as a handle
    if (lowered) config->max_result_bytes = config->max_held_bytes;
    const int64_t sum = config->max_held_bytes + config->max_result_bytes + overhead;
    if (sum <= ceiling) return Status::OK();
    return Status::Invalid("--max-held-bytes ", config->max_held_bytes, " plus --max-result-bytes ", config->max_result_bytes,
                           lowered ? " (which can be no more than --max-held-bytes)" : "", " plus the ", overhead,
                           " bytes set aside for the process itself is ", sum, ", which is more than --memory-limit ", ceiling,
                           ". Lower those two by ", sum - ceiling, " between them, or give --memory-limit ", sum, " or more");
  }
  if (!held_given && !result_given) {
    constexpr int64_t least = kSmallestDerivedLimit * (kHeldParts + kResultParts) / kResultParts;
    if (budget < least) {
      return Status::Invalid("--memory-limit ", ceiling, " is too small: after the ", overhead, " bytes set aside for the process itself it leaves ",
                             std::max<int64_t>(budget, 0), ", and --max-held-bytes and --max-result-bytes are worked out only from ", least,
                             " or more. Give --memory-limit ", overhead + least, " or more, or give those two options as well");
    }
    config->max_result_bytes = budget / (kHeldParts + kResultParts) * kResultParts;
    config->max_held_bytes = budget - config->max_result_bytes;
    config->held_derived = config->result_derived = true;
    return Status::OK();
  }
  // One was given, and the other gets the rest. All handles cannot have less than one result, which is held as one, so a
  // result that is worked out need not reach the least where all handles were given less.
  const std::string_view given = held_given ? "--max-held-bytes" : "--max-result-bytes", other = held_given ? "--max-result-bytes" : "--max-held-bytes";
  const int64_t taken = held_given ? config->max_held_bytes : config->max_result_bytes, rest = budget - taken;
  const int64_t needed = held_given ? std::min(kSmallestDerivedLimit, taken) : std::max(kSmallestDerivedLimit, taken);
  if (rest < needed) {
    return Status::Invalid("--memory-limit ", ceiling, " leaves ", std::max<int64_t>(rest, 0), " bytes for ", other, " after ", given, " ", taken, " and the ", overhead,
                           " bytes set aside for the process itself, and ", needed, " or more are needed",
                           needed > kSmallestDerivedLimit ? " (a result is held as a handle, so all handles cannot have less than one)" : "", ". Lower ", given,
                           ", or give --memory-limit ", taken + overhead + needed, " or more");
  }
  if (held_given) {
    config->max_result_bytes = std::min(rest, config->max_held_bytes);
    config->result_derived = true;
  } else {
    config->max_held_bytes = rest;
    config->held_derived = true;
  }
  return Status::OK();
}

/// What stderr says at start when --memory-limit was given: the ceiling, and the limits that it set or that fit into it.
std::string MemoryLimitLine(const Config& config) {
  const std::string held = std::format("--max-held-bytes {}", config.max_held_bytes), result = std::format("--max-result-bytes {}", config.max_result_bytes);
  const std::string what = config.held_derived && config.result_derived ? std::format("sets {} and {}", held, result)
                           : config.held_derived                        ? std::format("sets {} next to the given {}", held, result)
                           : config.result_derived                      ? std::format("sets {} next to the given {}", result, held)
                                                                        : std::format("has room for the given {} and {}", held, result);
  return std::format("arrow_mcp_server: --memory-limit {} {}, with {} bytes set aside for the process itself.", config.memory_limit, what,
                     kProvisionalFixedOverheadBytes);
}

Result<Config> ParseArguments(int argc, char** argv) {
  Config config;
  bool held_given = false, result_given = false;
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
      if (!IsFlightAddress(value)) return Status::Invalid(name, " needs an address with its scheme and port, such as grpc+tcp://data.example:9000");
    } else if (name == "--allow") {
      // As a variable that is not set gives it.
      if (*value == '\0') return Status::Invalid("--allow needs a source, and this one is empty");
      if (std::string_view(value) == "*") {
        config.everything = true;
      } else if (const std::string_view entry(value); SchemeOf(entry).empty() && !IsScheme(entry) && !entry.starts_with('/')) {
        // A path from where the server was started. Calls name files by their whole paths, so that is how it is kept.
        // ".." is taken out of a path as it is written, and the file system takes it out of where the path leads, which is
        // another place when a link is on the way. So it is not guessed at.
        const std::filesystem::path written(entry);
        if (std::find(written.begin(), written.end(), std::filesystem::path("..")) != written.end()) {
          return Status::Invalid("--allow ", entry, " has '..' in it, which can mean another place than it says when a link is on the way. Write the path without it");
        }
        std::error_code failed;
        std::string whole = std::filesystem::absolute(entry, failed).lexically_normal().string();
        if (failed) return Status::Invalid("--allow ", entry, " is a path that cannot be made whole from here");
        // "." and ".." leave a "/" at the end, which would make a directory with all that is in it of a single place.
        while (whole.size() > 1 && whole.ends_with('/')) whole.pop_back();
        if (entry.ends_with('/')) {
          if (whole != "/") whole += '/';
        } else if (whole == "/") {
          return Status::Invalid("--allow ", entry, " is the root of the file system from here. Write / if everything in it is meant");
        }
        config.allow.push_back(std::move(whole));
      } else {
        config.allow.emplace_back(value);
      }
    } else if (name == "--table-view") {
      if (const std::string_view who = value; who == "declared") {
        config.table_view = TableView::kDeclared;
      } else if (who == "all") {
        config.table_view = TableView::kAll;
      } else if (who == "none") {
        config.table_view = TableView::kNone;
      } else {
        return Status::Invalid("--table-view is one of declared, all and none, and not '", who, "'");
      }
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
      result_given = true;
    } else if (name == "--max-held-bytes") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, kExbibyte, &config.max_held_bytes));
      held_given = true;
    } else if (name == "--memory-limit") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, kExbibyte, &config.memory_limit));
    } else if (name == "--input-timeout-seconds") {
      ARROW_RETURN_NOT_OK(number(name, value, 1, 86'400, &config.input_timeout_seconds));
    } else {
      return Status::Invalid(name, " is not an option");
    }
  }
  if (config.memory_limit > 0) ARROW_RETURN_NOT_OK(FitMemoryLimit(held_given, result_given, &config));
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

/// Whether some of what was sent from this TCP port has not arrived yet. The kernel goes on with that when a connection is
/// closed, but only until the other side says something.
bool HasUnsent(int port) {
  std::error_code failed;
  for (std::filesystem::directory_iterator entry("/proc/self/fd", failed), end; !failed && entry != end; entry.increment(failed)) {
    const int fd = std::atoi(entry->path().filename().c_str());
    sockaddr_in6 own{};  // large enough for IPv4 too, which has the port in the same place
    socklen_t size = sizeof(own);
    int unsent = 0;
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&own), &size) != 0 || (own.sin6_family != AF_INET && own.sin6_family != AF_INET6)) continue;
    if (ntohs(own.sin6_port) == port && ::ioctl(fd, TIOCOUTQ, &unsent) == 0 && unsent > 0) return true;
  }
  return false;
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
  // Arrow's own I/O threads read local files. But Arrow (27.0.0) also reads the CSV files of a store there, whatever threads
  // it is given for that: one request at a time for each of up to 32 files. There are threads for eight such scans, so that
  // a store that does not answer does not take all of them.
  const int cores = static_cast<int>(std::max(4U, std::thread::hardware_concurrency()));
  (void)arrow::SetCpuThreadPoolCapacity(cores);
  (void)arrow::io::SetIOThreadPoolCapacity(std::max(64, cores * 4) + 8 * 32);
  if (config.memory_limit > 0) std::fprintf(stderr, "%s\n", MemoryLimitLine(config).c_str());
  // Half of the descriptors are for handles in shared memory, the rest for drivers, files and connections.
  rlimit descriptors{};
  if (::getrlimit(RLIMIT_NOFILE, &descriptors) == 0 && descriptors.rlim_cur < descriptors.rlim_max) {
    descriptors.rlim_cur = descriptors.rlim_max;
    (void)::setrlimit(RLIMIT_NOFILE, &descriptors);
    (void)::getrlimit(RLIMIT_NOFILE, &descriptors);
  }
  const auto most = static_cast<int64_t>(std::clamp<rlim_t>(descriptors.rlim_cur / 2, 16, 1 << 20));
  auto store = std::make_shared<HandleStore>(std::chrono::seconds(config.lease_seconds), config.max_held_bytes, most);
  Trimmer::Instance().Limit(config.max_held_bytes + config.max_result_bytes);
  BudgetPool::Instance()->Limit(config.max_held_bytes + config.max_result_bytes, [store](int64_t size) { return store->MakeRoom(size); });
  BudgetPool::Modest()->Limit(config.max_held_bytes + config.max_result_bytes - config.max_result_bytes / 8, nullptr);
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

#if defined(__linux__)
  // MEASURING HOOK (spec R1): see MemoryTrace. It ends before Flight does, whose count of streams it reads.
  std::unique_ptr<MemoryTrace> memory_trace;
  if (const char* trace = std::getenv("ARROW_MCP_MEMORY_TRACE"); trace != nullptr && *trace != '\0') {
    memory_trace = std::make_unique<MemoryTrace>(trace, store, [service = flight->service.get(), uds = uds_flight.get()] { return service->sending() + (uds != nullptr ? uds->sending() : 0); });
  }
#endif

  Server server(config, store, signer, tcp_location, uds_location, claim_path);
  Output output(out_fd, g_stop_pipe[0], STDIN_FILENO, std::chrono::seconds(config.drain_seconds));
  RunningCalls calls;
  if (const Status st = calls.Start(); !st.ok()) return fail("Could not start worker threads", st);

  // Tool calls run side by side; everything else is answered in the order it arrives, so that a
  // handshake is always finished before the calls that follow it.
  // `room` is what a call takes of `requests` for its message of `bytes`; the calls of a batch share it.
  // `made` is given the handle that the answer names, if the call makes one, and `counts` counts the answer until it is sent.
  Requests requests;
  const auto answer = [&](const std::shared_ptr<const Message>& message, const std::function<void(std::string)>& send, std::shared_ptr<const void>& room,
                          int64_t bytes, bool single, const std::shared_ptr<std::string>& made = std::make_shared<std::string>(),
                          const std::shared_ptr<AnswerRoom>& counts = std::make_shared<AnswerRoom>()) {
    if (std::string id = Server::Cancels(*message); !id.empty()) {
      calls.Stop(std::move(id));
      return send({});
    }
    if (!Server::IsToolCall(*message)) return send(server.Dispatch(*message));
    if (room == nullptr) room = requests.Take(bytes, single);
    if (room == nullptr) {
      return send(std::format(
          R"({{"jsonrpc":"2.0","id":{},"error":{{"code":-32000,"message":"Too much is waiting to be answered. This call did not run: send it again when earlier ones have been answered"}}}})",
          Server::IdOf(*message)));
    }
    const auto call = [&server, message, made, counts, room, named = server.Named(*message)](const std::stop_token& stop) {
      std::string text = stop.stop_requested() ? std::string() : server.Dispatch(*message, stop, named, made.get(), counts.get());
      if (stop.stop_requested()) {  // who cancels a request does not wait for its answer, and never learns of its handle
        text.clear();
        if (!made->empty()) server.Forget(*made);
      }
      return text;
    };
    calls.Run(Server::IdOf(*message), call, send);
  };
  LineReader reader(STDIN_FILENO, g_stop_pipe[0], size_t{64} << 20);
  std::string line;
  while (true) {
    const LineReader::Next next = reader.Read(&line);
    if (next == LineReader::Next::kStopped || next == LineReader::Next::kEnd || StopRequested()) break;  // a line may have been read before the signal came
    if (next == LineReader::Next::kTooLong) {
      output.Send(R"({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"The message is longer than 64 MiB"}})");
      continue;
    }
    const auto message = std::make_shared<const Message>(line);
    dom::array parts;
    if (!server.IsBatch(*message, &parts)) {
      std::shared_ptr<const void> room;
      answer(message, [&output](std::string text) { output.Send(std::move(text)); }, room, static_cast<int64_t>(line.size()) + Requests::kEach, true);
      continue;
    }
    // Bound even batches of invalid messages, which do not take a Requests reservation.
    constexpr size_t kMaxBatchMessages = 4096;
    if (parts.size() > kMaxBatchMessages) {
      output.Send(R"({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"The batch has more than 4096 messages; none were run"}})");
      continue;
    }
    const auto answers = std::make_shared<BatchAnswers>(output, std::distance(parts.begin(), parts.end()));
    std::shared_ptr<const void> room;
    const int64_t bytes = static_cast<int64_t>(line.size()) + Requests::kEach * static_cast<int64_t>(std::distance(parts.begin(), parts.end()));
    for (const dom::element part : parts) {
      const auto one = std::make_shared<const Message>(message, part);
      const auto made = std::make_shared<std::string>();
      const auto counts = std::make_shared<AnswerRoom>();
      const auto keep = [&server, answers, made, counts, id = Server::IdOf(*one)](std::string text) {
        const auto named = made->empty() ? nullptr : server.Use(*made);  // it must not go to make room for the answer that names it
        if (!answers->Add(std::move(text), counts, id.empty() ? std::string_view("null") : std::string_view(id)) && !made->empty()) server.Forget(*made);
      };
      answer(one, keep, room, bytes, false, made, counts);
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
    LeaveAtOnce(code);
  };
  // A call that its client has cancelled is not waited for: it has been told to stop, and a driver that cannot be
  // interrupted would keep everybody for the whole time.
  size_t running = calls.Wait(std::chrono::milliseconds(0), false);
  while (running > 0 && time_left() && !signalled) running = calls.Wait(kLook, false);
  remove_sockets();
  bool abandoned = false;  // such a call is still in its driver
  if (running == 0 && calls.Wait(std::chrono::milliseconds(0)) > 0) {
    const size_t left = calls.Wait(std::chrono::seconds(3));
    abandoned = left > 0;
    if (abandoned) std::fprintf(stderr, "arrow_mcp_server: %zu %s cancelled and had not stopped when the server left.\n", left, left == 1 ? "call was" : "calls were");
  }
  if (running > 0) {
    // What still runs is told to stop, and has a moment to undo what it began.
    calls.Stop();
    const size_t left = calls.Wait(std::chrono::seconds(3));
    const std::string when = signalled ? "when the signal to stop came" : std::format("{} s after the input ended (--drain-seconds)", config.drain_seconds);
    std::fprintf(stderr, "arrow_mcp_server: %zu %s still running %s, and got no answer. %zu did not stop.\n", running, running == 1 ? "call was" : "calls were", when.c_str(), left);
    if (left > 0) leave_now(1);
  }
  const int code = running > 0 && !signalled ? 1 : 0;
  if (!abandoned) calls.Shutdown();  // which would wait for that call as well
  // Rows that clients are still reading get the rest of the time, too. Only then is Flight shut down: it would wait without
  // end for a client that has stopped reading, and it closes a connection when the last rows have been sent, which is
  // before they have arrived.
  const int port = flight->socket.empty() ? flight->service->port() : 0;
  const auto sending = [&] { return flight->service->sending() > 0 || (uds_flight && uds_flight->sending() > 0) || HasUnsent(port); };
  if (sending()) {
    while (sending() && time_left()) std::this_thread::sleep_for(kLook);
    std::this_thread::sleep_for(kLook);  // for the end of the stream, which follows the last rows
    if (sending()) leave_now(code);
  }
  if (abandoned) leave_now(code);
  // Shutting Flight down takes milliseconds, except after a large table was sent: then gRPC can sleep for ten seconds over
  // it, with nothing left to wait for. So a thread of its own does it, if there is one.
#if defined(__linux__)
  memory_trace.reset();  // MEASURING HOOK (spec R1)
#endif
  std::future<void> gone;
  try {
    gone = std::async(std::launch::async, [&] {
      (void)flight->service->Shutdown();
      if (uds_flight) (void)uds_flight->Shutdown();
      flight->service.reset();
      uds_flight.reset();
    });
  } catch (const std::system_error&) {
    leave_now(code);
  }
  if (gone.wait_for(std::chrono::milliseconds(500)) != std::future_status::ready) LeaveAtOnce(code);
  store->Clear();
  // A scan that failed, or that was cut, may have left reads and decoding behind in Arrow's threads. On the ordinary way
  // out those would meet what they use while it is destroyed.
#if defined(__SANITIZE_ADDRESS__)  // which looks for leaks on the ordinary way out
  if (mcp::adbc::ThreadsLeftWaiting() == 0) {
    StoreThreads::WaitForIdle();
    static_cast<arrow::internal::ThreadPool*>(arrow::io::default_io_context().executor())->WaitForIdle();
    arrow::internal::GetCpuThreadPool()->WaitForIdle();
    arrow::fs::EnsureFinalized();
    return code;
  }
#endif
  LeaveAtOnce(code);
}

}  // namespace mcp::hyperplane

#if defined(__linux__)
/// Starts this program over in the same process, with a setting for the drivers that are written in Go.
///
/// The runtime of Go in such a driver can stand still for minutes: to collect garbage it waits for a thread that has left
/// the driver, and the thread that would notice sleeps for a minute at a time. It does not sleep while it is to print a line
/// now and then. The setting has that done every 24 days. Go reads it from the environment that the process began with, so
/// to set it here is too late. Where this cannot be done, the server runs without it.
void StartOverForGo(char** argv) {
  const char* const given = std::getenv("GODEBUG");
  const std::string settings = given == nullptr ? "" : given;
  if (settings.find("schedtrace=") != std::string::npos) return;  // that is so after this, or somebody has set it
  std::error_code none;
  const std::filesystem::path program = std::filesystem::read_symlink("/proc/self/exe", none);
  if (none || program.filename().string().starts_with("ld")) return;  // started by way of the loader, which wants other arguments
  if (::setenv("GODEBUG", (settings + (settings.empty() ? "" : ",") + "schedtrace=2147483647").c_str(), 1) != 0) return;
  ::execv(program.c_str(), argv);
}
#endif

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
#if defined(__linux__)
  // After starting over the process is called what its file is called, and not the link that it was started by.
  if (const std::string name = std::filesystem::path(argv[0]).filename().string(); !name.empty()) ::prctl(PR_SET_NAME, name.c_str());
#endif
  const auto config = ParseArguments(argc, argv);
  if (!config.ok()) {
    std::fprintf(stderr, "arrow_mcp_server: %s\n\n%s", config.status().message().c_str(), std::string(kUsage).c_str());
    return 2;
  }
  // Arrow takes its memory from the system's allocator and not from the one it brings along, which keeps far more than is
  // in use: one client that scanned files was seen at twice the limits with it. Arrow reads this when it first allocates.
  // Whoever has set the variable themselves has chosen.
  ::setenv("ARROW_DEFAULT_MEMORY_POOL", "system", 0);
#if defined(__GLIBC__)
  // Blocks from 4 MB on are mapped one by one and go back when they are freed. glibc begins with 128 KB and raises that as
  // it goes, and until then the buffers of a scan, which are about a megabyte, are mapped and cleared for every batch.
  ::mallopt(M_MMAP_THRESHOLD, 4 << 20);
  // What may stay free at the end of a heap. malloc_trim gives back the free pages inside a heap and not its end, other
  // than the first heap's, so after everything is released each heap keeps up to this much. With 32 MiB that was most of
  // what stayed, and a different amount each time. As much as the largest block that comes from a heap costs no time
  // that was measured.
  ::mallopt(M_TRIM_THRESHOLD, 4 << 20);
  // glibc makes up to eight heaps for each core, and keeps in each what was freed there. Ten scans at once then took 700 to
  // 830 MB from one time to the next, and with eight heaps in all always 710, as fast as before.
  if (std::getenv("MALLOC_ARENA_MAX") == nullptr) ::mallopt(M_ARENA_MAX, 8);
#endif
#if defined(__linux__)
  StartOverForGo(argv);
#endif
  return Run(*config);
}
