// Arrow streams into databases through ADBC, without turning a row into anything else on the way.
// Header only; needs Arrow C++ (with Flight and compute) and the ADBC driver manager.
//
//   Sources      Readers over a table that lives somewhere else: sealed shared memory claimed from
//                another process (ClaimSealedMemfdReader), or an Arrow Flight ticket (OpenFlightReader).
//   Adapter      IngestStreamAdapter gives a driver the columns it was asked for, under the names it was
//                asked for, in types it can store. Batches that need no change pass through untouched.
//   Ingest       IngestStream hands that stream to the driver (AdbcStatementBindStream), in one
//                transaction on one connection, or spread over several connections.
//
// Bytes from another process are not trusted. Sealed memory is checked to be sealed, of the stated size
// and digest, and every batch from outside is validated in full before a driver sees it: a driver reads
// the buffers it is given without checking them.

#pragma once

#include "adbc_session.hpp"
#include "jsonld_arrow.hpp"  // the SHA-256 and hex helpers

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api.h>
#include <arrow/extension/json.h>
#include <arrow/extension/opaque.h>
#include <arrow/extension/uuid.h>
#include <arrow/extension_type.h>
#include <arrow/flight/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/string.h>
#include <arrow/util/uri.h>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stop_token>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace mcp::adbc {

// ============================================================================================ sources

/// Payloads up to this size are digested whole; larger ones by their footer only.
inline constexpr int64_t kDigestWholeBytes = 1 << 20;

/// SHA-256 of an Arrow IPC file: all of it up to 1 MiB, otherwise its footer, footer length and closing
/// magic (the last footerLength + 10 bytes), which list every block of the file.
inline arrow::Result<std::string> IpcFileDigest(std::string_view file) {
  if (static_cast<int64_t>(file.size()) > kDigestWholeBytes) {
    const auto* tail = reinterpret_cast<const uint8_t*>(file.data() + file.size() - 10);  // the footer's length, little-endian, then "ARROW1"
    const uint32_t footer = uint32_t{tail[0]} | uint32_t{tail[1]} << 8 | uint32_t{tail[2]} << 16 | uint32_t{tail[3]} << 24;
    if (!file.ends_with("ARROW1") || footer == 0 || size_t{footer} + 10 > file.size()) return arrow::Status::Invalid("Not an Arrow IPC file");
    file = file.substr(file.size() - size_t{footer} - 10);
  }
  return mcp::jsonld_arrow::detail::Sha256HexString(file);
}

/// A read-only mapping of memory that can no longer change, as a buffer Arrow arrays can point into.
class MmapSealedBuffer final : public arrow::Buffer {
 public:
  /// `with` is kept until the memory is unmapped.
  MmapSealedBuffer(const uint8_t* data, int64_t size, std::shared_ptr<const void> with = {}) : Buffer(data, size), with_(std::move(with)) {}
  ~MmapSealedBuffer() override { ::munmap(const_cast<uint8_t*>(data()), static_cast<size_t>(size())); }

 private:
  const std::shared_ptr<const void> with_;
};

/// The batches of an Arrow IPC file, one after the other.
class IpcFileBatchReader final : public arrow::RecordBatchReader {
 public:
  explicit IpcFileBatchReader(std::shared_ptr<arrow::ipc::RecordBatchFileReader> file) : file_(std::move(file)) {}
  std::shared_ptr<arrow::Schema> schema() const override { return file_->schema(); }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    if (next_ >= file_->num_record_batches()) {
      *out = nullptr;
      return arrow::Status::OK();
    }
    return file_->ReadRecordBatch(next_++).Value(out);
  }

 private:
  std::shared_ptr<arrow::ipc::RecordBatchFileReader> file_;
  int next_ = 0;
};

#if defined(__linux__)
/// Claims the sealed memory behind a transfer token from the process that made it, and reads it in place.
///
/// The producer listens on a Unix socket. This sends it the token and receives a descriptor of the memory
/// (SCM_RIGHTS). Before a byte is read, the memory is checked to be sealed against writing, shrinking and
/// growing, since a producer that could still change it could crash or mislead this process, and to be
/// as large as stated. Then the digest is compared. The batches are views of the mapping.
///
/// The file starts at a multiple of 64 bytes, as the data plane's contract says: its arrays are read
/// where they are, and a number has to be at an address that suits its size.
inline arrow::Result<std::shared_ptr<arrow::RecordBatchReader>> ClaimSealedMemfdReader(const std::string& socket_path, std::string_view token_hex,
                                                                                       int64_t offset, int64_t length, std::string_view digest_hex,
                                                                                       arrow::MemoryPool* pool = arrow::default_memory_pool()) {
  using mcp::jsonld_arrow::detail::kHexValue;
  uint8_t token[16];
  if (token_hex.size() != 32) return arrow::Status::Invalid("A transfer token is 32 hex digits");
  for (size_t i = 0; i < 16; ++i) {
    const int high = kHexValue[static_cast<unsigned char>(token_hex[2 * i])], low = kHexValue[static_cast<unsigned char>(token_hex[2 * i + 1])];
    if (high < 0 || low < 0) return arrow::Status::Invalid("A transfer token is 32 hex digits");
    token[i] = static_cast<uint8_t>(high * 16 + low);
  }
  if (offset < 0 || length <= 0 || offset > std::numeric_limits<int64_t>::max() - length) return arrow::Status::Invalid("The shared memory has no valid size");
  if (offset % 64 != 0) return arrow::Status::Invalid("The shared memory starts at offset ", offset, ", which is not a multiple of 64");

  struct Descriptor {
    int fd = -1;
    ~Descriptor() {
      if (fd >= 0) ::close(fd);
    }
  } socket_fd, memory;
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  if (socket_path.empty() || socket_path.size() >= sizeof(address.sun_path)) return arrow::Status::Invalid("The producer's socket path is not usable");
  std::memcpy(address.sun_path, socket_path.data(), socket_path.size());
  socket_fd.fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (socket_fd.fd < 0) return arrow::Status::IOError("socket: ", std::strerror(errno));
  const timeval patience{5, 0};  // a producer that does not answer must not hold a tool call forever
  ::setsockopt(socket_fd.fd, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience));
  ::setsockopt(socket_fd.fd, SOL_SOCKET, SO_SNDTIMEO, &patience, sizeof(patience));
  if (::connect(socket_fd.fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
    return arrow::Status::IOError("Could not reach the producer of the shared memory: ", std::strerror(errno));
  }
  if (::send(socket_fd.fd, token, sizeof(token), MSG_NOSIGNAL) != static_cast<ssize_t>(sizeof(token))) {
    return arrow::Status::IOError("Could not send the transfer token: ", std::strerror(errno));
  }
  char status = 1;
  iovec data{&status, 1};
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
  msghdr message{};
  message.msg_iov = &data;
  message.msg_iovlen = 1;
  message.msg_control = control;
  message.msg_controllen = sizeof(control);
  const ssize_t got = ::recvmsg(socket_fd.fd, &message, MSG_CMSG_CLOEXEC);
  if (got < 0) return arrow::Status::IOError("The producer of the shared memory did not answer: ", std::strerror(errno));
  // Every descriptor that arrived is open in this process now, and has to be closed again. The buffer is
  // made for one, and has room for two: it is padded.
  int extra = 0;
  for (cmsghdr* header = CMSG_FIRSTHDR(&message); header != nullptr; header = CMSG_NXTHDR(&message, header)) {
    if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS) continue;
    const size_t count = (header->cmsg_len - CMSG_LEN(0)) / sizeof(int);
    for (size_t i = 0; i < count; ++i) {
      Descriptor received;
      std::memcpy(&received.fd, CMSG_DATA(header) + i * sizeof(int), sizeof(int));
      if (memory.fd < 0) {
        std::swap(memory.fd, received.fd);
      } else {
        ++extra;
      }
    }
  }
  if (got != 1 || status != 0 || memory.fd < 0) return arrow::Status::IOError("The producer did not hand over the shared memory. Its handle may have expired.");
  if (extra > 0 || (message.msg_flags & MSG_CTRUNC) != 0) return arrow::Status::Invalid("The producer sent more than the one descriptor that was asked for");

  const int seals = ::fcntl(memory.fd, F_GET_SEALS);
  if (seals < 0) return arrow::Status::Invalid("The producer sent something other than sealable memory");
  constexpr int needed = F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW;
  if ((seals & needed) != needed) return arrow::Status::Invalid("The shared memory is not sealed, so its producer could still change it");
  struct stat info {};
  if (::fstat(memory.fd, &info) != 0 || info.st_size < offset + length) return arrow::Status::Invalid("The shared memory is smaller than its description says");

  const int64_t mapped = offset + length;
  void* address_of = ::mmap(nullptr, static_cast<size_t>(mapped), PROT_READ, MAP_SHARED, memory.fd, 0);
  if (address_of == MAP_FAILED) return arrow::Status::IOError("Could not map the shared memory: ", std::strerror(errno));
  const auto whole = std::make_shared<MmapSealedBuffer>(static_cast<const uint8_t*>(address_of), mapped);
  const auto file = arrow::SliceBuffer(whole, offset, length);
  if (!digest_hex.empty()) {
    ARROW_ASSIGN_OR_RAISE(const auto digest, IpcFileDigest(std::string_view(reinterpret_cast<const char*>(file->data()), static_cast<size_t>(length))));
    if (digest != Lower(digest_hex)) return arrow::Status::Invalid("The shared memory does not match its digest: it is incomplete, or not what was described");
  }
  auto options = arrow::ipc::IpcReadOptions::Defaults();
  options.memory_pool = pool;  // compressed buffers are expanded into this pool, which may have a limit
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchFileReader::Open(std::make_shared<arrow::io::BufferReader>(file), options));
  return std::make_shared<IpcFileBatchReader>(std::move(reader));
}
#endif  // __linux__

/// What went wrong on a Flight connection, without what gRPC appends to it: addresses, socket paths and the
/// lines of its source. The error of a tool is read by a model, and those are not for it.
inline arrow::Status PlainFlightError(const arrow::Status& status) {
  const auto detail = arrow::flight::FlightStatusDetail::UnwrapStatus(status);
  if (detail != nullptr && detail->code() == arrow::flight::FlightStatusCode::Unavailable) return arrow::Status::IOError("it does not answer. It may have stopped");
  std::string message = status.message();
  for (const std::string_view note : {". gRPC client debug context:", " gRPC client debug context:", ". Client context:", ". Detail:"}) {
    message.resize(std::min(message.size(), message.find(note)));
  }
  return {status.code(), std::move(message)};
}

/// Whether this process may connect to a Flight location that somebody else named. Unix sockets and this
/// machine always; another host only when it is listed ("*" lists every host).
inline bool FlightLocationAllowed(const std::string& location, const std::vector<std::string>& allowed_hosts) {
  arrow::util::Uri uri;
  if (!uri.Parse(location).ok()) return false;
  if (uri.scheme() == "grpc+unix") return true;
  if (uri.scheme() != "grpc" && uri.scheme() != "grpc+tcp" && uri.scheme() != "grpc+tls") return false;
  const std::string host = Lower(uri.host());
  if (host == "127.0.0.1" || host == "localhost" || host == "::1") return true;
  return std::any_of(allowed_hosts.begin(), allowed_hosts.end(), [&](const std::string& allowed) { return allowed == "*" || Lower(allowed) == host; });
}

/// How long to wait for another server, and who may end the waiting.
struct Patience {
  std::chrono::milliseconds quiet{60'000};  // the longest it may send nothing
  std::stop_token stop = {};
};

/// Threads that still wait for a server that did not answer in time. While there are any, the process cannot
/// end in the ordinary way.
inline std::atomic<int>& ThreadsLeftWaiting() {
  static std::atomic<int> count{0};
  return count;
}

/// A Flight stream as a reader that also keeps its connection. The batches come off the socket as the
/// reader is read, so memory stays bounded by one batch however large the table is.
///
/// The table may be on its way into a database, in a transaction that holds locks. So a server that goes
/// quiet is given up after a while, and so is one whose rows nobody wants any more.
class FlightOwningRecordBatchReader final : public arrow::RecordBatchReader {
 public:
  static arrow::Result<std::shared_ptr<arrow::RecordBatchReader>> Open(const std::string& location_uri, std::string ticket,
                                                                       arrow::MemoryPool* pool = arrow::default_memory_pool(), Patience patience = {}) {
    ARROW_ASSIGN_OR_RAISE(const auto location, arrow::flight::Location::Parse(location_uri));
    // Opening waits for the first message, and nothing can interrupt that. A thread of its own does it, which
    // is left behind when it takes too long: it ends when the other side says something, or goes away.
    struct Opening {
      std::mutex mutex;
      std::condition_variable_any done;
      std::optional<arrow::Result<Stream>> result;
    };
    const auto opening = std::make_shared<Opening>();
    ++ThreadsLeftWaiting();
    try {
      std::thread([mine = opening, location, ticket = std::move(ticket), pool]() mutable {
        auto result = Connect(location, std::move(ticket), pool);
        {
          const std::lock_guard lock(mine->mutex);
          mine->result = std::move(result);
        }
        mine->done.notify_all();
        mine.reset();  // with the stream in it, when nobody waited for it
        --ThreadsLeftWaiting();
      }).detach();
    } catch (const std::system_error&) {
      --ThreadsLeftWaiting();
      return arrow::Status::IOError("this server has no thread left to wait for it");
    }
    std::unique_lock lock(opening->mutex);
    if (!opening->done.wait_for(lock, patience.stop, patience.quiet, [&] { return opening->result.has_value(); })) return GaveUp(patience);
    if (!opening->result->ok()) return PlainFlightError(opening->result->status());
    return std::shared_ptr<arrow::RecordBatchReader>(new FlightOwningRecordBatchReader(std::move(*opening->result).ValueUnsafe(), std::move(patience)));
  }

  std::shared_ptr<arrow::Schema> schema() const override { return stream_.schema; }

  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    // A message may carry application metadata and no rows. That is not the end of the stream: the end is a
    // message with neither. (Arrow's own ToTable stops at the first, and loses the rows after it.) What has no
    // rows is left out here, and not taken without end: a server could go on like that for ever.
    for (int empty = 0; empty < 100'000; ++empty) {
      WaitingSince(std::chrono::steady_clock::now());
      auto chunk = stream_.reader->Next();
      WaitingSince(std::nullopt);
      if (given_up_ || patience_.stop.stop_requested()) return GaveUp(patience_);
      if (!chunk.ok()) return PlainFlightError(chunk.status());
      const bool ends = chunk->data == nullptr && chunk->app_metadata == nullptr;
      if (ends || (chunk->data != nullptr && chunk->data->num_rows() > 0)) {
        *out = std::move(chunk->data);
        return arrow::Status::OK();
      }
    }
    return arrow::Status::IOError("it sends messages without rows, one after the other");
  }

 private:
  struct Stream {
    std::unique_ptr<arrow::flight::FlightClient> client;  // first: the reader goes before its connection
    std::unique_ptr<arrow::flight::FlightStreamReader> reader;
    std::shared_ptr<arrow::Schema> schema;
  };

  FlightOwningRecordBatchReader(Stream stream, Patience patience)
      : stream_(std::move(stream)), patience_(std::move(patience)), watch_([this](std::stop_token over) { Watch(over); }),
        on_stop_(patience_.stop, [this] { stream_.reader->Cancel(); }) {}

  static arrow::Result<Stream> Connect(const arrow::flight::Location& location, std::string ticket, arrow::MemoryPool* pool) {
    Stream stream;
    auto client = arrow::flight::FlightClientOptions::Defaults();
    // gRPC takes the proxies of the environment for this machine's own addresses as well. The proxy would connect
    // to its own machine, and be shown the ticket.
    if (FlightLocationAllowed(location.ToString(), {})) client.generic_options.emplace_back("grpc.enable_http_proxy", 0);
    ARROW_ASSIGN_OR_RAISE(stream.client, arrow::flight::FlightClient::Connect(location, client));
    arrow::flight::FlightCallOptions options;
    options.read_options.memory_pool = pool;  // compressed buffers are expanded into this pool, which may have a limit
    // Buffers lie in a message as they come, at any address. What reads them, a driver included, expects better.
    options.read_options.ensure_alignment = arrow::ipc::Alignment::kDataTypeSpecificAlignment;
    ARROW_ASSIGN_OR_RAISE(stream.reader, stream.client->DoGet(options, arrow::flight::Ticket{std::move(ticket)}));
    ARROW_ASSIGN_OR_RAISE(stream.schema, stream.reader->GetSchema());
    return stream;
  }

  static arrow::Status GaveUp(const Patience& patience) {
    if (patience.stop.stop_requested()) return arrow::Status::Cancelled("The call was cancelled");
    return arrow::Status::IOError("it has sent nothing for ", std::chrono::ceil<std::chrono::seconds>(patience.quiet).count(), " seconds");
  }

  void WaitingSince(std::optional<std::chrono::steady_clock::time_point> since) {
    {
      const std::lock_guard lock(mutex_);
      since_ = since;
    }
    changed_.notify_all();
  }

  /// Cancels the stream when a message is not there in time. Runs on a thread of its own.
  void Watch(const std::stop_token& over) {
    std::unique_lock lock(mutex_);
    while (!over.stop_requested()) {
      const auto since = since_;
      if (!since) {
        changed_.wait(lock, over, [&] { return since_.has_value(); });
      } else if (std::chrono::steady_clock::now() - *since < patience_.quiet) {
        changed_.wait_until(lock, over, *since + patience_.quiet, [&] { return since_ != since; });
      } else {
        given_up_ = true;
        since_.reset();
        lock.unlock();
        stream_.reader->Cancel();
        lock.lock();
      }
    }
  }

  Stream stream_;
  const Patience patience_;
  std::atomic<bool> given_up_{false};
  std::mutex mutex_;
  std::condition_variable_any changed_;
  std::optional<std::chrono::steady_clock::time_point> since_;  // when the reader began to wait for the next message
  std::jthread watch_;                                          // these two use the rest, and go first
  std::stop_callback<std::function<void()>> on_stop_;
};

/// Opens the first of an endpoint's locations that this process may connect to.
inline arrow::Result<std::shared_ptr<arrow::RecordBatchReader>> OpenFlightReader(const std::vector<std::string>& locations, const std::string& ticket,
                                                                                 const std::vector<std::string>& allowed_hosts,
                                                                                 arrow::MemoryPool* pool = arrow::default_memory_pool(), const Patience& patience = {}) {
  for (const auto& location : locations) {
    if (FlightLocationAllowed(location, allowed_hosts)) return FlightOwningRecordBatchReader::Open(location, ticket, pool, patience);
  }
  return arrow::Status::Invalid("The table is on a Flight server this program is not allowed to reach. Only this machine is, unless the server is started with --allow-flight-host.");
}

// ============================================================================================ types others can read

/// For whom a column is rewritten.
enum class Layouts {
  kPlain,     // a database: only the plain types that every driver can store
  kPostgres,  // its driver knows UUIDs and JSON as well, and has no unsigned 64-bit integer
  kDuckDb,    // reads Arrow's newer layouts itself, though not every way of nesting them
  kPortable,  // any Arrow library: no run ends, no list views, no narrow decimals. The rest stays as it is
  kPickable,  // the same, for values that are picked out by their positions: no views and no dictionaries either
};

inline Layouts LayoutsFor(Dialect dialect) {
  return dialect == Dialect::kDuckDb ? Layouts::kDuckDb : (dialect == Dialect::kPostgres ? Layouts::kPostgres : Layouts::kPlain);
}

/// The name that PostgreSQL has for a type its driver does not know. It hands those out as PostgreSQL sends them.
/// Empty for any other type.
inline std::string OpaqueName(const arrow::DataType& type) {
  if (type.id() != arrow::Type::EXTENSION) return {};
  const auto* opaque = dynamic_cast<const arrow::extension::OpaqueType*>(&type);
  return opaque == nullptr ? std::string() : std::string(opaque->type_name());
}

/// Whether a column, or the items of its lists, are such bytes, which nobody but PostgreSQL can read.
inline bool IsOpaqueBytes(const arrow::DataType& type) {
  if (arrow::is_list_like(type.id())) return IsOpaqueBytes(*type.field(0)->type());
  return type.id() == arrow::Type::EXTENSION && !OpaqueName(type).empty() && arrow::is_binary(static_cast<const arrow::ExtensionType&>(type).storage_id());
}

/// The layouts for values that are picked out by their positions. Arrow C++ 27.0.0 cannot do that with views.
inline Layouts PickedLayouts(Layouts layouts) { return layouts == Layouts::kPortable ? Layouts::kPickable : layouts; }

/// Whether two types are the same. Arrow (27.0.0) says so of any two dictionary types that both have an extension type
/// somewhere in their values, whatever these values and the indices are. So this looks into dictionaries itself.
inline bool SameType(const arrow::DataType& a, const arrow::DataType& b, bool check_metadata = false) {
  if (!a.Equals(b, check_metadata)) return false;
  if (a.id() == arrow::Type::DICTIONARY) {
    const auto &x = static_cast<const arrow::DictionaryType&>(a), &y = static_cast<const arrow::DictionaryType&>(b);
    return x.index_type()->id() == y.index_type()->id() && x.ordered() == y.ordered() && SameType(*x.value_type(), *y.value_type(), check_metadata);
  }
  if (a.id() == arrow::Type::EXTENSION) {
    return SameType(*static_cast<const arrow::ExtensionType&>(a).storage_type(), *static_cast<const arrow::ExtensionType&>(b).storage_type(), check_metadata);
  }
  return std::equal(a.fields().begin(), a.fields().end(), b.fields().begin(), b.fields().end(),
                    [&](const auto& x, const auto& y) { return SameType(*x->type(), *y->type(), check_metadata); });
}

/// Whether DuckDB reads a type for what it is. A dictionary or run ends inside another column's values it reads
/// as their indices, for some of the types that have values, and does not say so. Before 2.0.1 it fails on others.
inline bool DuckDbReads(const arrow::DataType& type, bool may_be_encoded = true) {
  using arrow::Type;
  if (OpaqueName(type) == "citext") return false;
  switch (type.id()) {
    case Type::DICTIONARY: return may_be_encoded && DuckDbReads(*static_cast<const arrow::DictionaryType&>(type).value_type(), false);
    case Type::RUN_END_ENCODED: return may_be_encoded && DuckDbReads(*static_cast<const arrow::RunEndEncodedType&>(type).value_type(), false);
    case Type::EXTENSION: return DuckDbReads(*static_cast<const arrow::ExtensionType&>(type).storage_type(), may_be_encoded);
    default: return std::all_of(type.fields().begin(), type.fields().end(), [](const auto& field) { return DuckDbReads(*field->type(), false); });
  }
}

/// The type a column is rewritten to: views, dictionaries, run-end encoding and extension types become the
/// plain types they stand for, at every depth. Arrow has them to save memory and copies; a database
/// table has no use for the difference, and most drivers do not accept them.
inline std::shared_ptr<arrow::DataType> NormalizedType(const std::shared_ptr<arrow::DataType>& type, Layouts layouts = Layouts::kPlain) {
  using arrow::Type;
  if (layouts == Layouts::kDuckDb) return DuckDbReads(*type) ? type : NormalizedType(type, Layouts::kPlain);
  const bool portable = layouts == Layouts::kPortable;
  const auto child = [&](int i, Layouts how) { return type->field(i)->WithType(NormalizedType(type->field(i)->type(), how)); };
  const Layouts picked = PickedLayouts(layouts);
  switch (type->id()) {
    case Type::STRING_VIEW: return portable ? type : arrow::utf8();
    case Type::BINARY_VIEW: return portable ? type : arrow::binary();
    case Type::DECIMAL32:
    case Type::DECIMAL64: {
      const auto& decimal = static_cast<const arrow::DecimalType&>(*type);
      return arrow::decimal128(decimal.precision(), decimal.scale());
    }
    case Type::UINT64: return layouts == Layouts::kPostgres ? arrow::decimal128(20, 0) : type;
    case Type::DICTIONARY: {
      const auto& coded = static_cast<const arrow::DictionaryType&>(*type);
      const auto values = NormalizedType(coded.value_type(), layouts);
      return portable ? arrow::dictionary(coded.index_type(), values, coded.ordered()) : values;
    }
    case Type::RUN_END_ENCODED: return NormalizedType(static_cast<const arrow::RunEndEncodedType&>(*type).value_type(), picked);
    case Type::EXTENSION: {
      if (OpaqueName(*type) == "citext") return arrow::utf8();
      const auto& extension = static_cast<const arrow::ExtensionType&>(*type);
      const std::string name = extension.extension_name();
      const bool known = layouts == Layouts::kPostgres && (name == "arrow.uuid" || name == "arrow.json");
      const auto storage = NormalizedType(extension.storage_type(), layouts);
      if (!portable && !known && layouts != Layouts::kPickable) return storage;
      return SameType(*storage, *extension.storage_type(), true) ? type : extension.Deserialize(storage, extension.Serialize()).ValueOr(storage);
    }
    case Type::LIST: return arrow::list(child(0, layouts));
    case Type::LIST_VIEW: return arrow::list(child(0, picked));
    case Type::LARGE_LIST: return arrow::large_list(child(0, layouts));
    case Type::LARGE_LIST_VIEW: return arrow::large_list(child(0, picked));
    case Type::FIXED_SIZE_LIST: return arrow::fixed_size_list(child(0, layouts), static_cast<const arrow::FixedSizeListType&>(*type).list_size());
    case Type::MAP: {
      const auto& map = static_cast<const arrow::MapType&>(*type);
      return std::make_shared<arrow::MapType>(map.key_field()->WithType(NormalizedType(map.key_type(), layouts)),
                                              map.item_field()->WithType(NormalizedType(map.item_type(), layouts)), map.keys_sorted());
    }
    case Type::STRUCT:
    case Type::SPARSE_UNION:
    case Type::DENSE_UNION: {
      arrow::FieldVector fields;
      for (int i = 0; i < type->num_fields(); ++i) fields.push_back(child(i, layouts));
      if (type->id() == Type::STRUCT) return arrow::struct_(std::move(fields));
      const auto& codes = static_cast<const arrow::UnionType&>(*type).type_codes();
      return type->id() == Type::SPARSE_UNION ? arrow::sparse_union(std::move(fields), codes) : arrow::dense_union(std::move(fields), codes);
    }
    default: return type;
  }
}

namespace detail {

template <typename ViewArray>
arrow::Result<std::shared_ptr<arrow::Array>> ListViewToList(const ViewArray& view, const std::shared_ptr<arrow::DataType>& list_type, arrow::MemoryPool* pool) {
  using Offset = typename ViewArray::offset_type;
  const int64_t length = view.length();
  std::shared_ptr<arrow::Buffer> validity;
  if (view.null_count() > 0) {
    if (view.offset() == 0) {
      validity = view.null_bitmap();
    } else {
      ARROW_ASSIGN_OR_RAISE(validity, arrow::internal::CopyBitmap(pool, view.null_bitmap_data(), view.offset(), length));
    }
  }
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> offsets_buffer, arrow::AllocateBuffer((length + 1) * static_cast<int64_t>(sizeof(Offset)), pool));
  auto* offsets = reinterpret_cast<Offset*>(offsets_buffer->mutable_data());
  const auto used = [&](int64_t i) { return view.IsValid(i) && view.value_length(i) > 0; };

  // Views can share their values, so together they can have more than there are, and more than an offset
  // can count. That is known before anything is made of them.
  constexpr int64_t kMostValues = std::numeric_limits<Offset>::max();
  int64_t total = 0;
  for (int64_t i = 0; i < length; ++i) {
    if (!used(i)) continue;
    if (view.value_length(i) > kMostValues - total) return arrow::Status::CapacityError("The lists of this column do not fit a list array");
    total += view.value_length(i);
  }

  // When each list starts where the one before it ended, the values are already laid out as a list
  // array needs them: only the offsets have to be written, all length + 1 of them.
  int64_t next = 0;
  for (int64_t i = 0; i < length; ++i) {
    if (used(i)) {
      next = view.value_offset(i);
      break;
    }
  }
  bool in_order = next <= kMostValues - total;  // so that no offset overflows on the way
  for (int64_t i = 0; i < length && in_order; ++i) {
    offsets[i] = static_cast<Offset>(next);
    if (!used(i)) continue;
    in_order = view.value_offset(i) == next;
    next += view.value_length(i);
  }
  std::shared_ptr<arrow::Array> values = view.values();
  if (in_order) {
    offsets[length] = static_cast<Offset>(next);
  } else {
    // Views may overlap, leave gaps and come in any order. Gather the values each one points at.
    arrow::Int64Builder indices(pool);
    ARROW_RETURN_NOT_OK(indices.Reserve(total));
    for (int64_t i = 0; i < length; ++i) {
      offsets[i] = static_cast<Offset>(indices.length());
      if (!used(i)) continue;
      for (Offset k = 0; k < view.value_length(i); ++k) indices.UnsafeAppend(static_cast<int64_t>(view.value_offset(i)) + k);
    }
    offsets[length] = static_cast<Offset>(total);
    ARROW_ASSIGN_OR_RAISE(const auto picked, indices.Finish());
    arrow::compute::ExecContext context(pool);
    ARROW_ASSIGN_OR_RAISE(const auto taken, arrow::compute::Take(values, picked, arrow::compute::TakeOptions::NoBoundsCheck(), &context));
    values = taken.make_array();
  }
  return arrow::MakeArray(arrow::ArrayData::Make(list_type, length, {std::move(validity), std::move(offsets_buffer)}, {values->data()}, view.null_count(), 0));
}

}  // namespace detail

/// A list-view array as the list array with the same lists.
///
/// Arrow C++ 27.0.0 has a cast for this that writes one offset too few, which leaves an array that fails
/// validation and that a driver would read past the end of. This writes them all.
inline arrow::Result<std::shared_ptr<arrow::Array>> SafeListViewToList(const arrow::Array& array, arrow::MemoryPool* pool = arrow::default_memory_pool()) {
  if (array.type_id() == arrow::Type::LIST_VIEW) {
    return detail::ListViewToList(static_cast<const arrow::ListViewArray&>(array), arrow::list(array.type()->field(0)), pool);
  }
  if (array.type_id() == arrow::Type::LARGE_LIST_VIEW) {
    return detail::ListViewToList(static_cast<const arrow::LargeListViewArray&>(array), arrow::large_list(array.type()->field(0)), pool);
  }
  return arrow::Status::TypeError("Not a list-view array: ", array.type()->ToString());
}

/// `array` in its NormalizedType. An array that is already of that type is returned as it is.
inline arrow::Result<std::shared_ptr<arrow::Array>> Normalize(const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* pool = arrow::default_memory_pool(),
                                                              Layouts layouts = Layouts::kPlain) {
  using arrow::Type;
  const auto target = NormalizedType(array->type(), layouts);
  if (SameType(*target, *array->type(), /*check_metadata=*/true)) return array;
  if (layouts == Layouts::kDuckDb) layouts = Layouts::kPlain;  // a column it cannot read is rewritten all the way
  const Layouts pick = PickedLayouts(layouts);
  arrow::compute::ExecContext context(pool);
  switch (array->type_id()) {
    case Type::STRING_VIEW:
    case Type::BINARY_VIEW:
    case Type::DECIMAL32:
    case Type::DECIMAL64:
    case Type::UINT64: {
      ARROW_ASSIGN_OR_RAISE(const auto plain, arrow::compute::Cast(arrow::Datum(array), target, arrow::compute::CastOptions::Safe(), &context));
      return plain.make_array();
    }
    case Type::DICTIONARY: {  // the dictionary in its plain type, picked from by the indices; a null index picks null
      const auto& coded = static_cast<const arrow::DictionaryArray&>(*array);
      ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(coded.dictionary(), pool, layouts));
      if (target->id() == Type::DICTIONARY) return std::make_shared<arrow::DictionaryArray>(target, coded.indices(), values);
      ARROW_ASSIGN_OR_RAISE(const auto picked,
                            arrow::compute::Take(arrow::Datum(values), arrow::Datum(coded.indices()), arrow::compute::TakeOptions::BoundsCheck(), &context));
      return picked.make_array();
    }
    case Type::RUN_END_ENCODED: {  // each run's value, picked once for every row the run covers
      const auto& runs = static_cast<const arrow::RunEndEncodedArray&>(*array);
      ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(runs.values(), pool, pick));
      const arrow::Array& ends = *runs.run_ends();
      const auto end_of = [&ends](int64_t run) -> int64_t {
        switch (ends.type_id()) {
          case Type::INT16: return static_cast<const arrow::Int16Array&>(ends).Value(run);
          case Type::INT32: return static_cast<const arrow::Int32Array&>(ends).Value(run);
          default: return static_cast<const arrow::Int64Array&>(ends).Value(run);
        }
      };
      arrow::Int64Builder picks(pool);
      ARROW_RETURN_NOT_OK(picks.Reserve(runs.length()));
      int64_t row = 0;
      for (int64_t run = runs.length() == 0 ? 0 : runs.FindPhysicalOffset(); row < runs.length(); ++run) {
        const int64_t end = run < ends.length() ? std::min(end_of(run) - runs.offset(), runs.length()) : row;
        if (end <= row) return arrow::Status::Invalid("A run-end encoded column has runs that do not cover its rows");
        for (; row < end; ++row) picks.UnsafeAppend(run);
      }
      ARROW_ASSIGN_OR_RAISE(const auto which, picks.Finish());
      ARROW_ASSIGN_OR_RAISE(const auto picked, arrow::compute::Take(arrow::Datum(values), arrow::Datum(which), arrow::compute::TakeOptions::BoundsCheck(), &context));
      return picked.make_array();
    }
    case Type::EXTENSION: {
      const auto storage = static_cast<const arrow::ExtensionArray&>(*array).storage();
      if (OpaqueName(*array->type()) != "citext") {
        ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(storage, pool, layouts));
        return target->id() == Type::EXTENSION ? arrow::ExtensionType::WrapArray(target, values) : values;
      }
      ARROW_ASSIGN_OR_RAISE(const auto text, arrow::compute::Cast(arrow::Datum(storage), arrow::utf8(), arrow::compute::CastOptions::Safe(), &context));
      return text.make_array();
    }
    case Type::LIST_VIEW:
    case Type::LARGE_LIST_VIEW: {  // the values first: they may have to be picked from
      ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(arrow::MakeArray(array->data()->child_data[0]), pool, pick));
      auto data = array->data()->Copy();
      data->child_data[0] = values->data();
      const auto item = array->type()->field(0)->WithType(values->type());
      data->type = array->type_id() == Type::LIST_VIEW ? arrow::list_view(item) : arrow::large_list_view(item);
      return SafeListViewToList(*arrow::MakeArray(data), pool);
    }
    default: {  // a list, map, struct or union: the same buffers around normalized children
      auto data = array->data()->Copy();
      for (auto& child : data->child_data) {
        ARROW_ASSIGN_OR_RAISE(const auto normalized, Normalize(arrow::MakeArray(child), pool, layouts));
        child = normalized->data();
      }
      data->type = target;
      return arrow::MakeArray(std::move(data));
    }
  }
}

// ============================================================================================ a table that is there already

namespace detail {

inline bool IsNumber(const arrow::DataType& type) { return arrow::is_integer(type.id()) || arrow::is_floating(type.id()) || arrow::is_decimal(type.id()); }
inline bool IsPlainText(const arrow::DataType& type) { return type.id() == arrow::Type::STRING || type.id() == arrow::Type::LARGE_STRING; }
inline bool IsPlainBinary(const arrow::DataType& type) {
  return type.id() == arrow::Type::BINARY || type.id() == arrow::Type::LARGE_BINARY || type.id() == arrow::Type::FIXED_SIZE_BINARY;
}

/// Whether ConvertTo turns every value of `from` into the same value of `to`, or refuses it.
inline bool Convertible(const arrow::DataType& from, const arrow::DataType& to) {
  using arrow::Type;
  const auto when = [](const arrow::DataType& type) { return arrow::is_date(type.id()) || arrow::is_time(type.id()) || type.id() == Type::TIMESTAMP; };
  if (IsNumber(from) && IsNumber(to)) return true;
  if (IsPlainText(from) && IsPlainText(to)) return true;
  if (IsPlainText(to)) return IsNumber(from) || when(from) || from.id() == Type::BOOL;
  if (IsPlainText(from)) return IsNumber(to) || when(to) || to.id() == Type::BOOL;
  if (to.id() == Type::BOOL) return arrow::is_integer(from.id());
  if (arrow::is_date(from.id())) return arrow::is_date(to.id()) || to.id() == Type::TIMESTAMP;
  if (from.id() == Type::TIMESTAMP) return to.id() == Type::TIMESTAMP || (to.id() == Type::DATE32 && static_cast<const arrow::TimestampType&>(from).timezone().empty());
  return arrow::is_time(from.id()) && arrow::is_time(to.id());
}

/// The metadata value `key` of a field, or an empty text.
inline std::string FieldMetadata(const arrow::Field& field, const char* key) {
  if (field.metadata() == nullptr) return {};
  const int at = field.metadata()->FindKey(key);
  return at < 0 ? std::string() : field.metadata()->value(at);
}

/// The precision and the scale of a PostgreSQL numeric(p, s), from the "type modifier" that has both in one number,
/// the scale in 11 bits with a sign. Nothing for a numeric without limits.
inline std::optional<std::pair<int, int>> NumericLimits(int modifier) {
  if (modifier < 4) return std::nullopt;
  const std::pair limits(((modifier - 4) >> 16) & 0xffff, (((modifier - 4) & 0x7ff) ^ 0x400) - 0x400);
  // PostgreSQL declares one digit at least. A file can say anything of its columns, and a decimal of no digits is not a type.
  return limits.first < 1 ? std::nullopt : std::optional(limits);
}

/// The type modifier of a PostgreSQL column, or -1.
inline int ModifierOf(const arrow::Field& column) {
  const std::string text = FieldMetadata(column, "POSTGRESQL:typmod");
  int modifier = -1;
  std::from_chars(text.data(), text.data() + text.size(), modifier);
  return modifier;
}

/// In what type to give PostgreSQL the values of a column, or nothing when there is no right one.
///
/// Its driver sends the bytes of a value as they are, and PostgreSQL takes any that have the length it
/// expects: the double 30.5 arrives in a bigint column as 4629278204471803904. So every pair of types is
/// either one that the two sides are known to agree on, or converted first, or refused. `name` is
/// PostgreSQL's name for the type of the column, `modifier` its limits, and `to` what the driver reads it as.
inline std::shared_ptr<arrow::DataType> TypeForPostgres(const std::shared_ptr<arrow::DataType>& from, const std::string& name, int modifier, const arrow::DataType& to) {
  using arrow::Type;
  const std::string extension = from->id() == Type::EXTENSION ? static_cast<const arrow::ExtensionType&>(*from).extension_name() : std::string();
  const auto converted = [&]() -> std::shared_ptr<arrow::DataType> { return Convertible(*from, to) ? to.GetSharedPtr() : nullptr; };
  if (OneOf(name, {"text", "varchar", "bpchar", "name", "citext"})) {
    return IsPlainText(*from) || extension == "arrow.json" ? from : (Convertible(*from, *arrow::utf8()) ? arrow::utf8() : nullptr);
  }
  if (name == "json" || name == "jsonb") return extension == "arrow.json" ? from : (IsPlainText(*from) ? arrow::extension::json(from) : nullptr);
  if (name == "uuid") {
    if (IsPlainText(*from)) return arrow::extension::uuid();
    return extension == "arrow.uuid" || (from->id() == Type::FIXED_SIZE_BINARY && from->byte_width() == 16) ? from : nullptr;
  }
  if (name == "bytea" || name == "xml") return IsPlainBinary(*from) || IsPlainText(*from) ? from : nullptr;
  if (name == "numeric") {
    if (!IsNumber(*from) && !IsPlainText(*from)) return nullptr;
    const auto limits = NumericLimits(modifier);
    if (limits && limits->second >= 0 && limits->first <= arrow::Decimal256Type::kMaxPrecision) {
      return limits->first <= arrow::Decimal128Type::kMaxPrecision ? arrow::decimal128(limits->first, limits->second) : arrow::decimal256(limits->first, limits->second);
    }
    return arrow::is_integer(from->id()) || arrow::is_decimal(from->id()) ? from : arrow::decimal256(76, 38);
  }
  if (name == "oid") return from->id() == Type::INT32 ? from : nullptr;
  if (name == "interval") return from->id() == Type::DURATION || from->id() == Type::INTERVAL_MONTH_DAY_NANO ? from : nullptr;
  if (name == "timestamp" || name == "timestamptz") {
    if (from->id() != Type::TIMESTAMP) return converted();
    const auto& timestamp = static_cast<const arrow::TimestampType&>(*from);
    return timestamp.unit() == arrow::TimeUnit::NANO ? arrow::timestamp(arrow::TimeUnit::MICRO, timestamp.timezone()) : from;  // the driver cuts nanoseconds off
  }
  if (name == "date") return from->id() == Type::DATE32 ? from : converted();
  if (name == "time") return from->id() == Type::TIME32 ? from : converted();
  if (name == "bool") return from->id() == Type::BOOL ? from : converted();
  if (OneOf(name, {"int2", "int4", "int8", "float4", "float8"})) return from->Equals(to) ? from : converted();
  if (name.starts_with("_") && arrow::is_list_like(to.id()) && arrow::is_list_like(from->id()) && from->id() != Type::MAP) {
    const auto item = TypeForPostgres(from->field(0)->type(), name.substr(1), modifier, *to.field(0)->type());
    return item == nullptr ? nullptr : (item->Equals(*from->field(0)->type()) ? from : arrow::list(item));
  }
  if (name.starts_with("unnamed<")) return from;  // PostgreSQL checks what it gets
  // An enum is read as text, and a domain as the type that it is made of.
  if (name != "money" && to.id() != Type::EXTENSION && !IsPlainBinary(to)) {
    return IsPlainText(to) ? TypeForPostgres(from, "text", -1, to) : (from->Equals(to) ? from : converted());
  }
  // Values that PostgreSQL handed out itself in its own format (inet, ranges) can go back to where they fit.
  return IsPlainBinary(*from) ? from : nullptr;
}

/// The same for DuckDB and MySQL. These convert by themselves, by value and without a word: 30.5 becomes 30, and a time the
/// day that it is on.
inline std::shared_ptr<arrow::DataType> TypeForOthers(const std::shared_ptr<arrow::DataType>& from, const std::shared_ptr<arrow::DataType>& to) {
  using arrow::Type;
  const auto plain = [](const arrow::DataType& each) {
    return IsNumber(each) || IsPlainText(each) || arrow::is_date(each.id()) || arrow::is_time(each.id()) || each.id() == Type::BOOL || each.id() == Type::TIMESTAMP;
  };
  const auto given = NormalizedType(from), wanted = NormalizedType(to);
  if (arrow::is_list_like(given->id()) && arrow::is_list_like(wanted->id()) && given->id() != Type::MAP && wanted->id() != Type::MAP) {
    const auto of = given->field(0)->type(), item = TypeForOthers(of, wanted->field(0)->type());
    return item == nullptr ? nullptr : (item->Equals(*of) ? from : arrow::list(item));
  }
  if ((given->id() == Type::STRUCT && wanted->id() == Type::STRUCT) || (given->id() == Type::MAP && wanted->id() == Type::MAP)) {
    // DuckDB puts fields where their names are, whatever the case of the letters. One that the column does not have it
    // leaves out without a word. The key and the value of a map go by their places.
    const bool map = given->id() == Type::MAP;
    arrow::FieldVector fields = map ? given->field(0)->type()->fields() : given->fields();
    const arrow::FieldVector& places = map ? wanted->field(0)->type()->fields() : wanted->fields();
    bool same = true;
    std::set<std::ptrdiff_t> taken;  // two fields whose names differ in case only would go to one place
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto place = map ? places.begin() + static_cast<std::ptrdiff_t>(i)
                             : std::find_if(places.begin(), places.end(), [&](const auto& each) { return arrow::internal::AsciiEqualsCaseInsensitive(each->name(), fields[i]->name()); });
      const auto type = place == places.end() || !taken.insert(place - places.begin()).second ? nullptr : TypeForOthers(fields[i]->type(), (*place)->type());
      if (type == nullptr) return nullptr;
      if (type->Equals(*fields[i]->type())) continue;
      fields[i] = fields[i]->WithType(type);
      same = false;
    }
    if (same) return from;
    if (!map) return arrow::struct_(std::move(fields));
    return std::make_shared<arrow::MapType>(fields[0], fields[1], static_cast<const arrow::MapType&>(*given).keys_sorted());
  }
  const bool flag = given->id() == Type::BOOL && arrow::is_integer(wanted->id());  // MySQL has no other type for it
  if (!plain(*given) || !plain(*wanted) || IsPlainText(*wanted) || flag || given->Equals(*wanted)) return from;
  if (!Convertible(*given, *wanted)) return nullptr;
  if (given->id() != Type::TIMESTAMP || wanted->id() != Type::TIMESTAMP) return wanted;
  // Whether the column has a time zone is for the database to deal with, as it does with an INSERT.
  return arrow::timestamp(static_cast<const arrow::TimestampType&>(*wanted).unit(), static_cast<const arrow::TimestampType&>(*given).timezone());
}

/// The same for a column of any table, once the driver has said what is in it.
inline arrow::Result<std::shared_ptr<arrow::DataType>> TypeForColumn(const std::shared_ptr<arrow::DataType>& from, const arrow::Field& column, Dialect dialect) {
  std::shared_ptr<arrow::DataType> type = from;
  std::string name = column.type()->ToString();
  if (dialect == Dialect::kPostgres) {
    name = FieldMetadata(column, "POSTGRESQL:type");
    type = TypeForPostgres(from, name, ModifierOf(column), *column.type());
  } else if (dialect != Dialect::kOther) {
    type = TypeForOthers(from, column.type());
  }
  if (type == nullptr) {
    return arrow::Status::Invalid("Column '", column.name(), "' of the table is ", name, ", and the rows have ", from->ToString(),
                                  " for it, which cannot be made into that without loss. Convert it in the query. Rows of a file go into a new table first, ",
                                  "and from there with INSERT ... SELECT");
  }
  return type;
}

/// How many digits of a second a column of a table keeps, or -1 when its type says that.
inline int DigitsOfSeconds(const arrow::Field& column, Dialect dialect) {
  if (dialect == Dialect::kPostgres && OneOf(FieldMetadata(column, "POSTGRESQL:type"), {"timestamp", "timestamptz", "time"})) return ModifierOf(column);
  const std::string digits = dialect == Dialect::kMySql ? FieldMetadata(column, "sql.fractional_seconds_precision") : std::string();
  return digits.size() == 1 && digits[0] >= '0' && digits[0] <= '9' ? digits[0] - '0' : -1;
}

/// Refuses times with more digits than a table keeps. Databases round them: 23:59:59.9 is the next day then.
inline arrow::Status CheckDigits(const arrow::Array& array, int digits) {
  using arrow::Type;
  if (digits < 0 || (array.type_id() != Type::TIMESTAMP && !arrow::is_time(array.type_id()))) return arrow::Status::OK();
  const arrow::DataType& type = *array.type();
  const auto unit = type.id() == Type::TIMESTAMP ? static_cast<const arrow::TimestampType&>(type).unit() : static_cast<const arrow::TimeType&>(type).unit();
  int64_t step = 1;
  for (int more = 3 * static_cast<int>(unit) - digits; more > 0; --more) step *= 10;
  if (step == 1) return arrow::Status::OK();
  const bool wide = type.id() != Type::TIME32;  // 64 bits, and not 32
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i) || (wide ? array.data()->GetValues<int64_t>(1)[i] : array.data()->GetValues<int32_t>(1)[i]) % step == 0) continue;
    ARROW_ASSIGN_OR_RAISE(const auto shown, array.GetScalar(i));
    return arrow::Status::Invalid(shown->ToString(), " has more than ", digits, " digits after the second");
  }
  return arrow::Status::OK();
}

/// Texts such as 6ba7b810-9dad-11d1-80b4-00c04fd430c8 as UUIDs.
inline arrow::Result<std::shared_ptr<arrow::Array>> UuidsOf(const arrow::Array& array, arrow::MemoryPool* pool) {
  arrow::FixedSizeBinaryBuilder bytes(arrow::fixed_size_binary(16), pool);
  ARROW_RETURN_NOT_OK(bytes.Reserve(array.length()));
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i)) {
      bytes.UnsafeAppendNull();
      continue;
    }
    const bool large = array.type_id() == arrow::Type::LARGE_STRING;
    const std::string_view text = large ? static_cast<const arrow::LargeStringArray&>(array).GetView(i) : static_cast<const arrow::StringArray&>(array).GetView(i);
    std::string hex;
    for (size_t k = 0; k < text.size(); ++k) {
      if (text.size() == 36 && (k == 8 || k == 13 || k == 18 || k == 23) && text[k] == '-') continue;
      hex += static_cast<char>(std::toupper(static_cast<unsigned char>(text[k])));  // the only case that ParseHexValues knows
    }
    uint8_t uuid[16];
    if (hex.size() != 32 || !arrow::ParseHexValues(hex, uuid).ok()) return arrow::Status::Invalid("'", text, "' is not a UUID");
    bytes.UnsafeAppend(uuid);
  }
  ARROW_ASSIGN_OR_RAISE(const auto storage, bytes.Finish());
  return arrow::ExtensionType::WrapArray(arrow::extension::uuid(), storage);
}

/// `array` as `type`, which MakePlan or TypeForColumn chose for it. Fails when a value would not be the same.
inline arrow::Result<std::shared_ptr<arrow::Array>> ConvertTo(const std::shared_ptr<arrow::Array>& given, const std::shared_ptr<arrow::DataType>& type,
                                                              arrow::MemoryPool* pool) {
  using arrow::Type;
  if (SameType(*given->type(), *type)) return given;
  if (given->null_count() == given->length()) return arrow::MakeArrayOfNull(type, given->length(), pool);
  ARROW_ASSIGN_OR_RAISE(const auto array, Normalize(given, pool));  // DuckDB gets some layouts as they are, and no cast knows all of them
  if (type->id() == Type::EXTENSION) {
    const bool uuids = IsPlainText(*array->type()) && static_cast<const arrow::ExtensionType&>(*type).extension_name() == "arrow.uuid";
    return uuids ? UuidsOf(*array, pool) : arrow::ExtensionType::WrapArray(type, array);
  }
  arrow::compute::ExecContext context(pool);
  const auto cast = [&](const arrow::Datum& values, const std::shared_ptr<arrow::DataType>& to) {
    return arrow::compute::Cast(values, to, arrow::compute::CastOptions::Safe(), &context);
  };
  // A copy has the items of these rows only: the array may be a slice of one that goes on, and a list that is null may
  // have items all the same, which nobody is to judge.
  const auto own_rows = [&]() -> arrow::Result<std::shared_ptr<arrow::Array>> {
    if (array->null_count() == 0) return arrow::Concatenate({array}, pool);
    arrow::Int64Builder all(pool);
    ARROW_RETURN_NOT_OK(all.Reserve(array->length()));
    for (int64_t i = 0; i < array->length(); ++i) all.UnsafeAppend(i);
    ARROW_ASSIGN_OR_RAISE(const auto rows, all.Finish());
    ARROW_ASSIGN_OR_RAISE(const auto taken, arrow::compute::Take(arrow::Datum(array), arrow::Datum(rows), arrow::compute::TakeOptions::NoBoundsCheck(), &context));
    return taken.make_array();
  };
  if (type->id() == Type::LIST && arrow::is_list_like(array->type_id())) {  // item by item, by the same rules
    ARROW_ASSIGN_OR_RAISE(const auto own, own_rows());
    ARROW_ASSIGN_OR_RAISE(const auto list, cast(own, arrow::list(array->type()->field(0)->type())));
    auto data = list.array()->Copy();
    ARROW_ASSIGN_OR_RAISE(const auto items, ConvertTo(arrow::MakeArray(data->child_data[0]), type->field(0)->type(), pool));
    data->child_data[0] = items->data();
    data->type = type;
    return arrow::MakeArray(std::move(data));
  }
  if ((type->id() == Type::STRUCT || type->id() == Type::MAP) && array->type_id() == type->id()) {  // field by field, in the same way
    ARROW_ASSIGN_OR_RAISE(const auto own, own_rows());
    auto data = own->data()->Copy();
    for (int i = 0; i < own->num_fields(); ++i) {
      const auto& wanted = type->field(i)->type();
      if (SameType(*own->type()->field(i)->type(), *wanted)) continue;  // and a union takes no nulls from outside
      std::shared_ptr<arrow::Array> part = arrow::MakeArray(data->child_data[static_cast<size_t>(i)]);
      // What is in the fields of a struct that is null does not count.
      if (type->id() == Type::STRUCT) ARROW_ASSIGN_OR_RAISE(part, static_cast<const arrow::StructArray&>(*own).GetFlattenedField(i, pool));
      ARROW_ASSIGN_OR_RAISE(const auto converted, ConvertTo(part, wanted, pool));
      if (converted->length() != own->length() && type->id() == Type::STRUCT) return arrow::Status::Invalid("A struct lost its rows while its fields were converted");
      data->child_data[static_cast<size_t>(i)] = converted->data();
    }
    data->type = type;
    return arrow::MakeArray(std::move(data));
  }
  arrow::Datum values(array);
  // By way of its digits a decimal becomes the nearest double. Arrow's own cast multiplies: 99.99 becomes 99.99000000000001.
  // Into a decimal the cast rounds a double, and asks an integer type for more digits than its values may have.
  const bool by_digits = arrow::is_decimal(array->type_id()) ? arrow::is_floating(type->id()) : IsNumber(*array->type()) && arrow::is_decimal(type->id());
  if (by_digits) ARROW_ASSIGN_OR_RAISE(values, cast(values, arrow::utf8()));
  if (IsPlainText(*values.type()) && arrow::is_time(type->id())) {  // Arrow reads a time only as a part of a timestamp
    ARROW_ASSIGN_OR_RAISE(values, cast(values, arrow::utf8()));     // which is what the texts are that it is joined with
    const arrow::Datum first_day(arrow::MakeScalar("1970-01-01")), blank(arrow::MakeScalar(" "));
    ARROW_ASSIGN_OR_RAISE(values, arrow::compute::CallFunction("binary_join_element_wise", {first_day, values, blank}, &context));
    ARROW_ASSIGN_OR_RAISE(values, cast(values, arrow::timestamp(static_cast<const arrow::TimeType&>(*type).unit())));
  }
  ARROW_ASSIGN_OR_RAISE(const auto made, cast(values, type));
  auto converted = made.make_array();
  if (type->id() == Type::FLOAT && array->type_id() == Type::DOUBLE) {  // the safe cast lets some things through
    const auto& wide = static_cast<const arrow::DoubleArray&>(*array);
    const auto& narrow = static_cast<const arrow::FloatArray&>(*converted);
    for (int64_t i = 0; i < wide.length(); ++i) {
      if (wide.IsValid(i) && std::isfinite(wide.Value(i)) && !std::isfinite(narrow.Value(i))) return arrow::Status::Invalid(wide.Value(i), " is too large");
    }
  }
  if ((type->id() == Type::BOOL && arrow::is_integer(array->type_id())) || (type->id() == Type::DATE32 && array->type_id() == Type::TIMESTAMP)) {
    ARROW_ASSIGN_OR_RAISE(const auto back, cast(converted, array->type()));
    const auto again = back.make_array();
    for (int64_t i = array->Equals(*again) ? array->length() : 0; i < array->length(); ++i) {
      if (array->RangeEquals(i, i + 1, i, *again)) continue;
      ARROW_ASSIGN_OR_RAISE(const auto shown, array->GetScalar(i));
      return arrow::Status::Invalid(shown->ToString(), type->id() == Type::BOOL ? " is neither 0 nor 1" : " has a time of day");
    }
  }
  return converted;
}

/// The decimal that a PostgreSQL numeric column is, given what the driver says about it, or null for any
/// other column. The driver hands numerics out as text, which would make a text column of a copy.
inline std::shared_ptr<arrow::DataType> NumericType(const arrow::Field& field, Dialect destination) {
  if (field.type()->id() == arrow::Type::LIST) {
    auto item = NumericType(*field.type()->field(0), destination);
    return item == nullptr ? nullptr : arrow::list(field.type()->field(0)->WithType(std::move(item)));
  }
  if (FieldMetadata(field, "ADBC:postgresql:typname") != "numeric" || destination == Dialect::kSqlite) return nullptr;
  if (const auto limits = NumericLimits(ModifierOf(field))) {
    const auto [precision, scale] = *limits;
    // PostgreSQL has scales below zero and above the precision (since 15). The decimals of other databases have not.
    if (destination != Dialect::kPostgres && (scale < 0 || scale > precision)) return nullptr;
    if (precision <= arrow::Decimal128Type::kMaxPrecision) return arrow::decimal128(precision, scale);
    if (precision <= arrow::Decimal256Type::kMaxPrecision && destination == Dialect::kPostgres) return arrow::decimal256(precision, scale);
    return nullptr;
  }
  // Without limits there is no one type for it, but in PostgreSQL itself any decimal becomes a numeric again.
  return destination == Dialect::kPostgres ? arrow::decimal256(76, 38) : nullptr;
}

inline bool HasNanoseconds(const arrow::DataType& type) {
  if (type.id() == arrow::Type::TIMESTAMP) return static_cast<const arrow::TimestampType&>(type).unit() == arrow::TimeUnit::NANO;
  return type.id() == arrow::Type::TIME64 && static_cast<const arrow::Time64Type&>(type).unit() == arrow::TimeUnit::NANO;
}

/// What a new table has in place of a type that its database does not have, as a sentence.
inline std::string RemarkOn(const arrow::Field& column, bool made_decimal, Dialect destination) {
  const bool list = column.type()->id() == arrow::Type::LIST;
  const arrow::Field& field = list ? *column.type()->field(0) : column;
  const std::string start = " Column " + column.name() + (list ? " has lists of PostgreSQL " : " is a PostgreSQL "), name = FieldMetadata(field, "POSTGRESQL:type");
  const bool numeric = FieldMetadata(field, "ADBC:postgresql:typname") == "numeric";
  if (destination == Dialect::kSqlite && !list && (numeric || arrow::is_decimal(column.type()->id()) || arrow::is_time(column.type()->id()))) {
    return " Column " + column.name() + " was written as text, which is how it sorts: SQLite has no type for " + (numeric ? "numeric" : column.type()->ToString()) + ".";
  }
  if (numeric && !made_decimal) {
    const bool wide = NumericLimits(ModifierOf(field)).has_value();
    return start + (wide ? "numeric with more digits than a decimal has there, and was written as text." : "numeric without fixed limits, and was written as text.");
  }
  if ((destination == Dialect::kPostgres || destination == Dialect::kMySql) && HasNanoseconds(*column.type())) {
    return " Column " + column.name() + " has nanoseconds in its type, and this database keeps microseconds: finer digits are cut off.";
  }
  if (IsOpaqueBytes(*field.type())) {
    if (!name.empty()) return start + name + ", and was written as the bytes that PostgreSQL has for it. To get text, cast it in the SQL.";
    // A type that some other source could not say more of. It is not PostgreSQL's, and nothing is known of its bytes.
    return " Column " + column.name() + (list ? " has lists of values" : " is") + " of a type that only its source knows (" + OpaqueName(*field.type()) +
           "), and was written as the bytes that the source has for it.";
  }
  if (name == "money") return start + "money, and was written as a whole number of its smallest unit. To get the amount, cast it to numeric in the SQL.";
  return {};
}

}  // namespace detail

// ============================================================================================ the stream a driver reads

struct IngestOptions {
  std::string table;
  std::optional<std::string> db_schema = std::nullopt;
  std::optional<std::string> catalog = std::nullopt;
  /// create, append, replace or create_append.
  std::string mode = "create";
  /// The table is for this connection only, and gone when it ends.
  bool temporary = false;
  /// The columns to write, in this order. Empty writes them all.
  std::vector<std::string> columns = {};
  /// Column names in the source, and what to call them in the table.
  std::vector<std::pair<std::string, std::string>> rename = {};
  int64_t max_rows = std::numeric_limits<int64_t>::max();
  /// 1 writes everything in one transaction. More writes side by side, without one.
  int parallel_connections = 1;
  /// Ends the ingest from another thread. What was written is undone as after any other failure.
  std::stop_token stop = {};
};

/// The ADBC value of an ingest mode, or null when there is no such mode.
inline const char* IngestModeOption(std::string_view mode) {
  if (mode == "create") return ADBC_INGEST_OPTION_MODE_CREATE;
  if (mode == "append") return ADBC_INGEST_OPTION_MODE_APPEND;
  if (mode == "replace") return ADBC_INGEST_OPTION_MODE_REPLACE;
  if (mode == "create_append") return ADBC_INGEST_OPTION_MODE_CREATE_APPEND;
  return nullptr;
}

/// The metadata of a table's field that says that the database computes the column.
inline constexpr const char* kGenerated = "generated";

/// One source, read by any number of connections. Each batch goes to exactly one of them.
class SharedCursor {
 public:
  SharedCursor(std::shared_ptr<arrow::RecordBatchReader> source, int64_t max_rows, std::stop_token stop = {})
      : source_(std::move(source)), left_(max_rows), stop_(std::move(stop)) {}

  /// The next batch with rows in it, or null when there are no more, or when anything has failed.
  ///
  /// The source is read no further than it takes to know the answer. A batch that had to be cut shows that
  /// there were more rows, and ends the reading there. Only when the rows asked for end exactly with a
  /// batch is one more read made, to learn whether the source had more.
  arrow::Status Next(std::shared_ptr<arrow::RecordBatch>* out) {
    const std::lock_guard lock(mutex_);
    asked_ = true;
    *out = nullptr;
    while (!done_) {
      std::shared_ptr<arrow::RecordBatch> batch;
      const arrow::Status read = stop_.stop_requested() ? arrow::Status::Cancelled("The call was cancelled") : source_->ReadNext(&batch);
      if (!read.ok()) {
        done_ = true;
        if (error_.ok()) error_ = read;
        return read;
      }
      if (!batch) {
        done_ = true;
      } else if (batch->num_rows() == 0) {
        continue;
      } else if (left_ == 0) {
        done_ = truncated_ = true;
      } else {
        if (batch->num_rows() > left_) {
          batch = batch->Slice(0, left_);
          done_ = truncated_ = true;
        }
        left_ -= batch->num_rows();
        rows_ += batch->num_rows();
        *out = std::move(batch);
        return arrow::Status::OK();
      }
    }
    return arrow::Status::OK();
  }

  /// Ends the stream for every reader, and keeps the first reason.
  void Fail(const arrow::Status& why) {
    const std::lock_guard lock(mutex_);
    done_ = true;
    if (error_.ok()) error_ = why;
  }

  [[nodiscard]] arrow::Status error() const {
    const std::lock_guard lock(mutex_);
    return error_;
  }
  /// Whether anybody has asked for rows. A driver makes the table before it does.
  [[nodiscard]] bool asked() const {
    const std::lock_guard lock(mutex_);
    return asked_;
  }
  /// Rows handed to readers so far.
  [[nodiscard]] int64_t rows() const {
    const std::lock_guard lock(mutex_);
    return rows_;
  }
  /// Whether the source had more rows than max_rows.
  [[nodiscard]] bool truncated() const {
    const std::lock_guard lock(mutex_);
    return truncated_;
  }

 private:
  mutable std::mutex mutex_;
  std::shared_ptr<arrow::RecordBatchReader> source_;
  int64_t left_;
  std::stop_token stop_;
  int64_t rows_ = 0;
  bool asked_ = false, done_ = false, truncated_ = false;
  arrow::Status error_;
};

/// What one connection's driver reads: the chosen columns, renamed, in types it can store.
class IngestStreamAdapter final : public arrow::RecordBatchReader {
 public:
  /// How every batch is changed. Made once, so that all connections write the same table.
  struct Plan {
    std::shared_ptr<arrow::Schema> schema;           // what the driver gets
    std::vector<int> columns;                        // where each of its columns is in the source
    std::vector<std::shared_ptr<arrow::DataType>> types;  // what each is after its layout was rewritten
    std::vector<bool> empty;                         // whether it has nothing but nulls, by its type
    std::vector<int> digits;                         // how many digits of a second the table keeps, or -1
    Layouts layouts = Layouts::kPlain;
    bool validate = false;
    bool fitted = false;   // to a table that is there
    bool partial = false;  // the table has columns that the rows do not fill, and its driver goes by position
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    std::vector<std::string> remarks;  // for the caller, column by column: what became of one that is not what it was
  };

  /// `validate` for a source outside this process.
  static arrow::Result<Plan> MakePlan(const arrow::Schema& source, const IngestOptions& options, Dialect dialect, bool validate,
                                      arrow::MemoryPool* pool = arrow::default_memory_pool()) {
    Plan plan;
    plan.layouts = LayoutsFor(dialect);
    plan.validate = validate;
    plan.pool = pool;
    // A join gives two columns one name, and an answer shows them apart: "id" and "id_2". Those are their names here, too,
    // for `columns`, for `rename` and in the table.
    const std::vector<std::string> shown = mcp::jsonld_arrow::UniqueFieldNames(source.fields());
    if (options.columns.empty()) {
      for (int i = 0; i < source.num_fields(); ++i) plan.columns.push_back(i);
    } else {
      for (const auto& name : options.columns) {
        const auto at = std::find(shown.begin(), shown.end(), name);
        if (at == shown.end()) return arrow::Status::Invalid("The source has no column named '", name, "'");
        plan.columns.push_back(static_cast<int>(at - shown.begin()));
      }
    }
    if (plan.columns.empty()) return arrow::Status::Invalid("The source has no columns to write");
    arrow::FieldVector fields;
    std::unordered_set<std::string> names;
    std::vector<bool> renamed(options.rename.size(), false);
    for (const int index : plan.columns) {
      auto field = source.field(index)->WithName(shown[static_cast<size_t>(index)]);
      for (size_t r = 0; r < options.rename.size(); ++r) {
        if (options.rename[r].first != shown[static_cast<size_t>(index)]) continue;
        if (options.rename[r].second.empty()) return arrow::Status::Invalid("A column cannot be renamed to nothing");
        field = field->WithName(options.rename[r].second);
        renamed[r] = true;
      }
      if (!names.insert(field->name()).second) return arrow::Status::Invalid("Two columns of the table would be named '", field->name(), "'");
      plan.types.push_back(NormalizedType(field->type(), plan.layouts));
      plan.empty.push_back(field->type()->id() == arrow::Type::NA);
      plan.digits.push_back(-1);
      auto type = detail::NumericType(*field, dialect);
      plan.remarks.push_back(detail::RemarkOn(*field, type != nullptr, dialect));
      if (type == nullptr) type = plan.types.back();
      if (dialect == Dialect::kSqlite && (arrow::is_decimal(type->id()) || arrow::is_time(type->id()))) type = arrow::utf8();
      // A column of nothing but nulls: DuckDB would make one that never takes a value. In SQLite it has no type, and takes every value as it is.
      if (type->id() == arrow::Type::NA && dialect != Dialect::kSqlite) type = arrow::utf8();
      fields.push_back(field->WithType(std::move(type)));
    }
    for (size_t r = 0; r < renamed.size(); ++r) {
      if (!renamed[r]) return arrow::Status::Invalid("'rename' names '", options.rename[r].first, "', which is not a column being written");
    }
    plan.schema = arrow::schema(std::move(fields));
    return plan;
  }

  /// Fits a plan to the table that its rows are added to: the columns in the table's order, and their values
  /// in its types. Columns are matched by name. Some drivers go by position and do not notice: for them the
  /// plan is `partial` when the table has more columns, and the rows have to go another way.
  ///
  /// Of a database this program knows nothing about, it does not know either whether a missing column is
  /// a mistake. When the names there do not match one to one, the plan is left for the driver to judge.
  static arrow::Status FitInto(const arrow::Schema& table, Dialect dialect, Plan* plan) {
    const bool by_position = dialect == Dialect::kDuckDb || dialect == Dialect::kMySql;
    const auto same = [&](const std::string& a, const std::string& b) { return a == b || (dialect != Dialect::kPostgres && Lower(a) == Lower(b)); };
    Plan fitted = *plan;
    fitted.columns.clear();
    fitted.types.clear();
    fitted.empty.clear();
    fitted.digits.clear();
    fitted.remarks.clear();
    arrow::FieldVector fields;
    std::vector<bool> placed(plan->columns.size(), false);
    for (const auto& column : table.fields()) {
      const std::string postgres = detail::FieldMetadata(*column, "POSTGRESQL:type");
      const bool generated = detail::FieldMetadata(*column, kGenerated) == "true";
      size_t at = 0;
      while (at < placed.size() && (placed[at] || !same(plan->schema->field(static_cast<int>(at))->name(), column->name()))) ++at;
      if (at == placed.size()) {
        if (dialect == Dialect::kOther) return arrow::Status::OK();
        // It gets its default, or is computed. DuckDB's driver does not count columns that are.
        fitted.partial = fitted.partial || (by_position && !(generated && dialect == Dialect::kDuckDb));
        continue;
      }
      if (generated) {
        return arrow::Status::Invalid("Column '", column->name(), "' of the table is computed by the database and takes no values. Leave it out with 'columns'");
      }
      placed[at] = true;
      const auto& field = plan->schema->field(static_cast<int>(at));
      std::shared_ptr<arrow::DataType> type;
      if (plan->empty[at]) {
        // Nulls fit everywhere, in a type that the driver can write there. It reads a numeric as text, and cannot write one from text.
        const auto number = arrow::decimal128(38, 0);
        type = postgres == "numeric" ? number : (postgres == "_numeric" ? arrow::list(number) : NormalizedType(column->type(), plan->layouts));
      } else {
        // What was text before it was made a decimal is text again for a text column.
        ARROW_ASSIGN_OR_RAISE(type, detail::TypeForColumn(detail::IsPlainText(*column->type()) ? plan->types[at] : field->type(), *column, dialect));
      }
      // The remarks are about a new table. Money and the bytes of other types are the same in any.
      const bool still_true = detail::FieldMetadata(*field, "POSTGRESQL:type") == "money" || detail::IsPlainBinary(*column->type());
      std::string remark = still_true ? plan->remarks[at] : std::string();
      const arrow::DataType& given = *plan->types[at];
      const bool zoned = given.id() == arrow::Type::TIMESTAMP && !static_cast<const arrow::TimestampType&>(given).timezone().empty();
      if (postgres == "timestamptz" && !zoned && (arrow::is_date(given.id()) || given.id() == arrow::Type::TIMESTAMP)) {
        remark += " Column " + column->name() + " has a time zone in the table and none in the rows: its times were taken as UTC.";
      }
      fields.push_back(field->WithType(std::move(type)));
      fitted.columns.push_back(plan->columns[at]);
      fitted.types.push_back(plan->types[at]);
      fitted.empty.push_back(plan->empty[at]);
      fitted.digits.push_back(detail::DigitsOfSeconds(*column, dialect));
      fitted.remarks.push_back(std::move(remark));
    }
    for (size_t at = 0; at < placed.size(); ++at) {
      if (placed[at]) continue;
      if (dialect == Dialect::kOther) return arrow::Status::OK();
      std::string known;
      for (int i = 0; i < std::min(table.num_fields(), 200); ++i) known += (i == 0 ? "" : ", ") + table.field(i)->name();
      return arrow::Status::Invalid("The table has no column named '", plan->schema->field(static_cast<int>(at))->name(), "'. It has: ", known);
    }
    fitted.schema = arrow::schema(std::move(fields));
    fitted.fitted = true;
    *plan = std::move(fitted);
    return arrow::Status::OK();
  }

  IngestStreamAdapter(std::shared_ptr<SharedCursor> cursor, Plan plan) : cursor_(std::move(cursor)), plan_(std::move(plan)) {}

  std::shared_ptr<arrow::Schema> schema() const override { return plan_.schema; }

  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    std::shared_ptr<arrow::RecordBatch> batch;
    ARROW_RETURN_NOT_OK(cursor_->Next(&batch));
    *out = nullptr;
    if (!batch) return arrow::Status::OK();
    const arrow::Status converted = Convert(*batch, out);
    if (!converted.ok()) cursor_->Fail(converted);  // the reason the driver gets is short; this one is kept whole
    return converted;
  }

 private:
  arrow::Status Convert(const arrow::RecordBatch& batch, std::shared_ptr<arrow::RecordBatch>* out) const {
    if (plan_.validate) {
      if (const arrow::Status valid = batch.ValidateFull(); !valid.ok()) {
        return arrow::Status::Invalid("The source sent data that is not valid Arrow (", valid.message(), ")");
      }
    }
    arrow::ArrayVector arrays;
    for (size_t at = 0; at < plan_.columns.size(); ++at) {
      const int index = plan_.columns[at];
      if (index >= batch.num_columns()) return arrow::Status::Invalid("The source changed its columns between batches");
      ARROW_ASSIGN_OR_RAISE(auto array, Normalize(batch.column(index), plan_.pool, plan_.layouts));
      if (!SameType(*array->type(), *plan_.types[at])) return arrow::Status::Invalid("The source changed its columns between batches");
      const auto& field = plan_.schema->field(static_cast<int>(at));
      auto converted = detail::ConvertTo(array, field->type(), plan_.pool);
      if (converted.ok()) {
        if (const arrow::Status fits = detail::CheckDigits(**converted, plan_.digits[at]); !fits.ok()) converted = fits;
      }
      if (converted.status().IsOutOfMemory()) return converted.status();
      if (!converted.ok()) {
        return arrow::Status::Invalid("Column '", field->name(), "' is ", plan_.fitted ? "" : "written as ", field->type()->ToString(), plan_.fitted ? " in the table" : "",
                                      ", and a value does not fit that: ", converted.status().message());
      }
      arrays.push_back(std::move(*converted));
    }
    *out = arrow::RecordBatch::Make(plan_.schema, batch.num_rows(), std::move(arrays));
    return arrow::Status::OK();
  }

  std::shared_ptr<SharedCursor> cursor_;
  Plan plan_;
};

// ============================================================================================ the ingest

/// Releases an exported stream that no driver took.
class ArrowArrayStreamGuard {
 public:
  explicit ArrowArrayStreamGuard(ArrowArrayStream* stream) : stream_(stream) {}
  ArrowArrayStreamGuard(const ArrowArrayStreamGuard&) = delete;
  ArrowArrayStreamGuard& operator=(const ArrowArrayStreamGuard&) = delete;
  ~ArrowArrayStreamGuard() {
    if (stream_ != nullptr && stream_->release != nullptr) stream_->release(stream_);
  }
  /// The stream belongs to someone else now.
  void Disarm() { stream_ = nullptr; }

 private:
  ArrowArrayStream* stream_;
};

/// Gives one connection's driver a stream and has it write the stream into the table.
inline arrow::Status BindAndExecute(Connection& connection, std::shared_ptr<arrow::RecordBatchReader> reader, const IngestOptions& options, const char* mode,
                                    int64_t* rows_affected) {
  ARROW_ASSIGN_OR_RAISE(const auto statement, Statement::Make(connection));
  const Interrupter on_stop(options.stop, [&statement] { statement->Cancel(); });
  ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_TABLE, options.table));
  ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_MODE, mode));
  if (options.db_schema) ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_DB_SCHEMA, *options.db_schema));
  if (options.catalog) ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_CATALOG, *options.catalog));
  if (options.temporary) ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TEMPORARY, ADBC_OPTION_VALUE_ENABLED));

  ArrowArrayStream stream{};
  ARROW_RETURN_NOT_OK(arrow::ExportRecordBatchReader(std::move(reader), &stream));
  ArrowArrayStreamGuard guard(&stream);
  Problem problem;
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementBindStream(statement->get(), &stream, problem.slot()), "The driver did not take the rows"));
  guard.Disarm();  // the driver releases the stream from here on, at the latest with the statement
  if (options.stop.stop_requested()) return arrow::Status::Cancelled("The call was cancelled");  // before there was anything to stop
  // No result stream is asked for: the statement only writes.
  return problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), nullptr, rows_affected, problem.slot()), "The database did not accept the rows");
}

/// Runs a statement that returns nothing.
inline arrow::Status Execute(Connection& connection, const std::string& sql, const std::stop_token& stop = {}, int64_t* rows_affected = nullptr) {
  ARROW_ASSIGN_OR_RAISE(const auto statement, Statement::Make(connection));
  const Interrupter on_stop(stop, [&statement] { statement->Cancel(); });
  ARROW_RETURN_NOT_OK(statement->SetQuery(sql));
  if (stop.stop_requested()) return arrow::Status::Cancelled("The call was cancelled");
  Problem problem;
  return problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), nullptr, rows_affected, problem.slot()), "The database refused");
}

/// A name, or a text, as `dialect` has them in SQL.
inline std::string QuotedName(const std::string& name, Dialect dialect) {
  const char quote = dialect == Dialect::kMySql ? '`' : '"';
  std::string out(1, quote);
  for (const char c : name) out += c == quote ? std::string(2, c) : std::string(1, c);
  return out + quote;
}
inline std::string QuotedText(const std::string& text, Dialect dialect) {
  std::string out = "'";
  for (const char c : text) out += c == '\'' || (c == '\\' && dialect == Dialect::kMySql) ? std::string(2, c) : std::string(1, c);
  return out + "'";
}

/// `name` in the catalog and the schema that were asked for.
inline std::string QualifiedName(const IngestOptions& options, const std::string& name, Dialect dialect) {
  std::string out;
  if (options.catalog) out += QuotedName(*options.catalog, dialect) + ".";
  if (options.db_schema && dialect != Dialect::kMySql) out += QuotedName(*options.db_schema, dialect) + ".";
  return out + QuotedName(name, dialect);
}

/// The columns of the table that is written to, with what its driver leaves out as metadata of the fields. Null
/// when there is no such table. `db_schema` is set to where PostgreSQL finds it, if that was not said.
inline std::shared_ptr<arrow::Schema> TableThatIsThere(Connection& connection, const IngestOptions& options, std::optional<std::string>* db_schema) {
  const Dialect dialect = connection.dialect();
  const auto table = connection.TableSchema(options.catalog, options.db_schema, options.table);
  const auto parts = [](std::string_view text, char by) {
    std::vector<std::string> found;
    while (!text.empty()) {
      const size_t end = std::min(text.find(by), text.size());
      found.emplace_back(text.substr(0, end));
      text.remove_prefix(std::min(end + 1, text.size()));
    }
    return found;
  };
  std::map<std::string, std::vector<std::pair<std::string, std::string>>> more;  // by the names of the columns
  if (dialect == Dialect::kPostgres) {
    // Of a domain the type that it is made of, and of an enum that it is read as text. A column whose type has no limits may be of a domain that has.
    IngestOptions named = options;
    named.catalog.reset();
    const std::string found = connection.TextOf(
        "with recursive c as (select a.attnum as at, a.attname as name, a.atttypid as type, a.atttypmod as mod, t.relnamespace as within from pg_catalog.pg_attribute a "
        "join pg_catalog.pg_class t on t.oid = a.attrelid where a.attrelid = pg_catalog.to_regclass(" +
        QuotedText(QualifiedName(named, options.table, dialect), dialect) +
        ") and a.attnum > 0 and not a.attisdropped union all select c.at, c.name, y.typbasetype, case when c.mod < 0 then y.typtypmod else c.mod end, c.within from c "
        "join pg_catalog.pg_type y on y.oid = c.type where y.typtype = 'd') select n.nspname || chr(30) || string_agg(c.name || chr(31) || case y.typtype when 'e' then 'text' "
        "else y.typname end || chr(31) || c.mod, chr(30) order by c.at) from c join pg_catalog.pg_type y on y.oid = c.type join pg_catalog.pg_namespace n on n.oid = c.within "
        "where y.typtype <> 'd' group by n.nspname");
    const auto records = parts(found, '\x1e');
    if (!options.db_schema) *db_schema = records.empty() ? connection.TextOf("select current_schema()::text") : records[0];
    if (*db_schema && (*db_schema)->empty()) db_schema->reset();
    for (size_t i = 1; i < records.size(); ++i) {
      if (const auto column = parts(records[i], '\x1f'); column.size() == 3) more[column[0]] = {{"POSTGRESQL:type", column[1]}, {"POSTGRESQL:typmod", column[2]}};
    }
  } else if (table != nullptr && (dialect == Dialect::kDuckDb || dialect == Dialect::kMySql)) {
    const bool duckdb = dialect == Dialect::kDuckDb;
    const auto within = [&](const std::optional<std::string>& given, const char* current) { return given ? QuotedText(*given, dialect) : std::string(current); };
    const std::string found = connection.TextOf(
        (duckdb ? "select string_agg(column_name, chr(31)) from information_schema.columns where is_generated = 'ALWAYS' and table_catalog = " +
                      within(options.catalog, "current_database()") + " and table_schema = " + within(options.db_schema, "current_schema()") + " and lower(table_name) = lower("
                : "select cast(group_concat(column_name separator '\x1f') as char) from information_schema.columns where generation_expression <> '' and table_schema = " +
                      within(options.catalog, "database()") + " and table_name = (") +
        QuotedText(options.table, dialect) + ")");
    for (const std::string& name : parts(found, '\x1f')) more[name] = {{kGenerated, "true"}};
  }
  if (table == nullptr || more.empty()) return table;
  arrow::FieldVector fields = table->fields();
  for (auto& field : fields) {
    const auto known = more.find(field->name());
    if (known == more.end()) continue;
    auto metadata = field->metadata() ? field->metadata()->Copy() : std::make_shared<arrow::KeyValueMetadata>();
    for (const auto& [key, value] : known->second) (void)metadata->Set(key, value);
    field = field->WithMetadata(std::move(metadata));
  }
  return arrow::schema(std::move(fields), table->metadata());
}

/// The tables that a load makes in MySQL.
///
/// MySQL ends the transaction whenever a table is made, dropped or renamed. A load that makes a new table is
/// therefore undone by dropping it. One that replaces a table goes into a table of its own, which takes the name in
/// one step when it is complete: otherwise a failure half way would leave neither the old rows nor the new ones.
class MySqlTables {
 public:
  MySqlTables(std::shared_ptr<Database> database, Connection& connection, const IngestOptions& options)
      : database_(std::move(database)), connection_(&connection), options_(options) {
    std::random_device random;
    name_ = "mcp_load";
    for (int i = 0; i < 4; ++i) name_ += "_" + std::to_string(random());
  }

  /// A name that no other table has.
  [[nodiscard]] const std::string& name() const { return name_; }
  [[nodiscard]] std::string old() const { return name_ + "_old"; }

  /// Learns which connection this is, to be able to end it.
  void Learn() { id_ = connection_->TextOf("select cast(connection_id() as char)"); }

  /// Whether this user may put one table in the place of another. Asks MySQL to rename one that is not there: it
  /// looks at the rights first.
  arrow::Status Prepare() {
    const arrow::Status asked = Execute(*connection_, "RENAME TABLE " + Quoted(name_) + " TO " + Quoted(old()));
    if (asked.message().find("SQLSTATE 42000") == std::string::npos) return arrow::Status::OK();  // it says 42S02: there is no such table
    return arrow::Status::Invalid("To replace a table this server loads the rows beside it first, which takes the rights CREATE, INSERT, ALTER and DROP for the whole database (",
                                  asked.message(), "). Nothing was changed. Without them, DELETE the rows and append");
  }

  /// Puts the loaded table where it belongs, in one step for everyone who reads that table, and removes the one
  /// that was there. If that one has to stay, because another table refers to it, everything is put back.
  /// `known` is false if it cannot be told whether the table was replaced, and `left` the name of the old table if
  /// it is still there.
  arrow::Status TakePlace(bool* known, std::string* left) {
    const std::string here = Quoted(options_.table), mine = Quoted(name_), old_one = Quoted(old());
    const arrow::Status renamed = Execute(*connection_, "RENAME TABLE " + here + " TO " + old_one + ", " + mine + " TO " + here, options_.stop);
    if (!renamed.ok() || options_.stop.stop_requested()) {
      // MySQL may have done it all the same. While it waits for others to finish with the table, it does not notice that
      // nobody waits for the answer.
      const std::string there = Tables(old());
      *known = !there.empty();
      if (there != "1") return renamed.ok() ? arrow::Status::IOError("The connection was lost") : renamed;
      if (options_.stop.stop_requested()) {
        ARROW_RETURN_NOT_OK(PutBack());
        return arrow::Status::Cancelled("The call was cancelled");
      }
    }
    const arrow::Status dropped = Execute(*connection_, "DROP TABLE " + old_one);
    if (dropped.ok()) return dropped;
    if (PutBack().ok()) return dropped;
    *left = old();
    return arrow::Status::OK();
  }

  /// Whether a statement that was to make a table has done so although it failed: there is one, and it has no rows. To
  /// ask for the rows of a table that somebody else is just making would mean to wait for that. Nothing if there is one
  /// and this user may not see its rows.
  std::optional<bool> HasMade(const std::string& table) {
    if (Tables(table) != "1") return false;
    const std::string rows = connection_->TextOf("select cast(count(*) as char) from (select 1 from " + Quoted(table) + " limit 1) r");
    return rows.empty() ? std::nullopt : std::optional(rows == "0");
  }

  /// False if the table could not be removed.
  bool Drop(const std::string& table) { return Working() && Execute(*connection_, "DROP TABLE IF EXISTS " + Quoted(table)).ok(); }

  /// The engine of the table that is written to, if it has no transactions. Empty for any other.
  std::string EngineWithoutTransactions() {
    return connection_->TextOf(
        "select t.engine from information_schema.tables t join information_schema.engines e on e.engine = t.engine where e.transactions <> 'YES' and "
        "t.table_schema = " +
        Within() + " and t.table_name = " + QuotedText(options_.table, Dialect::kMySql));
  }

 private:
  [[nodiscard]] std::string Quoted(const std::string& name) const { return QualifiedName(options_, name, Dialect::kMySql); }
  [[nodiscard]] std::string Within() const { return options_.catalog ? QuotedText(*options_.catalog, Dialect::kMySql) : "database()"; }

  /// How many tables have that name: "0" or "1". Empty if it cannot be told.
  std::string Tables(const std::string& name) {
    return Working() ? connection_->TextOf("select cast(count(*) as char) from information_schema.tables where table_schema = " + Within() + " and table_name = " +
                                           QuotedText(name, Dialect::kMySql))
                     : std::string();
  }

  arrow::Status PutBack() {
    const std::string here = Quoted(options_.table);
    return Execute(*connection_, "RENAME TABLE " + here + " TO " + Quoted(name_) + ", " + Quoted(old()) + " TO " + here);
  }

  /// Whether there is a connection to go on with. A load that was stopped may have lost its own. Then what MySQL still
  /// does there is ended first.
  bool Working() {
    const char* here = "select 'here'";
    if (connection_->TextOf(here) == "here") return true;
    auto another = Connection::Open(database_);
    if (!another.ok()) return false;
    another_ = std::move(*another);
    connection_ = another_.get();
    if (!id_.empty()) {
      (void)Execute(*connection_, "KILL " + id_);
      for (int i = 0; i < 100 && connection_->TextOf("select cast(count(*) as char) from information_schema.processlist where id = " + id_) == "1"; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      id_.clear();
    }
    return connection_->TextOf(here) == "here";
  }

  std::shared_ptr<Database> database_;
  Connection* connection_;
  std::unique_ptr<Connection> another_;
  const IngestOptions& options_;
  std::string name_, id_;
};

struct IngestOutcome {
  int64_t rows_written = 0;    // rows the driver or drivers were given
  int64_t rows_affected = -1;  // what the database counted, when it says
  bool truncated = false;      // the source had more rows than max_rows
  bool transactional = false;  // everything was written in one transaction
  bool staged = false;         // everything was written to a table of its own, which then took the name
  int connections = 1;
  std::string vendor;  // what the database calls itself
  std::string remark;  // anything else the caller should know, as sentences
  std::shared_ptr<arrow::Schema> schema;  // the columns as they were written
};

/// Writes a stream into a table of the database that `target` names.
///
/// With one connection the whole ingest is one transaction where the database has them, so a failure
/// half way leaves nothing behind. With more, the table is first made with no rows in it, and then every
/// connection appends batches as it gets them: faster on a database server, in no particular order, and
/// what was written before a failure stays.
inline arrow::Result<IngestOutcome> IngestStream(const Target& target, std::shared_ptr<arrow::RecordBatchReader> source, const IngestOptions& options,
                                                 bool validate, arrow::MemoryPool* pool = arrow::default_memory_pool()) {
  if (IngestModeOption(options.mode) == nullptr) return arrow::Status::Invalid("'mode' is create, append, replace or create_append");
  if (options.table.empty()) return arrow::Status::Invalid("'table' is required");

  ARROW_ASSIGN_OR_RAISE(const auto database, Database::Open(target, options.stop));
  database->Describe(target);
  // What has to be asked first is asked on a connection of its own, which is closed again before the load gets one.
  // PostgreSQL's driver 1.12 begins no transaction on a connection that has answered a question, and does not say so. Every
  // statement of the load would then stay, whatever became of the rest, and a table that was to be replaced would be gone.
  ARROW_ASSIGN_OR_RAISE(auto asking, Connection::Open(database));

  IngestOutcome outcome;
  outcome.vendor = asking->VendorName();
  const Dialect dialect = asking->dialect();
  ARROW_ASSIGN_OR_RAISE(auto plan, IngestStreamAdapter::MakePlan(*source->schema(), options, dialect, validate, pool));

  // What is there already decides how the rows have to look. SQLite is left alone: its columns take any
  // value, its driver goes by name, and what it says about types is a guess from the first rows.
  IngestOptions writing = options;
  const auto existing = TableThatIsThere(*asking, options, &writing.db_schema);
  asking.reset();
  std::vector<std::unique_ptr<Connection>> connections;
  ARROW_ASSIGN_OR_RAISE(auto first, Connection::Open(database));
  connections.push_back(std::move(first));
  Connection& main = *connections[0];
  const bool adds = options.mode == "append" || (options.mode == "create_append" && existing != nullptr);
  if (adds && existing != nullptr && dialect != Dialect::kSqlite) ARROW_RETURN_NOT_OK(IngestStreamAdapter::FitInto(*existing, dialect, &plan));
  outcome.schema = plan.schema;
  for (const std::string& remark : plan.remarks) outcome.remark += remark;
  if (dialect == Dialect::kPostgres && !options.db_schema && writing.db_schema && *writing.db_schema != "public") {
    outcome.remark += " The table is in the schema " + *writing.db_schema + ".";
  }

  outcome.connections = std::clamp(options.parallel_connections, 1, 16);
  const auto one_connection = [&](const char* why) {
    if (outcome.connections > 1) outcome.remark += std::string(" One connection was used, because ") + why;
    outcome.connections = 1;
  };
  if (dialect == Dialect::kSqlite) one_connection("SQLite has one writer at a time.");

  MySqlTables mysql(database, main, options);
  bool atomic = true;
  if (dialect == Dialect::kMySql) {
    if (options.mode == "create" && existing != nullptr) return arrow::Status::Invalid("Table '", options.table, "' already exists");
    writing.mode = adds ? "append" : "create";  // making a table that is there ends the transaction as well
    outcome.staged = options.mode == "replace" && existing != nullptr;
    if (!adds) mysql.Learn();
    if (outcome.staged) {
      ARROW_RETURN_NOT_OK(mysql.Prepare());
      writing.table = mysql.name();
    }
    if (const std::string engine = adds ? mysql.EngineWithoutTransactions() : std::string(); !engine.empty()) {
      atomic = false;
      outcome.remark += " Tables of the engine " + engine + " have no transactions.";
    }
  }
  if (plan.partial) {
    // The driver writes to all columns, in their order. So the rows go into a temporary table, and from there to the
    // columns that they have. That is one transaction, too: MySQL does not end it for a temporary table.
    one_connection("the table has columns that the rows do not have.");
    writing.table = mysql.name();
    writing.mode = "create";
    writing.temporary = true;
    writing.db_schema.reset();
    if (dialect != Dialect::kMySql) writing.catalog.reset();
  }
  const char* mode = IngestModeOption(writing.mode);
  const auto cursor = std::make_shared<SharedCursor>(std::move(source), options.max_rows, options.stop);

  // Says what state the table is in: that is what decides whether to simply try again.
  const bool makes = dialect == Dialect::kMySql && !adds;  // a table that a rollback does not remove
  std::optional<bool> made = false;                         // nothing if that cannot be told
  const auto failed = [&](const arrow::Status& why, const std::string& state) {
    const arrow::Status reason = cursor->error().ok() ? why : cursor->error();  // the source's own words, when it was the source
    if (!makes) return arrow::Status::IOError(reason.message(), " (", state, ")");
    if (!made) {
      return arrow::Status::IOError(reason.message(), " (no rows were written. There is a table '", writing.table, "' now that this user may not read. If this call made it, it is empty)");
    }
    if (!*made || mysql.Drop(writing.table)) {
      return arrow::Status::IOError(reason.message(), outcome.staged ? " (the rows went into a table of their own, which is gone again: nothing was changed)"
                                                                     : " (nothing was written)");
    }
    return arrow::Status::IOError(reason.message(), outcome.staged ? " (nothing was changed" : " (the load is not complete", ", but the unfinished table '", writing.table,
                                  "' could not be removed)");
  };

  // Makes the table, without any rows in it.
  const auto make = [&]() -> arrow::Status {
    if (options.stop.stop_requested()) return arrow::Status::Cancelled("The call was cancelled");
    int64_t ignored = -1;
    ARROW_ASSIGN_OR_RAISE(auto nothing, arrow::RecordBatchReader::Make({}, plan.schema));
    const arrow::Status status = BindAndExecute(main, std::move(nothing), writing, mode, &ignored);
    // MySQL's driver also prepares the INSERT, and can fail or be stopped at that. 42S01 says that somebody else has made the table meanwhile.
    made = status.ok();
    if (!status.ok() && makes && status.message().find("42S01") == std::string::npos) made = mysql.HasMade(writing.table);
    mode = ADBC_INGEST_OPTION_MODE_APPEND;
    return status;
  };

  arrow::Status status;
  if (outcome.connections == 1) {
    if (makes) {
      if (status = make(); !status.ok()) return failed(status, "");
    }
    Problem problem;
    const bool transaction = AdbcConnectionSetOption(main.get(), ADBC_CONNECTION_OPTION_AUTOCOMMIT, ADBC_OPTION_VALUE_DISABLED, problem.slot()) == ADBC_STATUS_OK;
    outcome.transactional = transaction && atomic;
    if (dialect == Dialect::kSqlite && transaction) {
      // SQLite waits for another writer, but not in a transaction that has read already, as a DROP TABLE IF EXISTS does
      // that finds no table. So the lock is taken first.
      for (const char* sql : {"ROLLBACK", "BEGIN IMMEDIATE"}) {
        if (status.ok()) status = Execute(main, sql, options.stop);
      }
      if (!status.ok()) return failed(status, "nothing was written");
    }
    status = BindAndExecute(main, std::make_shared<IngestStreamAdapter>(cursor, plan), writing, mode, &outcome.rows_affected);
    if (status.ok()) status = cursor->error();  // a driver that stopped reading early without saying why
    if (status.ok() && plan.partial) {
      std::string columns;
      for (const auto& field : plan.schema->fields()) columns += (columns.empty() ? "" : ", ") + QuotedName(field->name(), dialect);
      IngestOptions beside = options;
      beside.db_schema.reset();
      if (dialect != Dialect::kMySql) beside.catalog.reset();
      const std::string into = QualifiedName(options, options.table, dialect), from = QualifiedName(beside, writing.table, dialect);
      status = Execute(main, "INSERT INTO " + into + " (" + columns + ") SELECT " + columns + " FROM " + from, options.stop, &outcome.rows_affected);
    } else if (plan.partial && !cursor->asked()) {
      status = status.WithMessage(status.message(), ". The rows go through a temporary table, because the table has columns that they do not have. That takes the right to make one");
    }
    bool committing = false;
    if (status.ok()) {
      const Interrupter on_stop(options.stop, [&main] { main.Cancel(); });  // checks that were put off are made at the commit, which can take time
      if (options.stop.stop_requested()) {
        status = arrow::Status::Cancelled("The call was cancelled");
      } else if (transaction) {
        committing = true;
        status = problem.ToStatus(AdbcConnectionCommit(main.get(), problem.slot()), "Could not commit");
      }
    }
    if (!status.ok()) {
      const bool undone = transaction && AdbcConnectionRollback(main.get(), problem.slot()) == ADBC_STATUS_OK;
      // A database that refuses a commit, over a key that another load has taken meanwhile, has ended the transaction by
      // that: there is nothing left to roll back, and the connection still answers.
      // An engine in this process has no connection that could have broken and come back: what answers is what refused.
      const bool refused = committing && !undone && (dialect == Dialect::kDuckDb || dialect == Dialect::kSqlite) && main.TextOf("select '1'") == "1";
      return failed(status, !outcome.transactional ? "there was no transaction to undo: rows written before the failure stay there"
                            : undone               ? "the transaction was rolled back: nothing was written"
                            : refused              ? "the database refused the commit: nothing was written"
                            : committing           ? "the connection broke during the commit: whether the rows are there is not known"
                                                   : "the connection broke before the commit, and a database drops an unfinished transaction: nothing was written");
    }
  } else {
    for (int i = 1; i < outcome.connections; ++i) {
      ARROW_ASSIGN_OR_RAISE(auto another, Connection::Open(database));
      connections.push_back(std::move(another));
    }
    if (writing.mode != "append") {  // make the table once, before anyone appends to it
      if (status = make(); !status.ok()) return failed(status, "nothing was written");
    }
    std::vector<arrow::Status> results(connections.size());
    std::vector<int64_t> counted(connections.size(), 0);
    const auto write = [&](size_t i) {
      results[i] = BindAndExecute(*connections[i], std::make_shared<IngestStreamAdapter>(cursor, plan), writing, ADBC_INGEST_OPTION_MODE_APPEND, &counted[i]);
      if (!results[i].ok()) cursor->Fail(results[i]);  // the others stop at their next batch
    };
    {
      std::vector<std::jthread> workers;
      try {
        for (size_t i = 1; i < connections.size(); ++i) workers.emplace_back(write, i);
      } catch (const std::system_error&) {  // there are no more threads: those there are write all of it
      }
      outcome.connections = static_cast<int>(workers.size()) + 1;
      write(0);
    }
    outcome.rows_affected = 0;
    for (size_t i = 0; i < results.size(); ++i) {
      if (status.ok()) status = results[i];
      outcome.rows_affected = counted[i] < 0 || outcome.rows_affected < 0 ? -1 : outcome.rows_affected + counted[i];
    }
    if (status.ok()) status = cursor->error();
    if (!status.ok()) {
      return failed(status, std::to_string(outcome.connections) + " connections were writing without a transaction: up to " + std::to_string(cursor->rows()) +
                                " rows are in the table and stay there" + (options.mode == "replace" && existing != nullptr ? ". The table that was there before is gone" : ""));
    }
  }
  if (outcome.staged) {
    bool known = true;
    std::string left;
    if (status = mysql.TakePlace(&known, &left); !status.ok()) {
      if (known) return failed(status, "");
      return arrow::Status::IOError(status.message(), " (the rows were loaded beside the table, and whether they have taken its place is not known. If so, the old table is called '",
                                    mysql.old(), "')");
    }
    outcome.transactional = false;
    if (!left.empty()) outcome.remark += " The table that was replaced could not be removed. It is called " + left + " now.";
  }
  outcome.rows_written = cursor->rows();
  outcome.truncated = cursor->truncated();
  return outcome;
}

}  // namespace mcp::adbc
