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
#include <arrow/extension_type.h>
#include <arrow/flight/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/bitmap_ops.h>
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
#include <cerrno>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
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
  MmapSealedBuffer(const uint8_t* data, int64_t size) : Buffer(data, size) {}
  ~MmapSealedBuffer() override { ::munmap(const_cast<uint8_t*>(data()), static_cast<size_t>(size())); }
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
  for (cmsghdr* header = CMSG_FIRSTHDR(&message); header != nullptr; header = CMSG_NXTHDR(&message, header)) {
    if (header->cmsg_level == SOL_SOCKET && header->cmsg_type == SCM_RIGHTS && header->cmsg_len >= CMSG_LEN(sizeof(int)) && memory.fd < 0) {
      std::memcpy(&memory.fd, CMSG_DATA(header), sizeof(int));
    }
  }
  if (got != 1 || status != 0 || memory.fd < 0) return arrow::Status::IOError("The producer did not hand over the shared memory. Its handle may have expired.");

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

/// A Flight stream as a reader that also keeps its connection. The batches come off the socket as the
/// reader is read, so memory stays bounded by one batch however large the table is.
class FlightOwningRecordBatchReader final : public arrow::RecordBatchReader {
 public:
  static arrow::Result<std::shared_ptr<arrow::RecordBatchReader>> Open(const std::string& location_uri, std::string ticket) {
    ARROW_ASSIGN_OR_RAISE(const auto location, arrow::flight::Location::Parse(location_uri));
    ARROW_ASSIGN_OR_RAISE(auto client, arrow::flight::FlightClient::Connect(location));
    ARROW_ASSIGN_OR_RAISE(auto stream, client->DoGet(arrow::flight::Ticket{std::move(ticket)}));
    ARROW_ASSIGN_OR_RAISE(auto schema, stream->GetSchema());
    return std::shared_ptr<arrow::RecordBatchReader>(new FlightOwningRecordBatchReader(std::move(client), std::move(stream), std::move(schema)));
  }

  std::shared_ptr<arrow::Schema> schema() const override { return schema_; }

  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    // A message may carry application metadata and no rows. That is not the end of the stream: the end is a
    // message with neither. (Arrow's own ToTable stops at the first, and loses the rows after it.)
    while (true) {
      ARROW_ASSIGN_OR_RAISE(auto chunk, stream_->Next());
      if (chunk.data != nullptr || chunk.app_metadata == nullptr) {
        *out = std::move(chunk.data);
        return arrow::Status::OK();
      }
    }
  }

 private:
  FlightOwningRecordBatchReader(std::unique_ptr<arrow::flight::FlightClient> client, std::unique_ptr<arrow::flight::FlightStreamReader> stream,
                                std::shared_ptr<arrow::Schema> schema)
      : client_(std::move(client)), stream_(std::move(stream)), schema_(std::move(schema)) {}

  std::unique_ptr<arrow::flight::FlightClient> client_;  // declared first: the stream goes before its connection
  std::unique_ptr<arrow::flight::FlightStreamReader> stream_;
  std::shared_ptr<arrow::Schema> schema_;
};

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

/// Opens the first of an endpoint's locations that this process may connect to.
inline arrow::Result<std::shared_ptr<arrow::RecordBatchReader>> OpenFlightReader(const std::vector<std::string>& locations, const std::string& ticket,
                                                                                 const std::vector<std::string>& allowed_hosts) {
  for (const auto& location : locations) {
    if (FlightLocationAllowed(location, allowed_hosts)) return FlightOwningRecordBatchReader::Open(location, ticket);
  }
  return arrow::Status::Invalid("The table is on a Flight server this program is not allowed to reach. Only this machine is, unless the server is started with --allow-flight-host.");
}

// ============================================================================================ types drivers can store

/// The type a column is stored as: views, dictionaries, run-end encoding and extension types become the
/// plain types they stand for, at every depth. Arrow has them to save memory and copies; a database
/// table has no use for the difference, and most drivers do not accept them.
inline std::shared_ptr<arrow::DataType> NormalizedType(const std::shared_ptr<arrow::DataType>& type) {
  using arrow::Type;
  const auto child = [&](int i) { return type->field(i)->WithType(NormalizedType(type->field(i)->type())); };
  switch (type->id()) {
    case Type::STRING_VIEW: return arrow::utf8();
    case Type::BINARY_VIEW: return arrow::binary();
    case Type::DICTIONARY: return NormalizedType(static_cast<const arrow::DictionaryType&>(*type).value_type());
    case Type::RUN_END_ENCODED: return NormalizedType(static_cast<const arrow::RunEndEncodedType&>(*type).value_type());
    case Type::EXTENSION: return NormalizedType(static_cast<const arrow::ExtensionType&>(*type).storage_type());
    case Type::LIST:
    case Type::LIST_VIEW: return arrow::list(child(0));
    case Type::LARGE_LIST:
    case Type::LARGE_LIST_VIEW: return arrow::large_list(child(0));
    case Type::FIXED_SIZE_LIST: return arrow::fixed_size_list(child(0), static_cast<const arrow::FixedSizeListType&>(*type).list_size());
    case Type::MAP: {
      const auto& map = static_cast<const arrow::MapType&>(*type);
      return std::make_shared<arrow::MapType>(map.key_field()->WithType(NormalizedType(map.key_type())), map.item_field()->WithType(NormalizedType(map.item_type())),
                                              map.keys_sorted());
    }
    case Type::STRUCT: {
      arrow::FieldVector fields;
      for (int i = 0; i < type->num_fields(); ++i) fields.push_back(child(i));
      return arrow::struct_(std::move(fields));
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

  // When each list starts where the one before it ended, the values are already laid out as a list
  // array needs them: only the offsets have to be written, all length + 1 of them.
  Offset next = 0;
  for (int64_t i = 0; i < length; ++i) {
    if (used(i)) {
      next = view.value_offset(i);
      break;
    }
  }
  bool in_order = true;
  for (int64_t i = 0; i < length && in_order; ++i) {
    offsets[i] = next;
    if (!used(i)) continue;
    in_order = view.value_offset(i) == next;
    next += view.value_length(i);
  }
  std::shared_ptr<arrow::Array> values = view.values();
  if (in_order) {
    offsets[length] = next;
  } else {
    // Views may overlap, leave gaps and come in any order. Gather the values each one points at.
    arrow::Int64Builder indices(pool);
    int64_t total = 0;
    for (int64_t i = 0; i < length; ++i) {
      if (total > std::numeric_limits<Offset>::max()) return arrow::Status::CapacityError("The lists of this column do not fit a list array");
      offsets[i] = static_cast<Offset>(total);
      if (!used(i)) continue;
      ARROW_RETURN_NOT_OK(indices.Reserve(view.value_length(i)));
      for (Offset k = 0; k < view.value_length(i); ++k) indices.UnsafeAppend(static_cast<int64_t>(view.value_offset(i)) + k);
      total += view.value_length(i);
    }
    if (total > std::numeric_limits<Offset>::max()) return arrow::Status::CapacityError("The lists of this column do not fit a list array");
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
inline arrow::Result<std::shared_ptr<arrow::Array>> Normalize(const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* pool = arrow::default_memory_pool()) {
  using arrow::Type;
  const auto target = NormalizedType(array->type());
  if (target->Equals(*array->type(), /*check_metadata=*/true)) return array;
  arrow::compute::ExecContext context(pool);
  switch (array->type_id()) {
    case Type::STRING_VIEW:
    case Type::BINARY_VIEW: {
      ARROW_ASSIGN_OR_RAISE(const auto plain, arrow::compute::Cast(arrow::Datum(array), target, arrow::compute::CastOptions::Safe(), &context));
      return plain.make_array();
    }
    case Type::DICTIONARY: {  // the dictionary in its plain type, picked from by the indices; a null index picks null
      const auto& coded = static_cast<const arrow::DictionaryArray&>(*array);
      ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(coded.dictionary(), pool));
      ARROW_ASSIGN_OR_RAISE(const auto picked,
                            arrow::compute::Take(arrow::Datum(values), arrow::Datum(coded.indices()), arrow::compute::TakeOptions::BoundsCheck(), &context));
      return picked.make_array();
    }
    case Type::RUN_END_ENCODED: {  // each run's value, picked once for every row the run covers
      const auto& runs = static_cast<const arrow::RunEndEncodedArray&>(*array);
      ARROW_ASSIGN_OR_RAISE(const auto values, Normalize(runs.values(), pool));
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
    case Type::EXTENSION: return Normalize(static_cast<const arrow::ExtensionArray&>(*array).storage(), pool);
    case Type::LIST_VIEW:
    case Type::LARGE_LIST_VIEW: {
      ARROW_ASSIGN_OR_RAISE(const auto list, SafeListViewToList(*array, pool));
      return Normalize(list, pool);
    }
    default: {  // a list, map or struct: the same buffers around normalized children
      auto data = array->data()->Copy();
      for (auto& child : data->child_data) {
        ARROW_ASSIGN_OR_RAISE(const auto normalized, Normalize(arrow::MakeArray(child), pool));
        child = normalized->data();
      }
      data->type = target;
      return arrow::MakeArray(std::move(data));
    }
  }
}

// ============================================================================================ the stream a driver reads

struct IngestOptions {
  std::string table;
  std::optional<std::string> db_schema = std::nullopt;
  std::optional<std::string> catalog = std::nullopt;
  /// create, append, replace or create_append.
  std::string mode = "create";
  /// The columns to write, in this order. Empty writes them all.
  std::vector<std::string> columns = {};
  /// Column names in the source, and what to call them in the table.
  std::vector<std::pair<std::string, std::string>> rename = {};
  int64_t max_rows = std::numeric_limits<int64_t>::max();
  /// 1 writes everything in one transaction. More writes side by side, without one.
  int parallel_connections = 1;
};

/// The ADBC value of an ingest mode, or null when there is no such mode.
inline const char* IngestModeOption(std::string_view mode) {
  if (mode == "create") return ADBC_INGEST_OPTION_MODE_CREATE;
  if (mode == "append") return ADBC_INGEST_OPTION_MODE_APPEND;
  if (mode == "replace") return ADBC_INGEST_OPTION_MODE_REPLACE;
  if (mode == "create_append") return ADBC_INGEST_OPTION_MODE_CREATE_APPEND;
  return nullptr;
}

/// One source, read by any number of connections. Each batch goes to exactly one of them.
class SharedCursor {
 public:
  SharedCursor(std::shared_ptr<arrow::RecordBatchReader> source, int64_t max_rows) : source_(std::move(source)), left_(max_rows) {}

  /// The next batch with rows in it, or null when there are no more, or when anything has failed.
  ///
  /// The source is read no further than it takes to know the answer. A batch that had to be cut shows that
  /// there were more rows, and ends the reading there. Only when the rows asked for end exactly with a
  /// batch is one more read made, to learn whether the source had more.
  arrow::Status Next(std::shared_ptr<arrow::RecordBatch>* out) {
    const std::lock_guard lock(mutex_);
    *out = nullptr;
    while (!done_) {
      std::shared_ptr<arrow::RecordBatch> batch;
      if (const arrow::Status read = source_->ReadNext(&batch); !read.ok()) {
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
  int64_t rows_ = 0;
  bool done_ = false, truncated_ = false;
  arrow::Status error_;
};

/// What one connection's driver reads: the chosen columns, renamed, in types it can store.
class IngestStreamAdapter final : public arrow::RecordBatchReader {
 public:
  /// How every batch is changed. Made once, so that all connections write the same table.
  struct Plan {
    std::shared_ptr<arrow::Schema> schema;
    std::vector<int> columns;
    bool passthrough = false;  // batches are handed on exactly as they come
    bool normalize = false;
    bool validate = false;
    arrow::MemoryPool* pool = arrow::default_memory_pool();
  };

  /// `normalize` for drivers that store plain types only. `validate` for a source outside this process.
  static arrow::Result<Plan> MakePlan(const arrow::Schema& source, const IngestOptions& options, bool normalize, bool validate,
                                      arrow::MemoryPool* pool = arrow::default_memory_pool()) {
    Plan plan;
    plan.normalize = normalize;
    plan.validate = validate;
    plan.pool = pool;
    if (options.columns.empty()) {
      for (int i = 0; i < source.num_fields(); ++i) plan.columns.push_back(i);
    } else {
      for (const auto& name : options.columns) {
        const int index = source.GetFieldIndex(name);
        if (index < 0) return arrow::Status::Invalid("The source has no single column named '", name, "'");
        plan.columns.push_back(index);
      }
    }
    if (plan.columns.empty()) return arrow::Status::Invalid("The source has no columns to write");
    arrow::FieldVector fields;
    std::unordered_set<std::string> names;
    std::vector<bool> renamed(options.rename.size(), false);
    plan.passthrough = static_cast<int>(plan.columns.size()) == source.num_fields();
    for (size_t at = 0; at < plan.columns.size(); ++at) {
      const int index = plan.columns[at];
      auto field = source.field(index);
      for (size_t r = 0; r < options.rename.size(); ++r) {
        if (options.rename[r].first != source.field(index)->name()) continue;
        if (options.rename[r].second.empty()) return arrow::Status::Invalid("A column cannot be renamed to nothing");
        field = field->WithName(options.rename[r].second);
        renamed[r] = true;
      }
      if (normalize) field = field->WithType(NormalizedType(field->type()));
      if (!names.insert(field->name()).second) return arrow::Status::Invalid("Two columns of the table would be named '", field->name(), "'");
      plan.passthrough = plan.passthrough && index == static_cast<int>(at) && field->Equals(*source.field(index), /*check_metadata=*/true);
      fields.push_back(std::move(field));
    }
    for (size_t r = 0; r < renamed.size(); ++r) {
      if (!renamed[r]) return arrow::Status::Invalid("'rename' names '", options.rename[r].first, "', which is not a column being written");
    }
    plan.schema = plan.passthrough ? source.WithMetadata(nullptr) : arrow::schema(std::move(fields));
    return plan;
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
    for (const int index : plan_.columns) {
      if (index >= batch.num_columns()) return arrow::Status::Invalid("The source changed its columns between batches");
      auto array = batch.column(index);
      if (plan_.normalize) ARROW_ASSIGN_OR_RAISE(array, Normalize(array, plan_.pool));
      if (!array->type()->Equals(*plan_.schema->field(static_cast<int>(arrays.size()))->type())) {
        return arrow::Status::Invalid("The source changed its columns between batches");
      }
      arrays.push_back(std::move(array));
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
  ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_TABLE, options.table));
  ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_MODE, mode));
  if (options.db_schema) ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_DB_SCHEMA, *options.db_schema));
  if (options.catalog) ARROW_RETURN_NOT_OK(statement->SetOption(ADBC_INGEST_OPTION_TARGET_CATALOG, *options.catalog));

  ArrowArrayStream stream{};
  ARROW_RETURN_NOT_OK(arrow::ExportRecordBatchReader(std::move(reader), &stream));
  ArrowArrayStreamGuard guard(&stream);
  Problem problem;
  ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementBindStream(statement->get(), &stream, problem.slot()), "The driver did not take the rows"));
  guard.Disarm();  // the driver releases the stream from here on, at the latest with the statement
  // No result stream is asked for: the statement only writes.
  return problem.ToStatus(AdbcStatementExecuteQuery(statement->get(), nullptr, rows_affected, problem.slot()), "The database did not accept the rows");
}

struct IngestOutcome {
  int64_t rows_written = 0;    // rows the driver or drivers were given
  int64_t rows_affected = -1;  // what the database counted, when it says
  bool truncated = false;      // the source had more rows than max_rows
  bool transactional = false;  // everything was written in one transaction
  int connections = 1;
  std::string vendor;  // what the database calls itself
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
  const char* mode = IngestModeOption(options.mode);
  if (mode == nullptr) return arrow::Status::Invalid("'mode' is create, append, replace or create_append");
  if (options.table.empty()) return arrow::Status::Invalid("'table' is required");

  ARROW_ASSIGN_OR_RAISE(const auto database, Database::Open(target));
  std::vector<std::unique_ptr<Connection>> connections;
  ARROW_ASSIGN_OR_RAISE(auto first, Connection::Open(database));
  connections.push_back(std::move(first));

  IngestOutcome outcome;
  outcome.vendor = connections[0]->VendorName();
  // DuckDB reads Arrow's newer layouts as they are. Every other driver gets plain types.
  const bool keeps_layouts = Lower(database->driver()) == "duckdb" || Lower(outcome.vendor).find("duckdb") != std::string::npos;
  ARROW_ASSIGN_OR_RAISE(const auto plan, IngestStreamAdapter::MakePlan(*source->schema(), options, !keeps_layouts, validate, pool));
  const auto cursor = std::make_shared<SharedCursor>(std::move(source), options.max_rows);
  outcome.connections = std::clamp(options.parallel_connections, 1, 16);
  outcome.schema = plan.schema;

  arrow::Status status;
  if (outcome.connections == 1) {
    Problem problem;
    outcome.transactional =
        AdbcConnectionSetOption(connections[0]->get(), ADBC_CONNECTION_OPTION_AUTOCOMMIT, ADBC_OPTION_VALUE_DISABLED, problem.slot()) == ADBC_STATUS_OK;
    status = BindAndExecute(*connections[0], std::make_shared<IngestStreamAdapter>(cursor, plan), options, mode, &outcome.rows_affected);
    if (status.ok()) status = cursor->error();  // a driver that stopped reading early without saying why
    if (status.ok() && outcome.transactional) {
      status = problem.ToStatus(AdbcConnectionCommit(connections[0]->get(), problem.slot()), "Could not commit");
    }
    if (!status.ok()) {
      // Say what state the table is in: that is what decides whether to simply try again.
      const arrow::Status reason = cursor->error().ok() ? status : cursor->error();
      const bool undone = outcome.transactional && AdbcConnectionRollback(connections[0]->get(), problem.slot()) == ADBC_STATUS_OK;
      return arrow::Status::IOError(reason.message(), undone ? " (the transaction was rolled back: nothing was written)"
                                                             : " (this database gave no transaction to undo: rows written before the failure stay there)");
    }
  } else {
    for (int i = 1; i < outcome.connections; ++i) {
      ARROW_ASSIGN_OR_RAISE(auto another, Connection::Open(database));
      connections.push_back(std::move(another));
    }
    if (options.mode != "append") {  // make the table once, before anyone appends to it
      int64_t ignored = -1;
      ARROW_ASSIGN_OR_RAISE(auto nothing, arrow::RecordBatchReader::Make({}, plan.schema));
      ARROW_RETURN_NOT_OK(BindAndExecute(*connections[0], std::move(nothing), options, mode, &ignored));
    }
    std::vector<arrow::Status> results(connections.size());
    std::vector<int64_t> counted(connections.size(), -1);
    {
      std::vector<std::jthread> workers;
      for (size_t i = 0; i < connections.size(); ++i) {
        workers.emplace_back([&, i] {
          results[i] = BindAndExecute(*connections[i], std::make_shared<IngestStreamAdapter>(cursor, plan), options, ADBC_INGEST_OPTION_MODE_APPEND, &counted[i]);
          if (!results[i].ok()) cursor->Fail(results[i]);  // the others stop at their next batch
        });
      }
    }
    outcome.rows_affected = 0;
    for (size_t i = 0; i < results.size(); ++i) {
      if (status.ok()) status = results[i];
      outcome.rows_affected = counted[i] < 0 || outcome.rows_affected < 0 ? -1 : outcome.rows_affected + counted[i];
    }
    if (status.ok()) status = cursor->error();
    if (!status.ok()) {
      const arrow::Status first_reason = cursor->error().ok() ? status : cursor->error();
      return arrow::Status::IOError(first_reason.message(), " (", outcome.connections, " connections were writing without a transaction: up to ", cursor->rows(),
                                    " rows are in the table and stay there)");
    }
  }
  outcome.rows_written = cursor->rows();
  outcome.truncated = cursor->truncated();
  return outcome;
}

}  // namespace mcp::adbc
