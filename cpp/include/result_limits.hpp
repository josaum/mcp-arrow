// result_limits.hpp
//
// How much of a source's answer becomes a result: the rows and bytes a result may hold, and the code that
// keeps what is collected to them - from one stream, or from the partitions of a statement read side by side.

#pragma once

#include <arrow/api.h>
#include <arrow/device.h>
#include <arrow/array/concatenate.h>
#include <arrow/util/byte_size.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace mcp::results {

using BatchVector = std::vector<std::shared_ptr<arrow::RecordBatch>>;

struct Limits {
  int64_t max_rows;
  int64_t max_bytes;
  bool count_all = false;  // read to the end all the same, and say in Fetched::seen how many rows there were
};

/// Memory that counts against the limit of the server without having come from its pool: what somebody else allocated, or
/// what is set aside for somebody. It counts until it is taken back, or the account goes.
class Account {
 public:
  virtual ~Account() = default;
  /// Counts that many bytes more, or says why there is no room for them.
  virtual arrow::Status Grow(int64_t bytes) = 0;
  /// Takes back what is not there any more.
  virtual void Shrink(int64_t bytes) = 0;
  /// Has `other` count that much of it from now on. Where both count against one limit, nobody else can have the room
  /// in between.
  virtual arrow::Status Give(Account& other, int64_t bytes) {
    Shrink(bytes);
    return other.Grow(bytes);
  }
};

/// Who made the batches that a source hands out.
enum class Origin {
  kArrow,   // Arrow. They take what they say
  kDriver,  // a driver. They can take more than they say, and it may reuse that memory once they are gone
};

/// A pool whose allocations count against the limit already.
class CountedPool : public arrow::MemoryPool {};

/// What a source returned, before it becomes a handle.
struct Fetched {
  std::shared_ptr<arrow::Schema> schema;
  std::shared_ptr<Account> account = {};  // for what of the batches is not from the pool that has the limit. It goes after them
  BatchVector batches = {};
  int64_t rows = 0;
  int64_t bytes = 0;           // what the batches keep in memory
  bool truncated = false;      // the source had more than the limits let through
  int64_t rows_affected = -1;  // for statements that change data, when the driver says
  std::string remark = {};     // anything else the caller should know, as sentences
  std::string lost = {};       // why the rows of a statement that has changed data are not here
  bool no_memory = false;      // it was cut because there was no memory for more, and not at a limit
  bool changed = false;        // it is of a statement that may have changed data, which is not undone by an error
  int64_t seen = 0;            // rows of the whole result, where Limits::count_all asked for them
};

/// `data` with an empty buffer wherever a union has none.
inline std::shared_ptr<arrow::ArrayData> WithUnionBuffers(const arrow::ArrayData& data) {
  auto copy = data.Copy();
  if (arrow::is_union(data.type->id())) {
    for (size_t i = 1; i < copy->buffers.size(); ++i) {  // the first is for validity bits, which a union does not have
      if (copy->buffers[i] == nullptr) copy->buffers[i] = std::make_shared<arrow::Buffer>(std::string_view());
    }
  }
  for (auto& child : copy->child_data) child = WithUnionBuffers(*child);
  if (copy->dictionary != nullptr) copy->dictionary = WithUnionBuffers(*copy->dictionary);
  return copy;
}

/// Whether texts or bytes are stored as views somewhere in the rows of a type. To concatenate such a column copies the
/// views, and leaves what they point at where it is. The values of a dictionary are not rows.
inline bool HasViews(const arrow::DataType& type) {
  if (arrow::is_binary_view_like(type.id())) return true;
  if (type.id() == arrow::Type::DICTIONARY) return false;
  if (type.id() == arrow::Type::EXTENSION) return HasViews(*static_cast<const arrow::ExtensionType&>(type).storage_type());
  return std::ranges::any_of(type.fields(), [](const auto& field) { return HasViews(*field->type()); });
}

/// The same values with the buffers of their rows in memory of their own, and with the dictionaries that they had: a copy
/// of all that an array points at would have a dictionary once for each batch that shares it. With `pieces_only`, a buffer
/// that is no piece of a larger one stays where it is, as it keeps nothing else alive. No type needs a builder for this.
inline arrow::Result<std::shared_ptr<arrow::ArrayData>> OwnBuffers(const arrow::ArrayData& data, arrow::MemoryPool* pool, bool pieces_only = false) {
  auto own = data.Copy();
  for (auto& buffer : own->buffers) {
    if (buffer == nullptr || (pieces_only && buffer->parent() == nullptr)) continue;
    ARROW_ASSIGN_OR_RAISE(buffer, buffer->CopySlice(0, buffer->size(), pool));
  }
  for (auto& child : own->child_data) {
    ARROW_ASSIGN_OR_RAISE(child, OwnBuffers(*child, pool, pieces_only));
  }
  return own;
}

/// A type with what its extension types are made of in their place, at every depth. The values of a dictionary are
/// left. Nothing where it is a kind of type that this does not know how to make again.
inline std::shared_ptr<arrow::DataType> WithoutExtensions(const std::shared_ptr<arrow::DataType>& type) {
  using arrow::Type;
  if (type->id() == Type::EXTENSION) return WithoutExtensions(static_cast<const arrow::ExtensionType&>(*type).storage_type());
  if (type->num_fields() == 0 || type->id() == Type::DICTIONARY) return type;
  arrow::FieldVector fields;
  bool same = true;
  for (const auto& field : type->fields()) {
    auto plain = WithoutExtensions(field->type());
    if (plain == nullptr) return nullptr;
    same = same && plain == field->type();
    fields.push_back(field->WithType(std::move(plain)));
  }
  if (same) return type;
  switch (type->id()) {
    case Type::STRUCT:
      return arrow::struct_(fields);
    case Type::LIST:
      return arrow::list(fields[0]);
    case Type::LARGE_LIST:
      return arrow::large_list(fields[0]);
    case Type::LIST_VIEW:
      return arrow::list_view(fields[0]);
    case Type::LARGE_LIST_VIEW:
      return arrow::large_list_view(fields[0]);
    case Type::FIXED_SIZE_LIST:
      return arrow::fixed_size_list(fields[0], static_cast<const arrow::FixedSizeListType&>(*type).list_size());
    case Type::SPARSE_UNION:
      return arrow::sparse_union(fields, static_cast<const arrow::UnionType&>(*type).type_codes());
    case Type::DENSE_UNION:
      return arrow::dense_union(fields, static_cast<const arrow::UnionType&>(*type).type_codes());
    case Type::RUN_END_ENCODED:
      return arrow::run_end_encoded(fields[0]->type(), fields[1]->type());
    default:
      return nullptr;  // a map, whose keys and items are a struct of their own
  }
}

/// The same array as another type of the same layout, at every depth: nothing of it is copied.
inline std::shared_ptr<arrow::ArrayData> As(const arrow::ArrayData& data, const std::shared_ptr<arrow::DataType>& type) {
  auto as = data.Copy();
  as->type = type;
  const auto& plain = type->id() == arrow::Type::EXTENSION ? static_cast<const arrow::ExtensionType&>(*type).storage_type() : type;
  if (plain->id() != arrow::Type::DICTIONARY) {
    for (size_t i = 0; i < as->child_data.size() && static_cast<int>(i) < plain->num_fields(); ++i) as->child_data[i] = As(*as->child_data[i], plain->field(static_cast<int>(i))->type());
  }
  return as;
}

/// A copy of `rows` in which views have what they point at, and no more than that: Arrow builds it. It has no builder
/// for a type of an extension, so the rows are built as what those types are made of, and are of their types again
/// afterwards. Where that fails too, the views alone are copied, and what they point at stays where it is.
inline arrow::Result<std::shared_ptr<arrow::Array>> WithOwnViews(const std::shared_ptr<arrow::Array>& rows, arrow::MemoryPool* pool) {
  const auto plain = WithoutExtensions(rows->type());
  std::unique_ptr<arrow::ArrayBuilder> builder;
  std::shared_ptr<arrow::Array> built;
  if (plain != nullptr && arrow::MakeBuilder(pool, plain, &builder).ok()) {
    const arrow::Status appended = builder->AppendArraySlice(arrow::ArraySpan(*As(*rows->data(), plain)), 0, rows->length());
    if (appended.IsOutOfMemory()) return appended;
    if (appended.ok() && builder->Finish(&built).ok() && built->type()->Equals(*plain)) return arrow::MakeArray(As(*built->data(), rows->type()));
  }
  return arrow::Concatenate({rows}, pool);
}

/// The bytes that the rows of `batch` refer to, which are fewer than its buffers have when it is a slice.
///
/// A union without rows has no buffers when it was read from a file, as in a column of lists that are all empty.
/// Arrow's function (27.0.0) looks into them all the same, and that ends the process.
inline arrow::Result<int64_t> ReferencedBytes(const arrow::RecordBatch& batch) {
  arrow::ArrayDataVector columns;
  for (const auto& column : batch.column_data()) columns.push_back(WithUnionBuffers(*column));
  return arrow::util::ReferencedBufferSize(*arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns)));
}

/// The buffer that this one is a piece of, or the buffer itself.
inline const arrow::Buffer& WholeOf(const arrow::Buffer& buffer) {
  const arrow::Buffer* whole = &buffer;
  while (whole->parent() != nullptr) whole = whole->parent().get();
  return *whole;
}

namespace detail {

/// A buffer that keeps something else alive, for as long as it or a slice of it is there.
class KeepingBuffer final : public arrow::Buffer {
 public:
  KeepingBuffer(std::shared_ptr<arrow::Buffer> of, std::shared_ptr<const void> kept)
      : Buffer(of->data(), of->size()), kept_(std::move(kept)), of_(std::move(of)) {}

 private:
  const std::shared_ptr<const void> kept_;
  const std::shared_ptr<arrow::Buffer> of_;
};

/// What has been made of each dictionary, by the dictionary it was made of.
using KeptDictionaries = std::unordered_map<const arrow::ArrayData*, std::shared_ptr<arrow::ArrayData>>;

inline std::shared_ptr<arrow::ArrayData> KeptWith(const arrow::ArrayData& data, const std::shared_ptr<const void>& kept, KeptDictionaries* dictionaries) {
  auto copy = data.Copy();
  for (auto& buffer : copy->buffers) {
    if (buffer != nullptr && buffer->is_cpu()) buffer = std::make_shared<KeepingBuffer>(std::move(buffer), kept);
  }
  for (auto& child : copy->child_data) child = KeptWith(*child, kept, dictionaries);
  if (copy->dictionary != nullptr) {
    std::shared_ptr<arrow::ArrayData> made;
    if (dictionaries != nullptr) {
      if (const auto known = dictionaries->find(copy->dictionary.get()); known != dictionaries->end()) made = known->second;
    }
    if (made == nullptr) {
      made = KeptWith(*copy->dictionary, kept, dictionaries);
      if (dictionaries != nullptr) dictionaries->emplace(copy->dictionary.get(), made);
    }
    copy->dictionary = std::move(made);
  }
  return copy;
}

}  // namespace detail

using detail::KeptDictionaries;

/// The same batch, whose buffers keep `kept` alive: what counts their memory, say, for as long as anyone has them.
///
/// With `dictionaries`, batches that share a dictionary still share one, which spares an IPC writer from comparing its
/// values. Every use of one such map must have the same `kept`, and the dictionaries it was made of must outlive it.
inline std::shared_ptr<arrow::RecordBatch> KeptWith(const arrow::RecordBatch& batch, const std::shared_ptr<const void>& kept,
                                                    KeptDictionaries* dictionaries = nullptr) {
  arrow::ArrayDataVector columns;
  columns.reserve(static_cast<size_t>(batch.num_columns()));
  for (const auto& column : batch.column_data()) columns.push_back(detail::KeptWith(*column, kept, dictionaries));
  return arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns));
}

/// Counts the memory that batches keep alive.
///
/// A buffer counts once, however many batches, columns or slices point at it. A scanner hands a large
/// batch out as many slices of the same buffers, and the batches of a stream share one dictionary: adding
/// up what each batch refers to would count such memory many times over.
///
/// A piece of a buffer counts as the piece, or as all of the buffer when `whole` says so: that is what it keeps alive.
class BufferLedger {
 public:
  explicit BufferLedger(bool whole = false) : whole_(whole) {}

  /// Counts the buffers of `batch`. Returns the bytes that were not counted before.
  int64_t Add(const arrow::RecordBatch& batch) {
    return Add(batch, [](const arrow::Buffer&) { return true; });
  }

  /// Counts those that pass `counts`.
  template <typename Counts>
  int64_t Add(const arrow::RecordBatch& batch, const Counts& counts) {
    ++visit_;
    int64_t added = 0;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (!counts(buffer)) return;
      Entry& entry = entries_[buffer.data()];
      if (buffer.size() > entry.size) {
        added += buffer.size() - entry.size;
        entry.size = buffer.size();
      }
      if (std::exchange(entry.visit, visit_) != visit_) ++entry.users;  // once per batch, however often it uses the buffer
    });
    return added;
  }

  /// What Add would return.
  template <typename Counts>
  [[nodiscard]] int64_t Additional(const arrow::RecordBatch& batch, const Counts& counts) const {
    int64_t added = 0;
    std::unordered_map<const uint8_t*, int64_t> sizes;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (!counts(buffer)) return;
      const auto known = entries_.find(buffer.data());
      int64_t& size = sizes.try_emplace(buffer.data(), known == entries_.end() ? 0 : known->second.size).first->second;
      added += std::max<int64_t>(buffer.size() - size, 0);
      size = std::max(size, buffer.size());
    });
    return added;
  }

  [[nodiscard]] int64_t Additional(const arrow::RecordBatch& batch) const {
    return Additional(batch, [](const arrow::Buffer&) { return true; });
  }

  /// Takes back what Add counted for `batch`. Returns the bytes that nothing else keeps alive. What was not counted is
  /// passed over.
  int64_t Remove(const arrow::RecordBatch& batch) {
    ++visit_;
    int64_t removed = 0;
    Each(batch, [&](const arrow::Buffer& buffer) {
      const auto found = entries_.find(buffer.data());
      if (found == entries_.end() || std::exchange(found->second.visit, visit_) == visit_) return;
      if (--found->second.users == 0) {
        removed += found->second.size;
        entries_.erase(found);
      }
    });
    return removed;
  }

  /// What all of them take.
  [[nodiscard]] int64_t total() const {
    int64_t bytes = 0;
    for (const auto& [data, entry] : entries_) bytes += entry.size;
    return bytes;
  }

 private:
  struct Entry {
    int64_t size = 0;
    int64_t users = 0;   // batches that use the buffer
    uint64_t visit = 0;  // the Add or Remove that saw it last
  };

  template <typename Visitor>
  void Each(const arrow::ArrayData& data, Visitor& visitor) const {
    for (const auto& buffer : data.buffers) {
      if (buffer == nullptr || !buffer->is_cpu()) continue;
      const auto& counted = whole_ ? WholeOf(*buffer) : *buffer;
      if (counted.size() > 0) visitor(counted);
    }
    for (const auto& child : data.child_data) {
      if (child != nullptr) Each(*child, visitor);
    }
    if (data.dictionary != nullptr) Each(*data.dictionary, visitor);
  }

  template <typename Visitor>
  void Each(const arrow::RecordBatch& batch, Visitor&& visitor) const {
    for (const auto& column : batch.column_data()) Each(*column, visitor);
  }

  bool whole_;
  std::unordered_map<const uint8_t*, Entry> entries_;  // by where the buffer's bytes are
  uint64_t visit_ = 0;
};

/// Whether what `buffer` takes has not been counted by `pool`, or by another CountedPool. Arrow allocates from its own pool
/// for some of what it does, whatever pool it is given: its CSV reader does, and so do the filter of a scan and the
/// conversion to the type of a column. A buffer knows its pool, and a slice its buffer. What a driver allocated says that
/// it is from Arrow's own pool, so `pool` cannot be that one.
inline bool IsForeign(const arrow::Buffer& buffer, const arrow::MemoryPool* pool) {
  const auto* const manager = dynamic_cast<const arrow::CPUMemoryManager*>(WholeOf(buffer).memory_manager().get());
  return manager == nullptr || (manager->pool() != pool && dynamic_cast<const CountedPool*>(manager->pool()) == nullptr);
}

namespace detail {

/// Where each buffer of a batch that is a driver's goes in one new buffer, by where it is now.
struct Moves {
  struct Place {
    int64_t at, size;
  };
  std::unordered_map<const uint8_t*, Place> places;
  int64_t bytes = 0;
  std::shared_ptr<arrow::Buffer> to;
  const arrow::MemoryPool* pool;

  /// Whether all that is a driver's can go. While one buffer of a batch is used the driver's memory for all of it stays,
  /// so to move the others would take them twice.
  [[nodiscard]] bool All(const arrow::ArrayData& data, bool movable = true) const {
    movable = movable && Takes(data);
    for (const auto& buffer : data.buffers) {
      if (!movable && buffer != nullptr && buffer->is_cpu() && IsForeign(*buffer, pool)) return false;
    }
    return std::ranges::all_of(data.child_data, [&](const auto& child) { return All(*child, movable); }) && (data.dictionary == nullptr || All(*data.dictionary, false));
  }

  /// A slice shares its buffers with the slices before it, and string views can: a copy for each would multiply them.
  static bool Takes(const arrow::ArrayData& data) { return data.offset == 0 && !arrow::is_binary_view_like(data.type->id()); }
  [[nodiscard]] bool Takes(const arrow::Buffer* buffer) const { return buffer != nullptr && buffer->is_cpu() && buffer->size() > 0 && IsForeign(*buffer, pool); }

  void Plan(const arrow::ArrayData& data) {
    for (const auto& buffer : data.buffers) {
      if (!Takes(data) || !Takes(buffer.get())) continue;
      const auto [place, fresh] = places.try_emplace(buffer->data(), Place{bytes, buffer->size()});
      if (!fresh && place->second.size >= buffer->size()) continue;
      place->second = {bytes, buffer->size()};
      bytes += (buffer->size() + 63) / 64 * 64;
    }
    for (const auto& child : data.child_data) Plan(*child);
  }

  /// The same array with its buffers there, and with the dictionary as it is: the batches of a stream share one.
  [[nodiscard]] std::shared_ptr<arrow::ArrayData> Moved(const arrow::ArrayData& data) const {
    auto moved = data.Copy();
    for (auto& buffer : moved->buffers) {
      if (!Takes(data) || buffer == nullptr) continue;
      if (buffer->size() == 0 && buffer->is_cpu() && IsForeign(*buffer, pool)) {  // it keeps all of the driver's batch too
        buffer = arrow::SliceBuffer(to, 0, 0);
        continue;
      }
      if (!Takes(buffer.get())) continue;
      const int64_t at = places.at(buffer->data()).at, size = buffer->size();
      buffer = arrow::SliceMutableBuffer(to, at, size);
    }
    for (auto& child : moved->child_data) child = Moved(*child);
    return moved;
  }
};

}  // namespace detail

/// The same batch in memory of `pool`, so that what the driver has allocated for it can go. That is more than the batch
/// needs: DuckDB's takes 1.4 times as much. A batch with a dictionary, a slice or string views stays where it is, as those
/// are shared with other batches. What moves is one piece, as some drivers hand out thousands of small batches.
inline arrow::Result<std::shared_ptr<arrow::RecordBatch>> TakeOver(const std::shared_ptr<arrow::RecordBatch>& batch, arrow::MemoryPool* pool) {
  detail::Moves moves{.places = {}, .to = nullptr, .pool = pool};
  for (const auto& column : batch->column_data()) {
    if (!moves.All(*column)) return batch;
  }
  for (const auto& column : batch->column_data()) moves.Plan(*column);
  if (moves.bytes == 0) return batch;
  ARROW_ASSIGN_OR_RAISE(moves.to, arrow::AllocateBuffer(moves.bytes, pool));
  for (const auto& [from, place] : moves.places) std::memcpy(moves.to->mutable_data() + place.at, from, static_cast<size_t>(place.size));
  arrow::ArrayDataVector columns;
  columns.reserve(static_cast<size_t>(batch->num_columns()));
  for (const auto& column : batch->column_data()) columns.push_back(moves.Moved(*column));
  return arrow::RecordBatch::Make(batch->schema(), batch->num_rows(), std::move(columns));
}

/// Collects the batches of a result up to the limits.
///
/// A batch is kept as it came while that fits. When it does not, its rows are copied, as many as fit: a
/// slice would keep every buffer of the batch alive, however few of its rows were wanted. So a batch that
/// is a small part of something large is kept as what it is, and of the batch that crosses a limit the
/// rows before the limit are kept.
///
/// All that is kept counts against the limit of `pool`: what a driver allocated is copied into it, and what stays where it
/// is goes on `account`.
class Collector {
 public:
  explicit Collector(Limits limits, arrow::MemoryPool* pool = arrow::default_memory_pool(), Origin origin = Origin::kArrow, std::shared_ptr<Account> account = nullptr)
      : limits_(limits), pool_(pool), origin_(origin) {
    out_.account = std::move(account);
  }

  /// What somebody else counts of a batch. The collector takes over what it has to count itself, and leaves the rest here.
  struct Counted {
    Account& account;
    int64_t bytes;
  };

  /// Takes `batch`, or the first rows of it that fit. False once rows were turned away: reading can stop.
  bool Add(std::shared_ptr<arrow::RecordBatch> batch, Counted* counted = nullptr) {
    counted_ = counted;
    if (batch->num_rows() == 0) return true;
    const int64_t rows_left = limits_.max_rows - out_.rows, bytes_left = limits_.max_bytes - out_.bytes;
    if (rows_left > 0) {
      if (batch->num_rows() <= rows_left) {
        const int64_t added = ledger_.Add(*batch);
        if (added <= bytes_left) {
          failure_ = Own(batch, added, false);
          if (failure_.ok()) return true;
          out_.truncated = true;
          return false;
        }
        ledger_.Remove(*batch);
      }
      if (bytes_left > 0 && KeepPrefix(*batch, std::min(batch->num_rows(), rows_left), bytes_left) == batch->num_rows()) return true;
    }
    out_.truncated = true;
    return false;
  }

  /// Why rows were turned away that the limits would have let through: there was no memory to copy them.
  [[nodiscard]] const arrow::Status& failure() const { return failure_; }

  /// Whether the limits leave no room for another row.
  [[nodiscard]] bool full() const { return out_.rows >= limits_.max_rows || out_.bytes >= limits_.max_bytes; }

  /// What is kept so far takes this much.
  [[nodiscard]] int64_t bytes() const { return out_.bytes; }

  Fetched Finish(std::shared_ptr<arrow::Schema> schema) {
    out_.schema = std::move(schema);
    out_.no_memory = !failure_.ok();
    return std::move(out_);
  }

 private:
  /// Keeps `batch`, which the ledger has counted as `added`, if there is memory for it. What a driver has allocated is
  /// moved into the pool, unless `as_it_is` says that there is no room for that. What is not from the pool then is counted.
  arrow::Status Own(std::shared_ptr<arrow::RecordBatch> batch, int64_t added, bool as_it_is) {
    if (origin_ == Origin::kDriver && !as_it_is) {
      ledger_.Remove(*batch);  // by where its buffers are, and the driver will use those places again
      ARROW_ASSIGN_OR_RAISE(batch, TakeOver(batch, pool_));
      added = ledger_.Add(*batch);
    }
    if (out_.account != nullptr) {
      const auto foreign = [this](const arrow::Buffer& buffer) { return IsForeign(buffer, pool_); };
      int64_t elsewhere = foreign_.Additional(*batch, foreign);
      if (counted_ != nullptr) {
        const int64_t given = std::min(elsewhere, counted_->bytes);
        ARROW_RETURN_NOT_OK(counted_->account.Give(*out_.account, given));
        counted_->bytes -= given;
        elsewhere -= given;
      }
      if (elsewhere > 0) ARROW_RETURN_NOT_OK(out_.account->Grow(elsewhere));
      foreign_.Add(*batch, foreign);
    }
    Keep(std::move(batch), added);
    return arrow::Status::OK();
  }

  void Keep(std::shared_ptr<arrow::RecordBatch> batch, int64_t added) {
    out_.rows += batch->num_rows();
    out_.bytes += added;
    out_.batches.push_back(std::move(batch));
  }

  /// Keeps a copy of the first rows of `batch`: as many, up to `rows`, as take no more than `bytes`.
  /// Returns how many that was.
  int64_t KeepPrefix(const arrow::RecordBatch& batch, int64_t rows, int64_t bytes) {
    // Rows whose memory the result has already: a large batch comes in parts, which are pieces of the same buffers, and
    // a part before this one was kept whole. A slice takes nothing more then, and a copy would have the rows twice.
    // Not of a driver's batch: what is kept of those has been moved, and the driver uses their places again.
    if (origin_ != Origin::kDriver && ledger_.Additional(batch) == 0) {
      auto slice = batch.Slice(0, rows);
      const int64_t added = ledger_.Add(*slice);
      failure_ = Own(std::move(slice), added, true);
      return failure_.ok() ? rows : 0;
    }
    // What a copy of the first `count` rows refers to. Close to what the copy takes, and never falling
    // as `count` grows, so the longest prefix that fits can be searched for.
    const auto estimate = [&](int64_t count) {
      return ReferencedBytes(*batch.Slice(0, count)).ValueOr(std::numeric_limits<int64_t>::max());
    };
    int64_t fit = rows;
    if (estimate(rows) > bytes) {
      int64_t fits = 0, too_many = rows;
      while (too_many - fits > 1) {
        const int64_t middle = fits + (too_many - fits) / 2;
        (estimate(middle) <= bytes ? fits : too_many) = middle;
      }
      fit = fits;
    }
    while (fit > 0) {
      auto copy = Copy(*batch.Slice(0, fit));
      failure_ = copy.status();
      if (!copy.ok()) break;
      const int64_t added = ledger_.Add(**copy);
      if (added <= bytes) {
        failure_ = Own(std::move(*copy), added, false);
        return failure_.ok() ? fit : 0;
      }
      ledger_.Remove(**copy);
      // The copy took more than was estimated: validity bits, or buffers that a layout shares whole.
      fit = std::min(fit - 1, static_cast<int64_t>(static_cast<double>(fit) * static_cast<double>(bytes) / static_cast<double>(added)));
    }
    if (fit > 0 && rows < batch.num_rows()) {
      // The rows could not be copied. A slice keeps the whole batch alive, so it is taken only if all of that fits.
      auto slice = batch.Slice(0, rows);
      const int64_t added = ledger_.Add(*slice);
      if (added <= bytes) {
        failure_ = Own(std::move(slice), added, true);
        return failure_.ok() ? rows : 0;
      }
      ledger_.Remove(*slice);
    }
    return 0;
  }

  /// Whether any buffer of `data` is a driver's. An empty one counts: it keeps all of the driver's batch too.
  [[nodiscard]] bool IsDrivers(const arrow::ArrayData& data) const {
    return std::ranges::any_of(data.buffers, [this](const auto& buffer) { return buffer != nullptr && buffer->is_cpu() && IsForeign(*buffer, pool_); }) ||
           std::ranges::any_of(data.child_data, [this](const auto& child) { return IsDrivers(*child); }) || (data.dictionary != nullptr && IsDrivers(*data.dictionary));
  }

  /// `data` with dictionaries of its own at every depth, for those that are still a driver's.
  arrow::Result<std::shared_ptr<arrow::ArrayData>> WithOwnDictionaries(const arrow::ArrayData& data) const {
    auto copy = data.Copy();
    for (auto& child : copy->child_data) {
      ARROW_ASSIGN_OR_RAISE(child, WithOwnDictionaries(*child));
    }
    if (auto values = copy->dictionary; values != nullptr) {
      if (IsDrivers(*values)) {
        ARROW_ASSIGN_OR_RAISE(const auto own, arrow::Concatenate({arrow::MakeArray(values)}, pool_));
        values = own->data();
      }
      ARROW_ASSIGN_OR_RAISE(copy->dictionary, WithOwnDictionaries(*values));
    }
    return copy;
  }

  /// The same rows in buffers of their own. With dictionaries of their own too, if they are still a driver's: they would
  /// keep all the memory of the batch for these few rows.
  arrow::Result<std::shared_ptr<arrow::RecordBatch>> Copy(const arrow::RecordBatch& batch) const {
    arrow::ArrayVector columns;
    columns.reserve(static_cast<size_t>(batch.num_columns()));
    for (const auto& column : batch.columns()) {
      std::shared_ptr<arrow::Array> copy;
      if (HasViews(*column->type())) {
        // To concatenate them would copy the views alone, and the rows would keep all of the batch that they are from.
        ARROW_ASSIGN_OR_RAISE(copy, WithOwnViews(column, pool_));
      } else {
        ARROW_ASSIGN_OR_RAISE(copy, arrow::Concatenate({column}, pool_));
      }
      if (origin_ == Origin::kDriver) {
        ARROW_ASSIGN_OR_RAISE(auto data, WithOwnDictionaries(*copy->data()));
        copy = arrow::MakeArray(std::move(data));
      }
      columns.push_back(std::move(copy));
    }
    return arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns));
  }

  Limits limits_;
  arrow::MemoryPool* pool_;
  const Origin origin_;
  BufferLedger ledger_;
  BufferLedger foreign_{true};  // of what is kept, what is not from the pool
  Counted* counted_ = nullptr;  // of the batch that is being added
  arrow::Status failure_;
  Fetched out_;
};

/// The partitions of one result while they are read side by side.
///
/// The result is the partitions one after the other, cut at the limits. So what a partition may add
/// depends on what the partitions before it hold, and those may still be growing. A batch is taken while
/// it could be part of the result as things stand, and let go again once earlier partitions have filled
/// the room it was in. All partitions together then hold no more than one result may, and one batch:
/// not one result each.
class OrderedParts {
  /// Tells what `account_` has to count.
  [[nodiscard]] auto Foreign() const {
    return [this](const arrow::Buffer& buffer) { return IsForeign(buffer, pool_); };
  }

 public:
  /// With a `pool`, the batches are a driver's, and are moved there as they come. What stays where it is goes on `account`.
  OrderedParts(size_t count, Limits limits, arrow::MemoryPool* pool = nullptr, std::shared_ptr<Account> account = nullptr)
      : limits_(limits), pool_(pool), account_(std::move(account)), parts_(count) {}

  /// False if partition `part` need not be read at all: nothing of it can be part of the result, and it
  /// is already known that the source has more rows than the result.
  [[nodiscard]] bool Wanted(size_t part) const {
    const std::lock_guard lock(mutex_);
    return !(more_ && Full(Before(part)));
  }

  /// Offers the next batch of partition `part`. False when its reader should stop.
  bool Add(size_t part, std::shared_ptr<arrow::RecordBatch> batch) {
    if (batch->num_rows() == 0) return true;
    Part& own = parts_[part];
    arrow::Status taken;
    bool cut = false;
    if (pool_ != nullptr) {
      // What is before this batch only grows, so what does not fit now never will, and is not copied: there may be no
      // memory for all of the batch, where there is for the rows that are wanted.
      Limits left = limits_;
      int64_t added = 0;
      {
        const std::lock_guard lock(mutex_);
        const Held held = Before(part);
        if (Full({held.rows + own.rows, held.bytes + own.bytes, held.ended})) {
          more_ = true;
          return false;
        }
        left.max_rows -= held.rows + own.rows;
        left.max_bytes -= held.bytes + own.bytes;
        added = own.ledger.Additional(*batch);
      }
      if (batch->num_rows() > left.max_rows || added > left.max_bytes) {
        left.max_bytes += BufferLedger().Add(*batch) - added;  // the dictionary that it shares with those before it
        Collector first(left, pool_, Origin::kDriver);
        cut = !first.Add(batch);
        taken = first.failure();
        Fetched rows = first.Finish(nullptr);
        batch = rows.batches.empty() ? nullptr : std::move(rows.batches.front());
      } else {
        auto moved = TakeOver(batch, pool_);
        taken = moved.status();
        batch = moved.ok() ? std::move(*moved) : nullptr;
      }
    }
    const std::lock_guard lock(mutex_);
    Held held = Before(part);
    held.rows += own.rows;
    held.bytes += own.bytes;
    if (Full(held)) {  // the result ends before this batch
      more_ = true;
      return false;
    }
    if (batch != nullptr && account_ != nullptr) {
      const int64_t elsewhere = foreign_.Additional(*batch, Foreign());
      if (arrow::Status grown = elsewhere > 0 ? account_->Grow(elsewhere) : arrow::Status::OK(); !grown.ok()) {
        taken = std::move(grown);
        batch = nullptr;
      } else {
        foreign_.Add(*batch, Foreign());
      }
    }
    if (batch != nullptr) {
      const int64_t rows = batch->num_rows(), bytes = own.ledger.Add(*batch);
      own.rows += rows;
      own.bytes += bytes;
      own.batches.push_back(std::move(batch));
      held.rows += rows;
      held.bytes += bytes;
    }
    // The rows of later partitions cannot stand in for those that were left out here.
    own.failure = std::move(taken);
    own.ended = cut || !own.failure.ok();
    held.ended = own.ended;
    // When the result ends inside this batch, there is nothing more to learn from this partition. When it
    // ends exactly with it, the next batch is what tells whether the source had more.
    const bool ends_inside = held.ended || held.rows > limits_.max_rows || held.bytes > limits_.max_bytes;
    if (ends_inside) more_ = true;

    // What later partitions hold may have lost the room it was in.
    for (size_t later = part + 1; later < parts_.size(); ++later) {
      Part& other = parts_[later];
      // With its last batch it is not full, so without it neither: the usual case, and nothing to look at.
      while (!other.batches.empty() && Full({held.rows + other.rows, held.bytes + other.bytes, held.ended})) {
        const arrow::RecordBatch& last = *other.batches.back();
        const int64_t freed = other.ledger.Remove(last);
        if (!Full({held.rows + other.rows - last.num_rows(), held.bytes + other.bytes - freed, held.ended})) {
          other.ledger.Add(last);  // the result reaches into this batch, or past it: it stays
          break;
        }
        other.rows -= last.num_rows();
        other.bytes -= freed;
        const int64_t elsewhere = foreign_.Remove(last);
        other.batches.pop_back();
        if (elsewhere > 0) account_->Shrink(elsewhere);
        more_ = true;
      }
      held.rows += other.rows;
      held.bytes += other.bytes;
    }
    return !ends_inside;
  }

  /// What all partitions hold at this moment.
  [[nodiscard]] int64_t bytes() const {
    const std::lock_guard lock(mutex_);
    return Before(parts_.size()).bytes;
  }

  /// The result. Call it when every reader is done.
  Fetched Finish(std::shared_ptr<arrow::Schema> schema) {
    const std::lock_guard lock(mutex_);
    Collector collector(limits_, pool_ == nullptr ? arrow::default_memory_pool() : pool_, Origin::kDriver);  // what it gets is counted
    bool room = true;
    for (Part& part : parts_) {
      for (auto& batch : part.batches) {
        if (room) room = collector.Add(std::move(batch));
      }
      if (collector.full()) room = false;  // the result is complete. What a later partition had no memory for is no part of it
      if (room && part.ended) {
        room = false;
        failure_ = part.failure;
      }
      part = Part();
    }
    if (failure_.ok()) failure_ = collector.failure();
    Fetched fetched = collector.Finish(std::move(schema));
    fetched.truncated = fetched.truncated || more_;
    fetched.no_memory = !failure_.ok();
    if (account_ != nullptr) {
      BufferLedger before = std::exchange(foreign_, BufferLedger(true)), after(true);
      int64_t gone = before.total();
      for (const auto& batch : fetched.batches) gone -= after.Add(*batch, Foreign());
      if (gone > 0) account_->Shrink(gone);
      fetched.account = std::move(account_);
    }
    return fetched;
  }

  /// Why the result ends before its limits, once it is finished: there was no memory for more.
  [[nodiscard]] const arrow::Status& failure() const { return failure_; }

 private:
  struct Part {
    BatchVector batches;
    BufferLedger ledger{};
    int64_t rows = 0;
    int64_t bytes = 0;
    bool ended = false;     // the result ends after its batches, whatever later partitions have
    arrow::Status failure;  // why, if there was no memory for its next batch
  };
  struct Held {
    int64_t rows = 0;
    int64_t bytes = 0;
    bool ended = false;
  };

  /// What the partitions before `part` hold.
  [[nodiscard]] Held Before(size_t part) const {
    Held held;
    for (size_t i = 0; i < part; ++i) {
      held.rows += parts_[i].rows;
      held.bytes += parts_[i].bytes;
      held.ended = held.ended || parts_[i].ended;
    }
    return held;
  }

  [[nodiscard]] bool Full(Held held) const { return held.ended || held.rows >= limits_.max_rows || held.bytes >= limits_.max_bytes; }

  const Limits limits_;
  arrow::MemoryPool* const pool_;
  std::shared_ptr<Account> account_;
  mutable std::mutex mutex_;
  std::vector<Part> parts_;
  BufferLedger foreign_{true};  // of what the partitions hold, what is not from the pool
  arrow::Status failure_;
  bool more_ = false;  // the source has rows that are not part of the result
};

}  // namespace mcp::results
