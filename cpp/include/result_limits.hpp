// result_limits.hpp
//
// How much of a source's answer becomes a result: the rows and bytes a result may hold, and the code that
// keeps what is collected to them - from one stream, or from the partitions of a statement read side by side.

#pragma once

#include <arrow/api.h>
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
};

/// Memory that counts against the limit of the server without having come from its pool: what somebody else allocated, or
/// what is set aside for somebody. It counts until released or the account goes.
class Account {
 public:
  virtual ~Account() = default;
  /// Counts that many bytes more, or says why there is no room for them.
  virtual arrow::Status Grow(int64_t bytes) = 0;
  /// Stops counting bytes that are no longer retained.
  virtual void Shrink(int64_t bytes) = 0;
};

/// Who allocated the batches that a source hands out.
enum class Origin {
  kPool,    // the pool that has the limit, which counts them
  kArrow,   // Arrow, from another pool. They take what they say
  kDriver,  // a driver. They can take more than they say, and the pool knows nothing of them
};

/// What a source returned, before it becomes a handle.
struct Fetched {
  std::shared_ptr<arrow::Schema> schema;
  BatchVector batches = {};
  int64_t rows = 0;
  int64_t bytes = 0;           // what the batches keep in memory
  bool truncated = false;      // the source had more than the limits let through
  int64_t rows_affected = -1;  // for statements that change data, when the driver says
  std::string remark = {};     // anything else the caller should know, as sentences
  std::string lost = {};       // why the rows of a statement that has changed data are not here
  std::shared_ptr<Account> account = {};  // for what of the batches is not from the pool that has the limit
  bool no_memory = false;      // it was cut because there was no memory for more, and not at a limit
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

/// The bytes that the rows of `batch` refer to, which are fewer than its buffers have when it is a slice.
///
/// A union without rows has no buffers when it was read from a file, as in a column of lists that are all empty.
/// Arrow's function (27.0.0) looks into them all the same, and that ends the process.
inline arrow::Result<int64_t> ReferencedBytes(const arrow::RecordBatch& batch) {
  arrow::ArrayDataVector columns;
  for (const auto& column : batch.column_data()) columns.push_back(WithUnionBuffers(*column));
  return arrow::util::ReferencedBufferSize(*arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns)));
}

/// Counts the memory that batches keep alive.
///
/// A buffer counts once, however many batches, columns or slices point at it. A scanner hands a large
/// batch out as many slices of the same buffers, and the batches of a stream share one dictionary: adding
/// up what each batch refers to would count such memory many times over.
class BufferLedger {
 public:
  /// Bytes a batch would add without changing the ledger.
  int64_t Additional(const arrow::RecordBatch& batch, bool (*counts)(const arrow::Buffer&) = nullptr) const {
    std::unordered_map<const uint8_t*, int64_t> sizes;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (counts == nullptr || counts(buffer)) {
        int64_t& size = sizes[buffer.data()];
        size = std::max(size, buffer.size());
      }
    });
    int64_t added = 0;
    for (const auto& [data, size] : sizes) {
      const auto found = entries_.find(data);
      added += std::max<int64_t>(0, size - (found == entries_.end() ? 0 : found->second.size));
    }
    return added;
  }

  /// Bytes a batch would add that it shares with `source`.
  int64_t AdditionalShared(const arrow::RecordBatch& batch, const BufferLedger& source) const {
    std::unordered_map<const uint8_t*, int64_t> sizes;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (!source.entries_.contains(buffer.data())) return;
      int64_t& size = sizes[buffer.data()];
      size = std::max(size, buffer.size());
    });
    int64_t added = 0;
    for (const auto& [data, size] : sizes) {
      const auto found = entries_.find(data);
      added += std::max<int64_t>(0, size - (found == entries_.end() ? 0 : found->second.size));
    }
    return added;
  }

  /// Counts the buffers of `batch`, or those that pass `counts`. Returns the bytes that were not counted before.
  int64_t Add(const arrow::RecordBatch& batch, bool (*counts)(const arrow::Buffer&) = nullptr) {
    ++visit_;
    int64_t added = 0;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (counts != nullptr && !counts(buffer)) return;
      Entry& entry = entries_[buffer.data()];
      if (buffer.size() > entry.size) {
        added += buffer.size() - entry.size;
        entry.size = buffer.size();
      }
      if (std::exchange(entry.visit, visit_) != visit_) ++entry.users;  // once per batch, however often it uses the buffer
    });
    return added;
  }

  /// Takes back what Add counted for `batch`. Returns the bytes that nothing else keeps alive.
  int64_t Remove(const arrow::RecordBatch& batch, bool (*counts)(const arrow::Buffer&) = nullptr) {
    ++visit_;
    int64_t removed = 0;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (counts != nullptr && !counts(buffer)) return;
      const auto found = entries_.find(buffer.data());
      if (found == entries_.end() || std::exchange(found->second.visit, visit_) == visit_) return;
      if (--found->second.users == 0) {
        removed += found->second.size;
        entries_.erase(found);
      }
    });
    return removed;
  }

  void AddShared(const arrow::RecordBatch& batch, const BufferLedger& source) {
    ++visit_;
    Each(batch, [&](const arrow::Buffer& buffer) {
      if (!source.entries_.contains(buffer.data())) return;
      Entry& entry = entries_[buffer.data()];
      if (buffer.size() > entry.size) entry.size = buffer.size();
      if (std::exchange(entry.visit, visit_) != visit_) ++entry.users;
    });
  }

 private:
  struct Entry {
    int64_t size = 0;
    int64_t users = 0;   // batches that use the buffer
    uint64_t visit = 0;  // the Add or Remove that saw it last
  };

  template <typename Visitor>
  static void Each(const arrow::ArrayData& data, Visitor& visitor) {
    for (const auto& buffer : data.buffers) {
      if (buffer != nullptr && buffer->is_cpu()) {
        const arrow::Buffer* root = buffer.get();
        while (root->parent() != nullptr) root = root->parent().get();
        if (root->is_cpu() && root->size() > 0) visitor(*root);
      }
    }
    for (const auto& child : data.child_data) {
      if (child != nullptr) Each(*child, visitor);
    }
    if (data.dictionary != nullptr) Each(*data.dictionary, visitor);
  }

  template <typename Visitor>
  static void Each(const arrow::RecordBatch& batch, Visitor&& visitor) {
    for (const auto& column : batch.column_data()) Each(*column, visitor);
  }

  std::unordered_map<const uint8_t*, Entry> entries_;  // by where the buffer's bytes are
  uint64_t visit_ = 0;
};

/// Whether a buffer of a batch that came from a driver is still the driver's. What comes through the C interface cannot be
/// written to, and what Arrow allocates can.
inline bool IsForeign(const arrow::Buffer& buffer) { return !buffer.is_mutable(); }

namespace detail {

/// Where each buffer of a batch that is a driver's goes in one new buffer, by where it is now.
struct Moves {
  struct Place {
    int64_t at, size;
  };
  std::unordered_map<const uint8_t*, Place> places;
  int64_t bytes = 0;
  std::shared_ptr<arrow::Buffer> to;
  bool detach = false;

  static const arrow::Buffer& Root(const arrow::Buffer& buffer) {
    const arrow::Buffer* root = &buffer;
    while (root->parent() != nullptr) root = root->parent().get();
    return *root;
  }

  static bool HasForeign(const arrow::ArrayData& data) {
    for (const auto& buffer : data.buffers) {
      if (buffer != nullptr && Root(*buffer).size() > 0 && IsForeign(Root(*buffer))) return true;
    }
    for (const auto& child : data.child_data) {
      if (child != nullptr && HasForeign(*child)) return true;
    }
    return data.dictionary != nullptr && HasForeign(*data.dictionary);
  }

  /// Moving one subtree must not leave the rest of the same imported batch retaining its source allocation.
  static bool CanMove(const arrow::ArrayData& data, bool detach = false) {
    if (!Takes(data, detach)) return !HasForeign(data);
    bool foreign_here = false;
    for (const auto& buffer : data.buffers) {
      if (buffer == nullptr || Root(*buffer).size() == 0 || !IsForeign(Root(*buffer))) continue;
      foreign_here = true;
      if (!Root(*buffer).is_cpu()) return false;
    }
    if (!detach && foreign_here && arrow::is_binary_view_like(data.type->id())) return false;
    if (!detach && data.dictionary != nullptr && HasForeign(*data.dictionary)) return false;
    for (const auto& child : data.child_data) {
      if (child != nullptr && !CanMove(*child, detach)) return false;
    }
    if (detach && data.dictionary != nullptr && !CanMove(*data.dictionary, detach)) return false;
    return true;
  }

  /// A slice shares its buffers with the original batch; string views and dictionaries can share source storage too.
  static bool Takes(const arrow::ArrayData& data, bool detach = false) {
    return detach || (data.offset == 0 && !arrow::is_binary_view_like(data.type->id()));
  }
  static bool Takes(const arrow::Buffer* buffer) {
    return buffer != nullptr && Root(*buffer).size() > 0 && Root(*buffer).is_cpu() && IsForeign(Root(*buffer));
  }

  void Plan(const arrow::ArrayData& data) {
    if (!Takes(data, detach)) return;
    for (const auto& buffer : data.buffers) {
      if (!Takes(buffer.get())) continue;
      const arrow::Buffer& root = Root(*buffer);
      auto [place, fresh] = places.try_emplace(root.data(), Place{0, root.size()});
      if (!fresh) place->second.size = std::max(place->second.size, root.size());
    }
    for (const auto& child : data.child_data) Plan(*child);
    if (detach && data.dictionary != nullptr) Plan(*data.dictionary);
  }

  void Arrange() {
    for (auto& [from, place] : places) {
      (void)from;
      place.at = (bytes + 63) / 64 * 64;
      bytes = place.at + place.size;
    }
  }

  /// The same array with moved buffers, and dictionaries too when detaching.
  [[nodiscard]] std::shared_ptr<arrow::ArrayData> Moved(const arrow::ArrayData& data) const {
    auto moved = data.Copy();
    if (!Takes(data, detach)) return moved;
    for (auto& buffer : moved->buffers) {
      if (!Takes(buffer.get())) continue;
      const arrow::Buffer& root = Root(*buffer);
      const int64_t offset = buffer->size() == 0 ? 0 : static_cast<int64_t>(buffer->data() - root.data());
      const int64_t at = places.at(root.data()).at + offset, size = buffer->size();
      buffer = arrow::SliceMutableBuffer(to, at, size);
    }
    for (auto& child : moved->child_data) child = Moved(*child);
    if (detach && moved->dictionary != nullptr) moved->dictionary = Moved(*moved->dictionary);
    return moved;
  }
};

}  // namespace detail

/// The same batch in memory of `pool`, so that what the driver has allocated for it can go. If any foreign dictionary,
/// slice or view cannot move with the whole batch, it stays unchanged instead. With `detach`, every CPU foreign buffer
/// is copied, including those in slices, views, and dictionaries; non-CPU buffers or insufficient allowance are errors.
/// Moved buffers share one aligned allocation.
inline arrow::Result<std::shared_ptr<arrow::RecordBatch>> TakeOver(const std::shared_ptr<arrow::RecordBatch>& batch, arrow::MemoryPool* pool,
                                                                   int64_t byte_allowance = std::numeric_limits<int64_t>::max(), bool detach = false) {
  detail::Moves moves;
  moves.detach = detach;
  for (const auto& column : batch->column_data()) {
    if (!detail::Moves::CanMove(*column, detach)) {
      if (detach) return arrow::Status::NotImplemented("Cannot detach a foreign buffer that is not in CPU memory");
      return batch;
    }
  }
  for (const auto& column : batch->column_data()) moves.Plan(*column);
  moves.Arrange();
  if (moves.bytes == 0) return batch;
  if (moves.bytes > byte_allowance) {
    if (detach) return arrow::Status::OutOfMemory("Not enough memory to detach foreign buffers");
    return batch;
  }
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
  explicit Collector(Limits limits, arrow::MemoryPool* pool = arrow::default_memory_pool(), Origin origin = Origin::kPool, std::shared_ptr<Account> account = nullptr)
      : limits_(limits), pool_(pool), origin_(account == nullptr ? Origin::kPool : origin) {
    out_.account = std::move(account);
  }

  /// Takes `batch`, or the first rows of it that fit. False once rows were turned away: reading can stop.
  bool Add(std::shared_ptr<arrow::RecordBatch> batch) {
    if (batch->num_rows() == 0) return true;
    const int64_t rows_left = limits_.max_rows - out_.rows, bytes_left = limits_.max_bytes - out_.bytes;
    if (rows_left > 0) {
      if (batch->num_rows() <= rows_left) {
        const int64_t added = ledger_.Add(*batch);
        if (added <= bytes_left) {
          failure_ = Own(batch, added, origin_ == Origin::kArrow, bytes_left);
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

  /// What is kept so far takes this much.
  [[nodiscard]] int64_t bytes() const { return out_.bytes; }
  [[nodiscard]] bool LimitReached() const { return out_.rows >= limits_.max_rows || out_.bytes >= limits_.max_bytes; }

  Fetched Finish(std::shared_ptr<arrow::Schema> schema) {
    out_.schema = std::move(schema);
    out_.no_memory = !failure_.ok();
    return std::move(out_);
  }

 private:
  /// Keeps `batch`, which the ledger has counted as `added`, if there is memory for it. `whole` says that none of it is
  /// from the pool. Otherwise what is still a driver's is moved there, or counted.
  arrow::Status Own(std::shared_ptr<arrow::RecordBatch> batch, int64_t added, bool whole, int64_t byte_allowance,
                    const arrow::RecordBatch* source = nullptr) {
    if (origin_ == Origin::kDriver && !whole) {
      auto original = batch;
      ledger_.Remove(*batch);  // by where its buffers are, and the driver will use those places again
      const int64_t additional = ledger_.Additional(*batch);
      const int64_t foreign = ledger_.Additional(*batch, IsForeign);
      const int64_t move_allowance = std::max<int64_t>(0, byte_allowance - (additional - foreign));
      ARROW_ASSIGN_OR_RAISE(batch, TakeOver(batch, pool_, move_allowance));
      added = ledger_.Add(*batch);
      if (added > byte_allowance) {
        ledger_.Remove(*batch);
        batch = std::move(original);
        added = ledger_.Add(*batch);
      }
    }
    BufferLedger source_buffers;
    if (origin_ == Origin::kArrow && !whole && source != nullptr) source_buffers.Add(*source);
    if (origin_ != Origin::kPool) {
      const int64_t elsewhere = origin_ == Origin::kDriver
                                    ? foreign_.Additional(*batch, IsForeign)
                                    : whole ? added : source != nullptr ? foreign_.AdditionalShared(*batch, source_buffers) : 0;
      if (elsewhere > 0) {
        const arrow::Status grown = out_.account->Grow(elsewhere);
        if (!grown.ok()) {
          ledger_.Remove(*batch);
          return grown;
        }
      }
      if (origin_ == Origin::kDriver) foreign_.Add(*batch, IsForeign);
      if (origin_ == Origin::kArrow) {
        if (whole) {
          foreign_.Add(*batch);
        } else if (source != nullptr) {
          foreign_.AddShared(*batch, source_buffers);
        }
      }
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
      auto candidate = std::move(*copy);
      if (std::any_of(candidate->column_data().begin(), candidate->column_data().end(),
                      [](const auto& column) { return detail::Moves::HasForeign(*column); })) {
        candidate = batch.Slice(0, fit);
      }
      const int64_t added = ledger_.Add(*candidate);
      if (added <= bytes) {
        failure_ = Own(std::move(candidate), added, false, bytes, &batch);
        return failure_.ok() ? fit : 0;
      }
      ledger_.Remove(*candidate);
      // The copy took more than was estimated: validity bits, or buffers that a layout shares whole.
      fit = std::min(fit - 1, static_cast<int64_t>(static_cast<double>(fit) * static_cast<double>(bytes) / static_cast<double>(added)));
    }
    if (fit > 0 && rows < batch.num_rows()) {
      // The rows could not be copied. A slice keeps the whole batch alive, so it is taken only if all of that fits.
      auto slice = batch.Slice(0, rows);
      const int64_t added = ledger_.Add(*slice);
      if (added <= bytes) {
        failure_ = Own(std::move(slice), added, true, bytes);
        return failure_.ok() ? rows : 0;
      }
      ledger_.Remove(*slice);
    }
    return 0;
  }

  /// The same rows in buffers of their own.
  arrow::Result<std::shared_ptr<arrow::RecordBatch>> Copy(const arrow::RecordBatch& batch) const {
    arrow::ArrayVector columns;
    columns.reserve(static_cast<size_t>(batch.num_columns()));
    for (const auto& column : batch.columns()) {
      ARROW_ASSIGN_OR_RAISE(auto copy, arrow::Concatenate({column}, pool_));
      columns.push_back(std::move(copy));
    }
    return arrow::RecordBatch::Make(batch.schema(), batch.num_rows(), std::move(columns));
  }

  Limits limits_;
  arrow::MemoryPool* pool_;
  const Origin origin_;
  BufferLedger ledger_;
  BufferLedger foreign_;  // of the batches of a driver, what is still the driver's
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
 public:
  /// With a `pool`, the batches are a driver's. Foreign buffers are reserved as they are retained.
  OrderedParts(size_t count, Limits limits, arrow::MemoryPool* pool = nullptr, std::shared_ptr<Account> account = nullptr)
      : limits_(limits), pool_(pool), account_(std::move(account)), parts_(count) {}
  ~OrderedParts() {
    for (Part& part : parts_) part.batches.clear();
    if (account_ != nullptr && foreign_bytes_ > 0) account_->Shrink(foreign_bytes_);
  }

  /// False if partition `part` need not be read at all: nothing of it can be part of the result, and it
  /// is already known that the source has more rows than the result.
  [[nodiscard]] bool Wanted(size_t part) const {
    const std::lock_guard lock(mutex_);
    return !(more_ && Full(Before(part)));
  }

  /// Offers the next batch of partition `part`. False when its reader should stop.
  bool Add(size_t part, std::shared_ptr<arrow::RecordBatch> batch) {
    if (batch->num_rows() == 0) return true;
    const std::lock_guard lock(mutex_);
    Part& own = parts_[part];
    arrow::Status taken;
    bool cut = false;
    if (pool_ != nullptr) {
      // Check allowance while holding the lock: an earlier partition cannot fill it during takeover.
      Limits left = limits_;
      int64_t added = 0;
      const Held before = Before(part);
      if (Full({before.rows + own.rows, before.bytes + own.bytes, before.ended})) {
        more_ = true;
        return false;
      }
      left.max_rows -= before.rows + own.rows;
      left.max_bytes -= before.bytes + own.bytes;
      added = own.ledger.Additional(*batch);
      if (batch->num_rows() > left.max_rows || added > left.max_bytes) {
        left.max_bytes += BufferLedger().Add(*batch) - added;  // the dictionary that it shares with those before it
        Collector first(left, pool_);
        cut = !first.Add(batch);
        taken = first.failure();
        Fetched rows = first.Finish(nullptr);
        batch = rows.batches.empty() ? nullptr : std::move(rows.batches.front());
      } else {
        auto source = batch;
        const int64_t foreign = own.ledger.Additional(*batch, IsForeign);
        const int64_t move_allowance = std::max<int64_t>(0, left.max_bytes - (added - foreign));
        auto moved = TakeOver(batch, pool_, move_allowance);
        taken = moved.status();
        if (!moved.ok()) {
          batch = nullptr;
        } else {
          batch = std::move(*moved);
          if (batch != source) {
            const int64_t actual = own.ledger.Additional(*batch);
            if (actual > left.max_bytes) batch = std::move(source);
          }
        }
      }
    }
    Held held = Before(part);
    held.rows += own.rows;
    held.bytes += own.bytes;
    if (Full(held)) {  // the result ends before this batch
      more_ = true;
      return false;
    }
    if (batch != nullptr) {
      const int64_t foreign_added = foreign_.Additional(*batch, IsForeign);
      if (account_ != nullptr && foreign_added > 0) {
        const arrow::Status grown = account_->Grow(foreign_added);
        if (!grown.ok()) {
          taken = grown;
          batch.reset();
        }
      }
      if (batch != nullptr) {
        foreign_.Add(*batch, IsForeign);
        foreign_bytes_ += foreign_added;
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
        const int64_t foreign_freed = DropForeignReferences(last);
        other.batches.pop_back();
        if (account_ != nullptr && foreign_freed > 0) account_->Shrink(foreign_freed);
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
  Fetched Finish(std::shared_ptr<arrow::Schema> schema, arrow::MemoryPool* pool = arrow::default_memory_pool(), std::shared_ptr<Account> account = nullptr) {
    const std::lock_guard lock(mutex_);
    const bool reserved = account_ != nullptr;
    Collector collector(limits_, pool, reserved ? Origin::kPool : Origin::kDriver, reserved ? nullptr : std::move(account));
    bool room = true;
    for (Part& part : parts_) {
      for (auto& batch : part.batches) {
        if (room) room = collector.Add(std::move(batch));
      }
      if (room && part.ended) {
        room = false;
        if (!collector.LimitReached()) failure_ = part.failure;
      }
      part = Part{};
    }
    if (failure_.ok()) failure_ = collector.failure();
    Fetched fetched = collector.Finish(std::move(schema));
    if (reserved) {
      BufferLedger retained;
      int64_t retained_bytes = 0;
      for (const auto& batch : fetched.batches) retained_bytes += retained.Add(*batch, IsForeign);
      if (foreign_bytes_ > retained_bytes) account_->Shrink(foreign_bytes_ - retained_bytes);
      fetched.account = account_;
      foreign_bytes_ = 0;
      account_.reset();
    }
    fetched.truncated = fetched.truncated || more_;
    fetched.no_memory = !failure_.ok();
    return fetched;
  }

  /// Why the result ends before its limits, once it is finished: there was no memory for more.
  [[nodiscard]] const arrow::Status& failure() const { return failure_; }

 private:
  struct Part {
    BatchVector batches;
    BufferLedger ledger;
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

  int64_t DropForeignReferences(const arrow::RecordBatch& batch) {
    const int64_t released = foreign_.Remove(batch, IsForeign);
    foreign_bytes_ -= released;
    return released;
  }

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
  BufferLedger foreign_;
  int64_t foreign_bytes_ = 0;
  arrow::Status failure_;
  bool more_ = false;  // the source has rows that are not part of the result
};

}  // namespace mcp::results
