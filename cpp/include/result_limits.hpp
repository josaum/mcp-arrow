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
  bool pooled = false;         // the batches were allocated from the pool that has a limit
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
  /// Counts the buffers of `batch`. Returns the bytes that were not counted before.
  int64_t Add(const arrow::RecordBatch& batch) {
    ++visit_;
    int64_t added = 0;
    Each(batch, [&](const arrow::Buffer& buffer) {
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

 private:
  struct Entry {
    int64_t size = 0;
    int64_t users = 0;   // batches that use the buffer
    uint64_t visit = 0;  // the Add or Remove that saw it last
  };

  template <typename Visitor>
  static void Each(const arrow::ArrayData& data, Visitor& visitor) {
    for (const auto& buffer : data.buffers) {
      if (buffer != nullptr && buffer->is_cpu() && buffer->size() > 0) visitor(*buffer);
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

/// Collects the batches of a result up to the limits.
///
/// A batch is kept as it came while that fits. When it does not, its rows are copied, as many as fit: a
/// slice would keep every buffer of the batch alive, however few of its rows were wanted. So a batch that
/// is a small part of something large is kept as what it is, and of the batch that crosses a limit the
/// rows before the limit are kept.
class Collector {
 public:
  explicit Collector(Limits limits, arrow::MemoryPool* pool = arrow::default_memory_pool()) : limits_(limits), pool_(pool) {}

  /// Takes `batch`, or the first rows of it that fit. False once rows were turned away: reading can stop.
  bool Add(std::shared_ptr<arrow::RecordBatch> batch) {
    if (batch->num_rows() == 0) return true;
    const int64_t rows_left = limits_.max_rows - out_.rows, bytes_left = limits_.max_bytes - out_.bytes;
    if (rows_left > 0) {
      if (batch->num_rows() <= rows_left) {
        const int64_t added = ledger_.Add(*batch);
        if (added <= bytes_left) {
          Keep(std::move(batch), added);
          return true;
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

  Fetched Finish(std::shared_ptr<arrow::Schema> schema) {
    out_.schema = std::move(schema);
    out_.no_memory = !failure_.ok();
    return std::move(out_);
  }

 private:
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
      const int64_t added = ledger_.Add(**copy);
      if (added <= bytes) {
        Keep(std::move(*copy), added);
        out_.pooled = true;
        return fit;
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
        failure_ = arrow::Status::OK();
        Keep(std::move(slice), added);
        return rows;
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
  BufferLedger ledger_;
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
  OrderedParts(size_t count, Limits limits) : limits_(limits), parts_(count) {}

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
    Held held = Before(part);
    held.rows += own.rows;
    held.bytes += own.bytes;
    if (Full(held)) {  // the result ends before this batch
      more_ = true;
      return false;
    }
    const int64_t rows = batch->num_rows(), bytes = own.ledger.Add(*batch);
    own.rows += rows;
    own.bytes += bytes;
    own.batches.push_back(std::move(batch));
    held.rows += rows;
    held.bytes += bytes;
    // When the result ends inside this batch, there is nothing more to learn from this partition. When it
    // ends exactly with it, the next batch is what tells whether the source had more.
    const bool ends_inside = held.rows > limits_.max_rows || held.bytes > limits_.max_bytes;
    if (ends_inside) more_ = true;

    // What later partitions hold may have lost the room it was in.
    for (size_t later = part + 1; later < parts_.size(); ++later) {
      Part& other = parts_[later];
      // With its last batch it is not full, so without it neither: the usual case, and nothing to look at.
      while (!other.batches.empty() && Full({held.rows + other.rows, held.bytes + other.bytes})) {
        const arrow::RecordBatch& last = *other.batches.back();
        const int64_t freed = other.ledger.Remove(last);
        if (!Full({held.rows + other.rows - last.num_rows(), held.bytes + other.bytes - freed})) {
          other.ledger.Add(last);  // the result reaches into this batch, or past it: it stays
          break;
        }
        other.rows -= last.num_rows();
        other.bytes -= freed;
        other.batches.pop_back();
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
  Fetched Finish(std::shared_ptr<arrow::Schema> schema, arrow::MemoryPool* pool = arrow::default_memory_pool()) {
    const std::lock_guard lock(mutex_);
    Collector collector(limits_, pool);
    bool room = true;
    for (Part& part : parts_) {
      for (auto& batch : part.batches) {
        if (room) room = collector.Add(std::move(batch));
      }
      part = Part{};
    }
    Fetched fetched = collector.Finish(std::move(schema));
    fetched.truncated = fetched.truncated || more_;
    return fetched;
  }

 private:
  struct Part {
    BatchVector batches;
    BufferLedger ledger;
    int64_t rows = 0;
    int64_t bytes = 0;
  };
  struct Held {
    int64_t rows = 0;
    int64_t bytes = 0;
  };

  /// What the partitions before `part` hold.
  [[nodiscard]] Held Before(size_t part) const {
    Held held;
    for (size_t i = 0; i < part; ++i) {
      held.rows += parts_[i].rows;
      held.bytes += parts_[i].bytes;
    }
    return held;
  }

  [[nodiscard]] bool Full(Held held) const { return held.rows >= limits_.max_rows || held.bytes >= limits_.max_bytes; }

  const Limits limits_;
  mutable std::mutex mutex_;
  std::vector<Part> parts_;
  bool more_ = false;  // the source has rows that are not part of the result
};

}  // namespace mcp::results
