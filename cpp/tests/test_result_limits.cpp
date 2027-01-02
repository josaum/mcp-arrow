// What result_limits.hpp keeps of a source's answer: how memory is counted, how the batch that does not
// fit is cut, and how the partitions of one result share what a result may hold. No database is needed
// here; real sources are exercised by tests/test_sources.py.

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <arrow/api.h>
#include <arrow/array/concatenate.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api.h>
#include <arrow/extension/uuid.h>
#include <arrow/json/from_string.h>
#include <arrow/util/byte_size.h>

#include "result_limits.hpp"

namespace {

using mcp::results::Account;
using mcp::results::BufferLedger;
using mcp::results::Collector;
using mcp::results::Fetched;
using mcp::results::Limits;
using mcp::results::OrderedParts;
using mcp::results::Origin;

int g_failures = 0;

#define CHECK(condition)                                                                 \
  do {                                                                                   \
    if (!(condition)) {                                                                  \
      std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #condition); \
      ++g_failures;                                                                      \
    }                                                                                    \
  } while (false)

template <typename T>
T Must(arrow::Result<T> result, int line) {
  if (!result.ok()) {
    std::fprintf(stderr, "%s:%d: %s\n", __FILE__, line, result.status().ToString().c_str());
    std::exit(1);
  }
  return std::move(result).ValueUnsafe();
}
#define MUST(expression) Must((expression), __LINE__)

constexpr int64_t kNoLimit = int64_t{1} << 60;

/// The bytes that rows of eight bytes each may take under `limits`.
int64_t RoomFor(const mcp::results::Limits& limits) { return std::min(limits.max_bytes, limits.max_rows >= kNoLimit / 8 ? kNoLimit : limits.max_rows * 8); }

std::shared_ptr<arrow::RecordBatch> OneColumn(const char* name, const std::shared_ptr<arrow::Array>& column) {
  return arrow::RecordBatch::Make(arrow::schema({arrow::field(name, column->type())}), column->length(), {column});
}

/// `count` numbers from `first`, in one buffer of exactly eight bytes a row.
std::shared_ptr<arrow::RecordBatch> Numbers(int64_t first, int64_t count) {
  arrow::Int64Builder builder;
  for (int64_t i = 0; i < count; ++i) (void)builder.Append(first + i);
  return OneColumn("i", MUST(builder.Finish()));
}

std::shared_ptr<arrow::RecordBatch> Texts(int64_t count, size_t each, bool views) {
  arrow::StringBuilder plain;
  arrow::StringViewBuilder view;
  for (int64_t i = 0; i < count; ++i) {
    std::string text = std::to_string(i);
    text.resize(each, '.');
    (void)(views ? view.Append(text) : plain.Append(text));
  }
  return OneColumn("s", views ? MUST(view.Finish()) : MUST(plain.Finish()));
}

std::vector<int64_t> Values(const Fetched& fetched) {
  std::vector<int64_t> values;
  for (const auto& batch : fetched.batches) {
    const auto& column = static_cast<const arrow::Int64Array&>(*batch->column(0));
    for (int64_t i = 0; i < column.length(); ++i) values.push_back(column.Value(i));
  }
  return values;
}

std::vector<int64_t> Range(int64_t first, int64_t count) {
  std::vector<int64_t> values(static_cast<size_t>(count));
  for (int64_t i = 0; i < count; ++i) values[static_cast<size_t>(i)] = first + i;
  return values;
}

/// What the batches keep in memory, as Arrow counts it for a table: each buffer once.
int64_t Held(const Fetched& fetched) {
  if (fetched.batches.empty()) return 0;
  return arrow::util::TotalBufferSize(*MUST(arrow::Table::FromRecordBatches(fetched.batches)));
}

/// A result is what it says it is: the rows add up, the bytes are what the batches keep, the data is valid.
void CheckWhole(const Fetched& fetched, int line) {
  int64_t rows = 0;
  bool valid = true;
  for (const auto& batch : fetched.batches) {
    rows += batch->num_rows();
    valid = valid && batch->ValidateFull().ok();
  }
  if (rows != fetched.rows || fetched.bytes != Held(fetched) || !valid) {
    std::fprintf(stderr, "%s:%d: a result of %lld rows and %lld bytes says it has %lld rows and %lld bytes%s\n", __FILE__, line, static_cast<long long>(rows),
                 static_cast<long long>(Held(fetched)), static_cast<long long>(fetched.rows), static_cast<long long>(fetched.bytes), valid ? "" : ", and is not valid");
    ++g_failures;
  }
}
#define CHECK_WHOLE(fetched) CheckWhole((fetched), __LINE__)

void TestLedger() {
  const auto batch = Numbers(0, 1000);
  {
    BufferLedger ledger;
    CHECK(ledger.Add(*batch) == 8000);
    CHECK(ledger.Add(*batch->Slice(10, 5)) == 0);  // the same buffer
    CHECK(ledger.Add(*batch) == 0);
    CHECK(ledger.Remove(*batch) == 0 && ledger.Remove(*batch->Slice(10, 5)) == 0);  // the other one still uses it
    CHECK(ledger.Remove(*batch) == 8000);
    CHECK(ledger.Add(*batch->Slice(10, 5)) == 8000);  // five rows keep the whole buffer alive
    CHECK(ledger.Remove(*batch->Slice(0, 1)) == 8000);
  }
  {
    const auto empty = OneColumn("n", arrow::MakeArray(arrow::ArrayData::Make(
                                          arrow::int64(), 0, {nullptr, arrow::SliceBuffer(batch->column_data(0)->buffers[1], 0, 0)}, 0)));
    BufferLedger pieces, roots(true);
    CHECK(pieces.Add(*empty) == 0);
    CHECK(roots.Add(*empty) == 8000 && roots.Remove(*empty) == 8000);
  }
  {
    // One array as two columns, and one dictionary under two batches.
    BufferLedger ledger;
    const auto twice = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 1000, {batch->column(0), batch->column(0)});
    CHECK(ledger.Add(*twice) == 8000 && ledger.Remove(*twice) == 8000);
    const auto dictionary = MUST(arrow::json::ArrayFromJSONString(arrow::utf8(), R"(["a long enough value", "another long enough value"])"));
    const auto type = arrow::dictionary(arrow::int8(), arrow::utf8());
    const auto first = OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(type, MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[0, 1, 0]")), dictionary)));
    const auto second = OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(type, MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[1, 1]")), dictionary)));
    const int64_t shared = arrow::util::TotalBufferSize(*dictionary);
    CHECK(ledger.Add(*first) == shared + 3 && ledger.Add(*second) == 2);
    CHECK(ledger.Remove(*first) == 3 && ledger.Remove(*second) == shared + 2);
  }
}

void TestCollector() {
  // What fits is kept as it came.
  {
    Collector collector({kNoLimit, kNoLimit});
    const auto first = Numbers(0, 100), second = Numbers(100, 50);
    CHECK(collector.Add(first) && collector.Add(Numbers(0, 0)) && collector.Add(second));
    const Fetched fetched = collector.Finish(first->schema());
    CHECK(fetched.batches.size() == 2 && fetched.batches[0] == first && fetched.batches[1] == second);
    CHECK(fetched.rows == 150 && fetched.bytes == 1200 && !fetched.truncated && fetched.schema->Equals(*first->schema()));
    CHECK_WHOLE(fetched);
  }
  // A scanner hands a large batch out in slices. Their memory is the batch's, once - also when that is
  // exactly what a result may hold.
  {
    const auto whole = Numbers(0, 16000);
    Collector collector({kNoLimit, 128000});
    bool all = true;
    for (int64_t at = 0; at < 16000; at += 1000) all = collector.Add(whole->Slice(at, 1000)) && all;
    const Fetched fetched = collector.Finish(whole->schema());
    CHECK(all && fetched.rows == 16000 && fetched.bytes == 128000 && !fetched.truncated && Values(fetched) == Range(0, 16000));
    CHECK_WHOLE(fetched);
  }
  // When the batch behind the slices is more than a result may hold, the slices are copied while they
  // fit: the rows of a slice are what is wanted, and the memory it points into is not.
  for (const int64_t limit : {int64_t{40000}, int64_t{44000}}) {
    const auto whole = Numbers(0, 16000);
    Collector collector({kNoLimit, limit});
    int taken = 0;
    for (int64_t at = 0; at < 16000 && collector.Add(whole->Slice(at, 1000)); at += 1000) ++taken;
    const Fetched fetched = collector.Finish(whole->schema());
    CHECK(taken == 5 && fetched.rows == limit / 8 && fetched.bytes == limit && fetched.truncated && Values(fetched) == Range(0, limit / 8));
    CHECK_WHOLE(fetched);
  }
  // The rows asked for are copied out of the batch they end in: ten rows do not keep a thousand alive.
  {
    const auto batch = Numbers(0, 1000);
    Collector collector({10, kNoLimit});
    CHECK(!collector.Add(batch));
    CHECK(!collector.Add(Numbers(1000, 5)));  // and nothing is taken after that
    const Fetched fetched = collector.Finish(batch->schema());
    CHECK(fetched.rows == 10 && fetched.bytes == 80 && fetched.truncated && Values(fetched) == Range(0, 10));
    CHECK(fetched.batches.size() == 1 && fetched.batches[0]->column_data(0)->buffers[1]->data() != batch->column_data(0)->buffers[1]->data());
    CHECK_WHOLE(fetched);
  }
  // Exactly as many rows as asked for is not a cut. The next batch with rows in it is.
  {
    Collector collector({100, kNoLimit});
    CHECK(collector.Add(Numbers(0, 100)) && collector.Add(Numbers(0, 0)));
    Collector more({100, kNoLimit});
    CHECK(more.Add(Numbers(0, 100)) && !more.Add(Numbers(100, 1)));
    const Fetched whole = collector.Finish(nullptr), cut = more.Finish(nullptr);
    CHECK(whole.rows == 100 && !whole.truncated && cut.rows == 100 && cut.truncated);
  }
  // One batch larger than a result may be: the rows that fit, and not the batch.
  {
    const auto batch = Numbers(0, 100000);
    Collector collector({kNoLimit, 1000});
    CHECK(!collector.Add(batch));
    const Fetched fetched = collector.Finish(batch->schema());
    CHECK(fetched.rows == 125 && fetched.bytes == 1000 && fetched.truncated && Values(fetched) == Range(0, 125));
    CHECK_WHOLE(fetched);
  }
  // The same in the middle of a stream, and with rows of different lengths.
  {
    Collector collector({kNoLimit, 2000});
    CHECK(collector.Add(Numbers(0, 100)) && collector.Add(Numbers(100, 100)) && !collector.Add(Numbers(200, 100)) && !collector.Add(Numbers(300, 100)));
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 250 && fetched.bytes == 2000 && fetched.truncated && Values(fetched) == Range(0, 250));
    CHECK_WHOLE(fetched);

    const auto texts = Texts(1000, 100, /*views=*/false);
    Collector strings({kNoLimit, 10000});
    CHECK(!strings.Add(texts));
    const Fetched cut = strings.Finish(texts->schema());
    CHECK(cut.rows == 96 && cut.bytes <= 10000 && cut.bytes > 10000 - 104 && cut.truncated);  // 100 bytes and an offset each, and one offset more
    CHECK(cut.batches.size() == 1 && cut.batches[0]->Equals(*texts->Slice(0, 96)));
    CHECK_WHOLE(cut);
  }
  // Nothing fits: no rows, and it says so.
  {
    const auto texts = Texts(3, 5000, /*views=*/false);
    Collector collector({kNoLimit, 1000});
    CHECK(!collector.Add(texts));
    const Fetched fetched = collector.Finish(texts->schema());
    CHECK(fetched.rows == 0 && fetched.bytes == 0 && fetched.batches.empty() && fetched.truncated);
  }
  // There is no memory for a copy of the rows before the limit. The result then does not say that it ends at a limit. A
  // slice does without a copy, where the whole batch fits.
  {
    arrow::CappedMemoryPool poor(arrow::default_memory_pool(), 64);
    Collector collector({kNoLimit, 9600}, &poor);
    CHECK(collector.Add(Numbers(0, 1000)) && collector.failure().ok());
    CHECK(!collector.Add(Numbers(1000, 1000)) && collector.failure().IsOutOfMemory());
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 1000 && fetched.truncated && fetched.no_memory && Values(fetched) == Range(0, 1000));
    Collector rich({kNoLimit, 9600});
    CHECK(rich.Add(Numbers(0, 1000)) && !rich.Add(Numbers(1000, 1000)) && rich.failure().ok());
    const Fetched cut = rich.Finish(nullptr);
    CHECK(cut.rows == 1200 && cut.truncated && !cut.no_memory);
    Collector sliced({100, kNoLimit}, &poor);
    CHECK(!sliced.Add(Numbers(0, 1000)) && sliced.failure().ok());
    const Fetched few = sliced.Finish(nullptr);
    CHECK(few.rows == 100 && few.truncated && !few.no_memory && few.bytes == 8000);
  }
  // A copy of views would keep their data buffers whole, and with them all of the batch. So the rows that are kept are
  // built anew, with what their views point at and no more. How many fit is still reckoned with the buffers whole: when
  // those do not fit, no row does.
  {
    const auto views = Texts(1000, 100, /*views=*/true);
    const int64_t all = arrow::util::TotalBufferSize(*views);
    Collector rows({10, kNoLimit});
    CHECK(!rows.Add(views));
    const Fetched ten = rows.Finish(views->schema());
    CHECK(ten.rows == 10 && ten.truncated && ten.batches[0]->Equals(*views->Slice(0, 10)) && ten.bytes > 1000 && ten.bytes < 10000 && all > 100000);
    CHECK_WHOLE(ten);
    Collector bytes({kNoLimit, 50000});
    CHECK(!bytes.Add(views));
    const Fetched none = bytes.Finish(views->schema());
    CHECK(none.rows == 0 && none.bytes == 0 && none.truncated);
  }
  // A copy can take more than its rows refer to: validity bits it adds, or the children of a union, which
  // are copied whole. What is kept is what was measured after copying, so it fits whatever the layout.
  {
    using arrow::json::ArrayFromJSONString;
    const std::vector<std::shared_ptr<arrow::Array>> small = {
        MUST(ArrayFromJSONString(arrow::map(arrow::utf8(), arrow::int32()), R"([[["a", 1], ["b", 2]], [["c", 3]], [], [["d", 4]]])")),
        MUST(ArrayFromJSONString(arrow::struct_({arrow::field("l", arrow::list(arrow::struct_({arrow::field("s", arrow::utf8())})))}),
                                 R"([{"l": [{"s": "a"}]}, {"l": []}, {"l": [{"s": "b"}, {"s": "c"}]}, {"l": null}])")),
        MUST(ArrayFromJSONString(arrow::dense_union({arrow::field("i", arrow::int32()), arrow::field("s", arrow::utf8())}), R"([[0, 1], [1, "x"], [0, 3], [1, "yy"]])")),
    };
    for (const auto& few : small) {
      const auto batch = OneColumn("column", MUST(arrow::Concatenate(arrow::ArrayVector(500, few))));
      const int64_t all = arrow::util::TotalBufferSize(*batch);
      for (const int64_t limit : {all - 1, all / 2, all / 3, all / 7, int64_t{64}, int64_t{1}}) {
        Collector collector({kNoLimit, limit});
        const bool more = collector.Add(batch);
        const Fetched fetched = collector.Finish(batch->schema());
        const bool same = fetched.batches.empty() ? fetched.rows == 0 : fetched.batches.size() == 1 && fetched.batches[0]->Equals(*batch->Slice(0, fetched.rows));
        const bool cut_well = few->type_id() == arrow::Type::DENSE_UNION || limit < 100 || fetched.bytes > limit - limit / 4;  // a union's children do not shrink
        if (more || !same || !fetched.truncated || fetched.bytes > limit || !cut_well) {
          std::fprintf(stderr, "%s:%d: a %s column of %lld bytes under %lld gave %lld rows in %lld bytes\n", __FILE__, __LINE__, few->type()->ToString().c_str(),
                       static_cast<long long>(all), static_cast<long long>(limit), static_cast<long long>(fetched.rows), static_cast<long long>(fetched.bytes));
          ++g_failures;
        }
        CHECK_WHOLE(fetched);
      }
    }
  }
  // Every layout can be cut, and what is kept is the same rows.
  {
    using arrow::json::ArrayFromJSONString;
    const auto text = MUST(ArrayFromJSONString(arrow::utf8(), R"(["a", "a", "a", "b", "b", "c", null, "c"])"));
    const auto uuids = MUST(ArrayFromJSONString(arrow::fixed_size_binary(16), R"(["0123456789abcdef", "1123456789abcdef", null, "3123456789abcdef"])"));
    const std::vector<std::shared_ptr<arrow::Array>> layouts = {
        text,
        MUST(ArrayFromJSONString(arrow::large_utf8(), R"(["a", null, "ccc", "dd"])")),
        MUST(ArrayFromJSONString(arrow::binary_view(), R"(["short", "a value longer than twelve bytes", null, "another value longer than twelve"])")),
        MUST(ArrayFromJSONString(arrow::boolean(), "[true, false, null, true]")),
        MUST(ArrayFromJSONString(arrow::null(), "[null, null, null, null]")),
        MUST(ArrayFromJSONString(arrow::decimal128(10, 2), R"(["1.00", "2.50", null, "4.00"])")),
        MUST(ArrayFromJSONString(arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"), "[1, 2, null, 4]")),
        MUST(ArrayFromJSONString(arrow::list(arrow::int32()), "[[1, 2], null, [], [4, 5, 6]]")),
        MUST(ArrayFromJSONString(arrow::large_list(arrow::utf8()), R"([["a", "b"], ["c"], [], null])")),
        MUST(ArrayFromJSONString(arrow::list_view(arrow::int32()), "[[1, 2], [3], [], [4, 5, 6]]")),
        MUST(ArrayFromJSONString(arrow::fixed_size_list(arrow::float32(), 2), "[[1, 2], [3, 4], null, [7, 8]]")),
        MUST(ArrayFromJSONString(arrow::map(arrow::utf8(), arrow::int32()), R"([[["a", 1], ["b", 2]], [["c", 3]], [], null])")),
        MUST(ArrayFromJSONString(arrow::struct_({arrow::field("l", arrow::list(arrow::struct_({arrow::field("s", arrow::utf8())})))}),
                                 R"([{"l": [{"s": "a"}]}, {"l": []}, {"l": [{"s": "b"}, {"s": "c"}]}, {"l": null}])")),
        MUST(ArrayFromJSONString(arrow::dense_union({arrow::field("i", arrow::int32()), arrow::field("s", arrow::utf8())}), R"([[0, 1], [1, "x"], [0, 3], [1, "yy"]])")),
        MUST(ArrayFromJSONString(arrow::sparse_union({arrow::field("i", arrow::int32()), arrow::field("s", arrow::utf8())}), R"([[0, 1], [1, "x"], [0, 3], [1, "yy"]])")),
        MUST(arrow::compute::DictionaryEncode(text)).make_array(),
        MUST(arrow::compute::RunEndEncode(text)).make_array(),
        arrow::ExtensionType::WrapArray(arrow::extension::uuid(), uuids),
    };
    for (const auto& column : layouts) {
      const auto batch = OneColumn("column", column);
      Collector collector({3, kNoLimit});
      const bool more = collector.Add(batch);
      const Fetched fetched = collector.Finish(batch->schema());
      const bool same = fetched.batches.size() == 1 && fetched.batches[0]->Equals(*batch->Slice(0, 3)) && fetched.batches[0]->column(0)->type()->Equals(*column->type());
      if (more || !same || fetched.rows != 3 || !fetched.truncated) {
        std::fprintf(stderr, "%s:%d: the first rows of a %s column were not kept as they are\n", __FILE__, __LINE__, column->type()->ToString().c_str());
        ++g_failures;
      }
      CHECK_WHOLE(fetched);
    }
  }
  // A union without rows has no buffers when it was read from a file. A batch with one in it is measured and cut like any other.
  for (const auto& type : {arrow::dense_union({arrow::field("i", arrow::int64())}), arrow::sparse_union({arrow::field("i", arrow::int64())})}) {
    const auto empty_lists = [&]() -> std::shared_ptr<arrow::Array> {
      const std::vector<std::shared_ptr<arrow::Buffer>> none(type->id() == arrow::Type::DENSE_UNION ? 3 : 2);
      const auto items = arrow::ArrayData::Make(type, 0, none, {MUST(arrow::MakeEmptyArray(arrow::int64()))->data()}, 0);
      const auto offsets = MUST(arrow::MakeArrayFromScalar(arrow::Int32Scalar(0), 1001))->data()->buffers[1];
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::list(type), 1000, {nullptr, offsets}, {items}, 0));
    };
    const auto coded = MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int64(), arrow::list(type)), Numbers(0, 1000)->column(0), empty_lists()));
    const auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("l", arrow::list(type)), arrow::field("d", coded->type())}), 1000, {empty_lists(), coded});
    CHECK(batch->ValidateFull().ok());
    Collector by_rows({3, kNoLimit}), by_bytes({kNoLimit, 10000});
    CHECK(!by_rows.Add(batch) && !by_bytes.Add(batch));
    const Fetched three = by_rows.Finish(batch->schema()), half = by_bytes.Finish(batch->schema());
    CHECK(three.rows == 3 && three.batches[0]->Equals(*batch->Slice(0, 3)));
    CHECK(half.rows > 450 && half.rows < 500 && half.batches[0]->Equals(*batch->Slice(0, half.rows)));  // 12 bytes a row, and 4004 for the dictionary
    CHECK_WHOLE(three);
    CHECK_WHOLE(half);
  }
}

/// The batches of a result's partitions, holding the numbers from zero up in the order of the partitions.
struct Source {
  std::vector<std::vector<std::shared_ptr<arrow::RecordBatch>>> parts;
  int64_t rows = 0;
  int64_t largest = 0;  // the bytes of the largest batch
};

Source MakeSource(const std::vector<std::vector<int64_t>>& rows_of_each) {
  Source source;
  for (const auto& batches : rows_of_each) {
    auto& part = source.parts.emplace_back();
    for (const int64_t rows : batches) {
      part.push_back(Numbers(source.rows, rows));
      source.rows += rows;
      source.largest = std::max(source.largest, rows * 8);
    }
  }
  return source;
}

/// An account with a limit, which a test can read.
struct Counted final : Account {
  int64_t bytes = 0, most = std::numeric_limits<int64_t>::max();
  arrow::Status Grow(int64_t more) override {
    if (more > most - bytes) return arrow::Status::OutOfMemory("no room");
    bytes += more;
    return arrow::Status::OK();
  }
  void Shrink(int64_t less) override { bytes -= less; }
};

/// The same rows in memory that Arrow cannot write to, as what a driver hands over the C interface.
std::shared_ptr<arrow::RecordBatch> Foreign(const arrow::RecordBatch& batch) {
  ArrowArray array{};
  ArrowSchema schema{};
  CHECK(arrow::ExportRecordBatch(batch, &array, &schema).ok());
  return arrow::ImportRecordBatch(&array, &schema).ValueOrDie();
}

/// The same rows in memory of `pool`.
std::shared_ptr<arrow::RecordBatch> Collected(const std::shared_ptr<arrow::RecordBatch>& batch, arrow::MemoryPool* pool) {
  return mcp::results::TakeOver(Foreign(*batch), pool).ValueOrDie();
}

/// What a driver allocated is moved into the pool, and what cannot be moved is counted, so that all of a result counts.
void TestTakingOver() {
  const auto numbers = Foreign(*Numbers(0, 1000));
  const auto names = arrow::json::ArrayFromJSONString(arrow::dictionary(arrow::int32(), arrow::utf8()), R"(["a", "b", "a", null])").ValueOrDie();
  const auto coded = Foreign(*OneColumn("name", names));
  {
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto account = std::make_shared<Counted>();
    Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kDriver, account);
    CHECK(collector.Add(numbers) && pool.bytes_allocated() == 8000 && account->bytes == 0);
    // The batches of a stream share a dictionary. It stays where it is, and counts once.
    CHECK(collector.Add(coded));
    const int64_t dictionary = account->bytes;
    CHECK(dictionary > 0 && collector.Add(coded) && account->bytes == dictionary);
    // So do slices of one array: a copy for each would have all rows before it.
    const int64_t before = pool.bytes_allocated();
    CHECK(collector.Add(Foreign(*numbers->Slice(500, 100))) && pool.bytes_allocated() == before && account->bytes > dictionary);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 1108 && fetched.account == account && !fetched.no_memory);
    for (const auto& batch : fetched.batches) CHECK(batch->ValidateFull().ok());
    CHECK(fetched.batches[0]->Equals(*numbers) && fetched.batches[1]->Equals(*coded) && fetched.batches[0]->column_data(0)->buffers[1]->address() != numbers->column_data(0)->buffers[1]->address());
  }
  {  // what Arrow allocated elsewhere stays there, and a copy of its first rows is the pool's
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto account = std::make_shared<Counted>();
    Collector collector({kNoLimit, 9600}, &pool, Origin::kArrow, account);
    CHECK(collector.Add(Numbers(0, 1000)) && account->bytes == 8000 && pool.bytes_allocated() == 0);
    CHECK(!collector.Add(Numbers(1000, 1000)) && account->bytes == 8000 && pool.bytes_allocated() == 1600);
  }
  {  // a batch can be partly the pool's, which has counted that
    const auto account = std::make_shared<Counted>();
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kArrow, account);
    const auto kept = Numbers(0, 1000), made = Collected(Numbers(1000, 1000), &pool);
    CHECK(collector.Add(arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 1000, {kept->column(0), made->column(0)})));
    CHECK(account->bytes == 8000 && collector.bytes() == 16000);
  }
  {  // without room for a batch the result ends before it, and says why
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());  // which counts for itself
    arrow::CappedMemoryPool poor(&own, 10000);
    Collector collector({kNoLimit, kNoLimit}, &poor, Origin::kDriver, std::make_shared<Counted>());
    CHECK(collector.Add(numbers) && !collector.Add(numbers) && collector.failure().IsOutOfMemory());
    const auto full = std::make_shared<Counted>();
    full->most = 8000;
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    Collector counted({kNoLimit, kNoLimit}, &pool, Origin::kArrow, full);
    CHECK(counted.Add(Numbers(0, 1000)) && !counted.Add(Numbers(0, 1000)) && counted.failure().IsOutOfMemory());
    const Fetched fetched = counted.Finish(nullptr);
    CHECK(fetched.rows == 1000 && fetched.truncated && fetched.no_memory);
  }
  {  // of partitions as well: the rows of a later one do not stand in for those that there was no room for
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());  // which counts for itself
    arrow::CappedMemoryPool poor(&own, 20000);
    OrderedParts parts(2, {kNoLimit, kNoLimit}, &poor, std::make_shared<Counted>());
    CHECK(parts.Add(0, numbers) && parts.Add(1, numbers) && !parts.Add(0, numbers));
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == 1000 && fetched.truncated && fetched.no_memory && parts.failure().IsOutOfMemory());
  }
  {  // a result that is complete does not fail for what was read beyond it
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());
    arrow::CappedMemoryPool poor(&own, 4100);
    OrderedParts parts(2, {500, kNoLimit}, &poor, std::make_shared<Counted>());
    const auto wide = Numbers(0, 300);
    CHECK(!parts.Add(1, Foreign(*arrow::RecordBatch::Make(arrow::schema({wide->schema()->field(0), wide->schema()->field(0)}), 300, {wide->column(0), Numbers(300, 300)->column(0)}))));
    CHECK(parts.Add(0, Foreign(*Numbers(0, 500))));
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(Values(fetched) == Range(0, 500) && fetched.truncated && !fetched.no_memory && parts.failure().ok());
  }
  {  // of a batch that there is no memory for, the rows that are wanted are copied, and no others
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());
    arrow::CappedMemoryPool poor(&own, 20000);
    const auto large = Foreign(*Numbers(0, 10000));
    OrderedParts few(2, {10, kNoLimit}, &poor, std::make_shared<Counted>());
    CHECK(few.Add(1, numbers->Slice(0, 5)) && !few.Add(0, large) && !few.Wanted(1) && few.bytes() == 80);
    const Fetched ten = few.Finish(nullptr);
    CHECK(ten.truncated && !ten.no_memory && few.failure().ok() && Values(ten) == Range(0, 10));
    // The limit in bytes falls inside the batch. What comes after it is not put where the rest of it would be.
    OrderedParts small(2, {kNoLimit, 8100}, &poor, std::make_shared<Counted>());
    CHECK(small.Add(1, Foreign(*Numbers(5, 1))) && small.Add(0, Foreign(*Numbers(0, 1))) && !small.Add(0, Foreign(*Numbers(1, 10000))));
    CHECK(!small.Add(1, Foreign(*Numbers(6, 1))));
    const Fetched cut = small.Finish(nullptr);
    CHECK(cut.truncated && !cut.no_memory && cut.rows > 900 && cut.bytes <= 8100 && Values(cut) == Range(0, cut.rows));
  }
  // A batch whose dictionary, slice or views stay with the driver stays as a whole: to move the rest would take it twice.
  const auto is_foreign = [](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, nullptr); };
  const auto letters = MUST(arrow::json::ArrayFromJSONString(arrow::utf8(), R"(["a value that several batches share", "another"])"));
  const auto coded_as = [&](const char* indices) {
    return MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::utf8()), MUST(arrow::json::ArrayFromJSONString(arrow::int8(), indices)), letters));
  };
  {
    const auto both = Foreign(*arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int64()), arrow::field("name", coded_as("[0]")->type())}), 2,
                                                        {Numbers(0, 2)->column(0), coded_as("[0, 1]")}));
    const auto slice = Foreign(*Numbers(0, 1000))->Slice(4, 2);
    const auto nested = MUST(arrow::json::ArrayFromJSONString(arrow::struct_({arrow::field("v", arrow::int64())}), R"([{"v": 0}, {"v": 1}, {"v": 2}, {"v": 3}])"));
    const auto inner = Foreign(*OneColumn("s", nested))->Slice(2, 1);
    CHECK(inner->column_data(0)->child_data[0]->offset == 0);
    for (const auto& batch : {both, slice, inner, Foreign(*Texts(4, 30, true))}) {
      arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
      const auto account = std::make_shared<Counted>();
      Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kDriver, account);
      CHECK(collector.Add(batch) && pool.bytes_allocated() == 0 && account->bytes == BufferLedger().Add(*batch, is_foreign) && account->bytes == collector.bytes());
      const Fetched fetched = collector.Finish(nullptr);
      CHECK(fetched.batches[0] == batch);
    }
  }
  {  // a buffer without bytes keeps the memory of the driver as any other does
    struct Release {
      static void Call(ArrowArray* array) {
        *static_cast<bool*>(static_cast<std::pair<ArrowArray, bool*>*>(array->private_data)->second) = true;
        auto* own = static_cast<std::pair<ArrowArray, bool*>*>(array->private_data);
        own->first.release(&own->first);
        delete own;
        array->release = nullptr;
      }
    };
    const auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int64()), arrow::field("s", arrow::utf8())}), 2,
                                                {Numbers(0, 2)->column(0), MUST(arrow::json::ArrayFromJSONString(arrow::utf8(), R"(["", ""])"))});
    bool released = false;
    ArrowArray inner{};
    ArrowSchema schema{};
    CHECK(arrow::ExportRecordBatch(*batch, &inner, &schema).ok());
    ArrowArray outer = inner;
    outer.private_data = new std::pair<ArrowArray, bool*>(inner, &released);
    outer.release = &Release::Call;
    auto foreign = MUST(arrow::ImportRecordBatch(&outer, &schema));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto moved = MUST(mcp::results::TakeOver(foreign, &pool));
    CHECK(moved->ValidateFull().ok() && moved->Equals(*foreign) && !released);
    foreign.reset();
    CHECK(released && moved->Equals(*batch));
  }
  {  // an empty foreign dictionary still keeps the whole imported batch alive
    struct Release {
      static void Call(ArrowArray* array) {
        auto* own = static_cast<std::pair<ArrowArray, bool*>*>(array->private_data);
        *own->second = true;
        own->first.release(&own->first);
        delete own;
        array->release = nullptr;
      }
    };
    for (const bool nested : {false, true}) {
      const auto numbers = Numbers(0, 2);
      const auto empty = arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 0, {nullptr, arrow::SliceBuffer(numbers->column_data(0)->buffers[1], 0, 0)}, 0));
      const auto indices = MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[null, null]"));
      auto coded = MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::int64()), indices, empty));
      std::shared_ptr<arrow::Array> column = coded;
      if (nested) column = MUST(arrow::StructArray::Make({column}, {arrow::field("d", column->type())}));
      const auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int64()), arrow::field("d", column->type())}), 2, {numbers->column(0), column});
      bool released = false;
      ArrowArray inner{};
      ArrowSchema schema{};
      CHECK(arrow::ExportRecordBatch(*batch, &inner, &schema).ok());
      ArrowArray outer = inner;
      outer.private_data = new std::pair<ArrowArray, bool*>(inner, &released);
      outer.release = &Release::Call;
      auto foreign = MUST(arrow::ImportRecordBatch(&outer, &schema));
      {  // on their own, as `data` keeps the batch too
        const auto data = nested ? foreign->column_data(1)->child_data[0] : foreign->column_data(1);
        const auto& buffer = data->dictionary->buffers[1];
        CHECK(buffer != nullptr && buffer->size() == 0 && is_foreign(*buffer));
      }
      arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
      const auto account = std::make_shared<Counted>();
      {
        Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kDriver, account);
        CHECK(collector.Add(foreign) && pool.bytes_allocated() == 0 && account->bytes == BufferLedger(true).Add(*foreign, is_foreign));
        auto fetched = collector.Finish(nullptr);
        CHECK(fetched.batches[0] == foreign && fetched.batches[0]->ValidateFull().ok() && fetched.batches[0]->Equals(*batch));
        foreign.reset();
        CHECK(!released);
      }
      CHECK(released);
    }
  }
  {  // a piece of a buffer keeps all of it
    const auto whole = Foreign(*Numbers(0, 1000))->column_data(0)->buffers[1];
    const auto piece = OneColumn("n", arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 10, {nullptr, arrow::SliceBuffer(whole, 80, 80)}, 0)));
    const auto other = OneColumn("n", arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 10, {nullptr, arrow::SliceBuffer(whole, 160, 80)}, 0)));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto account = std::make_shared<Counted>();
    Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kArrow, account);
    CHECK(collector.Add(piece) && account->bytes == 8000 && collector.Add(other) && account->bytes == 8000 && collector.bytes() == 160);
  }
  {  // the first rows of such a batch have a dictionary of their own, or the driver would keep all of it for them
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto account = std::make_shared<Counted>();
    Collector collector({1, kNoLimit}, &pool, Origin::kDriver, account);
    const auto names = Foreign(*OneColumn("name", coded_as("[1, 0, 1]")));
    CHECK(!collector.Add(names) && collector.failure().ok() && account->bytes == 0 && pool.bytes_allocated() > 0);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 1 && fetched.batches[0]->Equals(*names->Slice(0, 1)) && BufferLedger().Add(*fetched.batches[0], [&](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, &pool); }) == 0);
    CHECK_WHOLE(fetched);
  }
  {  // columns that share a buffer take it once, moved or not, and each part of a piece is where Arrow wants it
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto one = Numbers(0, 8);
    const auto twice = Foreign(*arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 8, {one->column(0), one->column(0)}));
    Collector collector({kNoLimit, 64}, &pool, Origin::kDriver, std::make_shared<Counted>());
    CHECK(collector.Add(twice) && pool.bytes_allocated() == 64);
    const auto odd = MUST(mcp::results::TakeOver(Foreign(*arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int8()), arrow::field("b", arrow::int64())}), 3,
                                                                                   {MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[1, 2, 3]")), Numbers(0, 3)->column(0)})),
                                                 &pool));
    for (const auto& column : odd->column_data()) CHECK(column->buffers[1]->address() % 64 == 0);
  }
  {  // partitions count what stays with the driver while they are read, once for all of them, and let go of what is not wanted
    const auto first = Foreign(*OneColumn("d", coded_as("[0, 1]"))), second = Foreign(*OneColumn("d", coded_as("[1, 0]")));
    BufferLedger ledger;
    const int64_t of_second = ledger.Add(*second, is_foreign), of_both = of_second + ledger.Add(*first, is_foreign);
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto account = std::make_shared<Counted>();
    OrderedParts parts(2, {kNoLimit, kNoLimit}, &pool, account);
    CHECK(parts.Add(1, second) && account->bytes == of_second && parts.Add(0, first) && account->bytes == of_both);
    const Fetched fetched = parts.Finish(first->schema());
    CHECK(fetched.rows == 4 && fetched.account == account && account->bytes == of_both);
    const auto other = std::make_shared<Counted>();
    OrderedParts full(2, {2, kNoLimit}, &pool, other);
    CHECK(full.Add(1, second) && other->bytes > 0 && full.Add(0, Foreign(*Numbers(0, 2))) && other->bytes == 0);
    CHECK(full.Finish(nullptr).rows == 2 && other->bytes == 0);
  }
  {  // the first rows of a batch have dictionaries of their own at every depth
    const std::shared_ptr<arrow::Array> name = coded_as("[1, 0, 1]");
    const auto nested = MUST(arrow::StructArray::Make({name}, {arrow::field("name", name->type())}));
    const auto batch = Foreign(*OneColumn("s", nested));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    Collector collector({1, kNoLimit}, &pool, Origin::kDriver, std::make_shared<Counted>());
    CHECK(!collector.Add(batch) && collector.failure().ok());
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 1 && fetched.batches[0]->Equals(*batch->Slice(0, 1)));
    CHECK(BufferLedger().Add(*fetched.batches[0], [&](const arrow::Buffer& buffer) { return mcp::results::IsForeign(buffer, &pool); }) == 0);
  }
  {  // also when a dictionary is empty, and keeps all of the driver's batch all the same
    const auto numbers = Numbers(0, 4);
    const auto empty = arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 0, {nullptr, arrow::SliceBuffer(numbers->column_data(0)->buffers[1], 0, 0)}, 0));
    const auto coded = MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::int64()), MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[null, null, null, null]")), empty));
    auto batch = Foreign(*arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int64()), arrow::field("d", coded->type())}), 4, {numbers->column(0), coded}));
    const auto first = batch->Slice(0, 2);
    CHECK(batch->column_data(1)->dictionary->buffers[1] != nullptr && is_foreign(*batch->column_data(1)->dictionary->buffers[1]));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    Collector collector({2, kNoLimit}, &pool, Origin::kDriver, std::make_shared<Counted>());
    CHECK(!collector.Add(batch) && collector.failure().ok());
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 2 && fetched.batches[0]->Equals(*first) && fetched.batches[0]->ValidateFull().ok());
    for (const auto& buffer : fetched.batches[0]->column_data(1)->dictionary->buffers) CHECK(buffer == nullptr || !mcp::results::IsForeign(*buffer, &pool));
  }
  {  // what somebody else has counted is handed over, and nobody is asked for room that is taken already
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto batch = Foreign(*OneColumn("d", coded_as("[0, 1]")));
    const int64_t bytes = BufferLedger(true).Add(*batch, is_foreign);
    struct Given final : Account {
      int64_t bytes = 0, grown = 0;
      arrow::Status Grow(int64_t more) override { return bytes += more, grown += more, arrow::Status::OK(); }
      void Shrink(int64_t less) override { bytes -= less; }
      arrow::Status Give(Account& other, int64_t count) override { return bytes -= count, static_cast<Given&>(other).bytes += count, arrow::Status::OK(); }
    } reader;
    reader.bytes = bytes + 100;
    const auto account = std::make_shared<Given>();
    Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kArrow, account);
    Collector::Counted counted{reader, bytes + 100};
    CHECK(collector.Add(batch, &counted) && counted.bytes == 100 && reader.bytes == 100 && account->bytes == bytes && account->grown == 0);
    Counted plain;  // one that knows nothing of the other
    const auto other = std::make_shared<Counted>();
    plain.bytes = bytes;
    Collector second({kNoLimit, kNoLimit}, &pool, Origin::kArrow, other);
    Collector::Counted all{plain, bytes};
    CHECK(second.Add(batch, &all) && all.bytes == 0 && plain.bytes == 0 && other->bytes == bytes);
  }
  for (const int64_t rows : {2, 3}) {  // no room for a later partition is no matter when the result is complete without it
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto none = std::make_shared<Counted>();
    none->most = 0;
    OrderedParts parts(2, {rows, kNoLimit}, &pool, none);
    CHECK(!parts.Add(1, Foreign(*OneColumn("d", coded_as("[0]")))) && parts.Add(0, Foreign(*Numbers(0, 2))));
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == 2 && fetched.truncated && fetched.no_memory == (rows == 3) && parts.failure().ok() == (rows == 2));
  }
}

/// A slice of a buffer keeps all of it alive, and what is given a batch keeps its account.
void TestKeeping() {
  const auto all = [](const arrow::Buffer&) { return true; };
  const std::shared_ptr<arrow::Buffer> shared = MUST(arrow::AllocateBuffer(8000));
  const auto part = [&](int64_t offset) {
    return arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64())}), 10,
                                    {arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 10, {nullptr, arrow::SliceBuffer(shared, offset, 80)}, 0))});
  };
  BufferLedger seen, roots(true);
  CHECK(seen.Add(*part(0), all) == 80 && seen.Add(*part(800), all) == 80);
  CHECK(roots.Additional(*part(0), all) == 8000 && roots.Add(*part(0), all) == 8000 && roots.Add(*part(800), all) == 0);
  CHECK(roots.Remove(*part(0)) == 0 && roots.Remove(*part(800)) == 8000 && roots.total() == 0);

  auto account = std::make_shared<int>(1);
  const std::weak_ptr<int> watch = account;
  const auto names = arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::utf8()), MUST(arrow::json::ArrayFromJSONString(arrow::int8(), "[1, 0]")),
                                                        MUST(arrow::json::ArrayFromJSONString(arrow::utf8(), R"(["x", "y"])")));
  auto batch = mcp::results::KeptWith(*OneColumn("d", MUST(names)), account);
  account.reset();
  CHECK(batch->ValidateFull().ok() && batch->Equals(*OneColumn("d", MUST(names))) && !watch.expired());
  std::shared_ptr<arrow::Buffer> held = static_cast<const arrow::DictionaryArray&>(*batch->column(0)).dictionary()->data()->buffers[2];
  batch.reset();
  CHECK(!watch.expired());  // a buffer of the dictionary is still there
  held.reset();
  CHECK(watch.expired());

  // Batches that share a dictionary still do.
  const auto sent = OneColumn("d", MUST(names));
  mcp::results::KeptDictionaries dictionaries;
  const auto kept = std::make_shared<int>(1);
  const auto one = mcp::results::KeptWith(*sent->Slice(0, 1), kept, &dictionaries);
  const auto two = mcp::results::KeptWith(*sent->Slice(1, 1), kept, &dictionaries);
  CHECK(one->column_data(0)->dictionary == two->column_data(0)->dictionary);

  struct Watch {
    std::weak_ptr<arrow::Buffer> buffer;
    bool* released;
    ~Watch() { *released = buffer.expired(); }
  };
  bool released = false;
  std::shared_ptr<arrow::Buffer> storage = MUST(arrow::AllocateBuffer(8));
  const std::weak_ptr<arrow::Buffer> watched = storage;
  auto source = OneColumn("a", arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), 1, {nullptr, storage}, 0)));
  auto watching = std::make_shared<Watch>(Watch{watched, &released});
  auto retained = mcp::results::KeptWith(*source, watching);
  storage.reset();
  source.reset();
  watching.reset();
  retained.reset();
  CHECK(released);
}

void TestOrderedParts() {
  const auto offer = [](OrderedParts& parts, size_t part, int64_t first, int64_t count) { return parts.Add(part, Numbers(first, count)); };

  // A later partition that arrives first is kept only as far as the earlier ones leave room.
  {
    OrderedParts parts(2, {10, kNoLimit});
    CHECK(parts.Wanted(0) && parts.Wanted(1));
    CHECK(offer(parts, 1, 100, 8) && parts.bytes() == 64);
    CHECK(offer(parts, 0, 0, 6) && parts.bytes() == 112);  // the result ends inside the later batch: it stays
    CHECK(parts.Wanted(0) && parts.Wanted(1));
    const Fetched fetched = parts.Finish(nullptr);
    std::vector<int64_t> expected = Range(0, 6);
    for (const int64_t value : Range(100, 4)) expected.push_back(value);
    CHECK(fetched.rows == 10 && fetched.truncated && Values(fetched) == expected && fetched.bytes == 80);
    CHECK_WHOLE(fetched);
  }
  {
    OrderedParts parts(3, {10, kNoLimit});
    CHECK(offer(parts, 2, 200, 3) && offer(parts, 1, 100, 8) && offer(parts, 0, 0, 6));
    CHECK(parts.bytes() == 112);  // the third partition's rows have gone: the result ends before them
    CHECK(!offer(parts, 0, 6, 6) && parts.bytes() == 96);  // and now the second's too
    CHECK(!parts.Wanted(1) && !parts.Wanted(2));  // the result ends inside the first partition: the others need not be asked
    CHECK(!offer(parts, 1, 108, 1) && !offer(parts, 2, 203, 1) && !parts.Wanted(1) && !parts.Wanted(2) && parts.Wanted(0));
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == 10 && fetched.truncated && Values(fetched) == Range(0, 10));
    CHECK_WHOLE(fetched);
  }
  // A result that ends inside a batch is known to be cut: partitions after it are not even asked.
  {
    OrderedParts parts(2, {10, kNoLimit});
    CHECK(!offer(parts, 0, 0, 12) && !parts.Wanted(1));
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == 10 && fetched.truncated && Values(fetched) == Range(0, 10));
  }
  // A result that ends exactly with a batch: the next batch with rows, of whichever partition, tells
  // that there was more. Until then every partition still has to be looked at.
  {
    OrderedParts exact(2, {10, kNoLimit});
    CHECK(offer(exact, 0, 0, 10) && exact.Wanted(1) && offer(exact, 1, 10, 0));
    const Fetched whole = exact.Finish(nullptr);
    CHECK(whole.rows == 10 && !whole.truncated);

    OrderedParts more(3, {10, kNoLimit});
    CHECK(offer(more, 0, 0, 10) && more.Wanted(1) && !offer(more, 1, 10, 1) && !more.Wanted(1) && !more.Wanted(2) && more.bytes() == 80);
    const Fetched cut = more.Finish(nullptr);
    CHECK(cut.rows == 10 && cut.truncated && Values(cut) == Range(0, 10));
  }
  // The bytes a result may hold are shared too, and the batch that crosses them is cut.
  {
    const Limits limits{kNoLimit, 2000};
    OrderedParts parts(4, limits);
    std::vector<bool> reading(4, true);
    int64_t most = 0;
    for (int round = 0; round < 10; ++round) {
      for (size_t part = 0; part < 4; ++part) {
        if (reading[part]) reading[part] = offer(parts, part, static_cast<int64_t>(part) * 1000 + round * 100, 100);
        most = std::max(most, parts.bytes());
      }
    }
    CHECK(most < limits.max_bytes + 800);  // never a result for each partition
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == 250 && fetched.bytes == 2000 && fetched.truncated && Values(fetched) == Range(0, 250));
    CHECK_WHOLE(fetched);
  }

  // Whatever the partitions hold and in whatever order their batches arrive, the result is the start of
  // the partitions put one after the other, it says exactly whether that is all of it, and along the way
  // no more is held than one result may hold, and one batch.
  uint64_t state = 0x9E3779B97F4A7C15ULL;
  const auto random = [&state](uint64_t below) {
    state = state * 6364136223846793005ULL + 1442695040888963407ULL;
    return (state >> 33) % below;
  };
  for (int trial = 0; trial < 4000; ++trial) {
    std::vector<std::vector<int64_t>> shape(1 + random(6));
    for (auto& part : shape) {
      part.resize(random(6));
      for (auto& rows : part) rows = static_cast<int64_t>(random(5) == 0 ? 0 : random(40));
    }
    const Source source = MakeSource(shape);
    const Limits limits{1 + static_cast<int64_t>(random(150)), random(2) == 0 ? kNoLimit : 8 + static_cast<int64_t>(random(1200))};
    const int64_t expected = std::min({source.rows, limits.max_rows, limits.max_bytes / 8});

    OrderedParts parts(source.parts.size(), limits);
    std::vector<size_t> next(source.parts.size(), 0);
    std::vector<size_t> open;
    for (size_t part = 0; part < source.parts.size(); ++part) open.push_back(part);
    bool bounded = true;
    while (!open.empty()) {
      const size_t pick = random(open.size()), part = open[pick];
      bool goes_on = next[part] < source.parts[part].size();
      if (goes_on && next[part] == 0 && !parts.Wanted(part)) goes_on = false;  // a reader asks before it connects
      if (goes_on) goes_on = parts.Add(part, source.parts[part][next[part]++]);
      if (!goes_on) open.erase(open.begin() + static_cast<std::ptrdiff_t>(pick));
      bounded = bounded && parts.bytes() < RoomFor(limits) + std::max<int64_t>(source.largest, 1);
    }
    const Fetched fetched = parts.Finish(nullptr);
    if (!bounded || fetched.rows != expected || Values(fetched) != Range(0, expected) || fetched.truncated != (source.rows > expected) ||
        fetched.bytes != expected * 8) {
      std::fprintf(stderr, "%s:%d: trial %d: %lld rows in %zu partitions under (%lld rows, %lld bytes) gave %lld rows, %lld bytes, truncated=%d, bounded=%d\n", __FILE__,
                   __LINE__, trial, static_cast<long long>(source.rows), source.parts.size(), static_cast<long long>(limits.max_rows),
                   static_cast<long long>(limits.max_bytes), static_cast<long long>(fetched.rows), static_cast<long long>(fetched.bytes), fetched.truncated, bounded);
      ++g_failures;
      break;
    }
    CHECK_WHOLE(fetched);
  }

  // The same with a reader thread for each partition, as the server has them.
  for (int trial = 0; trial < 20; ++trial) {
    std::vector<std::vector<int64_t>> shape(8, std::vector<int64_t>(200, 25));
    const Source source = MakeSource(shape);
    const Limits limits{trial % 2 == 0 ? 7777 : kNoLimit, trial % 2 == 0 ? kNoLimit : 50000};
    const int64_t expected = std::min({source.rows, limits.max_rows, limits.max_bytes / 8});
    CHECK(expected < source.rows);  // these are cut, by rows or by bytes
    OrderedParts parts(source.parts.size(), limits);
    std::atomic<int64_t> most{0};
    {
      std::vector<std::jthread> readers;
      for (size_t part = 0; part < source.parts.size(); ++part) {
        readers.emplace_back([&, part] {
          if (!parts.Wanted(part)) return;
          for (const auto& batch : source.parts[part]) {
            const bool goes_on = parts.Add(part, batch);
            int64_t seen = most.load();
            const int64_t now = parts.bytes();
            while (now > seen && !most.compare_exchange_weak(seen, now)) {
            }
            if (!goes_on) break;
          }
        });
      }
    }
    const Fetched fetched = parts.Finish(nullptr);
    CHECK(fetched.rows == expected && Values(fetched) == Range(0, expected) && fetched.truncated);
    CHECK(most.load() < RoomFor(limits) + 200);
    CHECK_WHOLE(fetched);
  }
}

}  // namespace

int main() {
  if (const arrow::Status ready = arrow::compute::Initialize(); !ready.ok()) {
    std::fprintf(stderr, "%s\n", ready.ToString().c_str());
    return 1;
  }
  TestLedger();
  TestKeeping();
  TestCollector();
  TestTakingOver();
  TestOrderedParts();
  if (g_failures != 0) {
    std::fprintf(stderr, "result_limits: %d check(s) failed\n", g_failures);
    return 1;
  }
  std::puts("result_limits: all checks passed");
  return 0;
}
