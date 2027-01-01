// What result_limits.hpp keeps of a source's answer: how memory is counted, how the batch that does not
// fit is cut, and how the partitions of one result share what a result may hold. No database is needed
// here; real sources are exercised by tests/test_sources.py.

#include <algorithm>
#include <atomic>
#include <cstdint>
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

#define CHECK(condition)                                                          \
  do {                                                                            \
    if (!(condition)) {                                                           \
      std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #condition); \
      ++g_failures;                                                               \
    }                                                                             \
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
  // Views keep their data buffers whole, whatever is copied. Rows of them are kept when those buffers
  // fit, and counted as what they hold; when the buffers do not fit, no row does.
  {
    const auto views = Texts(1000, 100, /*views=*/true);
    const int64_t all = arrow::util::TotalBufferSize(*views);
    Collector rows({10, kNoLimit});
    CHECK(!rows.Add(views));
    const Fetched ten = rows.Finish(views->schema());
    CHECK(ten.rows == 10 && ten.truncated && ten.batches[0]->Equals(*views->Slice(0, 10)) && ten.bytes > 100000 && ten.bytes < all);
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

/// What a driver allocated is moved into the pool, and what cannot be moved is counted, so that all of a result counts.
void TestTakingOver() {
  const auto numbers = Foreign(*Numbers(0, 1000));
  const auto names = arrow::json::ArrayFromJSONString(arrow::dictionary(arrow::int32(), arrow::utf8()), R"(["a", "b", "a", null])").ValueOrDie();
  const auto coded = Foreign(*OneColumn("name", names));
  {
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());
    arrow::CappedMemoryPool exact(&own, 10000);
    Collector collector({1000, 8000}, &exact, Origin::kDriver, std::make_shared<Counted>());
    CHECK(collector.Add(numbers) && exact.bytes_allocated() == 8000);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 1000 && fetched.bytes == 8000 && !fetched.no_memory);
    CHECK_WHOLE(fetched);
  }
  {
    const auto source = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 1,
                                                {Numbers(0, 1)->column(0), Numbers(1, 1)->column(0)});
    const auto foreign = Foreign(*source);
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    Collector collector({1, 16}, &pool, Origin::kDriver, account);
    CHECK(collector.Add(foreign) && pool.bytes_allocated() == 0);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.bytes == 16 && account->bytes == 16 && fetched.batches[0] == foreign);
    CHECK_WHOLE(fetched);
  }
  {
    const auto source = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 8,
                                                {Numbers(0, 8)->column(0), Numbers(10, 8)->column(0)});
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    Collector collector({8, 128}, &pool, Origin::kDriver, std::make_shared<Counted>());
    CHECK(collector.Add(Foreign(*source)) && pool.bytes_allocated() == 128);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.bytes == 128 && fetched.batches.size() == 1 && fetched.batches[0]->ValidateFull().ok());
    for (const auto& column : fetched.batches[0]->columns()) {
      CHECK(reinterpret_cast<std::uintptr_t>(column->data()->buffers[1]->data()) % 64 == 0);
    }
    CHECK_WHOLE(fetched);
  }
  {
    const auto source = Foreign(*Numbers(0, 1000));
    const auto shared = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}), 999,
        {source->column(0)->Slice(0, 999), source->column(0)->Slice(1, 999)});
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    Collector collector({999, 10000}, &pool, Origin::kDriver, account);
    CHECK(collector.Add(shared) && pool.bytes_allocated() == 0);
    const Fetched fetched = collector.Finish(nullptr);
    CHECK(fetched.rows == 999 && fetched.bytes == 8000 && account->bytes == 8000 && fetched.batches[0] == shared);
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::dictionary(arrow::int8(), arrow::utf8()), R"(["a", "b", "a", null])"));
    const auto foreign_dictionary = Foreign(*OneColumn("name", dictionary));
    const auto mixed = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("plain", arrow::int64()), arrow::field("name", dictionary->type())}), 4,
        {Numbers(0, 4)->column(0), foreign_dictionary->column(0)});
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    const auto detached = MUST(mcp::results::TakeOver(mixed, &pool, std::numeric_limits<int64_t>::max(), true));
    CHECK(detached != mixed && detached->ValidateFull().ok());
    CHECK(detached->column(0)->Equals(*mixed->column(0)) && detached->column(1)->Equals(*mixed->column(1)));
    CHECK(detached->column_data(0)->buffers[1] == mixed->column_data(0)->buffers[1]);
    CHECK(!mcp::results::detail::Moves::HasForeign(*detached->column_data(0)) &&
          !mcp::results::detail::Moves::HasForeign(*detached->column_data(1)));
    CHECK(detached->column_data(1)->dictionary != foreign_dictionary->column_data(0)->dictionary);

    const auto foreign_source = Foreign(*Numbers(0, 8));
    const auto foreign_slice = foreign_source->Slice(1, 4);
    const auto unchanged = MUST(mcp::results::TakeOver(foreign_slice, &pool));
    CHECK(unchanged == foreign_slice);
    const auto detached_slice = MUST(mcp::results::TakeOver(foreign_slice, &pool, std::numeric_limits<int64_t>::max(), true));
    CHECK(detached_slice != foreign_slice && detached_slice->Equals(*foreign_slice));
    CHECK(detached_slice->column_data(0)->offset == foreign_slice->column_data(0)->offset);
    CHECK(!mcp::results::detail::Moves::HasForeign(*detached_slice->column_data(0)));

    const auto foreign_view = Foreign(*Texts(4, 30, true));
    const auto detached_view = MUST(mcp::results::TakeOver(foreign_view, &pool, std::numeric_limits<int64_t>::max(), true));
    CHECK(detached_view != foreign_view && detached_view->Equals(*foreign_view) && detached_view->ValidateFull().ok());
    CHECK(!mcp::results::detail::Moves::HasForeign(*detached_view->column_data(0)));
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto nested = MUST(ArrayFromJSONString(
        arrow::struct_({arrow::field("value", arrow::int64())}),
        R"([{"value":0},{"value":1},{"value":2},{"value":3},{"value":4},{"value":5},{"value":6},{"value":7}])"));
    const auto source = arrow::RecordBatch::Make(arrow::schema({arrow::field("nested", nested->type()), arrow::field("plain", arrow::int64())}), nested->length(),
                                                 {nested, Numbers(100, 8)->column(0)});
    const auto sliced = Foreign(*source)->Slice(4, 2);
    CHECK(sliced->column_data(0)->offset > 0 && sliced->column_data(0)->child_data[0]->length == 8);
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    Collector collector({kNoLimit, kNoLimit}, &pool, Origin::kDriver, account);
    CHECK(collector.Add(sliced));
    const Fetched fetched = collector.Finish(nullptr);
    BufferLedger foreign;
    const int64_t expected = foreign.Add(*sliced, mcp::results::IsForeign);
    CHECK(pool.bytes_allocated() == 0 && account->bytes == expected && expected > 0);
    CHECK(fetched.batches.size() == 1 && fetched.batches[0]->Equals(*sliced));
    CHECK_WHOLE(fetched);
  }
  {
    using arrow::json::ArrayFromJSONString;
    arrow::Int8Builder indices;
    for (int64_t row = 0; row < 1000; ++row) (void)indices.Append(0);
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["a shared dictionary value"])"));
    const auto encoded = MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::utf8()), MUST(indices.Finish()), dictionary));
    const auto source = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("encoded", encoded->type()), arrow::field("plain", arrow::int64())}), 1000,
        {encoded, Numbers(0, 1000)->column(0)});
    const auto foreign = Foreign(*source);
    BufferLedger source_buffers;
    const int64_t source_bytes = source_buffers.Add(*foreign, mcp::results::IsForeign);
    CHECK(source_bytes > 8000);
    {
      arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
      auto account = std::make_shared<Counted>();
      Collector too_small({kNoLimit, 4000}, &pool, Origin::kDriver, account);
      CHECK(!too_small.Add(foreign));
      const Fetched fetched = too_small.Finish(nullptr);
      CHECK(fetched.rows == 0 && fetched.batches.empty() && fetched.bytes == 0 && account->bytes == 0);
    }
    {
      arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
      auto account = std::make_shared<Counted>();
      Collector one({1, source_bytes}, &pool, Origin::kDriver, account);
      CHECK(!one.Add(foreign));
      const Fetched fetched = one.Finish(nullptr);
      CHECK(fetched.rows == 1 && fetched.bytes == source_bytes && account->bytes == source_bytes && pool.bytes_allocated() == 0);
      CHECK(fetched.batches.size() == 1 && fetched.batches[0]->Equals(*foreign->Slice(0, 1)));
    }
    {
      arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
      auto account = std::make_shared<Counted>();
      OrderedParts too_small(1, {kNoLimit, 4000}, &pool, account);
      CHECK(!too_small.Add(0, foreign) && account->bytes == 0);
      const Fetched none = too_small.Finish(nullptr, &pool);
      CHECK(none.rows == 0 && none.bytes == 0 && none.account == account);

      OrderedParts one(1, {1, source_bytes}, &pool, account);
      CHECK(!one.Add(0, foreign) && account->bytes == source_bytes);
      const Fetched first = one.Finish(nullptr, &pool);
      CHECK(first.rows == 1 && first.bytes == source_bytes && first.account == account);
    }
  }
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
  {  // without room for a batch the result ends before it, and says why
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());  // which counts for itself
    arrow::CappedMemoryPool poor(&own, 10000);
    Collector collector({kNoLimit, kNoLimit}, &poor, Origin::kDriver, std::make_shared<Counted>());
    CHECK(collector.Add(numbers) && !collector.Add(numbers) && collector.failure().IsOutOfMemory());
    const auto full = std::make_shared<Counted>();
    full->most = 8000;
    Collector counted({kNoLimit, kNoLimit}, arrow::default_memory_pool(), Origin::kArrow, full);
    CHECK(counted.Add(Numbers(0, 1000)) && !counted.Add(Numbers(0, 1000)) && counted.failure().IsOutOfMemory());
    const Fetched fetched = counted.Finish(nullptr);
    CHECK(fetched.rows == 1000 && fetched.truncated && fetched.no_memory);
  }
  {  // of partitions as well: the rows of a later one do not stand in for those that there was no room for
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());  // which counts for itself
    arrow::CappedMemoryPool poor(&own, 20000);
    OrderedParts parts(2, {kNoLimit, kNoLimit}, &poor);
    CHECK(parts.Add(0, numbers) && parts.Add(1, numbers) && !parts.Add(0, numbers));
    const Fetched fetched = parts.Finish(nullptr, &poor, std::make_shared<Counted>());
    CHECK(fetched.rows == 1000 && fetched.truncated && fetched.no_memory && parts.failure().IsOutOfMemory());
  }
  {  // of a batch that there is no memory for, the rows that are wanted are copied, and no others
    arrow::ProxyMemoryPool own(arrow::default_memory_pool());
    arrow::CappedMemoryPool poor(&own, 20000);
    const auto large = Foreign(*Numbers(0, 10000));
    OrderedParts few(2, {10, kNoLimit}, &poor);
    CHECK(few.Add(1, numbers->Slice(0, 5)) && !few.Add(0, large) && !few.Wanted(1) && few.bytes() == 80);
    const Fetched ten = few.Finish(nullptr, &poor, std::make_shared<Counted>());
    CHECK(ten.truncated && !ten.no_memory && few.failure().ok() && Values(ten) == Range(0, 10));
    // The limit in bytes falls inside the batch. What comes after it is not put where the rest of it would be.
    OrderedParts small(2, {kNoLimit, 8100}, &poor);
    CHECK(small.Add(1, Foreign(*Numbers(5, 1))) && small.Add(0, Foreign(*Numbers(0, 1))) && !small.Add(0, Foreign(*Numbers(1, 10000))));
    CHECK(!small.Add(1, Foreign(*Numbers(6, 1))));
    const Fetched cut = small.Finish(nullptr, &poor, std::make_shared<Counted>());
    CHECK(cut.truncated && !cut.no_memory && cut.rows > 900 && cut.bytes <= 8100 && Values(cut) == Range(0, cut.rows));
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["a value shared by partitions", "another shared value"])"));
    const auto type = arrow::dictionary(arrow::int8(), arrow::utf8());
    const auto first = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(type, MUST(ArrayFromJSONString(arrow::int8(), "[0, 1]")), dictionary))));
    const auto second = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(type, MUST(ArrayFromJSONString(arrow::int8(), "[1, 0]")), dictionary))));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    OrderedParts parts(2, {kNoLimit, kNoLimit}, &pool, account);
    CHECK(parts.Add(1, second) && parts.Add(0, first));
    BufferLedger foreign;
    const int64_t expected = foreign.Add(*second, mcp::results::IsForeign) + foreign.Add(*first, mcp::results::IsForeign);
    CHECK(expected > 0 && account->bytes == expected);
    const Fetched fetched = parts.Finish(first->schema(), &pool);
    CHECK(fetched.rows == 4 && fetched.batches.size() == 2 && expected > 0 && account->bytes == expected);
    CHECK(fetched.account == account);
    CHECK_WHOLE(fetched);
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["foreign dictionary bytes"])"));
    const auto coded = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(
                                                        arrow::dictionary(arrow::int8(), arrow::utf8()),
                                                        MUST(ArrayFromJSONString(arrow::int8(), "[0]")), dictionary))));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    OrderedParts parts(2, {2, kNoLimit}, &pool, account);
    CHECK(parts.Add(1, coded) && account->bytes > 0);
    CHECK(parts.Add(0, Numbers(0, 2)));
    CHECK(account->bytes == 0);
    const Fetched fetched = parts.Finish(nullptr, &pool);
    CHECK(fetched.rows == 2 && fetched.truncated && fetched.account == account && account->bytes == 0);
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["held until the parts are abandoned"])"));
    const auto coded = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(
                                                        arrow::dictionary(arrow::int8(), arrow::utf8()),
                                                        MUST(ArrayFromJSONString(arrow::int8(), "[0]")), dictionary))));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    {
      OrderedParts parts(1, {kNoLimit, kNoLimit}, &pool, account);
      CHECK(parts.Add(0, coded) && account->bytes > 0);
    }
    CHECK(account->bytes == 0);
  }
  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["reservation is refused"])"));
    const auto coded = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(
                                                        arrow::dictionary(arrow::int8(), arrow::utf8()),
                                                        MUST(ArrayFromJSONString(arrow::int8(), "[0]")), dictionary))));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    account->most = 0;
    OrderedParts parts(1, {kNoLimit, kNoLimit}, &pool, account);
    CHECK(!parts.Add(0, coded) && account->bytes == 0);
    const Fetched fetched = parts.Finish(nullptr, &pool);
    CHECK(fetched.no_memory && fetched.rows == 0 && account->bytes == 0);
  }
}

void TestOrderedParts() {
  const auto offer = [](OrderedParts& parts, size_t part, int64_t first, int64_t count) { return parts.Add(part, Numbers(first, count)); };

  {
    using arrow::json::ArrayFromJSONString;
    const auto dictionary = MUST(ArrayFromJSONString(arrow::utf8(), R"(["foreign bytes"])"));
    const auto failed_batch = Foreign(*OneColumn("d", MUST(arrow::DictionaryArray::FromArrays(
                                                             arrow::dictionary(arrow::int8(), arrow::utf8()),
                                                             MUST(ArrayFromJSONString(arrow::int8(), "[0]")), dictionary))));
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto account = std::make_shared<Counted>();
    account->most = 0;
    const auto two_rows = Numbers(0, 2);
    OrderedParts full(2, {2, kNoLimit}, &pool, account);
    CHECK(!full.Add(1, failed_batch) && full.Add(0, two_rows));
    const Fetched complete = full.Finish(nullptr, &pool);
    CHECK(complete.rows == 2 && complete.truncated && !complete.no_memory && full.failure().ok());

    auto byte_limited = std::make_shared<Counted>();
    byte_limited->most = 0;
    OrderedParts full_bytes(2, {kNoLimit, MUST(ReferencedBytes(*two_rows))}, &pool, byte_limited);
    CHECK(!full_bytes.Add(1, failed_batch) && full_bytes.Add(0, two_rows));
    const Fetched complete_bytes = full_bytes.Finish(nullptr, &pool);
    CHECK(complete_bytes.rows == 2 && complete_bytes.truncated && !complete_bytes.no_memory && full_bytes.failure().ok());

    auto limited = std::make_shared<Counted>();
    limited->most = 0;
    OrderedParts incomplete(2, {3, kNoLimit}, &pool, limited);
    CHECK(!incomplete.Add(1, failed_batch) && incomplete.Add(0, two_rows));
    const Fetched short_prefix = incomplete.Finish(nullptr, &pool);
    CHECK(short_prefix.rows == 2 && short_prefix.truncated && short_prefix.no_memory && incomplete.failure().IsOutOfMemory());
  }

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
