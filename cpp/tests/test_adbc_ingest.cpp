// What adbc_ingest.hpp does to a table before a driver sees it: layouts rewritten, columns chosen and
// renamed, rows capped, and one source shared between several readers. No database is needed here; the
// drivers themselves are exercised by tests/test_ingest.py.

#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/extension/uuid.h>
#include <arrow/json/from_string.h>

#include "adbc_ingest.hpp"

namespace {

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

std::shared_ptr<arrow::Array> Json(const std::shared_ptr<arrow::DataType>& type, const char* json) {
  return MUST(arrow::json::ArrayFromJSONString(type, json));
}

/// Normalizes, and checks that the result is valid Arrow of the expected type holding the expected values.
void ExpectNormalized(const std::shared_ptr<arrow::Array>& input, const std::shared_ptr<arrow::Array>& expected, int line) {
  const auto result = mcp::adbc::Normalize(input);
  if (!result.ok()) {
    std::fprintf(stderr, "%s:%d: Normalize: %s\n", __FILE__, line, result.status().ToString().c_str());
    ++g_failures;
    return;
  }
  const auto& output = *result;
  const arrow::Status valid = output->ValidateFull();
  if (!valid.ok() || !output->type()->Equals(*expected->type()) || !output->Equals(*expected) ||
      !output->type()->Equals(*mcp::adbc::NormalizedType(input->type()))) {
    std::fprintf(stderr, "%s:%d: normalizing %s gave %s %s\n  %s\nexpected %s\n  %s\n", __FILE__, line, input->type()->ToString().c_str(),
                 output->type()->ToString().c_str(), valid.ToString().c_str(), output->ToString().c_str(), expected->type()->ToString().c_str(),
                 expected->ToString().c_str());
    ++g_failures;
  }
}
#define EXPECT_NORMALIZED(input, expected) ExpectNormalized((input), (expected), __LINE__)

void TestLayouts() {
  using arrow::int32;
  using arrow::int64;
  using arrow::utf8;
  const char* words = R"(["alpha", null, "a string too long to sit inside the twelve bytes of a view", "δ"])";

  // What is already plain is handed back as it is: the same array, not a copy.
  for (const auto& plain : {Json(int64(), "[1, null, 3]"), Json(utf8(), words), Json(arrow::list(int32()), "[[1], null]"),
                            Json(arrow::struct_({arrow::field("a", utf8())}), R"([{"a": "x"}, null])"), Json(arrow::decimal128(10, 2), R"(["1.50", null])")}) {
    CHECK(MUST(mcp::adbc::Normalize(plain)).get() == plain.get());
  }

  EXPECT_NORMALIZED(Json(arrow::utf8_view(), words), Json(utf8(), words));
  EXPECT_NORMALIZED(Json(arrow::binary_view(), R"(["ab", null, ""])"), Json(arrow::binary(), R"(["ab", null, ""])"));
  EXPECT_NORMALIZED(MUST(arrow::json::DictArrayFromJSONString(arrow::dictionary(int32(), utf8()), "[1, 0, null, 1]", R"(["x", "y"])")),
                    Json(utf8(), R"(["y", "x", null, "y"])"));
  EXPECT_NORMALIZED(MUST(arrow::json::DictArrayFromJSONString(arrow::dictionary(arrow::int8(), arrow::utf8_view()), "[0, 0]", R"(["v"])")), Json(utf8(), R"(["v", "v"])"));
  EXPECT_NORMALIZED(MUST(arrow::RunEndEncodedArray::Make(5, Json(int32(), "[2, 3, 5]"), Json(utf8(), R"(["a", null, "c"])"))), Json(utf8(), R"(["a", "a", null, "c", "c"])"));
  EXPECT_NORMALIZED(MUST(arrow::RunEndEncodedArray::Make(3, Json(arrow::int16(), "[3]"), Json(arrow::utf8_view(), R"(["v"])"))), Json(utf8(), R"(["v", "v", "v"])"));

  const auto ids = Json(arrow::fixed_size_binary(16), R"(["0123456789abcdef", null])");
  EXPECT_NORMALIZED(arrow::ExtensionType::WrapArray(arrow::extension::uuid(), ids), ids);

  // List views: Arrow 27's own cast writes one offset too few, so these go another way.
  const char* lists = "[[1, 2], null, [], [3]]";
  EXPECT_NORMALIZED(Json(arrow::list_view(int32()), lists), Json(arrow::list(int32()), lists));
  EXPECT_NORMALIZED(Json(arrow::large_list_view(int64()), lists), Json(arrow::large_list(int64()), lists));
  EXPECT_NORMALIZED(Json(arrow::list_view(int32()), "[]"), Json(arrow::list(int32()), "[]"));
  EXPECT_NORMALIZED(Json(arrow::list_view(int32()), "[null, null]"), Json(arrow::list(int32()), "[null, null]"));
  EXPECT_NORMALIZED(Json(arrow::list_view(arrow::utf8_view()), R"([["a"], ["b", null]])"), Json(arrow::list(utf8()), R"([["a"], ["b", null]])"));
  EXPECT_NORMALIZED(Json(arrow::list_view(arrow::list_view(int32())), "[[[1], [2, 3]], [], [null, []]]"),
                    Json(arrow::list(arrow::list(int32())), "[[[1], [2, 3]], [], [null, []]]"));

  // Views that overlap, repeat and run backwards over their values, as the format allows.
  const auto values = Json(int64(), "[10, 20, 30, 40]");
  const auto shuffled = MUST(arrow::ListViewArray::FromArrays(*Json(int32(), "[2, 0, 0, 1, 3]"), *Json(int32(), "[2, 0, 2, 1, 0]"), *values));
  EXPECT_NORMALIZED(shuffled, Json(arrow::list(int64()), "[[30, 40], [], [10, 20], [20], []]"));
  // Views in order share their values with the list made of them.
  const auto ordered = MUST(arrow::ListViewArray::FromArrays(*Json(int32(), "[0, 2, 2]"), *Json(int32(), "[2, 0, 2]"), *values));
  const auto as_list = MUST(mcp::adbc::Normalize(ordered));
  EXPECT_NORMALIZED(ordered, Json(arrow::list(int64()), "[[10, 20], [], [30, 40]]"));
  CHECK(std::static_pointer_cast<arrow::ListArray>(as_list)->values()->data()->buffers[1].get() == values->data()->buffers[1].get());

  // A slice of any of them is still what it shows, not what lies around it.
  EXPECT_NORMALIZED(Json(arrow::list_view(int32()), "[[9], [1, 2], null, [], [3], [8, 8]]")->Slice(1, 4), Json(arrow::list(int32()), lists));
  EXPECT_NORMALIZED(shuffled->Slice(2, 2), Json(arrow::list(int64()), "[[10, 20], [20]]"));
  EXPECT_NORMALIZED(Json(arrow::utf8_view(), R"(["skip", "alpha", null])")->Slice(1), Json(utf8(), R"(["alpha", null])"));
  EXPECT_NORMALIZED(MUST(arrow::RunEndEncodedArray::Make(5, Json(int32(), "[2, 3, 5]"), Json(utf8(), R"(["a", null, "c"])")))->Slice(1, 3), Json(utf8(), R"(["a", null, "c"])"));

  // Inside other types, at any depth, with the parents' nulls kept.
  const auto nested_type = arrow::struct_({arrow::field("w", arrow::utf8_view()), arrow::field("l", arrow::list_view(arrow::int16())),
                                           arrow::field("d", arrow::list(arrow::dictionary(int32(), utf8())))});
  const auto plain_type = arrow::struct_({arrow::field("w", utf8()), arrow::field("l", arrow::list(arrow::int16())), arrow::field("d", arrow::list(utf8()))});
  const char* nested = R"([{"w": "in", "l": [1], "d": ["x", "y"]}, null, {"w": null, "l": [], "d": null}, {"w": "out", "l": [2, 3], "d": ["x"]}])";
  EXPECT_NORMALIZED(Json(nested_type, nested), Json(plain_type, nested));
  EXPECT_NORMALIZED(Json(nested_type, nested)->Slice(1, 3), Json(plain_type, nested)->Slice(1, 3));
  EXPECT_NORMALIZED(Json(arrow::list(nested_type), std::string("[").append(nested).append(", null, []]").c_str()),
                    Json(arrow::list(plain_type), std::string("[").append(nested).append(", null, []]").c_str()));
  EXPECT_NORMALIZED(Json(arrow::fixed_size_list(arrow::utf8_view(), 2), R"([["a", "b"], null, ["c", null]])"),
                    Json(arrow::fixed_size_list(utf8(), 2), R"([["a", "b"], null, ["c", null]])"));
  EXPECT_NORMALIZED(Json(arrow::map(utf8(), arrow::utf8_view()), R"([[["k", "v"]], null, []])"), Json(arrow::map(utf8(), utf8()), R"([[["k", "v"]], null, []])"));
}

std::shared_ptr<arrow::RecordBatchReader> Numbers(int batches, int rows_each) {
  const auto schema = arrow::schema({arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8_view())});
  arrow::RecordBatchVector made;
  int64_t next = 0;
  for (int b = 0; b < batches; ++b) {
    arrow::Int64Builder ids;
    arrow::StringViewBuilder names;
    for (int r = 0; r < rows_each; ++r, ++next) {
      (void)ids.Append(next);
      (void)names.Append("row " + std::to_string(next));
    }
    made.push_back(arrow::RecordBatch::Make(schema, rows_each, {MUST(ids.Finish()), MUST(names.Finish())}));
  }
  return MUST(arrow::RecordBatchReader::Make(std::move(made), schema));
}

void TestPlan() {
  using mcp::adbc::IngestOptions;
  using mcp::adbc::IngestStreamAdapter;
  const auto source = Numbers(1, 3);

  IngestOptions options;
  auto plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, /*normalize=*/false, /*validate=*/false));
  CHECK(plan.schema->Equals(*source->schema()));
  plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, /*normalize=*/true, /*validate=*/false));
  CHECK(plan.schema->field(1)->type()->id() == arrow::Type::STRING);

  options.columns = {"name", "id"};
  options.rename = {{"name", "label"}};
  plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, true, false));
  CHECK(plan.schema->ToString() == "label: string\nid: int64");
  auto cursor = std::make_shared<mcp::adbc::SharedCursor>(source, 2);
  IngestStreamAdapter adapter(cursor, plan);
  std::shared_ptr<arrow::RecordBatch> batch;
  CHECK(adapter.ReadNext(&batch).ok() && batch != nullptr);
  if (batch) {
    CHECK(batch->ValidateFull().ok() && batch->num_rows() == 2 && batch->schema()->Equals(*plan.schema));
    CHECK(batch->column(0)->Equals(*Json(arrow::utf8(), R"(["row 0", "row 1"])")) && batch->column(1)->Equals(*Json(arrow::int64(), "[0, 1]")));
  }
  CHECK(adapter.ReadNext(&batch).ok() && batch == nullptr);
  CHECK(cursor->rows() == 2 && cursor->truncated() && cursor->error().ok());

  const auto refuses = [&](IngestOptions wrong) { return !IngestStreamAdapter::MakePlan(*source->schema(), wrong, true, false).ok(); };
  CHECK(refuses({.table = "t", .columns = {"nope"}}));
  CHECK(refuses({.table = "t", .columns = {"id", "id"}}));
  CHECK(refuses({.table = "t", .rename = {{"nope", "x"}}}));
  CHECK(refuses({.table = "t", .rename = {{"name", "id"}}}));
  CHECK(refuses({.table = "t", .rename = {{"name", ""}}}));
  CHECK(refuses({.table = "t", .columns = {"id"}, .rename = {{"name", "x"}}}));

  for (const char* mode : {"create", "append", "replace", "create_append"}) CHECK(mcp::adbc::IngestModeOption(mode) != nullptr);
  for (const char* mode : {"", "upsert", "CREATE", "create "}) CHECK(mcp::adbc::IngestModeOption(mode) == nullptr);
}

/// Several readers of one cursor get every row exactly once between them, and stop together.
/// A reader over another one that counts how often it is read, and can fail where the other one ends.
class FailsAfter final : public arrow::RecordBatchReader {
 public:
  explicit FailsAfter(std::shared_ptr<arrow::RecordBatchReader> inner, bool fail_at_end = true) : inner_(std::move(inner)), fail_at_end_(fail_at_end) {}
  std::shared_ptr<arrow::Schema> schema() const override { return inner_->schema(); }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    ++reads_;
    ARROW_RETURN_NOT_OK(inner_->ReadNext(out));
    if (*out == nullptr && fail_at_end_) return arrow::Status::IOError("the source broke after its last batch");
    return arrow::Status::OK();
  }
  [[nodiscard]] int reads() const { return reads_; }

 private:
  std::shared_ptr<arrow::RecordBatchReader> inner_;
  bool fail_at_end_;
  int reads_ = 0;
};

void TestSharedCursor() {
  constexpr int kBatches = 400, kRowsEach = 50, kReaders = 8;
  for (const int64_t cap : {int64_t{kBatches} * kRowsEach + 10, int64_t{7777}}) {
    const auto source = Numbers(kBatches, kRowsEach);
    const auto plan = MUST(mcp::adbc::IngestStreamAdapter::MakePlan(*source->schema(), {}, true, true));
    const auto cursor = std::make_shared<mcp::adbc::SharedCursor>(source, cap);
    std::vector<std::vector<int64_t>> seen(kReaders);
    {
      std::vector<std::jthread> readers;
      for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&, r] {
          mcp::adbc::IngestStreamAdapter adapter(cursor, plan);
          std::shared_ptr<arrow::RecordBatch> batch;
          while (adapter.ReadNext(&batch).ok() && batch) {
            const auto ids = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
            for (int64_t i = 0; i < ids->length(); ++i) seen[r].push_back(ids->Value(i));
          }
        });
      }
    }
    const int64_t expected = std::min<int64_t>(cap, int64_t{kBatches} * kRowsEach);
    std::vector<bool> got(static_cast<size_t>(expected), false);
    int64_t total = 0;
    bool once = true;
    for (const auto& ids : seen) {
      for (const int64_t id : ids) {
        ++total;
        if (id < 0 || id >= expected || got[static_cast<size_t>(id)]) once = false; else got[static_cast<size_t>(id)] = true;
      }
    }
    CHECK(once && total == expected && cursor->rows() == expected && cursor->error().ok());
    CHECK(cursor->truncated() == (cap < int64_t{kBatches} * kRowsEach));
  }

  // One reader's failure ends the stream for all of them, and the first reason is the one kept.
  const auto source = Numbers(10, 10);
  const auto cursor = std::make_shared<mcp::adbc::SharedCursor>(source, 1000);
  std::shared_ptr<arrow::RecordBatch> batch;
  CHECK(cursor->Next(&batch).ok() && batch != nullptr);
  cursor->Fail(arrow::Status::IOError("the first reason"));
  cursor->Fail(arrow::Status::IOError("a later one"));
  CHECK(cursor->Next(&batch).ok() && batch == nullptr);
  CHECK(cursor->error().message() == "the first reason" && cursor->rows() == 10);

  // Once a batch had to be cut, the rows asked for are all there and the source is known to have more:
  // it is not read again. What it would have said next, an error included, has nothing to do with the write.
  {
    const auto broken = std::make_shared<FailsAfter>(Numbers(1, 3));
    mcp::adbc::SharedCursor cut(broken, 2);
    CHECK(cut.Next(&batch).ok() && batch != nullptr && batch->num_rows() == 2);
    CHECK(cut.Next(&batch).ok() && batch == nullptr);
    CHECK(broken->reads() == 1 && cut.truncated() && cut.error().ok() && cut.rows() == 2);
  }
  // Where the rows asked for end exactly with a batch, one more read is what tells whether there were more.
  {
    const auto whole = std::make_shared<FailsAfter>(Numbers(2, 3), /*fail_at_end=*/false);
    mcp::adbc::SharedCursor exact(whole, 3);
    CHECK(exact.Next(&batch).ok() && batch != nullptr && batch->num_rows() == 3);
    CHECK(exact.Next(&batch).ok() && batch == nullptr && exact.truncated() && whole->reads() == 2);
    const auto ends = std::make_shared<FailsAfter>(Numbers(1, 3), /*fail_at_end=*/false);
    mcp::adbc::SharedCursor all(ends, 3);
    CHECK(all.Next(&batch).ok() && batch != nullptr && all.Next(&batch).ok() && batch == nullptr && !all.truncated());
  }
}

void TestWhatIsTrusted() {
  using mcp::adbc::FlightLocationAllowed;
  for (const char* here : {"grpc+unix:///run/user/1000/x.sock", "grpc+tcp://127.0.0.1:8815", "grpc://localhost:1", "grpc+tcp://[::1]:9", "grpc+tls://LOCALHOST:443"}) {
    CHECK(FlightLocationAllowed(here, {}));
  }
  for (const char* away : {"grpc+tcp://203.0.113.9:443", "grpc+tcp://127.0.0.1.example.org:1", "grpc+tcp://localhost.example.org:1", "grpc+tcp://user@203.0.113.9:1",
                           "grpc+tcp://127.0.0.1@203.0.113.9:1", "http://127.0.0.1:1", "not a uri", ""}) {
    CHECK(!FlightLocationAllowed(away, {}));
  }
  CHECK(FlightLocationAllowed("grpc+tcp://data.example:9000", {"Data.Example"}));
  CHECK(!FlightLocationAllowed("grpc+tcp://data.example:9000", {"example"}));
  CHECK(FlightLocationAllowed("grpc+tls://anything.example:1", {"*"}));

  // The digest rule of docs/data-plane.md: all of a small file; of a large one, its footer.
  CHECK(MUST(mcp::adbc::IpcFileDigest("abc")) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  std::string large(size_t{2} << 20, 'x');
  CHECK(!mcp::adbc::IpcFileDigest(large).ok());  // not an Arrow file: no footer to digest
  const std::string footer = std::string(100, 'f') + std::string("\x64\x00\x00\x00", 4) + "ARROW1";
  large.replace(large.size() - footer.size(), footer.size(), footer);
  CHECK(MUST(mcp::adbc::IpcFileDigest(large)) == MUST(mcp::adbc::IpcFileDigest(footer)));
  large[5] = 'y';  // the body is not covered: the footer is what names its blocks
  CHECK(MUST(mcp::adbc::IpcFileDigest(large)) == MUST(mcp::adbc::IpcFileDigest(footer)));
  large[large.size() - 50] = 'y';
  CHECK(MUST(mcp::adbc::IpcFileDigest(large)) != MUST(mcp::adbc::IpcFileDigest(footer)));
}

}  // namespace

int main() {
  if (const arrow::Status ready = arrow::compute::Initialize(); !ready.ok()) {
    std::fprintf(stderr, "%s\n", ready.ToString().c_str());
    return 1;
  }
  TestLayouts();
  TestPlan();
  TestSharedCursor();
  TestWhatIsTrusted();
  if (g_failures != 0) {
    std::fprintf(stderr, "adbc_ingest: %d check(s) failed\n", g_failures);
    return 1;
  }
  std::puts("adbc_ingest: all checks passed");
  return 0;
}
