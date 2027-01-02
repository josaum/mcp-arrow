// What adbc_ingest.hpp does to a table before a driver sees it: layouts rewritten, columns chosen and
// renamed, rows capped, and one source shared between several readers. No database is needed here; the
// drivers themselves are exercised by tests/test_ingest.py.

#include <cstdio>
#include <cstdlib>
#include <filesystem>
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

std::shared_ptr<arrow::Array> Json(const std::shared_ptr<arrow::DataType>& type, const char* json) {
  return MUST(arrow::json::ArrayFromJSONString(type, json));
}

/// Normalizes, and checks that the result is valid Arrow of the expected type holding the expected values.
void ExpectNormalized(const std::shared_ptr<arrow::Array>& input, const std::shared_ptr<arrow::Array>& expected, int line, mcp::adbc::Layouts layouts = mcp::adbc::Layouts::kPlain) {
  const auto result = mcp::adbc::Normalize(input, arrow::default_memory_pool(), layouts);
  if (!result.ok()) {
    std::fprintf(stderr, "%s:%d: Normalize: %s\n", __FILE__, line, result.status().ToString().c_str());
    ++g_failures;
    return;
  }
  const auto& output = *result;
  const arrow::Status valid = output->ValidateFull();
  if (!valid.ok() || !mcp::adbc::SameType(*output->type(), *expected->type()) || !output->Equals(*expected) ||
      !mcp::adbc::SameType(*output->type(), *mcp::adbc::NormalizedType(input->type(), layouts))) {
    std::fprintf(stderr, "%s:%d: normalizing %s gave %s %s\n  %s\nexpected %s\n  %s\n", __FILE__, line, input->type()->ToString().c_str(),
                 output->type()->ToString().c_str(), valid.ToString().c_str(), output->ToString().c_str(), expected->type()->ToString().c_str(),
                 expected->ToString().c_str());
    ++g_failures;
  }
}
#define EXPECT_NORMALIZED(input, expected) ExpectNormalized((input), (expected), __LINE__)
#define EXPECT_PORTABLE(input, expected) ExpectNormalized((input), (expected), __LINE__, mcp::adbc::Layouts::kPortable)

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

  // The values of a list view can go on for longer than the offsets of a list can count. Nulls take no memory,
  // so four billion of them are enough to see that this is refused, and not counted past the end.
  const auto nulls = std::make_shared<arrow::NullArray>(int64_t{4294967294});
  const auto two_halves = MUST(arrow::ListViewArray::FromArrays(*Json(int32(), "[0, 2147483647]"), *Json(int32(), "[2147483647, 2147483647]"), *nulls));
  CHECK(two_halves->ValidateFull().ok());
  CHECK(mcp::adbc::Normalize(two_halves).status().IsCapacityError());
  const auto exactly = MUST(arrow::ListViewArray::FromArrays(*Json(int32(), "[0, 2147483646, 2147483647]"), *Json(int32(), "[2147483646, 1, 0]"), *nulls));
  const auto fits = MUST(mcp::adbc::Normalize(exactly));
  CHECK(fits->ValidateFull().ok() && static_cast<const arrow::ListArray&>(*fits).value_offset(3) == 2147483647);
  EXPECT_NORMALIZED(shuffled->Slice(2, 2), Json(arrow::list(int64()), "[[10, 20], [20]]"));
  EXPECT_NORMALIZED(Json(arrow::utf8_view(), R"(["skip", "alpha", null])")->Slice(1), Json(utf8(), R"(["alpha", null])"));
  EXPECT_NORMALIZED(MUST(arrow::RunEndEncodedArray::Make(5, Json(int32(), "[2, 3, 5]"), Json(utf8(), R"(["a", null, "c"])")))->Slice(1, 3), Json(utf8(), R"(["a", null, "c"])"));

  // Run ends can be counted in 16, 32 or 64 bits.
  for (const auto& ends : {arrow::int16(), arrow::int32(), int64()}) {
    const auto runs = MUST(arrow::RunEndEncodedArray::Make(5, Json(ends, "[2, 3, 5]"), Json(utf8(), R"(["a", null, "c"])")));
    EXPECT_NORMALIZED(runs, Json(utf8(), R"(["a", "a", null, "c", "c"])"));
    EXPECT_NORMALIZED(runs->Slice(2, 2), Json(utf8(), R"([null, "c"])"));
  }
  // What is no list view is not made a list of.
  CHECK(mcp::adbc::SafeListViewToList(*Json(arrow::list(int32()), "[[1]]")).status().IsTypeError());
  // DuckDB reads runs of plain values, and not runs inside other values, nor runs of what it misreads.
  CHECK(mcp::adbc::DuckDbReads(*arrow::run_end_encoded(int32(), utf8())) && !mcp::adbc::DuckDbReads(*arrow::list(arrow::run_end_encoded(int32(), utf8()))));
  CHECK(!mcp::adbc::DuckDbReads(*arrow::run_end_encoded(int32(), arrow::dictionary(int32(), utf8()))));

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

/// For other Arrow libraries only the layouts go that some of them do not read. What a value is stays: a UUID is not sixteen bytes.
void TestPortable() {
  using arrow::field;
  using arrow::int32;
  using arrow::utf8;
  const auto uuids = [](const char* json) { return arrow::ExtensionType::WrapArray(arrow::extension::uuid(), Json(arrow::fixed_size_binary(16), json)); };
  const auto runs = [](const char* ends, const std::shared_ptr<arrow::Array>& values, int64_t length) { return MUST(arrow::RunEndEncodedArray::Make(length, Json(int32(), ends), values)); };
  const auto ids = uuids(R"(["0123456789abcdef", null, "fedcba9876543210"])");
  const auto views = Json(arrow::utf8_view(), R"(["a text that is too long for a view", null, "b"])");
  for (const auto& kept : {std::static_pointer_cast<arrow::Array>(ids), views}) {
    CHECK(MUST(mcp::adbc::Normalize(kept, arrow::default_memory_pool(), mcp::adbc::Layouts::kPortable)).get() == kept.get());
  }

  // Values that are picked out of runs or list views: Arrow cannot pick views, so these come as plain texts.
  EXPECT_PORTABLE(runs("[2, 3, 4]", ids, 4), uuids(R"(["0123456789abcdef", "0123456789abcdef", null, "fedcba9876543210"])"));
  EXPECT_PORTABLE(runs("[2, 3, 4]", views, 4)->Slice(1), Json(utf8(), R"(["a text that is too long for a view", null, "b"])"));
  const auto backwards = [](const std::shared_ptr<arrow::Array>& values) { return MUST(arrow::ListViewArray::FromArrays(*Json(int32(), "[2, 0, 1]"), *Json(int32(), "[1, 2, 0]"), *values)); };
  EXPECT_PORTABLE(backwards(ids), MUST(arrow::ListArray::FromArrays(*Json(int32(), "[0, 1, 3, 3]"), *uuids(R"(["fedcba9876543210", "0123456789abcdef", null])"))));
  EXPECT_PORTABLE(backwards(views), Json(arrow::list(utf8()), R"([["b"], ["a text that is too long for a view", null], []])"));

  // Inside a union, and in what an extension type is stored as.
  const auto either = [](const std::shared_ptr<arrow::Array>& first) {
    return MUST(arrow::SparseUnionArray::Make(*Json(arrow::int8(), "[0, 1, 0, 0]"), {first, Json(utf8(), R"(["x", "y", "z", "w"])")}));
  };
  const auto plain_either = either(Json(int32(), "[7, 7, 7, 8]"));
  EXPECT_PORTABLE(either(runs("[3, 4]", Json(int32(), "[7, 8]"), 4)), plain_either);
  EXPECT_PORTABLE(either(runs("[3, 4]", Json(int32(), "[7, 8]"), 4))->Slice(1, 3), plain_either->Slice(1, 3));
  const auto named = [](const std::shared_ptr<arrow::Array>& storage) { return arrow::ExtensionType::WrapArray(arrow::extension::opaque(storage->type(), "path", "PostgreSQL"), storage); };
  EXPECT_PORTABLE(named(Json(arrow::list_view(int32()), "[[1, 2], null]")), named(Json(arrow::list(int32()), "[[1, 2], null]")));

  // A dictionary whose values have to be rewritten is rewritten. Arrow alone takes its type for the one that it should have.
  const auto accounts = [&](const std::shared_ptr<arrow::DataType>& money) {
    const auto rows = MUST(arrow::StructArray::Make({ids, Json(money, R"(["10.50", "20.25", null])")}, std::vector<std::string>{"id", "balance"}));
    return MUST(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), rows->type()), Json(arrow::int8(), "[1, 0, null, 1]"), rows));
  };
  EXPECT_PORTABLE(accounts(arrow::decimal64(10, 2)), accounts(arrow::decimal128(10, 2)));
}

/// Two types are the same when they are, down to the indices and the values of every dictionary.
void TestSameType() {
  using arrow::dictionary;
  using arrow::field;
  using mcp::adbc::SameType;
  const auto id = arrow::extension::uuid();
  const auto rows = [&](std::shared_ptr<arrow::DataType> money) { return arrow::struct_({field("id", id), field("n", std::move(money))}); };
  const auto coded = dictionary(arrow::int8(), rows(arrow::decimal64(10, 2)));
  CHECK(SameType(*coded, *dictionary(arrow::int8(), rows(arrow::decimal64(10, 2)))));
  for (const auto& other : {dictionary(arrow::int32(), rows(arrow::decimal64(10, 2))), dictionary(arrow::int8(), rows(arrow::decimal128(10, 2))), dictionary(arrow::int8(), arrow::list(id)),
                            dictionary(arrow::int8(), rows(arrow::decimal64(10, 2)), /*ordered=*/true)}) {
    CHECK(!SameType(*coded, *other) && !SameType(*arrow::list(coded), *arrow::list(other)) && !SameType(*dictionary(arrow::int8(), rows(coded)), *dictionary(arrow::int8(), rows(other))));
    CHECK(!SameType(*arrow::extension::opaque(coded, "a", "b"), *arrow::extension::opaque(other, "a", "b")));
  }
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
  auto plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, mcp::adbc::Dialect::kDuckDb, /*validate=*/false));
  CHECK(plan.schema->Equals(*source->schema()));
  plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, mcp::adbc::Dialect::kOther, /*validate=*/false));
  CHECK(plan.schema->field(1)->type()->id() == arrow::Type::STRING);

  options.columns = {"name", "id"};
  options.rename = {{"name", "label"}};
  plan = MUST(IngestStreamAdapter::MakePlan(*source->schema(), options, mcp::adbc::Dialect::kOther, false));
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

  const auto refuses = [&](IngestOptions wrong) { return !IngestStreamAdapter::MakePlan(*source->schema(), wrong, mcp::adbc::Dialect::kOther, false).ok(); };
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
    const auto plan = MUST(mcp::adbc::IngestStreamAdapter::MakePlan(*source->schema(), {}, mcp::adbc::Dialect::kOther, true));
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
        if (id < 0 || id >= expected || got[static_cast<size_t>(id)]) once = false;
        else got[static_cast<size_t>(id)] = true;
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

/// What is read from a statement decides whether it may be stopped half way and asked twice.
void TestStatements() {
  using mcp::adbc::HasSeveralStatements;
  using mcp::adbc::MayChangeData;
  using mcp::adbc::ChangesBeforeTheLast;
  const auto words = [](std::string_view sql, mcp::adbc::Quoting quoting = {}) {
    std::vector<std::string> result;
    mcp::adbc::SqlWords parser(sql, quoting);
    for (std::string word = parser.Next(); !word.empty(); word = parser.Next()) result.push_back(std::move(word));
    return result;
  };
  CHECK((words("select # set\na", {.escapes = true}) == std::vector<std::string>{"select", "a"}));
  CHECK((words("select # set\na") == std::vector<std::string>{"select", "set", "a"}));
  CHECK((words("select b--a", {.escapes = true}) == std::vector<std::string>{"select", "b", "a"}));
  CHECK((words("select b-- comment\na", {.escapes = true}) == std::vector<std::string>{"select", "b", "a"}));
  constexpr std::string_view comment_then_select = "--comment SELECT 1\nSELECT 1";
  CHECK(!MayChangeData(comment_then_select));
  CHECK(!MayChangeData(comment_then_select, mcp::adbc::Dialect::kSqlite));
  CHECK(!MayChangeData(comment_then_select, mcp::adbc::Dialect::kDuckDb));
  for (const char* question : {"select 1", "  SELECT * from t", "-- delete\nselect 1", "/* update; */ (select 1)", "values (1)", "from t", "explain delete from t", "show tables",
                               "with a as (select 1) select * from a", "pragma table_info(t)", "with a as (select updated_at, is_deleted, replace(x, 'a', 'b') from t) select * from a",
                               "with a as (select 'delete' as \"insert\") /* update */ select * from a -- merge"}) {
    CHECK(!MayChangeData(question));
  }
  for (const char* change : {"insert into t values (1)", "update t set a = 1 returning a", "DELETE from t", "create table t (a int)", "call p()", "copy t to 'x'", "",
                             "with a as (delete from t returning *) select * from a", "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "merge into t using s on true",
                             // Each has a quote that only some databases read as one, and the change stands behind it.
                             "with a as (select E'it\\'s') insert into t select * from a", "with a as (select 'it\\'s') update t set x = 1", "with a as (select $$it's$$) delete from t",
                             "with a as (select $x$ it's $$ $x$) delete from t", "with a as (select array['x]y']) insert into t select 1", "with a as (select [it's]) delete from t",
                             "with a as (select 1) replace into t select 1", "with a as (select 5--1) delete from t",
                             "with a as (select x$y$ from t) insert into t select z$y$ from a"}) {
    CHECK(MayChangeData(change));
  }
  for (const char* one : {"select 1", "select 1;", ";;select 1; -- and; more;\n", "select ';' as a, \"b;c\" from [x;y]", "select 'it''s; fine'", "select 1 /* ; */", "",
                          "create temp trigger x after insert on t begin update t set a = 1; end;", "CREATE TRIGGER IF NOT EXISTS x after insert on t begin select 1; end",
                          "create trigger x after insert on t begin update t set a = case when a then 1 end; end; -- done"}) {
    CHECK(!HasSeveralStatements(one));
  }
  for (const char* more : {"select 1; select 2", "delete from t;drop table t;", "create table t (a); insert into t values (1)", "select 1;\n--x\nselect 2",
                           "create trigger x after insert on t begin select 1; end; insert into t values (1)"}) {
    CHECK(HasSeveralStatements(more));
  }
  using mcp::adbc::Mentions;
  CHECK(Mentions("ATTACH 'x.db' as x", "attach") && Mentions("set threads = 1; attach 'x.db'", "attach"));
  CHECK(!Mentions("select 'attach', attachment /* attach */ from t", "attach"));
  for (const char* blank : {"\u00a0", "\u2003", "\u200b", "\u202f", "\u205f", "\u3000", "\ufeff"}) {  // which some databases skip, and others take for letters
    CHECK(Mentions(std::string(blank) + "attach" + blank + "'x.db'", "attach") && !MayChangeData(std::string(blank) + "select 1"));
  }
  CHECK(!Mentions("select \u00e9attach, \u4ef7attach from t", "attach"));  // letters stay letters
  using mcp::adbc::LastStatement;
  CHECK(LastStatement("set threads = 4; select ';' from t; -- done") == " select ';' from t; -- done" && LastStatement("select 1;;") == "select 1;;" && LastStatement("").empty());
  CHECK(!ChangesBeforeTheLast("select 1; select ';insert into t'; -- delete"));
  CHECK(!ChangesBeforeTheLast("select 1 /* ; update t */; with a as (select 'delete from t') select * from a"));
  CHECK(ChangesBeforeTheLast("insert into t values (1); select * from t"));
  CHECK(!ChangesBeforeTheLast("select * from t; update t set a = 1"));
  CHECK(!ChangesBeforeTheLast("select 1; WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a"));
  CHECK(!ChangesBeforeTheLast("SET threads = 4; select 1") && ChangesBeforeTheLast("SET threads = 4; delete from t; select 1"));
  CHECK(!ChangesBeforeTheLast("select 1;") && !ChangesBeforeTheLast("") && !ChangesBeforeTheLast("insert into t values (1);"));
  CHECK(ChangesBeforeTheLast("select 1; WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a; select 2; "));
  CHECK(!ChangesBeforeTheLast("select 1; -- insert into t"));
  using mcp::adbc::ChangesMemory;
  using mcp::adbc::Dialect;
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET memory_limit = '1GiB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET \"memory_limit\" = '1GiB'; SELECT 1"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET threads = 1; RESET temp_directory"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "RESET \"memory_limit\""));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET GLOBAL /* scope */ \"temp_directory\" = ''"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET GLOBAL\tmemory_limit = '1GB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET GLOBAL memory_limit TO '1GiB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET temp_directory TO '/tmp'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET \"memory_limit\" /* comment */ TO '1GiB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET memory_limit TO CASE WHEN 1=1 THEN '1GB' ELSE '2GB' END"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET threads TO CASE WHEN 1=1 THEN 1 ELSE 2 END; SELECT 'memory_limit'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET GLOBAL  \n  memory_limit = '1GB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET\u00a0GLOBAL\u00a0memory_limit = '1GB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "RESET LOCAL memory_limit"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET SESSION max_memory = '1GiB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SELECT 1 /* ; */; PRAGMA \"max_memory\"='1GiB'"));
  CHECK(!ChangesMemory(Dialect::kDuckDb, "SET threads = 1; SELECT current_setting('memory_limit')"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SELECT 'SET memory_limit = 1', 'memory_limit' /* = */"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET /* /* */ */ memory_limit = '1GiB'"));
  for (const char* sql : {"/* a /* b */ select */ SET memory_limit = '9GB'", "SET /* /* ; */ ; */ memory_limit = '9GB'", "select 1 /* /* */ ; */; SET memory_limit = '9GB'", "select $$ /* $$; set max_memory = '1'"}) {
    CHECK(ChangesMemory(Dialect::kDuckDb, sql));
  }
  CHECK(ChangesMemory(Dialect::kDuckDb, "select 1 -- \r; SET memory_limit = '9GB'"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "from duckdb_settings(); set max_memory = '9GB'") && ChangesMemory(Dialect::kDuckDb, "set memory_limit = current_setting('memory_limit')"));
  for (const char* sql : {"set threads = 1; select current_setting('memory_limit'), current_setting('temp_directory')", "set threads = 1; select 1", "select 'memory_limit'", "select name as setting, 'offset' from duckdb_settings() where name = 'memory_limit'", "select value from duckdb_settings() where name = 'max_memory'"}) CHECK(!ChangesMemory(Dialect::kDuckDb, sql));
  CHECK(mcp::adbc::LastStatement("select 1 -- \r; select 2") == " select 2");
  CHECK(ChangesMemory(Dialect::kSqlite, "/* a /* b */ pragma hard_heap_limit = 1"));
  // SQLite ends such a comment at a line feed only. The text is not taken apart, so a harmless one is refused as well.
  CHECK(ChangesMemory(Dialect::kSqlite, "-- a\r'\npragma hard_heap_limit = 1") && ChangesMemory(Dialect::kSqlite, "select 'pragma hard_heap_limit = 1'"));
  CHECK(ChangesMemory(Dialect::kSqlite, "pragma 'hard_heap_limit' = 1"));
  CHECK(ChangesMemory(Dialect::kSqlite, "pragma 'main'.'soft_heap_limit'(1)"));
  CHECK(ChangesMemory(Dialect::kSqlite, "\xEF\xBB\xBFpragma\xEF\xBB\xBFhard_heap_limit = 1"));
  CHECK(ChangesMemory(Dialect::kSqlite, "EXPLAIN QUERY PLAN PRAGMA hard_heap_limit = 1"));
  CHECK(mcp::adbc::LastStatement("select 1; select /* /* */ ; */ 2") == " select /* /* */ ; */ 2");
  CHECK(!mcp::adbc::MayChangeData("--all of them\nselect 1") && !mcp::adbc::MayChangeData("--all\nwith n as (select 1) select * from n") && mcp::adbc::MayChangeData("--all\ndelete from t"));
  CHECK(mcp::adbc::MayChangeData("/* /* */ select */ delete from t") && mcp::adbc::MayChangeData("/* /* */ delete from t") && !mcp::adbc::MayChangeData("/* /* */ */ select 1"));
  CHECK(mcp::adbc::Mentions("/* /* */ ' */ attach 'x'", "attach") && mcp::adbc::Mentions("/* /* */ attach 'x'", "attach") && !mcp::adbc::Mentions("/* attach */ select 1", "attach"));
  CHECK(ChangesMemory(Dialect::kDuckDb, "SET -- to\n memory_limit = '1GiB'"));
  for (const char* sql : {"PRAGMA hard_heap_limit = 1", "select 1; PRAGMA main.\"soft_heap_limit\"(1)", "explain pragma [hard_heap_limit] /* to */ = 1"}) CHECK(ChangesMemory(Dialect::kSqlite, sql));
  for (const char* sql : {"PRAGMA hard_heap_limit", "PRAGMA table_info(t)", "select 'hard_heap_limit = 1'"}) CHECK(!ChangesMemory(Dialect::kSqlite, sql));
  CHECK(!ChangesMemory(Dialect::kPostgres, "SET memory_limit = '1GiB'"));
  using mcp::adbc::WithoutEnd;
  CHECK(WithoutEnd("select 1;") == "select 1" && WithoutEnd("select 1 ; ;\n -- done; or\n") == "select 1 " && WithoutEnd("select ';'") == "select ';'");
  CHECK(WithoutEnd("select E'a\\'; '") == "select E'a\\'; '" && WithoutEnd("select 1 -- one") == "select 1 -- one" && WithoutEnd("select 1; select 2") == "select 1; select 2");
  CHECK(WithoutEnd("select [a;b] from t /* a /* b */; -- done", {.brackets = true}) == "select [a;b] from t /* a /* b */");
  CHECK(WithoutEnd("select 1 /* a /* b */; */;") == "select 1 /* a /* b */; */");
  CHECK((mcp::adbc::CalledFunctions("select Archive (id), count(*), 'no(' from s.moved(1)") == std::vector<std::string>{"archive", "count", "moved"}));
  CHECK((mcp::adbc::CalledFunctions("(select s.\"Archive\" (id), `it's`(1) from \"t\")") == std::vector<std::string>{"archive", "it's"}) && mcp::adbc::CalledFunctions("\"(").empty());
}

/// A URI names a driver, never a library, and its parts reach the driver under the names that it knows.
void TestTargets() {
  using mcp::adbc::ResolveTarget;
  // What SQLite keeps in memory, and what only looks like it.
  for (const char* memory : {"sqlite://", "sqlite://:memory:", "sqlite://file::memory:", "sqlite://file::memory:?cache=shared", "sqlite://file:name?mode=memory",
                             "sqlite://file:/data/x.db?cache=shared&mode=memory", "sqlite://file:name?mode=memory#part",
                             // as SQLite reads escapes: %6d is an m, and a part ends at %00
                             "sqlite://file:out.db?mode=memory%00ignored", "sqlite://file::memory:%00tail", "sqlite://file:out.db?mode=%6demory", "sqlite://file:out.db?%6dode=memory",
                             "sqlite://file:%3amemory%3A", "sqlite://file:out.db?mode=rwc&mode=memory", "sqlite://file:out.db?vfs=memdb", "sqlite://file:out.db?vfs=unix&vfs=memdb", "sqlite://file:out.db?mode%00x=memory",
                             // without a path, SQLite makes a database for the connection and removes it at the end
                             "sqlite://file:", "sqlite://?cache=private", "sqlite://file:%00abc", "sqlite://file://localhost", "sqlite://file://", "sqlite://file:?mode=rwc"}) {
    CHECK(MUST(ResolveTarget(memory)).in_memory);
  }
  for (const char* file : {"sqlite:///data/x.db", "sqlite://file:/data/x.db", "sqlite://file:/data/x.db?notmode=memory", "sqlite://file:/data/x.db?x=mode=memory",
                           "sqlite://file:/data/x.db#mode=memory", "sqlite://file::memory:tail", "sqlite://file:/data/mode=memory", "sqlite://file:/data/x.db?mode=memoryx",
                           "sqlite://file:/data/x.db?mode=memory&mode=rwc", "sqlite://file:/data/x.db?mode=%00memory", "sqlite://file:/data/x.db?mode=memor%79%7a", "sqlite://file:/data/x.db?vfs=memdb&vfs=unix", "sqlite://file://localhost/data/x.db", "sqlite://file:///data/x.db"}) {
    CHECK(!MUST(ResolveTarget(file)).in_memory);
  }
  using Options = std::vector<std::pair<std::string, std::string>>;
  const auto loads = [](const char* uri, const char* driver, const Options& options) {
    const auto target = MUST(ResolveTarget(uri));
    if (target.drivers.empty() ? driver[0] != '\0' : target.drivers[0] != driver) return false;
    return target.options == options;
  };
  CHECK(loads("postgresql://u:p@h:5432/db?sslmode=require", "postgresql", {{"uri", "postgresql://u:p@h:5432/db?sslmode=require"}}));
  CHECK(loads("PostgreSQL://H/Db", "postgresql", {{"uri", "postgresql://H/Db"}}));
  CHECK(loads("mssql://h", "mssql", {{"uri", "mssql://h"}}) && loads("sqlserver://h", "mssql", {{"uri", "mssql://h"}}));
  CHECK(loads("mysql://h/db", "mysql", {{"uri", "mysql://h/db"}}) && loads("mariadb://h/db", "mysql", {{"uri", "mysql://h/db"}}));
  CHECK(loads("databricks://token:x@h:443/p", "databricks", {{"uri", "databricks://token:x@h:443/p"}}));
  CHECK(loads("snowflake://x", "", {{"uri", "snowflake://x"}}));  // whatever manifest has that name
  CHECK(loads("flightsql://h:1", "flightsql", {{"uri", "grpc+tcp://h:1"}}) && loads("flightsql+tls://h:1", "flightsql", {{"uri", "grpc+tls://h:1"}}));
  CHECK(loads("flightsql://u%40x:p%3Aw@h:1", "flightsql", {{"uri", "grpc+tcp://h:1"}, {"username", "u@x"}, {"password", "p:w"}}));
  CHECK(loads("sqlite:///a/b.db", "sqlite", {{"uri", "/a/b.db"}}) && loads("sqlite://", "sqlite", {{"uri", ":memory:"}}));
  CHECK(loads("sqlite:////a/b #1.db?mode=ro", "sqlite", {{"uri", "file:/a/b %231.db?mode=ro"}}) && loads("sqlite://b.db?mode=ro", "sqlite", {{"uri", "file:b.db?mode=ro"}}));
  CHECK(loads("duckdb://", "duckdb", {{"path", ":memory:"}}) && loads("duckdb:///no/such/a%20b.db?access_mode=read_only", "duckdb", {{"path", "/no/such/a b.db"}, {"access_mode", "read_only"}}));
  CHECK(MUST(ResolveTarget("duckdb:///no/./such//x.db")).file == "/no/such/x.db" && MUST(ResolveTarget("duckdb://")).file.empty());
  CHECK(MUST(ResolveTarget("duckdb://no_such.db")).file == (std::filesystem::current_path() / "no_such.db").string());  // the same before the file is made and after
  CHECK(loads("duckdb://md:sales", "duckdb", {{"path", "md:sales"}}));  // which an extension opens
  for (const char* memory : {"duckdb://", "duckdb://:memory:", "duckdb://:memory:x", "sqlite://", "sqlite://:memory:", "sqlite://file::memory:?cache=shared",
                             "sqlite://x?mode=memory"}) {
    CHECK(MUST(ResolveTarget(memory)).in_memory);
  }
  for (const char* kept : {"duckdb:///x", "sqlite:///x", "postgresql://h", "profile://x"}) CHECK(!MUST(ResolveTarget(kept)).in_memory);
  CHECK(MUST(ResolveTarget("Profile://ware-house_1")).profile == "profile://ware-house_1");
  using mcp::adbc::MajorVersion;
  CHECK(MajorVersion("v1.5.6") == 1 && MajorVersion("v2.0.1") == 2 && MajorVersion("2.1.0-dev21") == 2 && MajorVersion("v10.0") == 10 && MajorVersion("") == -1 && MajorVersion("main") == -1);
  for (const char* wrong : {"", "x", "://x", "/lib/evil.so://x", "a b://x", "profile://", "profile://a.b", "profile://../x", "profile://a/b", "duckdb:///x?threads=2"}) CHECK(!ResolveTarget(wrong).ok());
}

/// Rows that are added to a table are matched with its columns by name, and get their types or are refused.
void TestFitting() {
  using mcp::adbc::Dialect;
  using mcp::adbc::IngestStreamAdapter;
  const auto column = [](const char* name, std::shared_ptr<arrow::DataType> type, const char* postgres = "") {
    return arrow::field(name, std::move(type), true, arrow::key_value_metadata({{"POSTGRESQL:type", postgres}}));
  };
  const auto rows = arrow::schema({arrow::field("B", arrow::float64()), arrow::field("a", arrow::int32())});
  const auto day = arrow::timestamp(arrow::TimeUnit::MICRO);
  const auto fit = [&](const arrow::FieldVector& table, Dialect dialect) -> std::string {
    auto plan = MUST(IngestStreamAdapter::MakePlan(*rows, {}, dialect, false));
    const auto fits = IngestStreamAdapter::FitInto(*arrow::schema(table), dialect, &plan);
    return fits.ok() ? plan.schema->ToString(false) + " from " + std::to_string(plan.columns[0]) + (plan.partial ? ", partial" : "") : fits.message();
  };
  const arrow::FieldVector table = {column("a", arrow::int64(), "int8"), column("b", arrow::int64(), "int8")};
  CHECK(fit(table, Dialect::kDuckDb) == "a: int64\nB: int64 from 1");  // the names in any letter case, and 0.5 is not to become 0
  CHECK(fit(table, Dialect::kPostgres).starts_with("The table has no column named 'B'. It has: a, b"));
  CHECK(fit({column("B", arrow::int64(), "int8"), column("a", arrow::int64(), "int8"), column("c", arrow::int64(), "int8")}, Dialect::kPostgres) == "B: int64\na: int64 from 0");
  CHECK(fit({column("a", arrow::int64()), column("b", arrow::int64()), column("c", arrow::int64())}, Dialect::kMySql) == "a: int64\nB: int64 from 1, partial");
  CHECK(fit({column("a", arrow::int64()), column("c", arrow::int64())}, Dialect::kOther) == "B: double\na: int32 from 0");  // not known well enough to judge

  // DuckDB would convert all of these itself, and round. A layout that it is given as it is does not change that.
  using mcp::adbc::detail::TypeForOthers;
  const auto other = [](std::shared_ptr<arrow::DataType> from, std::shared_ptr<arrow::DataType> to) {
    const auto type = TypeForOthers(from, to);
    return type == nullptr ? std::string("no") : type->ToString();
  };
  CHECK(other(arrow::utf8_view(), arrow::int64()) == "int64" && other(arrow::dictionary(arrow::int32(), arrow::float64()), arrow::decimal128(10, 2)) == "decimal128(10, 2)");
  CHECK(other(arrow::list(arrow::float64()), arrow::list(arrow::int32())) == "list<item: int32>");
  CHECK(other(arrow::list(arrow::list(day)), arrow::list(arrow::list(arrow::date32()))) == "list<item: list<item: date32[day]>>");
  CHECK(other(arrow::list(arrow::boolean()), arrow::list(arrow::date32())) == "no" && other(day, arrow::int64()) == "no" && other(arrow::boolean(), arrow::int32()) == "bool");
  for (const auto& as_it_is : {arrow::utf8_view(), arrow::dictionary(arrow::int32(), arrow::utf8()), arrow::list(arrow::utf8_view())}) CHECK(TypeForOthers(as_it_is, as_it_is) == as_it_is);
  CHECK(other(arrow::timestamp(arrow::TimeUnit::NANO, "UTC"), day) == "timestamp[us, tz=UTC]" && other(arrow::struct_({}), arrow::struct_({})) == "struct<>");

  using mcp::adbc::detail::TypeForPostgres;
  const auto given = [](std::shared_ptr<arrow::DataType> from, const char* name, std::shared_ptr<arrow::DataType> to, int modifier = -1) {
    const auto type = TypeForPostgres(from, name, modifier, *to);
    return type == nullptr ? std::string("no") : type->ToString();
  };
  CHECK(given(arrow::int32(), "int8", arrow::int64()) == "int64" && given(arrow::float64(), "int8", arrow::int64()) == "int64" && given(arrow::timestamp(arrow::TimeUnit::MICRO), "int8", arrow::int64()) == "no");
  CHECK(given(arrow::float64(), "numeric", arrow::utf8()) == "decimal256(76, 38)" && given(arrow::decimal128(5, 2), "numeric", arrow::utf8()) == "decimal128(5, 2)");
  CHECK(given(arrow::float64(), "numeric", arrow::utf8(), 655366) == "decimal128(10, 2)" && given(arrow::date32(), "numeric", arrow::utf8()) == "no");
  CHECK(given(arrow::utf8(), "uuid", arrow::fixed_size_binary(16)) == "extension<arrow.uuid>" && given(arrow::fixed_size_binary(16), "uuid", arrow::fixed_size_binary(16)) == "fixed_size_binary[16]");
  CHECK(given(arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"), "date", arrow::date32()) == "no" && given(arrow::date64(), "date", arrow::date32()) == "date32[day]");
  CHECK(given(arrow::timestamp(arrow::TimeUnit::NANO), "timestamp", arrow::timestamp(arrow::TimeUnit::MICRO)) == "timestamp[us]");
  CHECK(given(arrow::utf8(), "mood", arrow::utf8()) == "string" && given(arrow::float64(), "posint", arrow::int32()) == "int32" && given(arrow::utf8(), "pair", arrow::struct_({})) == "no");
  CHECK(given(arrow::list(arrow::int64()), "_int4", arrow::list(arrow::int32())) == "list<item: int32>" && given(arrow::list(arrow::boolean()), "_int4", arrow::list(arrow::int32())) == "no");
  CHECK(given(arrow::int64(), "money", arrow::int64()) == "no" && given(arrow::utf8(), "unnamed<oid:16395>", arrow::binary()) == "string");
  CHECK(given(arrow::float64(), "", arrow::int64()) == "int64" && given(arrow::utf8(), "", arrow::utf8()) == "string");  // neither the driver nor the catalog has said

  // numeric(p, s) as PostgreSQL keeps it: 655366 is (10, 2), and a negative scale is possible.
  const auto numeric = [](const char* modifier, Dialect dialect) {
    const auto type = mcp::adbc::detail::NumericType(*arrow::field("x", arrow::utf8(), true, arrow::key_value_metadata({{"ADBC:postgresql:typname", "numeric"}, {"POSTGRESQL:typmod", modifier}})), dialect);
    return type == nullptr ? std::string("text") : type->ToString();
  };
  CHECK(numeric("655366", Dialect::kDuckDb) == "decimal128(10, 2)" && numeric("133122", Dialect::kPostgres) == "decimal128(2, -2)");
  // What only PostgreSQL has stays text elsewhere: a scale below zero, and one above the precision (196617 is (3, 5)).
  CHECK(numeric("133122", Dialect::kDuckDb) == "text" && numeric("196617", Dialect::kDuckDb) == "text" && numeric("196617", Dialect::kPostgres) == "decimal128(3, 5)");
  // A file can declare no digits at all (4 to 65539), which PostgreSQL cannot. That is a numeric without limits, and no decimal of no digits.
  CHECK(numeric("4", Dialect::kDuckDb) == "text" && numeric("65539", Dialect::kDuckDb) == "text" && numeric("4", Dialect::kPostgres) == "decimal256(76, 38)");
  CHECK(numeric("-1", Dialect::kDuckDb) == "text" && numeric("-1", Dialect::kPostgres) == "decimal256(76, 38)" && numeric("655366", Dialect::kSqlite) == "text");
  CHECK(numeric("3276804", Dialect::kPostgres) == "decimal256(50, 0)" && numeric("3276804", Dialect::kDuckDb) == "text");
}

/// A value that is converted for a table is the same value there, or the load fails.
void TestConversions() {
  using arrow::TimeUnit;
  const auto day = arrow::timestamp(TimeUnit::MICRO);
  const auto becomes = [](const std::shared_ptr<arrow::DataType>& from, const char* value, const std::shared_ptr<arrow::DataType>& to) -> std::string {
    const auto array = Json(from, ("[" + std::string(value) + ", null]").c_str());
    CHECK(mcp::adbc::detail::Convertible(*from, *to) || to->id() == arrow::Type::EXTENSION || arrow::is_list_like(to->id()));
    const auto made = mcp::adbc::detail::ConvertTo(array, to, arrow::default_memory_pool());
    if (!made.ok()) return "no";
    CHECK((*made)->type()->Equals(*to) && (*made)->ValidateFull().ok() && (*made)->IsNull(1));
    return MUST((*made)->GetScalar(0))->ToString();
  };
  const auto money = arrow::decimal128(10, 2);
  CHECK(becomes(arrow::float64(), "12.5", money) == "12.50" && becomes(arrow::float64(), "0.1", arrow::decimal256(76, 38)).starts_with("0.1000"));
  CHECK(becomes(arrow::float64(), "30.555", money) == "no" && becomes(arrow::float64(), "1e20", money) == "no" && becomes(arrow::float32(), "0.1", money) == "0.10");
  CHECK(becomes(arrow::int64(), "5", money) == "5.00" && becomes(arrow::int64(), "123456789", money) == "no" && becomes(arrow::utf8(), "\"1.2399\"", money) == "no");
  CHECK(becomes(arrow::decimal128(12, 4), "\"1.2300\"", money) == "1.23" && becomes(arrow::decimal128(12, 4), "\"1.2399\"", money) == "no");
  CHECK(becomes(arrow::utf8(), "\"30.5\"", arrow::int64()) == "no" && becomes(arrow::utf8(), "\"30\"", arrow::int64()) == "30" && becomes(arrow::float64(), "30.5", arrow::int64()) == "no");
  CHECK(becomes(arrow::int64(), "1", arrow::boolean()) == "true" && becomes(arrow::int64(), "2", arrow::boolean()) == "no");
  CHECK(becomes(day, "\"2024-05-01\"", arrow::date32()) == "2024-05-01" && becomes(day, "\"2024-05-01 00:00:01\"", arrow::date32()) == "no");
  CHECK(becomes(day, "\"2024-05-01 10:00:00.5\"", arrow::timestamp(TimeUnit::SECOND)) == "no" && becomes(day, "\"2024-05-01 10:00:00\"", arrow::timestamp(TimeUnit::SECOND)) == "2024-05-01 10:00:00");
  CHECK(becomes(arrow::utf8(), "\"08:30:00.25\"", arrow::time64(TimeUnit::MICRO)) == "08:30:00.250000" && becomes(arrow::utf8(), "\"08:30:00.25\"", arrow::time32(TimeUnit::SECOND)) == "no");
  CHECK(becomes(arrow::utf8(), "\"25:00\"", arrow::time32(TimeUnit::SECOND)) == "no" && becomes(arrow::large_utf8(), "\"08:30:00\"", arrow::time32(TimeUnit::SECOND)) == "08:30:00");
  CHECK(becomes(arrow::list(arrow::float64()), "[0.5, null]", arrow::list(money)) == "list<item: decimal128(10, 2)>[0.50, null]" &&
        becomes(arrow::list(arrow::float64()), "[0.555]", arrow::list(money)) == "no");
  // Of a slice only its own items count.
  const auto lists = Json(arrow::large_list(arrow::float64()), "[[0.555], [0.5], [], null, [0.25, 1], [0.555]]");
  const auto cut = MUST(mcp::adbc::detail::ConvertTo(lists->Slice(1, 4), arrow::list(money), arrow::default_memory_pool()));
  CHECK(cut->ValidateFull().ok() && cut->Equals(*Json(arrow::list(money), R"([["0.50"], [], null, ["0.25", "1.00"]])")));
  // A cast knows few layouts, and DuckDB gets most of them as they are.
  const auto coded = MUST(arrow::compute::DictionaryEncode(Json(arrow::utf8(), R"(["30", null, "31"])"))).make_array();
  CHECK(MUST(mcp::adbc::detail::ConvertTo(coded, arrow::int64(), arrow::default_memory_pool()))->Equals(*Json(arrow::int64(), "[30, null, 31]")));
  const auto uuid = arrow::extension::uuid();
  for (const char* text : {"\"6BA7B810-9dad-11d1-80b4-00c04fd430c8\"", "\"6ba7b8109dad11d180b400c04fd430c8\""}) {
    const auto made = MUST(mcp::adbc::detail::ConvertTo(Json(arrow::utf8(), ("[" + std::string(text) + "]").c_str()), uuid, arrow::default_memory_pool()));
    CHECK(static_cast<const arrow::FixedSizeBinaryArray&>(*static_cast<const arrow::ExtensionArray&>(*made).storage()).GetView(0) == std::string_view("\x6b\xa7\xb8\x10\x9d\xad\x11\xd1\x80\xb4\x00\xc0\x4f\xd4\x30\xc8", 16));
  }
  // A text that is missing among others is a UUID that is missing.
  const auto some = MUST(mcp::adbc::detail::ConvertTo(Json(arrow::utf8(), R"([null, "6ba7b810-9dad-11d1-80b4-00c04fd430c8", null])"), uuid, arrow::default_memory_pool()));
  CHECK(some->ValidateFull().ok() && some->null_count() == 2 && some->IsValid(1) && some->type()->Equals(*uuid));
  CHECK(becomes(arrow::utf8(), "\"6ba7b810-9dad-11d1-80b4\"", uuid) == "no" && becomes(arrow::utf8(), "\"6ba7b810-9dad-11d1-80b4-00c04fd430cx\"", uuid) == "no");

  // Digits of a second that a column does not keep.
  const auto fits = [&](const char* value, int digits) { return mcp::adbc::detail::CheckDigits(*Json(day, ("[null, \"" + std::string(value) + "\"]").c_str()), digits).ok(); };
  CHECK(fits("2024-05-01 23:59:59.9", 1) && !fits("2024-05-01 23:59:59.95", 1) && fits("2024-05-01 23:59:59", 0) && !fits("1969-12-31 23:59:59.5", 0) && fits("2024-05-01 23:59:59.999999", -1));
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
  TestPortable();
  TestSameType();
  TestPlan();
  TestSharedCursor();
  TestStatements();
  TestTargets();
  TestFitting();
  TestConversions();
  TestWhatIsTrusted();
  if (g_failures != 0) {
    std::fprintf(stderr, "adbc_ingest: %d check(s) failed\n", g_failures);
    return 1;
  }
  std::puts("adbc_ingest: all checks passed");
  return 0;
}
