// Tests for jsonld_arrow.hpp that need no server: JSON text, URI templates, contexts and both layouts.

#include "jsonld_arrow.hpp"

#include <arrow/extension/bool8.h>
#include <arrow/extension/uuid.h>
#include <arrow/json/from_string.h>

#include <cstdio>
#include <string>

using namespace mcp::jsonld_arrow;  // NOLINT
using arrow::json::ArrayFromJSONString;

namespace {

int failures = 0;

void Expect(bool ok, const char* expression, const char* file, int line, const std::string& detail = {}) {
  if (ok) return;
  ++failures;
  std::fprintf(stderr, "%s:%d: %s%s%s\n", file, line, expression, detail.empty() ? "" : "\n    ", detail.c_str());
}

#define CHECK(expression) Expect(static_cast<bool>(expression), #expression, __FILE__, __LINE__)
#define CHECK_EQ(actual, expected)                                                                             \
  do {                                                                                                         \
    const std::string a_(actual), e_(expected);                                                                \
    Expect(a_ == e_, #actual " == " #expected, __FILE__, __LINE__, "got      " + a_ + "\n    expected " + e_); \
  } while (false)

std::shared_ptr<arrow::Array> Array(const std::shared_ptr<arrow::DataType>& type, const std::string& json) {
  return ArrayFromJSONString(type, json).ValueOrDie();
}

std::string Expand(const char* text, std::initializer_list<std::string_view> values) {
  const auto parsed = Rfc6570Template::Parse(text).ValueOrDie();
  std::string out;
  parsed.ExpandIndexed(std::vector<std::string_view>(values), out);
  return out;
}

void TestJsonText() {
  FastJsonWriter w;
  w.WriteJsonString(std::string_view("a\"b\\c\n\t\b\f\x01\x7f\xc3\xa9\xff", 14));
  CHECK_EQ(w.Finish(), "\"a\\\"b\\\\c\\n\\t\\b\\f\\u0001\x7f\xc3\xa9\xef\xbf\xbd\"");

  FastJsonWriter numbers;
  numbers.WriteDouble(0.1);
  numbers.WriteByte(' ');
  numbers.WriteDouble(std::nan(""));
  numbers.WriteByte(' ');
  numbers.WriteInt64(-42);
  CHECK_EQ(numbers.Finish(), "0.1 null -42");

  // A double reads back as the same double. A large one is no integer to a reader, which may have no room for its digits.
  const auto written = [](double value) {
    FastJsonWriter number;
    number.WriteDouble(value);
    return number.Finish();
  };
  CHECK_EQ(written(3) + " " + written(-9007199254740992.0) + " " + written(9007199254740994.0), "3 -9007199254740992 9.007199254740994e+15");
  CHECK_EQ(written(1.2345678901234568e20) + " " + written(-1e22), "1.2345678901234568e+20 -1e+22");
  simdjson::dom::parser parser;
  for (double value = 1.2345678901234567e-300; value < 1e300; value *= 7.3) {
    const simdjson::padded_string text(written(value));
    simdjson::dom::element read;
    CHECK(parser.parse(text).get(read) == simdjson::SUCCESS && double(read) == value && (value <= 9007199254740992.0 || read.is_double()));
  }

  // Integers a JSON reader would round are written as text.
  FastJsonWriter cell;
  CHECK(WriteJsonValue(*Array(arrow::int64(), "[9007199254740993]"), 0, cell).ok());
  CHECK_EQ(cell.Finish(), "\"9007199254740993\"");
}

/// Row `i` of an array as JSON, or the error.
std::string Json(const arrow::Array& array, int64_t i = 0, const JsonValueOptions& options = {}) {
  FastJsonWriter w;
  const auto status = WriteJsonValue(array, i, w, options);
  return status.ok() ? w.Finish() : status.CodeAsString();
}

/// Every row of an array as JSON.
std::string AllJson(const arrow::Array& array) {
  std::string out;
  for (int64_t i = 0; i < array.length(); ++i) out += (i == 0 ? "" : " ") + Json(array, i);
  return out;
}

void TestValues() {
  using arrow::field;
  // Decimals are digits, never an exponent.
  CHECK_EQ(AllJson(*Array(arrow::decimal128(20, 10), R"(["0.0000000001", "-0.0000001500", "0.0000000000", "123.4500000000", null])")),
           R"("0.0000000001" "-0.0000001500" "0.0000000000" "123.4500000000" null)");
  CHECK_EQ(detail::PlainDecimal("12", -2), "1200");
  CHECK_EQ(detail::PlainDecimal("0", -2), "0");
  CHECK_EQ(detail::PlainDecimal("-999", -2), "-99900");
  CHECK_EQ(detail::PlainDecimal("5", 1), "0.5");
  CHECK_EQ(detail::PlainDecimal("-5", 3), "-0.005");
  CHECK_EQ(detail::PlainDecimal("12345", 5), "0.12345");
  CHECK_EQ(detail::PlainDecimal("123456", 5), "1.23456");
  CHECK_EQ(AllJson(*Array(arrow::decimal256(50, 2), R"(["0.01", "-999999999999999999999999999999999999999999999999.99"])")),
           R"("0.01" "-999999999999999999999999999999999999999999999999.99")");
  CHECK_EQ(AllJson(*Array(arrow::decimal32(7, 2), R"(["-0.05"])")) + AllJson(*Array(arrow::decimal64(12, 2), R"(["9999999999.99"])")), R"("-0.05""9999999999.99")");
  // A scale is any number, and is not written out when it is absurd.
  const auto absurd = Array(arrow::int64(), "[7, 0]")->data()->Copy();
  absurd->type = arrow::decimal128(5, 2'000'000'000);
  absurd->length = 1;
  CHECK(Json(*arrow::MakeArray(absurd)).size() < 60);

  // A length of time carries its unit.
  CHECK_EQ(AllJson(*Array(arrow::duration(arrow::TimeUnit::SECOND), "[86400, -1, 0]")), R"("PT86400S" "-PT1S" "PT0S")");
  CHECK_EQ(AllJson(*Array(arrow::duration(arrow::TimeUnit::MILLI), "[1500, -1]")), R"("PT1.500S" "-PT0.001S")");
  CHECK_EQ(AllJson(*Array(arrow::duration(arrow::TimeUnit::NANO), "[1500000001]")), R"("PT1.500000001S")");

  // A date is a date in any year, also where Arrow has no text for it.
  CHECK_EQ(AllJson(*Array(arrow::date32(), "[11248737, 11248738, -2147483648, 2147483647]")), R"("32767-12-31" "32768-01-01" "-5877641-06-23" "5881580-07-11")");
  CHECK_EQ(AllJson(*Array(arrow::date64(), "[971890963200000, -86400000, -8640000000000000]")), R"("32768-01-01" "1969-12-31" "-271821-04-20")");
  CHECK_EQ(AllJson(*Array(arrow::timestamp(arrow::TimeUnit::SECOND), "[0, 4611686018427387904]")), R"("1970-01-01T00:00:00" "146138514283-06-19T07:45:04")");
  CHECK_EQ(AllJson(*Array(arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"), "[-9223372036854775808, 9223372036854775807]")), R"("-290308-12-21T19:59:05.224192Z" "294247-01-10T04:00:54.775807Z")");

  // UUIDs and one-byte booleans are not what they are stored as.
  const auto uuids = arrow::ExtensionType::WrapArray(arrow::extension::uuid(), Array(arrow::fixed_size_binary(16), R"(["0123456789abcdef", null])"));
  CHECK_EQ(AllJson(*uuids), R"("30313233-3435-3637-3839-616263646566" null)");
  CHECK_EQ(AllJson(*arrow::ExtensionType::WrapArray(arrow::extension::bool8(), Array(arrow::int8(), "[1, 0, null, -1]"))), "true false null true");

  // Dictionaries, runs and unions are written as the value they stand for, also inside one another and in slices.
  const auto words = arrow::dictionary(arrow::int8(), arrow::utf8());
  CHECK_EQ(AllJson(*arrow::DictionaryArray::FromArrays(words, Array(arrow::int8(), "[1, 0, null, 2]"), Array(arrow::utf8(), R"(["a", "b", null])")).ValueOrDie()),
           R"("b" "a" null null)");
  for (const auto& ends : {arrow::int16(), arrow::int32(), arrow::int64()}) {
    const auto runs = arrow::RunEndEncodedArray::Make(6, Array(ends, "[2, 3, 6]"), Array(arrow::utf8(), R"(["tea", null, "x\"y"])")).ValueOrDie();
    CHECK_EQ(AllJson(*runs), R"("tea" "tea" null "x\"y" "x\"y" "x\"y")");
    CHECK_EQ(AllJson(*runs->Slice(1, 3)), R"("tea" null "x\"y")");
    const auto listed = arrow::ListArray::FromArrays(*Array(arrow::int32(), "[0, 4, 6]"), *runs).ValueOrDie();
    CHECK_EQ(AllJson(*listed), R"(["tea","tea",null,"x\"y"] ["x\"y","x\"y"])");
  }
  const std::vector<std::string> member_names = {"i", "s"};
  const arrow::ArrayVector members = {Array(arrow::int64(), "[5, null, 7]"), Array(arrow::utf8(), R"(["u", "v", "w"])")};
  const auto dense = arrow::DenseUnionArray::Make(*Array(arrow::int8(), "[0, 1, 0, 0, 1]"), *Array(arrow::int32(), "[0, 1, 1, 2, 0]"), members, member_names).ValueOrDie();
  CHECK_EQ(AllJson(*dense), R"(5 "v" null 7 "u")");
  CHECK_EQ(AllJson(*dense->Slice(1, 3)), R"("v" null 7)");
  const auto sparse = arrow::SparseUnionArray::Make(*Array(arrow::int8(), "[0, 1, 0]"), members, member_names).ValueOrDie();
  CHECK_EQ(AllJson(*sparse), R"(5 "v" 7)");
  CHECK_EQ(AllJson(*sparse->Slice(1)), R"("v" 7)");

  // No member of an object hides another one.
  const auto twice = arrow::StructArray::Make({Array(arrow::int8(), "[1]"), Array(arrow::int8(), "[2]"), Array(arrow::int8(), "[3]")},
                                              arrow::FieldVector{field("k", arrow::int8()), field("k", arrow::int8()), field("k_2", arrow::int8())})
                         .ValueOrDie();
  CHECK_EQ(Json(*twice), R"({"k":1,"k_3":2,"k_2":3})");
  CHECK_EQ(AllJson(*Array(arrow::map(arrow::utf8(), arrow::int8()), R"([[["a", 1], ["b", 2]], [["a", 1], ["a", 2]], [], null])")),
           R"({"a":1,"b":2} [{"key":"a","value":1},{"key":"a","value":2}] {} null)");
  CHECK_EQ(Json(*Array(arrow::map(arrow::int8(), arrow::utf8()), R"([[[1, "a"]]])")), R"([{"key":1,"value":"a"}])");
  CHECK_EQ(Json(*Array(arrow::map(arrow::utf8_view(), arrow::int8()), R"([[["a", 1]]])")), R"({"a":1})");

  // Nothing Arrow reads is nested too deep to be written, unless a limit is asked for.
  auto deep = Array(arrow::int8(), "[7]");
  for (int i = 0; i < 64; ++i) deep = arrow::ListArray::FromArrays(*Array(arrow::int32(), "[0, 1]"), *deep).ValueOrDie();
  CHECK_EQ(Json(*deep), std::string(64, '[') + "7" + std::string(64, ']'));
  JsonValueOptions shallow;
  shallow.max_depth = 2;
  CHECK_EQ(Json(*deep, 0, shallow), R"([[["..."]]])");

  // Bytes are encoded as far as they are written.
  JsonValueOptions brief;
  brief.max_string_bytes = 10;
  CHECK_EQ(Json(*Array(arrow::binary(), R"(["abcdefghijklmnopqrstuvwxyz"])"), 0, brief), R"("YWJjZGVmZ2...")");
  CHECK_EQ(Json(*Array(arrow::binary(), R"(["abcdef"])"), 0, brief), R"("YWJjZGVm")");
}

void TestBudget() {
  // A list of a trillion nulls takes no memory at all in Arrow. Writing it stops at the limit, not after it.
  const auto type = arrow::large_list(arrow::null());
  auto offsets = Array(arrow::int64(), "[0, 1099511627776]");
  const auto bomb = arrow::MakeArray(arrow::ArrayData::Make(type, 1, {nullptr, offsets->data()->buffers[1]}, {arrow::ArrayData::Make(arrow::null(), int64_t{1} << 40, {nullptr}, int64_t{1} << 40)}));
  JsonValueOptions bounded;
  bounded.max_bytes = 1000;
  FastJsonWriter w;
  CHECK(WriteJsonValue(*bomb, 0, w, bounded).IsCapacityError() && w.size() < 1100);
  FastJsonWriter in_row;
  const auto row = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::int8()), arrow::field("bomb", type)}), 1, {Array(arrow::int8(), "[1]"), bomb});
  CHECK(WriteJsonRow(*row, 0, {"id", "bomb"}, in_row, bounded).IsCapacityError() && in_row.size() < 1100);
  bounded.max_list_items = 16;
  CHECK_EQ(Json(*bomb, 0, bounded), R"("[1099511627776 items]")");
  // A map says how many entries it has when they are too many to write, as a list does.
  bounded.max_list_items = 2;
  const auto maps = Array(arrow::map(arrow::utf8(), arrow::int8()), R"([[["a", 1], ["b", 2], ["c", 3]], [["a", 1], ["b", 2]]])");
  CHECK_EQ(Json(*maps, 0, bounded) + " " + Json(*maps, 1, bounded), R"("{3 entries}" {"a":1,"b":2})");
  DecodeOptions document;
  document.max_bytes = 5000;
  CHECK(DecodeFramedEntities(*row->schema(), {row}, document).status().IsCapacityError());

  // An IRI-coerced binary is encoded only within the document budget during validation too.
  arrow::BinaryBuilder bytes;
  CHECK(bytes.AppendNull().ok());
  CHECK(bytes.Append(std::string(1 << 20, 'x')).ok());
  std::shared_ptr<arrow::Array> binary;
  CHECK(bytes.Finish(&binary).ok());
  const auto context = arrow::key_value_metadata({"jsonld:context"}, {R"({"@vocab":"urn:x:","data":{"@type":"@id"}})"});
  const auto binary_schema = arrow::schema({arrow::field("data", arrow::binary())}, context);
  const auto binary_batch = arrow::RecordBatch::Make(binary_schema, 2, {binary});
  DecodeReport binary_report;
  document.max_bytes = 200;
  CHECK(DecodeFramedEntities(*binary_schema, {binary_batch}, document, &binary_report).ok() && binary_report.rows == 1 && binary_report.cut_by_size);
  CHECK(DecodeFramedEntities(*binary_schema, {binary_batch->Slice(1)}, document).status().IsCapacityError());

  // Every item of an @id list is written, so repeated dictionary values count repeatedly against validation work.
  const auto dictionary_type = arrow::dictionary(arrow::int8(), arrow::utf8());
  const auto dictionary_values = Array(arrow::utf8(), R"(["urn:x:)" + std::string(116, 'x') + R"(", "not-an-iri"])");
  const auto dictionary_items =
      arrow::DictionaryArray::FromArrays(dictionary_type, Array(arrow::int8(), "[0, 0, 1]"), dictionary_values).ValueOrDie();
  const auto list = arrow::ListArray::FromArrays(*Array(arrow::int32(), "[0, 3]"), *dictionary_items).ValueOrDie();
  const auto list_schema = arrow::schema({arrow::field("data", list->type())}, context);
  const auto list_batch = arrow::RecordBatch::Make(list_schema, 1, {list});
  document.max_bytes = 250;
  CHECK(DecodeFramedEntities(*list_schema, {list_batch}, document).status().IsCapacityError());
  document.max_bytes = 1000;
  CHECK(DecodeFramedEntities(*list_schema, {list_batch}, document).status().IsInvalid());
  const auto valid_list = arrow::ListArray::FromArrays(*Array(arrow::int32(), "[0, 2]"), *dictionary_items).ValueOrDie();
  const auto valid_batch = arrow::RecordBatch::Make(list_schema, 1, {valid_list});
  const std::string valid = DecodeFramedEntities(*list_schema, {valid_batch}, document).ValueOrDie();
  document.max_bytes = valid.size();
  CHECK_EQ(DecodeFramedEntities(*list_schema, {valid_batch}, document).ValueOrDie(), valid);
  --document.max_bytes;
  CHECK(DecodeFramedEntities(*list_schema, {valid_batch}, document).status().IsCapacityError());

  // What was in the writer before counts, and exactly the limit is still within it.
  const auto text = Array(arrow::utf8(), R"(["12345678"])");
  for (const size_t limit : {size_t{12}, size_t{13}, size_t{14}}) {
    FastJsonWriter held;
    held.WriteRaw("abcd");
    bounded = {};
    bounded.max_bytes = limit;
    const auto record = arrow::RecordBatch::Make(arrow::schema({arrow::field("", arrow::utf8())}), 1, {text});
    CHECK(WriteJsonRow(*record, 0, {""}, held, bounded).ok() == false);
  }
  const auto record = arrow::RecordBatch::Make(arrow::schema({arrow::field("t", arrow::utf8())}), 1, {text});
  bounded.max_bytes = std::string(R"({"t":"12345678"})").size();
  FastJsonWriter exact;
  CHECK(WriteJsonRow(*record, 0, {"t"}, exact, bounded).ok());
  bounded.max_bytes -= 1;
  FastJsonWriter over;
  CHECK(WriteJsonRow(*record, 0, {"t"}, over, bounded).IsCapacityError());
}

void TestNames() {
  const auto unique = [](std::initializer_list<const char*> names) {
    arrow::FieldVector fields;
    for (const char* name : names) fields.push_back(arrow::field(name, arrow::int8()));
    std::string out;
    for (const auto& name : UniqueFieldNames(fields)) out += (out.empty() ? "" : ",") + name;
    return out;
  };
  CHECK_EQ(unique({"id", "id", "id"}), "id,id_2,id_3");
  CHECK_EQ(unique({"id", "id_2", "id"}), "id,id_2,id_3");
  CHECK_EQ(unique({"id", "id", "id_2"}), "id,id_3,id_2");  // the third column keeps its name, and the second does not get it
  CHECK_EQ(unique({"id_2", "id", "id", "id_3", "id"}), "id_2,id,id_4,id_3,id_5");
  CHECK_EQ(unique({"a", "b"}), "a,b");
}

void TestTemplateExpansion() {
  // The examples of RFC 6570, sections 1.2 and 3.2.
  CHECK_EQ(Expand("{var}", {"value"}), "value");
  CHECK_EQ(Expand("{hello}", {"Hello World!"}), "Hello%20World%21");
  CHECK_EQ(Expand("{+hello}", {"Hello World!"}), "Hello%20World!");
  CHECK_EQ(Expand("{+path}/here", {"/foo/bar"}), "/foo/bar/here");
  CHECK_EQ(Expand("here?ref={+path}", {"/foo/bar"}), "here?ref=/foo/bar");
  CHECK_EQ(Expand("X{#var}", {"value"}), "X#value");
  CHECK_EQ(Expand("X{#hello}", {"Hello World!"}), "X#Hello%20World!");
  CHECK_EQ(Expand("map?{x,y}", {"1024", "768"}), "map?1024,768");
  CHECK_EQ(Expand("{+x,hello,y}", {"1024", "Hello World!", "768"}), "1024,Hello%20World!,768");
  CHECK_EQ(Expand("{half}", {"50%"}), "50%25");
  CHECK_EQ(Expand("{+half}", {"50%25"}), "50%25");  // an escape that is already there is kept
  CHECK_EQ(Expand("{v}", {"caf\xc3\xa9"}), "caf%C3%A9");
  CHECK_EQ(Expand("{a}-{a}", {"x"}), "x-x");

  CHECK(!Rfc6570Template::Parse("{open").ok());
  CHECK(!Rfc6570Template::Parse("close}").ok());
  CHECK(!Rfc6570Template::Parse("{}").ok());
  CHECK(!Rfc6570Template::Parse("{/path}").ok());
  CHECK(!Rfc6570Template::Parse("{var:3}").ok());
  CHECK(!Rfc6570Template::Parse("{list*}").ok());
  CHECK(!Rfc6570Template::Parse("").ok());
  // Names (section 2.3). What is not a letter, a digit or "_" is percent-encoded, and stands for the character.
  for (const char* wrong : {"{a..b}", "{.a}", "{a.}", "{a b}", "{a-b}", "{a%2}", "{a,}", "{,a}", "{caf\xc3\xa9}"}) CHECK(!Rfc6570Template::Parse(wrong).ok());
  const auto named = Rfc6570Template::Parse("{first%20name,user%2Did,a.b_1}/{first%20name}").ValueOrDie();
  CHECK((named.variables() == std::vector<std::string>{"first name", "user-id", "a.b_1"}));
  // Text beyond ASCII is written one way, wherever in the template it comes from (section 3.1).
  CHECK_EQ(Expand("https://example.org/caf\xc3\xa9/{v}", {"caf\xc3\xa9"}), "https://example.org/caf%C3%A9/caf%C3%A9");
  // A template comes from the metadata of a file. Its size is bounded, and so is the time it takes.
  std::string many;
  for (int i = 0; i < 100000; ++i) many += "{v" + std::to_string(i) + "}";
  CHECK(!Rfc6570Template::Parse(many).ok());
  many = "{v0";
  for (int i = 1; i < 100000; ++i) many += ",v" + std::to_string(i);
  CHECK(Rfc6570Template::Parse(many + "}").ValueOrDie().variables().size() == 100000);
  // What stands outside the expressions goes into every IRI as it is, so it must be fit for one.
  for (const char* unfit : {"a b/{x}", "a\tb{x}", "<{x}>", "say \"{x}\"", "100%/{x}", "a%2/{x}", "{x}%", "a\\{x}", "{x}|{y}", "{x}^", "`{x}`"}) {
    CHECK(!Rfc6570Template::Parse(unfit).ok());
  }
  for (const char* fit : {"a%20b/{x}", "caf\xc3\xa9/{x}", "urn:isbn:{x}", "https://example.org/a;b=c/{x}?q=1&r=[2]#{y}", "{x}%41"}) {
    CHECK(Rfc6570Template::Parse(fit).ok());
  }
}

/// An example expansion tells whether a template can give an absolute IRI, or a blank node label, whatever the values are.
void TestTemplateExample() {
  const auto can_name = [](const char* text) { return detail::IsNodeName(Rfc6570Template::Parse(text).ValueOrDie().Example()); };
  for (const char* named : {"https://example.org/{id}", "urn:x:{a,b}", "{+iri}", "{+iri}#{id}", "{scheme}://example.org/{id}", "{scheme}{+rest}", "_:b{id}", "mailto:{user}{#x}"}) {
    CHECK(can_name(named));
  }
  for (const char* relative : {"{id}", "customer/{id}", "{#id}", "//example.org/{id}", "customer/{+iri}", "{a,b}://x", "7:{id}", "_{id}", "/{id}:x", "#{id}"}) CHECK(!can_name(relative));
}

void TestTemplateExtraction() {
  BumpArena arena;
  const auto topic = Rfc6570Template::Parse("https://example.org/topic/{slug}").ValueOrDie();

  // No escapes: the value is a view of the IRI itself.
  const std::string iri = "https://example.org/topic/pet-nutrition";
  const auto slug = topic.ExtractSingle(iri, arena);
  CHECK(slug && *slug == "pet-nutrition");
  CHECK(slug && slug->data() >= iri.data() && slug->data() < iri.data() + iri.size());

  // With escapes: decoded, and no longer a view.
  const std::string escaped = "https://example.org/topic/caf%C3%A9%20au%20lait";
  const auto decoded = topic.ExtractSingle(escaped, arena);
  CHECK(decoded && *decoded == "caf\xc3\xa9 au lait");
  CHECK(decoded && !(decoded->data() >= escaped.data() && decoded->data() < escaped.data() + escaped.size()));

  // Whatever is extracted expands to the same bytes again; an IRI that could not is not matched.
  for (const char* same : {"https://example.org/topic/", "https://example.org/topic/a.b_c~d-e", "https://example.org/topic/x%2Fy"}) {
    const auto value = topic.ExtractSingle(same, arena);
    CHECK(value);
    std::string again;
    if (value) topic.ExpandSingle(*value, again);
    CHECK_EQ(again, same);
  }
  for (const char* different : {"https://example.org/other/x", "https://example.org/topic/a/b", "https://example.org/topic/caf%c3%a9",
                                "https://example.org/topic/%41", "https://example.org/topic/caf\xc3\xa9", "https://example.org/topic/50%",
                                "https://example.org/topic/%FF", "http://example.org/topic/x"}) {
    CHECK(!topic.ExtractSingle(different, arena));
  }

  // Several variables, and literals after them.
  const auto order = Rfc6570Template::Parse("urn:shop:{region}:order/{id}.json").ValueOrDie();
  std::array<std::string_view, 2> values;
  CHECK(order.ExtractIndexed("urn:shop:eu:order/1042.json", values, arena));
  CHECK(values[0] == "eu" && values[1] == "1042");
  CHECK(!order.ExtractIndexed("urn:shop:eu:order/1042.xml", values, arena));
  CHECK(!order.ExtractIndexed("urn:shop:eu:order/1042.json?x", values, arena));

  // Reserved expansion keeps slashes; fragments need their '#'.
  const auto path = Rfc6570Template::Parse("https://example.org{+path}{#section}").ValueOrDie();
  CHECK(!path.ExtractIndexed("https://example.org/a/b#top", values, arena));  // two expressions side by side: no single answer
  const auto page = Rfc6570Template::Parse("https://example.org{+path}?v=1{#section}").ValueOrDie();
  CHECK(page.ExtractIndexed("https://example.org/a/b?v=1#top", values, arena));
  CHECK(values[0] == "/a/b" && values[1] == "top");
  CHECK(!page.ExtractIndexed("https://example.org/a/b?v=1", values, arena));

  // A variable used twice stands for one value.
  const auto twice = Rfc6570Template::Parse("{a}/{a}").ValueOrDie();
  CHECK(twice.ExtractSingle("x/x", arena));
  CHECK(!twice.ExtractSingle("x/y", arena));

  // Comma-separated values of one expression.
  const auto pair = Rfc6570Template::Parse("geo:{lat,lon}").ValueOrDie();
  CHECK(pair.ExtractIndexed("geo:52.5,13.4", values, arena));
  CHECK(values[0] == "52.5" && values[1] == "13.4");
  CHECK(!pair.ExtractIndexed("geo:52.5", values, arena));

  // A value may contain the text that comes after it.
  const auto both_ways = [&](const char* text, std::vector<std::string_view> given) {
    const auto parsed = Rfc6570Template::Parse(text).ValueOrDie();
    std::string expanded;
    parsed.ExpandIndexed(given, expanded);
    std::vector<std::string_view> found(given.size());
    return parsed.ExtractIndexed(expanded, found, arena) && found == given;
  };
  CHECK(both_ways("https://example.org/files/{name}.json", {"report.json"}));
  CHECK(both_ways("https://example.org/{id}-v1", {"a-v1"}));
  CHECK(both_ways("https://example.org{+path}/here", {"/a/here/b"}));
  CHECK(both_ways("https://example.org/{+path}/{id}", {"a/b/c", "d"}));
  CHECK(both_ways("{a}/{+b}/{a}", {"x", "y/x/z"}));
  // Where several answers expand to the same IRI, the first values are the shortest.
  const auto dashes = Rfc6570Template::Parse("{a}-{b}").ValueOrDie();
  CHECK(dashes.ExtractIndexed("x-y-z", values, arena) && values[0] == "x" && values[1] == "y-z");
  // It gives up rather than try everything.
  std::string wide = "{a}";
  for (int i = 0; i < 12; ++i) wide += "-{" + std::string(1, static_cast<char>('b' + i)) + "}";
  std::array<std::string_view, 13> many;
  CHECK(!Rfc6570Template::Parse(wide + "!").ValueOrDie().ExtractIndexed(std::string(400, '-'), many, arena));
}

void TestCanonicalJson() {
  CHECK_EQ(CanonicalJson(R"( { "b" : 1, "a" : [ true, null, "x" ], "c" : { "z": 1, "y": 2 } } )").ValueOrDie(),
           R"({"a":[true,null,"x"],"b":1,"c":{"y":2,"z":1}})");
  // Numbers as RFC 8785 writes them (its appendix B).
  CHECK_EQ(CanonicalJson("[0, -0.0, 1.0, 4.50, 2e-3, 1e21, 1E30, 1e-7, 0.000001, 333333333.33333329, 9007199254740993, 1.1]").ValueOrDie(),
           "[0,0,1,4.5,0.002,1e+21,1e+30,1e-7,0.000001,333333333.3333333,9007199254740992,1.1]");
  // Keys in UTF-16 order (RFC 8785, section 3.2.3): the emoji sorts before U+FB33.
  CHECK_EQ(CanonicalJson(R"({"\u20ac":1,"\r":2,"\ufb33":3,"1":4,"\ud83d\ude00":5,"\u0080":6,"\u00f6":7})").ValueOrDie(),
           "{\"\\r\":2,\"1\":4,\"\xc2\x80\":6,\"\xc3\xb6\":7,\"\xe2\x82\xac\":1,\"\xf0\x9f\x98\x80\":5,\"\xef\xac\xb3\":3}");
  CHECK(!CanonicalJson("{not json").ok());
  // Whole numbers beyond what a signed one holds, and numbers below zero with and without a fraction.
  CHECK_EQ(CanonicalJson("[18446744073709551615, 9223372036854775808, -1.5, -2e-9, -123456789012, 1.5e300]").ValueOrDie(),
           "[18446744073709552000,9223372036854776000,-1.5,-2e-9,-123456789012,1.5e+300]");
  // The parser holds no integer beyond 64 bits. That is said, and not that this is no JSON.
  CHECK(CanonicalJson("[18446744073709551616]").status().message().find("beyond 64 bits") != std::string::npos);
  CHECK(VerifyContext(R"({"a": 1e999})").status().message().find("too large for a double") != std::string::npos);
}

void TestContexts() {
  CHECK(!HasBase(VerifyContext(R"([{"@base":"https://example.org/"},null,{"@vocab":"urn:x:"}])").ValueOrDie()));
  CHECK(!HasBase(VerifyContext(R"([{"@base":"https://example.org/"},{"@base":null}])").ValueOrDie()));
  CHECK(HasBase(VerifyContext(R"([null,{"@base":"https://example.org/"}])").ValueOrDie()));
  const std::string context = R"({"name": "https://schema.org/name", "@vocab": "https://example.org/"})";
  const auto verified = VerifyContext(context).ValueOrDie();
  CHECK_EQ(verified.json, R"({"@vocab":"https://example.org/","name":"https://schema.org/name"})");
  CHECK_EQ(verified.sha256, detail::Sha256HexString(verified.json));
  CHECK(!verified.pinned);

  // The digest is of the canonical form, so spacing and member order do not matter. Capital hex is fine.
  std::string capitals = verified.sha256;
  for (auto& c : capitals) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  CHECK(VerifyContext(R"({"@vocab":"https://example.org/",   "name":"https://schema.org/name"})", capitals).ValueOrDie().pinned);
  CHECK(!VerifyContext(R"({"@vocab":"https://example.org/x","name":"https://schema.org/name"})", verified.sha256).ok());
  CHECK(!VerifyContext(context, "00").ok());

  // A context may not send its reader somewhere else, wherever the reference hides.
  for (const char* remote : {R"("https://evil.example/context.jsonld")", R"(["http://169.254.169.254/latest/meta-data", {"a": "b"}])",
                             R"({"@import": "https://evil.example/c"})", R"({"term": {"@id": "https://example.org/t", "@context": "file:///etc/passwd"}})",
                             R"({"term": {"@id": "https://example.org/t", "@context": [{"@import": "x.jsonld"}]}})",
                             R"({"@vocab": "https://example.org/", "@context": ["https://evil.example/c"]})", R"({"term": [{"@context": "https://evil.example/c"}]})",
                             R"({"a": {"b": {"c": {"@context": {"d": {"@context": "https://evil.example/deep"}}}}}})", R"([[["https://evil.example/c"]]])"}) {
    const auto refused = VerifyContext(remote);
    CHECK(!refused.ok());
    CHECK(refused.status().message().find("another context") != std::string::npos);
  }
  ContextPolicy approved;
  approved.approved_contexts = {"https://schema.org/"};
  CHECK(VerifyContext(R"(["https://schema.org/", {"x": "https://example.org/x"}])", std::nullopt, approved).ok());
  CHECK(!VerifyContext(R"(["https://schema.org/docs/jsonldcontext.json"])", std::nullopt, approved).ok());
  ContextPolicy open;
  open.reject_remote_contexts = false;
  CHECK(VerifyContext(R"("https://anywhere.example/c")", std::nullopt, open).ok());

  CHECK(!VerifyContext("42").ok());
  CHECK(!VerifyContext("{").ok());
}

void TestFramedEntities() {
  const auto topic_field = arrow::field("topic", arrow::utf8())->WithMetadata(arrow::key_value_metadata({"jsonld:iri_template"}, {"https://example.org/topic/{slug}"}));
  const auto context = VerifyContext(R"({"@vocab": "https://example.org/vocab#"})").ValueOrDie();
  const auto schema = arrow::schema(
      {arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8()), topic_field, arrow::field("@weird", arrow::boolean())},
      arrow::key_value_metadata({"jsonld:layout", "jsonld:subject_template", "jsonld:context", "jsonld:context_sha256", "jsonld:type"},
                                {"framed_entities", "https://example.org/pet/{id}", context.json, context.sha256, "Pet"}));
  const auto batch = arrow::RecordBatch::Make(schema, 3,
                                              {Array(arrow::int64(), "[1, null, 3]"), Array(arrow::utf8(), R"(["Rex", "Tom", null])"),
                                               Array(arrow::utf8(), R"(["pet nutrition", null, "toys"])"), Array(arrow::boolean(), "[true, null, null]")});
  CHECK_EQ(DecodeFramedEntities(*batch).ValueOrDie(),
           R"({"@context":{"@vocab":"https://example.org/vocab#"},"@graph":[)"
           R"({"@id":"https://example.org/pet/1","@type":"Pet","id":1,"name":"Rex","topic":{"@id":"https://example.org/topic/pet%20nutrition"},"_@weird":true},)"
           R"({"@type":"Pet","name":"Tom"},)"
           R"({"@id":"https://example.org/pet/3","@type":"Pet","id":3,"topic":{"@id":"https://example.org/topic/toys"}}]})");

  DecodeOptions two;
  two.max_rows = 2;
  const auto limited = DecodeFramedEntities(*schema, {batch->Slice(0, 1), batch->Slice(1)}, two).ValueOrDie();
  CHECK(limited.find("Tom") != std::string::npos && limited.find("pet/3") == std::string::npos);

  // A document that may only be so long holds the rows that fit, whole, and says that it stopped.
  const std::string all = DecodeFramedEntities(*batch).ValueOrDie();
  mcp::jsonld_arrow::DecodeReport report;
  DecodeOptions bounded;
  bounded.max_bytes = all.size();
  CHECK_EQ(DecodeFramedEntities(*schema, {batch}, bounded, &report).ValueOrDie(), all);
  CHECK(report.rows == 3 && !report.cut_by_size);
  bounded.max_bytes = all.size() - 1;  // the brackets that close the document count
  CHECK(DecodeFramedEntities(*schema, {batch}, bounded, &report).ValueOrDie().size() <= bounded.max_bytes && report.rows == 2 && report.cut_by_size);
  bounded.max_bytes = all.size() - 10;
  const std::string fewer = DecodeFramedEntities(*schema, {batch->Slice(0, 2), batch->Slice(2)}, bounded, &report).ValueOrDie();
  CHECK(report.rows == 2 && report.cut_by_size && fewer.ends_with(R"({"@type":"Pet","name":"Tom"}]})") && fewer.size() <= bounded.max_bytes);
  // When it is the context that leaves no room, that is what is said: with rows and without.
  bounded.max_bytes = 40;
  for (const auto& rows : {arrow::RecordBatchVector{batch}, arrow::RecordBatchVector{}}) {
    const auto refused = DecodeFramedEntities(*schema, rows, bounded, &report).status();
    CHECK(refused.IsCapacityError() && refused.message().find("context") != std::string::npos);
  }
  bounded.max_bytes = 80;
  const auto no_row = DecodeFramedEntities(*schema, {batch}, bounded, &report).status();
  CHECK(no_row.IsCapacityError() && no_row.message().starts_with("The first row alone does not fit"));

  // Names are data at every depth. None of them reads as a keyword, and no two of them become one.
  CHECK(LooksLikeKeyword("@id") && LooksLikeKeyword("_@id") && LooksLikeKeyword("__@") && LooksLikeKeyword("@"));
  CHECK(!LooksLikeKeyword("id") && !LooksLikeKeyword("_id") && !LooksLikeKeyword("a@b") && !LooksLikeKeyword("") && !LooksLikeKeyword("___"));
  const auto inner = arrow::struct_({arrow::field("@context", arrow::utf8()), arrow::field("_@context", arrow::utf8()), arrow::field("plain", arrow::utf8())});
  const auto literal_child = arrow::struct_({arrow::field("hidden", arrow::utf8())});
  const auto visible_child = arrow::struct_({arrow::field("inside", arrow::utf8())});
  const auto field_names_schema = arrow::schema(
      {arrow::field("s", arrow::struct_({arrow::field("@context", arrow::utf8()), arrow::field("id", arrow::utf8()), arrow::field("id", arrow::int8()),
                                         arrow::field("@json", literal_child), arrow::field("visible", visible_child)})),
       arrow::field("@payload", arrow::struct_({arrow::field("ignored", arrow::utf8())}))});
  CHECK((FieldNamesInside(*field_names_schema, {"_@json", "_@payload"}) ==
         std::vector<std::string>{"_@context", "id", "id_2", "_@json", "visible", "inside"}));
  const auto duplicated = arrow::StructArray::Make({Array(arrow::int8(), "[1]"), Array(arrow::int8(), "[2]")},
                                                   arrow::FieldVector{arrow::field("id", arrow::int8()), arrow::field("id", arrow::int8())})
                              .ValueOrDie();
  const auto alias_schema = arrow::schema({arrow::field("s", duplicated->type())},
                                          arrow::key_value_metadata({"jsonld:context"}, {R"({"@vocab":"urn:x:","id_2":"@id"})"}));
  CHECK(DecodeFramedEntities(*arrow::RecordBatch::Make(alias_schema, 1, {duplicated})).status().message().find("field 'id_2' @id") != std::string::npos);
  const auto keyed = arrow::map(arrow::utf8(), arrow::list(inner));
  const auto names = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("@id", arrow::utf8()), arrow::field("_@id", arrow::utf8()), arrow::field("s", inner), arrow::field("m", keyed),
                     arrow::field("big", arrow::map(arrow::large_utf8(), arrow::int8()))}),
      1,
      {Array(arrow::utf8(), R"(["a"])"), Array(arrow::utf8(), R"(["b"])"), Array(inner, R"([{"@context": "https://x.example/c", "_@context": "d", "plain": "e"}])"),
       Array(keyed, R"([[["@graph", [{"@context": "f", "_@context": "g", "plain": "h"}]], ["k", []]]])"),
       Array(arrow::map(arrow::large_utf8(), arrow::int8()), R"([[["@type", 1], ["__@type", 2]]])")});
  CHECK(names->ValidateFull().ok());
  CHECK_EQ(DecodeFramedEntities(*names).ValueOrDie(),
           R"({"@context":{"@version":1.1,"@vocab":"urn:mcp:arrow:column:","s":{"@type":"@json"},"m":{"@type":"@json"},"big":{"@type":"@json"}},)"
           R"("@graph":[{"_@id":"a","__@id":"b",)"
           R"("s":{"_@context":"https://x.example/c","__@context":"d","plain":"e"},)"
           R"("m":{"_@graph":[{"_@context":"f","__@context":"g","plain":"h"}],"k":[]},"big":{"_@type":1,"___@type":2}}]})");
  // As plain JSON, where "@" means nothing, a value keeps its names.
  FastJsonWriter as_json;
  CHECK(WriteJsonValue(*names->column(2), 0, as_json).ok());
  CHECK_EQ(as_json.Finish(), R"({"@context":"https://x.example/c","_@context":"d","plain":"e"})");

  // Without metadata: blank nodes under the default vocabulary.
  const auto plain = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int32())}), 1, {Array(arrow::int32(), "[7]")});
  CHECK_EQ(DecodeFramedEntities(*plain).ValueOrDie(), R"({"@context":{"@version":1.1,"@vocab":"urn:mcp:arrow:column:"},"@graph":[{"n":7}]})");

  // The context of a table that brings none says what JSON does not: datatypes, and IRIs for names that make none.
  const auto context_of = [](arrow::FieldVector fields) {
    std::vector<std::string> keys = UniqueFieldNames(fields);
    std::string out = ColumnContext(*arrow::schema(std::move(fields)), &keys);
    const std::string_view head = R"({"@version":1.1,"@vocab":"urn:mcp:arrow:column:")";
    CHECK(out.starts_with(head));
    out = out.substr(head.size(), out.size() - head.size() - 1);
    for (const auto& key : keys) out += " " + key;
    return out;
  };
  const auto xsd = [](const char* name) { return R"({"@type":"http://www.w3.org/2001/XMLSchema#)" + std::string(name) + "\"}"; };
  CHECK_EQ(context_of({arrow::field("a", arrow::int32()), arrow::field("b", arrow::utf8()), arrow::field("c", arrow::boolean())}), " a b c");
  CHECK_EQ(context_of({arrow::field("a", arrow::int64())}), ",\"a\":" + xsd("integer") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::float32())}), ",\"a\":" + xsd("double") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::decimal128(5, 2))}), ",\"a\":" + xsd("decimal") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::date32())}), ",\"a\":" + xsd("date") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"))}), ",\"a\":" + xsd("dateTime") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::dictionary(arrow::int8(), arrow::time32(arrow::TimeUnit::SECOND)))}), ",\"a\":" + xsd("time") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::run_end_encoded(arrow::int32(), arrow::binary()))}), ",\"a\":" + xsd("base64Binary") + " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::extension::uuid())}), " a");
  CHECK_EQ(context_of({arrow::field("a", arrow::list(arrow::int8())), arrow::field("b", arrow::large_list_view(arrow::int8()))}), R"(,"a":{"@type":"@json"},"b":{"@type":"@json"} a b)");
  CHECK_EQ(context_of({arrow::field("first name", arrow::utf8()), arrow::field("100%", arrow::utf8())}),
           R"(,"first name":{"@id":"urn:mcp:arrow:column:first%20name"},"100%":{"@id":"urn:mcp:arrow:column:100%25"} first name 100%)");
  CHECK_EQ(context_of({arrow::field("a b", arrow::int64())}), R"(,"a b":{"@id":"urn:mcp:arrow:column:a%20b","@type":"http://www.w3.org/2001/XMLSchema#integer"} a b)");
  // With a ":" a name would read as an IRI, and gets another key; so does what looks like that key.
  CHECK_EQ(context_of({arrow::field("dc:title", arrow::utf8()), arrow::field("dc%3Atitle", arrow::utf8()), arrow::field("a/b", arrow::utf8()), arrow::field("a / b", arrow::utf8())}),
           " dc%3Atitle dc%253Atitle a/b a%20/%20b");
  CHECK_EQ(context_of({arrow::field("urn", arrow::int64()), arrow::field("", arrow::int64())}), " urn ");  // no term can have these names

  // A column's own text goes into an IRI: a UUID, JSON text with its quotes, a number. What has none names nothing.
  const auto subject_of = [](const std::shared_ptr<arrow::Array>& column, const char* text = "urn:x:{v}") {
    const auto one = arrow::RecordBatch::Make(arrow::schema({arrow::field("v", column->type())}, arrow::key_value_metadata({"jsonld:subject_template"}, {text})), 1, {column});
    const auto written = DecodeFramedEntities(*one);
    if (!written.ok()) return written.status().message();
    const size_t at = written->find(R"("@graph":[{"@id":")");
    return at == std::string::npos ? std::string("none") : written->substr(at + 18, written->find('"', at + 18) - at - 18);
  };
  CHECK_EQ(subject_of(arrow::ExtensionType::WrapArray(arrow::extension::uuid(), Array(arrow::fixed_size_binary(16), R"(["0123456789abcdef"])"))),
           "urn:x:30313233-3435-3637-3839-616263646566");
  CHECK_EQ(subject_of(Array(arrow::utf8(), R"(["a\"b\\c"])")), "urn:x:a%22b%5Cc");
  CHECK_EQ(subject_of(Array(arrow::utf8_view(), R"(["short"])")), "urn:x:short");
  CHECK_EQ(subject_of(Array(arrow::int64(), "[9007199254740993]")), "urn:x:9007199254740993");
  CHECK_EQ(subject_of(Array(arrow::float64(), "[NaN]")), "none");
  CHECK_EQ(subject_of(Array(arrow::float64(), "[Inf]")), "none");
  CHECK_EQ(subject_of(Array(arrow::utf8(), "[null]")), "none");
  CHECK_EQ(subject_of(arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int8(), arrow::utf8()), Array(arrow::int8(), "[0]"), Array(arrow::utf8(), "[null]")).ValueOrDie()), "none");
  CHECK(subject_of(Array(arrow::list(arrow::int8()), "[[1]]")).find("has no text for an IRI") != std::string::npos);
  CHECK(subject_of(Array(arrow::struct_({arrow::field("a", arrow::int8())}), R"([{"a": 1}])")).find("has no text for an IRI") != std::string::npos);

  // References: one for each item of a list, whatever is null left out.
  const auto refer = arrow::key_value_metadata({"jsonld:iri_template"}, {"https://example.org/user/{id}"});
  const auto friends = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("friends", arrow::list(arrow::utf8()))->WithMetadata(refer), arrow::field("boss", arrow::int64())->WithMetadata(refer)}), 3,
      {Array(arrow::list(arrow::utf8()), R"([["grace", "linus"], [], null])"), Array(arrow::int64(), "[7, null, 8]")});
  CHECK_EQ(DecodeFramedEntities(*friends).ValueOrDie(),
           R"({"@context":{"@version":1.1,"@vocab":"urn:mcp:arrow:column:"},"@graph":[)"
           R"({"friends":[{"@id":"https://example.org/user/grace"},{"@id":"https://example.org/user/linus"}],"boss":{"@id":"https://example.org/user/7"}},)"
           R"({"friends":[]},{"boss":{"@id":"https://example.org/user/8"}}]})");

  // xsd:double has a text for the numbers that JSON does not have. Inside a JSON literal there is only null for them, and they are counted.
  const auto graph_of = [](const arrow::RecordBatch& one, int64_t* not_finite = nullptr) {
    mcp::jsonld_arrow::DecodeReport counted;
    const std::string document = DecodeFramedEntities(*one.schema(), {one.Slice(0)}, {}, &counted).ValueOrDie();
    if (not_finite != nullptr) *not_finite = counted.not_finite;
    return document.substr(document.find("\"@graph\":") + 9);
  };
  int64_t not_finite = -1;
  const auto floats = arrow::RecordBatch::Make(arrow::schema({arrow::field("x", arrow::float32()), arrow::field("l", arrow::list(arrow::float64()))}), 4,
                                               {Array(arrow::float32(), "[NaN, -Inf, null, Inf]"), Array(arrow::list(arrow::float64()), "[[NaN, 1, Inf], [], null, [-Inf]]")});
  CHECK_EQ(graph_of(*floats, &not_finite), R"([{"x":"NaN","l":[null,1,null]},{"x":"-INF","l":[]},{},{"x":"INF","l":[null]}]})");
  CHECK(not_finite == 3);
  DecodeOptions short_of_one;  // a row that does not fit counts for nothing
  short_of_one.max_bytes = DecodeFramedEntities(*floats).ValueOrDie().size() - 1;
  CHECK(DecodeFramedEntities(*floats->schema(), {floats}, short_of_one, &report).ok() && report.rows == 3 && report.not_finite == 2);

  // What the context cannot say of a column, because it has no term or because it depends on the row, is said with each value.
  const auto either = arrow::DenseUnionArray::Make(*Array(arrow::int8(), "[0, 1, 2, 3]"), *Array(arrow::int32(), "[0, 0, 0, 0]"),
                                                   {Array(arrow::list(arrow::int8()), "[[3, 1, 3]]"), Array(arrow::utf8(), R"(["a"])"), Array(arrow::float64(), "[NaN]"), Array(arrow::int8(), "[5]")},
                                                   std::vector<std::string>{"l", "s", "f", "i"})
                          .ValueOrDie();
  const auto in_place = arrow::RecordBatch::Make(arrow::schema({arrow::field("urn", arrow::int64()), arrow::field("", arrow::list(arrow::int8())), arrow::field("either", either->type())}), 4,
                                                 {Array(arrow::int64(), "[1152921504606846976, 5, null, null]"), Array(arrow::list(arrow::int8()), "[[2, 2], null, null, []]"), either});
  const std::string integer = R"({"@type":"http://www.w3.org/2001/XMLSchema#integer","@value":)", nan = R"({"@type":"http://www.w3.org/2001/XMLSchema#double","@value":"NaN"})";
  CHECK_EQ(graph_of(*in_place), R"([{"urn":)" + integer + R"("1152921504606846976"},"":{"@type":"@json","@value":[2,2]},"either":{"@type":"@json","@value":[3,1,3]}},{"urn":)" + integer +
                                    R"(5},"either":"a"},{"either":)" + nan + R"(},{"":{"@type":"@json","@value":[]},"either":5}]})");
  // A context of the table's own says how to read its columns, but cannot know of such a number.
  const auto own_context = floats->ReplaceSchemaMetadata(arrow::key_value_metadata({"jsonld:context"}, {R"({"@vocab":"https://example.org/"})"}));
  CHECK_EQ(graph_of(*own_context->Slice(0, 1)), R"([{"x":)" + nan + R"(,"l":[null,1,null]}]})");

  // A name is an absolute IRI or the label of a blank node, or relative to a base that the context gives. Readers drop a row with any other.
  const auto named = [&](const char* text, const char* with_context = nullptr) {
    const auto iris = Array(arrow::utf8(), R"(["https://example.org/1", "n/a"])");
    auto metadata = arrow::key_value_metadata({"jsonld:subject_template"}, {text});
    if (with_context != nullptr) metadata->Append("jsonld:context", with_context);
    const auto two = arrow::RecordBatch::Make(arrow::schema({arrow::field("v", arrow::utf8())}, metadata), 2, {iris});
    return DecodeFramedEntities(*two->schema(), {two->Slice(0, 1), two->Slice(1)}).status().message();  // rows are counted over the batches
  };
  CHECK_EQ(named("{+v}"), "Row 1 of the table has 'n/a' as an @id, where an absolute IRI (https://example.org/7) or a blank node label (_:b0) belongs");
  CHECK(named("{v}").starts_with("Row 0 of the table has 'https%3A%2F%2Fexample.org%2F1' as an @id"));
  CHECK_EQ(named("urn:x:{v}") + named("_:b{v}") + named("{+v}", R"({"@base":"https://example.org/people/"})"), "");
  CHECK(!named("{+v}", R"({"@base":null,"@vocab":"https://example.org/"})").empty());
  const auto refers = arrow::schema({arrow::field("boss", arrow::utf8())->WithMetadata(arrow::key_value_metadata({"jsonld:iri_template"}, {"user/{id}"}))});
  CHECK(DecodeFramedEntities(*arrow::RecordBatch::Make(refers, 1, {Array(arrow::utf8(), R"(["ada"])")})).status().message().starts_with("Row 0 of the table has 'user/ada' as an @id"));

  // A context that was changed after it was pinned, a remote one, and a template over a missing column.
  const auto with = [&](std::vector<std::string> keys, std::vector<std::string> values) {
    return batch->ReplaceSchemaMetadata(arrow::key_value_metadata(std::move(keys), std::move(values)));
  };
  CHECK(!DecodeFramedEntities(*with({"jsonld:context", "jsonld:context_sha256"}, {R"({"@vocab":"https://evil.example/"})", context.sha256})).ok());
  CHECK(!DecodeFramedEntities(*with({"jsonld:context"}, {R"("https://evil.example/c.jsonld")"})).ok());
  CHECK(!DecodeFramedEntities(*with({"jsonld:subject_template"}, {"https://example.org/{nope}"})).ok());
  // A reference is made of one value, and of one that has a text.
  const auto referring = [](std::shared_ptr<arrow::DataType> type, const char* text) {
    const auto schema = arrow::schema({arrow::field("boss", std::move(type))->WithMetadata(arrow::key_value_metadata({"jsonld:iri_template"}, {text}))});
    return DecodeFramedEntities(*arrow::RecordBatch::MakeEmpty(schema).ValueOrDie()).status().message();
  };
  CHECK(referring(arrow::utf8(), "https://example.org/{dept}/{id}").find("must use exactly one variable") != std::string::npos);
  CHECK(referring(arrow::utf8(), "https://example.org/users").find("must use exactly one variable") != std::string::npos);
  CHECK(referring(arrow::struct_({arrow::field("a", arrow::int8())}), "https://example.org/{id}").find("has nothing to work on: struct<a: int8> has no text for an IRI") != std::string::npos);
  CHECK(referring(arrow::list(arrow::list(arrow::utf8())), "https://example.org/{id}").find("has no text for an IRI") != std::string::npos);
  CHECK_EQ(referring(arrow::run_end_encoded(arrow::int32(), arrow::utf8()), "https://example.org/{id}"), "");
  CHECK(!DecodeFramedEntities(*with({"jsonld:type"}, {"@json"})).ok());
  CHECK(!DecodeFramedEntities(*with({"jsonld:type"}, {"Sales Order"})).ok());  // which only a context can make an IRI of
  CHECK(DecodeFramedEntities(*with({"jsonld:type", "jsonld:context"}, {"Sales Order", R"({"@vocab":"urn:x:","Sales Order":"urn:x:order"})"})).ok());
}

void TestRdfQuads() {
  const auto encoded = arrow::dictionary(arrow::int32(), arrow::utf8());
  const auto schema = arrow::schema({arrow::field("subject", encoded), arrow::field("predicate", encoded), arrow::field("object", arrow::utf8()),
                                     arrow::field("object_datatype", encoded), arrow::field("object_language", arrow::utf8()),
                                     arrow::field("graph", encoded)},
                                    arrow::key_value_metadata({"jsonld:layout"}, {"rdf_quads"}));
  const std::string rex = "https://example.org/pet/rex", type = std::string(kRdfType), name = "https://schema.org/name";
  const auto json = [](std::initializer_list<std::string> items) {
    std::string out = "[";
    for (const auto& item : items) out += (out.size() > 1 ? "," : "") + (item == "null" ? item : "\"" + item + "\"");
    return out + "]";
  };
  const auto batch = arrow::RecordBatch::Make(
      schema, 7,
      {Array(encoded, json({rex, rex, rex, rex, "_:b0", "https://example.org/g1", rex})),
       Array(encoded, json({type, name, name, "https://schema.org/weight", name, "https://schema.org/creator", name})),
       Array(arrow::utf8(), json({"https://schema.org/Dog", "Rex", "Rex", "31.5", "Tom", "https://example.org/alice", "Rex"})),
       Array(encoded, json({"null", std::string(kXsdString), "null", "http://www.w3.org/2001/XMLSchema#decimal", std::string(kXsdString), "null",
                            std::string(kXsdString)})),
       Array(arrow::utf8(), json({"null", "null", "de", "null", "null", "null", "null"})),
       Array(encoded, json({"null", "null", "null", "null", "https://example.org/g1", "null", "null"}))});
  CHECK(batch->ValidateFull().ok());

  std::vector<RdfQuadView> quads;
  CHECK(DecodeRdfQuads(*batch, &quads).ok());
  CHECK(quads.size() == 7);
  // Nothing was copied: a subject is a view of the one place the dictionary keeps it.
  const auto& dictionary = static_cast<const arrow::DictionaryArray&>(*batch->column(0)).dictionary();
  const auto& characters = *dictionary->data()->buffers[2];
  CHECK(quads[0].subject.data() >= reinterpret_cast<const char*>(characters.data()) &&
        quads[0].subject.data() < reinterpret_cast<const char*>(characters.data()) + characters.size());
  CHECK(quads[0].subject.data() == quads[1].subject.data());
  CHECK(!quads[0].object_is_literal && quads[1].object_is_literal && quads[1].datatype.empty() && quads[2].language == "de");

  CHECK_EQ(DecodeJsonLd(*schema, {batch}, {100, {}}).ValueOrDie(),
           R"([{"@id":"https://example.org/g1","https://schema.org/creator":[{"@id":"https://example.org/alice"}],)"
           R"("@graph":[{"@id":"_:b0","https://schema.org/name":[{"@value":"Tom"}]}]},)"
           R"({"@id":"https://example.org/pet/rex","@type":["https://schema.org/Dog"],)"
           R"("https://schema.org/name":[{"@value":"Rex"},{"@value":"Rex","@language":"de"}],)"
           R"("https://schema.org/weight":[{"@value":"31.5","@type":"http://www.w3.org/2001/XMLSchema#decimal"}]}])");

  // A graph nobody describes in the default graph still gets its node.
  std::vector<RdfQuadView> only_named = {{"urn:s", "urn:p", "urn:o", {}, {}, "urn:g", false}};
  FastJsonWriter w;
  QuadsToExpandedJsonLd(only_named, w);
  CHECK_EQ(w.Finish(), R"([{"@id":"urn:g","@graph":[{"@id":"urn:s","urn:p":[{"@id":"urn:o"}]}]}])");
  FastJsonWriter empty;
  QuadsToExpandedJsonLd({}, empty);
  CHECK_EQ(empty.Finish(), "[]");

  // Missing columns, wrong types and empty terms are said, not guessed around.
  const auto no_object = arrow::RecordBatch::Make(arrow::schema({arrow::field("subject", arrow::utf8()), arrow::field("predicate", arrow::utf8())}), 0,
                                                  {Array(arrow::utf8(), "[]"), Array(arrow::utf8(), "[]")});
  CHECK(!DecodeRdfQuads(*no_object, &quads).ok());
  const auto numbers = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("subject", arrow::utf8()), arrow::field("predicate", arrow::utf8()), arrow::field("object", arrow::int64())}), 1,
      {Array(arrow::utf8(), R"(["a"])"), Array(arrow::utf8(), R"(["b"])"), Array(arrow::int64(), "[1]")});
  CHECK(!DecodeRdfQuads(*numbers, &quads).ok());
  const auto hole = arrow::RecordBatch::Make(
      arrow::schema({arrow::field("subject", arrow::utf8()), arrow::field("predicate", arrow::utf8()), arrow::field("object", arrow::utf8())}), 1,
      {Array(arrow::utf8(), R"(["a"])"), Array(arrow::utf8(), "[null]"), Array(arrow::utf8(), R"(["c"])")});
  CHECK(!DecodeRdfQuads(*hole, &quads).ok());
  CHECK(!DecodeJsonLd(*arrow::schema({}, arrow::key_value_metadata({"jsonld:layout"}, {"triples"})), {}).ok());

  // A column that is there twice is not the same as one that is missing.
  const auto text_field = [](const char* name) { return arrow::field(name, arrow::utf8()); };
  for (const char* repeated : {"subject", "graph"}) {
    const auto one = Array(arrow::utf8(), R"(["urn:x"])");
    const auto two = arrow::RecordBatch::Make(arrow::schema({text_field("subject"), text_field("predicate"), text_field("object"), text_field("graph"), text_field(repeated)}), 1, {one, one, one, one, one});
    const auto refused = DecodeRdfQuads(*two, &quads);
    CHECK(!refused.ok() && refused.message().find("2 columns named") != std::string::npos);
  }

  // Every term is what RDF has in its place: readers drop a statement with anything else, or refuse the document.
  // As a literal it is text like any other.
  const auto terms = [&](const char* subject, const char* predicate, const char* object, const char* datatype, const char* graph) {
    const auto text = [](const char* value) { return Array(arrow::utf8(), value == nullptr ? std::string("[null]") : "[\"" + std::string(value) + "\"]"); };
    return arrow::RecordBatch::Make(arrow::schema({arrow::field("subject", arrow::utf8()), arrow::field("predicate", arrow::utf8()), arrow::field("object", arrow::utf8()),
                                                   arrow::field("object_datatype", arrow::utf8()), arrow::field("graph", arrow::utf8())}),
                                    1, {text(subject), text(predicate), text(object), text(datatype), text(graph)});
  };
  quads.clear();
  CHECK(DecodeRdfQuads(*terms("urn:s", "urn:p", "@context", "urn:d", nullptr), &quads).ok() && quads.size() == 1);
  CHECK(!DecodeRdfQuads(*terms("@id", "urn:p", "urn:o", nullptr, nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("urn:s", "@context", "https://x.example/c", nullptr, nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("urn:s", "urn:p", "@graph", nullptr, nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("urn:s", "urn:p", "o", "@json", nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("urn:s", "urn:p", "urn:o", nullptr, "@default"), &quads).ok());
  for (const char* no_iri : {"name", "_:p", "", "https://example.org/a b", "https://example.org/<x>", "1a:b", ":x", "//example.org/x"}) {
    CHECK(!DecodeRdfQuads(*terms("urn:s", no_iri, "urn:o", nullptr, nullptr), &quads).ok());
  }
  CHECK(!DecodeRdfQuads(*terms("", "urn:p", "urn:o", nullptr, nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("urn:s", "urn:p", "Ada", nullptr, nullptr), &quads).ok());
  CHECK(!DecodeRdfQuads(*terms("_:", "urn:p", "urn:o", nullptr, nullptr), &quads).ok());
  CHECK(quads.size() == 1);
  CHECK(DecodeRdfQuads(*terms("_:b0", "http://example.org/caf\xc3\xa9", "_:b1", nullptr, "_:g"), &quads).ok());
  CHECK(DecodeRdfQuads(*terms("urn:s", "mailto:x", "any text at all", "", ""), &quads).ok());
  CHECK(quads.size() == 3);
  // White space beyond ASCII is white space to a reader: a no-break space, a thin one, an ideographic one.
  for (const char* spaced : {"urn:a\xc2\xa0", "urn:\xe2\x80\x89z", "urn:a\xe3\x80\x80z", "_:a\xc2\x85"}) CHECK(!DecodeRdfQuads(*terms(spaced, "urn:p", "urn:o", nullptr, nullptr), &quads).ok());
  CHECK(DecodeRdfQuads(*terms("urn:\xe2\x80\x8b", "urn:p", "urn:o", nullptr, nullptr), &quads).ok());  // of no width, and no space

  // A refusal names the row of the table, whichever batch it is in. A language is a language tag, or nothing.
  const auto said = [](const std::string& languages) {
    arrow::FieldVector fields;
    for (const char* name : {"subject", "predicate", "object", "object_language"}) fields.push_back(arrow::field(name, arrow::utf8()));
    const auto columns = arrow::schema(fields, arrow::key_value_metadata({"jsonld:layout"}, {"rdf_quads"}));
    const auto iris = Array(arrow::utf8(), R"(["urn:a", "urn:b", "urn:c"])");
    const auto rows = arrow::RecordBatch::Make(columns, 3, {iris, iris, iris, Array(arrow::utf8(), languages)});
    return DecodeJsonLd(*columns, {rows->Slice(0, 2), rows->Slice(2)}).status().message();
  };
  CHECK_EQ(said(R"(["en", "de-CH-1996", ""])"), "");
  CHECK_EQ(said(R"(["en", null, "en_US"])"), "Row 2 of the rdf_quads table has 'en_US' as its object_language, where a language tag (en, en-US) belongs");
  for (const char* wrong : {"en US", "-en", "en-", "en--US", "e1", "abcdefghi", "en-abcdefghi", "\xc3\xa9n"}) CHECK(said("[\"" + std::string(wrong) + "\", null, null]").starts_with("Row 0 "));

  // A document is as long as it is written. A control character is one byte in the table and six in
  // JSON; a subject that many statements share is written once.
  {
    std::vector<std::string> texts;
    for (int i = 0; i < 10; ++i) texts.push_back(std::to_string(i) + std::string(1000, '\x01'));
    std::vector<RdfQuadView> grown;
    for (const auto& text : texts) grown.push_back({"urn:s", "urn:p", text, {}, {}, {}, true});
    FastJsonWriter all_of_it;
    CHECK(QuadsToExpandedJsonLd(grown, all_of_it));
    const std::string whole = all_of_it.Finish();
    CHECK(whole.size() > 60000);
    FastJsonWriter exactly, tight;
    CHECK(QuadsToExpandedJsonLd(grown, exactly, whole.size()));
    CHECK_EQ(exactly.Finish(), whole);
    CHECK(!QuadsToExpandedJsonLd(grown, tight, whole.size() - 1));
    CHECK(!QuadsToExpandedJsonLd(grown, tight, 100) && tight.size() < 2 * whole.size());  // it stops; it does not write everything to find out

    arrow::StringBuilder subjects, predicates, objects, datatypes;
    for (const auto& text : texts) {
      CHECK(subjects.Append("urn:s").ok() && predicates.Append("urn:p").ok() && objects.Append(text).ok() && datatypes.Append(kXsdString).ok());
    }
    const auto statements_schema = arrow::schema({arrow::field("subject", arrow::utf8()), arrow::field("predicate", arrow::utf8()),
                                                  arrow::field("object", arrow::utf8()), arrow::field("object_datatype", arrow::utf8())},
                                                 arrow::key_value_metadata({"jsonld:layout"}, {"rdf_quads"}));
    const auto statements = arrow::RecordBatch::Make(statements_schema, 10, {subjects.Finish().ValueOrDie(), predicates.Finish().ValueOrDie(), objects.Finish().ValueOrDie(), datatypes.Finish().ValueOrDie()});
    mcp::jsonld_arrow::DecodeReport measured;
    DecodeOptions bounded;
    bounded.max_rows = 100;
    bounded.max_bytes = 20000;  // three statements of 6001 bytes and what goes around them; the fourth is too much
    const std::string three = DecodeJsonLd(*statements_schema, {statements}, bounded, &measured).ValueOrDie();
    CHECK(measured.rows == 3 && measured.cut_by_size && three.size() <= bounded.max_bytes && three.size() > 18000);
    bounded.max_bytes = whole.size();
    CHECK_EQ(DecodeJsonLd(*statements_schema, {statements}, bounded, &measured).ValueOrDie(), whole);
    CHECK(measured.rows == 10 && !measured.cut_by_size);
    bounded.max_bytes = 6000;
    CHECK(DecodeJsonLd(*statements_schema, {statements}, bounded, &measured).status().IsCapacityError());

    const std::string subject = "urn:" + std::string(500, 's');
    std::vector<std::string> small;
    for (int i = 0; i < 100; ++i) small.push_back("v" + std::to_string(i));
    std::vector<RdfQuadView> shared;
    for (const auto& value : small) shared.push_back({subject, "urn:p", value, {}, {}, {}, true});
    FastJsonWriter once;
    CHECK(QuadsToExpandedJsonLd(shared, once, 4000));  // 50 kB of terms in the table, and 2.5 kB of document
  }

  // Bounded, a document of statements holds the first of them that fit.
  mcp::jsonld_arrow::DecodeReport report;
  const std::string all = DecodeJsonLd(*schema, {batch}, {100, {}}, &report).ValueOrDie();
  const int64_t statements = report.rows;
  CHECK(statements == batch->num_rows() && !report.cut_by_size);
  const std::string some = DecodeJsonLd(*schema, {batch}, {100, {}, 300}, &report).ValueOrDie();
  CHECK(report.rows >= 1 && report.rows < statements && report.cut_by_size && some.size() < all.size());
  CHECK(DecodeJsonLd(*schema, {batch}, {100, {}, 10}, &report).status().IsCapacityError());
}

}  // namespace

int main() {
  TestJsonText();
  TestValues();
  TestBudget();
  TestNames();
  TestTemplateExpansion();
  TestTemplateExample();
  TestTemplateExtraction();
  TestCanonicalJson();
  TestContexts();
  TestFramedEntities();
  TestRdfQuads();
  if (failures > 0) {
    std::fprintf(stderr, "%d check(s) failed\n", failures);
    return 1;
  }
  std::puts("jsonld_arrow: all checks passed");
  return 0;
}
