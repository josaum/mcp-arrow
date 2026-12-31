// Tests for jsonld_arrow.hpp that need no server: JSON text, URI templates, contexts and both layouts.

#include "jsonld_arrow.hpp"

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
#define CHECK_EQ(actual, expected)                                                                 \
  do {                                                                                             \
    const std::string a_(actual), e_(expected);                                                    \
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

  // Integers a JSON reader would round are written as text.
  FastJsonWriter cell;
  CHECK(WriteJsonValue(*Array(arrow::int64(), "[9007199254740993]"), 0, cell).ok());
  CHECK_EQ(cell.Finish(), "\"9007199254740993\"");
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
  // What stands outside the expressions goes into every IRI as it is, so it must be fit for one.
  for (const char* unfit : {"a b/{x}", "a\tb{x}", "<{x}>", "say \"{x}\"", "100%/{x}", "a%2/{x}", "{x}%", "a\\{x}", "{x}|{y}", "{x}^", "`{x}`"}) {
    CHECK(!Rfc6570Template::Parse(unfit).ok());
  }
  for (const char* fit : {"a%20b/{x}", "caf\xc3\xa9/{x}", "urn:isbn:{x}", "https://example.org/a;b=c/{x}?q=1&r=[2]#{y}", "{x}%41"}) {
    CHECK(Rfc6570Template::Parse(fit).ok());
  }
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
}

void TestContexts() {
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
  bounded.max_bytes = all.size() - 10;
  const std::string fewer = DecodeFramedEntities(*schema, {batch->Slice(0, 2), batch->Slice(2)}, bounded, &report).ValueOrDie();
  CHECK(report.rows == 2 && report.cut_by_size && fewer.ends_with(R"({"@type":"Pet","name":"Tom"}]})") && fewer.size() <= bounded.max_bytes);
  bounded.max_bytes = 40;
  CHECK(DecodeFramedEntities(*schema, {batch}, bounded, &report).status().IsCapacityError());

  // Names are data at every depth. None of them reads as a keyword, and no two of them become one.
  CHECK(LooksLikeKeyword("@id") && LooksLikeKeyword("_@id") && LooksLikeKeyword("__@") && LooksLikeKeyword("@"));
  CHECK(!LooksLikeKeyword("id") && !LooksLikeKeyword("_id") && !LooksLikeKeyword("a@b") && !LooksLikeKeyword("") && !LooksLikeKeyword("___"));
  const auto inner = arrow::struct_({arrow::field("@context", arrow::utf8()), arrow::field("_@context", arrow::utf8()), arrow::field("plain", arrow::utf8())});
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
           R"({"@context":{"@version":1.1,"@vocab":"urn:mcp:arrow:column:"},"@graph":[{"_@id":"a","__@id":"b",)"
           R"("s":{"_@context":"https://x.example/c","__@context":"d","plain":"e"},)"
           R"("m":{"_@graph":[{"_@context":"f","__@context":"g","plain":"h"}],"k":[]},"big":{"_@type":1,"___@type":2}}]})");
  // As plain JSON, where "@" means nothing, a value keeps its names.
  FastJsonWriter as_json;
  CHECK(WriteJsonValue(*names->column(2), 0, as_json).ok());
  CHECK_EQ(as_json.Finish(), R"({"@context":"https://x.example/c","_@context":"d","plain":"e"})");

  // Without metadata: blank nodes under the default vocabulary.
  const auto plain = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", arrow::int32())}), 1, {Array(arrow::int32(), "[7]")});
  CHECK_EQ(DecodeFramedEntities(*plain).ValueOrDie(), R"({"@context":{"@version":1.1,"@vocab":"urn:mcp:arrow:column:"},"@graph":[{"n":7}]})");

  // A context that was changed after it was pinned, a remote one, and a template over a missing column.
  const auto with = [&](std::vector<std::string> keys, std::vector<std::string> values) {
    return batch->ReplaceSchemaMetadata(arrow::key_value_metadata(std::move(keys), std::move(values)));
  };
  CHECK(!DecodeFramedEntities(*with({"jsonld:context", "jsonld:context_sha256"}, {R"({"@vocab":"https://evil.example/"})", context.sha256})).ok());
  CHECK(!DecodeFramedEntities(*with({"jsonld:context"}, {R"("https://evil.example/c.jsonld")"})).ok());
  CHECK(!DecodeFramedEntities(*with({"jsonld:subject_template"}, {"https://example.org/{nope}"})).ok());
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

  // A term that is no IRI is refused where it would be read as a keyword. As a literal it is text like any other.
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
  CHECK(quads.size() == 1);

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
    const auto statements = arrow::RecordBatch::Make(statements_schema, 10, {subjects.Finish().ValueOrDie(), predicates.Finish().ValueOrDie(),
                                                                              objects.Finish().ValueOrDie(), datatypes.Finish().ValueOrDie()});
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
  TestTemplateExpansion();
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
