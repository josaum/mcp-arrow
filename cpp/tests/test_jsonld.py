"""export_handle_jsonld: rows as JSON-LD 1.1, read back by an independent JSON-LD processor."""

import base64
import datetime as dt
import decimal
import hashlib
import json
import math
import os
import sqlite3
import urllib.parse
import urllib.request
import uuid

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import EXT, INPUTS, text_of

jsonld = pytest.importorskip("pyld.jsonld")

XSD = "http://www.w3.org/2001/XMLSchema#"
RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
CONTEXT = {"@vocab": "http://schema.org/", "employer": {"@id": "http://schema.org/worksFor", "@type": "@id"}, "born": {"@type": XSD + "date"}}
PEOPLE = """select 1 as id, 'Ada Lovelace' as name, 'https://example.org/org/7' as employer, '1815-12-10' as born, 'a/b c' as dept
            union all select 2, 'Grace', null, null, 'x' union all select null, 'Nobody', null, null, null"""


def export(server, handle: str, **arguments):
    return json.loads(text_of(server.ok("export_handle_jsonld", {"handleId": handle, **arguments})))


def triples(document) -> set:
    """What a JSON-LD processor makes of a document: (graph, subject, predicate, object, datatype or language)."""
    found = set()
    for graph, quads in jsonld.to_rdf(document).items():
        for quad in quads:
            thing = quad["object"]
            kind = thing.get("language") or thing.get("datatype") if thing["type"] == "literal" else "@id"
            subject = "_:" if quad["subject"]["type"] == "blank node" else quad["subject"]["value"]
            found.add((graph, subject, quad["predicate"]["value"], thing["value"], kind))
    return found


def nowhere(url, options=None):
    """A document loader for processors that must not fetch anything. It fails the test through the processor."""
    raise jsonld.JsonLdError(f"This test fetches nothing, and {url} was asked for", "jsonld.LoadDocumentError", {"url": url}, code="loading document failed")


jsonld.set_document_loader(nowhere)


def write(path, table: pa.Table):
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table)
    return path


def hold(server, path, table: pa.Table) -> str:
    """Has the server hold `table`, by way of a file it scans. Returns the handle."""
    return server.ok("scan_object_storage", {"uri": str(write(path, table))})["structuredContent"]["handleId"]


def held_schema(result) -> pa.Schema:
    described = result["structuredContent"]
    return flight.connect(described["flightLocation"]).do_get(flight.Ticket(described["handleId"].encode())).read_all().schema


def test_any_table_is_linked_data(server):
    """With nothing said about meaning, every column is a property in a vocabulary of this server's own."""
    held = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'Ada' as name, null as gone union all select 2, 'Grace', 3"})
    document = export(server, held["structuredContent"]["handleId"])
    number = {"@type": XSD + "integer"}  # so that one beyond 2^53, which JSON has to write as text, is a number as well
    assert document == {"@context": {"@version": 1.1, "@vocab": "urn:mcp:arrow:column:", "id": number, "gone": number},
                        "@graph": [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace", "gone": 3}]}
    assert triples(document) == {
        ("@default", "_:", "urn:mcp:arrow:column:id", "1", XSD + "integer"), ("@default", "_:", "urn:mcp:arrow:column:id", "2", XSD + "integer"),
        ("@default", "_:", "urn:mcp:arrow:column:name", "Ada", XSD + "string"), ("@default", "_:", "urn:mcp:arrow:column:name", "Grace", XSD + "string"),
        ("@default", "_:", "urn:mcp:arrow:column:gone", "3", XSD + "integer")}
    assert len(export(server, held["structuredContent"]["handleId"], maxRows=1)["@graph"]) == 1
    for wrong in (0, 1001, "all"):
        assert "maxRows" in server.refused("export_handle_jsonld", {"handleId": held["structuredContent"]["handleId"], "maxRows": wrong})

    # The answer that carried the handle is JSON-LD too: a dataset, with where it came from and until when it is there.
    described = held["structuredContent"]
    about = {(p, o) for _, s, p, o, _ in triples(described) if s == f"urn:mcp:arrow:{described['handleId']}"}
    assert (RDF_TYPE, "http://www.w3.org/ns/dcat#Dataset") in about and (RDF_TYPE, "http://www.w3.org/ns/prov#Entity") in about
    assert ("http://www.w3.org/ns/prov#hadPrimarySource", "sqlite://") in about and ("http://purl.org/dc/terms/valid", described["expiresAt"]) in about
    assert {kind for _, _, p, _, kind in triples(described) if p == "http://www.w3.org/ns/prov#generatedAtTime"} == {XSD + "dateTime"}


def test_where_a_table_came_from_can_be_followed(server, tmp_path):
    """The answers of a scan, a write and a later query make one graph. Its references lead from the last table back to the file."""
    lake = tmp_path / "a lake\u00a0{of} 100% #1 [é]?\u3000"  # a path can hold what an IRI cannot, and white space of any kind
    lake.mkdir()
    database = f"sqlite:///{tmp_path}/my shop.db"
    scanned = server.ok("scan_object_storage", {"uri": str(write(lake / "people.arrow", pa.table({"id": [1, 2]})))})["structuredContent"]
    wrote = server.ok("ingest_arrow_handle", {"handleId": scanned["handleId"], "uri": database, "table": "les\u202fgens"})["structuredContent"]
    queried = server.ok("query_database", {"uri": database, "sql": "select * from \"les\u202fgens\""})["structuredContent"]
    graph = set().union(*(triples(answer) for answer in (scanned, wrote, queried)))

    def follow(link: str, subject: str | None = None, thing: str | None = None) -> set:
        """What a link of PROV-O leads to from `subject`, or back to from `thing`."""
        found = [(s, o) for _, s, p, o, kind in graph if p == "http://www.w3.org/ns/prov#" + link and kind == "@id"]
        return {o for s, o in found if s == subject} if thing is None else {s for s, o in found if o == thing}

    [shop] = follow("wasDerivedFrom", queried["@id"])  # which of its tables the query read is not claimed: nobody looked into the SQL
    [people] = follow("atLocation", thing=shop)
    assert follow("generated", wrote["@id"]) == {people} and follow("used", wrote["@id"]) == {scanned["@id"]}
    assert follow("wasDerivedFrom", people) == {scanned["@id"]}
    [file] = follow("wasDerivedFrom", scanned["@id"])
    assert file.startswith("file:///") and urllib.request.url2pathname(urllib.parse.urlsplit(file).path) == str(lake / "people.arrow")
    assert shop == database.replace(" ", "%20") and people == shop + "#table=les%E2%80%AFgens"
    assert not set(' <>"{}|\\^`') & set(file + shop + people)
    for answer in (scanned, queried):
        assert follow("hadPrimarySource", answer["@id"]) == follow("wasDerivedFrom", answer["@id"])


def test_every_column_keeps_its_name_and_its_type(server, tmp_path):
    """The context the server writes says what JSON cannot: the datatype of a column, and an IRI for a name that makes none."""
    names = ["plain", "first name", "100%", "a/b", "a / b", "dc:title", "dc%3Atitle", "http://example.org/p", "_:b", "id:", "a#b", "what?", "count(*)", "größe", 'say "x"', "a\\b", "tab\there",
             "@id", "_@id", "urn", "http", "@vocab", "%", "_"]
    spaces = [chr(n) for n in range(128, 0xFFFF) if chr(n).isspace()] + ["\ufeff"]  # no-break, thin, ideographic: readers take an IRI with any of them for none
    names += [f"Prix{space}(€)" for space in spaces] + [f"Prix unitaire{space}/ TTC" for space in spaces]
    table = pa.table({name: pa.array([f"value of {name}"]) for name in names})
    document = export(server, hold(server, tmp_path / "names.arrow", table))
    escaped = {name: "_" + name if name.lstrip("_").startswith("@") else name for name in names}
    found = {predicate: thing for _, _, predicate, thing, _ in triples(document)}

    def quoted(name: str) -> str:
        return "".join(c if ord(c) > 127 and c not in spaces else urllib.parse.quote(c, safe="!$&'()*+,;=/@~") for c in name)

    assert found == {"urn:mcp:arrow:column:" + quoted(escaped[name]): f"value of {name}" for name in names}
    # Only a name that JSON-LD would read as an IRI is another one in the document, and one that looks like the outcome of that.
    row = document["@graph"][0]
    assert {name for name in names if escaped[name] not in row and "€" not in name and "TTC" not in name} == {"a / b", "dc:title", "http://example.org/p", "_:b", "id:"}
    assert row["dc%3Atitle"] == "value of dc:title" and row["dc%253Atitle"] == "value of dc%3Atitle"

    types = pa.table({
        "large": pa.array([5, 1552318223360004096], pa.int64()), "ratio": [3.0, 2.5], "price": pa.array([decimal.Decimal("3.50"), decimal.Decimal("0.00")], pa.decimal128(9, 2)),
        "born": [dt.date(1815, 12, 10), dt.date(1906, 12, 9)], "at": pa.array([dt.datetime(2024, 1, 15, 12)] * 2, pa.timestamp("s", "UTC")), "clock": [dt.time(1, 2, 3)] * 2,
        "took": pa.array([1500, -1], pa.duration("ms")), "raw": [b"\x00\xff", b""], "born_text": ["1815-12-10", "1906-12-09"], "yes": [True, False]})
    kinds = {(predicate.removeprefix("urn:mcp:arrow:column:"), thing, kind.removeprefix(XSD)) for _, _, predicate, thing, kind in triples(export(server, hold(server, tmp_path / "types.arrow", types)))}
    assert kinds == {("large", "5", "integer"), ("large", "1552318223360004096", "integer"), ("ratio", "3.0E0", "double"), ("ratio", "2.5E0", "double"), ("price", "3.50", "decimal"),
                     ("price", "0.00", "decimal"), ("born", "1815-12-10", "date"), ("born", "1906-12-09", "date"), ("at", "2024-01-15T12:00:00Z", "dateTime"), ("clock", "01:02:03.000000", "time"),
                     ("took", "PT1.500S", "duration"), ("took", "-PT0.001S", "duration"), ("raw", "AP8=", "base64Binary"), ("raw", "", "base64Binary"), ("born_text", "1815-12-10", "string"),
                     ("born_text", "1906-12-09", "string"), ("yes", "true", "boolean"), ("yes", "false", "boolean")}

    # An array is a set in JSON-LD. A list keeps its order, its repeated values, its nulls and its nesting all the same.
    lists = pa.table({"steps": [["wash", "rinse", "wash", None]], "matrix": [[[1, 2], [1, 2]]], "who": [{"name": "Ada", "tags": ["b", "a"]}]})
    said = {predicate.removeprefix("urn:mcp:arrow:column:"): (json.loads(thing), kind) for _, _, predicate, thing, kind in triples(export(server, hold(server, tmp_path / "lists.arrow", lists)))}
    literal_json = "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON"
    assert said == {"steps": (["wash", "rinse", "wash", None], literal_json), "matrix": ([[1, 2], [1, 2]], literal_json), "who": ({"name": "Ada", "tags": ["b", "a"]}, literal_json)}

    # A context can say nothing of some columns: of one without a name, of one that is called what the vocabulary starts with, and of a union, where each row has a type of its own.
    either = pa.UnionArray.from_dense(pa.array([0, 1, 2], pa.int8()), pa.array([0, 0, 0], pa.int32()), [pa.array([[3, 1, 3]]), pa.array([dt.date(1815, 12, 10)]), pa.array(["text"])])
    odd = pa.Table.from_arrays([pa.array([[2, 1, 2], None, []]), pa.array([2**60, 5, None]), either], names=["", "urn", "either"])
    document = export(server, hold(server, tmp_path / "odd.arrow", odd))
    kinds = sorted((predicate.removeprefix("urn:mcp:arrow:column:"), thing, kind.removeprefix(XSD)) for _, _, predicate, thing, kind in triples(document))
    assert kinds == [("", "[2,1,2]", literal_json), ("", "[]", literal_json), ("either", "1815-12-10", "date"), ("either", "[3,1,3]", literal_json), ("either", "text", "string"),
                     ("urn", "1152921504606846976", "integer"), ("urn", "5", "integer")]


def test_every_value_has_its_literal(server, tmp_path):
    """xsd:double has a text for the numbers that JSON does not have, and xsd:date has one for every year. What has none is counted, and not passed over."""
    nan, inf = float("nan"), float("inf")
    table = pa.table({"x": [nan, inf, -inf, 1.5e20], "half": pa.array([inf, None, nan, 0.5], pa.float16()), "day": pa.array([2**31 - 1, -(2**31), 11248738, 0], pa.int32()).cast(pa.date32()),
                      "at": pa.array([2**63 - 1, None, 971890963200 * 10**6, 0], pa.timestamp("us", "UTC"))})
    kinds = {name: [node.get("urn:mcp:arrow:column:" + name, [None])[0] for node in jsonld.expand(export(server, hold(server, tmp_path / "limits.arrow", table)))] for name in table.column_names}
    assert kinds == {name: [value and {"@type": XSD + kind, "@value": value} for value in values] for name, kind, values in (
        ("x", "double", ["NaN", "INF", "-INF", 1.5e20]), ("half", "double", ["INF", None, "NaN", 0.5]), ("day", "date", ["5881580-07-11", "-5877641-06-23", "32768-01-01", "1970-01-01"]),
        ("at", "dateTime", ["294247-01-10T04:00:54.775807Z", None, "32768-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z"]))}
    # A context of the table's own does not know of such numbers, so they say themselves what they are.
    own = export(server, hold(server, tmp_path / "own.arrow", table.select(["x"]).replace_schema_metadata({"jsonld:context": '{"@vocab":"https://example.org/"}'})))
    assert [node["https://example.org/x"][0] for node in jsonld.expand(own)] == [{"@type": XSD + "double", "@value": value} for value in ("NaN", "INF", "-INF")] + [{"@value": 1.5e20}]

    lists = server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / "lists.arrow", pa.table({"l": [[nan, 1.0], [inf], None], "s": [{"a": 2.0}, {"a": -inf}, {"a": None}]}))})
    assert json.loads(text_of(lists))["@graph"] == [{"l": [None, 1], "s": {"a": 2}}, {"l": [None], "s": {"a": None}}, {"s": {"a": None}}]
    assert [block["text"] for block in lists["content"][1:]] == ["3 of the numbers in lists, structs and maps are NaN or infinite. JSON has no such numbers, and the document has null there."]
    one = server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / "one.arrow", pa.table({"l": [[nan]] * 3})), "maxRows": 1})
    assert [block["text"] for block in one["content"][1:]] == ["This document has the first 1 of the table's 3 rows (maxRows). 1 of the numbers in lists, structs and maps is NaN or infinite. "
                                                               "JSON has no such numbers, and the document has null there."]


def test_subjects_types_and_a_context(server):
    held = server.ok("query_database", {"uri": "sqlite://", "sql": PEOPLE, "jsonldSubjectTemplate": "https://example.org/{+dept}/people/{id}{#name}",
                                        "jsonldType": "Person", "jsonldContext": CONTEXT})
    document = export(server, held["structuredContent"]["handleId"])
    assert document == {"@context": CONTEXT, "@graph": [
        {"@id": "https://example.org/a/b%20c/people/1#Ada%20Lovelace", "@type": "Person", "id": 1, "name": "Ada Lovelace", "employer": "https://example.org/org/7",
         "born": "1815-12-10", "dept": "a/b c"},
        {"@id": "https://example.org/x/people/2#Grace", "@type": "Person", "id": 2, "name": "Grace", "dept": "x"},
        {"@type": "Person", "name": "Nobody"},  # a row that cannot fill the template has no name of its own
    ]}
    ada = "https://example.org/a/b%20c/people/1#Ada%20Lovelace"
    found = triples(document)
    assert {(ada, RDF_TYPE, "http://schema.org/Person", "@id"), (ada, "http://schema.org/worksFor", "https://example.org/org/7", "@id"),
            (ada, "http://schema.org/born", "1815-12-10", XSD + "date"), (ada, "http://schema.org/name", "Ada Lovelace", XSD + "string")} <= {quad[1:] for quad in found}
    assert len(found) == 6 + 4 + 2

    # The table itself carries what it means, so any holder of it can say the same: the keys that the top of cpp/include/jsonld_arrow.hpp lists.
    metadata = {key.decode(): value.decode() for key, value in held_schema(held).metadata.items()}
    canonical = json.dumps(CONTEXT, sort_keys=True, separators=(",", ":"), ensure_ascii=False)  # RFC 8785, for a context like this one
    assert metadata == {"jsonld:layout": "framed_entities", "jsonld:subject_template": "https://example.org/{+dept}/people/{id}{#name}", "jsonld:type": "Person",
                        "jsonld:context": canonical, "jsonld:context_sha256": hashlib.sha256(canonical.encode()).hexdigest()}


def test_a_context_cannot_send_readers_elsewhere(start, server):
    """A context that names another context makes every reader fetch that URL. It is refused unless the operator listed it."""
    for context in ("https://schema.org", ["https://schema.org", {"a": "http://a.example/"}], {"@import": "https://schema.org"},
                    {"a": {"@id": "http://a.example/", "@context": "https://c.example/ctx"}}, {"@vocab": "http://schema.org/", "@context": ["https://c.example/ctx"]}):
        said = server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldContext": context})
        assert "refers to another context" in said, context
    assert "object, a list or a string" in server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldContext": 5})

    trusting = start("--allow-context", "https://schema.org")
    held = trusting.ok("query_database", {"uri": "sqlite://", "sql": "select 'Ada' as name", "jsonldContext": ["https://schema.org", {"id": "@id"}]})
    assert export(trusting, held["structuredContent"]["handleId"])["@context"] == ["https://schema.org", {"id": "@id"}]
    assert "refers to another context" in trusting.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldContext": "https://schema.org/docs/jsonldcontext.json"})


def test_templates(server):
    def subjects(template: str, sql: str) -> list:
        held = server.ok("query_database", {"uri": "sqlite://", "sql": sql, "jsonldSubjectTemplate": template})
        return [node.get("@id") for node in export(server, held["structuredContent"]["handleId"])["@graph"]]

    assert subjects("https://example.org/items/{id}", "select 7 as id union all select 8") == ["https://example.org/items/7", "https://example.org/items/8"]
    assert subjects("urn:isbn:{isbn}", "select '978-3-16-148410-0' as isbn") == ["urn:isbn:978-3-16-148410-0"]
    # A value is one path segment unless the template says it may be more (RFC 6570, levels 1 and 2).
    assert subjects("https://example.org/{name}", "select 'a/b?c#d é' as name") == ["https://example.org/a%2Fb%3Fc%23d%20%C3%A9"]
    assert subjects("https://example.org/{+name}", "select 'a/b?c#d é' as name") == ["https://example.org/a/b?c#d%20%C3%A9"]
    assert subjects("https://example.org/doc{#name}", "select 'part 1' as name") == ["https://example.org/doc#part%201"]
    assert subjects("https://example.org/{a}/{b}/{a}", "select 1 as a, 2.5 as b") == ["https://example.org/1/2.5/1"]
    assert subjects("https://example.org/a%20b/é/{id}", "select 1 as id") == ["https://example.org/a%20b/%C3%A9/1"]
    assert subjects("https://example.org/{first%20name}/{user%2Did}", "select 'Ada' as \"first name\", 7 as \"user-id\"") == ["https://example.org/Ada/7"]

    for template, says in [("", "it is empty"), ("https://example.org/{", "never closed"), ("https://example.org/{?id}", "not supported"),
                           ("https://example.org/{id*}", "URI template"), ("https://example.org/{}", "URI template"), ("https://example.org/a b/{id}", "spaces"),
                           ("https://example.org/<{id}>", "percent-encode"), ("https://example.org/100%/{id}", "percent-encode"), ("https://example.org/}{id}", "URI template")]:
        said = server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldSubjectTemplate": template})
        assert says in said, (template, said)


QUADS = [
    ("https://example.org/people/1", "http://schema.org/name", "Ada", XSD + "string", None, None),
    ("https://example.org/people/1", RDF_TYPE, "http://schema.org/Person", None, None, None),
    ("https://example.org/people/1", "http://schema.org/knows", "https://example.org/people/2", None, None, None),
    ("https://example.org/people/1", "http://schema.org/knows", "_:someone", None, None, None),
    ("https://example.org/people/1", "http://schema.org/birthDate", "1815-12-10", XSD + "date", None, None),
    ("https://example.org/people/2", "http://schema.org/name", "Grace", None, "en", "https://example.org/graphs/navy"),
    ("https://example.org/people/2", "http://schema.org/name", "Grace", None, "en", "https://example.org/graphs/navy"),  # said twice, meant once
    ("https://example.org/people/2", "http://schema.org/rank", "Rear admiral", None, "en-US", "https://example.org/graphs/navy"),
    ("_:someone", "http://schema.org/name", "quote \" and \\ and \n", XSD + "string", None, None),
]


def literal(value: str | None) -> str:
    return "null" if value is None else "'" + value.replace("'", "''") + "'"


def test_quads(server):
    """A table of RDF quads, one statement a row, comes out as the graph those statements make."""
    sql = " union all ".join("select " + ", ".join(f"{literal(value)} as {name}" for name, value in zip(("subject", "predicate", "object", "object_datatype", "object_language", "graph"), quad))
                             for quad in QUADS)
    held = server.ok("query_database", {"uri": "sqlite://", "sql": sql, "jsonldLayout": "rdf_quads"})
    document = export(server, held["structuredContent"]["handleId"])
    lowered = json.loads(json.dumps(document).replace('"en-US"', '"en-us"'))  # a processor writes language tags in lower case
    assert isinstance(document, list) and jsonld.expand(document) == lowered  # already in expanded form: no context needed to read it

    expected = set()
    for subject, predicate, thing, datatype, language, graph in QUADS:
        kind = language.lower() if language else datatype or "@id"
        expected.add((graph or "@default", "_:" if subject.startswith("_:") else subject, predicate, "_:b0" if thing == "_:someone" else thing, kind))
    found = {(graph, subject, predicate, "_:b0" if kind == "@id" and thing.startswith("_:") else thing, kind.lower() if kind not in ("@id",) and not kind.startswith("http") else kind)
             for graph, subject, predicate, thing, kind in triples(document)}
    assert found == expected
    few = server.ok("export_handle_jsonld", {"handleId": held["structuredContent"]["handleId"], "maxRows": 3})
    assert len(triples(json.loads(text_of(few)))) == 3 and few["content"][1]["text"] == "This document has the first 3 of the table's 9 rows (maxRows)."

    assert "framed_entities or rdf_quads" in server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldLayout": "turtle"})


def test_a_description_that_does_not_fit_does_not_undo_the_statement(server, tmp_path):
    """Whether the JSON-LD description fits is known when the statement has run. The answer is then its result, and says what was left out."""
    for arguments, says in [({"sql": "select 1 as id", "jsonldLayout": "rdf_quads"}, "needs a column named 'subject'"),
                            ({"sql": "select 's' as subject, 'p' as predicate", "jsonldLayout": "rdf_quads"}, "needs a column named 'object'"),
                            ({"sql": "select 1 as subject, 'p' as predicate, 'o' as object", "jsonldLayout": "rdf_quads"}, "must be text"),
                            ({"sql": "select 1 as id", "jsonldSubjectTemplate": "https://example.org/{nope}", "jsonldType": "Thing"}, "uses 'nope', and the result has no single column of that name"),
                            ({"sql": "select 1 as id", "jsonldSubjectTemplate": "{id}"}, "cannot give an absolute IRI"),
                            ({"sql": "select 1 as id", "jsonldSubjectTemplate": "customer/{id}"}, "Start it with one, as in https://example.org/{id}."),
                            ({"sql": "select 1 as id", "jsonldType": "Sales Order"}, "jsonldType has a space or another character that no IRI has")]:
        result = server.ok("query_database", {"uri": "sqlite://", **arguments})
        assert "It is held without the JSON-LD description, which does not fit it: " in text_of(result) and says in text_of(result)
        assert not any(key.startswith(b"jsonld:") for key in held_schema(result).metadata or {})  # none of it, rather than the half that fits

    db = tmp_path / "orders.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table orders (id integer primary key, item text)")
    ordered = server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": "insert into orders (item) values ('tea') returning id, item", "jsonldSubjectTemplate": "https://example.org/order/{order_id}"})
    assert ordered["structuredContent"]["rowCount"] == 1 and "uses 'order_id'" in text_of(ordered)
    with sqlite3.connect(db) as connection:
        assert connection.execute("select * from orders").fetchall() == [(1, "tea")]

    # What can be known before is said before, and nothing runs.
    for wrong in ({"jsonldSubjectTemplate": "https://example.org/{"}, {"jsonldType": "@id"}, {"jsonldContext": {"x": "y" * 300_000}}, {"jsonldLayout": "turtle"}):
        server.refused("query_database", {"uri": f"sqlite:///{db}", "sql": "delete from orders", **wrong})
    with sqlite3.connect(db) as connection:
        assert connection.execute("select count(*) from orders").fetchone() == (1,)


def test_a_row_is_named_by_an_absolute_iri(server, tmp_path):
    """JSON-LD readers drop a row with any other name, or a reference to one, without a word. So the export says which row it is, and what its name would be."""
    rows = "select 'https://example.org/1' as iri, 7 as n union all select 'n/a', 8"

    def subjects(**description):
        return server.tool("export_handle_jsonld", {"handleId": server.ok("query_database", {"uri": "sqlite://", "sql": rows, **description})["structuredContent"]["handleId"]})

    assert "Row 1 of the table has 'n/a' as an @id, where an absolute IRI" in text_of(subjects(jsonldSubjectTemplate="{+iri}"))
    refers = pa.schema([pa.field("boss", pa.string(), metadata={"jsonld:iri_template": "{+iri}"})])
    batches = [pa.record_batch([pa.array(names, pa.string())], refers) for names in (["https://example.org/7", None], ["ada"])]
    with pa.ipc.new_file(tmp_path / "bosses.arrow", refers) as writer:
        for batch in batches:
            writer.write_batch(batch)
    held = server.ok("scan_object_storage", {"uri": str(tmp_path / "bosses.arrow")})["structuredContent"]["handleId"]
    assert "Row 2 of the table has 'ada' as an @id" in server.refused("export_handle_jsonld", {"handleId": held})
    # A blank node can have a label, and a context can say what a name is relative to.
    for description, first in (({"jsonldSubjectTemplate": "_:row{n}"}, "_:"),
                               ({"jsonldSubjectTemplate": "people/{n}", "jsonldContext": {"@base": "https://example.org/", "@vocab": "urn:x:"}}, "https://example.org/people/7")):
        found = triples(json.loads(text_of(subjects(**description))))
        assert (first, "7") in {(subject, thing) for _, subject, _, thing, _ in found} and len(found) == 4, found
    # A base that a later context takes back is none: the description is not taken, and the answer says why.
    cleared_base = server.ok("query_database", {"uri": "sqlite://", "sql": rows, "jsonldSubjectTemplate": "people/{n}", "jsonldContext": [{"@base": "https://example.org/"}, {"@base": None}]})
    assert "jsonldSubjectTemplate cannot give an absolute IRI" in text_of(cleared_base), text_of(cleared_base)
    for context, base in (([{"@base": "https://first.example/", "@vocab": "urn:x:"}, {"@base": "https://last.example/"}], "https://last.example/"),
                          ([{"@base": "https://first.example/"}, None, {"@base": "https://last.example/", "@vocab": "urn:x:"}], "https://last.example/")):
        found = triples(json.loads(text_of(subjects(jsonldSubjectTemplate="people/{n}", jsonldContext=context))))
        assert (base + "people/7", "7") in {(subject, thing) for _, subject, _, thing, _ in found}, found
    # Without a column in it a template is right for one row, or for many about one thing. Of many the answer says so.
    one = {"jsonldSubjectTemplate": "https://example.org/article/7"}
    assert "names no column, so all rows are about one thing" in text_of(server.ok("query_database", {"uri": "sqlite://", "sql": rows, **one}))
    assert "names no column" not in text_of(server.ok("query_database", {"uri": "sqlite://", "sql": rows + " limit 1", **one}))


def test_a_file_says_what_it_means_and_is_checked(server, tmp_path):
    """Files made elsewhere can carry the same keys. Their context is trusted only as far as its digest goes."""
    context = json.dumps({"@vocab": "http://schema.org/"}, sort_keys=True, separators=(",", ":"))
    pin = hashlib.sha256(context.encode()).hexdigest()

    def exported(name: str, metadata: dict):
        table = pa.table({"id": [1, 2], "name": ["Ada", "Grace"]}).replace_schema_metadata(metadata)
        with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        handle = server.ok("scan_object_storage", {"uri": str(tmp_path / name)})["structuredContent"]["handleId"]
        return server.tool("export_handle_jsonld", {"handleId": handle})

    good = exported("good.arrow", {"jsonld:layout": "framed_entities", "jsonld:subject_template": "https://example.org/p/{id}", "jsonld:context": context, "jsonld:context_sha256": pin})
    assert json.loads(text_of(good)) == {"@context": {"@vocab": "http://schema.org/"}, "@graph": [
        {"@id": "https://example.org/p/1", "id": 1, "name": "Ada"}, {"@id": "https://example.org/p/2", "id": 2, "name": "Grace"}]}
    # The digest is of the context's canonical form, so spacing and key order do not matter, and its content does.
    spaced = exported("spaced.arrow", {"jsonld:context": '{ "@vocab" :\n "http://schema.org/" }', "jsonld:context_sha256": pin})
    assert json.loads(text_of(spaced))["@context"] == {"@vocab": "http://schema.org/"}
    assert json.loads(text_of(exported("unpinned.arrow", {"jsonld:context": context})))["@graph"][0] == {"id": 1, "name": "Ada"}

    for name, metadata, says in [
        ("swapped.arrow", {"jsonld:context": '{"@vocab":"http://evil.example/"}', "jsonld:context_sha256": pin}, "jsonld:context_sha256 does not match"),
        ("remote.arrow", {"jsonld:context": '"https://schema.org"'}, "refers to another context"),
        ("broken.arrow", {"jsonld:context": "{broken"}, "not valid JSON"),
        ("layout.arrow", {"jsonld:layout": "something_else"}, "framed_entities or rdf_quads"),
        ("column.arrow", {"jsonld:subject_template": "https://example.org/p/{missing}"}, "no single column named 'missing'"),
        ("quads.arrow", {"jsonld:layout": "rdf_quads"}, "needs a column named 'subject'"),
    ]:
        refused = exported(name, metadata)
        assert refused.get("isError") and says in text_of(refused), (name, text_of(refused))


def test_values_of_every_type_are_json(server, tmp_path):
    """Whatever the column types, the document parses, and a JSON-LD processor reads it."""
    from test_transports import every_type

    table = every_type()
    document = export(server, hold(server, tmp_path / "every.arrow", table))
    assert len(document["@graph"]) == table.num_rows
    assert set(document["@graph"][0]) <= {urllib.parse.quote(name, safe="()*,") if ":" in name else name for name in table.column_names}
    assert jsonld.expand(document)  # no key or value in it trips the processor


def as_json(value):
    """A value as pyarrow gives it, as JSON has it: numbers that keep their digits, and text for what JSON has no form for."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value if abs(value) < 2**53 else str(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, decimal.Decimal):
        return f"{value:f}"
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%S.%f") + ("Z" if value.tzinfo else "")
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat() if isinstance(value, dt.date) else value.strftime("%H:%M:%S.%f")
    if isinstance(value, dt.timedelta):
        micros = value // dt.timedelta(microseconds=1)
        return f"{'-' if micros < 0 else ''}PT{abs(micros) // 10**6}.{abs(micros) % 10**6:06}S"
    if isinstance(value, dict):
        return {name: as_json(member) for name, member in value.items()}
    if isinstance(value, list) and value and isinstance(value[0], tuple):  # a map
        keys = [key for key, _ in value]
        whole = all(isinstance(key, str) for key in keys) and len(set(keys)) == len(keys)
        return {key: as_json(item) for key, item in value} if whole else [{"key": as_json(key), "value": as_json(item)} for key, item in value]
    assert isinstance(value, list), type(value)
    return [as_json(item) for item in value]


def test_rows_say_what_pyarrow_reads(server, tmp_path):
    """The rows in a message, against pyarrow's own reading of the same table."""
    D = decimal.Decimal
    moment = dt.datetime(2024, 1, 15, 12, 0, 1, 5)
    three = pa.array([0, None, 2], pa.int8())
    table = pa.table({
        "int64": pa.array([2**53 - 1, -(2**63), None]), "uint64": pa.array([2**64 - 1, 0, 1], pa.uint64()), "float": [0.1, float("nan"), float("-inf")], "half": pa.array([0.5, None, 65504.0], pa.float16()),
        "small decimal": pa.array([D("1E-10"), D("-1.5E-7"), D(0)], pa.decimal128(20, 10)), "round decimal": pa.array([D("1200"), D("-99900"), None], pa.decimal128(5, -2)),
        "date": [dt.date(1, 1, 1), None, dt.date(9999, 12, 31)], "time": pa.array([dt.time(23, 59, 59, 999_999), dt.time(0), None], pa.time64("us")), "at": pa.array([moment, None, moment], pa.timestamp("us")),
        "at utc": pa.array([moment, None, moment], pa.timestamp("us", "UTC")), "took": pa.array([1_500_000, -1, None], pa.duration("us")), "bytes": [b"", b"\x00\xff", None], "view": pa.array([b"0123456789abcdef", b"x", None], pa.binary_view()),
        "uuid": pa.array([uuid.UUID(int=1).bytes, None, uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8").bytes], pa.uuid()),
        "bool8": pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, 0, None], pa.int8())), "json": pa.ExtensionArray.from_storage(pa.json_(), pa.array(['{"a": "\\""}', None, "[1]"])),
        "coded": pa.DictionaryArray.from_arrays(three, pa.array(["a", "b", None])), "coded large": pa.DictionaryArray.from_arrays(three, pa.array([2**60, 1, -5])),
        "runs": pa.RunEndEncodedArray.from_arrays(pa.array([1, 3], pa.int16()), pa.array(["tea", 'a "b"'])), "runs of lists": pa.RunEndEncodedArray.from_arrays(pa.array([2, 3], pa.int32()), pa.array([[1, 2], None])),
        "dense": pa.UnionArray.from_dense(pa.array([0, 1, 0], pa.int8()), pa.array([0, 0, 1], pa.int32()), [pa.array([5, None]), pa.array(['v"w'])], ["i", "s"]),
        "sparse": pa.UnionArray.from_sparse(pa.array([1, 0, 1], pa.int8()), [pa.array([5, 6, 7]), pa.array(["x", "y", None])], ["i", "s"]),
        "lists": pa.array([[1, None], [], None], pa.list_view(pa.int32())), "map": pa.array([[("k", 1), ("l", None)], [("k", 1), ("k", 2)], [("", 0)]], pa.map_(pa.string(), pa.int32())),
        "map of numbers": pa.array([[(1, "a")], [], None], pa.map_(pa.int64(), pa.string())), "struct": [{"x": 1, "y": {"z": D("1.0")}}, None, {"x": None, "y": None}],
    })
    whole = {EXT: {"version": "1.0.0", "transports": ["flight-grpc"], "inlineThresholdBytes": 1 << 20}}
    got = server.ok("scan_object_storage", {"uri": str(write(tmp_path / "values.arrow", table))}, meta=whole)["structuredContent"]["rows"]
    for name in table.column_names:
        assert [row[name] for row in got] == [as_json(value) for value in table[name].to_pylist()], name


def test_an_export_is_for_reading(server, tmp_path):
    """The document is bounded, holds whole rows only, and says what it left out."""
    small = hold(server, tmp_path / "small.arrow", pa.table({"id": list(range(120))}))
    whole = server.ok("export_handle_jsonld", {"handleId": small, "maxRows": 120})
    assert len(whole["content"]) == 1 and len(json.loads(text_of(whole))["@graph"]) == 120  # all of it: nothing more to say
    some = server.ok("export_handle_jsonld", {"handleId": small})
    assert len(json.loads(text_of(some))["@graph"]) == 50 and some["content"][1]["text"] == "This document has the first 50 of the table's 120 rows (maxRows)."

    wide = hold(server, tmp_path / "wide.arrow", pa.table({"id": list(range(400)), "text": ["x" * 2_000] * 400}))
    cut = server.ok("export_handle_jsonld", {"handleId": wide, "maxRows": 400})
    nodes = json.loads(text_of(cut))["@graph"]
    assert len(text_of(cut)) <= 256_000 and 100 < len(nodes) < 400 and [node["id"] for node in nodes] == list(range(len(nodes)))
    assert all(len(node["text"]) == 2_000 for node in nodes)  # rows are left out, never shortened
    assert cut["content"][1]["text"] == f"This document has the first {len(nodes)} rows of the table: more did not fit in the 256.0 kB an export may be. Read the rest by the handle."

    huge = hold(server, tmp_path / "huge.arrow", pa.table({"text": ["x" * 300_000], "list": [list(range(50_000))]}))
    said = server.refused("export_handle_jsonld", {"handleId": huge})
    assert "The first row alone" in said and "Read the table by its handle instead" in said

    statement = ("https://example.org/s", "https://example.org/p", "y" * 1_000)
    quads = pa.table({"subject": [statement[0]] * 500, "predicate": [statement[1]] * 500, "object": [f"{n} {statement[2]}" for n in range(500)],
                      "object_datatype": ["http://www.w3.org/2001/XMLSchema#string"] * 500}).replace_schema_metadata({"jsonld:layout": "rdf_quads"})
    cut = server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / "quads.arrow", quads), "maxRows": 500})
    values = json.loads(text_of(cut))[0]["https://example.org/p"]
    assert len(text_of(cut)) <= 256_000 and 100 < len(values) < 500 and "more did not fit" in cut["content"][1]["text"]

    # What takes the room is what is named: a context can be too long by itself, with rows or without.
    for rows in (2, 0):
        crowded = pa.table({"id": pa.array(range(rows), pa.int64())}).replace_schema_metadata({"jsonld:context": json.dumps({f"term{n}": f"https://example.org/{n}" for n in range(8_000)})})
        assert "The JSON-LD context of the table takes" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / f"crowded{rows}.arrow", crowded)})

    # A cell can be tiny in the table and endless as text. Finding that out takes no memory, and no time.
    nulls = pa.LargeListArray.from_arrays(pa.array([0, 1 << 40], pa.int64()), pa.NullArray.from_buffers(pa.null(), 1 << 40, [None]))
    endless = pa.table({"id": [1], "nulls": nulls})
    with pa.ipc.new_file(tmp_path / "endless.arrow", endless.schema, options=pa.ipc.IpcWriteOptions(allow_64bit=True)) as writer:
        writer.write_table(endless)
    offered = {EXT: {"version": "1.0.0", "transports": ["flight-grpc"]}}
    answer = server.ok("scan_object_storage", {"uri": str(tmp_path / "endless.arrow")}, meta=offered)
    assert "rows" not in answer["structuredContent"] and answer["_meta"][EXT]["transport"]["kind"] == "flight" and '"[1099511627776 items]"' in text_of(answer)
    assert "The first row alone" in server.refused("export_handle_jsonld", {"handleId": answer["structuredContent"]["handleId"]})


def test_the_rows_that_are_missing_are_mentioned_whoever_holds_them(start, tmp_path):
    """An export of a handle that another server holds says as well that the table goes on."""
    holder, reader = start("--inline-threshold", "0"), start()
    for name, batches in (("one", 1), ("many", 60)):
        path = tmp_path / f"{name}.arrow"
        table = pa.table({"id": pa.array(range(60), pa.int64())})
        with pa.ipc.new_file(path, table.schema) as writer:
            writer.write_table(table, max_chunksize=60 // batches)
        envelope = holder.ok("scan_object_storage", {"uri": str(path)}, meta={EXT: {"version": "1.0.0", "transports": ["flight-grpc"]}})["_meta"][EXT]
        for count, note in ((1, ["This document has the first 1 row of the table, and the table has more (maxRows)."]), (59, ["This document has the first 59 rows of the table, and the table has more (maxRows)."]),
                            (60, []), (100, [])):
            result = reader.ok("export_handle_jsonld", {"handleId": envelope["handleId"], "maxRows": count}, meta={INPUTS: {envelope["handleId"]: envelope}})
            assert [node["id"] for node in json.loads(text_of(result))["@graph"]] == list(range(min(count, 60)))
            assert [block["text"] for block in result["content"][1:]] == note, (name, count)


def no_name_twice(text: str):
    """Parses JSON, and fails if any object in it has the same name twice."""
    def one(pairs):
        names = [name for name, _ in pairs]
        assert len(names) == len(set(names)), f"an object has a name twice: {names}"
        return dict(pairs)

    return json.loads(text, object_pairs_hook=one)


def test_names_in_the_data_are_never_keywords(server, tmp_path):
    """A column, a struct field or a map key that looks like a JSON-LD keyword is data. No reader takes it for
    one: nothing in a row can name the row, give it a type, or send whoever reads the document to fetch a context."""
    table = pa.table({
        "details": pa.array([{"@context": "https://unapproved.example/context", "@id": "https://example.org/victim", "name": "Ada"}],
                            pa.struct([("@context", pa.string()), ("@id", pa.string()), ("name", pa.string())])),
        "tags": pa.array([[("@context", "https://unapproved.example/map"), ("@type", "https://example.org/Admin"), ("k", "v")]], pa.map_(pa.string(), pa.string())),
        "deep": pa.array([[{"@graph": "x", "inner": {"@reverse": "y", "_@reverse": "z"}}]],
                         pa.list_(pa.struct([("@graph", pa.string()), ("inner", pa.struct([("@reverse", pa.string()), ("_@reverse", pa.string())]))]))),
        "@id": ["first"], "_@id": ["second"], "__@id": ["third"], "_plain": ["fourth"],
    })
    row = {
        "details": {"_@context": "https://unapproved.example/context", "_@id": "https://example.org/victim", "name": "Ada"},
        "tags": {"_@context": "https://unapproved.example/map", "_@type": "https://example.org/Admin", "k": "v"},
        "deep": [{"_@graph": "x", "inner": {"_@reverse": "y", "__@reverse": "z"}}],
        "_@id": "first", "__@id": "second", "___@id": "third", "_plain": "fourth",  # one more "_" each, so no two names become one
    }
    names = {("_@id", "first"), ("__@id", "second"), ("___@id", "third"), ("_plain", "fourth")}
    inside = {("_@context", "https://unapproved.example/context"), ("_@id", "https://example.org/victim"), ("name", "Ada"), ("_@context", "https://unapproved.example/map"),
              ("_@type", "https://example.org/Admin"), ("k", "v"), ("_@graph", "x"), ("_@reverse", "y"), ("__@reverse", "z")}

    def read(name: str, held: pa.Table, vocabulary: str) -> set:
        document = no_name_twice(text_of(server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / name, held)})))
        assert document["@graph"] == [row]
        found = set()
        for quads in jsonld.to_rdf(document).values():  # with a loader that fails the test
            for quad in quads:
                assert quad["subject"]["type"] == "blank node" and quad["predicate"]["value"].startswith(vocabulary), quad
                if quad["object"]["type"] == "literal":
                    found.add((quad["predicate"]["value"].removeprefix(vocabulary), quad["object"]["value"]))
        return found

    # Under the context the server writes, what is nested is one JSON literal. Under the table's own it is nodes, with properties.
    found = read("names.arrow", table, "urn:mcp:arrow:column:")
    assert {(name, value) for name, value in found if name in names or (name, value) in names} == names
    assert {name: json.loads(value) for name, value in found - names} == {name: row[name] for name in ("details", "tags", "deep")}
    assert read("own.arrow", table.replace_schema_metadata({"jsonld:context": '{"@vocab":"https://example.org/v#"}'}), "https://example.org/v#") == names | inside

    # In a table of statements the terms are the keys. One that is no IRI is refused, not written where a keyword would be read.
    for column, value in (("predicate", "@context"), ("predicate", "name"), ("subject", "@id"), ("graph", "@graph"), ("object_datatype", "@json")):
        terms = {"subject": "https://example.org/s", "predicate": "https://example.org/p", "object": "https://unapproved.example/context", "object_datatype": None, "graph": None}
        statements = pa.table({name: pa.array([value if name == column else term], pa.string()) for name, term in terms.items()})
        said = server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / f"{column}.arrow", statements.replace_schema_metadata({"jsonld:layout": "rdf_quads"}))})
        assert f"has '{value}' as its {column}, where an absolute IRI" in said, said
    # Nor is one with white space in it, of whatever kind, or a language that is no language tag. The row that is named is the row of the table, not of the batch it came in.
    for column, value in (("subject", "https://example.org/a\u00a0b"), ("object", "https://example.org/a\u3000b"), ("object_language", "en_US"), ("object_language", "en US")):
        terms = {"subject": "https://example.org/s", "predicate": "https://example.org/p", "object": "https://example.org/o", "object_language": None}
        statements = pa.table({name: pa.array([value if name == column and row == 25 else term for row in range(40)], pa.string()) for name, term in terms.items()})
        schema = statements.schema.with_metadata({"jsonld:layout": "rdf_quads"})
        with pa.ipc.new_file(tmp_path / "wrong.arrow", schema) as writer:
            writer.write_table(statements.cast(schema), max_chunksize=10)
        held = server.ok("scan_object_storage", {"uri": str(tmp_path / "wrong.arrow")})["structuredContent"]["handleId"]
        assert f"Row 25 of the rdf_quads table has '{value}' as its {column}" in server.refused("export_handle_jsonld", {"handleId": held})

    # The rows in a message keep the names they have, and are a literal to JSON-LD: nothing in them is read as a term.
    offered = {EXT: {"version": "1.0.0", "transports": []}}
    answer = server.ok("query_database", {"uri": "sqlite://", "sql": "select 'https://unapproved.example/rows' as \"@context\", 1 as \"@id\", 2 as \"@graph\", 3 as \"has space\""}, meta=offered)
    described = answer["structuredContent"]
    assert described["rows"] == [{"@context": "https://unapproved.example/rows", "@id": 1, "@graph": 2, "has space": 3}] and '"@context":"https://unapproved.example/rows"' in text_of(answer)
    literals = [json.loads(thing) for _, _, predicate, thing, _ in triples(described) if predicate.endswith("#rows")]
    assert literals == [described["rows"]]


def test_a_document_is_as_long_as_it_is_written(server, tmp_path):
    """What may be exported is measured as written: text that takes more room in JSON than in the table is not let through at its length in the table."""
    def quads(objects: list, subjects: list | None = None) -> pa.Table:
        count = len(objects)
        return pa.table({"subject": subjects or ["https://example.org/s"] * count, "predicate": ["https://example.org/p"] * count, "object": objects,
                         "object_datatype": [XSD + "string"] * count}).replace_schema_metadata({"jsonld:layout": "rdf_quads"})

    # A control character is one byte in the table and six in JSON.
    grows = server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / "grows.arrow", quads([f"{n}" + "\x01" * 10_000 for n in range(40)])), "maxRows": 40})
    values = json.loads(text_of(grows))[0]["https://example.org/p"]
    assert len(text_of(grows).encode()) <= 256_000 and len(values) == 4 and {value["@value"][0] for value in values} == set("0123")
    assert grows["content"][1]["text"].startswith("This document has the first 4 rows of the table: more did not fit")
    alone = server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "alone.arrow", quads(["\x01" * 100_000]))})
    assert "The first statement alone" in alone and "Read the table by its handle instead" in alone

    # And what is written once is counted once: a long subject that five hundred statements share does not use the room up.
    subject = "https://example.org/" + "s" * 1_000
    shared = server.ok("export_handle_jsonld", {"handleId": hold(server, tmp_path / "shared.arrow", quads([f"value {n}" for n in range(500)], [subject] * 500)), "maxRows": 500})
    assert len(shared["content"]) == 1 and len(json.loads(text_of(shared))[0]["https://example.org/p"]) == 500


def test_a_list_is_no_part_of_an_iri(server, need):
    """A subject template takes values that have a text. A list has none, and the table is held without the description."""
    need("duckdb")
    held = server.ok("query_database", {"uri": "duckdb://", "sql": "select [1, 2] as id, 'x' as name", "jsonldSubjectTemplate": "https://example.org/{id}"})
    assert "uses 'id', and a value of type list<" in text_of(held) and "has no text for an IRI" in text_of(held)
    assert "It is held without the JSON-LD description" in text_of(held) and held["structuredContent"]["rowCount"] == 1


def test_a_context_that_makes_a_keyword_of_a_column(server, tmp_path):
    """Contexts like schema.org's call @id "id". Over a table with a column id, its values would name the rows, and a reader gives up on a number there."""
    context = {"@vocab": "http://schema.org/", "id": "@id", "kind": {"@id": "@type"}}
    for sql, column in (("select 1 as id, 'Ada' as name", "id"), ("select 'x y' as kind, 'Ada' as name", "kind")):
        held = server.ok("query_database", {"uri": "sqlite://", "sql": sql, "jsonldContext": context})
        assert f"It is held without the JSON-LD description, which does not fit it: The context calls column '{column}' @" in text_of(held), text_of(held)
        assert jsonld.to_rdf(export(server, held["structuredContent"]["handleId"]))  # as a table without one
    fine = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as n, 'Ada' as name", "jsonldContext": context, "jsonldSubjectTemplate": "https://example.org/p/{n}"})
    assert "description" not in text_of(fine) and len(triples(export(server, fine["structuredContent"]["handleId"]))) == 2
    # A null among several contexts takes back what those before it said: "id" is an ordinary word after it.
    again = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'Ada' as name", "jsonldContext": [{"id": "@id"}, None, {"@vocab": "http://schema.org/"}]})
    assert "description" not in text_of(again) and {p for _, _, p, _, _ in triples(export(server, again["structuredContent"]["handleId"]))} == {"http://schema.org/id", "http://schema.org/name"}
    # A word for a word for a keyword is one as well, in whatever order they are written.
    for chained in ({"id": "identifier", "identifier": "@id"}, [{"identifier": {"@id": "@id"}}, {"id": "identifier", "@vocab": "http://schema.org/"}]):
        held = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'Ada' as name", "jsonldContext": chained})
        assert "The context calls column 'id' @id" in text_of(held), text_of(held)
    # A context settles its words when it is read: "b" stays what "a" was then, whatever a later context makes of "a".
    settled = [{"a": "https://example.org/a", "b": "a"}, {"a": "@id", "id": "b", "@vocab": "http://schema.org/"}]
    kept = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'Ada' as name", "jsonldContext": settled, "jsonldSubjectTemplate": "https://example.org/p/{id}"})
    assert "description" not in text_of(kept), text_of(kept)
    # And it means inside a struct what it means in a row.
    inside = pa.table({"author": [{"id": 1, "name": "Ada"}], "title": ["Notes"]}).replace_schema_metadata({"jsonld:context": json.dumps(context)})
    assert "The context calls field 'id' @id" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "inside.arrow", inside)})
    # Not inside a value that the context reads as JSON as it is: nothing in there is a word of the context.
    literal = {**context, "author": {"@type": "@json"}}
    as_json = export(server, hold(server, tmp_path / "literal.arrow", inside.replace_schema_metadata({"jsonld:context": json.dumps(literal)})))
    assert any('"id":1' in o for _, _, p, o, _ in triples(as_json) if p.endswith("/author")), triples(as_json)
    # Nor inside a value that has a context of its own, where "id" is what that one says.
    scoped = {**context, "author": {"@id": "http://schema.org/author", "@context": {"id": "http://schema.org/identifier"}}}
    own = export(server, hold(server, tmp_path / "scoped.arrow", inside.replace_schema_metadata({"jsonld:context": json.dumps(scoped)})))
    assert any(p == "http://schema.org/identifier" and o == "1" for _, _, p, o, _ in triples(own)), triples(own)
    # Nor the keys of a map by language, which are no words of the context: "id" is Indonesian.
    by_language = {**context, "en": {"@type": "@id"}, "labels": {"@container": "@language"}}  # nor is "en" a property there
    labelled = pa.table({"labels": [{"id": "Nama", "en": "Name"}], "title": ["Notes"]}).replace_schema_metadata({"jsonld:context": json.dumps(by_language)})
    assert {(o, lang) for _, _, p, o, lang in triples(export(server, hold(server, tmp_path / "labels.arrow", labelled))) if p.endswith("/labels")} == {("Nama", "id"), ("Name", "en")}
    # A set or a list is no map: what is in it is read as anywhere. Nor are the keys of a map by index words of the context, and
    # what is under them is read.
    linked = {"@vocab": "http://schema.org/", "homepage": {"@type": "@id"}, "authors": {"@container": "@set"}, "byRole": {"@container": "@index"}}
    for column, cell in (("authors", [{"homepage": "not a link"}]), ("byRole", {"homepage": {"homepage": "not a link"}})):
        people = pa.table({column: [cell]}).replace_schema_metadata({"jsonld:context": json.dumps(linked)})
        said = server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / f"{column}.arrow", people)})
        assert "has 'not a link' in field 'homepage'" in said, said
    # A column that is such a map and is read as IRIs has its texts under the keys checked, as a column of texts has.
    pages = {"@vocab": "http://schema.org/", "pages": {"@container": "@index", "@type": "@id"}}
    for cell, fine in (({"home": "https://ada.example/", "work": "https://work.example/ada"}, True), ({"home": "https://ada.example/", "work": "not a link"}, False)):
        by_index = pa.table({"pages": [cell]}).replace_schema_metadata({"jsonld:context": json.dumps(pages)})
        held_pages = hold(server, tmp_path / f"pages-{fine}.arrow", by_index)
        if fine:
            assert {o for _, _, _, o, _ in triples(export(server, held_pages))} == {"https://ada.example/", "https://work.example/ada"}
        else:
            assert "has 'not a link' in field 'pages'" in server.refused("export_handle_jsonld", {"handleId": held_pages})
    indexed = pa.table({"byRole": [{"homepage": {"name": "Ada"}}]}).replace_schema_metadata({"jsonld:context": json.dumps(linked)})
    assert any(o == "Ada" for _, _, _, o, _ in triples(export(server, hold(server, tmp_path / "indexed.arrow", indexed))))
    # A file can say the same of itself. Its export is refused, and says why.
    table = pa.table({"id": [1], "name": ["Ada"]}).replace_schema_metadata({"jsonld:context": json.dumps(context)})
    assert "The context calls column 'id' @id" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "own.arrow", table)})


def test_a_column_that_its_context_reads_as_iris(server, tmp_path):
    """{"@type": "@id"} says that the values of a column name things. A reader drops the statement of one that names nothing, so that is said."""
    context = json.dumps({"@vocab": "https://example.org/", "homepage": {"@type": "@id"}, "friends": {"@type": "@id"}})
    def held(homepages, friends):
        table = pa.table({"name": ["Ada", "Bob"][:len(homepages)], "homepage": homepages, "friends": friends})
        return hold(server, tmp_path / f"{len(os.listdir(tmp_path))}.arrow", table.replace_schema_metadata({"jsonld:context": context}))

    good = export(server, held(["https://ada.example/", None], [["https://example.org/p/2", "_:b7"], []]))
    links = sorted((p, o) for _, _, p, o, _ in triples(good) if "name" not in p)  # a reader gives blank nodes names of its own
    assert links[1:] == [("https://example.org/friends", "https://example.org/p/2"), ("https://example.org/homepage", "https://ada.example/")]
    assert links[0][0] == "https://example.org/friends" and links[0][1].startswith("_:") and len(links) == 3
    # That is said of texts. A struct is a node of its own, and a number stays a number.
    nodes = pa.table({"homepage": pa.array([{"name": "Ada's page"}]), "friends": pa.array([[{"name": "Bob"}]]), "n": [7]})
    nested = export(server, hold(server, tmp_path / "nodes.arrow", nodes.replace_schema_metadata({"jsonld:context": json.dumps({"@vocab": "https://example.org/", "homepage": {"@type": "@id"}, "friends": {"@type": "@id"}, "n": {"@type": "@id"}})})))
    assert {o for _, _, p, o, _ in triples(nested) if p.endswith("/name")} == {"Ada's page", "Bob"} and any(o == "7" for _, _, _, o, _ in triples(nested))
    # A term may have a context of its own with a base: then a relative value names something.
    scoped = json.dumps({"@vocab": "https://example.org/", "homepage": {"@type": "@id", "@context": {"@base": "https://example.org/"}}})
    relative = pa.table({"homepage": ["people/7"]}).replace_schema_metadata({"jsonld:context": scoped})
    assert export(server, hold(server, tmp_path / "scoped-base.arrow", relative))["@graph"][0]["homepage"] == "people/7"
    # A date is written as a text, so it is read as an IRI, which it is not.
    dated = pa.table({"homepage": [dt.date(2024, 5, 1)]}).replace_schema_metadata({"jsonld:context": context})
    assert "has '2024-05-01' in column 'homepage'" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "dated.arrow", dated)})
    # Bytes are written as a text as well. Those that a document has no room for are not written out to be looked at.
    heavy = pa.table({"homepage": pa.array([b"\x00" * (8 << 20)], pa.large_binary())}).replace_schema_metadata({"jsonld:context": context})
    assert "The first row alone does not fit" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "heavy.arrow", heavy)})
    # A list may say that it has more items than a document has bytes for. It is refused as any such list, and not gone through.
    endless = pa.table({"friends": pa.LargeListArray.from_arrays(pa.array([0, 2**31 - 1], pa.int64()), pa.nulls(2**31 - 1))}).replace_schema_metadata({"jsonld:context": context})
    assert "The first row alone does not fit" in server.refused("export_handle_jsonld", {"handleId": hold(server, tmp_path / "endless.arrow", endless)}, timeout=30)
    said = server.refused("export_handle_jsonld", {"handleId": held(["https://ada.example/", "not a link"], [[], []])})
    assert "Row 1 of the table has 'not a link' in column 'homepage', which the context reads as an IRI" in said, said
    assert "has 'bob' in column 'friends'" in server.refused("export_handle_jsonld", {"handleId": held(["https://ada.example/"], [["_:b1", "bob"]])})


def test_nested_fields_read_as_iris(server, tmp_path):
    context = {"@vocab": "https://example.org/", "homepage": {"@type": "@id"}, "friends": {"@type": "@id"}}
    def held(name, values, ctx=context):
        table = pa.table(values).replace_schema_metadata({"jsonld:context": json.dumps(ctx)})
        return hold(server, tmp_path / name, table)

    good = held("nested-good.arrow", {"author": [{"homepage": "https://example.org/a", "friends": ["_:b1", "https://example.org/b"]}]})
    assert {o for _, _, p, o, _ in triples(export(server, good)) if p.endswith("/homepage")} == {"https://example.org/a"}
    for name, value, field in (
        ("bad-struct.arrow", {"author": [{"homepage": "not a link"}]}, "homepage"),
        ("bad-list.arrow", {"authors": [[{"friends": ["_:b1", "bob"]}]]}, "friends"),
        ("bad-date.arrow", {"author": [{"homepage": dt.date(2024, 5, 1)}]}, "homepage"),
    ):
        said = server.refused("export_handle_jsonld", {"handleId": held(name, value)})
        assert f"in field '{field}', which the context reads as an IRI" in said, said
    # Numbers and nulls are not strings, even when their property is IRI-coerced.
    export(server, held("nested-number.arrow", {"author": [{"homepage": 7, "friends": None}]}))


def test_nested_iri_context_scope_and_budget(server, tmp_path):
    def held(name, context, values):
        table = pa.table(values).replace_schema_metadata({"jsonld:context": json.dumps(context)})
        return hold(server, tmp_path / name, table)

    context = {"@vocab": "https://example.org/", "homepage": {"@type": "@id"}}
    values = {"author": [{"homepage": "relative"}]}
    literal = {**context, "author": {"@type": "@json"}}
    assert export(server, held("nested-json.arrow", literal, values))["@graph"][0]["author"] == {"homepage": "relative"}
    ordinary = {**context, "author": {"@context": {"homepage": "https://example.org/homepage"}}}
    export(server, held("nested-ordinary.arrow", ordinary, values))
    reset = {**context, "author": {"@context": [None, {"@vocab": "https://example.org/"}]}}
    export(server, held("nested-reset.arrow", reset, values))
    introduced = {"@vocab": "https://example.org/", "author": {"@context": {"homepage": {"@type": "@id"}}}}
    assert "in field 'homepage'" in server.refused("export_handle_jsonld", {"handleId": held("nested-scoped.arrow", introduced, values)})
    relative = {**context, "author": {"@context": {"@base": "https://example.org/"}}}
    export(server, held("nested-base.arrow", relative, values))
    cleared = {**context, "@base": "https://example.org/", "author": {"@context": {"@base": None}}}
    assert "in field 'homepage'" in server.refused("export_handle_jsonld", {"handleId": held("nested-cleared.arrow", cleared, values)})
    heavy = {"author": pa.array([{"homepage": b"\x00" * (8 << 20)}], pa.struct([("homepage", pa.large_binary())]))}
    assert "The first row alone does not fit" in server.refused("export_handle_jsonld", {"handleId": held("nested-heavy.arrow", context, heavy)})


def test_nested_iri_validation_counts_nonfinite_once(server, tmp_path):
    context = {"@vocab": "https://example.org/", "homepage": {"@type": "@id"}, "metadata": {"@type": "@json"}}
    values = {"authors": [[None, {"homepage": "https://example.org/a", "score": float("nan"), "metadata": {"homepage": "not an iri"}}], None]}
    table = pa.table(values).replace_schema_metadata({"jsonld:context": json.dumps(context)})
    handle = hold(server, tmp_path / "nested-nonfinite.arrow", table)
    answer = server.ok("export_handle_jsonld", {"handleId": handle})
    assert [block["text"] for block in answer["content"][1:]] == [
        "1 of the numbers in lists, structs and maps is NaN or infinite. JSON has no such numbers, and the document has null there."]
