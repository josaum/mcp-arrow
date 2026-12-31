"""export_handle_jsonld: rows as JSON-LD 1.1, read back by an independent JSON-LD processor."""

import hashlib
import json

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import text_of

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


def held_schema(result) -> pa.Schema:
    described = result["structuredContent"]
    return flight.connect(described["flightLocation"]).do_get(flight.Ticket(described["handleId"].encode())).read_all().schema


def test_any_table_is_linked_data(server):
    """With nothing said about meaning, every column is a property in a vocabulary of this server's own."""
    held = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'Ada' as name, null as gone union all select 2, 'Grace', 3"})
    document = export(server, held["structuredContent"]["handleId"])
    assert document == {"@context": {"@version": 1.1, "@vocab": "urn:mcp:arrow:column:"}, "@graph": [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace", "gone": 3}]}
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

    # The table itself carries what it means, so any holder of it can say the same: the keys of docs/data-plane.md's JSON-LD section.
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
    assert subjects("https://example.org/a%20b/é/{id}", "select 1 as id") == ["https://example.org/a%20b/é/1"]

    for template, says in [("https://example.org/{nope}", "no single column"), ("https://example.org/{", "never closed"), ("https://example.org/{?id}", "not supported"),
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

    for sql, says in [("select 1 as id", "needs a column named 'subject'"), ("select 's' as subject, 'p' as predicate", "needs a column named 'object'"),
                      ("select 1 as subject, 'p' as predicate, 'o' as object", "must be text")]:
        assert says in server.refused("query_database", {"uri": "sqlite://", "sql": sql, "jsonldLayout": "rdf_quads"})
    assert "framed_entities or rdf_quads" in server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as id", "jsonldLayout": "turtle"})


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
    with pa.ipc.new_file(tmp_path / "every.arrow", table.schema) as writer:
        writer.write_table(table)
    handle = server.ok("scan_object_storage", {"uri": str(tmp_path / "every.arrow")})["structuredContent"]["handleId"]
    document = export(server, handle)
    assert len(document["@graph"]) == table.num_rows and set(document["@graph"][0]) <= {name if not name.startswith("@") else "_" + name for name in table.column_names}
    assert jsonld.expand(document)  # no key or value in it trips the processor



def test_an_export_is_for_reading(server, tmp_path):
    """The document is bounded, holds whole rows only, and says what it left out."""
    def hold(name: str, table: pa.Table) -> str:
        with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        return server.ok("scan_object_storage", {"uri": str(tmp_path / name)})["structuredContent"]["handleId"]

    small = hold("small.arrow", pa.table({"id": list(range(120))}))
    whole = server.ok("export_handle_jsonld", {"handleId": small, "maxRows": 120})
    assert len(whole["content"]) == 1 and len(json.loads(text_of(whole))["@graph"]) == 120  # all of it: nothing more to say
    some = server.ok("export_handle_jsonld", {"handleId": small})
    assert len(json.loads(text_of(some))["@graph"]) == 50 and some["content"][1]["text"] == "This document has the first 50 of the table's 120 rows (maxRows)."

    wide = hold("wide.arrow", pa.table({"id": list(range(400)), "text": ["x" * 2_000] * 400}))
    cut = server.ok("export_handle_jsonld", {"handleId": wide, "maxRows": 400})
    nodes = json.loads(text_of(cut))["@graph"]
    assert len(text_of(cut)) <= 256 * 1024 and 100 < len(nodes) < 400 and [node["id"] for node in nodes] == list(range(len(nodes)))
    assert all(len(node["text"]) == 2_000 for node in nodes)  # rows are left out, never shortened
    assert cut["content"][1]["text"].startswith(f"This document has the first {len(nodes)} rows of the table: more did not fit")

    huge = hold("huge.arrow", pa.table({"text": ["x" * 300_000], "list": [list(range(50_000))]}))
    said = server.refused("export_handle_jsonld", {"handleId": huge})
    assert "The first row alone" in said and "Read the table by its handle instead" in said

    statement = ("https://example.org/s", "https://example.org/p", "y" * 1_000)
    quads = pa.table({"subject": [statement[0]] * 500, "predicate": [statement[1]] * 500, "object": [f"{n} {statement[2]}" for n in range(500)],
                      "object_datatype": ["http://www.w3.org/2001/XMLSchema#string"] * 500}).replace_schema_metadata({"jsonld:layout": "rdf_quads"})
    cut = server.ok("export_handle_jsonld", {"handleId": hold("quads.arrow", quads), "maxRows": 500})
    values = json.loads(text_of(cut))[0]["https://example.org/p"]
    assert len(text_of(cut)) <= 256 * 1024 and 100 < len(values) < 500 and "more did not fit" in cut["content"][1]["text"]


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
    fetched = []

    def loader(url, options=None):
        fetched.append(url)
        raise jsonld.JsonLdError("This test fetches nothing", "jsonld.LoadDocumentError", {"url": url}, code="loading document failed")

    def hold(name: str, table: pa.Table) -> str:
        with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        return server.ok("scan_object_storage", {"uri": str(tmp_path / name)})["structuredContent"]["handleId"]

    table = pa.table({
        "details": pa.array([{"@context": "https://unapproved.example/context", "@id": "https://example.org/victim", "name": "Ada"}],
                            pa.struct([("@context", pa.string()), ("@id", pa.string()), ("name", pa.string())])),
        "tags": pa.array([[("@context", "https://unapproved.example/map"), ("@type", "https://example.org/Admin"), ("k", "v")]], pa.map_(pa.string(), pa.string())),
        "deep": pa.array([[{"@graph": "x", "inner": {"@reverse": "y", "_@reverse": "z"}}]],
                         pa.list_(pa.struct([("@graph", pa.string()), ("inner", pa.struct([("@reverse", pa.string()), ("_@reverse", pa.string())]))]))),
        "@id": ["first"], "_@id": ["second"], "__@id": ["third"], "_plain": ["fourth"],
    })
    text = text_of(server.ok("export_handle_jsonld", {"handleId": hold("names.arrow", table)}))
    document = no_name_twice(text)
    assert document["@graph"] == [{
        "details": {"_@context": "https://unapproved.example/context", "_@id": "https://example.org/victim", "name": "Ada"},
        "tags": {"_@context": "https://unapproved.example/map", "_@type": "https://example.org/Admin", "k": "v"},
        "deep": [{"_@graph": "x", "inner": {"_@reverse": "y", "__@reverse": "z"}}],
        "_@id": "first", "__@id": "second", "___@id": "third", "_plain": "fourth",  # one more "_" each, so no two names become one
    }]
    found = set()
    for quads in jsonld.to_rdf(document, {"documentLoader": loader}).values():
        for quad in quads:
            assert quad["subject"]["type"] == "blank node" and quad["predicate"]["value"].startswith("urn:mcp:arrow:column:"), quad
            if quad["object"]["type"] == "literal":
                found.add((quad["predicate"]["value"].removeprefix("urn:mcp:arrow:column:"), quad["object"]["value"]))
    assert fetched == []
    assert found == {("_@context", "https://unapproved.example/context"), ("_@id", "https://example.org/victim"), ("name", "Ada"), ("_@context", "https://unapproved.example/map"),
                     ("_@type", "https://example.org/Admin"), ("k", "v"), ("_@graph", "x"), ("_@reverse", "y"), ("__@reverse", "z"), ("_@id", "first"), ("__@id", "second"),
                     ("___@id", "third"), ("_plain", "fourth")}

    # In a table of statements the terms are the keys. One that is no IRI is refused, not written where a keyword would be read.
    for column, value in (("predicate", "@context"), ("subject", "@id"), ("graph", "@graph"), ("object_datatype", "@json")):
        row = {"subject": "https://example.org/s", "predicate": "https://example.org/p", "object": "https://unapproved.example/context", "object_datatype": None, "graph": None}
        statements = pa.table({name: pa.array([value if name == column else term], pa.string()) for name, term in row.items()})
        said = server.refused("export_handle_jsonld", {"handleId": hold(f"{column}.arrow", statements.replace_schema_metadata({"jsonld:layout": "rdf_quads"}))})
        assert f"'{value}' where an IRI belongs" in said, said

    # The rows the model is shown are plain JSON, where "@" means nothing: there the names stay as they are.
    shown = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as \"@id\""})
    assert '{"@id":1}' in text_of(shown)


def test_a_document_is_as_long_as_it_is_written(server, tmp_path):
    """What may be exported is measured as written: text that takes more room in JSON than in the table is not let through at its length in the table."""
    def hold(name: str, table: pa.Table) -> str:
        with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        return server.ok("scan_object_storage", {"uri": str(tmp_path / name)})["structuredContent"]["handleId"]

    def quads(objects: list, subjects: list | None = None) -> pa.Table:
        count = len(objects)
        return pa.table({"subject": subjects or ["https://example.org/s"] * count, "predicate": ["https://example.org/p"] * count, "object": objects,
                         "object_datatype": [XSD + "string"] * count}).replace_schema_metadata({"jsonld:layout": "rdf_quads"})

    # A control character is one byte in the table and six in JSON.
    grows = server.ok("export_handle_jsonld", {"handleId": hold("grows.arrow", quads([f"{n}" + "\x01" * 10_000 for n in range(40)])), "maxRows": 40})
    values = json.loads(text_of(grows))[0]["https://example.org/p"]
    assert len(text_of(grows).encode()) <= 256 * 1024 and len(values) == 4 and {value["@value"][0] for value in values} == set("0123")
    assert grows["content"][1]["text"].startswith("This document has the first 4 rows of the table: more did not fit")
    alone = server.refused("export_handle_jsonld", {"handleId": hold("alone.arrow", quads(["\x01" * 100_000]))})
    assert "The first statement alone" in alone and "Read the table by its handle instead" in alone

    # And what is written once is counted once: a long subject that five hundred statements share does not use the room up.
    subject = "https://example.org/" + "s" * 1_000
    shared = server.ok("export_handle_jsonld", {"handleId": hold("shared.arrow", quads([f"value {n}" for n in range(500)], [subject] * 500)), "maxRows": 500})
    assert len(shared["content"]) == 1 and len(json.loads(text_of(shared))[0]["https://example.org/p"]) == 500

