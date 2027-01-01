"""ingest_arrow_handle: a held table goes into a database as Arrow, wherever the handle lives."""

import copy
import fcntl
import json
import os
import re
import socket
import sqlite3
import threading
import uuid

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import BINARY, EXT, INPUTS, free_port, text_of
from mcp import Client, StdioServerParameters
from mcp.server.mcpserver import Context, MCPServer
from mcp_arrow import DataClient, DataPlane
from mcp_arrow.envelope import file_digest
from mcp_types import CallToolResult
from test_databases import until

PEOPLE = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "name": ["Ada", "Grace", None], "score": [36.5, None, 1.0]})
NOBODY = "hdl_" + "0" * 26
WORDS = ["alpha", None, "a string too long to sit inside the twelve bytes of a view", "δ"]
IDS = [uuid.UUID(int=n).bytes for n in (1, 2, 3, 4)]


def hold(server, table: pa.Table, path, **options) -> str:
    """Has the server hold `table`, by way of a file it scans. Returns the handle."""
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table, **options)
    return server.ok("scan_object_storage", {"uri": str(path)})["structuredContent"]["handleId"]


def numbers(rows: int) -> pa.Table:
    return pa.table({"id": pa.array(range(rows), pa.int64()), "name": [f"row {i}" for i in range(rows)]})


def read(db, sql: str) -> list:
    with sqlite3.connect(db) as connection:  # SQLite's own library, not the driver that wrote the rows
        return connection.execute(sql).fetchall()


def layouts() -> pa.Table:
    """Columns in the layouts that most database drivers cannot read: views, dictionaries, runs."""
    shuffled = pa.ListViewArray.from_arrays(pa.array([2, 0, 0, 1], pa.int32()), pa.array([2, 0, 2, 1], pa.int32()), pa.array([10, 20, 30, 40], pa.int64()))
    return pa.table({
        "id": pa.array([1, 2, 3, 4], pa.int32()),
        "viewed": pa.array(WORDS, pa.string_view()),
        "bytes": pa.array([b"\x00\x01", None, b"x" * 40, b""], pa.binary_view()),
        "coded": pa.array(WORDS).dictionary_encode(),
        "runs": pa.RunEndEncodedArray.from_arrays(pa.array([2, 3, 4], pa.int32()), pa.array(["a", None, "c"])),
        "ident": pa.array(IDS, pa.uuid()),
        "lists": pa.array([[1, 2], None, [], [3]], pa.list_view(pa.int32())),
        "big_lists": pa.array([[1], [2, 3], None, []], pa.large_list_view(pa.int64())),
        "shuffled": shuffled,  # views that overlap and run backwards: there is no cheap way to make this a list
        "coded_lists": pa.array([["x", "y"], None, ["x"], []], pa.list_(pa.dictionary(pa.int32(), pa.string()))),
        "nested": pa.array([{"w": "in", "l": [1]}, None, {"w": None, "l": []}, {"w": "out", "l": [2, 3]}], pa.struct([("w", pa.string_view()), ("l", pa.list_view(pa.int16()))])),
    })


SCALARS = {"id": [1, 2, 3, 4], "viewed": WORDS, "bytes": [b"\x00\x01", None, b"x" * 40, b""], "coded": WORDS, "runs": ["a", "a", None, "c"], "ident": IDS}
LISTS = {"lists": [[1, 2], None, [], [3]], "big_lists": [[1], [2, 3], None, []], "shuffled": [[30, 40], [], [10, 20], [20]], "coded_lists": [["x", "y"], None, ["x"], []]}


def test_a_handle_becomes_a_table(server, tmp_path):
    db = tmp_path / "out.db"
    uri = f"sqlite:///{db}"
    handle = hold(server, PEOPLE, tmp_path / "people.arrow")
    done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "people"})
    assert read(db, "select * from people order by id") == [(1, "Ada", 36.5), (2, "Grace", None), (3, None, 1.0)]
    assert text_of(done) == f"Wrote 3 rows from {handle} into table people (create) of {uri}, in one transaction."

    # What happened is recorded as a PROV-O activity that names the handle it used.
    what = done["structuredContent"]
    assert what["@type"] == ["prov:Activity", "AdbcBindStreamIngest"] and what["@id"].startswith("urn:mcp:arrow:activity:")
    assert what["prov:used"] == {"@id": f"urn:mcp:arrow:{handle}"}
    assert what["prov:generated"] == {"@id": f"{uri}#table=people", "@type": ["dcat:Dataset", "prov:Entity"], "dcterms:title": "people",
                                      "prov:wasDerivedFrom": f"urn:mcp:arrow:{handle}", "prov:atLocation": uri}
    assert what["prov:startedAtTime"] <= what["prov:endedAtTime"] and what["vendor"] == "SQLite"
    assert (what["rowsWritten"], what["transactional"], what["connections"], what["truncated"], what["sourceReleased"]) == (3, True, 1, False, False)
    assert [(column["name"], column["arrowType"]) for column in what["columns"]] == [("id", "int64"), ("name", "string"), ("score", "double")]
    jsonld = pytest.importorskip("pyld.jsonld")
    quads = jsonld.to_rdf(what)["@default"]
    assert {"http://www.w3.org/ns/prov#used", "http://www.w3.org/ns/prov#generated", "http://www.w3.org/ns/prov#startedAtTime"} <= {quad["predicate"]["value"] for quad in quads}

    # "create" never touches a table that is there; the other modes say what they do to one.
    assert "already exists" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "people"})
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "people", "mode": "append"})
    assert read(db, "select count(*), count(distinct id) from people") == [(6, 3)]
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "people", "mode": "replace"})
    assert read(db, "select count(*) from people") == [(3,)]
    for _ in range(2):
        server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "log", "mode": "create_append"})
    assert read(db, "select count(*) from log") == [(6,)]
    assert "no such table" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "missing", "mode": "append"})

    # Some of the columns, under other names, and only so many rows.
    part = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "part", "columns": ["name", "id"], "rename": {"name": "full_name"}, "maxRows": 2})
    assert read(db, "select full_name, id from part order by id") == [("Ada", 1), ("Grace", 2)]
    assert [name for _, name, *_ in read(db, "pragma table_info(part)")] == ["full_name", "id"]
    assert part["structuredContent"]["truncated"] is True and "only the first 2 rows were written (maxRows)" in text_of(part)
    assert server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "whole", "maxRows": 3})["structuredContent"]["truncated"] is False

    # The handle is still held afterwards, unless the caller says it is done with it.
    last = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "last", "releaseSourceHandle": True})
    assert last["structuredContent"]["sourceReleased"] is True and "The source handle was released." in text_of(last)
    assert "Unknown or expired" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "again"})
    assert read(db, "select count(*) from last") == [(3,)]


def test_the_answer_names_the_table_in_full(server, tmp_path, need):
    """Where the rows went is said with the schema and the catalog that were given: in words, in the record, and in the IRI of the table."""
    need("duckdb")
    handle, uri = hold(server, PEOPLE, tmp_path / "people.arrow"), f"duckdb://{tmp_path}/shop.duckdb"
    server.ok("query_database", {"uri": uri, "sql": "create schema archive"})
    for place, name, part in [
        ({"table": "people"}, "people", "table=people"),
        ({"table": "people", "schema": "archive"}, "archive.people", "schema=archive&table=people"),
        ({"table": "people", "schema": "archive", "catalog": "shop"}, "shop.archive.people", "catalog=shop&schema=archive&table=people"),
        ({"table": "archive.people & co"}, "archive.people & co", "table=archive.people%20%26%20co"),  # one name, whatever is in it
    ]:
        done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "mode": "replace", **place})
        what = done["structuredContent"]
        assert f"into table {name} (replace) of {uri}, in one transaction." in text_of(done)
        assert {key: what[key] for key in ("table", "schema", "catalog") if key in what} == place
        assert what["prov:generated"]["dcterms:title"] == name and what["prov:generated"]["@id"] == f"{uri}#{part}"


def test_a_cut_table_is_not_taken_for_a_whole_one(start, tmp_path):
    """That a table was cut when it was made is said again when it is copied or exported. Whoever reads that may not have seen the first answer."""
    server, other = start(), start()
    path, uri = str(write(tmp_path / "people.arrow", PEOPLE)), f"sqlite:///{tmp_path / 'out.db'}"
    offered = {EXT: {"version": "1.0.0", "transports": ["flight-grpc"]}}
    said = "The table itself was cut when it was made: its source has more rows."
    for limit, cut in (({"maxRows": 2}, True), ({}, False)):
        made = server.ok("scan_object_storage", {"uri": path, **limit}, meta=offered)
        handle = made["structuredContent"]["handleId"]
        done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "copy", "mode": "replace"})
        assert (done["structuredContent"]["truncated"], done["structuredContent"]["sourceTruncated"]) == (False, cut)  # all of the handle was written
        assert ("The source handle itself was cut when it was made, and its source has more rows." in text_of(done)) == cut
        every_row = server.ok("export_handle_jsonld", {"handleId": handle})
        assert [block["text"] for block in every_row["content"][1:]] == ([said] if cut else [])
        one_row = server.ok("export_handle_jsonld", {"handleId": handle, "maxRows": 1})
        assert one_row["content"][1]["text"] == (f"This document has the first 1 of the table's 2 rows (maxRows). {said}" if cut else "This document has the first 1 of the table's 3 rows (maxRows).")

        # The envelope does not say it, so another server cannot know, and claims nothing.
        elsewhere = other.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "copy", "mode": "replace"}, meta={INPUTS: {handle: made["_meta"][EXT]}})
        assert "sourceTruncated" not in elsewhere["structuredContent"] and "was cut" not in text_of(elsewhere)


def test_requests_that_cannot_be_carried_out(server, tmp_path):
    db = tmp_path / "out.db"
    uri = f"sqlite:///{db}"
    handle = hold(server, PEOPLE, tmp_path / "people.arrow")
    for arguments, says in [
        ({"columns": ["id", "nope"]}, "The source has no column named 'nope'"),
        ({"columns": ["id", "id"]}, "Two columns of the table would be named 'id'"),
        ({"columns": "id"}, "list of column names"),
        ({"rename": {"nope": "x"}}, "'rename' names 'nope'"),
        ({"rename": {"name": "id"}}, "Two columns of the table would be named 'id'"),
        ({"rename": {"name": ""}}, "renamed to nothing"),
        ({"rename": ["name"]}, "old name to new name"),
        ({"columns": ["id"], "rename": {"name": "x"}}, "'rename' names 'name', which is not a column being written"),
        ({"maxRows": 0}, "maxRows"),
        ({"releaseSourceHandle": "yes"}, "true or false"),
        ({"table": ""}, "cannot be empty"),
    ]:
        assert says in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "t", **arguments}), arguments
    assert "scheme://" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": "nowhere", "table": "t"})
    assert "Unknown or expired" in server.refused("ingest_arrow_handle", {"handleId": NOBODY, "uri": uri, "table": "t"})
    assert not db.exists() or read(db, "select count(*) from sqlite_master") == [(0,)]  # none of that made anything
    assert server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "t"})["structuredContent"]["rowsWritten"] == 3


def test_layouts_a_database_cannot_read_are_rewritten(server, tmp_path, pg):
    """Views, dictionaries and runs become plain strings and lists on the way, in every batch."""
    table = layouts()
    handle = hold(server, table, tmp_path / "layouts.arrow", max_chunksize=3)  # two batches

    # PostgreSQL's driver has no struct type, so that column stays behind (cpp/tests/test_adbc_ingest.cpp rewrites one).
    done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "layouts", "mode": "replace", "columns": [*SCALARS, *LISTS]})
    assert {column["name"]: column["arrowType"] for column in done["structuredContent"]["columns"]} == {
        "id": "int32", "viewed": "string", "bytes": "binary", "coded": "string", "runs": "string", "ident": "extension<arrow.uuid>",
        "lists": "list<item: int32>", "big_lists": "large_list<item: int64>", "shuffled": "list<item: int64>", "coded_lists": "list<item: string>"}
    stored = pg("select * from layouts order by id").to_pydict()
    for name, values in {**SCALARS, **LISTS}.items():
        assert stored[name] == ([uuid.UUID(bytes=value) for value in values] if name == "ident" else values), name
    assert done["structuredContent"]["vendor"] == "PostgreSQL"
    assert "Can't map Arrow type 'struct'" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "whole"})  # the driver's words reach the model

    # SQLite has no arrays, so only the scalar columns go there.
    db = tmp_path / "out.db"
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{db}", "table": "layouts", "columns": list(SCALARS)})
    assert read(db, "select * from layouts order by id") == list(zip(*SCALARS.values()))


def test_duckdb_reads_the_layouts_as_they_are(server, tmp_path, need):
    need("duckdb")
    duckdb = pytest.importorskip("duckdb")
    table = layouts()
    handle = hold(server, table, tmp_path / "layouts.arrow", max_chunksize=3)
    db = tmp_path / "out.duckdb"
    done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": f"duckdb://{db}", "table": "layouts"})
    assert done["structuredContent"]["vendor"] == "duckdb" and done["structuredContent"]["rowsWritten"] == 4
    with duckdb.connect(str(db), read_only=True) as connection:
        stored = connection.sql("select * from layouts order by id").to_arrow_table().to_pydict()
    for name, values in {**SCALARS, **LISTS}.items():
        expected = [str(uuid.UUID(bytes=value)) for value in values] if name == "ident" else values
        assert stored[name] == expected, name
    assert stored["nested"] == [{"w": "in", "l": [1]}, None, {"w": None, "l": []}, {"w": "out", "l": [2, 3]}]


def test_a_load_that_fails_leaves_nothing_behind(server, tmp_path, pg):
    """One connection means one transaction: the table is as it was, even when a batch far in is refused."""
    rows = 30_000
    poisoned = pa.table({"id": pa.array(range(rows), pa.int64()), "name": [f"row {i}" if i != rows - 5 else "nul \x00 byte" for i in range(rows)]})
    bad = hold(server, poisoned, tmp_path / "bad.arrow", max_chunksize=1000)
    good = hold(server, numbers(10), tmp_path / "good.arrow")

    server.ok("ingest_arrow_handle", {"handleId": good, "uri": pg.uri, "table": "kept", "mode": "replace"})
    pg("drop table if exists fresh")
    for mode, table in (("replace", "kept"), ("append", "kept"), ("create", "fresh")):  # PostgreSQL text cannot hold a NUL
        said = server.refused("ingest_arrow_handle", {"handleId": bad, "uri": pg.uri, "table": table, "mode": mode})
        assert "The database did not accept the rows" in said and "the transaction was rolled back: nothing was written" in said, said
    assert pg("select count(*) as n, sum(id)::bigint as s from kept").to_pylist() == [{"n": 10, "s": 45}]  # not dropped, not added to
    assert pg("select count(*) as n from information_schema.tables where table_name = 'fresh'").to_pylist() == [{"n": 0}]

    # The same promise from SQLite, which is loaded row by row: a row its table refuses undoes the rows before it.
    db = tmp_path / "out.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table strict_ids (id integer check (id < 25000), name text)")
    said = server.refused("ingest_arrow_handle", {"handleId": bad, "uri": f"sqlite:///{db}", "table": "strict_ids", "mode": "append"})
    assert "rolled back" in said and read(db, "select count(*) from strict_ids") == [(0,)]
    # The rows are not in the database, so they are still here, whatever was to become of them.
    server.refused("ingest_arrow_handle", {"handleId": bad, "uri": f"sqlite:///{db}", "table": "strict_ids", "mode": "append", "releaseSourceHandle": True})
    assert server.ok("export_handle_jsonld", {"handleId": bad, "maxRows": 1})
    assert server.ok("ingest_arrow_handle", {"handleId": good, "uri": pg.uri, "table": "kept", "mode": "append"})["structuredContent"]["rowsWritten"] == 10


def test_several_connections_at_once(server, tmp_path, pg):
    rows = 200_000
    handle = hold(server, numbers(rows), tmp_path / "many.arrow", max_chunksize=5000)
    pg("drop table if exists wide")
    done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "wide", "parallelConnections": 4})
    assert pg("select count(*) as n, count(distinct id) as d, sum(id)::bigint as s from wide").to_pylist() == [{"n": rows, "d": rows, "s": rows * (rows - 1) // 2}]
    what = done["structuredContent"]
    assert (what["rowsWritten"], what["connections"], what["transactional"]) == (rows, 4, False)
    assert "over 4 connections and without a transaction" in text_of(done)
    assert pg("select count(distinct xmin::text) as writers from wide").to_pylist()[0]["writers"] > 1  # each in a transaction of its own

    # The table is made once, by the mode asked for, before anyone appends.
    assert "already exists" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "wide", "parallelConnections": 4})
    assert pg("select count(*) as n from wide").to_pylist() == [{"n": rows}]
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "wide", "mode": "replace", "parallelConnections": 3, "maxRows": 12_345})
    assert pg("select count(*) as n, count(distinct id) as d from wide").to_pylist() == [{"n": 12_345, "d": 12_345}]
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri, "table": "wide", "mode": "append", "parallelConnections": 16, "columns": ["id"]})
    assert pg("select count(*) as n, count(name) as named from wide").to_pylist() == [{"n": rows + 12_345, "named": 12_345}]

    # Without a transaction a failure cannot be undone, and the answer says how much may be there.
    poisoned = pa.table({"id": pa.array(range(50_000), pa.int64()), "name": [f"row {i}" if i != 49_000 else "nul \x00 byte" for i in range(50_000)]})
    bad = hold(server, poisoned, tmp_path / "bad.arrow", max_chunksize=1000)
    said = server.refused("ingest_arrow_handle", {"handleId": bad, "uri": pg.uri, "table": "partial", "mode": "replace", "parallelConnections": 4})
    assert "4 connections were writing without a transaction" in said and "stay there" in said, said
    assert pg("select count(*) as n from partial").to_pylist()[0]["n"] <= int(re.search(r"up to (\d+) rows", said)[1]) <= 50_000
    again = server.refused("ingest_arrow_handle", {"handleId": bad, "uri": pg.uri, "table": "partial", "mode": "replace", "parallelConnections": 4})
    assert "The table that was there before is gone" in again and "is gone" not in said, again


def test_writers_stop_when_one_of_them_has_failed(server, tmp_path, mysql):
    """What the others would still write, somebody has to remove again. MySQL's driver learns with the first rows that they are refused."""
    rows = 100_000
    poisoned = pa.table({"id": pa.array(range(rows), pa.int64()), "price": [float("nan")] + [1.5] * (rows - 1)})  # MySQL has no NaN
    handle = hold(server, poisoned, tmp_path / "bad.arrow", max_chunksize=50)
    mysql("drop table if exists stopped")
    mysql("create table stopped (id bigint, price double)")
    said = server.refused("ingest_arrow_handle", {"handleId": handle, "uri": mysql.uri, "table": "stopped", "mode": "append", "parallelConnections": 4})
    [(there,)] = mysql("select count(*) from stopped")
    assert "Out of range value" in said and there <= int(re.search(r"up to (\d+) rows", said)[1]) < rows, said


def test_a_load_that_waits_can_be_cancelled(server, tmp_path, pg):
    """Its rows are here already. So there is only the statement that can be stopped, which waits for somebody's lock."""
    dbapi = pytest.importorskip("adbc_driver_postgresql.dbapi")
    handle = hold(server, numbers(10), tmp_path / "n.arrow")
    pg("drop table if exists locked")
    pg("create table locked as select 1::bigint as id, 'old' as name")
    waiting = lambda: pg("select count(*) as n from pg_stat_activity where wait_event_type = 'Lock' and query like 'COPY%locked%'").to_pylist()[0]["n"]  # noqa: E731
    with dbapi.connect(pg.uri) as somebody, somebody.cursor() as cursor:
        cursor.execute("lock table locked")
        load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": pg.uri, "table": "locked", "mode": "append"}})
        until(lambda: waiting() == 1)
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": load}})
        until(lambda: waiting() == 0)
    assert pg("select name from locked").to_pylist() == [{"name": "old"}]


@pytest.mark.parametrize("kinds", [["shm-memfd"], ["flight-uds"], ["flight-grpc"]])
def test_a_handle_held_by_another_server(start, tmp_path, kinds):
    """The host passes on the first server's descriptor; the rows go from one server to the other, not through it."""
    holder, loader = start("--inline-threshold", "0"), start()
    made = holder.ok("scan_object_storage", {"uri": str(write(tmp_path / "n.arrow", numbers(20_000)))}, meta={EXT: {"version": "1.0.0", "transports": kinds}})
    envelope = made["_meta"][EXT]
    handle = envelope["handleId"]
    db = tmp_path / "out.db"
    arguments = {"handleId": handle, "uri": f"sqlite:///{db}", "table": "moved"}

    assert "Unknown or expired" in loader.refused("ingest_arrow_handle", arguments)  # without the descriptor it means nothing there
    done = loader.ok("ingest_arrow_handle", {**arguments, "releaseSourceHandle": True}, meta={INPUTS: {handle: envelope}})
    assert read(db, "select count(*), sum(id), min(name), max(name) from moved") == [(20_000, 199_990_000, "row 0", "row 9999")]
    assert done["structuredContent"]["prov:used"] == {"@id": f"urn:mcp:arrow:{handle}"} and done["structuredContent"]["sourceReleased"] is False
    assert "belongs to another server" in text_of(done)
    exported = loader.ok("export_handle_jsonld", {"handleId": handle, "maxRows": 2}, meta={INPUTS: {handle: envelope}})
    assert json.loads(text_of(exported))["@graph"] == [{"id": 0, "name": "row 0"}, {"id": 1, "name": "row 1"}]

    # A descriptor that was changed on the way is refused, whatever was changed.
    def refused(change) -> str:
        forged = copy.deepcopy(envelope)
        change(forged)
        return loader.refused("ingest_arrow_handle", {**arguments, "table": "forged"}, meta={INPUTS: {handle: forged}})

    if kinds == ["shm-memfd"]:
        assert "does not match its digest" in refused(lambda e: e["integrity"].update(footerDigestHex="0" * 64))
        assert "did not hand over the shared memory" in refused(lambda e: e["transport"].update(transferToken="0" * 32))
        assert "smaller than its description says" in refused(lambda e: e["transport"].update(lengthBytes=e["transport"]["lengthBytes"] + (1 << 20)))
        assert "Could not reach the producer" in refused(lambda e: e["transport"].update(udsAncillaryPath="/tmp/nothing.sock"))
        assert "not one this server can check" in refused(lambda e: e["integrity"].pop("footerDigestHex"))
        for missing in ("udsAncillaryPath", "transferToken", "lengthBytes"):
            assert "its shared-memory description is incomplete" in refused(lambda e: e["transport"].pop(missing)), missing
    else:
        assert "not allowed to reach" in refused(lambda e: e["transport"]["endpoints"][0].update(locations=["grpc+tcp://203.0.113.9:443"]))
        assert "not issued by this server" in refused(lambda e: e["transport"]["endpoints"][0].update(ticketBase64="aGRsXw=="))
        assert "not base64" in refused(lambda e: e["transport"]["endpoints"][0].update(ticketBase64="not base64 at all!"))
        for missing in ("ticketBase64", "locations"):
            assert "its Flight description is incomplete" in refused(lambda e: e["transport"]["endpoints"][0].pop(missing)), missing
        assert "its Flight description has no endpoints" in refused(lambda e: e["transport"].update(endpoints=[]))
        # A table can come in parts, each with a ticket of its own. Every one of them is looked at like the first.
        twice = copy.deepcopy(envelope)
        twice["transport"]["endpoints"] *= 2
        assert loader.ok("ingest_arrow_handle", {**arguments, "table": "twice"}, meta={INPUTS: {handle: twice}})["structuredContent"]["rowsWritten"] == 40_000
        first, other = envelope["transport"]["endpoints"][0], holder.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as x"}, meta={EXT: {"version": "1.0.0", "transports": kinds}})["_meta"][EXT]
        assert "not allowed to reach" in refused(lambda e: e["transport"].update(endpoints=[first, {**first, "locations": ["grpc+tcp://203.0.113.9:443"]}]))
        assert "do not have the same columns" in refused(lambda e: e["transport"].update(endpoints=[first, *other["transport"]["endpoints"]]))
        ids, parts = pa.array([bytes(16)], pa.uuid()), []  # Arrow takes any two dictionary types with a UUID in their values for the same
        for name, values in (("lists", pa.ListArray.from_arrays([0, 1], ids)), ("structs", pa.StructArray.from_arrays([ids], ["id"]))):
            path = write(tmp_path / f"{name}.arrow", pa.table({"x": pa.DictionaryArray.from_arrays(pa.array([0], pa.int8()), values)}))
            parts += holder.ok("scan_object_storage", {"uri": str(path)}, meta={EXT: {"version": "1.0.0", "transports": kinds}})["_meta"][EXT]["transport"]["endpoints"]
        mixed = {**envelope, "transport": {**envelope["transport"], "endpoints": parts}}
        assert "do not have the same columns" in loader.refused("export_handle_jsonld", {"handleId": handle}, meta={INPUTS: {handle: mixed}})
    assert "not 'carrier-pigeon'" in refused(lambda e: e["transport"].update(kind="carrier-pigeon"))
    assert "names no transport" in refused(lambda e: e.pop("transport"))
    assert "not version 1" in refused(lambda e: e.update(version="2.0.0"))
    assert "Unknown or expired" in refused(lambda e: e.update(handleId=NOBODY))  # a descriptor for some other handle is not this one's
    assert "Unknown or expired" in loader.refused("ingest_arrow_handle", arguments, meta={INPUTS: {handle: "not an object"}})
    assert "Unknown or expired" in loader.refused("ingest_arrow_handle", arguments, meta={INPUTS: [envelope]})
    assert read(db, "select count(*) from sqlite_master where name = 'forged'") == [(0,)]

    # When the first server lets go, the descriptor opens nothing any more.
    assert holder.result("io.github.josaum/arrow/release", {"handleIds": [handle], "reason": "consumed"})["released"] == 1
    late = loader.refused("ingest_arrow_handle", {**arguments, "table": "late"}, meta={INPUTS: {handle: envelope}})
    holder.close()
    gone = loader.refused("ingest_arrow_handle", {**arguments, "table": "gone"}, meta={INPUTS: {handle: envelope}})
    for said in (late, gone):  # what the model reads is what went wrong, and not where the other server listens or what gRPC thinks of it
        assert "Could not fetch" in said and "/tmp/" not in said and ".sock" not in said and "gRPC" not in said and "127.0.0.1" not in said and len(said) < 250, said


def write(path, table: pa.Table, **options):
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table, **options)
    return path


def python_server(**settings):
    """A server on this repository's Python data plane, holding tables for the C++ one to fetch."""
    plane = DataPlane(**settings)
    server = MCPServer("python", extensions=[plane])

    @server.tool()
    async def make(rows: int, ctx: Context, parts: int = 1) -> CallToolResult:
        return plane.result(ctx, numbers(rows), partitions=parts)

    @server.tool()
    async def count(handle: str, ctx: Context) -> int:
        return plane.table(ctx, handle).num_rows

    return plane, server


@pytest.mark.anyio
@pytest.mark.parametrize("kind, parts", [("shm-memfd", 1), ("flight-uds", 1), ("flight-grpc", 1), ("flight-grpc", 3)])
async def test_python_and_cpp_servers_pass_handles_both_ways(tmp_path, kind, parts):
    plane, python = python_server(transports=[kind])
    arrow = DataClient()
    db = tmp_path / "out.db"
    try:
        async with Client(python, extensions=[arrow]) as py, Client(StdioServerParameters(command=str(BINARY), args=["--allow", "*"], env=dict(os.environ)), extensions=[arrow]) as cpp:
            # Python holds, C++ loads: the client attaches the descriptor because the handle is not the C++ server's.
            made = await arrow.call_tool(py, "make", {"rows": 30_000, "parts": parts})
            assert made.envelope["transport"]["kind"] == ("shm-memfd" if kind == "shm-memfd" else "flight")
            assert len(made.envelope["transport"].get("endpoints", [None])) == parts
            done = await arrow.call_tool(cpp, "ingest_arrow_handle", {"handleId": made.handle, "uri": f"sqlite:///{db}", "table": "from_python"})
            assert not done.result.is_error, done.result.content[0].text
            assert read(db, "select count(*), count(distinct id), sum(id) from from_python") == [(30_000, 30_000, 449_985_000)]
            assert plane.handles() == [made.handle]

            # C++ holds, Python reads.
            held = await arrow.call_tool(cpp, "query_database", {"uri": f"sqlite:///{db}", "sql": "select * from from_python where id < 12000"})
            assert held.envelope is not None
            assert (await arrow.call_tool(py, "count", {"handle": held.handle})).result.content[0].text == "12000"
    finally:
        plane.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["2026-07-28", "legacy"])
async def test_a_small_result_goes_from_one_server_to_another(tmp_path, mode):
    """Its rows were in the message, but the model passes on the handle it was told about, and the host the envelope."""
    arrow, db = DataClient(), tmp_path / "out.db"
    stdio = StdioServerParameters(command=str(BINARY), args=["--allow", "*"], env=dict(os.environ))
    async with Client(stdio, mode=mode, extensions=[arrow]) as one, Client(stdio, mode=mode, extensions=[arrow]) as other:
        made = await arrow.call_tool(one, "query_database", {"uri": "sqlite://", "sql": "with recursive n(id) as (select 1 union all select id + 1 from n limit 10) select id, 'row ' || id as name from n"})
        handle = made.result.structured_content["handleId"]
        assert len(made.result.structured_content["rows"]) == 10 and f"held as Arrow handle {handle}" in made.result.content[0].text
        done = await arrow.call_tool(other, "ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{db}", "table": "moved"})
        assert not done.result.is_error, done.result.content[0].text
        assert read(db, "select id, name from moved order by id") == [(n, f"row {n}") for n in range(1, 11)]
        exported = await arrow.call_tool(other, "export_handle_jsonld", {"handleId": handle})
        assert not exported.result.is_error, exported.result.content[0].text
        assert json.loads(exported.result.content[0].text)["@graph"] == made.result.structured_content["rows"]


@pytest.mark.anyio
async def test_shared_memory_by_name_is_not_fetched(tmp_path):
    """POSIX shared memory by name has no seals, so this server does not read tables from it."""
    plane, python = python_server(transports=["shm-posix"])
    arrow = DataClient(trust_posix=True)
    try:
        async with Client(python, extensions=[arrow]) as py, Client(StdioServerParameters(command=str(BINARY), args=["--allow", "*"], env=dict(os.environ)), extensions=[arrow]) as cpp:
            made = await arrow.call_tool(py, "make", {"rows": 30_000})
            if made.envelope["transport"]["kind"] != "shm-posix":
                pytest.skip("this platform did not offer shm-posix")
            refused = await arrow.call_tool(cpp, "ingest_arrow_handle", {"handleId": made.handle, "uri": f"sqlite:///{tmp_path / 'out.db'}", "table": "t"})
            assert refused.result.is_error and "shm-posix" in refused.result.content[0].text
    finally:
        plane.close()


def bad_text() -> pa.RecordBatch:
    """A string column whose bytes are not UTF-8: what a careless or hostile producer could send."""
    column = pa.StringArray.from_buffers(3, pa.py_buffer(pa.array([0, 2, 4, 6], pa.int32()).buffers()[1].to_pybytes()), pa.py_buffer(b"ok\xff\xfeok"))
    return pa.RecordBatch.from_arrays([pa.array([1, 2, 3], pa.int64()), column], ["id", "name"])


def bad_offsets() -> pa.RecordBatch:
    """A string column whose offsets point past the end of its data."""
    column = pa.StringArray.from_buffers(3, pa.py_buffer(pa.array([0, 2, 9000, 4], pa.int32()).buffers()[1].to_pybytes()), pa.py_buffer(b"abcd"))
    return pa.RecordBatch.from_arrays([pa.array([1, 2, 3], pa.int64()), column], ["id", "name"])


class Careless(flight.FlightServerBase):
    def __init__(self, batch):
        super().__init__("grpc://127.0.0.1:0")
        self.batch = batch

    def do_get(self, context, ticket):
        return flight.GeneratorStream(self.batch.schema, iter([self.batch]))


def flight_data(header: bytes = b"", body: bytes = b"", app_metadata: bytes = b"") -> bytes:
    """One arrow.flight.protocol.FlightData message, encoded by hand: data_header is field 2, app_metadata 3, data_body 1000."""
    def varint(number: int) -> bytes:
        out = bytearray()
        while number >= 0x80:
            out.append(number & 0x7F | 0x80)
            number >>= 7
        return bytes(out + bytes([number]))

    def field(number: int, value: bytes) -> bytes:
        return varint(number << 3 | 2) + varint(len(value)) + value if value else b""

    return field(2, header) + field(3, app_metadata) + field(1000, body)


def test_a_flight_message_without_rows_is_not_the_end(server, tmp_path):
    """A producer may send application metadata alone between batches. The rows after it are still rows."""
    grpc = pytest.importorskip("grpc")
    from concurrent import futures

    table = pa.table({"id": pa.array(range(6), pa.int64()), "name": ["a", "b", "c", "d", "e", "f"]})
    first, second = table.to_batches(max_chunksize=3)
    schema = pa.ipc.read_message(table.schema.serialize())
    messages = [flight_data(schema.metadata.to_pybytes())]
    for batch in (first, None, second, None):  # None: a message that carries nothing but application metadata
        if batch is None:
            messages.append(flight_data(app_metadata=b"progress"))
        else:
            message = pa.ipc.read_message(batch.serialize())
            messages.append(flight_data(message.metadata.to_pybytes(), message.body.to_pybytes()))

    class Producer(grpc.GenericRpcHandler):
        def service(self, details):
            if details.method == "/arrow.flight.protocol.FlightService/DoGet":
                return grpc.unary_stream_rpc_method_handler(lambda request, context: iter(messages))
            return None

    producer = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    producer.add_generic_rpc_handlers((Producer(),))
    port = producer.add_insecure_port("127.0.0.1:0")
    producer.start()
    try:
        with flight.connect(f"grpc+tcp://127.0.0.1:{port}") as client:  # what Arrow's own client sees, message by message
            reader, seen = client.do_get(flight.Ticket(b"x")), []
            while True:
                try:
                    chunk = reader.read_chunk()
                except StopIteration:
                    break
                seen.append(chunk.data.num_rows if chunk.data is not None else chunk.app_metadata.to_pybytes())
            assert seen == [3, b"progress", 3, b"progress"]
        handle = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"
        envelope = {
            "version": "1.0.0", "handleId": handle, "format": {"container": "arrow_ipc", "ipcFraming": "stream"},
            "lease": {"expiresAt": "2099-01-01T00:00:00.000Z", "releasePolicy": "explicit_or_ttl"},
            "transport": {"kind": "flight", "endpoints": [{"ticketBase64": "eA==", "locations": [f"grpc+tcp://127.0.0.1:{port}"]}]},
        }
        db = tmp_path / "out.db"
        done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{db}", "table": "t"}, meta={INPUTS: {handle: envelope}})
        assert done["structuredContent"]["rowsWritten"] == 6 and read(db, "select id, name from t order by id") == list(zip(range(6), "abcdef"))
        exported = json.loads(text_of(server.ok("export_handle_jsonld", {"handleId": handle}, meta={INPUTS: {handle: envelope}})))
        assert [node["id"] for node in exported["@graph"]] == list(range(6))
    finally:
        producer.stop(0)


@pytest.mark.parametrize("make", [bad_text, bad_offsets])
def test_rows_from_elsewhere_are_checked_before_they_are_used(server, tmp_path, place, make):
    """Another server's bytes are validated in full; what fails goes no further, and this server carries on."""
    batch = make()
    db = tmp_path / "out.db"
    handle = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    envelope = {
        "version": "1.0.0", "handleId": handle, "format": {"container": "arrow_ipc", "ipcFraming": "stream"},
        "lease": {"expiresAt": "2099-01-01T00:00:00.000Z", "releasePolicy": "explicit_or_ttl"},
    }

    # Over Flight.
    careless = Careless(batch)
    threading.Thread(target=careless.serve, daemon=True).start()
    try:
        over_flight = {**envelope, "transport": {"kind": "flight", "endpoints": [{"ticketBase64": "eA==", "locations": [f"grpc+tcp://127.0.0.1:{careless.port}"]}]}}
        for tool, arguments in (("ingest_arrow_handle", {"uri": f"sqlite:///{db}", "table": "t"}), ("export_handle_jsonld", {})):
            said = server.refused(tool, {"handleId": handle, **arguments}, meta={INPUTS: {handle: over_flight}})
            assert "not valid Arrow" in said, said
    finally:
        careless.shutdown()

    # In sealed memory, with a digest that matches: sealed and intact is not the same as well-formed.
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, batch.schema) as writer:
        writer.write_batch(batch)
    data = sink.getvalue().to_pybytes()
    fd = os.memfd_create("careless", os.MFD_ALLOW_SEALING)
    os.write(fd, data)
    fcntl.fcntl(fd, 1033, 0x1 | 0x2 | 0x4 | 0x8)  # F_ADD_SEALS: seal, shrink, grow, write
    path = str(place / "claim.sock")
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(path)
    listener.listen(4)

    def answer():
        while True:
            try:
                peer, _ = listener.accept()
            except OSError:
                return
            with peer:
                peer.recv(16)
                socket.send_fds(peer, [b"\0"], [fd])

    threading.Thread(target=answer, daemon=True).start()
    try:
        sealed = {**envelope, "format": {"container": "arrow_ipc", "ipcFraming": "file"}, "integrity": {"algorithm": "sha256", "footerDigestHex": file_digest(data)},
                  "transport": {"kind": "shm-memfd", "udsAncillaryPath": path, "transferToken": "ab" * 16, "offsetBytes": 0, "lengthBytes": len(data),
                                "seals": ["F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW", "F_SEAL_SEAL"]}}
        said = server.refused("ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{db}", "table": "t"}, meta={INPUTS: {handle: sealed}})
        assert "not valid Arrow" in said and "rolled back" in said, said
    finally:
        listener.close()
        os.close(fd)

    assert not db.exists() or read(db, "select count(*) from sqlite_master") == [(0,)]
    assert server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]["rowCount"] == 1


def test_shared_memory_is_taken_as_agreed_or_not_at_all(server, place):
    """One descriptor of sealed memory, with the table at a multiple of 64 bytes. Whatever else a producer sends is refused, and nothing of it stays open."""
    table = numbers(100)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    data = sink.getvalue().to_pybytes()

    def memory(content: bytes, seals: int = 0x2 | 0x4 | 0x8) -> int:
        fd = os.memfd_create("made here", os.MFD_ALLOW_SEALING)
        os.write(fd, content)
        fcntl.fcntl(fd, 1033, seals)  # F_ADD_SEALS: shrink, grow and write
        return fd

    sealed, unsealed, moved = memory(data), memory(data, 0), memory(b"\0" * 64 + data)
    path = str(place / "claim.sock")
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(path)
    listener.listen(1)
    answers: list = []

    def answer():
        while True:
            try:
                peer, _ = listener.accept()
            except OSError:
                return
            with peer:
                peer.recv(16)
                socket.send_fds(peer, [b"\0"], answers.pop(0))

    threading.Thread(target=answer, daemon=True).start()
    handle = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"

    def envelope(offset: int = 0) -> dict:
        return {"version": "1.0.0", "handleId": handle, "format": {"container": "arrow_ipc", "ipcFraming": "file"}, "integrity": {"algorithm": "sha256", "footerDigestHex": file_digest(data)},
                "lease": {"expiresAt": "2099-01-01T00:00:00.000Z", "releasePolicy": "explicit_or_ttl"},
                "transport": {"kind": "shm-memfd", "udsAncillaryPath": path, "transferToken": "ab" * 16, "offsetBytes": offset, "lengthBytes": len(data),
                              "seals": ["F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW", "F_SEAL_SEAL"]}}

    def export(call: str, sent: list, offset: int = 0) -> str:
        answers.append(sent)
        return text_of(server.__getattribute__(call)("export_handle_jsonld", {"handleId": handle, "maxRows": 1}, meta={INPUTS: {handle: envelope(offset)}})) if call == "ok" \
            else server.refused("export_handle_jsonld", {"handleId": handle, "maxRows": 1}, meta={INPUTS: {handle: envelope(offset)}})

    try:
        assert json.loads(export("ok", [sealed]))["@graph"] == json.loads(export("ok", [moved], 64))["@graph"] == [{"id": 0, "name": "row 0"}]
        before = len(os.listdir(f"/proc/{server.process.pid}/fd"))
        assert "not sealed" in export("refused", [unsealed])  # nobody may be able to write it any more
        for _ in range(5):
            assert "more than the one descriptor" in export("refused", [sealed, sealed])
            assert "more than the one descriptor" in export("refused", [sealed, unsealed, moved, listener.fileno()])
        assert len(os.listdir(f"/proc/{server.process.pid}/fd")) == before
        assert "did not hand over the shared memory" in export("refused", [])
        assert "not a multiple of 64" in export("refused", [moved], 8)  # which it does not even ask for
    finally:
        listener.close()
        for fd in (sealed, unsealed, moved):
            os.close(fd)


def test_flight_on_another_machine_needs_permission(start, tmp_path):
    """A descriptor can name any address. Only this machine is fetched from, unless the operator lists more."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("192.0.2.1", 9))
            address = probe.getsockname()[0]
    except OSError:
        pytest.skip("this machine has no address but loopback")
    if address.startswith("127."):
        pytest.skip("this machine has no address but loopback")
    port = free_port()
    holder = start("--flight-uri", f"grpc://0.0.0.0:{port}", "--flight-advertise", f"grpc+tcp://{address}:{port}", "--inline-threshold", "0")
    made = holder.ok("scan_object_storage", {"uri": str(write(tmp_path / "n.arrow", numbers(500)))}, meta={EXT: {"version": "1.0.0", "transports": ["flight-grpc"]}})
    envelope = made["_meta"][EXT]
    handle = envelope["handleId"]
    assert envelope["transport"]["endpoints"][0]["locations"] == [f"grpc+tcp://{address}:{port}"]
    call = ({"handleId": handle, "uri": f"sqlite:///{tmp_path / 'out.db'}", "table": "t", "mode": "create_append"},)
    direct = {"no_grpc_proxy": address}  # gRPC sends other machines' addresses through $http_proxy when there is one
    assert "--allow-flight-host" in start(env=direct).refused("ingest_arrow_handle", *call, meta={INPUTS: {handle: envelope}})
    assert "not allowed to reach" in start("--allow-flight-host", "data.example", env=direct).refused("ingest_arrow_handle", *call, meta={INPUTS: {handle: envelope}})
    for allowed in (address, "*"):
        loader = start("--allow-flight-host", allowed, env=direct)
        assert loader.ok("ingest_arrow_handle", *call, meta={INPUTS: {handle: envelope}})["structuredContent"]["rowsWritten"] == 500


def test_destinations_are_on_the_same_list_as_sources(start, tmp_path):
    """--allow says where this server may read from and write to; passwords never come back in an answer."""
    inside = tmp_path / "inside"
    inside.mkdir()
    server = start("--allow", f"sqlite:///{inside}/", "--allow", f"{tmp_path}/src.arrow")
    handle = hold(server, PEOPLE, tmp_path / "src.arrow")
    assert server.ok("ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{inside}/a.db", "table": "t"})["structuredContent"]["rowsWritten"] == 3
    for elsewhere in (f"sqlite:///{tmp_path}/b.db", f"sqlite:///{inside}/../b.db", f"sqlite:///{inside}/%2e%2e/b.db", "postgresql://u:hunter2@127.0.0.1:1/db", "duckdb://"):
        said = server.refused("ingest_arrow_handle", {"handleId": handle, "uri": elsewhere, "table": "t"})
        assert "sources" in said and "hunter2" not in said, said
    assert not (tmp_path / "b.db").exists()


def test_passwords_are_not_repeated(server, tmp_path):
    """Drivers and Arrow quote the address that they could not open. These do, and without what is secret in it."""
    handle = hold(server, PEOPLE, tmp_path / "src.arrow")
    missing = f"sqlite:///{tmp_path}/none.db?mode=ro&key=hunter2"
    for tool, arguments in (("query_database", {"uri": missing, "sql": "select 1"}), ("ingest_arrow_handle", {"uri": missing, "table": "t", "handleId": handle}),
                            ("scan_object_storage", {"uri": "file://loader:hunter2@elsewhere/x.parquet"})):
        said = server.refused(tool, arguments)
        assert "***" in said and "hunter2" not in said, said


def test_a_producer_that_does_not_answer(server, place):
    """Who takes a connection and says nothing does not hold a call for ever."""
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(place / "claim.sock"))
        listener.listen(1)
        envelope = {"version": "1.0.0", "handleId": NOBODY, "transport": {"kind": "shm-memfd", "udsAncillaryPath": str(place / "claim.sock"), "transferToken": "ab" * 16, "offsetBytes": 0, "lengthBytes": 64}}
        assert "did not answer" in server.refused("export_handle_jsonld", {"handleId": NOBODY}, meta={INPUTS: {NOBODY: envelope}})


def test_the_record_of_a_write_has_no_password(server, tmp_path, pg):
    """The table and its place are named by the URI they were given, but for what is secret in it."""
    handle = hold(server, PEOPLE, tmp_path / "src.arrow")
    done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": pg.uri.replace("test@", "test:hunter2@"), "table": "unsaid", "mode": "replace"})  # this server asks for none
    place = pg.uri.replace("test@", "test:***@")
    made = done["structuredContent"]["prov:generated"]
    assert "hunter2" not in json.dumps(done) and made["prov:atLocation"] == place and made["@id"] == f"{place}#table=unsaid"
