"""MCP on stdio: the stateless 2026-07-28 protocol, the 2025 handshake, and what is said to malformed input."""

import contextlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time

import anyio
import conftest
import jsonschema
import mcp_types
import pytest
from conftest import BINARY, EXT, MODERN, SERVER_INFO, text_of
from mcp import Client, StdioServerParameters

TOOLS = ["query_database", "scan_object_storage", "ingest_arrow_handle", "export_handle_jsonld"]
ONE = {"uri": "sqlite://", "sql": "select 1 as one"}


def test_discovery_needs_no_handshake(server):
    found = server.result("server/discover")
    mcp_types.DiscoverResult.model_validate(found)
    assert found["supportedVersions"] == ["2026-07-28"] and found["resultType"] == "complete"
    assert found["ttlMs"] > 0 and found["cacheScope"] == "public" and "handleId" in found["instructions"]
    assert found["_meta"][SERVER_INFO] == {"name": "arrow-mcp-hyperplane", "version": found["_meta"][SERVER_INFO]["version"]}
    assert "serverInfo" not in found  # 2026-07-28 says who answered in _meta, on every result

    plane = found["capabilities"]["extensions"][EXT]
    assert plane["version"] == "1.0.0" and plane["transports"] == ["shm-memfd", "flight-uds", "flight-grpc"]
    assert plane["ipcMetadataVersion"] == "V5" and plane["defaultLeaseTtlMs"] == 180_000 and plane["arrowVersion"].startswith("27.")

    # Every request stands alone: tools are listed and called with no session before them.
    listed = server.result("tools/list")
    mcp_types.ListToolsResult.model_validate(listed)
    assert [tool["name"] for tool in listed["tools"]] == TOOLS and listed["resultType"] == "complete" and listed["ttlMs"] > 0
    for tool in listed["tools"]:
        jsonschema.Draft202012Validator.check_schema(tool["inputSchema"])
        assert tool["inputSchema"]["type"] == "object" and tool["description"] and tool["title"]
    called = server.ok("query_database", ONE)
    mcp_types.CallToolResult.model_validate(called)
    assert called["resultType"] == "complete" and called["_meta"][SERVER_INFO]["name"] == "arrow-mcp-hyperplane"
    assert called["structuredContent"]["rowCount"] == 1 and '{"one":1}' in text_of(called)


def handshake(server, version):
    return server.result("initialize", {"protocolVersion": version, "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}, modern=False)


@pytest.mark.parametrize("asked, answered", [("2025-11-25", "2025-11-25"), ("2025-03-26", "2025-03-26"), ("2024-11-05", "2024-11-05"), ("1999-01-01", "2025-11-25")])
def test_the_2025_handshake(server, asked, answered):
    hello = handshake(server, asked)
    mcp_types.InitializeResult.model_validate(hello)
    assert hello["protocolVersion"] == answered and hello["serverInfo"]["name"] == "arrow-mcp-hyperplane"
    assert EXT in hello["capabilities"]["extensions"] and "resultType" not in hello and "_meta" not in hello
    server.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
    server.silent()  # a notification is never answered
    assert server.result("ping", modern=False) == {}
    listed = server.result("tools/list", modern=False)
    assert [tool["name"] for tool in listed["tools"]] == TOOLS and "resultType" not in listed and "ttlMs" not in listed
    called = server.ok("query_database", ONE, modern=False)
    assert "resultType" not in called and "_meta" not in called and called["structuredContent"]["rowCount"] == 1
    server.send([{"jsonrpc": "2.0", "id": "in a batch", "method": "ping"}])
    if answered == "2025-03-26":  # the only version that has batches
        assert server.read() == [{"jsonrpc": "2.0", "id": "in a batch", "result": {}}]
    else:
        assert (refused := server.read())["id"] is None and refused["error"]["code"] == -32600


def test_a_batch_is_answered_with_a_batch(server):
    """MCP 2025-03-26: a client may send several messages as an array. Every request in it is answered, and nothing else."""
    handshake(server, "2025-03-26")
    ping, note, response = {"jsonrpc": "2.0", "id": 1, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/initialized"}, {"jsonrpc": "2.0", "id": 9, "result": {}}
    call = {"jsonrpc": "2.0", "id": "two", "method": "tools/call", "params": {"name": "query_database", "arguments": ONE}}
    server.send([ping, note, call, response, {**ping, "id": 3, "method": "tools/list"}, {**ping, "id": 4, "method": "no/such"}, {**ping, "id": 5, "method": "initialize"}])
    answers = {answer["id"]: answer for answer in server.read()}
    assert set(answers) == {1, "two", 3, 4, 5} and answers[1]["result"] == {} and len(answers[3]["result"]["tools"]) == len(TOOLS)
    assert answers["two"]["result"]["structuredContent"]["rowCount"] == 1
    assert answers[4]["error"]["code"] == -32601 and answers[5]["error"]["code"] == -32600  # a handshake stands alone

    server.send([note, response])
    server.silent()
    server.send([])  # not a batch: there is nothing in it
    assert (answer := server.read())["id"] is None and answer["error"]["code"] == -32600
    server.send([5, [ping]])
    assert [(answer["id"], answer["error"]["code"]) for answer in server.read()] == [(None, -32600)] * 2
    # Which request the unreadable number is in cannot be told, so none of them is carried out.
    server.send('[{"jsonrpc":"2.0","id":6,"method":"ping"},{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"query_database","arguments":{"uri":"sqlite://","sql":"select 1","maxRows":1e400}}}]')
    assert [(answer["id"], answer["error"]["code"]) for answer in server.read()] == [(6, -32602), (7, -32602)]

    handshake(server, "2025-11-25")
    server.send([ping])
    assert server.read()["error"]["code"] == -32600


def test_a_batch_does_not_hold_anything_up(server, gate):
    """The calls in a batch run side by side, and what is sent after it is answered while they do."""
    handshake(server, "2025-03-26")
    held = gate()
    server.send([{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": held.query} for id in ("a", "b")] + [{"jsonrpc": "2.0", "id": "c", "method": "ping"}])
    for _ in range(2):
        assert held.waiting.acquire(timeout=60)  # both queries are running, and neither can end
    assert server.result("ping", modern=False) == {}
    held.open.set()
    answers = {answer["id"]: answer["result"] for answer in server.read()}
    assert answers["c"] == {} and answers["a"]["structuredContent"]["rowCount"] == answers["b"]["structuredContent"]["rowCount"] == 1000


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["2026-07-28", "legacy"])
async def test_the_official_client_in_both_eras(mode):
    # The SDK starts a server with a handful of variables only, and ADBC_DRIVER_PATH is not one of them: the server is given all of them.
    async with Client(StdioServerParameters(command=str(BINARY), env=dict(os.environ)), mode=mode) as client:
        assert [tool.name for tool in (await client.list_tools()).tools] == TOOLS
        result = await client.call_tool("query_database", {"uri": "sqlite://", "sql": "select 7 as n, 'x' as s union all select 8, null"})
        assert not result.is_error and result.structured_content["rowCount"] == 2
        assert [column["name"] for column in result.structured_content["columns"]] == ["n", "s"]
        assert '{"n":8,"s":null}' in result.content[0].text
        failed = await client.call_tool("query_database", {"uri": "sqlite://", "sql": "select * from nowhere"})
        assert failed.is_error and "nowhere" in failed.content[0].text


def test_what_is_not_understood_is_said_so(server):
    # A version this server does not speak: the error names the ones it does.
    old = {**MODERN, "io.modelcontextprotocol/protocolVersion": "2027-01-01"}
    server.send({"jsonrpc": "2.0", "id": "a", "method": "tools/list", "params": {"_meta": old}})
    refused = server.read()
    assert refused["id"] == "a" and refused["error"]["code"] == -32022
    assert refused["error"]["data"] == {"supported": ["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"], "requested": "2027-01-01"}

    server.send({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}}})
    assert server.read()["error"]["code"] == -32602  # a 2026-07-28 request says what its client can do

    assert server.error("resources/list")["code"] == -32601
    assert server.error("tools/call", {"name": "drop_everything", "arguments": {}})["code"] == -32602
    assert server.error("tools/call", {"arguments": {}})["code"] == -32602
    assert server.error("tools/call", {"name": "query_database", "arguments": []})["code"] == -32602

    for junk, code in [("{not json", -32700), ("[]", -32600), ('[{"jsonrpc":"2.0","id":1,"method":"ping"}]', -32600), ('"text"', -32600), ('{"jsonrpc":"2.0","id":5}', -32600),
                       ('{"jsonrpc":"2.0","id":{"a":1},"method":"ping"}', -32600), ('{"jsonrpc":"2.0","id":1.5,"method":"ping"}', -32600)]:
        server.send(junk)
        answer = server.read()
        assert answer["error"]["code"] == code, junk
        assert answer["id"] in (None, 5)

    # Notifications, answers to requests this server never made, and blank lines get no reply.
    for quiet in ['{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}', '{"jsonrpc":"2.0","method":"tools/list"}',
                  '{"jsonrpc":"2.0","id":9,"result":{}}', '{"jsonrpc":"2.0","id":9,"error":{"code":1,"message":"x"}}', "", "\r"]:
        server.send(quiet)
    server.silent()

    # JSON does not limit its numbers. A request with one that cannot be read here has a sender who waits, and is told which request it was.
    for number in ("100000000000000000000", "18446744073709551616", "-9223372036854775809", "1e400", "-1.5E+999"):
        for place in ('"method":"tools/call","params":{"name":"query_database","arguments":{"uri":"sqlite://","sql":"select 1","maxRows":%s}}', '"method":"ping","params":{"_meta":{"progressToken":%s}}'):
            server.send('{"jsonrpc":"2.0","id":"n\\"1",' + place % number + "}")
            answer = server.read()
            assert answer["id"] == 'n"1' and answer["error"]["code"] == -32602 and "beyond 64 bits" in answer["error"]["message"], number
        server.send('{"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":%s}}' % number)
        server.send('{"jsonrpc":"2.0","id":9,"result":{"x":%s}}' % number)
        server.send('{"jsonrpc":"2.0","id":%s,"method":"ping"}' % number)  # as an id it cannot be given back
        assert (answer := server.read())["id"] is None and answer["error"]["code"] == -32600
    for broken in ('{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":01}}', '{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":1.}}', '{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":1e400,}}'):
        server.send(broken)
        assert (answer := server.read())["id"] is None and answer["error"]["code"] == -32700, broken
    server.silent()

    # String ids come back as they were sent, whatever is in them.
    server.send({"jsonrpc": "2.0", "id": 'a "quoted" \u00e9\n id', "method": "ping"})
    assert server.read()["id"] == 'a "quoted" \u00e9\n id'
    assert server.result("tools/list")["tools"]  # and after all that, the server still works


def test_wrong_arguments_are_for_the_model_to_fix(server):
    """A tool that is called wrongly answers in words, as a result, so that the model can try again."""
    for name, arguments, says in [
        ("query_database", {"uri": "sqlite://"}, "'uri' and 'sql' are required"),
        ("query_database", {"uri": 5, "sql": "select 1"}, "as strings"),
        ("query_database", {"uri": "no scheme", "sql": "select 1"}, "scheme://"),
        ("query_database", {**ONE, "maxRows": 0}, "maxRows"),
        ("query_database", {**ONE, "maxRows": "many"}, "maxRows"),
        ("query_database", {**ONE, "previewRows": 51}, "previewRows"),
        ("query_database", {**ONE, "jsonldSubjectTemplate": "https://example.org/{"}, "never closed"),
        ("query_database", {**ONE, "jsonldLayout": "triples"}, "framed_entities or rdf_quads"),
        ("scan_object_storage", {}, "'uri' is required"),
        ("scan_object_storage", {"uri": "/nowhere/at/all.parquet"}, "nothing at that location"),
        ("scan_object_storage", {"uri": "/tmp", "format": "xlsx"}, "parquet, ipc or csv"),
        ("scan_object_storage", {"uri": "/tmp", "columns": "a"}, "list of column names"),
        ("export_handle_jsonld", {"handleId": "hdl_" + "0" * 26}, "Unknown or expired"),
        ("export_handle_jsonld", {"handleId": "../../etc/passwd"}, "not an Arrow handle"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://"}, "'handleId', 'uri' and 'table' are required"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t", "mode": "upsert"}, "create, append, replace or create_append"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t", "parallelConnections": 64}, "from 1 to 16"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t", "mode": 7}, "create, append, replace or create_append"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t", "schema": 7}, "'schema' must be a string"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t", "catalog": ["main"]}, "'catalog' must be a string"),
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite:///tmp/x.db", "table": "t"}, "Unknown or expired"),
    ]:
        assert says in server.refused(name, arguments), (name, arguments)
    assert "needs arguments" in text_of(server.result("tools/call", {"name": "query_database"}))
    # Whole numbers written as 5.0, as some clients do, are whole numbers.
    assert server.ok("query_database", {**ONE, "maxRows": 5.0, "previewRows": 0.0})["structuredContent"]["rowCount"] == 1


def test_an_argument_that_a_tool_does_not_have_is_refused(server):
    """A misspelt argument is not ignored without a word. What a tool accepts is what its schema says."""
    for tool in server.result("tools/list")["tools"]:
        name, schema = tool["name"], tool["inputSchema"]
        said = server.refused(name, {**dict.fromkeys(schema["required"], "x"), "max_rows": 5})
        assert said == f"{name} has no argument 'max_rows'. Its arguments are: {', '.join(schema['properties'])}"
        assert schema["additionalProperties"] is False
        for argument in schema["properties"]:
            assert "has no argument" not in text_of(server.tool(name, {argument: None})), (name, argument)


def test_a_preview_is_short_whatever_the_rows_are(server):
    """The model is shown the first rows. A row that is long because it has many columns, or because of what is in them, is not all it gets to see."""
    wide = server.ok("query_database", {"uri": "sqlite://", "sql": "select " + ", ".join(f"'{'x' * 100}' as column_{n}" for n in range(1500))})
    assert "The first row is too long to show here." in text_of(wide) and len(text_of(wide)) < 5_000 and wide["structuredContent"]["rowCount"] == 1
    for pad in range(4):  # the list of columns is cut too, and never inside a character
        names = server.ok("query_database", {"uri": "sqlite://", "sql": "select " + ", ".join(f'1 as "{"x" * pad}{"é€😀" * 3}{n}"' for n in range(120))})
        assert "...]" in text_of(names) and "\ufffd" not in text_of(names)
    long = server.ok("query_database", {"uri": "sqlite://", "sql": "with recursive n(i) as (select 0 union all select i + 1 from n limit 50) select i, "
                                        + ", ".join(f"'{'y' * 190}' as c{n}" for n in range(20)) + " from n", "previewRows": 50})
    shown = text_of(long).count('{"i":')
    assert 1 < shown < 50 and f"First {shown} rows:" in text_of(long) and len(text_of(long)) < 25_000


def test_calls_run_side_by_side(server, gate):
    """Tool calls do not wait for each other, and each answer is still one whole line."""
    held = gate()
    long = server.post("tools/call", held.query)
    assert held.waiting.acquire(timeout=60)  # it runs, and does not end before the others have been answered
    assert '{"one":1}' in text_of(server.ok("query_database", ONE)) and server.result("tools/list")["tools"]
    held.open.set()
    assert server.read()["id"] == long
    slow = "with recursive n(i) as (select 0 union all select i + 1 from n limit 300000) select count(*) as c, {} as tag from n"
    sent = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": slow.format(tag)}}) for tag in range(12)]
    quick = server.post("tools/list")
    answers = {}
    while len(answers) < len(sent) + 1:
        answer = server.read()
        answers[answer["id"]] = answer["result"]
    for tag, request in enumerate(sent):
        assert f'{{"c":300000,"tag":{tag}}}' in text_of(answers[request])
    assert answers[quick]["tools"]


def test_stdout_carries_only_the_protocol(start, tmp_path):
    """However large a message is, the stream stays one JSON document a line."""
    server = start()
    big = "x" * (3 << 20)
    echoed = server.ok("query_database", {"uri": "sqlite://", "sql": f"select '{big}' as s", "previewRows": 1})
    assert echoed["structuredContent"]["byteSize"] >= len(big) and len(text_of(echoed)) < 2000  # the preview is cut, the table is not
    # A line that never ends is dropped once it is longer than a message may be; the next one is read normally.
    chunk = b"y" * (1 << 20)
    for _ in range(66):
        server.process.stdin.write(chunk)
    server.send("")
    assert "longer than 64 MiB" in server.read(timeout=120)["error"]["message"]
    assert server.result("ping", modern=False) == {}


def test_leaving(start):
    """When the client closes the stream the server finishes what it is doing, cleans up and exits."""
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    server = start("--inline-threshold", "0")
    made = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer)
    socket_path = made["_meta"][EXT]["transport"]["udsAncillaryPath"]
    assert os.path.exists(socket_path) and oct(os.stat(os.path.dirname(socket_path)).st_mode)[-3:] == "700"
    # A call that is still running when the stream closes is answered before the process goes.
    last = server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": "with recursive n(i) as (select 0 union all select i + 1 from n limit 500000) select count(*) as c from n"}})
    server.process.stdin.write(b'{"jsonrpc":"2.0","id":"no newline","method":"ping"}')  # it is a message all the same
    server.process.stdin.close()
    assert server.read() == {"jsonrpc": "2.0", "id": "no newline", "result": {}}
    answer = server.read()
    assert answer["id"] == last and '{"c":500000}' in text_of(answer["result"])
    assert server.close() == 0 and not os.path.exists(os.path.dirname(socket_path))

    # A signal stops it as cleanly.
    other = start("--inline-threshold", "0")
    path = other.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer)["_meta"][EXT]["transport"]["udsAncillaryPath"]
    other.process.send_signal(signal.SIGTERM)
    started = time.monotonic()
    assert other.process.wait(20) == 0 and time.monotonic() - started < 10 and not os.path.exists(os.path.dirname(path))


def test_a_call_that_was_answered_was_not_still_running(start):
    """A client may end the server as soon as it has the last answer. Then nothing was left without one, and nothing is said."""
    for _ in range(10):
        server = start()
        assert server.ok("query_database", ONE)
        server.process.terminate()
        assert server.process.wait(20) == 0 and server.stderr() == ""


def test_a_server_that_crashes_on_its_way_out_is_noticed(tmp_path, monkeypatch):
    """Not by the server, but by these tests: each of them looks at how its server ends."""
    crashing = tmp_path / "server"
    crashing.write_text(f'#!/bin/sh\n"{BINARY}" "$@"\nkill -ABRT $$\n')
    crashing.chmod(0o755)
    monkeypatch.setattr(conftest, "BINARY", crashing)
    server = conftest.Raw()
    assert server.result("ping", modern=False) == {}
    with pytest.raises(AssertionError, match="did not leave in good order: -6"):
        server.stop()


def test_calls_that_do_not_end_are_stopped(place, start, gate):
    """The server waits for running calls when its input ends, but not for ever. Then it stops them, says how many, and that it failed."""
    held, short = gate(), gate()
    server = start("--drain-seconds", "0", env={"XDG_RUNTIME_DIR": str(place)})
    for _ in range(2):
        server.post("tools/call", held.query)
        assert held.waiting.acquire(timeout=60)
    assert server.close() == 1 and "2 calls were still running 0 s after the input ended (--drain-seconds), and got no answer. 0 did not stop." in server.stderr()
    assert os.listdir(place) == []

    # A signal is heard during that wait as well, however long it was meant to be.
    server = start("--drain-seconds", "3600", env={"XDG_RUNTIME_DIR": str(place)})
    server.post("tools/call", held.query)
    last = server.post("tools/call", short.query)
    assert held.waiting.acquire(timeout=60) and short.waiting.acquire(timeout=60)
    server.process.stdin.close()
    short.open.set()
    assert server.read()["id"] == last  # so the server has gone on without its input
    server.process.send_signal(signal.SIGINT)  # as Ctrl-C does
    assert server.process.wait(60) == 0 and "1 call was still running when the signal to stop came" in server.stderr()
    assert os.listdir(place) == []


@pytest.mark.anyio
async def test_a_client_that_hangs_up_during_a_call_leaves_nothing_behind(place, gate):
    """The SDK gives a server two seconds to leave, then two more after a signal, and then kills it. Its sockets are gone by then."""
    held = gate()
    async with Client(StdioServerParameters(command=str(BINARY), args=["--allow", "flightsql://"], env={**os.environ, "XDG_RUNTIME_DIR": str(place)})) as client:
        async with anyio.create_task_group() as calls:
            calls.start_soon(client.call_tool, "query_database", held.query["arguments"])
            assert await anyio.to_thread.run_sync(lambda: held.waiting.acquire(timeout=60)), "the query did not get to its database"
            assert len(os.listdir(place)) == 1
            calls.cancel_scope.cancel()
    assert os.listdir(place) == []


def test_a_client_that_is_gone_leaves_nothing_behind(place, start):
    """Nobody reads the next answer. To write it does not end the server before it has taken its sockets away."""
    read, write = os.pipe()
    server = start(env={"XDG_RUNTIME_DIR": str(place)}, stdout=write)
    os.close(write)
    server.post("ping")
    assert os.read(read, 1000) and len(os.listdir(place)) == 1
    os.close(read)
    server.post("ping")
    assert server.close() == 0 and os.listdir(place) == []


def test_options(start):
    usage = subprocess.run([str(BINARY), "--help"], capture_output=True, text=True)
    assert usage.returncode == 0 and "--flight-uri" in usage.stdout and "--allow" in usage.stdout
    assert "Apache Arrow 27." in subprocess.run([str(BINARY), "--version"], capture_output=True, text=True).stdout
    for wrong in (["--no-such-option", "1"], ["--lease-seconds", "soon"], ["--lease-seconds"], ["--lease-seconds", "0"], ["--lease-seconds", "10000000000"], ["--max-held-bytes", str(2**63 - 1)],
                  ["--max-result-bytes", str(2**63)], ["--flight-uri", "grpc+tls://127.0.0.1:0"], ["--flight-uri", "grpc://127.0.0.1"], ["--flight-uri", "grpc+unix://tmp/tmp/flight.sock"],
                  ["--flight-uri", "grpc+unix:///no/such/directory/flight.sock"], ["--flight-advertise", "data.example:9000"],
                  ["--flight-advertise", "http://data.example:9000"], ["--flight-advertise", "grpc://data.example"], ["--drain-seconds", "3601"], ["--drain-seconds", "-1"], ["stray"]):
        failed = subprocess.run([str(BINARY), *wrong], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30)
        assert failed.returncode != 0 and failed.stdout == "" and "arrow_mcp_server:" in failed.stderr, wrong
    # The longest lease there is works like any other.
    patient = start("--lease-seconds", "315532800")
    kept = patient.ok("query_database", ONE)["structuredContent"]["handleId"]
    assert patient.ok("export_handle_jsonld", {"handleId": kept}) and patient.result("io.github.josaum/arrow/extendLease", {"handleId": kept})["expiresAt"] > "2035"
    # Listening beyond this machine is allowed, and warned about.
    wide = start("--flight-uri", "grpc://0.0.0.0:0", "--flight-advertise", "grpc://data.example:9000")
    assert wide.ok("query_database", ONE)["structuredContent"]["flightLocation"] == "grpc://data.example:9000"
    assert "without TLS" in wide.stderr()
    assert json.dumps(wide.result("server/discover")["capabilities"])  # and it serves


@pytest.mark.skipif(sys.platform != "linux", reason="needs /proc")
def test_drivers_written_in_go_find_their_setting(start):
    """Go reads GODEBUG from the environment that the process began with, so the server starts over with it. cpp/README.md says what it is for."""
    for given, wanted in ((None, "schedtrace=2147483647"), ("madvdontneed=1", "madvdontneed=1,schedtrace=2147483647"), ("schedtrace=0", "schedtrace=0")):
        if given is None and "GODEBUG" in os.environ:
            continue
        env = {} if given is None else {"GODEBUG": given}
        server = start("--lease-seconds", 7, env=env)
        server.result("server/discover")
        process = f"/proc/{server.process.pid}"
        assert f"GODEBUG={wanted}".encode() in open(f"{process}/environ", "rb").read().split(b"\0")
        assert open(f"{process}/cmdline", "rb").read().split(b"\0")[1:] == [b"--allow", b"*", b"--lease-seconds", b"7", b""]
        assert open(f"{process}/comm").read().strip() == BINARY.name[:15]


@pytest.mark.skipif(sys.platform != "linux", reason="needs /proc")
def test_a_server_keeps_the_name_it_was_started_by(tmp_path):
    """Whoever looks for the process by the name of a link to it finds it, also after it has started over."""
    os.symlink(BINARY, tmp_path / "mcp-arrow")
    with subprocess.Popen([str(tmp_path / "mcp-arrow")], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as server:
        server.stdin.write(b'{"jsonrpc":"2.0","id":1,"method":"ping"}\n')
        server.stdin.flush()
        assert b'"id":1' in server.stdout.readline() and open(f"/proc/{server.pid}/comm").read().strip() == "mcp-arrow"
        server.stdin.close()
        assert server.wait(30) == 0


def test_a_version_that_is_no_text(server):
    """The version of the protocol is a string. A number there is refused, and not taken for the old handshake."""
    server.send({"jsonrpc": "2.0", "id": 1, "method": "ping", "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": 20260728}}})
    refused = server.read()
    assert refused["error"]["code"] == -32602 and "['io.modelcontextprotocol/protocolVersion'] must be a string" in refused["error"]["message"]


def test_a_cancelled_call_is_not_waited_for_when_the_input_ends(start, tmp_path):
    """SQLite cannot be interrupted. A call that its client has given up is no reason to stay for the whole of --drain-seconds, nor to call the end a failure."""
    with sqlite3.connect(tmp_path / "one.db") as connection:
        connection.execute("create table start as select 0 as i")
    server = start("--drain-seconds", 600)
    endless = "with recursive n(i) as (select i from start union all select i + 1 from n) select count(*) as c from n"
    call = server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{tmp_path}/one.db", "sql": endless}})

    def is_read() -> bool:  # nobody else can have the file to himself then: SQLite is in the query
        with contextlib.closing(sqlite3.connect(tmp_path / "one.db", timeout=0)) as connection:
            try:
                return connection.execute("begin exclusive") is None
            except sqlite3.OperationalError:
                return True

    waited = time.monotonic()
    while not is_read():
        assert time.monotonic() - waited < 30, "the query did not start"
        time.sleep(0.02)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
    assert server.ok("query_database", ONE)  # the server has read the cancellation by now
    assert server.close(timeout=120) == 0 and "1 call was cancelled and had not stopped when the server left." in server.stderr()
