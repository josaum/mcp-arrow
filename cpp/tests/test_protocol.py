"""MCP on stdio: the stateless 2026-07-28 protocol, the 2025 handshake, and what is said to malformed input."""

import json
import os
import signal
import subprocess
import time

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


@pytest.mark.parametrize("asked, answered", [("2025-11-25", "2025-11-25"), ("2025-03-26", "2025-03-26"), ("2024-11-05", "2024-11-05"), ("1999-01-01", "2025-11-25")])
def test_the_2025_handshake(server, asked, answered):
    hello = server.result("initialize", {"protocolVersion": asked, "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}, modern=False)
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
        ("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": "sqlite://", "table": "t"}, "Unknown or expired"),
    ]:
        assert says in server.refused(name, arguments), (name, arguments)
    assert "needs arguments" in text_of(server.result("tools/call", {"name": "query_database"}))
    # Whole numbers written as 5.0, as some clients do, are whole numbers.
    assert server.ok("query_database", {**ONE, "maxRows": 5.0, "previewRows": 0.0})["structuredContent"]["rowCount"] == 1


def test_calls_run_side_by_side(server):
    """Tool calls do not wait for each other, and each answer is still one whole line."""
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
    """Whatever a library prints, and however large a message is, the stream stays one JSON document a line."""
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
    server.process.stdin.close()
    answer = server.read()
    assert answer["id"] == last and '{"c":500000}' in text_of(answer["result"])
    assert server.close() == 0 and not os.path.exists(os.path.dirname(socket_path))

    # A signal stops it as cleanly.
    other = start("--inline-threshold", "0")
    path = other.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer)["_meta"][EXT]["transport"]["udsAncillaryPath"]
    other.process.send_signal(signal.SIGTERM)
    started = time.monotonic()
    assert other.process.wait(20) == 0 and time.monotonic() - started < 10 and not os.path.exists(os.path.dirname(path))


def test_options(start):
    usage = subprocess.run([str(BINARY), "--help"], capture_output=True, text=True)
    assert usage.returncode == 0 and "--flight-uri" in usage.stdout and "--allow" in usage.stdout
    assert "Apache Arrow 27." in subprocess.run([str(BINARY), "--version"], capture_output=True, text=True).stdout
    for wrong in (["--no-such-option", "1"], ["--lease-seconds", "soon"], ["--lease-seconds"], ["--flight-uri", "grpc+tls://127.0.0.1:0"], ["stray"]):
        failed = subprocess.run([str(BINARY), *wrong], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30)
        assert failed.returncode != 0 and failed.stdout == "" and "arrow_mcp_server:" in failed.stderr, wrong
    # Listening beyond this machine is allowed, and warned about.
    wide = start("--flight-uri", "grpc://0.0.0.0:0", "--flight-advertise", "grpc://data.example:9000")
    assert wide.ok("query_database", ONE)["structuredContent"]["flightLocation"] == "grpc://data.example:9000"
    assert "without TLS" in wide.stderr()
    assert json.dumps(wide.result("server/discover")["capabilities"])  # and it serves
