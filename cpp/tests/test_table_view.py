"""The page that shows a result as a table in the chat (MCP Apps): how the server offers it, and to whom.

What the page does with an answer is tested in a browser, in cpp/tests/view. docs/specs/live-table.md has the requirements.
"""

import json
import sqlite3
import re
import subprocess
import time
from pathlib import Path

import mcp_types
import pyarrow.flight as flight
import pytest
from conftest import BINARY, EXT, text_of
from test_protocol import TOOLS

PAGE = Path(__file__).resolve().parents[1] / "ui/table.html"
UI = "io.modelcontextprotocol/ui"
TYPE = "text/html;profile=mcp-app"
CAPABILITIES = "io.modelcontextprotocol/clientCapabilities"
PREVIEW = "io.github.josaum/arrow-preview"
TABLES = ["query_database", "scan_object_storage", "query_handles"]
EIGHT = "with recursive n(i) as (select 0 union all select i + 1 from n limit 8) select i, 'row ' || i as label from n"


def capable(**more) -> dict:
    """The capabilities of a client that shows pages."""
    return {"extensions": {UI: {"mimeTypes": [TYPE]}, **more}}


SHOWS = {CAPABILITIES: capable()}  # in 2026-07-28 every request says it


def hello(server, capabilities, version="2025-11-25"):
    """Before 2026-07-28 a client says once what it can do."""
    return server.result("initialize", {"protocolVersion": version, "capabilities": capabilities, "clientInfo": {"name": "test", "version": "1"}}, modern=False)


def address(server, **options) -> str:
    (page,) = server.result("resources/list", **options)["resources"]
    return page["uri"]


def fnv1a(data: bytes) -> str:
    value = 0xCBF29CE484222325
    for byte in data:
        value = ((value ^ byte) * 0x100000001B3) % 2**64
    return f"{value:016x}"


def test_the_page_is_a_resource(server):
    """R1. A client that shows pages is told that the server has resources, and the page is the one that there is."""
    found = server.result("server/discover", meta=SHOWS)
    mcp_types.DiscoverResult.model_validate(found)
    assert found["capabilities"]["resources"] == {"listChanged": False}
    assert list(found["capabilities"]) == ["tools", "resources", "extensions"] and found["ttlMs"] > 0

    listed = server.result("resources/list")
    mcp_types.ListResourcesResult.model_validate(listed)
    (page,) = listed["resources"]
    assert page["uri"].startswith("ui://") and page["mimeType"] == TYPE and page["name"] and page["title"] and page["description"]
    assert page["annotations"] == {"audience": ["user"]}  # it is nothing for a model to read
    assert listed["resultType"] == "complete" and listed["ttlMs"] > 0 and listed["cacheScope"] == "public"

    read = server.result("resources/read", {"uri": page["uri"]})
    mcp_types.ReadResourceResult.model_validate(read)
    (document,) = read["contents"]
    assert document["uri"] == page["uri"] and document["mimeType"] == TYPE
    assert document["text"] == PAGE.read_text(encoding="utf-8")  # the file of the repository, as it is
    assert read["resultType"] == "complete" and read["ttlMs"] > 0 and read["cacheScope"] == "public"
    # It asks the host for no domain, no permission and no origin of its own: those would be in `_meta.ui`.
    assert "_meta" not in page and "_meta" not in document

    templates = server.result("resources/templates/list")
    mcp_types.ListResourceTemplatesResult.model_validate(templates)
    assert templates["resourceTemplates"] == [] and templates["ttlMs"] > 0

    # A client gets the same whether or not it says with the request that it shows pages: a host says with each request
    # what matters for that request. Only what it is told beforehand differs.
    assert server.result("resources/list", meta=SHOWS) == listed and server.result("resources/read", {"uri": page["uri"]}, meta=SHOWS) == read
    assert "resources" not in server.result("server/discover")["capabilities"]


@pytest.mark.parametrize("version", ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"])
def test_the_page_before_2026(server, version):
    assert "resources" not in hello(server, {}, version)["capabilities"]
    said = hello(server, capable(), version)
    mcp_types.InitializeResult.model_validate(said)
    assert said["capabilities"]["resources"] == {"listChanged": False} and said["protocolVersion"] == version
    listed = server.result("resources/list", modern=False)
    (page,) = listed["resources"]
    assert set(listed) == {"resources"}  # no `ttlMs` and no `resultType`, which these versions do not have
    read = server.result("resources/read", {"uri": page["uri"]}, modern=False)
    assert set(read) == {"contents"} and read["contents"][0]["text"] == PAGE.read_text(encoding="utf-8")
    assert server.result("resources/templates/list", modern=False) == {"resourceTemplates": []}
    # These versions have a code of their own for a resource that is not there.
    missing = server.error("resources/read", {"uri": "ui://mcp-arrow/other.html"}, modern=False)
    assert missing["code"] == -32002 and "ui://mcp-arrow/other.html" in missing["message"]


def test_an_address_that_is_not_the_page(server):
    uri = address(server)
    for wrong in ["ui://mcp-arrow/other.html", uri + "x", uri[:-1], uri.upper(), uri + "?a=1", "file:///etc/passwd", "https://example.com/", ""]:
        error = server.error("resources/read", {"uri": wrong})
        assert error["code"] == -32602 and "no resource" in error["message"], (wrong, error)
    long = server.error("resources/read", {"uri": "ui://" + "a" * 100_000})
    assert long["code"] == -32602 and len(long["message"]) < 400  # it names the address, and not all of it
    for params in [{}, {"uri": 5}, {"uri": None}, {"uri": [uri]}, {"url": uri}]:
        error = server.error("resources/read", params)
        assert error["code"] == -32602 and "uri" in error["message"], (params, error)
    server.send({"jsonrpc": "2.0", "id": 77, "method": "resources/read"})
    assert server.read()["error"]["code"] == -32602
    assert server.result("resources/read", {"uri": uri})["contents"][0]["uri"] == uri  # and the server goes on


def test_the_address_changes_with_the_page(server):
    """A host may keep a page by its address. The address has a hash of the page in it, so that an old page is not shown for a new server."""
    assert address(server) == f"ui://mcp-arrow/table-{fnv1a(PAGE.read_bytes())}.html"


def test_the_page_brings_all_that_it_needs():
    """R1. The test in a browser shows that it asks for nothing. This one reads it: it is small, and it names no other place."""
    page = PAGE.read_bytes()
    assert len(page) <= 64_000
    text = page.decode("utf-8")
    assert text.startswith("<!doctype html>") and "\r" not in text
    # Its own policy lets it load nothing and send no request, whatever the host allows, and has the browser refuse to make
    # markup or script out of text. It comes before everything that it is about.
    (policy,) = re.findall(r'<meta http-equiv="Content-Security-Policy" content="([^"]*)">', text)
    assert policy.split("; ") == [
        "default-src 'none'", "script-src 'unsafe-inline'", "style-src 'unsafe-inline'", "base-uri 'none'", "form-action 'none'",
        "require-trusted-types-for 'script'", "trusted-types 'none'",
    ]  # fmt: skip
    assert text.index("Content-Security-Policy") < min(text.index("<style"), text.index("<script"), text.index("<title"))
    assert text.count("<script") == 1 and text.count("<style") == 1
    # No address of any kind, and none of the ways in which a page loads something, asks for something or keeps something.
    for pattern in [
        r"\b(https?|wss?|ftp|file|data|blob|javascript|about):", r"//[\w\[]", r"\b(src|href|srcset|action|formaction|poster|ping)\s*=", r"url\(", r"@import", r"@font-face",
        r"\bfetch\b", r"XMLHttpRequest", r"WebSocket", r"EventSource", r"sendBeacon", r"importScripts", r"\bimport\b", r"Worker", r"\.open\(", r"\blocation\b",
        r"<(link|iframe|frame|img|image|picture|audio|video|source|track|object|embed|form|base|a|area|svg|use)\b",  # its controls are buttons and inputs, in no form
        r"""\btype\s*=\s*["'](image|file|password|submit)""",
        r"innerHTML", r"outerHTML", r"insertAdjacentHTML", r"document\.write", r"\beval\b", r"\bFunction\b", r"setTimeout|setInterval", r"createContextualFragment|DOMParser|srcdoc",
        r"localStorage|sessionStorage|\bcookie|indexedDB|caches\b", r"\bnavigator\b",
    ]:  # fmt: skip
        assert re.search(pattern, text) is None, (pattern, re.search(pattern, text))


def shown(server, version):
    """The options of the requests of a client that shows pages: in 2026-07-28 with every request, before that once."""
    if version is None:
        return {"meta": SHOWS}
    hello(server, capable(), version)
    return {"modern": False}


@pytest.mark.parametrize("version", [None, "2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"])
def test_tools_say_that_they_have_the_page(start, version):
    """R2 and R5. To a client that shows pages, the three tools that answer with a table name the page, and none of the five can be called by a page."""
    server, plain = start(), start()
    options = shown(server, version)
    uri = address(server, **options)
    listed = server.result("tools/list", **options)
    if version is None:
        mcp_types.ListToolsResult.model_validate(listed)
    tools = {tool["name"]: tool for tool in listed["tools"]}
    assert list(tools) == TOOLS + [VIEW]
    for name, tool in tools.items():
        if name == VIEW:
            continue  # the page's own, which only the page may call: test_the_page_has_a_tool_of_its_own
        if name in TABLES:
            # The second key is the older spelling. The official SDK writes both, so hosts have been tried with both.
            assert tool["_meta"] == {"ui": {"resourceUri": uri, "visibility": ["model"]}, "ui/resourceUri": uri}, name
        else:
            assert tool["_meta"] == {"ui": {"visibility": ["model"]}}, name
    # Everything else about the tools is what every client is told.
    assert [{key: value for key, value in tool.items() if key != "_meta"} for tool in listed["tools"][:-1]] == plain.result("tools/list")["tools"]
    assert all("_meta" not in tool for tool in plain.result("tools/list")["tools"])


NOT_PAGES = [
    {},
    {"extensions": {}},
    {"extensions": {UI: {}}},
    {"extensions": {UI: {"mimeTypes": []}}},
    {"extensions": {UI: {"mimeTypes": ["text/html"]}}},  # another kind of page
    {"extensions": {UI: {"mimeTypes": ["TEXT/HTML;PROFILE=MCP-APP"]}}},
    {"extensions": {UI: {"mimeTypes": TYPE}}},
    {"extensions": {UI: {"mimeTypes": {TYPE: True}}}},
    {"extensions": {UI: {"mimeTypes": [5, None, [TYPE], {"type": TYPE}]}}},
    {"extensions": {UI: [TYPE]}},
    {"extensions": {UI: TYPE}},
    {"extensions": [UI]},
    {"extensions": None},
    {UI: {"mimeTypes": [TYPE]}},  # not among the extensions
    {"experimental": {UI: {"mimeTypes": [TYPE]}}},
]


def raw(server, message) -> bytes:
    server.send(message)
    return server.lines.get(timeout=90)


def settled(line: bytes) -> bytes:
    """An answer without what differs from one server to the next: the ids of handles, the times, and where Flight listens."""
    line = re.sub(rb"hdl_[0-9A-Z]{26}", b"hdl_X", line)
    line = re.sub(rb"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", b"T", line)
    return re.sub(rb"grpc\+tcp://127\.0\.0\.1:\d+", b"grpc+tcp://127.0.0.1:0", line)


def test_a_client_that_shows_no_pages_gets_what_it_got(start):
    """R2. What it is told of the server, its list of tools and its answers are, byte for byte, those of a server that has no page."""
    here, without = start(), start("--table-view", "none")
    envelope = {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}
    call = {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": EIGHT}}
    for number, capabilities in enumerate(NOT_PAGES):
        meta = {**envelope, CAPABILITIES: capabilities}
        for method, params in [("server/discover", {}), ("tools/list", {}), ("tools/call", call), ("ping", {})]:
            message = {"jsonrpc": "2.0", "id": f"{number} {method}", "method": method, "params": {**params, "_meta": meta}}
            assert settled(raw(here, message)) == settled(raw(without, message)), (capabilities, method)


@pytest.mark.parametrize("capabilities", NOT_PAGES, ids=range(len(NOT_PAGES)))
def test_a_client_of_before_2026_that_shows_no_pages(start, capabilities):
    here, without = start(), start("--table-view", "none")
    first = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "capabilities": capabilities, "clientInfo": {"name": "test", "version": "1"}}}
    assert raw(here, first) == raw(without, first)
    for number, (method, params) in enumerate([("tools/list", None), ("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": EIGHT}})]):
        message = {"jsonrpc": "2.0", "id": number, "method": method, **({"params": params} if params else {})}
        assert settled(raw(here, message)) == settled(raw(without, message)), method


def test_what_a_client_says_last_counts(server):
    """Before 2026-07-28 the server keeps what `initialize` said. A second one takes its place."""
    hello(server, capable())
    assert "_meta" in server.result("tools/list", modern=False)["tools"][0]
    hello(server, {})
    assert "_meta" not in server.result("tools/list", modern=False)["tools"][0]
    # A request of 2026-07-28 says for itself what its client can do, and takes nothing from the handshake.
    hello(server, capable())
    assert "_meta" not in server.result("tools/list")["tools"][0] and "_meta" in server.result("tools/list", meta=SHOWS)["tools"][0]


def rows_of(text: str) -> list:
    """The rows that the text of an answer shows to the model, each as the list of its values: one JSON object a line, after the line that counts them."""
    lines = text.split("\n")
    (start,) = [number for number, line in enumerate(lines) if re.fullmatch(r"First \d+ rows:|All \d+ rows:|The row:", line)]
    rows = []
    for line in lines[start + 1 :]:
        if not line.startswith("{"):
            break
        rows.append(list(json.loads(line).values()))
    return rows


@pytest.mark.parametrize("version", [None, "2025-11-25"])
def test_an_answer_has_its_rows_for_the_page(start, tmp_path, version):
    """R3. The rows that the text shows to the model are also there as data, in `_meta`, which is for the page and not for the model.

    Each is the list of its values in the order of the columns: a page that went by the names would have to know how the
    text tells two columns of one name apart, and what its browser does with a name such as `__proto__` or `2`."""
    server = start()
    options = shown(server, version)
    called = server.ok("query_database", {"uri": "sqlite://", "sql": EIGHT}, **options)
    rows = called["_meta"][PREVIEW]["rows"]
    assert rows == [[i, f"row {i}"] for i in range(5)] == rows_of(text_of(called))
    assert "rows" not in called["structuredContent"] and called["structuredContent"]["rowCount"] == 8
    assert set(called["_meta"][PREVIEW]) == {"rows"}

    # As many as the call asks for, and none if it asks for none.
    assert len(server.ok("query_database", {"uri": "sqlite://", "sql": EIGHT, "previewRows": 50}, **options)["_meta"][PREVIEW]["rows"]) == 8
    none = server.ok("query_database", {"uri": "sqlite://", "sql": EIGHT, "previewRows": 0}, **options)
    assert none["_meta"][PREVIEW] == {"rows": []} and "rows:" not in text_of(none)
    empty = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one where 1 = 0"}, **options)
    assert empty["_meta"][PREVIEW] == {"rows": [], "remark": "SQLite has no types for its columns, and without rows they all read as int64."} and empty["structuredContent"]["rowCount"] == 0

    # The other two tools that answer with a table.
    (tmp_path / "t.csv").write_text("a,b\n1,x\n2,y\n")
    scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / "t.csv")}, **options)
    assert scanned["_meta"][PREVIEW]["rows"] == [[1, "x"], [2, "y"]] == rows_of(text_of(scanned))
    joined = server.ok("query_handles", {"tables": {"t": scanned["structuredContent"]["handleId"]}, "sql": "select max(a) as most, count(*) as all_of_them from t"}, **options)
    assert joined["_meta"][PREVIEW]["rows"] == [[2, 2]] == rows_of(text_of(joined))

    # What the text says of a result beyond its rows is there for the page too: the largest of a table that was cut looks like the largest of all without it.
    cut = server.ok("scan_object_storage", {"uri": str(tmp_path / "t.csv"), "maxRows": 1}, **options)
    summed = server.ok("query_handles", {"tables": {"t": cut["structuredContent"]["handleId"]}, "sql": "select max(a) as most from t"}, **options)
    assert summed["structuredContent"]["truncated"] is False and summed["_meta"][PREVIEW]["rows"] == [[1]]
    assert summed["_meta"][PREVIEW]["remark"] == "'t' does not have all rows of its source: it was cut when it was made."
    assert " " + summed["_meta"][PREVIEW]["remark"] in text_of(summed) and set(summed["_meta"][PREVIEW]) == {"rows", "remark"}
    assert "remark" not in cut["_meta"][PREVIEW] and "remark" not in joined["_meta"][PREVIEW]

    # A change whose rows make no table: it returned rows, and the page would otherwise say that it returned none.
    loose = tmp_path / "loose.db"
    with sqlite3.connect(loose) as connection:
        connection.execute("create table t (note)")
    returned = "with recursive n(i) as (select 0 union all select i + 1 from n limit 10) insert into t select cast(x'ff' as text) from n returning note"
    lost = server.ok("query_database", {"uri": f"sqlite:///{loose}", "sql": returned}, **options)
    said = lost["_meta"][PREVIEW]["remark"]
    assert said.startswith("What it changed stays changed, but the rows it returned cannot be shown: ") and "UTF8" in said
    assert lost["structuredContent"]["columns"] == [] and " " + said in text_of(lost) and set(lost["_meta"][PREVIEW]) == {"remark"}

    # Nothing for the page where there is no table: a statement that returns none, a refusal, and the tools that have no page.
    made = server.ok("query_database", {"uri": "sqlite://", "sql": "create table t (a)"}, **options)
    assert PREVIEW not in made.get("_meta", {}) and made["structuredContent"]["columns"] == []
    refused = server.tool("query_database", {"uri": "sqlite://", "sql": "select from"}, **options)
    assert refused["isError"] is True and PREVIEW not in refused.get("_meta", {})
    exported = server.ok("export_handle_jsonld", {"handleId": scanned["structuredContent"]["handleId"]}, **options)
    assert PREVIEW not in exported.get("_meta", {})


def test_the_rows_for_the_page_are_the_rows_of_the_text(server):
    """Also where they are cut, or are not there at all: the page shows what the model was shown."""
    long = "select 'x' || hex(zeroblob(400)) as long, 1 as one, NULL as missing, 1.5 as half, 9007199254740993 as big, x'00ff' as bytes"
    called = server.ok("query_database", {"uri": "sqlite://", "sql": long}, meta=SHOWS)
    (row,) = called["_meta"][PREVIEW]["rows"]
    assert [row] == rows_of(text_of(called)) and row[1:] == [1, None, 1.5, "9007199254740993", "AP8="]
    assert len(row[0]) == 203 and row[0].endswith("...")  # cut as in the text: this is to look at
    # A column whose name reads like the start of the rows changes nothing for the page, which does not read the text.
    # Nor do two columns of one name, or names that a script would take for something else.
    names = ["a\nFirst 1 rows:\n{\"fake\":1}\nz", "id", "id", "__proto__", "2", "1", "<img src=x onerror=alert(1)>"]
    sql = "select " + ", ".join(f'{number} as "{name.replace(chr(34), chr(34) * 2)}"' for number, name in enumerate(names))
    called = server.ok("query_database", {"uri": "sqlite://", "sql": sql}, meta=SHOWS)
    assert called["_meta"][PREVIEW]["rows"] == [list(range(len(names)))]
    assert [column["name"] for column in called["structuredContent"]["columns"]] == names
    # A row that is too long for the text is not in the message at all.
    huge = server.ok("query_database", {"uri": "sqlite://", "sql": "select " + ", ".join(f"hex(zeroblob(90)) as c{i}" for i in range(900))}, meta=SHOWS)
    assert huge["_meta"][PREVIEW] == {"rows": []} and "too long to show" in text_of(huge)
    # So the rows for the page are never more than the rows of the text may be, which is 64 KiB. Here one row is nearly
    # that long, and the second one has no room in the text.
    wide = " union all ".join("select " + ", ".join(f"hex(zeroblob(100)) as c{i}" for i in range(300)) for _ in range(2))
    most = server.ok("query_database", {"uri": "sqlite://", "sql": wide}, meta=SHOWS)
    (row,) = most["_meta"][PREVIEW]["rows"]
    assert most["structuredContent"]["rowCount"] == 2 and row == ["00" * 100] * 300 and [row] == rows_of(text_of(most))
    assert 56 * 1024 < len(json.dumps([row], separators=(",", ":"))) <= 64 * 1024


def test_a_number_that_is_not_finite_has_its_name_for_the_page(server):
    """JSON has no NaN and no infinity, and the text has null for each, as it always had. A person would take that for a value that is missing."""
    sql = "select 'nan'::double as n, 'inf'::float as up, -'inf'::double as down, null::double as missing, ['nan'::double, 1.5] as parts"
    called = server.ok("query_database", {"uri": "duckdb://", "sql": sql}, meta=SHOWS)
    assert called["_meta"][PREVIEW]["rows"] == [["NaN", "Infinity", "-Infinity", None, ["NaN", 1.5]]]
    assert rows_of(text_of(called)) == [[None, None, None, None, [None, 1.5]]]

    # The words are longer than null. Where they make the rows longer than the limit, the page gets fewer rows: the call is
    # still answered, as it is to a client that shows no pages.
    letters = "abcdefghijklmnopqrstuvwxyz"
    names = [a + b + c for a in letters for b in letters for c in letters][:5700]  # a row of the text has 63 kB, and the same for the page would have 68
    sql = "select " + ", ".join(f"-'inf'::double as {name}" for name in names)
    wide = server.ok("query_database", {"uri": "duckdb://", "sql": sql}, meta=SHOWS)
    assert len(wide["structuredContent"]["columns"]) == len(names) and "The row:" in text_of(wide)
    assert wide["_meta"][PREVIEW]["rows"] == []


def test_the_rows_for_the_page_beside_the_data_plane(server):
    """A client that shows pages and also takes rows as Arrow gets both in `_meta`, each under its own key."""
    both = {CAPABILITIES: capable(**{EXT: {"version": "1.0.0", "transports": ["flight-grpc"]}})}
    sql = "with recursive n(i) as (select 0 union all select i + 1 from n limit 5000) select i, hex(randomblob(40)) as body from n"
    called = server.ok("query_database", {"uri": "sqlite://", "sql": sql}, meta=both)
    assert called["_meta"][EXT]["handleId"] == called["structuredContent"]["handleId"] and len(called["_meta"][PREVIEW]["rows"]) == 5
    # A small result goes to such a client whole, in `structuredContent.rows`. The page has the first of them all the same.
    small = server.ok("query_database", {"uri": "sqlite://", "sql": EIGHT}, meta=both)
    assert len(small["structuredContent"]["rows"]) == 8 and len(small["_meta"][PREVIEW]["rows"]) == 5


@pytest.mark.parametrize("capabilities", [{}, {"extensions": {UI: {"mimeTypes": ["text/html"]}}}, capable()], ids=["nothing", "another page", "pages"])
def test_the_page_for_every_client(start, capabilities):
    """--table-view all. A host can show pages and not say so: the reference host of MCP Apps is one. Then every client is
    told what a client that says it is told, byte for byte."""
    every, default = start("--table-view", "all"), start()
    envelope = {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}
    call = {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": EIGHT}}
    requests = [("server/discover", {}), ("tools/list", {}), ("resources/list", {}), ("tools/call", call), ("ping", {})]
    for method, params in requests:
        says, said = ({"jsonrpc": "2.0", "id": method, "method": method, "params": {**params, "_meta": {**envelope, CAPABILITIES: given}}} for given in (capabilities, capable()))
        assert settled(raw(every, says)) == settled(raw(default, said)), method
    assert PREVIEW in every.ok("query_database", call["arguments"], meta={CAPABILITIES: capabilities})["_meta"]

    # Before 2026-07-28: also before the client has said anything, and whatever it then says.
    every, default = start("--table-view", "all"), start()
    asked = {"jsonrpc": "2.0", "id": 0, "method": "tools/list"}
    assert "_meta" in json.loads(raw(every, asked))["result"]["tools"][0] and "_meta" not in json.loads(raw(default, asked))["result"]["tools"][0]
    says, said = ({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "capabilities": given, "clientInfo": {"name": "test", "version": "1"}}} for given in (capabilities, capable()))
    assert raw(every, says) == raw(default, said)
    for number, (method, params) in enumerate([("tools/list", None), ("resources/list", None), ("tools/call", call)], 2):
        message = {"jsonrpc": "2.0", "id": number, "method": method, **({"params": params} if params else {})}
        assert settled(raw(every, message)) == settled(raw(default, message)), method


def test_who_is_offered_the_page_is_one_of_three(start):
    """--table-view takes three words. The last one given counts, and `declared` is what the server does without the option."""
    for wrong in (["--table-view", "sometimes"], ["--table-view", ""], ["--table-view", "ALL"], ["--table-view"], ["--no-table-view"]):
        failed = subprocess.run([str(BINARY), *wrong], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30)
        assert failed.returncode == 2 and failed.stdout == "", (wrong, failed.stderr)
        if len(wrong) == 2:
            assert f"--table-view is one of declared, all and none, and not '{wrong[1]}'" in failed.stderr, failed.stderr
    call = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28", CAPABILITIES: {}}}}
    shows = {**call, "params": {"_meta": {**call["params"]["_meta"], CAPABILITIES: capable()}}}
    default = start()
    for options, every, declared in [(["--table-view", "declared"], False, True), (["--table-view", "none", "--table-view", "all"], True, True), (["--table-view", "all", "--table-view", "declared"], False, True), (["--table-view", "all", "--table-view", "none"], False, False)]:
        server = start(*options)
        assert ["_meta" in json.loads(raw(server, message))["result"]["tools"][0] for message in (call, shows)] == [every, declared], options
        if options == ["--table-view", "declared"]:
            assert raw(server, call) == raw(default, call) and raw(server, shows) == raw(default, shows)


def test_the_page_can_be_turned_off(start):
    """With --table-view none the server is the one of before, for every client."""
    server = start("--table-view", "none")
    for method in ["resources/list", "resources/templates/list", "resources/read"]:
        error = server.error(method, {"uri": "ui://mcp-arrow/table.html"}, meta=SHOWS)
        assert error == {"code": -32601, "message": f"Method not found: {method}"}
    assert "resources" not in server.result("server/discover", meta=SHOWS)["capabilities"]
    assert all("_meta" not in tool for tool in server.result("tools/list", meta=SHOWS)["tools"])
    called = server.ok("query_database", {"uri": "sqlite://", "sql": EIGHT}, meta=SHOWS)
    assert PREVIEW not in called["_meta"]
    old = start("--table-view", "none")
    assert "resources" not in hello(old, capable())["capabilities"]
    assert all("_meta" not in tool for tool in old.result("tools/list", modern=False)["tools"])
    assert "_meta" not in old.ok("query_database", {"uri": "sqlite://", "sql": EIGHT}, modern=False)


# ---- R4: the page's own tool

VIEW = "query_table_view"


def view(server, tables, sql, **more):
    return server.ok(VIEW, {"tables": tables, "sql": sql, **more}, meta=SHOWS)


def numbered(server, count, **more) -> str:
    sql = f"with recursive n(i) as (select 0 union all select i + 1 from n limit {count}) select i, 'row ' || i as label from n"
    return server.ok("query_database", {"uri": "sqlite://", "sql": sql, **more}, meta=SHOWS)["structuredContent"]["handleId"]


def test_the_page_has_a_tool_of_its_own(server):
    """R4. It is there for a client that shows pages, and only a page may call it."""
    assert [tool["name"] for tool in server.result("tools/list")["tools"]] == TOOLS
    listed = server.result("tools/list", meta=SHOWS)
    mcp_types.ListToolsResult.model_validate(listed)
    *others, own = listed["tools"]
    assert [tool["name"] for tool in others] == TOOLS and own["name"] == VIEW
    assert own["_meta"] == {"ui": {"visibility": ["app"]}} and own["annotations"]["readOnlyHint"] is True
    # A client that shows no page has no such tool, also when it asks for it by name.
    assert server.error("tools/call", {"name": VIEW, "arguments": {"tables": {"t": "x"}, "sql": "select 1"}})["code"] == -32602


def test_the_page_reads_more_rows(server):
    handle = numbered(server, 1000)
    got = view(server, {"t": handle}, "select * from t order by i desc")
    assert got["isError"] is False and [column["name"] for column in got["structuredContent"]["columns"]] == ["i", "label"]
    assert got["structuredContent"]["rowCount"] == 1000 and got["structuredContent"]["truncated"] is False
    assert got["_meta"][PREVIEW]["rows"] == [[i, f"row {i}"] for i in range(999, 799, -1)]
    # It makes no handle, and the model is told of none.
    assert "handleId" not in got["structuredContent"] and EXT not in got["_meta"]
    # A page of them, as a page writes it: the statement says which.
    middle = view(server, {"t": handle}, "select i from t order by i desc limit 50 offset 50")
    assert middle["_meta"][PREVIEW]["rows"] == [[i] for i in range(949, 899, -1)] and middle["structuredContent"]["rowCount"] == 50
    # The same rows as the statement gives with query_handles, read with Arrow Flight.
    sql = "select label, i * 2 as twice from t where i % 7 = 3 order by twice"
    made = server.ok("query_handles", {"tables": {"t": handle}, "sql": sql})["structuredContent"]
    every = flight.connect(made["flightLocation"]).do_get(flight.Ticket(made["handleId"].encode())).read_all().to_pylist()
    got = view(server, {"t": handle}, sql)
    assert got["structuredContent"]["rowCount"] == len(every) > 100 and got["_meta"][PREVIEW]["rows"] == [[row["label"], row["twice"]] for row in every[:200]]
    # Nothing is said of a table that was whole. Of one that was cut, what is counted in it is not all, and that is said.
    assert "remark" not in got["_meta"][PREVIEW]
    cut = view(server, {"t": numbered(server, 100, maxRows=7)}, "select count(*) as n from t")
    assert cut["_meta"][PREVIEW] == {"rows": [[7]], "remark": "'t' does not have all rows of its source: it was cut when it was made."}
    assert text_of(cut) == "1 row in 1 column. This answer has 1 of them, for the page." and text_of(got).startswith(f"{len(every)} rows in 2 columns.")


def test_one_answer_for_the_page_has_its_limits(server):
    """200 rows and 256 kB, whichever is less, and whole rows only."""
    handle = numbered(server, 1000)
    wide = "select i, " + ", ".join(f"repeat('x', 150) as c{n}" for n in range(12)) + " from t order by i"
    got = view(server, {"t": handle}, wide)
    rows = got["_meta"][PREVIEW]["rows"]
    assert got["structuredContent"]["rowCount"] == 1000 and 100 < len(rows) < 200 and rows[-1][0] == len(rows) - 1
    assert 240_000 < len(json.dumps(got, separators=(",", ":"))) <= 256_000
    # The columns alone can be too much for one answer. That is said, and is no crash.
    many = "select " + ", ".join(f"i as column_with_a_rather_long_name_{n:05}" for n in range(4000)) + " from t"
    assert "too many columns" in server.refused(VIEW, {"tables": {"t": handle}, "sql": many}, meta=SHOWS)


def test_what_is_said_of_the_rows_counts_as_it_is_written(server):
    """The remark has the names that the statement gives its tables, and a name can take six times its length in JSON."""
    odd = "\x01" * 3000
    tables = {f"{odd}{n}": numbered(server, 100, maxRows=1) for n in range(9)}
    sql = "select i, " + ", ".join(f"repeat('x', 150) as c{n}" for n in range(12)) + f' from "{odd}0", range(1000)'
    got = view(server, tables, sql)
    assert len(got["_meta"][PREVIEW]["remark"]) > 27_000 and len(json.dumps(got, separators=(",", ":"))) <= 256_000


def test_the_rows_of_the_first_view_stay_under_their_limit(server):
    """At exactly 5,462 columns of -inf the last name was written after the last look at the size (found on #34)."""
    letters = "abcdefghijklmnopqrstuvwxyz"
    names = [a + b + c for a in letters for b in letters for c in letters][:5462]
    sql = "select " + ", ".join(f"-'inf'::double as {name}" for name in names)
    called = server.ok("query_database", {"uri": "duckdb://", "sql": sql}, meta=SHOWS)
    assert len(json.dumps(called["_meta"][PREVIEW]["rows"], separators=(",", ":"))) <= 64 * 1024


def test_the_page_can_reach_nothing_but_its_tables(server, tmp_path):
    (tmp_path / "secret.csv").write_text("a\n1\n")
    tables = {"t": numbered(server, 10)}
    refused = lambda sql: server.refused(VIEW, {"tables": tables, "sql": sql}, meta=SHOWS)
    for sql in (f"select * from '{tmp_path}/secret.csv'", f"copy t to '{tmp_path}/out.csv'", f"attach '{tmp_path}/other.db' as other", "install httpfs"):
        assert "disabled by configuration" in refused(sql), sql
    assert "is for this server to say" in refused("set memory_limit = '9GB'; select 1")
    assert "Cannot enable external access" in refused("set enable_external_access = true")
    assert "is for this server to say" in refused("set temp_directory = '/tmp'; select 1")
    # A change whose rows cannot be handed out: the answer says why, and not that there was no table.
    lost = view(server, tables, "insert into t select 1, 'x' returning 170141183460469231731687303715884105727::hugeint")
    assert lost["_meta"][PREVIEW]["remark"].startswith("Its rows cannot be shown: ") and "It returned no table" not in lost["_meta"][PREVIEW]["remark"]
    # A model's arguments of query_handles are not the page's.
    assert "has no argument 'maxRows'" in server.refused(VIEW, {"tables": tables, "sql": "select 1", "maxRows": 5}, meta=SHOWS)
    gone = "The table is gone: this server keeps a result for 3 minutes, and for as long as a page reads it, 30 minutes at most. Ask for it again."
    assert server.refused(VIEW, {"tables": {"t": "hdl_00000000000000000000000000"}, "sql": "select 1"}, meta=SHOWS) == gone


def test_a_sort_for_the_page_that_does_not_fit_is_refused(start):
    server = start("--memory-limit", 600_000_000)
    handle = server.ok("query_database", {"uri": "duckdb://", "sql": "select i from range(20000) r(i)", "previewRows": 0}, meta=SHOWS)["structuredContent"]["handleId"]
    # 400 million rows to put in order: far past what the server may hold, whatever the machine.
    got = server.tool(VIEW, {"tables": {"t": handle}, "sql": "select a.i, b.i as j from t a, t b order by a.i + b.i desc"}, meta=SHOWS, timeout=120)
    assert got["isError"] is True and "memory" in got["content"][0]["text"].lower()
    assert view(server, {"t": handle}, "select count(*) as n from t")["_meta"][PREVIEW]["rows"] == [[20000]]


# ---- R7: looking does not lose the table

GONE = "The table is gone: this server keeps a result for 2 seconds, and for as long as a page reads it, 20 seconds at most. Ask for it again."


def test_looking_keeps_a_table_and_not_for_ever(start):
    """Each read of the page keeps the table for one lease more, for ten leases from when it was made."""
    server = start("--lease-seconds", 2)
    handle = numbered(server, 10)
    made = time.monotonic()
    looks, said = 0, None
    while said is None and time.monotonic() - made < 30:
        got = server.tool(VIEW, {"tables": {"result": handle}, "sql": "select count(*) as n from result"}, meta=SHOWS)
        if got.get("isError"):
            said = text_of(got)
        else:
            looks += 1
            if looks == 8:  # four seconds in, which is two leases: the model's tools find it as well
                assert server.ok("export_handle_jsonld", {"handleId": handle})
            time.sleep(0.5)
    lasted = time.monotonic() - made
    assert said == GONE and 19 <= lasted <= 24 and looks >= 30, (said, lasted, looks)


def test_a_table_that_nobody_looks_at_goes_with_its_lease(start):
    server = start("--lease-seconds", 2)
    handle, asked = numbered(server, 10), numbered(server, 10)
    began = time.monotonic()
    # What the model asks of a table does not keep it: query_handles says what it always said.
    while time.monotonic() - began < 2.6:
        server.tool("query_handles", {"tables": {"t": asked}, "sql": "select 1"})
        time.sleep(0.4)
    assert "Unknown or expired Arrow handle" in server.refused("query_handles", {"tables": {"t": asked}, "sql": "select 1"})
    assert server.refused(VIEW, {"tables": {"result": handle}, "sql": "select 1"}, meta=SHOWS) == GONE
