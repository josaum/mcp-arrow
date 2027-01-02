"""The out-of-band data plane: handles, shared memory, Flight tickets, leases and the checks a consumer makes."""

import base64
import copy
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import jsonschema
import numpy as np
import pyarrow as pa
import pytest
from mcp import Client, MCPError, StdioServerParameters
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python/tests"))
from test_transports import every_type  # noqa: E402

from mcp_arrow import DataClient, DataPlane, FetchPolicy, _core  # noqa: E402
from mcp_arrow.dataplane import _reap_orphans  # noqa: E402
from mcp_arrow.envelope import EXT, HANDLE_RE, available_transports, check_envelope, file_digest  # noqa: E402
from mcp_arrow.fetch import fetch, map_region  # noqa: E402

pytestmark = pytest.mark.anyio
SCHEMA = json.loads((ROOT / "docs/schemas/transport-envelope.schema.json").read_text())
KINDS = available_transports()
EACH = pytest.mark.parametrize("kind", KINDS)
ERAS = pytest.mark.parametrize("mode", ["2026-07-28", "legacy"])
linux = pytest.mark.skipif(sys.platform != "linux", reason="memfd needs Linux")
posix = pytest.mark.skipif(sys.platform == "win32", reason="shared memory needs POSIX")


@pytest.fixture
def anyio_backend():
    return "asyncio"


def numbers(rows: int, width: int = 64) -> pa.Table:
    values = np.arange(rows * width, dtype=np.float32)
    return pa.table({
        "id": pa.array(range(rows), pa.int64()),
        "name": pa.array([f"row {i}" for i in range(rows)]),
        "vector": pa.FixedSizeListArray.from_arrays(pa.array(values), width),
    })


def scanty(rows: int) -> pa.Table:
    """Lists without items, of unions and of UUIDs, as a file or a stream gives them: without the buffers of the unions."""
    unions = pa.UnionArray.from_dense(pa.array([], pa.int8()), pa.array([], pa.int32()), [pa.array([], pa.int64()), pa.array([], pa.string())])
    offsets = pa.array([0] * (rows + 1), pa.int32())
    events, ids = (pa.ListArray.from_arrays(offsets, items) for items in (unions, pa.array([], pa.uuid())))
    table = pa.table({"id": pa.array(range(rows), pa.int64()), "events": events, "ids": ids})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return pa.ipc.open_stream(sink.getvalue()).read_all()


def make_server(name: str = "data", **settings):
    plane = DataPlane(**settings)
    server = MCPServer(name, extensions=[plane])

    @server.tool()
    async def make(rows: int, ctx: Context, once: bool = False, parts: int = 1, limit: int | None = None) -> CallToolResult:
        return plane.result(ctx, numbers(rows), consume_once=once, partitions=parts, inline_limit=limit, rest={"source": name})

    @server.tool()
    async def both(rows: int, ctx: Context) -> CallToolResult:
        """A handle, with the rows in the message as well: as JSON has them, a price is text."""
        made = plane.result(ctx, pa.table({"id": pa.array(range(rows), pa.int64()), "price": pa.array(["3.50"] * rows).cast(pa.decimal128(9, 2))}))
        made.structured_content["rows"] = [{"id": i, "price": "3.50"} for i in range(rows)]
        return made

    @server.tool()
    async def large(ctx: Context) -> CallToolResult:
        """Integers that JSON cannot carry as numbers are text in the message, next to others that are not."""
        made = plane.result(ctx, pa.table({"id": pa.array([1, 2**53 + 1], pa.int64())}))
        made.structured_content["rows"] = [{"id": 1}, {"id": str(2**53 + 1)}]
        return made

    @server.tool()
    async def digits(ctx: Context) -> CallToolResult:
        """A double with all its digits written out is an integer to Python, and one that Arrow has no room for."""
        made = plane.result(ctx, pa.table({"x": [1.5e20]}))
        made.structured_content["rows"] = [{"x": 150_000_000_000_000_000_000}]
        return made

    @server.tool()
    async def scant(rows: int, ctx: Context) -> CallToolResult:
        return plane.result(ctx, scanty(rows))

    @server.tool()
    async def head(handle: str, rows: int, ctx: Context) -> CallToolResult:
        return plane.result(ctx, plane.table(ctx, handle).slice(0, rows))

    @server.tool()
    async def count(handle: str, ctx: Context) -> int:
        return plane.table(ctx, handle).num_rows

    @server.tool()
    async def stream(batches: int, ctx: Context) -> CallToolResult:
        made = []

        def produce():
            for b in range(batches):
                made.append(b)
                yield numbers(1000).slice(0, 1000).to_batches()[0]

        plane.made = made  # so a test can see how far the server got
        return plane.result(ctx, pa.RecordBatchReader.from_batches(numbers(1).schema, produce()))

    @server.tool()
    async def everything(ctx: Context) -> CallToolResult:
        return plane.result(ctx, pa.concat_tables([every_type()] * 400))

    return plane, server


@asynccontextmanager
async def session(mode="2026-07-28", client_settings=None, **settings):
    plane, server = make_server(**settings)
    arrow = DataClient(**(client_settings or {}))
    try:
        async with Client(server, mode=mode, extensions=[arrow]) as client:
            yield plane, arrow, client
    finally:
        plane.close()


@EACH
@ERAS
async def test_a_handle_stands_in_for_the_rows(kind, mode):
    async with session(mode, transports=[kind]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        result, envelope = made.result, made.envelope
        jsonschema.validate(envelope, SCHEMA, format_checker=jsonschema.FormatChecker())
        assert envelope["transport"]["kind"] == ("flight" if kind.startswith("flight") else kind)
        # The model's view: a short text and logical facts, with nothing that says where the bytes are.
        text = result.content[0].text
        assert made.handle in text and len(text) < 1000 and result.content[0].annotations.audience == ["assistant"]
        assert HANDLE_RE.fullmatch(made.handle) and result.structured_content["rowCount"] == 5000
        assert result.structured_content["source"] == "data" and [c["name"] for c in result.structured_content["columns"]] == ["id", "name", "vector"]
        visible = json.dumps([text, result.structured_content])
        assert "sock" not in visible and "ticket" not in visible.lower() and "mcpa_" not in visible
        # The program's view.
        table = await made.table()
        assert table.equals(numbers(5000)) and table is await made.table()
        assert plane.handles() == [made.handle]
        assert await arrow.release(client, made) == 1 and plane.handles() == []
        with pytest.raises(ValueError):
            arrow.fetch(envelope)


@linux
async def test_sealed_memory_is_mapped_not_copied():
    async with session(transports=["shm-memfd"]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 200_000})
        before = pa.total_allocated_bytes()
        table = await made.table()
        assert pa.total_allocated_bytes() - before < 1_000_000 and table.nbytes > 50_000_000
        assert made.envelope["transport"]["seals"] == ["F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW", "F_SEAL_SEAL"]
        # The server keeps no second copy either: its own table is a view of the same pages.
        assert plane._entries[made.handle].table.equals(table)
        await arrow.release(client, made)
        assert table["id"][199_999].as_py() == 199_999  # a reader's pages outlive the handle


@posix
async def test_plain_json_stdio_with_a_separate_server_process():
    kinds = [k for k in KINDS if k != "flight-uds"]
    for kind in kinds:
        env = {**os.environ, "TRANSPORTS": kind}
        server = StdioServerParameters(command=sys.executable, args=[str(ROOT / "python/examples/data_server.py")], env=env)
        arrow = DataClient()
        async with Client(server, extensions=[arrow]) as client:
            found = await arrow.call_tool(client, "search", {"count": 3000, "dim": 256})
            assert found.envelope["transport"]["kind"] in (kind, "flight")
            assert (await found.table()).num_rows == 3000
            best = await arrow.call_tool(client, "rerank", {"handle": found.handle, "keep": 5})
            assert (await best.table())["doc_id"][0].as_py() == "doc_0"
            assert sum(batch.num_rows for batch in (await arrow.call_tool(client, "scan", {"batches": 4})).read()) == 40_000


@ERAS
async def test_clients_without_the_extension_get_rows(mode):
    plane, server = make_server()
    try:
        async with Client(server, mode=mode) as client:
            plain = await client.call_tool("make", {"rows": 300})
            assert len(plain.structured_content["rows"]) == 300 and EXT not in (plain.meta or {}) and plane.handles() == []
            cut = await client.call_tool("make", {"rows": 300, "limit": 10})
            assert len(cut.structured_content["rows"]) == 10 and cut.structured_content["totalRows"] == 300 and "first 10" in cut.content[0].text
        # A client that advertises the extension gets a handle even from a plain call_tool, and can fetch it.
        arrow = DataClient()
        async with Client(server, mode=mode, extensions=[arrow]) as client:
            result = await client.call_tool("make", {"rows": 5000})
            assert (await arrow.table(result)).num_rows == 5000
            assert (await arrow.table(await client.call_tool("make", {"rows": 3}))).num_rows == 3
    finally:
        plane.close()


async def test_small_results_and_other_machines():
    async with session() as (plane, arrow, client):
        small = await arrow.call_tool(client, "make", {"rows": 10})
        assert small.handle is None and (await small.table()).num_rows == 10 and plane.handles() == []
        arrow.offer["inlineThresholdBytes"] = 10**9  # the client may ask for more inline
        assert (await arrow.call_tool(client, "make", {"rows": 5000})).handle is None
        arrow.offer.update(inlineThresholdBytes=0, hostId="another-machine")
        far = await arrow.call_tool(client, "make", {"rows": 5000})
        assert far.envelope["transport"]["kind"] == "flight" and "grpc://127.0.0.1" in far.envelope["transport"]["endpoints"][0]["locations"][0]
    async with session(transports=[k for k in KINDS if k != "flight-grpc"] or None) as (plane, arrow, client):
        arrow.offer["hostId"] = "another-machine"
        if "flight-grpc" not in plane.transports:
            assert (await arrow.call_tool(client, "make", {"rows": 5000})).handle is None  # nothing reaches that client: rows


@EACH
async def test_a_result_with_a_handle_and_its_rows(kind):
    """The client fetches the table, as Arrow has it exactly. Where it cannot, the rows in the message are still there."""
    async with session(transports=[kind], inline_threshold=0, client_settings={"inline_threshold": 0}) as (plane, arrow, client):
        made = await arrow.call_tool(client, "both", {"rows": 2})
        assert made.handle in plane.handles() and (await made.table()).schema.field("price").type == pa.decimal128(9, 2)
        late, empty, alone = [await arrow.call_tool(client, tool, {"rows": rows}) for tool, rows in (("both", 2), ("both", 0), ("make", 2))]
        assert await arrow.release(client, late, empty, alone) == 3
        for table in (await late.table(), await arrow.table(late.result)):
            assert table.to_pylist() == [{"id": 0, "price": "3.50"}, {"id": 1, "price": "3.50"}]
        assert await empty.table() is None  # no rows, so no types either
        exact, lost = await arrow.call_tool(client, "large"), await arrow.call_tool(client, "large")
        assert (await exact.table()).to_pylist() == [{"id": 1}, {"id": 2**53 + 1}]
        assert (await (await arrow.call_tool(client, "digits")).table()).to_pylist() == [{"x": 1.5e20}]
        assert await arrow.release(client, lost) == 1
        with pytest.raises(ValueError):  # these rows make no table, so there is none
            await lost.table()
        with pytest.raises(ValueError):
            await alone.table()


@EACH
@pytest.mark.parametrize("rows", [3, 0])
async def test_a_table_can_have_next_to_nothing_in_it(kind, rows):
    """A union without rows and a table without rows are measured and fetched like any others, whatever their types are."""
    async with session(transports=[kind], inline_threshold=0, client_settings={"inline_threshold": 0}) as (plane, arrow, client):
        made = await arrow.call_tool(client, "scant", {"rows": rows})
        table = await made.table()
        assert table.schema == scanty(rows).schema and table.to_pylist() == [{"id": i, "events": [], "ids": []} for i in range(rows)]


async def test_a_few_rows_of_a_large_table_are_a_small_result():
    """What counts is the size of the rows, not of the buffers that they are a part of."""
    async with session() as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        few = await arrow.call_tool(client, "head", {"handle": made.handle, "rows": 10})
        assert few.handle is None and len(few.result.structured_content["rows"]) == 10


@EACH
async def test_leases(kind):
    async with session(transports=[kind], lease_seconds=1) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        name = made.envelope["transport"].get("shmName")
        assert name is None or sys.platform != "linux" or os.path.exists(f"/dev/shm{name}")
        before = made.envelope["lease"]["expiresAt"]  # the client writes the new time there
        assert await arrow.extend_lease(client, made, 600) > before
        await anyio.sleep(1.1)
        assert (await arrow.table(made.envelope)).num_rows == 5000  # still alive thanks to the extension
        # A shorter one ends it. It is waited for, and not timed: a busy machine takes longer for everything.
        await arrow.extend_lease(client, made, 0.05)
        with anyio.fail_after(30):
            while plane._entries:
                await anyio.sleep(0.02)
        assert plane.handles() == [] and plane._tokens == {}  # freed without anyone asking
        assert name is None or sys.platform != "linux" or not os.path.exists(f"/dev/shm{name}")
        with pytest.raises(ValueError):
            arrow.fetch(made.envelope)
        with pytest.raises(MCPError) as gone:
            await arrow.extend_lease(client, made)
        assert gone.value.code == -32602 and gone.value.error.data["reason"] == "handle_expired"
        assert await arrow.release(client, made.handle) == 0
        with pytest.raises(ValueError):
            await arrow.release(client, "not-a-handle")


@EACH
async def test_consume_once(kind):
    async with session(transports=[kind]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000, "once": True})
        assert made.envelope["lease"]["releasePolicy"] == "consume_once"
        if kind == "shm-posix":
            return  # a name cannot tell who opened it; it is freed on release or expiry
        assert (await made.table()).num_rows == 5000 and plane.handles() == []
        with pytest.raises(ValueError):
            arrow.fetch(made.envelope)


async def test_tools_chain_on_handles():
    async with session() as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        first = await arrow.call_tool(client, "head", {"handle": made.handle, "rows": 3000})
        assert first.handle and first.handle != made.handle and (await first.table()).equals(numbers(3000))
        assert (await client.call_tool("count", {"handle": first.handle})).content[0].text == "3000"
        for bad in ("hdl_" + "0" * 26, "nonsense"):
            assert (await client.call_tool("count", {"handle": bad})).is_error


@EACH
async def test_a_second_server_fetches_from_the_first(kind):
    one, server_one = make_server("one", transports=[kind])
    two, server_two = make_server("two")
    arrow = DataClient()
    try:
        async with Client(server_one, extensions=[arrow]) as a, Client(server_two, extensions=[arrow]) as b:
            made = await arrow.call_tool(a, "make", {"rows": 5000})
            # The host passes the handle on; server two gets the rows from server one, not through the host.
            assert (await arrow.call_tool(b, "count", {"handle": made.handle})).result.content[0].text == "5000"
            copied = await arrow.call_tool(b, "head", {"handle": made.handle, "rows": 4000})
            assert (await copied.table()).equals(numbers(4000))
            assert two.handles() == [copied.handle] and one.handles() == [made.handle]
            assert (await b.call_tool("count", {"handle": made.handle})).is_error  # without the host's help it is unknown there
    finally:
        one.close()
        two.close()


@pytest.mark.parametrize("kind", [k for k in KINDS if k.startswith("flight")])
async def test_streams_partitions_and_compression(kind):
    async with session(transports=[kind], compression="zstd") as (plane, arrow, client):
        lazy = await arrow.call_tool(client, "stream", {"batches": 50})
        assert lazy.envelope["format"] == {**lazy.envelope["format"], "ipcFraming": "stream", "compression": "zstd"}
        assert lazy.result.structured_content["rowCount"] == -1 and plane.made == []  # nothing produced until someone reads
        seen = 0
        for batch in lazy.read():
            seen += batch.num_rows
            if seen >= 3000:
                break  # stop early: the server should stop producing
        await anyio.sleep(0.3)
        assert seen == 3000 and 3 <= len(plane.made) < 50 and plane.handles() == []

        whole = await arrow.call_tool(client, "stream", {"batches": 5})
        assert (await whole.table()).num_rows == 5000

        split = await arrow.call_tool(client, "make", {"rows": 10_001, "parts": 4})
        assert len(split.envelope["transport"]["endpoints"]) == 4 and split.envelope["transport"]["ordered"]
        assert (await split.table()).equals(numbers(10_001))

        chained = await arrow.call_tool(client, "stream", {"batches": 3})
        assert (await client.call_tool("count", {"handle": chained.handle})).content[0].text == "3000"  # read once, kept
        assert (await chained.table()).num_rows == 3000


async def test_every_arrow_type_crosses_each_transport():
    want = pa.concat_tables([every_type()] * 400)
    for kind in KINDS:
        async with session(transports=[kind], portable=False) as (plane, arrow, client):
            got = await (await arrow.call_tool(client, "everything")).table()
            assert got.schema == want.schema and got.to_pylist() == want.to_pylist(), kind


# ------------------------------------------------------------------ what a consumer refuses


def envelope_for(where: dict, table: pa.Table | None = None, digest: str | None = None) -> dict:
    envelope = {
        "version": "1.0.0", "handleId": "hdl_" + "0" * 26,
        "format": {"ipcFraming": "stream" if where["kind"] == "flight" else "file", "metadataVersion": "V5", "compression": "none"},
        "lease": {"issuedAt": "2026-01-01T00:00:00Z", "expiresAt": "2099-01-01T00:00:00Z", "releasePolicy": "explicit_or_ttl"},
        "transport": where,
    }
    if digest:
        envelope["integrity"] = {"algorithm": "sha256", "footerDigestHex": digest}
    return envelope


def serve_fd(tmp_path, fd: int) -> str:
    """A one-shot producer that hands out `fd` for any token."""
    import threading

    tmp_path.mkdir()
    path = str(tmp_path / "fd.sock")
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(path)
    listener.listen(1)

    def answer():
        link, _ = listener.accept()
        with link, listener:
            link.recv(16)
            socket.send_fds(link, [b"\x00"], [fd])

    threading.Thread(target=answer, daemon=True).start()
    return path


@linux
def test_memory_that_could_still_change_is_refused(tmp_path):
    table = numbers(2000)
    where = {"kind": "shm-memfd", "transferToken": "ab" * 16, "offsetBytes": 0, "seals": []}

    unsealed = _core.memfd_create("test")
    length = _core.write_ipc_file_shared(table, unsealed, 8)
    with pytest.raises(ValueError, match="not sealed"):
        fetch(envelope_for({**where, "udsAncillaryPath": serve_fd(tmp_path / "a", unsealed), "lengthBytes": length}))

    ordinary = os.open(tmp_path / "file", os.O_RDWR | os.O_CREAT)
    os.write(ordinary, b"x" * 4096)
    with pytest.raises(ValueError, match="other than sealable memory"):
        fetch(envelope_for({**where, "udsAncillaryPath": serve_fd(tmp_path / "b", ordinary), "lengthBytes": 4096}))

    _core.seal(unsealed)
    with pytest.raises(ValueError, match="smaller than its descriptor"):
        fetch(envelope_for({**where, "udsAncillaryPath": serve_fd(tmp_path / "c", unsealed), "lengthBytes": length + 1}))
    with pytest.raises(ValueError, match="digest"):
        fetch(envelope_for({**where, "udsAncillaryPath": serve_fd(tmp_path / "d", unsealed), "lengthBytes": length}, digest="0" * 64))
    good = envelope_for({**where, "udsAncillaryPath": serve_fd(tmp_path / "e", unsealed), "lengthBytes": length}, digest=file_digest(map_region(unsealed, 0, length)))
    assert fetch(good).equals(table)
    with pytest.raises(ValueError, match="Could not reach"):
        fetch(envelope_for({**where, "udsAncillaryPath": str(tmp_path / "nothing.sock"), "lengthBytes": length}))


@posix
def test_named_memory_is_copied_unless_trusted():
    table, name = numbers(2000), f"/mcpa_t{os.getpid():x}"
    _core.shm_unlink(name)
    fd = _core.shm_open(name, True)
    try:
        length = _core.write_ipc_file_shared(table, fd, 8)
        view = map_region(fd, 0, length)
        envelope = envelope_for({"kind": "shm-posix", "shmName": name, "offsetBytes": 0, "lengthBytes": length, "unlinkOnAck": True}, digest=file_digest(view))
        before = pa.total_allocated_bytes()
        copied = fetch(envelope)
        assert copied.equals(table)
        with pytest.raises(ValueError, match="larger than this program accepts"):
            fetch(envelope, FetchPolicy(max_memory=1000))
        trusted = fetch(envelope, FetchPolicy(trust_posix=True))
        assert trusted.equals(table) and pa.total_allocated_bytes() == before  # mapped in place
        with pytest.raises(ValueError, match="digest"):
            fetch({**envelope, "integrity": {"algorithm": "sha256", "footerDigestHex": "1" * 64}})
        with pytest.raises(ValueError, match="smaller"):
            fetch({**envelope, "transport": {**envelope["transport"], "lengthBytes": length + 70_000}})
    finally:
        os.close(fd)
        _core.shm_unlink(name)
    with pytest.raises(ValueError, match="Could not reach"):
        fetch(envelope)


async def test_flight_tickets_cannot_be_forged_or_redirected():
    async with session(transports=["flight-grpc"]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        endpoint = made.envelope["transport"]["endpoints"][0]
        ticket = base64.b64decode(endpoint["ticketBase64"]).decode()
        handle, part, signature = ticket.split(".")
        for forged in (f"{handle}.1.{signature}", f"hdl_{'1' * 26}.0.{signature}", f"{handle}.0.{'0' * 64}", "junk", ""):
            bad = copy.deepcopy(made.envelope)
            bad["transport"]["endpoints"][0]["ticketBase64"] = base64.b64encode(forged.encode()).decode()
            with pytest.raises(ValueError, match="not issued by this server"):
                arrow.fetch(bad)
        elsewhere = copy.deepcopy(made.envelope)
        elsewhere["transport"]["endpoints"][0]["locations"] = ["grpc://internal.example:8815"]
        with pytest.raises(ValueError, match="not allowed to reach"):
            arrow.fetch(elsewhere)
        with pytest.raises(ValueError, match="larger than this program accepts"):
            fetch(made.envelope, FetchPolicy(max_memory=10_000))
        assert DataClient(flight_hosts=["*"]).fetch(made.envelope).num_rows == 5000


def test_malformed_envelopes_are_refused():
    good = envelope_for({"kind": "shm-posix", "shmName": "/x", "offsetBytes": 0, "lengthBytes": 10, "unlinkOnAck": True})
    check_envelope(good)
    jsonschema.validate(good, SCHEMA)

    def broken(**changes):
        bad = copy.deepcopy(good)
        for path, value in changes.items():
            target = bad
            *parents, last = path.split("__")
            for key in parents:
                target = target[key]
            if value is ...:
                del target[last]
            else:
                target[last] = value
        return bad

    cases = [
        broken(version="2.0.0"), broken(handleId="hdl_lowercase000000000000000000"), broken(handleId=7), broken(format=...),
        broken(format__ipcFraming="stream"), broken(format__compression="brotli"), broken(lease=...),
        broken(transport__kind="smoke-signals"), broken(transport__shmName="/../etc/passwd"), broken(transport__shmName="/.."),
        broken(transport__shmName="no-slash"), broken(transport__offsetBytes=8), broken(transport__offsetBytes=-64),
        broken(transport__lengthBytes=0), broken(transport__lengthBytes=True), broken(integrity={"algorithm": "md5", "footerDigestHex": "0" * 64}),
        broken(transport={"kind": "flight", "endpoints": []}), broken(transport={"kind": "flight", "endpoints": [{"ticketBase64": "x", "locations": []}]}),
        broken(transport={"kind": "shm-memfd", "udsAncillaryPath": "/x", "transferToken": "short", "offsetBytes": 0, "lengthBytes": 1}),
        None, [], "hdl",
    ]
    for case in cases:
        with pytest.raises(ValueError):
            check_envelope(case)


def test_the_envelopes_in_the_document_are_envelopes():
    """docs/data-plane.md shows one envelope for shared memory and one for Flight. Both are what the schema and this package accept."""
    document = (ROOT / "docs/data-plane.md").read_text(encoding="utf-8")
    examples = [json.loads(block.split("```", 1)[0]) for block in document.split("```json\n")[1:]]
    envelopes = [example for example in examples if "handleId" in example and "transport" in example]
    assert sorted(envelope["transport"]["kind"] for envelope in envelopes) == ["flight", "shm-memfd"]
    for envelope in envelopes:
        jsonschema.validate(envelope, SCHEMA, format_checker=jsonschema.FormatChecker())
        check_envelope(envelope)


@linux
def test_memory_left_by_killed_processes_is_reclaimed():
    code = "import time, mcp_arrow._core as c; c.shm_open('/mcpa_%x_orphan' % __import__('os').getpid(), True); print('up', flush=True); time.sleep(60)"
    child = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE)
    assert child.stdout.readline() == b"up\n"
    name = f"/dev/shm/mcpa_{child.pid:x}_orphan"
    mine = f"/dev/shm/mcpa_{os.getpid():x}_alive"
    open(mine, "w").close()
    try:
        _reap_orphans()
        assert os.path.exists(name)  # its owner is still running
        child.kill()
        child.wait()
        _reap_orphans()
        assert not os.path.exists(name) and os.path.exists(mine)
    finally:
        os.unlink(mine)


@linux
async def test_no_room_in_shared_memory_falls_back(monkeypatch):
    def full(table, fd, alignment):
        raise ValueError("Not enough shared memory")

    async with session() as (plane, arrow, client):
        monkeypatch.setattr(_core, "write_ipc_file_shared", full)
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        assert made.envelope["transport"]["kind"] == "flight" and (await made.table()).num_rows == 5000
        assert [n for n in os.listdir("/dev/shm") if n.startswith(f"mcpa_{os.getpid():x}_")] == []
    async with session(transports=["shm-memfd", "shm-posix"]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        assert made.handle is None and (await made.table()).num_rows == 5000  # nothing left to try: rows


@posix
@pytest.mark.parametrize("kind", [k for k in KINDS if k in ("shm-memfd", "flight-uds")])
async def test_a_temporary_directory_deep_in_a_tree(kind, tmp_path, monkeypatch):
    """The path of a Unix socket is short. Where the temporary directory leaves no room for one, the sockets go to /tmp."""
    deep = tmp_path / ("d" * 100)
    deep.mkdir()
    monkeypatch.setattr("tempfile.tempdir", str(deep))
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    async with session(transports=[kind]) as (plane, arrow, client):
        made = await arrow.call_tool(client, "make", {"rows": 5000})
        assert made.envelope is not None and (await made.table()).num_rows == 5000
        assert os.path.dirname(plane._directory) == "/tmp"


def test_closing_frees_everything():
    plane, _ = make_server()
    plane.close()
    plane.close()
    before = set(os.listdir("/dev/shm")) if sys.platform == "linux" else set()

    async def use():
        async with session() as (plane, arrow, client):
            for _ in range(5):
                await arrow.call_tool(client, "make", {"rows": 5000})
            assert len(plane.handles()) == 5
            return plane

    plane = anyio.run(use)
    assert plane._entries == {} and plane._directory is None
    assert sys.platform != "linux" or set(os.listdir("/dev/shm")) == before


def test_handles_are_unguessable_and_sortable():
    from mcp_arrow.envelope import new_handle_id

    first = new_handle_id()
    time.sleep(0.002)
    ids = [new_handle_id() for _ in range(1000)]
    assert len(set(ids)) == 1000 and all(HANDLE_RE.fullmatch(i) for i in ids) and first < min(ids)


@linux
@pytest.mark.skipif(not (shutil.which("node") and (ROOT / "node_modules/tsx").exists()), reason="run npm install first")
async def test_a_typescript_server_holds_rows_for_python():
    sys.path.insert(0, str(ROOT / "python/examples"))
    from demo import make_orders

    from mcp_arrow import rows_from_table

    node = StdioServerParameters(command=shutil.which("node"), args=["--import", "tsx", "examples/data-server.ts"], cwd=str(ROOT), env=dict(os.environ))
    arrow = DataClient()
    two, server_two = make_server("two")
    try:
        async with Client(node, extensions=[arrow]) as client, Client(server_two, extensions=[arrow]) as other:
            made = await arrow.call_tool(client, "orders", {"rows": 3000})
            jsonschema.validate(made.envelope, SCHEMA, format_checker=jsonschema.FormatChecker())
            assert made.envelope["transport"]["kind"] == "shm-posix" and made.handle in made.result.content[0].text
            assert rows_from_table(await made.table()) == make_orders(3000)
            # A Python server takes the handle and gets the rows from the TypeScript one.
            assert (await arrow.call_tool(other, "count", {"handle": made.handle})).result.content[0].text == "3000"
            assert (await arrow.call_tool(client, "orders", {"rows": 4})).handle is None
            assert await arrow.release(client, made) == 1
            assert not os.path.exists("/dev/shm" + made.envelope["transport"]["shmName"])
    finally:
        two.close()
