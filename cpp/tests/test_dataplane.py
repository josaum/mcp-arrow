"""The data plane of docs/data-plane.md, served by the C++ server and read by this repository's own client."""

import base64
import fcntl
import json
import mmap
import os
import socket
import time

import anyio
import jsonschema
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import BINARY, EXT, ROOT, text_of
from mcp import Client, MCPError, StdioServerParameters
from mcp_arrow import DataClient
from mcp_arrow.envelope import HANDLE_RE, file_digest, host_id

SCHEMA = json.loads((ROOT / "docs/schemas/transport-envelope.schema.json").read_text())
KINDS = ["shm-memfd", "flight-uds", "flight-grpc"]
F_GET_SEALS, ALL_SEALS = 1034, 0x1 | 0x2 | 0x4 | 0x8  # <linux/fcntl.h>: seal, shrink, grow, write
MISSING = (flight.FlightError, pa.ArrowException)  # how pyarrow reports NOT_FOUND differs between calls
ERAS = ["2026-07-28", "legacy"]
ROWS = 40_000
NUMBERS = f"with recursive n(i) as (select 0 union all select i + 1 from n limit {ROWS}) select i as id, 'row ' || i as name, i * 1.5 as x from n"


def numbers(rows: int = ROWS) -> pa.Table:
    return pa.table({"id": pa.array(range(rows), pa.int64()), "name": [f"row {i}" for i in range(rows)], "x": [i * 1.5 for i in range(rows)]})


def stdio(*args, **env) -> StdioServerParameters:
    return StdioServerParameters(command=str(BINARY), args=list(args), env={**os.environ, **env})


def offer(*kinds, **more) -> dict:
    return {EXT: {"version": "1.0.0", "transports": list(kinds), "hostId": host_id(), **more}}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ERAS)
@pytest.mark.parametrize("kind", KINDS)
async def test_a_handle_stands_in_for_the_rows(kind, mode):
    arrow = DataClient(transports=[kind])
    async with Client(stdio(), mode=mode, extensions=[arrow]) as client:
        found = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": NUMBERS})
        envelope = found.envelope
        jsonschema.validate(envelope, SCHEMA)
        assert HANDLE_RE.fullmatch(found.handle) and envelope["transport"]["kind"] == ("shm-memfd" if kind == "shm-memfd" else "flight")
        assert envelope["stats"]["numRows"] == ROWS and envelope["lease"]["releasePolicy"] == "explicit_or_ttl"
        assert pa.ipc.read_schema(pa.py_buffer(base64.b64decode(envelope["format"]["schemaIpcBase64"]))).names == ["id", "name", "x"]

        # The model's side of the answer is a few hundred characters, however many rows there are.
        text = found.result.content[0].text
        assert len(text) < 1000 and f"{ROWS:,} rows in 3 columns" in text and found.handle in text and '{"id":4,"name":"row 4","x":6}' in text
        described = found.result.structured_content
        assert described["handleId"] == found.handle and described["rowCount"] == ROWS and "rows" not in described
        assert described["columns"] == [{"name": "id", "arrowType": "int64", "nullable": True}, {"name": "name", "arrowType": "string", "nullable": True},
                                        {"name": "x", "arrowType": "double", "nullable": True}]
        assert described["expiresAt"] == envelope["lease"]["expiresAt"] and described["truncated"] is False

        # The program's side is the table itself, fetched out of band and checked by the client on the way.
        assert (await found.table()).equals(numbers())
        if kind == "shm-memfd":
            where = envelope["transport"]
            assert where["seals"] == ["F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW", "F_SEAL_SEAL"] and where["offsetBytes"] == 0
            assert envelope["format"]["ipcFraming"] == "file" and len(envelope["integrity"]["footerDigestHex"]) == 64
        else:
            scheme = "grpc+unix://" if kind == "flight-uds" else "grpc+tcp://127.0.0.1:"
            assert all(location.startswith(scheme) for location in envelope["transport"]["endpoints"][0]["locations"])
            assert envelope["transport"]["endpoints"][0]["expirationTime"] == envelope["lease"]["expiresAt"]


def claim(envelope) -> int:
    """Asks the server's side socket for the sealed memory, as any client would."""
    where = envelope["transport"]
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(10)
        channel.connect(where["udsAncillaryPath"])
        channel.sendall(bytes.fromhex(where["transferToken"]))
        status, descriptors, _, _ = socket.recv_fds(channel, 1, 1)
    assert status == b"\0" and len(descriptors) == 1
    return descriptors[0]


def test_shared_memory_cannot_be_changed_by_anyone(start):
    server = start("--inline-threshold", "0")
    made = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("shm-memfd"))
    envelope = made["_meta"][EXT]
    fd = claim(envelope)
    try:
        assert fcntl.fcntl(fd, F_GET_SEALS) & ALL_SEALS == ALL_SEALS
        assert os.fstat(fd).st_size == envelope["transport"]["lengthBytes"]
        with pytest.raises(OSError):
            os.pwrite(fd, b"x", 0)
        with pytest.raises(OSError):
            os.ftruncate(fd, 10)
        with pytest.raises(PermissionError):
            mmap.mmap(fd, 0, prot=mmap.PROT_READ | mmap.PROT_WRITE)
        with mmap.mmap(fd, 0, prot=mmap.PROT_READ) as region:
            assert file_digest(region) == envelope["integrity"]["footerDigestHex"]
            table = pa.ipc.open_file(pa.py_buffer(region)).read_all()
            assert table.equals(numbers())
            del table
    finally:
        os.close(fd)

    # The memory is given only for its token, and only while its handle lives.
    def refused(token: bytes) -> bool:
        with socket.socket(socket.AF_UNIX) as channel:
            channel.settimeout(10)
            channel.connect(envelope["transport"]["udsAncillaryPath"])
            channel.sendall(token)
            status, descriptors, _, _ = socket.recv_fds(channel, 1, 1)
            for descriptor in descriptors:
                os.close(descriptor)
            return status == b"\x01" and not descriptors

    assert refused(os.urandom(16))
    assert server.result("io.github.josaum/arrow/release", {"handleIds": [envelope["handleId"]], "reason": "consumed"})["released"] == 1
    assert refused(bytes.fromhex(envelope["transport"]["transferToken"]))
    # A client that connects and says nothing does not hold the socket up for the others.
    idle = socket.socket(socket.AF_UNIX)
    idle.connect(envelope["transport"]["udsAncillaryPath"])
    again = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer("shm-memfd"))["_meta"][EXT]
    os.close(claim(again))
    idle.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ERAS)
async def test_small_results_and_clients_without_the_extension(mode):
    arrow = DataClient()
    async with Client(stdio(), mode=mode, extensions=[arrow]) as client:
        # Under the threshold the rows come in the message, and the client makes a table of them.
        small = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 1 as a, 'x' as b union all select 2, null"})
        assert small.envelope is None and small.result.structured_content["rows"] == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]
        assert (await small.table()).to_pylist() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]
        assert "Every row is in structuredContent.rows" in small.result.content[0].text
        # Over it, a plain call_tool by a client that advertised the extension still gets a handle it can fetch.
        result = await client.call_tool("query_database", {"uri": "sqlite://", "sql": NUMBERS})
        assert (await arrow.table(result)).equals(numbers())
    async with Client(stdio(), mode=mode) as client:
        # A client that never heard of the extension gets the summary and the handle, and nothing it cannot use.
        plain = await client.call_tool("query_database", {"uri": "sqlite://", "sql": NUMBERS})
        assert EXT not in (plain.meta or {}) and "rows" not in plain.structured_content and plain.structured_content["rowCount"] == ROWS
        assert "First 5 rows" in plain.content[0].text


def test_another_machine_is_sent_to_flight_over_tcp(start):
    server = start("--inline-threshold", "0")
    away = {EXT: {"version": "1.0.0", "transports": KINDS, "hostId": "0123456789abcdef"}}
    assert server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=away)["_meta"][EXT]["transport"]["endpoints"][0]["locations"][0].startswith("grpc+tcp://")
    # What it cannot reach it is not offered: only same-machine transports means no envelope at all.
    only_local = {EXT: {"version": "1.0.0", "transports": ["shm-memfd", "flight-uds"], "hostId": "0123456789abcdef"}}
    assert EXT not in server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=only_local)["_meta"]
    # An offer in a version this server does not know is not an offer.
    future = {EXT: {"version": "2.0.0", "transports": KINDS}}
    assert EXT not in server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=future)["_meta"]


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_leases(kind):
    arrow = DataClient(transports=[kind], inline_threshold=0)
    async with Client(stdio("--lease-seconds", "2", "--inline-threshold", "0"), extensions=[arrow]) as client:
        kept = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": NUMBERS})
        gone = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 1 as one"})
        freed = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 2 as two"})
        before = kept.envelope["lease"]["expiresAt"]
        assert await arrow.extend_lease(client, kept, 20) > before

        freed_envelope = dict(freed.envelope)
        assert await arrow.release(client, freed) == 1 and await arrow.release(client, freed_envelope) == 0
        with pytest.raises(Exception):
            arrow.fetch(freed_envelope)

        await anyio.sleep(2.6)  # the default lease runs out; the server frees the handle without being asked
        with pytest.raises(Exception):
            arrow.fetch(gone.envelope)
        with pytest.raises(MCPError) as expired:
            await arrow.extend_lease(client, gone)
        assert expired.value.error.code == -32602 and expired.value.error.data["reason"] == "handle_expired"
        assert (await client.call_tool("export_handle_jsonld", {"handleId": gone.handle})).is_error
        assert (await kept.table()).num_rows == ROWS  # the extended one is still there


def test_a_plain_flight_client_needs_only_the_handle(start):
    """The hand-off the summary describes: DoGet at flightLocation, with the handle as the ticket."""
    server = start()
    made = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS})["structuredContent"]
    assert f"DoGet at {made['flightLocation']}" in text_of(server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}))
    client = flight.connect(made["flightLocation"])
    assert client.do_get(flight.Ticket(made["handleId"].encode())).read_all().equals(numbers())
    info = client.get_flight_info(flight.FlightDescriptor.for_path("mcp-arrow", made["handleId"]))
    assert info.total_records == ROWS and info.schema.names == ["id", "name", "x"] and len(info.endpoints) == 1 and info.endpoints[0].locations == []
    assert client.do_get(info.endpoints[0].ticket).read_all().num_rows == ROWS  # as often as wanted, while the lease runs
    assert info.endpoints[0].expiration_time is not None

    for unknown in (b"hdl_" + b"0" * 26, b"nonsense", b"", made["handleId"].encode() + b".0." + b"0" * 64):
        with pytest.raises(MISSING):
            client.do_get(flight.Ticket(unknown)).read_all()
    with pytest.raises(MISSING):
        client.get_flight_info(flight.FlightDescriptor.for_path("mcp-arrow", "hdl_" + "0" * 26))
    with pytest.raises(pa.ArrowNotImplementedError):  # handles cannot be listed, only known
        list(client.list_flights())


def test_private_tickets(start):
    """With --private-tickets a handle id opens nothing: only a ticket from an envelope does."""
    server = start("--private-tickets", "--inline-threshold", "0")
    made = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("flight-grpc"))
    assert "flightLocation" not in made["structuredContent"] and "DoGet" not in text_of(made)
    endpoint = made["_meta"][EXT]["transport"]["endpoints"][0]
    client = flight.connect(endpoint["locations"][0])
    ticket = base64.b64decode(endpoint["ticketBase64"])
    assert client.do_get(flight.Ticket(ticket)).read_all().equals(numbers())
    handle = made["structuredContent"]["handleId"].encode()
    forged = ticket[:-1] + (b"0" if ticket[-1:] != b"0" else b"1")
    other = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer("flight-grpc"))["structuredContent"]["handleId"].encode()
    for bad in (handle, forged, ticket.replace(handle, other)):
        with pytest.raises(flight.FlightUnauthenticatedError):
            client.do_get(flight.Ticket(bad)).read_all()
    with pytest.raises(MISSING):  # nor does it say whether the handle exists
        client.get_flight_info(flight.FlightDescriptor.for_path("mcp-arrow", handle.decode()))


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_every_arrow_type_crosses_each_transport(kind, tmp_path):
    from test_transports import every_type

    table = every_type()
    path = tmp_path / "every.arrow"
    with pa.ipc.new_file(path, table.schema) as writer:
        for batch in table.to_batches(max_chunksize=max(1, table.num_rows // 3)):  # several batches: dictionaries have to be unified
            writer.write_batch(batch)
    arrow = DataClient(transports=[kind], inline_threshold=0)  # the larger of the two sides' thresholds counts
    async with Client(stdio("--inline-threshold", "0"), extensions=[arrow]) as client:
        found = await arrow.call_tool(client, "scan_object_storage", {"uri": str(path)})
        assert not found.result.is_error, found.result.content[0].text
        fetched = await found.table()
        assert fetched.schema.equals(table.schema, check_metadata=False)
        assert fetched.to_pylist() == table.to_pylist()
        # The first rows are shown to the model as JSON, whatever the types.
        for line in found.result.content[0].text.split("rows:\n", 1)[1].split("\n")[:3]:
            assert isinstance(json.loads(line), dict)


def test_memory_is_bounded(start):
    """One result is cut at --max-result-bytes, and old handles make room when --max-held-bytes is reached."""
    server = start("--max-result-bytes", "200000", "--max-held-bytes", "700000")
    first = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS})
    assert first["structuredContent"]["truncated"] is True and 0 < first["structuredContent"]["rowCount"] < ROWS
    assert "cut at this server's limit" in text_of(first)
    handles = [first["structuredContent"]["handleId"]] + [server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS})["structuredContent"]["handleId"] for _ in range(4)]
    alive = [not server.tool("export_handle_jsonld", {"handleId": handle, "maxRows": 1}).get("isError") for handle in handles]
    assert alive[-1] and not alive[0] and sum(alive) < len(alive)  # the newest stays, the oldest went

    cut = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS, "maxRows": 10})
    assert cut["structuredContent"]["rowCount"] == 10 and cut["structuredContent"]["truncated"] is True and "cut at maxRows=10" in text_of(cut)
    exact = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one union all select 2", "maxRows": 2})
    assert exact["structuredContent"]["truncated"] is False


def test_handles_are_unguessable_and_sortable(server):
    ids = []
    for _ in range(40):
        ids.append(server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]["handleId"])
        time.sleep(0.002)
    assert all(HANDLE_RE.fullmatch(handle) for handle in ids) and len(set(ids)) == 40
    assert ids == sorted(ids) and len({handle[14:] for handle in ids}) == 40  # time first, then 80 random bits
