"""The data plane of docs/data-plane.md, served by the C++ server and read by this repository's own client."""

import base64
import datetime
import fcntl
import json
import mmap
import os
import signal
import socket
import stat
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import anyio
import jsonschema
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import BINARY, EXT, ROOT, free_port, text_of
from mcp import Client, MCPError, StdioServerParameters
from mcp_arrow import DataClient
from mcp_arrow.codec import portable
from mcp_arrow.envelope import HANDLE_RE, file_digest, host_id
from test_databases import Relay, until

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
    return StdioServerParameters(command=str(BINARY), args=["--allow", "*", *args], env={**os.environ, **env})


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
    idle.settimeout(20)
    assert idle.recv(1) == b""  # and is let go itself after a few seconds
    idle.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ERAS)
async def test_small_results_and_clients_without_the_extension(mode):
    arrow = DataClient()
    async with Client(stdio(), mode=mode, extensions=[arrow]) as client:
        # Under the threshold the rows come in the message, and the envelope with them. The client's table is the same either way.
        small = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 1 as a, 'x' as b union all select 2, null"})
        assert small.handle in small.result.content[0].text and small.result.structured_content["rows"] == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]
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
    assert server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer(*KINDS))["_meta"][EXT]["transport"]["kind"] == "shm-memfd"  # here there is a way without a copy
    away = {EXT: {"version": "1.0.0", "transports": KINDS, "hostId": "0123456789abcdef"}}
    assert server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=away)["_meta"][EXT]["transport"]["endpoints"][0]["locations"][0].startswith("grpc+tcp://")
    # What it cannot reach it is not offered: only same-machine transports means no envelope at all, and the rows in the message.
    only_local = {EXT: {"version": "1.0.0", "transports": ["shm-memfd", "flight-uds"], "hostId": "0123456789abcdef"}}
    result = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=only_local)
    assert EXT not in result["_meta"] and result["structuredContent"]["rows"] == [{"one": 1}]
    # Rows go in the message below the larger of the two sides' thresholds.
    for ours, theirs, inline in ((0, 0, False), (0, 1_000_000, True), (1_000_000, 0, True)):
        answer = start("--inline-threshold", ours).ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer(*KINDS, inlineThresholdBytes=theirs))
        assert ("rows" in answer["structuredContent"]) is inline, (ours, theirs)
    # An offer in a version this server does not know is not an offer.
    future = {EXT: {"version": "2.0.0", "transports": KINDS}}
    assert EXT not in server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=future)["_meta"]


@pytest.mark.anyio
async def test_a_client_that_no_transport_reaches_gets_the_rows():
    """docs/data-plane.md: a server that has no way to a client sends it rows. As long as a message can hold them, that is."""
    arrow = DataClient(transports=["shm-posix"], trust_posix=True)  # a transport this server does not have
    async with Client(stdio(), extensions=[arrow]) as client:
        found = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": NUMBERS})
        assert found.envelope is None and (await found.table()).to_pylist() == numbers().to_pylist()
        large = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 1.2345678901234568e20 as x union all select 9007199254740994.0 union all select 0.5"})
        assert (await large.table()).to_pylist() == [{"x": 1.2345678901234568e20}, {"x": 9007199254740994.0}, {"x": 0.5}]  # with all its digits, the first is no number that a table could have
        assert "Every row is in structuredContent.rows" in found.result.content[0].text
        many = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": NUMBERS.replace(str(ROWS), "300000").replace("'row '", "'a longer text for row '")})
        assert many.envelope is None and "rows" not in many.result.structured_content and many.result.structured_content["rowCount"] == 300_000
        assert "This client accepts no way of passing rows that this server has for it, and they are too long for this message." in many.result.content[0].text


def test_a_table_can_be_small_and_its_rows_long(server, tmp_path):
    """Whether rows go in the message is decided by what they take there: a boolean is a bit in the table, and can be a line of JSON."""
    name = "a_column_name_that_is_a_good_deal_longer_than_the_values_in_it"
    table = pa.table({name: pa.array([True] * 40_000)})
    with pa.ipc.new_file(tmp_path / "bits.arrow", table.schema) as writer:
        writer.write_table(table)
    result = server.ok("scan_object_storage", {"uri": str(tmp_path / "bits.arrow")}, meta=offer("flight-grpc"))
    described = result["structuredContent"]
    assert described["byteSize"] < 32 * 1024 and "rows" not in described and result["_meta"][EXT]["transport"]["kind"] == "flight"
    few = server.ok("scan_object_storage", {"uri": str(tmp_path / "bits.arrow"), "maxRows": 10_000}, meta=offer("flight-grpc"))
    assert len(few["structuredContent"]["rows"]) == 10_000 and few["_meta"][EXT]["handleId"] == few["structuredContent"]["handleId"]


def shared_memory(server) -> int:
    """How many pieces of shared memory the server keeps open. Each is a file descriptor."""
    folder = f"/proc/{server.process.pid}/fd"
    return sum(os.path.realpath(f"{folder}/{fd}").startswith("/memfd:mcp-arrow") for fd in os.listdir(folder))


def test_a_small_result_can_be_passed_on(start):
    """Its rows are in the message, and its envelope is there all the same: without one, no host can pass the handle to another server."""
    server, poor = start(), start(descriptors=100)

    def envelope(*kinds, server=server, **more):
        answer = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer(*kinds, **more))
        assert answer["structuredContent"]["rows"] == [{"one": 1}] and "Every row is in structuredContent.rows" in text_of(answer)
        assert EXT not in answer["_meta"] or answer["_meta"][EXT]["handleId"] == answer["structuredContent"]["handleId"]
        return answer["_meta"].get(EXT)

    # A ticket costs the server nothing until somebody comes with it. Shared memory takes a descriptor for each handle, so it is for clients that take nothing else.
    for kinds, more, location in [(KINDS, {}, "grpc+unix://"), (["shm-memfd", "flight-grpc"], {}, "grpc+tcp://"), (KINDS, {"hostId": "0123456789abcdef"}, "grpc+tcp://")]:
        given = envelope(*kinds, **more)
        jsonschema.validate(given, SCHEMA)
        assert given["transport"]["endpoints"][0]["locations"][0].startswith(location)
    assert shared_memory(server) == 0
    assert envelope("shm-memfd")["transport"]["kind"] == "shm-memfd" and shared_memory(server) == 1
    assert envelope("shm-posix") is None  # a way that this server does not have: the rows are all there is

    # Nor do they get it at any price: the server needs descriptors for other things, and the rows are in the message.
    given = [envelope("shm-memfd", server=poor) is not None for _ in range(120)]
    assert given[0] and not given[-1] and shared_memory(poor) == sum(given) == 50


def test_a_lease_ends_by_itself(start):
    """Nobody has to ask for the handle: its memory is given back when its time is over. And nobody keeps one for ever."""
    server = start("--lease-seconds", "1", "--inline-threshold", "0")
    made = [server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"}, meta=offer("shm-memfd"))["structuredContent"]["handleId"] for _ in range(2)]
    until = server.result("io.github.josaum/arrow/extendLease", {"handleId": made[1], "ttlMs": 10**12})["expiresAt"]
    assert datetime.datetime.fromisoformat(until) - datetime.datetime.now(datetime.timezone.utc) <= datetime.timedelta(seconds=10)  # ten leases at most
    end = time.monotonic() + 20
    while shared_memory(server) > 1:
        assert time.monotonic() < end
        time.sleep(0.05)
    assert server.ok("export_handle_jsonld", {"handleId": made[1]})


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_leases(kind):
    arrow = DataClient(transports=[kind], inline_threshold=0)
    async with Client(stdio("--lease-seconds", "2", "--inline-threshold", "0"), extensions=[arrow]) as client:
        kept = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": NUMBERS})
        before = kept.envelope["lease"]["expiresAt"]
        assert await arrow.extend_lease(client, kept, 20) > before
        gone = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 1 as one"})
        freed = await arrow.call_tool(client, "query_database", {"uri": "sqlite://", "sql": "select 2 as two"})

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
        # Runs, list views and narrow decimals come in the layouts that every Arrow library reads, as from the Python data plane.
        assert fetched.schema.equals(portable(table).schema, check_metadata=False) and not fetched.schema.equals(table.schema, check_metadata=False)
        assert fetched.to_pylist() == table.to_pylist()
        # The first rows are shown to the model as JSON, whatever the types.
        for line in found.result.content[0].text.split("rows:\n", 1)[1].split("\n")[:3]:
            assert isinstance(json.loads(line), dict)


def fetched(made) -> pa.Table:
    """The rows behind an answer, as a Flight client that knows nothing else gets them."""
    return flight.connect(made["flightLocation"]).do_get(flight.Ticket(made["handleId"].encode())).read_all()


@contextmanager
def together(start, *args, **options):
    """Four servers that start at the same moment: each is halted on its first steps, until all of them are there."""
    servers = []
    for _ in range(4):
        servers.append(start(*args, **options))
        servers[-1].process.send_signal(signal.SIGSTOP)
    for server in servers:
        server.process.send_signal(signal.SIGCONT)
    yield servers
    for server in servers:
        server.stop()


def test_a_taken_port_does_not_stop_a_server(start):
    """Every host that has this server registered starts one of its own, with the same options. The second finds the port taken."""
    made = start().ok("query_database", {"uri": "sqlite://", "sql": NUMBERS})["structuredContent"]
    taken = made["flightLocation"]
    server = start("--flight-uri", taken)
    elsewhere = server.ok("query_database", {"uri": "sqlite://", "sql": "select 2 as two"})["structuredContent"]
    assert elsewhere["flightLocation"] != taken and fetched(elsewhere).to_pylist() == [{"two": 2}] and fetched(made).equals(numbers())
    [said] = server.stderr().splitlines()
    assert f"{taken} is taken" in said and elsewhere["flightLocation"].rsplit(":", 1)[1] in said
    # An address that other machines were told to use cannot be changed here.
    promised = subprocess.run([str(BINARY), "--flight-uri", taken, "--flight-advertise", "grpc://data.example:9000"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
    assert promised.returncode == 1 and f"{taken} is taken" in promised.stderr and "--flight-advertise" in promised.stderr
    # Servers that start at the same moment may all find the port free when they look, and still each of them serves.
    for _ in range(10):
        with together(start, "--flight-uri", f"grpc+tcp://127.0.0.1:{free_port()}") as servers:
            for server in servers:
                assert fetched(server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]).num_rows == 1


@pytest.mark.parametrize("everywhere", ["0.0.0.0", "[::]"])
def test_a_wildcard_address_is_not_given_to_clients(start, everywhere):
    """No client can go to 0.0.0.0. Those on this machine are sent to an address of its own, and the operator is told about the others."""
    server = start("--flight-uri", f"grpc+tcp://{everywhere}:0")
    made = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("flight-grpc"))
    assert made["structuredContent"]["flightLocation"].startswith("grpc+tcp://127.0.0.1:") and fetched(made["structuredContent"]).equals(numbers())
    assert DataClient().fetch(made["_meta"][EXT]).equals(numbers())  # which only goes to this machine unless told otherwise
    assert "without TLS" in server.stderr() and "--flight-advertise" in server.stderr()


def tcp_ports(process) -> list[str]:
    """The TCP addresses a process listens on, as the kernel writes them."""
    its = {os.readlink(entry.path) for entry in os.scandir(f"/proc/{process.pid}/fd")}
    sockets = [line.split() for table in ("tcp", "tcp6") if os.path.exists(f"/proc/net/{table}") for line in Path(f"/proc/net/{table}").read_text().splitlines()[1:]]
    return [fields[1] for fields in sockets if fields[3] == "0A" and f"socket:[{fields[9]}]" in its]


def test_flight_can_be_on_a_unix_socket_only(place, start):
    """With --flight-uri grpc+unix:///path, Flight is at that path and nowhere else, and open to this user alone."""
    where = f"grpc+unix://{place}/a%20b.sock"  # an address is a URI: a space in the path is written like this
    mask = os.umask(0)  # what the server makes is private even where files are not
    try:
        server = start("--flight-uri", where)
        made = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("flight-uds"))
    finally:
        os.umask(mask)
    described = made["structuredContent"]
    assert described["flightLocation"] == where and f"DoGet at {where}" in text_of(made) and fetched(described).equals(numbers())
    assert made["_meta"][EXT]["transport"]["endpoints"][0]["locations"] == [where] and DataClient().fetch(made["_meta"][EXT]).equals(numbers())
    assert stat.filemode(os.stat(place / "a b.sock").st_mode) == "srw-------"

    # There is no Flight on TCP, and a client that only takes that is not sent to a socket instead.
    usual = start()
    assert usual.result("ping", modern=False) == {} and len(tcp_ports(usual.process)) == 1 and tcp_ports(server.process) == []
    assert server.result("server/discover")["capabilities"]["extensions"][EXT]["transports"] == ["shm-memfd", "flight-uds"]
    over_tcp = server.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("flight-grpc"))
    assert EXT not in over_tcp["_meta"] and len(over_tcp["structuredContent"]["rows"]) == ROWS
    assert server.close() == 0 and os.listdir(place) == []


def test_a_socket_is_taken_over_only_from_the_dead(place, start):
    """A socket that somebody answers stays theirs. One that a killed server left is replaced."""
    where = f"grpc+unix://{place}/flight.sock"

    def ask(server):
        try:
            return server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]
        except (AssertionError, OSError):  # it has left again
            assert server.process.wait(30) == 1 and "another program listens at the path" in server.stderr() and str(place) not in server.stderr()

    env = {"XDG_RUNTIME_DIR": str(place)}
    first = start("--flight-uri", where, env=env)
    made = ask(first)
    assert ask(start("--flight-uri", where, env=env)) is None and fetched(made).to_pylist() == [{"one": 1}]
    first.process.kill()
    first.process.wait()
    assert os.path.exists(place / "flight.sock")
    # Of servers that start at the same moment one gets the path, and every other says why it does not.
    for _ in range(10):
        with together(start, "--flight-uri", where, env=env) as servers:
            [winner] = [made for made in map(ask, servers) if made]
            assert fetched(winner).to_pylist() == [{"one": 1}]


def test_rows_on_their_way_arrive_after_the_input_has_ended(start, tmp_path):
    """A client that is fetching rows gets the rest of them. One that no longer takes any is not waited for."""
    table = pa.table({"x": pa.array([b"x" * (1 << 20)] * 64)})
    with pa.ipc.new_file(tmp_path / "large.arrow", table.schema) as writer:
        writer.write_table(table, max_chunksize=1)

    def begin(server):
        made = server.ok("scan_object_storage", {"uri": str(tmp_path / "large.arrow")})["structuredContent"]
        reader = flight.connect(made["flightLocation"]).do_get(flight.Ticket(made["handleId"].encode()))
        assert reader.read_chunk().data.num_rows == 1
        return reader

    server = start()
    reader = begin(server)
    server.process.stdin.close()
    with pytest.raises(subprocess.TimeoutExpired):
        server.process.wait(1)  # there are rows to send
    assert reader.read_all().num_rows == 63
    assert server.process.wait(8) == 0  # gRPC can sleep for ten seconds when it is done
    # A client that takes none of its rows is waited for as long as --drain-seconds says, or until a signal comes.
    hasty, patient = start("--drain-seconds", "0"), start("--drain-seconds", "3600")
    stalled = [begin(hasty), begin(patient)]
    assert hasty.close(timeout=30) == 0
    patient.process.stdin.close()
    with pytest.raises(subprocess.TimeoutExpired):
        patient.process.wait(1)
    patient.process.terminate()
    assert patient.process.wait(60) == 0 and len(stalled) == 2
    # Nor is one that has connected and says nothing.
    other = start()
    port = int(other.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]["flightLocation"].rsplit(":", 1)[1])
    with socket.create_connection(("127.0.0.1", port)):
        assert other.close(timeout=15) == 0


def test_rows_on_a_slow_way_arrive_after_the_input_has_ended(start, tmp_path):
    """The last rows can have left the server and be a long way from the client. It does not close the connection before they are there."""
    table = pa.table({"x": pa.array([b"x" * (1 << 16)] * 512)})
    with pa.ipc.new_file(tmp_path / "wide.arrow", table.schema) as writer:
        writer.write_table(table, max_chunksize=1)
    server = start()
    made = server.ok("scan_object_storage", {"uri": str(tmp_path / "wide.arrow")})["structuredContent"]
    held, go_on = threading.Event(), threading.Event()
    door = socket.create_server(("127.0.0.1", 0))

    def pass_on():
        near, far = door.accept()[0], socket.socket()
        far.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 15)  # what is not taken from here stays with the server
        far.connect(("127.0.0.1", int(made["flightLocation"].rsplit(":", 1)[1])))
        threading.Thread(target=Relay.pump, args=(near, far), daemon=True).start()
        left = table.nbytes - (1 << 18)
        while data := far.recv(1 << 14):
            left -= len(data)
            if left < 0 and not held.is_set():
                held.set()
                go_on.wait(60)
            near.sendall(data)

    threading.Thread(target=pass_on, daemon=True).start()
    reader = flight.connect(f"grpc+tcp://127.0.0.1:{door.getsockname()[1]}").do_get(flight.Ticket(made["handleId"].encode()))
    rows = [reader.read_chunk().data.num_rows]
    threading.Thread(target=lambda: rows.append(reader.read_all().num_rows), daemon=True).start()
    assert held.wait(30)
    server.process.stdin.close()
    with pytest.raises(subprocess.TimeoutExpired):
        server.process.wait(2)
    go_on.set()
    assert server.process.wait(20) == 0
    until(lambda: sum(rows) == 512)
    door.close()


def test_what_killed_servers_left_is_removed(place, start):
    """A server that starts removes the sockets of servers that were killed, and nothing that is in use or is not a server's."""
    env = {"XDG_RUNTIME_DIR": str(place)}

    def abandoned(name: str) -> Path:
        """A directory like a server's, with sockets that nobody answers."""
        os.mkdir(place / name, 0o700)
        for file in ("fd.sock", "flight.sock"):
            with socket.socket(socket.AF_UNIX) as gone:
                gone.bind(str(place / name / file))
        return place / name

    killed = start(env=env)
    assert killed.result("ping", modern=False) == {}
    killed.process.kill()
    killed.process.wait()
    [left] = os.listdir(place)
    envelope = start(env=env).ok("query_database", {"uri": "sqlite://", "sql": NUMBERS}, meta=offer("shm-memfd"))["_meta"][EXT]  # this one lives on

    abandoned("mcpa-a1b2c3d4")  # what the Python data plane calls its own
    (abandoned("mcpa-Files0") / "notes.txt").touch()
    abandoned("mcpa-Linked").rename(place / "elsewhere")
    (place / "mcpa-Linked").symlink_to(place / "elsewhere")
    (place / "mcpa-Empty0").mkdir()
    if os.geteuid() == 0:
        os.chown(abandoned("mcpa-Others"), 65534, 65534)
    for name in os.listdir(place):
        os.utime(place / name, (0, 0), follow_symlinks=False)  # long ago
    abandoned("mcpa-Recent")  # as if its server had only just started

    before = set(os.listdir(place))
    assert start(env=env).close() == 0 and before - set(os.listdir(place)) == {left}
    assert os.listdir(place / "mcpa-Files0") == ["notes.txt"] and len(os.listdir(place / "elsewhere")) == 2
    os.close(claim(envelope))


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
    # One result is a handle too, so it can have no more than all of them together. The others stay as long as there is room.
    small = start("--max-held-bytes", "300000")
    kept = small.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]["handleId"]
    large = small.ok("query_database", {"uri": "sqlite://", "sql": NUMBERS})
    assert large["structuredContent"]["truncated"] is True and 200_000 < large["structuredContent"]["byteSize"] <= 300_000 and "cut at this server's limit of 300.0 kB" in text_of(large)
    assert small.ok("query_database", {"uri": "sqlite://", "sql": "select 2 as two"}) and "Unknown or expired" in small.refused("export_handle_jsonld", {"handleId": kept})  # the oldest goes first

    many = start().ok("query_database", {"uri": "sqlite://", "sql": "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000001) select i from n"})
    assert many["structuredContent"]["rowCount"] == 1_000_000 and "cut at maxRows=1000000" in text_of(many)  # unless the caller says how many
    exact = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one union all select 2", "maxRows": 2})
    assert exact["structuredContent"]["truncated"] is False


def test_handles_are_unguessable_and_sortable(server):
    ids = []
    for _ in range(40):
        ids.append(server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]["handleId"])
        time.sleep(0.002)
    assert all(HANDLE_RE.fullmatch(handle) for handle in ids) and len(set(ids)) == 40
    assert ids == sorted(ids) and len({handle[14:] for handle in ids}) == 40  # time first, then 80 random bits
