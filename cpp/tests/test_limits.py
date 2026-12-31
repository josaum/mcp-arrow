"""What happens when there is too much of something, or when somebody else misbehaves."""

import fcntl
import json
import os
import socket
import sqlite3
import struct
import termios
import threading

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import BINARY, EXT, INPUTS, text_of
from mcp_arrow.fetch import fetch
from test_databases import HANDED, answers_to, hold, numbers, until


class Peer(flight.FlightServerBase):
    """Another server that holds a table. `batches` is called for every reader, and yields what it is sent."""

    def __init__(self, schema: pa.Schema, batches, **options):
        super().__init__("grpc://127.0.0.1:0")
        self.schema, self.batches, self.options = schema, batches, options

    def do_get(self, context, ticket):
        return flight.GeneratorStream(self.schema, self.batches(), **self.options)

    @property
    def meta(self) -> dict:
        endpoint = {"ticketBase64": "dA==", "locations": [f"grpc://127.0.0.1:{self.port}"]}
        return {INPUTS: {HANDED: {"version": "1.0.0", "handleId": HANDED, "transport": {"kind": "flight", "endpoints": [endpoint]}}}}


@pytest.fixture
def peer():
    started = []

    def make(*args, **options) -> Peer:
        started.append(Peer(*args, **options))
        return started[-1]

    yield make
    for server in started:
        server.shutdown()


def test_rows_of_another_server_stay_within_the_memory_limit(start, tmp_path, peer):
    """A few kilobytes of a compressed stream can be a gigabyte of rows."""
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000)
    zeros = pa.record_batch({"x": pa.array(range(0), pa.int64())}).schema
    bomb = peer(zeros, lambda: iter([pa.record_batch({"x": pa.nulls(10_000_000, pa.int64()).fill_null(0)})]), options=pa.ipc.IpcWriteOptions(compression="zstd"))
    for name, arguments in (("export_handle_jsonld", {"maxRows": 1}), ("ingest_arrow_handle", {"uri": f"sqlite:///{tmp_path}/x.db", "table": "t", "maxRows": 1})):
        assert "more memory than the server allows" in server.refused(name, {"handleId": HANDED, **arguments}, meta=bomb.meta)
    fine = peer(zeros, lambda: iter([pa.record_batch({"x": pa.array([1, 2], pa.int64())})]), options=pa.ipc.IpcWriteOptions(compression="zstd"))
    assert '{"x":2}' in text_of(server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=fine.meta))  # nothing of it is left behind


def test_an_export_holds_no_more_than_a_result(start, peer):
    """Only the start of a table is exported. What its rows bring along that is not in the document can be large, and counts."""
    server = start("--max-result-bytes", 10_000_000)
    schema = pa.schema([("subject", pa.string()), ("predicate", pa.string()), ("object", pa.string()), ("photo", pa.binary())], metadata={"jsonld:layout": "rdf_quads"})
    sent = []

    def rows(photo):
        for n in range(200):
            sent.append(n)
            yield pa.record_batch([[f"https://a.example/{n}"], ["https://a.example/after"], [f"https://a.example/{n + 1}"], [photo]], schema=schema)

    exported = server.ok("export_handle_jsonld", {"handleId": HANDED, "maxRows": 200}, meta=peer(schema, lambda: rows(b"x" * 1_000_000)).meta)
    document = json.loads(text_of(exported))
    assert 5 <= len(document) <= 10 and len(sent) < 60, (len(document), len(sent))  # some more are on their way when the reading stops
    assert f"the first {len(document)} rows of the table, and the table has more (what is read of it is limited by --max-result-bytes)" in exported["content"][1]["text"]
    assert "The first row alone takes more memory" in server.refused("export_handle_jsonld", {"handleId": HANDED}, meta=peer(schema, lambda: rows(b"x" * 11_000_000)).meta)


def test_messages_without_rows_come_to_an_end(server, tmp_path, peer):
    empty = pa.record_batch({"x": pa.array([], pa.int64())})

    def for_ever():
        while True:
            yield empty

    for name, arguments in (("export_handle_jsonld", {}), ("ingest_arrow_handle", {"uri": f"sqlite:///{tmp_path}/x.db", "table": "t"})):
        assert "messages without rows" in server.refused(name, {"handleId": HANDED, **arguments}, meta=peer(empty.schema, for_ever).meta)
    # A table without rows is one, whatever number of batches it comes in.
    none = peer(empty.schema, lambda: iter([empty] * 5))
    assert text_of(server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=none.meta)).endswith("[]}")


def test_a_proxy_is_not_asked_for_this_machine(start, peer):
    """gRPC sends loopback addresses to http_proxy too, which would look for the other server on its own machine."""
    closed = "http://127.0.0.1:1"
    server = start(env={"http_proxy": closed, "https_proxy": closed, "grpc_proxy": closed, "no_proxy": "", "no_grpc_proxy": ""})
    table = pa.record_batch({"x": pa.array([1], pa.int64())})
    assert server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=peer(table.schema, lambda: iter([table])).meta)


def test_old_handles_make_room_for_a_scan(start, tmp_path):
    """What scans read and what handles hold comes from one budget. A full one is no reason to refuse the next scan."""
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 40_000_000)
    half = 380_000  # rows, in 9 MB once they are read. To know that there are more, the reader goes on after them
    pa.parquet.write_table(numbers(2 * half), tmp_path / "big.parquet", row_group_size=half)
    handles = [server.ok("scan_object_storage", {"uri": str(tmp_path / "big.parquet"), "maxRows": half})["structuredContent"]["handleId"] for _ in range(8)]
    assert server.ok("export_handle_jsonld", {"handleId": handles[-1], "maxRows": 1})
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": handles[0]})  # the oldest went first


def test_descriptors_are_left_for_everything_else(start):
    """A handle in shared memory keeps a descriptor. Without any left, no driver can be loaded and no file opened."""
    server = start("--inline-threshold", 0, descriptors=128)
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    made = [server.ok("query_database", {"uri": "sqlite://", "sql": f"select {n} as n"}, meta=offer) for n in range(150)]
    assert fetch(made[-1]["_meta"][EXT]).to_pylist() == [{"n": 149}]
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": made[0]["structuredContent"]["handleId"]})


def test_a_call_keeps_the_handle_it_names(server):
    """A call may wait for its turn. What happens to its handle after it was sent does not matter to it."""
    handle = server.ok("query_database", {"uri": "sqlite://", "sql": "select 7 as n"})["structuredContent"]["handleId"]
    slow = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000000) select count(*) as c from n"
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": slow}}) for _ in range(8)]
    export = server.post("tools/call", {"name": "export_handle_jsonld", "arguments": {"handleId": handle}})
    release = server.post("io.github.josaum/arrow/release", {"handleIds": [handle]})
    got = answers_to(server, [*calls, export, release])
    assert got[release]["released"] == 1 and '{"n":7}' in text_of(got[export])
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": handle})


def test_a_driver_that_prints(start, tmp_path):
    """Drivers are other people's code, and stdout belongs to the protocol. What they print goes to stderr."""
    library = next(iter(BINARY.parent.glob("libnoisy_driver.*")), None)
    if library is None:
        pytest.skip("cpp/build has no libnoisy_driver: it is built with the server")
    (tmp_path / "noisy.toml").write_text(f'manifest_version = 1\nname = "noisy"\nversion = "1.0.0"\n\n[Driver]\nentrypoint = "NoisyDriverInit"\nshared = "{library}"\n')
    server = start(env={"ADBC_DRIVER_PATH": str(tmp_path)})
    assert "this driver only prints" in server.refused("query_database", {"uri": "noisy://x", "sql": "select 1"})  # the first line there is
    assert server.result("ping", modern=False) == {} and "hello, stdout" in server.stderr()


def test_a_client_that_reads_slowly(start):
    """The pipe to it is full most of the time, and may have been set not to wait. Every line arrives whole all the same."""
    reading, writing = os.pipe()
    os.set_blocking(writing, False)
    server = start(stdout=writing)
    os.close(writing)
    for _ in range(200):
        server.post("tools/list")
    server.process.stdin.close()
    with os.fdopen(reading, "rb") as lines:
        assert [json.loads(line)["id"] for line in lines] == list(range(1, 201))
    assert server.process.wait(20) == 0


def test_a_client_that_has_stopped_reading(start):
    """Its signal is heard although an answer to it is stuck in the pipe."""
    reading, writing = os.pipe()
    server = start(stdout=writing)
    os.close(writing)
    for _ in range(40):
        server.post("tools/list")
    seen = []

    def full() -> bool:  # what waits in the pipe does not grow any more
        seen.append(fcntl.ioctl(reading, termios.FIONREAD, b"\0" * 4))
        return struct.unpack("i", seen[-1])[0] > 32_000 and seen[-20:] == [seen[-1]] * 20

    until(full)
    server.process.terminate()
    assert server.process.wait(20) == 0
    os.close(reading)


def test_many_claims_at_one_moment(start):
    server = start("--inline-threshold", 0)
    transport = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as n"}, meta={EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}})["_meta"][EXT]["transport"]
    token = bytes.fromhex(transport["transferToken"])
    waiting = []
    for _ in range(100):  # all of them connect before any of them says what it wants
        waiting.append(socket.socket(socket.AF_UNIX))
        waiting[-1].settimeout(30)
        waiting[-1].connect(transport["udsAncillaryPath"])
    answers = []
    for claim in waiting:
        claim.sendall(token)
    for claim in waiting:
        data, descriptors, _, _ = socket.recv_fds(claim, 1, 1)
        answers.append((data, len(descriptors)))
        for descriptor in descriptors:
            os.close(descriptor)
        claim.close()
    assert answers == [(b"\0", 1)] * 100


def test_a_lost_partition_ends_the_query(server, warehouse):
    """The other partitions are not read to their end first: nobody is going to use them."""
    source = warehouse(4)
    released = threading.Event()
    whole = source.do_get

    def do_get(context, ticket):
        if ticket.ticket == b"part-0":
            until(lambda: len(source.fetched) >= 1)
            raise flight.FlightServerError("this partition was lost")
        first = pa.record_batch({"part": pa.array([1], pa.int32()), "i": pa.array([1], pa.int64())})

        def slowly():
            source.fetched.append(ticket)
            yield first
            released.wait(60)
            yield first

        return flight.GeneratorStream(source.schema, slowly())

    source.do_get = do_get
    try:
        assert "this partition was lost" in server.refused("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": "select 1"}, timeout=30)
    finally:
        released.set()
        source.do_get = whole


def test_a_write_waits_for_a_reader(server, tmp_path):
    """SQLite locks the whole file. Calls run side by side, so they have to wait for each other for a moment."""
    db = tmp_path / "busy.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (a)")
        connection.execute("insert into t values (1)")
    reader = sqlite3.connect(db, isolation_level=None)
    reader.execute("begin")
    reader.execute("select * from t").fetchall()  # the lock of a reader is held from here on
    writes = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{db}", "sql": "insert into t values (2)"}})]
    server.silent(0.3)
    reader.execute("rollback")
    assert not answers_to(server, writes)[writes[0]].get("isError")
    assert reader.execute("select count(*) from t").fetchall() == [(2,)]
    reader.close()
