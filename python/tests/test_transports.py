"""Every transport, against every part of MCP."""

import contextlib
import json
import shutil
import socket
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import httpx2
import polars as pl
import pyarrow as pa
import pyarrow.flight as fl
import pytest
import uvicorn
from mcp import Client
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python/examples"), str(ROOT / "python/tests")]
from demo import COLUMN_TOOLS, create_server, make_orders, orders_frame  # noqa: E402
from everything import check_everything_in_mcp, create_everything  # noqa: E402
from test_mcp_arrow import check_everything, needs_node, pair, result  # noqa: E402

from mcp_arrow import ArrowMiddleware, ArrowTransport, arrow_http, call_tool_with_columns, columns_in, columns_out, rows_from_table  # noqa: E402
from mcp_arrow.codec import RowsAt, decode, encode, portable  # noqa: E402
from mcp_arrow.flight import FlightServer, flight_channel  # noqa: E402

pytestmark = pytest.mark.anyio
ERAS = pytest.mark.parametrize("mode", ["2026-07-28", "legacy"])


@pytest.fixture
def anyio_backend():
    return "asyncio"


@contextlib.contextmanager
def http_server(server, *, arrow=True, json_response=False, **options):
    app = server.streamable_http_app(json_response=json_response)
    if arrow:
        app = ArrowMiddleware(app, column_tools=COLUMN_TOOLS, **options)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    running = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", timeout_graceful_shutdown=1))
    thread = threading.Thread(target=running.run)
    thread.start()
    while not running.started:
        time.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        running.should_exit = True
        thread.join(10)
        assert not thread.is_alive()


@asynccontextmanager
async def client_for(transport, server, mode, **settings):
    if transport == "socket":
        async with pair(mode, server, settings=settings) as p:
            yield p.client
    elif transport == "flight":
        with FlightServer(server, column_tools=COLUMN_TOOLS) as flight:
            async with Client(ArrowTransport(flight_channel(f"grpc://127.0.0.1:{flight.port}")), mode=mode, **settings) as client:
                yield client
    else:
        with http_server(server) as url:
            async with Client(arrow_http(url), mode=mode, **settings) as client:
                yield client


@ERAS
@pytest.mark.parametrize("transport", ["socket", "http", "flight"])
async def test_every_mcp_feature(transport, mode):
    logs = []

    async def on_log(message):
        logs.append(message)

    async with client_for(transport, create_everything(), mode, logging_callback=on_log, log_level="info") as client:
        await check_everything_in_mcp(client, logs=logs, modern=mode != "legacy")


@ERAS
@pytest.mark.parametrize("transport", ["http", "flight"])
async def test_columns(transport, mode):
    async with client_for(transport, create_server(), mode) as client:
        await check_everything(client)


@pytest.mark.parametrize("json_response", [False, True])
async def test_http_really_sends_arrow(json_response):
    events = []
    with http_server(create_server(), json_response=json_response, compression="zstd") as url:
        async with Client(arrow_http(url, on_wire=events.append, compression="lz4")) as client:
            orders = await call_tool_with_columns(client, "query_orders", {"rows": 500}, key="orders")
            await call_tool_with_columns(client, "summarize_orders", tables={"orders": orders.table})
    assert (events[0].direction, events[0].carried) == ("sent", "json")  # nothing is known about the server yet
    assert {e.carried for e in events[1:]} == {"arrow"}
    assert [e.frame.layout for e in events if e.direction == "sent"][-1] == "table"


async def test_http_with_json_only_peers():
    events = []
    with http_server(create_server(), arrow=False) as url:  # an ordinary server
        async with Client(arrow_http(url, on_wire=events.append)) as client:
            await check_everything(client, native=False)
    assert {e.carried for e in events} == {"json"} and {e.direction for e in events} == {"sent", "received"}
    with http_server(create_server()) as url:  # an ordinary client
        async with Client(url) as client:
            await check_everything(client, native=False)


async def test_http_refuses_bad_requests():
    kind = {"content-type": "application/vnd.apache.arrow.stream", "accept": "application/json, text/event-stream"}
    call = encode({"jsonrpc": "2.0", "id": 1, "method": "ping"})
    with http_server(create_server(), max_frame_bytes=100_000) as url:
        async with httpx2.AsyncClient() as http:
            for body in (b"{}", b"", call[:-4], call + call, bytes(200)):
                reply = await http.post(url, headers=kind, content=body)
                assert (reply.status_code, reply.json()["error"]["code"]) == (400, -32700)
            assert (await http.post(url, headers=kind, content=bytes(200_000))).status_code == 413


@pytest.fixture
def flight():
    with FlightServer(create_server(), column_tools=COLUMN_TOOLS, compression="lz4") as server:
        with fl.connect(f"grpc://127.0.0.1:{server.port}") as client:
            yield client


def command(tool, **more):
    return fl.FlightDescriptor.for_command(json.dumps({"tool": tool, **more}))


def test_plain_flight_client(flight):
    listed = {json.loads(f.descriptor.command)["tool"]: f.schema.metadata for f in flight.list_flights()}
    assert set(listed) == {"query_orders", "summarize_orders", "top_orders"}
    assert listed["query_orders"][b"description"] == b"Returns sample orders as a table"

    info = flight.get_flight_info(command("query_orders", arguments={"rows": 5000}))
    assert info.total_records == 5000
    orders = flight.do_get(info.endpoints[0].ticket).read_all()
    assert rows_from_table(orders) == make_orders(5000)
    direct = flight.do_get(fl.Ticket(json.dumps({"tool": "query_orders", "arguments": {"rows": 10}}))).read_all()
    assert rows_from_table(direct) == make_orders(10)
    assert json.loads(direct.schema.metadata[b"mcp.result"])["content"][0]["text"] == "10 sample orders"

    writer, reader = flight.do_put(command("summarize_orders"), orders.schema)
    writer.write_table(orders, max_chunksize=700)
    writer.done_writing()
    assert json.loads(reader.read().to_pybytes())["content"][0]["text"] == "5000 orders across 5 regions"
    writer.close()

    writer, reader = flight.do_exchange(command("top_orders", arguments={"limit": 3}))
    with writer:
        writer.begin(orders.schema)
        writer.write_table(orders)
        writer.done_writing()
        top = reader.read_all()
    best = sorted(make_orders(5000), key=lambda o: (-o["quantity"] * o["unit_price"], o["order_id"]))[:3]
    assert top["order_id"].to_pylist() == [o["order_id"] for o in best]

    [tools] = flight.do_action(("tools/list", b""))
    assert len(json.loads(tools.body.to_pybytes())["tools"]) == 3
    assert len(flight.list_actions()) > 5


def test_flight_takes_and_returns_unions_without_rows():
    server = MCPServer("odd")

    @server.tool()
    async def same(rows: list[dict], ctx: Context) -> CallToolResult:
        return columns_out(ctx, columns_in(ctx, "rows", rows, {}), key="rows")

    nothing = pa.UnionArray.from_sparse(pa.array([], pa.int8()), [pa.array([], pa.int64()), pa.array([], pa.string())])
    table = pa.table({"events": pa.ListArray.from_arrays(pa.array([0, 0, 0], pa.int32()), nothing)})
    with FlightServer(server, column_tools=["same"]) as served, fl.connect(f"grpc://127.0.0.1:{served.port}") as client:
        writer, reader = client.do_exchange(command("same"))
        with writer:
            writer.begin(table.schema)
            writer.write_table(table)
            writer.done_writing()
            assert reader.read_all().to_pylist() == [{"events": []}] * 2


def test_plain_flight_errors(flight):
    wrong = pa.table({"region": ["a"]})
    writer, reader = flight.do_exchange(command("summarize_orders"))
    writer.begin(wrong.schema)
    writer.write_table(wrong)
    writer.done_writing()
    with pytest.raises(fl.FlightServerError, match='Column "quantity" is missing'):
        reader.read_all()
    for ticket, text in [("nonsense", "Expected a command"), ("kept:x", "expired"), ('{"tool":"nope"}', "nope"), ('{"tool":"query_orders","arguments":{"rows":3},"key":"x"}', 'no rows under "x"')]:
        with pytest.raises(fl.FlightServerError, match=text):
            flight.do_get(fl.Ticket(ticket)).read_all()
    with pytest.raises(fl.FlightServerError, match="-32601"):
        list(flight.do_action(("no/such", b"{}")))


def test_flight_reaches_tools_without_tables():
    with FlightServer(create_everything()) as server, fl.connect(f"grpc://127.0.0.1:{server.port}") as client:
        table = client.do_get(fl.Ticket('{"tool": "steps", "arguments": {"n": 1}}')).read_all()
        assert table["text"].to_pylist() == ["done"]
        [read] = client.do_action(("resources/read", b'{"uri": "demo://note"}'))
        assert json.loads(read.body.to_pybytes())["contents"][0]["text"] == "a note — ação"
        start = time.monotonic()
        with pytest.raises(fl.FlightTimedOutError):
            client.do_get(fl.Ticket('{"tool": "wait"}'), fl.FlightCallOptions(timeout=0.3)).read_all()
        assert time.monotonic() - start < 3


def test_flight_from_many_threads(flight):
    failed = []

    def work(n):
        try:
            got = flight.do_get(fl.Ticket(json.dumps({"tool": "query_orders", "arguments": {"rows": n}}))).read_all()
            assert got.num_rows == n
        except BaseException as error:
            failed.append(error)

    threads = [threading.Thread(target=work, args=(n,)) for n in range(1, 40)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(20)
    assert not failed


async def test_flight_session_ends_with_the_client():
    with FlightServer(create_server(), column_tools=COLUMN_TOOLS) as server:
        for _ in range(3):
            async with Client(ArrowTransport(flight_channel(f"grpc://127.0.0.1:{server.port}"))) as client:
                await client.call_tool("query_orders", {"rows": 2})
        start = time.monotonic()
    assert time.monotonic() - start < 5


def every_type() -> pa.Table:
    """One column of every Arrow type."""
    import datetime as dt
    from decimal import Decimal as D

    n = 3
    ints = {str(t): pa.array([1, None, 100], t) for t in (pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64())}
    floats = {str(t): pa.array([0.5, None, float("inf")], t) for t in (pa.float16(), pa.float32(), pa.float64())}
    text = {str(t): pa.array(["a longer piece of text", None, ""], t) for t in (pa.string(), pa.large_string(), pa.string_view())}
    raw = {str(t): pa.array([b"\x00\xff" * 9, None, b""], t) for t in (pa.binary(), pa.large_binary(), pa.binary_view())}
    decimals = {str(t): pa.array([D("-0.05"), None, D("123.40")], t) for t in (pa.decimal32(7, 2), pa.decimal64(12, 2), pa.decimal128(20, 2), pa.decimal256(50, 2))}
    whole = {"negative scale": pa.array([D("1200"), None, D("0")], pa.decimal128(5, -2))}
    when = {str(t): pa.array([-1, None, 1_700_000_000], t) for t in [pa.timestamp(u, z) for u in ("s", "ms", "us", "ns") for z in (None, "UTC")] + [pa.duration(u) for u in ("s", "ms", "us", "ns")]}
    clock = {str(t): pa.array([1, None, 2], t) for t in (pa.time32("s"), pa.time32("ms"), pa.time64("us"), pa.time64("ns"))}
    days = {str(t): pa.array([dt.date(1969, 12, 31), None, dt.date(2026, 12, 31)], t) for t in (pa.date32(), pa.date64())}
    lists = {str(t): pa.array([[1, None], None, []], t) for t in (pa.list_(pa.int32()), pa.large_list(pa.int32()), pa.list_view(pa.int32()), pa.large_list_view(pa.int32()))}
    return pa.table({
        **ints, **floats, **text, **raw, **decimals, **whole, **when, **clock, **days, **lists,
        "null": pa.nulls(n), "bool": pa.array([True, None, False]), "fixed binary": pa.array([b"ab", None, b"cd"], pa.binary(2)),
        "fixed list": pa.array([[1, 2], None, [3, 4]], pa.list_(pa.int64(), 2)),
        "struct": pa.array([{"x": 1, "y": {"z": "q"}}, None, {"x": None, "y": None}]),
        "map": pa.array([[("k", 1), ("l", None)], None, []], pa.map_(pa.string(), pa.int32())),
        "dictionary": pa.array(["p", None, "p"]).dictionary_encode(),
        "dense union": pa.UnionArray.from_dense(pa.array([0, 1, 0], pa.int8()), pa.array([0, 0, 1], pa.int32()), [pa.array([5, 6]), pa.array(["u"])]),
        "sparse union": pa.UnionArray.from_sparse(pa.array([0, 1, 0], pa.int8()), [pa.array([5, 6, 7]), pa.array(["u", "v", "w"])]),
        "interval": pa.array([(1, -2, 3_000_000_000_000), None, (0, 0, -1)], pa.month_day_nano_interval()),
        "run ends": pa.RunEndEncodedArray.from_arrays(pa.array([2, 3], pa.int32()), pa.array(["r", None])),
        "uuid": pa.array([b"0123456789abcdef", None, bytes(16)], pa.uuid()),
        "list of dictionary": pa.array([["a", "a"], None, ["b"]], pa.list_(pa.dictionary(pa.int32(), pa.string()))),
    })


@pytest.mark.parametrize("compression", [None, "lz4", "zstd"])
def test_every_arrow_type_survives(compression):
    table = every_type()
    table = pa.concat_tables([table, table.slice(1)])
    got = decode(encode(result({}), table, RowsAt("result", "rows"), compression=compression)).table
    assert got.schema == table.schema and got.to_pylist() == table.to_pylist()
    rows = rows_from_table(table)
    assert len(rows) == 5 and rows[3:] == rows[1:3]
    json.dumps(rows, allow_nan=False)
    assert rows_from_table(portable(table)) == rows
    assert rows[0]["negative scale"] == "1200" and rows[0]["decimal32(7, 2)"] == "-0.05" and rows[2]["interval"] == [0, 0, -1]


@needs_node
@pytest.mark.parametrize("compression", [None, "lz4", "zstd"])
def test_typescript_agrees_on_every_type(compression):
    from test_mcp_arrow import typescript

    table = every_type()
    frame = encode(result({}), portable(table), RowsAt("result", "rows"), compression=compression)
    theirs, ours = typescript(frame)[0][0]["result"]["structuredContent"]["rows"], rows_from_table(table)
    assert {k: [r[k] for r in theirs] for k in ours[0] if [r[k] for r in theirs] != [r[k] for r in ours]} == {}


@needs_node
@ERAS
async def test_typescript_http_server(mode):
    import subprocess

    with subprocess.Popen(["node", "--import", "tsx", "examples/http-server.ts"], cwd=ROOT, stdout=subprocess.PIPE) as process:
        try:
            assert b"3001" in process.stdout.readline()
            async with Client(arrow_http("http://127.0.0.1:3001/mcp"), mode=mode) as client:
                await check_everything(client)
        finally:
            process.terminate()
