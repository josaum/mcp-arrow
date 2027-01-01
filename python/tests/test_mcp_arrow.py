import contextlib
import datetime as dt
import decimal
import gc
import json
import math
import os
import shutil
import socket
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from mcp import Client
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python/examples"))
from demo import COLUMN_TOOLS, create_server, make_orders, orders_frame  # noqa: E402

from mcp_arrow import ArrowTransport, call_tool_with_columns, columns_out, process_channel, rows_from_table, to_table  # noqa: E402
from mcp_arrow.channels import serve  # noqa: E402
from mcp_arrow.codec import RowsAt, decode, encode  # noqa: E402
from mcp_arrow._core import FrameReader  # noqa: E402

pytestmark = pytest.mark.anyio
needs_node = pytest.mark.skipif(not (shutil.which("node") and (ROOT / "node_modules/tsx").exists()), reason="run npm install first")
ERAS = pytest.mark.parametrize("mode", ["2026-07-28", "legacy"])


@pytest.fixture
def anyio_backend():
    return "asyncio"


def result(content):
    return {"jsonrpc": "2.0", "id": 1, "result": {"content": [], "structuredContent": content}}


MESSAGES = {
    "numeric id": ({"jsonrpc": "2.0", "id": 1, "method": "ping"}, "control"),
    "string id": ({"jsonrpc": "2.0", "id": "1", "method": "tools/list", "params": {}}, "control"),
    "notification": ({"jsonrpc": "2.0", "method": "notifications/x"}, "control"),
    "null id": ({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "ação 🏹"}}, "control"),
    "orders": (result({"source": "s", "orders": make_orders(300)}), "table"),
    "bare list": (result([{"a": 1}, {"a": 2}]), "table"),
    "nulls": (result({"rows": [{"a": None, "b": None, "c": True}, {"a": 1.5, "b": None, "c": None}]}), "table"),
    "big ints": (result({"rows": [{"a": 2**31 - 1, "b": 2**31, "c": 2**53 - 1}, {"a": -(2**31), "b": 0, "c": None}]}), "table"),
    "int and float": (result({"rows": [{"a": 1}, {"a": 2.5}]}), "table"),
    "text": (result({"rows": [{"a": ""}, {"a": "日本 🏹\0"}]}), "table"),
    "bool is not int": (result({"rows": [{"a": 1}, {"a": True}]}), "control"),
    "beyond safe ints": (result({"rows": [{"a": 2**60}]}), "control"),
    "empty": (result({"rows": []}), "control"),
    "nested": (result({"rows": [{"a": {"b": 1}}]}), "control"),
    "uneven": (result({"rows": [{"a": 1}, {}]}), "control"),
}
CASES = pytest.mark.parametrize("message,layout", MESSAGES.values(), ids=MESSAGES)


@CASES
@pytest.mark.parametrize("compression", [None, "lz4"])
def test_round_trip(message, layout, compression):
    frame = decode(encode(message, compression=compression))
    assert frame.with_rows() == message
    assert frame.layout == layout


@pytest.mark.parametrize("size", [1, 7, 1000, 10**9])
def test_frames_split_anywhere(size):
    messages = [m for m, _ in MESSAGES.values()]
    wire = b"".join(map(encode, messages))
    reader = FrameReader()
    got = [f for i in range(0, len(wire), size) for f in reader.push(wire[i : i + size])]
    assert [decode(f).with_rows() for f in got] == messages
    assert reader.pending_bytes == 0


def test_corrupt_input_raises_value_error():
    good = encode(result({"rows": make_orders(50)}))
    with pytest.raises(ValueError, match="continuation"):
        FrameReader().push(b'{"jsonrpc":"2.0"}')
    with pytest.raises(ValueError, match="limit"):
        FrameReader(1000).push(good)
    for i in range(0, len(good), 3):  # a flipped byte may still decode, but must never escape as another kind of error
        bad = bytearray(good)
        bad[i] ^= 0xFF
        try:
            for frame in FrameReader().push(bytes(bad)):
                decode(frame).with_rows()
        except (ValueError, pa.ArrowException, OSError, KeyError, UnicodeDecodeError):
            pass


def test_decompression_bomb_is_refused():
    bomb = encode(result({}), pa.table({"zeros": pa.repeat(0.0, 25_000_000)}), RowsAt("result", "rows"), compression="lz4")
    assert len(bomb) < 2_000_000
    with pytest.raises(ValueError, match="more memory than allowed"):
        decode(bomb, max_memory=50_000_000)
    assert decode(bomb).table.num_rows == 25_000_000


def test_tiny_messages_cannot_claim_endless_rows():
    for column in (pa.nulls(2 * 10**9), pa.RunEndEncodedArray.from_arrays(pa.array([2 * 10**9], pa.int64()), pa.array([1]))):
        data = encode(result({}), pa.table({"a": column}), RowsAt("result", "rows"))
        assert len(data) < 2000
        with pytest.raises(ValueError, match="once turned into rows"):
            decode(data).with_rows()
    huge = pa.Array.from_buffers(pa.decimal128(5, 2**31 - 2), 1, [None, pa.py_buffer(bytes(16))])
    with pytest.raises(ValueError, match="scale"):
        decode(encode(result({}), pa.table({"a": huge}), RowsAt("result", "rows"))).with_rows()


def test_tables_outlive_their_bytes():
    table = decode(bytearray(encode(result({"rows": make_orders(100)}), compression="lz4"))).table
    column = table["unit_price"]
    del table
    gc.collect()
    assert column.to_pylist() == [o["unit_price"] for o in make_orders(100)]


def test_no_leaks():
    def work():
        for message, _ in MESSAGES.values():
            decode(encode(message, compression="lz4")).with_rows()
        rows_from_table(wide_table())
        for bad in (b"junk----", encode(result({"rows": make_orders(20)}))[:-9] + b"x"):
            with contextlib.suppress(ValueError):
                FrameReader().push(bad)

    for _ in range(600):
        work()
    gc.collect()
    objects, arrow = sys.getallocatedblocks(), pa.total_allocated_bytes()
    for _ in range(200):
        work()
    gc.collect()
    assert sys.getallocatedblocks() - objects < 500
    assert pa.total_allocated_bytes() == arrow


def wide_table() -> pa.Table:
    when = dt.datetime(2026, 12, 31, 5, 8, 0, 123456)
    prices = pa.array([decimal.Decimal("-0.05"), None, decimal.Decimal("99999.99")], pa.decimal128(7, 2))
    moments = pa.array([-1, 1_700_000_000_000_001, None], pa.timestamp("us", "UTC"))
    stay = pa.StructArray.from_arrays([prices, pa.array([[-1, None], [], None], pa.list_(pa.timestamp("us")))], ["price", "days"], mask=pa.array([False, False, True]))
    # A value of a union does not say which of its types it has.
    either = pa.UnionArray.from_dense(pa.array([0, 1, 0, 2], pa.int8()), pa.array([0, 1, 2, 0], pa.int32()), [prices, moments, pa.array([2**60])], ["price", "moment", "count"])
    both = pa.UnionArray.from_sparse(pa.array([1, 0, 0], pa.int8()), [prices, moments], ["price", "moment"])
    return pa.table({
        "big": pa.array([2**60, None, -5]),
        "u64": pa.array([2**63, 1, None], pa.uint64()),
        "small": pa.array([1, 2, 3], pa.int8()),
        "f32": pa.array([0.5, math.nan, None], pa.float32()),
        "money": pa.array([decimal.Decimal("-12.30"), decimal.Decimal("0.05"), None], pa.decimal128(12, 2)),
        "at": pa.array([when, None, dt.datetime(1969, 12, 31, 23, 59, 59, 999500)], pa.timestamp("us")),
        "at_ns": pa.array([1, -1, None], pa.timestamp("ns", "America/Sao_Paulo")),
        "day": pa.array([dt.date(2026, 12, 31), dt.date(1969, 12, 31), None]),
        "raw": pa.array([b"\x00\xff", b"", None]),
        "tags": pa.array([["a", "b"], [], None], pa.list_(pa.string())),
        "point": pa.array([{"x": 1, "y": "é"}, None, {"x": None, "y": ""}]),
        "large": pa.array(["a", None, "b"], pa.large_string()),
        "category": pa.array(["x", None, "x"]).dictionary_encode(),
        "prices": pa.ListArray.from_arrays(pa.array([0, 2, 2, 3], pa.int32()), prices),
        "moments": pa.FixedSizeListArray.from_arrays(moments, 1),
        "stay": stay,
        "stays": pa.LargeListArray.from_arrays(pa.array([0, 1, 1, 3], pa.int64()), stay),
        "by price": pa.MapArray.from_arrays(pa.array([0, 1, 1, 2], pa.int32()), prices.drop_null(), moments.slice(0, 2)),
        "by flag": pa.array([[(True, 1), (False, 2)], None, []], pa.map_(pa.bool_(), pa.int64())),
        "by size": pa.array([[(1.0, 1), (0.5, 2), (-0.0, 3)], [(1e16, 4), (123456789012345.0, 5), (1e-5, 6), (1e-4, 7)], [(math.inf, 8), (5e-324, 9), (1.7976931348623157e308, 10)]],
                            pa.map_(pa.float64(), pa.int64())),
        "by weight": pa.array([[(1.5, 1), (16777216.0, 2)], None, [(0.1, 3)]], pa.map_(pa.float32(), pa.int64())),
        "either": either.slice(1),
        "both": both,
        "eithers": pa.ListArray.from_arrays(pa.array([0, 3, 3, 4], pa.int32()), either),
        "in both": pa.StructArray.from_arrays([both, prices], ["value", "price"], mask=pa.array([False, True, False])),
        "by either": pa.MapArray.from_arrays(pa.array([0, 2, 2, 3], pa.int32()), pa.array([0.5, 1.0, 2.0]), both),
        "pairs": pa.FixedSizeListArray.from_arrays(pa.concat_arrays([both, both]), 2),
        # Arrow for JavaScript hands out a time as a double, rounded: the last nanosecond of a day would be the next day.
        "at_last": pa.array([1798761599_999_999_999, -1, None], pa.timestamp("ns", "UTC")),
        "at_far": pa.array([dt.datetime(9999, 12, 31, 23, 59, 59, 999999), dt.datetime(1600, 1, 1, 0, 0, 0, 999), None], pa.timestamp("us")),
        "at_end": pa.array([2**63 - 1, -(2**63), 0], pa.timestamp("ms")),
        "days": pa.array([2**31 - 1, -(2**31), None], pa.date32()),
        "day_ms": pa.array([2**62, -1, None], pa.date64()),
        "times": pa.array([[1798761599_999_999_999, None], [], None], pa.list_(pa.timestamp("ns"))),
        "wide codes": pa.DictionaryArray.from_arrays(pa.array([1, None, 0], pa.int64()), pa.array(["x", "y"])),
        "coded": pa.StructArray.from_arrays([pa.DictionaryArray.from_arrays(pa.array([2, None, 0], pa.int8()), prices)], ["price"]),
        "nothing": pa.nulls(3),
    })


def typescript(wire: bytes) -> tuple[list, list[bytes]]:
    run = subprocess.run(["node", "--import", "tsx", "test/reencode.ts"], cwd=ROOT, input=wire, capture_output=True)
    assert run.returncode == 0, run.stderr.decode()
    line, _, rest = run.stdout.partition(b"\n")
    return json.loads(line), FrameReader().push(rest)


@needs_node
def test_typescript_reads_and_rewrites_every_message():
    messages = [m for m, _ in MESSAGES.values() if m is not MESSAGES["beyond safe ints"][0]]
    wire = b"".join(encode(m, compression="lz4" if i % 2 else None) for i, m in enumerate(messages))
    read, frames = typescript(wire)
    assert read == messages
    assert [decode(f).with_rows() for f in frames] == messages


@needs_node
@pytest.mark.parametrize("compression", [None, "lz4"])
def test_both_languages_make_the_same_rows(compression):
    for table in (pa.concat_tables([wide_table(), wide_table().slice(1)]), wide_table().slice(0, 0)):
        frame = encode(result({}), table, RowsAt("result", "rows"), compression=compression)
        assert typescript(frame)[0][0]["result"]["structuredContent"]["rows"] == rows_from_table(table)


def test_takes_pandas_polars_and_duckdb():
    want = make_orders(100)
    assert rows_from_table(to_table(orders_frame(100))) == want
    assert rows_from_table(to_table(pl.DataFrame(want).to_pandas())) == want
    frame = pd.DataFrame({"a": [1, 2]}, index=[5, 9])
    assert to_table(frame).column_names == ["a"]
    with duckdb.connect() as db:
        assert rows_from_table(to_table(db.sql("SELECT 1 AS a, 'x' AS b"))) == [{"a": 1, "b": "x"}]
    with pytest.raises(TypeError):
        to_table([1, 2])


class Pair:
    """A client and a server in this process, joined by a socket."""

    def __init__(self, near, far, client):
        self.near, self.far, self.client = near, far, client

    def idle(self):
        for t in (self.near, self.far):
            assert (t.bridge.incoming, t.bridge.outgoing, t.bridge._refs) == ({}, {}, {})


@asynccontextmanager
async def pair(mode, server=None, column_tools=COLUMN_TOOLS, settings=None):
    a, b = socket.socketpair()
    near = ArrowTransport(await anyio.abc.SocketStream.from_socket(a))
    far = ArrowTransport(await anyio.abc.SocketStream.from_socket(b), column_tools=column_tools)
    with anyio.fail_after(30):  # the server must stop by itself when the client goes
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(serve, server or create_server(), far)
            async with Client(near, mode=mode, **(settings or {})) as client:
                yield Pair(near, far, client)


async def check_everything(client, native=True):
    orders = await call_tool_with_columns(client, "query_orders", {"rows": 700}, key="orders", expect={"region": "string"})
    assert orders.native is native
    assert rows_from_table(orders.table) == make_orders(700)
    by_table = await call_tool_with_columns(client, "summarize_orders", tables={"orders": orders.table}, key="regions")
    by_rows = await client.call_tool("summarize_orders", {"orders": make_orders(700)})
    assert rows_from_table(by_table.table) == by_rows.structured_content["regions"]
    assert by_table.result.content[0].text == "700 orders across 5 regions"
    plain = await client.call_tool("query_orders", {"rows": 30})
    assert plain.structured_content["orders"] == make_orders(30)
    sent_only = await call_tool_with_columns(client, "summarize_orders", tables={"orders": orders.table})
    assert len(sent_only.result.structured_content["regions"]) == 5


@ERAS
async def test_session(mode):
    async with pair(mode) as p:
        client = p.client
        await check_everything(client)
        top = await call_tool_with_columns(client, "top_orders", {"limit": 3}, tables={"orders": orders_frame(500)}, key="orders")
        best = sorted(make_orders(500), key=lambda o: (-o["quantity"] * o["unit_price"], o["order_id"]))[:3]
        assert top.table["order_id"].to_pylist() == [o["order_id"] for o in best]
        bad = await call_tool_with_columns(client, "summarize_orders", tables={"orders": pa.table({"region": ["a"]})})
        assert bad.result.is_error and 'Column "quantity" is missing' in bad.result.content[0].text
        with pytest.raises(ValueError, match="should hold string"):
            await call_tool_with_columns(client, "query_orders", {"rows": 5}, key="orders", expect={"quantity": "string"})
        p.idle()


async def test_tools_not_listed_get_rows():
    async with pair("2026-07-28", column_tools=()) as p:
        client = p.client
        r = await call_tool_with_columns(client, "summarize_orders", tables={"orders": orders_frame(40)})
        assert r.result.content[0].text == "40 orders across 5 regions"
        p.idle()


@ERAS
async def test_concurrent_and_abandoned_calls(mode):
    server = MCPServer("slow")

    @server.tool()
    async def table(n: int, delay: float, ctx: Context) -> CallToolResult:
        await anyio.sleep(delay)
        return columns_out(ctx, pa.table({"n": [n] * n}), key="rows")

    async with pair(mode, server) as p:
        client = p.client
        got = {}

        async def one(n):
            got[n] = (await call_tool_with_columns(client, "table", {"n": n, "delay": 0.05 / n}, key="rows")).table

        async with anyio.create_task_group() as tasks:
            for n in range(1, 20):
                tasks.start_soon(one, n)
        assert all(t["n"].to_pylist() == [n] * n for n, t in got.items()) and len(got) == 19
        with anyio.move_on_after(0.05):
            await call_tool_with_columns(client, "table", {"n": 1, "delay": 0.3}, key="rows")
        await anyio.sleep(0.4)
        await one(2)
        p.idle()


@ERAS
async def test_python_server_as_a_process(mode):
    command = [sys.executable, str(ROOT / "python/examples/server.py")]
    async with Client(ArrowTransport(process_channel(command, env={"ARROW_LZ4": "1"})), mode=mode) as client:
        await check_everything(client)


@needs_node
@ERAS
async def test_typescript_server(mode):
    command = [shutil.which("node"), "--import", "tsx", "examples/stdio-server.ts"]
    async with Client(ArrowTransport(process_channel(command, cwd=ROOT, env={"ARROW_LZ4": "1"}), compression="lz4"), mode=mode) as client:
        await check_everything(client)


async def test_stray_output_does_not_break_the_stream():
    code = (
        "import os,subprocess,sys\nfrom mcp.server.mcpserver import MCPServer\nfrom mcp_arrow import serve_stdio\ns=MCPServer('noisy')\n"
        "@s.tool()\ndef shout()->str:\n    print('stray', flush=True); os.write(1,b'raw'); subprocess.run([sys.executable,'-c','print(1)']); return 'ok'\n"
        "serve_stdio(s)"
    )
    async with Client(ArrowTransport(process_channel([sys.executable, "-c", code]))) as client:
        assert (await client.call_tool("shout")).content[0].text == "ok"


async def test_plain_transport_falls_back_to_rows():
    async with Client(create_server()) as client:
        await check_everything(client, native=False)
        forged = {"mcp-arrow/columns": {"result": True, "via": "guess"}}
        assert len((await client.call_tool("query_orders", {"rows": 5}, meta=forged)).structured_content["orders"]) == 5
