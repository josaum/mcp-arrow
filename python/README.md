# mcp-arrow

MCP messages carried as Apache Arrow, and tools that read and return tables. The wire format is written in C++ against Arrow's own C++ library. It works with the TypeScript package in this repository, over stdio, sockets, HTTP and Arrow Flight.

## Install

```bash
pip install .            # from this folder; needs a C++20 compiler
pip install ".[dev]"     # with what the examples and the tests need as well
python -m pytest tests   # the tests; those that start the TypeScript package are skipped until `npm install` was run at the top
```

The tests import the installed package and not this folder, here and in the other two packages: run `pip install ".[dev]"` again after any change under `src/`.

Or install a ready-made wheel. The "Build and test" workflow attaches them to each run, for Linux, macOS and Windows.

Needs Python 3.11 or later and `pyarrow` 27. The compiled part links to the Arrow library inside pyarrow, so each new pyarrow major version needs a new wheel.

## Handles: rows out of band

`DataPlane` and `DataClient` keep MCP in ordinary JSON and move tables through sealed shared memory or Arrow Flight tickets. The model sees a short summary and a handle. See [docs/data-plane.md](../docs/data-plane.md), and run `examples/data_client.py`.

```python
plane = DataPlane()
server = MCPServer("search", extensions=[plane])

@server.tool()
async def search(query: str, ctx: Context) -> CallToolResult:
    return plane.result(ctx, find(query))

@server.tool()
async def rerank(handle: str, keep: int, ctx: Context) -> CallToolResult:
    return plane.result(ctx, best(plane.table(ctx, handle), keep))
```

## Tools that take and return tables

```python
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult
from mcp_arrow import columns_in, columns_out, serve_stdio
import polars as pl

server = MCPServer("sales")

@server.tool()
async def discount(orders: list[dict], ctx: Context) -> CallToolResult:
    table = columns_in(ctx, "orders", orders, {"unit_price": "number"})
    result = pl.from_arrow(table).with_columns(pl.col("unit_price") * 0.9)
    return columns_out(ctx, result, key="orders")   # Arrow, pandas, Polars or DuckDB data

serve_stdio(server, column_tools=["discount"])      # name every tool that uses columns_in
```

```python
from mcp import Client
from mcp_arrow import ArrowTransport, call_tool_with_columns, process_channel

async with Client(ArrowTransport(process_channel(["python", "server.py"]))) as client:
    reply = await call_tool_with_columns(client, "discount", tables={"orders": df}, key="orders", expect={"unit_price": "number"})
    reply.table.to_pandas()
```

The SDK's schemas do not check columns. `columns_in` and `expect` do: they check that each column you name exists and holds the right kind of value, not ranges or nulls.

## Transports

| | Server | Client |
|---|---|---|
| stdio | `serve_stdio(server)` | `ArrowTransport(process_channel([...]))` |
| Any anyio byte stream | `serve(server, ArrowTransport(stream))` | `ArrowTransport(stream)` |
| Streamable HTTP | `ArrowMiddleware(server.streamable_http_app())` | `arrow_http("https://…/mcp")` |
| Arrow Flight | `FlightServer(server, "grpc://0.0.0.0:8815").serve()` | `ArrowTransport(flight_channel("grpc://host:8815"))` |

`FlightServer` and `flight_channel` are in `mcp_arrow.flight`; the others are in `mcp_arrow`.

All take `compression` (`"lz4"` or `"zstd"`), `column_tools`, `on_wire`, `portable`, `max_frame_bytes` and `max_memory`.

HTTP negotiates: an ordinary JSON client or server on the other end still works, and gets JSON.

## Flight without MCP

Any Flight client can use the tools as datasets. Commands are JSON:

```python
import pyarrow.flight as fl
client = fl.connect("grpc://localhost:8815")
orders = client.do_get(fl.Ticket('{"tool": "query_orders", "arguments": {"rows": 100}}')).read_all()
```

| Call | What it does |
|---|---|
| `GetFlightInfo`, then `DoGet` | Runs a tool, keeps the result for a minute, and streams it |
| `DoGet` with a command | Runs a tool and streams its table |
| `DoPut` | Streams a table into a tool. The reply comes back as metadata |
| `DoExchange` | Streams a table in and the result table out |
| `DoExchange` with command `mcp` | A full MCP session |
| `ListFlights` | The tools, with descriptions and schemas |
| `DoAction` | Any other MCP request: the action is the method, the body its params |

Tables are collected before a tool runs, so results do not stream row by row. The server has no sign-in by default. Before exposing it, set `tls_certificates` and `auth_handler` or `middleware` through `flight={...}`.

## License

[Apache License 2.0](LICENSE).
