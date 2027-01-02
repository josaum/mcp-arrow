# MCP over Apache Arrow

[![Build and test](https://github.com/josaum/mcp-arrow/actions/workflows/build.yml/badge.svg)](https://github.com/josaum/mcp-arrow/actions/workflows/build.yml)
[![Deploy to GitHub Pages](https://github.com/josaum/mcp-arrow/actions/workflows/pages.yml/badge.svg)](https://github.com/josaum/mcp-arrow/actions/workflows/pages.yml)
[![Live Demo](https://img.shields.io/badge/demo-live%20on%20GitHub%20Pages-0b4f8a?logo=githubpages&logoColor=white)](https://josaum.github.io/mcp-arrow/)
[![MCP](https://img.shields.io/badge/MCP-2026--07--28%20%7C%202025-10131a)](https://modelcontextprotocol.io/)
[![Apache Arrow](https://img.shields.io/badge/Apache%20Arrow-27%20%7C%20JS%2021-c1121f?logo=apache&logoColor=white)](https://arrow.apache.org/)
[![TypeScript](https://img.shields.io/badge/TypeScript-Node%2022%2B%20%7C%20Browser-3178c6?logo=typescript&logoColor=white)](#use-the-transport)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776ab?logo=python&logoColor=white)](python/README.md)
[![C++23](https://img.shields.io/badge/C%2B%2B-23%20ADBC%20Server-00599c?logo=cplusplus&logoColor=white)](cpp/README.md)

**Model Context Protocol (MCP) and Apache Arrow together — in TypeScript, Python (with a C++20 core), and a standalone C++23 ADBC/object-storage server.**

A table that a tool returns as JSON passes through the model's context: 5,000 embeddings of 1,024 floats are 104 million characters. Answered with a summary and a handle they are under 900, and the rows wait where a program can fetch them.

| You want to | Go to |
|---|---|
| See it work without installing anything | The [live demo](https://josaum.github.io/mcp-arrow/), and its [wire inspector](https://josaum.github.io/mcp-arrow/#demo) |
| Give a model your databases and files | [cpp/README.md](cpp/README.md): one C++ server for Linux, built from source |
| Ask about a whole code base in SQL, from any MCP client | [integrations/leio-code/README.md](integrations/leio-code/README.md) |
| Use the data plane with Qwen Code | [integrations/qwen-code/README.md](integrations/qwen-code/README.md) |
| Answer with handles from your own MCP server | [docs/data-plane.md](docs/data-plane.md), and [python/README.md](python/README.md) for the Python package |
| Carry MCP messages themselves as Arrow | [Use the transport](#use-the-transport) in TypeScript, [python/README.md](python/README.md) in Python |
| Read the wire format of handles | [docs/data-plane.md](docs/data-plane.md) |
| Change the code | [AGENTS.md](AGENTS.md): how each package is set up and tested, and which document says what. [CONTRIBUTING.md](CONTRIBUTING.md): branches, merging and releases. For the server, [cpp/ARCHITECTURE.md](cpp/ARCHITECTURE.md) |
| See what changed for those who use it | [CHANGELOG.md](CHANGELOG.md) |
| Report a security problem | [SECURITY.md](SECURITY.md) |

Two ways to use it:

- **Out of band (Data Plane).** MCP stays ordinary JSON. Tools answer with a compact summary and a **handle**; the rows wait in sealed shared memory (`shm-memfd`, `shm-posix`) or behind an Arrow Flight ticket (`flight-uds`, `flight-grpc`). With a client that has the extension, the model sees a summary and the first rows, and the table stays out of its context. Other clients, and small results, get the rows in the message. See [docs/data-plane.md](docs/data-plane.md).
- **In band (Arrow IPC Transport).** Every MCP message is an Arrow IPC stream, over stdio, sockets, browser `MessagePort`, HTTP, or Arrow Flight, and tools read and return columnar tables directly.

Plus an interactive web app hosted on [GitHub Pages](https://josaum.github.io/mcp-arrow/) that runs a real MCP client and server in your browser, lets you dissect every Arrow IPC byte, and benchmarks Arrow vs JSON on your own device.

Uses MCP **2026-07-28** (and the **2025** handshake for older peers), the official TypeScript SDK **2**, Apache Arrow JS **21**, and Apache Arrow C++ **27**.

> **Note:** MCP specifies JSON-RPC text on the wire. Out-of-band handles keep standard JSON MCP; carrying MCP messages themselves as Arrow IPC is an experiment, so both ends must use this transport.

**How to get it.** Start `leio-sql` in one line with `uvx`, install the Python package from git or a checkout (`pip install ./python`, or a prebuilt wheel from GitHub Releases or "Build and test"), clone for the private TypeScript package (`npm install`) and Qwen Code bridge, or build the C++ server from source on Linux. See [Install and quick start](#install-and-quick-start).

## Components

| Where | Stack | What it provides | Docs |
|---|---|---|---|
| `package.json`, `src/`, `test/`, `examples/`, `index.html`: the TypeScript package is the top of the repository | TypeScript · Node 22+ & Browser | The library in `src/arrow/`: Arrow IPC codec, LZ4/Zstd, `ArrowTransport`, HTTP negotiation, Flight client and Node `DataPlane`. The page that GitHub Pages serves in the rest of `src/`, with the interactive wire inspector. It is not published to npm | [Below](#use-the-transport) |
| `python/` | Python 3.11+ · C++20 core (PyArrow 27) | The package `mcp-arrow`, imported as `mcp_arrow`: `DataPlane`, `DataClient`, `FlightServer`, ASGI HTTP middleware, `columns_in`/`columns_out` for Arrow, Polars, pandas, and DuckDB | [python/README.md](python/README.md) |
| `cpp/` | C++23 · Linux (`arrow_mcp_server`) | Single-binary MCP server putting ADBC SQL databases (PostgreSQL, DuckDB, SQLite, MySQL, MSSQL, Databricks, Flight SQL) and S3/Azure/local Parquet, IPC & CSV behind Arrow handles. MCP clients see it under the name `arrow-mcp-hyperplane` | [cpp/README.md](cpp/README.md), [cpp/ARCHITECTURE.md](cpp/ARCHITECTURE.md), [cpp/TOOLS.md](cpp/TOOLS.md) |
| `integrations/leio-code/` | Python | SQL over what leio-code knows of a repository: its symbols, call graph and documentation | [integrations/leio-code/README.md](integrations/leio-code/README.md) |
| `integrations/qwen-code/` | TypeScript · Qwen Code extension | Data-plane bridge (`arrow-bridge`) that keeps large results out of Qwen Code's context as local handles | [integrations/qwen-code/README.md](integrations/qwen-code/README.md) |
| `docs/` | Specification & JSON Schema | Wire format, security checks, lease lifecycle, and measurements for out-of-band handles. Specs of work that takes more than one pull request, and the faults of other projects that the code works around | [docs/data-plane.md](docs/data-plane.md), [docs/specs/](docs/specs/), [docs/upstream/](docs/upstream/) |
| `.github/workflows/` | GitHub Actions | `build.yml` builds and tests all three for every pull request and for each commit of `main`, and `release.yml` makes the draft of a release from a tag. `pages.yml` puts the page online from `main` | |

The tests of one package start the examples of another, and the `$id` of the JSON Schema is its address in this repository on `main`. So these paths, and the name of the branch, do not move.

## Live demo

Visit **[josaum.github.io/mcp-arrow](https://josaum.github.io/mcp-arrow/)** to try the working in-browser demo without installing anything:

- Runs a live MCP **2026-07-28** (or **2025**) client and server in the page over `MessagePort` using real Apache Arrow IPC bytes
- Toggle **LZ4 table compression**, trigger streaming **progress notifications**, and respond to live **elicitation forms**
- Inspect every message's FlatBuffers metadata, null bitmaps, offsets, values, Arrow table, and equivalent JSON-RPC
- Benchmark Arrow vs JSON vs LZ4 vs gzip from 1 to 10,000 rows directly on your device, or paste your own JSON rows to test the columnar planner

## Install and quick start

### Codebase SQL in one line (`leio-sql`)

Requires [uv](https://docs.astral.sh/uv/) and a C++ compiler (no clone needed):

```bash
claude mcp add leio-sql -- uvx --from "mcp-arrow[leio] @ git+https://github.com/josaum/mcp-arrow#subdirectory=python" leio-sql
```

See [integrations/leio-code/README.md](integrations/leio-code/README.md#set-up) for other MCP clients, `LEIO_REPO`, prebuilding with `leio-sql --where`, and Lean 4 tables.

### Python package (`mcp-arrow`)

Needs Python 3.11+ (and a C++20 compiler when building from source; prebuilt wheels are attached to GitHub Releases and runs of "Build and test"):

```bash
pip install "mcp-arrow @ git+https://github.com/josaum/mcp-arrow#subdirectory=python"         # or "mcp-arrow[leio] @ ..."
```

From a clone:

```bash
pip install ./python                       # or pip install "./python[dev]" for examples and tests
python python/examples/data_client.py      # out-of-band handles example
python python/examples/flight_server.py    # Arrow Flight server
```

See [python/README.md](python/README.md#install) for details.

### TypeScript / Node package and live wire inspector

Needs Node 22+. The TypeScript package is private (not on npm), so run it from a clone:

```bash
git clone https://github.com/josaum/mcp-arrow.git && cd mcp-arrow
npm install
npm run dev            # landing page + live wire inspector
npm test               # codec, framing, inspector and full MCP sessions
npm run build          # one self-contained file: dist/index.html
```

```bash
npm run example:stdio                                    # client and server as two processes, Arrow over stdin/stdout
pip install pyarrow && python examples/read_capture.py   # read what the server sent, in Python
ARROW_LZ4=1 npm run example:stdio                        # the same, with compressed tables
npm run example:http                                     # Arrow and JSON over HTTP
PYTHON=python npm test                                   # also tests against the Python package
```

### Qwen Code data-plane bridge (`integrations/qwen-code`)

Requires Node 22+ and root `npm install` completed first (the bridge loads the MCP SDK and Arrow from the checkout root):

```bash
# From the mcp-arrow checkout root
npm install
cd integrations/qwen-code
npm install --ignore-scripts
qwen extensions link "$PWD"
```

See [integrations/qwen-code/README.md](integrations/qwen-code/README.md#install) for configuring `ARROW_TARGETS`.

### C++23 ADBC and object-storage server (`arrow_mcp_server`)

Linux only, built from source against Apache Arrow C++ 27 and ADBC 25:

```bash
cmake -S cpp -B cpp/build -G Ninja
cmake --build cpp/build
```

See [cpp/README.md](cpp/README.md#build) for system packages and ADBC drivers (`dbc`), and [Connect a client](cpp/README.md#connect-a-client) for MCP client configuration with `--allow` and `--memory-limit`.

## Handles: large tables without large messages

```python
plane = DataPlane()
server = MCPServer("search", extensions=[plane])

@server.tool()
async def search(query: str, ctx: Context) -> CallToolResult:
    return plane.result(ctx, find(query))      # a summary and a handle; rows for clients without the extension
```

```python
arrow = DataClient()
async with Client(server, extensions=[arrow]) as client:
    found = await arrow.call_tool(client, "search", {"query": "..."})
    table = await found.table()                # mapped in place from sealed shared memory, or fetched over Flight
```

With 50,000 embeddings (206 MB) on one Linux machine, the model sees **866 characters** and the client maps the table in **0.6 ms**:

| Transport | Tool call | Fetch | The model sees |
|---|---|---|---|
| `shm-memfd` | 63 ms | 0.6 ms | 866 characters |
| `shm-posix` (copied) | 60 ms | 59 ms | 866 characters |
| `flight-uds` | 1.4 ms | 102 ms | 866 characters |
| `flight-grpc` | 1.4 ms | 101 ms | 866 characters |

The wire format, the checks a reader makes, the limits, platform support, and full measurements are in [docs/data-plane.md](docs/data-plane.md). `src/arrow/dataplane.ts` has the Node version.

### C++23 ADBC & Object Storage Server (`cpp/`)

[`cpp/`](cpp/README.md) provides `arrow_mcp_server`, a standalone C++23 MCP server that puts databases and object storage behind the same handles:

- **SQL via Arrow ADBC** — PostgreSQL, DuckDB, SQLite, MySQL, MSSQL, Databricks, and Flight SQL
- **Object storage & local files** — Parquet, Arrow IPC files and streams (`.arrows`), and CSV from `s3://`, `abfss://`, and local disk
- **One question across all of them** — `query_handles` runs SQL over the results of earlier calls, whatever sources they came from
- **Handle ingestion & JSON-LD** — write handles back into database tables (`ingest_arrow_handle`) or export JSON-LD 1.1 (`export_handle_jsonld`)
- **Interactive table view in MCP Apps** — hosts that support MCP Apps show query, scan, and `query_handles` results directly in the chat; see [cpp/README.md](cpp/README.md#a-result-as-a-table-in-the-chat)
- **Explicit sandboxing & one memory budget** — opens only sources listed with `--allow` (without any, only in-memory databases) and keeps handles, scans, shared memory and DuckDB within `--memory-limit` (`--max-held-bytes` / `--max-result-bytes`). The memory of drivers written in Go, such as Flight SQL, is not counted

See [`cpp/README.md`](cpp/README.md) to build and configure it, and [`cpp/ARCHITECTURE.md`](cpp/ARCHITECTURE.md) for how it is designed and tested.

## Use the transport

```ts
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { ArrowTransport } from './src/arrow/transport';
import { streamChannel } from './src/arrow/node';

serveStdio(createMyServer, {
  transport: new ArrowTransport(streamChannel(process.stdin, process.stdout), { compression: 'lz4' }),
});
```

`ArrowTransport` works over any `ByteChannel`:

| Transport | Server | Client |
|---|---|---|
| Node streams and sockets | `streamChannel(in, out)` | `streamChannel(in, out)` |
| Browser `MessagePort` | `portChannel(port)` | `portChannel(port)` |
| Streamable HTTP | `arrowHandler(createMcpHandler(…))`, or `arrowNodeHandler(…)` for Node | `arrowHttpTransport(url)` |
| Arrow Flight | Python only (`FlightServer`) | `new FlightClient(url)`: `session()`, `doGet`, `doPut`, `doExchange`, `getFlightInfo`, `listFlights`, `doAction` |

HTTP uses content negotiation (`application/vnd.apache.arrow.stream`). JSON-only clients and servers keep working. The first request to a server goes out as JSON, and Arrow follows once the server has answered in it.

## MCP coverage

Tested on every transport, in the 2026-07-28 and 2025 protocols: tools, resources, templates, prompts, completion, progress, logging, cancellation, errors, subscriptions, and questions to the client (forms, links, sampling, roots). Background tasks are tested in TypeScript. Legacy HTTP is served statelessly by the SDK, so servers cannot ask questions there. Resuming a broken 2025 HTTP stream works for JSON only.

## Tools that read and return columns

Handlers normally get and return plain rows. These helpers pass Arrow tables straight through instead.

```ts
import { columnsIn, columnsOut, callToolWithColumns } from './src/arrow/columns';

// Server: read a table argument, return a table
server.registerTool('discount', { inputSchema }, async (args, ctx) => {
  const orders = columnsIn(ctx, 'orders', args.orders, { unit_price: 'number' });
  return columnsOut(ctx, applyDiscount(orders), { key: 'orders', content: [{ type: 'text', text: 'Done' }] });
});
// Name the tools that use columnsIn. All others keep getting rows.
new ArrowTransport(channel, { columnTools: ['discount'] });

// Client: send a table, get a table
const { table, native } = await callToolWithColumns(client, { name: 'discount' }, {
  input: { key: 'orders', table: myTable },
  key: 'orders',
  expect: { unit_price: 'number' },
});
```

- **Fallback:** if either side cannot use Arrow, the same code sends rows. `native` tells you which happened.
- **Checks:** the SDK's input and output schemas see an empty list where the columns are, so they do not check them, and a schema that needs at least one row will fail. Name every column you use in `columnsIn` and `expect`. They check that the column exists and holds the right kind of value, not ranges or nulls.
- **Types:** 64-bit integers, timestamps and several batches survive as columns. Python handles every Arrow type. JavaScript's Arrow library cannot read run-end encoded or list-view columns, so Python converts those before sending. In the row fallback, integers too large for JSON become strings and timestamps become milliseconds.
- **Asking for it:** the client sets `mcp-arrow/columns` in the request's `_meta`. Nothing changes for clients that do not.

## Wire format

One JSON-RPC message is one complete Arrow IPC stream. The end-of-stream marker separates messages.

| Layout | Used for | Contents |
|---|---|---|
| `control` | Everything else | One row: `kind`, `id`, `method`, `body` (JSON text) |
| `table` | Results whose `structuredContent` is, or directly contains, an array of flat uniform records, and any table passed by the helpers above | The rows as native columns. The rest of the message is in schema metadata: `mcp.envelope`, `mcp.rows_key`, and `mcp.rows_in` for helper tables |

Columns are Int32, Float64, Bool, Dictionary (repetitive text) or Utf8View (other text). Rows that would lose anything, such as nested values, uneven keys or mixed types, stay in the `control` layout.

## Good to know

- **In-band limit:** a message may be 64 MiB unless you raise `maxFrameBytes` / `max_frame_bytes`. Larger tables belong on the data plane.
- **Size:** small messages are larger in Arrow, because each one carries its schema. With the sample orders table, Arrow becomes smaller at about 23 rows. Gzip removes most of the difference.
- **Speed:** fetching 10,000 sample orders and adding up one column took about 23 ms as JSON, 40 ms as Arrow turned back into rows, and 1.7 ms as columns (Node 22, one machine; the [live demo](https://josaum.github.io/mcp-arrow/#benchmarks) measures yours). So Arrow without the column helpers is slower than JSON. At 100 rows JSON was fastest.
- **Compression:** `lz4` or `zstd`, for tables. Both are always readable. Sending `zstd` from Node needs `enableZstd()`; browsers can only send `lz4`.
- **Limits:** messages from other programs are bounded in wire size, in decompressed size, and in the size of the rows they turn into.
- **Upstream bugs worked around:** apache-arrow (JS) 21.2.0 writes the compressed length where the format requires the uncompressed length, and PyArrow rejects the result (`src/arrow/compression.ts`). Arrow C++ 27's list-view to list cast writes one offset too few, and PyArrow 27's `nbytes` ends the process at a union without rows that was read from a file or a stream (`python/src/mcp_arrow/codec.py`). `toNodeHandler` in the MCP SDK reads bodies as text, which destroys binary requests (`src/arrow/node.ts`). [docs/upstream/](docs/upstream/) has the reports that are drafted for the other projects, and says what holds each workaround.

## License

[Apache License 2.0](LICENSE), as Apache Arrow itself.
