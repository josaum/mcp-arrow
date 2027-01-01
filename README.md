# MCP over Arrow IPC

MCP and Apache Arrow together, in TypeScript and in Python with a C++ core. Two ways to use it:

- **Out of band.** MCP stays ordinary JSON. Tools answer with a handle, and the rows wait in sealed shared memory or behind an Arrow Flight ticket. The model sees a summary, never the rows. See [docs/data-plane.md](docs/data-plane.md).
- **In band.** Every MCP message is an Arrow IPC stream, over stdio, sockets, HTTP or Flight, and tools read and return tables directly.

Plus an app that shows you the bytes.

Uses MCP 2026-07-28 (and the 2025 handshake for older peers), the official TypeScript SDK 2.6, and Apache Arrow JS 21.2.

MCP specifies JSON-RPC text on the wire. Carrying it as Arrow is an experiment, so both ends must use this transport.

## Run it

```bash
npm install
npm run dev            # the app
npm test               # codec, framing, inspector and full MCP sessions
npm run build          # one self-contained file: dist/index.html
```

```bash
npm run example:stdio  # client and server as two processes, Arrow over stdin/stdout
pip install pyarrow && python examples/read_capture.py   # read what the server sent, in Python
ARROW_LZ4=1 npm run example:stdio                        # the same, with compressed tables
```

```bash
npm run example:http                                     # Arrow and JSON over HTTP
python python/examples/flight_server.py                  # Arrow Flight, see python/README.md
PYTHON=python npm test                                   # also tests against the Python package
```

The Python package is in [`python/`](python/README.md).

[`cpp/`](cpp/README.md) has a server in C++ that puts databases and object storage behind the same handles: SQL through Arrow ADBC, Parquet, Arrow IPC and CSV from S3, Azure and disk, and writes into database tables. The model gets a summary with a few preview rows, and the rest of a large result stays in the server; a small one is in the answer whole. It opens only the sources it was started with (`--allow`); without any, only databases in memory. How it is put together, and why, is in [`cpp/ARCHITECTURE.md`](cpp/ARCHITECTURE.md).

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

With 50,000 embeddings (206 MB) on one Linux machine, the model sees 866 characters and the client maps the table in 0.6 ms. The wire format, the checks a reader makes, the limits and the measurements are in [docs/data-plane.md](docs/data-plane.md). `src/arrow/dataplane.ts` has the Node version.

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
| Arrow Flight | Python only | `new FlightClient(url)`: `session()`, `doGet`, `doPut`, `doExchange`, `getFlightInfo`, `listFlights`, `doAction` |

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
- **Speed:** fetching 10,000 sample orders and adding up one column took about 23 ms as JSON, 40 ms as Arrow turned back into rows, and 1.7 ms as columns (Node 22, one machine; the app measures yours). So Arrow without the column helpers is slower than JSON. At 100 rows JSON was fastest.
- **Compression:** `lz4` or `zstd`, for tables. Both are always readable. Sending `zstd` from Node needs `enableZstd()`; browsers can only send `lz4`.
- **Limits:** messages from other programs are bounded in wire size, in decompressed size, and in the size of the rows they turn into.
- **Upstream bugs worked around:** apache-arrow (JS) 21.2.0 writes the compressed length where the format requires the uncompressed length, and PyArrow rejects the result (`src/arrow/compression.ts`). Arrow C++ 27's list-view to list cast writes one offset too few, and PyArrow 27's `nbytes` ends the process at a union without rows that was read from a file or a stream (`python/src/mcp_arrow/codec.py`). `toNodeHandler` in the MCP SDK reads bodies as text, which destroys binary requests (`src/arrow/node.ts`).
