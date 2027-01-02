# The data plane: handles in MCP, rows out of band

MCP messages stay ordinary JSON. A tool that produces a large table answers with a short description and a **handle**. The rows wait in shared memory or behind an Arrow Flight ticket, and only a program that wants them fetches them.

```mermaid
sequenceDiagram
    participant M as Model
    participant H as Host (MCP client)
    participant S as MCP server
    participant D as Data plane
    M->>H: call search(...)
    H->>S: tools/call, with what the host can fetch
    S->>D: store the table, start a lease
    S-->>H: summary + handle, and where the bytes are
    H-->>M: summary + handle only
    M->>H: call rerank(handle)
    H->>S: tools/call (handle)
    Note over S,D: same server: no bytes move
    H->>D: fetch, only if the host itself needs the rows
    H->>S: release(handle)
```

This solves three things that in-band results cannot:

- **The model's context.** 5,000 embeddings of 1,024 floats are 104 million characters as JSON. As a handle they are under 900.
- **Copies.** Sealed shared memory is mapped by the reader, not copied.
- **Size.** In-band messages are limited (64 MiB by default in this library). A handle has no such limit.

## Use it

**Python server**

```python
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult
from mcp_arrow import DataPlane

plane = DataPlane()
server = MCPServer("search", extensions=[plane])

@server.tool()
async def search(query: str, ctx: Context) -> CallToolResult:
    return plane.result(ctx, find(query))                 # Arrow, pandas, Polars, DuckDB, or a RecordBatchReader

@server.tool()
async def rerank(handle: str, keep: int, ctx: Context) -> CallToolResult:
    table = plane.table(ctx, handle)                       # already here: no bytes move
    return plane.result(ctx, best(table, keep))

server.run()                                               # any MCP transport
```

**Python client**

```python
from mcp import Client
from mcp_arrow import DataClient

arrow = DataClient()
async with Client(server, extensions=[arrow]) as client:
    found = await arrow.call_tool(client, "search", {"query": "..."})
    found.result              # what to show the model: a summary and a handle
    await found.table()       # the rows; mapped in place from sealed shared memory
    await arrow.release(client, found)
```

**TypeScript (Node)** has the same two classes in `src/arrow/dataplane.ts`: `new DataPlane()` in `extensions`, `plane.result(ctx, table)`, and `arrow.callTool(client, {...})` then `found.table()`.

Clients without the extension, and small results, get plain rows as before. Nothing else about the server changes.

`python/examples/data_client.py` runs a complete example.

## What travels where

A handle result has three parts, for three readers:

| Part | Reader | Holds |
|---|---|---|
| `content` | The model | A summary: rows, size, schema, the first rows, and the handle id |
| `structuredContent` | The model or the host | `handleId`, `rowCount`, `byteSize`, `columns`, `expiresAt`: see [The terms of a result](#the-terms-of-a-result) |
| `_meta["io.github.josaum/arrow"]` | The host program only | The envelope: where the bytes are and how to fetch them |

Socket paths, tokens and tickets appear only in the envelope, so they stay out of the model's context. The envelope's JSON Schema is [`schemas/transport-envelope.schema.json`](schemas/transport-envelope.schema.json).

The C++ server puts one more key into `_meta` for a client that shows MCP Apps, `io.github.josaum/arrow-preview`: the first rows, for the server's own page. It is no part of this format. [cpp/README.md](../cpp/README.md#a-result-as-a-table-in-the-chat) says what is in it.

An envelope for shared memory, as `python/examples/data_server.py` gave it for 50,000 embeddings. `schemaIpcBase64` is shortened here.

```json
{
  "version": "1.0.0",
  "handleId": "hdl_01MB9VSPF5TABMDWXPB6Z1YGPS",
  "format": { "ipcFraming": "file", "metadataVersion": "V5", "compression": "none", "schemaIpcBase64": "…" },
  "stats": { "numRows": 50000, "numBatches": 1, "totalBytes": 205639810 },
  "lease": { "issuedAt": "2027-01-02T00:11:38.988Z", "expiresAt": "2027-01-02T00:13:38.853Z", "releasePolicy": "explicit_or_ttl" },
  "integrity": { "algorithm": "sha256", "footerDigestHex": "a703a05a421399e54770f32c68ea06dec12ccf64600c0a027110f365b1d6de0b" },
  "transport": {
    "kind": "shm-memfd",
    "udsAncillaryPath": "/tmp/mcpa-wsh5355j/fd.sock",
    "transferToken": "d64ee3cce5564e6a604bb514c6c6b67b",
    "offsetBytes": 0, "lengthBytes": 205639810,
    "seals": ["F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW", "F_SEAL_SEAL"]
  }
}
```

The same table over Flight, from a server that was started with `TRANSPORTS=flight-grpc`. There is no digest: a Flight stream is checked batch by batch.

```json
{
  "version": "1.0.0",
  "handleId": "hdl_01MB9VTESG3A2A4KT97VQNJZ28",
  "format": { "ipcFraming": "stream", "metadataVersion": "V5", "compression": "none", "schemaIpcBase64": "…" },
  "stats": { "numRows": 50000, "numBatches": 1, "totalBytes": 205638890 },
  "lease": { "issuedAt": "2027-01-02T00:12:03.767Z", "expiresAt": "2027-01-02T00:14:03.760Z", "releasePolicy": "explicit_or_ttl" },
  "transport": {
    "kind": "flight",
    "descriptor": { "type": "PATH", "path": ["mcp-arrow", "hdl_01MB9VTESG3A2A4KT97VQNJZ28"] },
    "ordered": true,
    "endpoints": [{
      "ticketBase64": "aGRsXzAxTUI5VlRFU0czQTJBNEtUOTdWUU5KWjI4LjAuOWY3ZmExMjU1MmQ5ODU3YTkyODk5MTNlZWFkNzYzODUxOTI4MzYwOTVmZmI1N2RiZWVkYTI3OTk5OTM1NjMxOA==",
      "locations": ["grpc://127.0.0.1:40035"],
      "expirationTime": "2027-01-02T00:14:03.760Z"
    }]
  }
}
```

### The terms of a result

`structuredContent` describes the table in plain terms. The C++ server writes it as JSON-LD, with this document as the vocabulary of those terms, so this is where each of them is defined. Terms with a prefix (`dcat:`, `prov:`, `dcterms:`) belong to DCAT, PROV-O and Dublin Core, and [the server's README](../cpp/README.md#provenance) says how it uses them.

Every server of this repository writes these for a result with a handle. A tool may add terms of its own.

| Term | What it says |
|---|---|
| `handleId` | The handle: `hdl_` and a ULID. The model passes it to other tools |
| `rowCount` | How many rows the table has. The Python server says `-1` for a `RecordBatchReader`, which it has not read yet |
| `byteSize` | How many bytes the table takes where the server holds it. `-1` as for `rowCount` |
| `columns` | The columns in their order. Each has its `name`, its `arrowType` and `nullable`. `arrowType` is the Arrow type as the server's Arrow library writes it: `decimal128(3, 2)` from the Python and C++ servers, `Decimal[3e+2]` from the Node data plane. It is there to be read, and not for a program to parse |
| `expiresAt` | When the lease ends, unless it is extended |

The C++ server adds these to a result with a handle:

| Term | What it says |
|---|---|
| `truncated` | `true` if the result was cut, at `maxRows` or at what one result may take, so that the source has more rows |
| `rowsAffected` | How many rows the statement changed, where the database says so |
| `flightLocation` | Where any Arrow Flight client can fetch the rows, with the handle id as the ticket. Not there with `--private-tickets` |
| `rows` | The rows themselves, when they are in the message. They are data and not terms: a column of theirs is never read as one |

And it answers a load (`ingest_arrow_handle`) with these, on a node of the type `AdbcBindStreamIngest`:

| Term | What it says |
|---|---|
| `handleId` | The handle whose rows were written |
| `table`, `schema`, `catalog` | The table that was written to. The last two only if the call named them |
| `mode` | `create`, `append`, `replace` or `create_append`, as the call said |
| `rowsWritten` | How many rows were sent to the database |
| `rowsAffected` | How many rows the database says it changed, where it says so |
| `columns` | The columns that were written, as above |
| `truncated` | `true` if `maxRows` of the load left rows of the handle out |
| `sourceTruncated` | `true` if the handle itself was cut when it was made. Not there for a handle of another server |
| `transactional` | `true` if the write was one transaction |
| `staged` | `true` if the rows were written beside the table and took its place when they were complete. Not there otherwise |
| `connections` | Over how many connections the rows were written |
| `vendor` | What the database calls itself, where it says so |
| `sourceReleased` | `true` if the handle was released after the write |

### Saying what a client can fetch

The extension id is `io.github.josaum/arrow`. A client states what it can receive in two places:

- On each `tools/call`, in `params._meta["io.github.josaum/arrow"]`. This always works, including on stateless HTTP.
- In `capabilities.extensions["io.github.josaum/arrow"]`, for discovery. The Python and the C++ server also use it to answer calls that carry no offer.

```json
{ "version": "1.0.0", "transports": ["shm-memfd", "shm-posix", "flight-uds", "flight-grpc"],
  "compression": ["zstd", "lz4_frame", "none"], "inlineThresholdBytes": 32768, "hostId": "9f82c1a0b3d4e5f6" }
```

The server picks, per result, the first transport on its own list that the client accepts. Results under `inlineThresholdBytes` (the larger of the two sides' values) go inline. A server may send their envelope as well, for any transport that the client accepts, so that the handle can be passed to another server; a client that cannot fetch them still has the rows. `hostId` is a hash of the machine's name, boot and user; when the two sides differ, the server uses only `flight-grpc`, or sends rows if it has no such endpoint.

### Transports

| Transport | Where it works | How the client gets the bytes |
|---|---|---|
| `shm-memfd` | Same machine, Linux | Connect to `udsAncillaryPath`, send the 16 token bytes, receive one status byte (`0` is success) with the file descriptor attached (`SCM_RIGHTS`). Map it. The memory is an Arrow IPC file, sealed so that nobody can change it |
| `shm-posix` | Same machine, Linux and macOS | `shm_open(shmName)`, then read `lengthBytes`. The producer unlinks the name on release or expiry |
| `flight-uds` | Same machine | `DoGet(ticket)` on a `grpc+unix://` location |
| `flight-grpc` | Anywhere | `DoGet(ticket)` on a `grpc://` or `grpc+tls://` location |

These are the names that a client offers and a server chooses from. In an envelope, `transport.kind` is that name for shared memory, and `flight` for both Flight transports: the location of each endpoint says which of the two it is.

Flight tickets are signed by the server (HMAC-SHA256) and are good for as long as their handle is. A result can be split over several tickets, which a client fetches side by side. A `RecordBatchReader` is not read until a client fetches it, so the first batches arrive while later ones are still being produced, and a client that stops reading stops the producer.

### Leases

A handle lives for `defaultLeaseTtlMs`: two minutes unless configured, and three on the C++ server. Two requests manage it:

| Method | Params | Result |
|---|---|---|
| `io.github.josaum/arrow/release` | `{ "handleIds": [...], "reason": "consumed" }` | `{ "released": 1 }` |
| `io.github.josaum/arrow/extendLease` | `{ "handleId": "...", "ttlMs": 300000 }` | `{ "handleId": "...", "expiresAt": "..." }` |

Extending a handle that is gone fails with JSON-RPC error `-32602` and `data.reason` set to `handle_expired`. Expired handles are freed by the server without being asked. `consume_once` handles are freed after their first fetch (with `shm-posix`, on release or expiry, since a name cannot tell who opened it).

### Passing a handle to another server

When a tool on server B is called with a handle that server A issued, the host adds A's envelope to the call, in `params._meta["io.github.josaum/arrow-inputs"][handleId]`. Server B fetches straight from A's data plane. The rows never pass through the host. `DataClient.call_tool` does this by itself.

## What a consumer checks

Bytes from another program are not trusted. Before a table is handed to your code, this library has:

| Check | Applies to | Stops |
|---|---|---|
| Validated the envelope's shape, including the shared-memory name | All | Path tricks and malformed descriptors |
| Confirmed the seals `F_SEAL_WRITE`, `F_SEAL_SHRINK`, `F_SEAL_GROW` | `shm-memfd` | A producer changing or shrinking memory under the reader, which would crash it |
| Compared the size with `offsetBytes + lengthBytes` | Shared memory | Reads past the end |
| Copied the bytes before reading them | `shm-posix`, unless `trust_posix` | The same, where no seal exists |
| Compared the digest | Shared memory | Truncated or half-written data |
| Run Arrow's full validation, with a memory limit | All | Crafted offsets, and decompression bombs |
| Allowed the Flight location | Flight | A server sending the host to connect somewhere it should not. Only this machine is allowed unless you list more hosts |

The full validation is Arrow C++'s, in the Python package. In Node a malformed table can only fail to parse.

Limits to know:

- On macOS a hostile producer can still crash a reader of `shm-posix`, because that memory can only be mapped. Use it with servers you trust.
- A Flight stream is checked batch by batch; one compressed batch is bounded only by the gRPC message size.
- Handles are bearer references: any client of a server that knows a handle id can use it. Ids have 80 random bits.
- After a kill signal, the memory of `shm-memfd` is free again, and the directory of its socket (`mcpa-…`) stays in `$XDG_RUNTIME_DIR` or the temporary directory. `shm-posix` leaves a name in `/dev/shm`, which the next `DataPlane` of the same user removes on Linux.

## Measured

50,000 rows of a 1,024-float embedding (206 MB), server and client as two processes on one machine, MCP over JSON stdio. Linux on ARM, median of 5 runs; expect different numbers on yours.

| Transport | Tool call | Fetch | The model sees |
|---|---|---|---|
| `shm-memfd` | 63 ms | 0.6 ms | 866 characters |
| `shm-posix` (copied) | 60 ms | 59 ms | 866 characters |
| `flight-uds` | 1.4 ms | 102 ms | 866 characters |
| `flight-grpc` | 1.4 ms | 101 ms | 866 characters |

Shared memory pays one copy at call time, to place the table in the shared pages. Flight pays at fetch time. At 5,000 rows (21 MB) every transport finishes call and fetch in under 20 ms, against 3.1 seconds for the same rows as inline JSON.

## Platform support

| | `shm-memfd` | `shm-posix` | Flight |
|---|---|---|---|
| Python on Linux | Produce and fetch | Produce and fetch | Produce and fetch |
| Python on macOS | No | Produce and fetch | Produce and fetch |
| Python on Windows | No | No | Produce and fetch (TCP) |
| Node on Linux | No | Produce and fetch | Fetch |
| Node elsewhere | No | No | Fetch |
| C++ server on Linux ([`cpp/`](../cpp/README.md)) | Produce and fetch | No | Produce and fetch |

Node cannot receive file descriptors, and has no Flight server in this project. The Python rows are tested on each platform by the build workflow; Node and the C++ server are tested on Linux only.

## Notes on the design

Choices that may surprise:

- **Names.** The extension lives under `io.github.josaum/`, not `org.apache.arrow/`, which belongs to the Apache Arrow project.
- **Negotiation.** MCP 2026-07-28 has no `initialize` handshake, so the offer travels with each call and in `capabilities.extensions`.
- **Release is a request**, not a notification, so the client learns what was freed. Both MCP SDKs' extension APIs carry requests.
- **Error code.** `-32040` is in the range MCP reserves for itself, so an expired handle is `-32602` with a reason.
- **Digest.** SHA-256 only.
- **Alignment.** Buffers are 8-byte aligned, which is what Arrow's file writer provides. Its 64-byte option pads the head of each message, and aligns neither the bodies nor the buffers in them.
- **No `resource_link`** in results: clients would try to read it as an MCP resource.
