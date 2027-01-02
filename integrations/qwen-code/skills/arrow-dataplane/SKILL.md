---
name: arrow-dataplane
description: Use when working with mcp-arrow servers through the arrow-bridge MCP server — large tables returned as handles (ah_N), arrow_* tools for bounded slices/schema/stats/export, passing handles between server tools, lease management. Triggers on arrow-bridge, local handle, ah_, arrow_tables, arrow_slice, arrow_export, data plane, out-of-band rows.
---

# mcp-arrow data plane via the arrow-bridge

The `arrow-bridge` MCP server (extension `mcp-arrow-dataplane`) is an
extension-capable client of mcp-arrow servers (`io.github.josaum/arrow`).
Large tables never enter the context: a tool call returns a summary and a
**local handle** `ah_N`; the rows live in the bridge process, fetched out of
band (Arrow Flight on macOS, Flight or shm-posix on Linux).

## Workflow

1. Call a mirrored tool: `<target>__<tool>` (e.g. `orders__orders`). Small
   results pass through unchanged; large ones return `localHandle` plus
   schema and a 3-row preview.
2. Inspect with bounded tools — never ask for the whole table:
   - `arrow_tables` — what the bridge holds (handle, rows, bytes, lease).
   - `arrow_schema {handle}` — columns and Arrow types.
   - A result with more than one large part has a handle for each: see
     `alsoHeld`. A column named under `asJson` has JSON text in its cells.
   - `arrow_head {handle, n<=100}` / `arrow_slice {handle, offset, limit<=500, columns?}`.
     An answer also has a byte limit: when it says `truncated`, go on from
     `nextOffset`, or name fewer `columns`.
   - `arrow_stats {handle, column?}` — nulls, min/max/mean/sum.
3. Move the data without the context: `arrow_export {handle, path, format}`
   writes Arrow IPC (default), JSON, or CSV. Give a path inside the export
   directory (a relative path is read from there); the answer has the
   absolute path. A file that exists is kept unless `overwrite: true`.
   Downstream programs (pyarrow, DuckDB, Sounio `arrow::lib`) read the file.
4. Pass handles to server tools that accept them (e.g. a rerank tool): give
   the local `ah_N`; the bridge rewrites it to the server's `hdl_…` id and,
   for cross-server calls, attaches the source envelope so the servers move
   the bytes between themselves. Only handles with `remoteLive: true` can be
   passed to server tools; local-only handles (server sent rows inline) work
   with `arrow_*` tools and export.
5. Release when done: `arrow_release {handle}` frees the bridge copy and the
   server lease. Leases auto-extend while held; `arrow_extend` sets a longer
   server TTL explicitly.

## Configuration (env of the bridge process)

- `MCP_ARROW_HOME` — mcp-arrow checkout (default `~/projects/mcp-arrow`);
  all MCP/Arrow library code loads from there.
- `ARROW_TARGETS` — JSON array of stdio targets
  `[{"name","command","args"?,"cwd"?,"env"?}]`; default is the checkout's
  `examples/data-server.ts` orders demo.
- `ARROW_FLIGHT_HOSTS` — comma-separated hosts Flight tickets may point to
  (default: loopback only; `*` allows any — avoid).
- `ARROW_MAX_FETCH_BYTES`, `ARROW_LOCAL_MAX_ENTRIES` (64),
  `ARROW_LOCAL_MAX_BYTES` (1 GiB), `ARROW_INLINE_HANDLE_ROWS` (50).
- `ARROW_ANSWER_MAX_BYTES` (65536) — the most that one answer of
  `arrow_head` or `arrow_slice` weighs.
- `ARROW_EXPORT_DIR` (default `~/mcp-arrow-exports`) — the only directory
  that `arrow_export` writes in.

## Limits and safety

- A long text that is not JSON is not held: it reaches the context as it came.
- Slices are capped by rows (head 100, slice 500) and by bytes to protect
  the context; export is the path for full data.
- `arrow_export` refuses a path outside its directory, and a path that leaves
  it through `..` or a link.
- Envelopes (socket paths, tokens, tickets) are stripped from everything the
  model sees; they stay inside the bridge.
- Flight locations are restricted to loopback unless configured; shared
  memory is digest-checked and Arrow-validated by the mcp-arrow library.
- On macOS a Node server cannot produce out-of-band handles (no shm, no
  Node Flight server): results arrive inline and the bridge converts them to
  local handles. True out-of-band production on macOS needs the Python
  server (`TRANSPORTS=flight-uds` or `flight-grpc`).
- Bridge caps evict oldest tables (with server release) when exceeded.
