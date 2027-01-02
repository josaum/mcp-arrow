# mcp-arrow-dataplane

A Qwen Code extension that gives Qwen the [mcp-arrow](https://github.com/josaum/mcp-arrow)
data plane: **handles in the context, rows out of band.**

Qwen Code's built-in MCP client does not declare the `io.github.josaum/arrow`
extension, so this extension bundles a bridge MCP server (`arrow-bridge`)
that is the extension-capable client:

```
Qwen Code ── standard JSON MCP ── arrow-bridge ── data-plane MCP ── mcp-arrow server
                                     │  holds tables in-process
                                     └── fetch: Arrow Flight (macOS/Linux), shm-posix (Linux)
```

- Mirrored target tools `<target>__<tool>`: large results come back as a
  summary + local handle `ah_N`; the rows stay in the bridge.
- `arrow_tables / arrow_head / arrow_slice / arrow_schema / arrow_stats /
  arrow_export / arrow_release / arrow_extend / arrow_targets`: bounded
  inspection and disk export (IPC/JSON/CSV).
- Local handles in tool arguments are rewritten to the server's `hdl_…` ids;
  cross-server handle passing attaches the source envelope automatically
  (`DataClient`), so servers move bytes between themselves.
- Envelopes (socket paths, tokens, tickets) never reach the model.
- Leases auto-extend while a table is held; caps evict oldest with release.

## Requirements

- Node 22+, and an [mcp-arrow](https://github.com/josaum/mcp-arrow) checkout
  with `npm install` done (the bridge loads the MCP SDK, Apache Arrow and the
  data-plane library from the checkout so all module instances are shared).
- The checkout is found automatically: `MCP_ARROW_HOME` if set, else the repo
  this extension lives in (`integrations/qwen-code` → repo root), else
  `~/projects/mcp-arrow`.

## Install

From a checkout of this repository:

```bash
cd integrations/qwen-code
npm install --ignore-scripts        # tsx only; no lifecycle scripts
qwen extensions link "$PWD"
```

Or copy this directory to `~/.qwen/extensions/mcp-arrow-dataplane` and link
that path. Runs TypeScript directly via `tsx` (the same pattern mcp-arrow's
own examples use); there is no build step.

## Configure targets

Default target: the checkout's `examples/data-server.ts` (orders demo, stdio).
Override with `ARROW_TARGETS` (JSON, in the bridge process env, e.g. via
`env` in `settings.json`):

```json
[
  { "name": "orders", "command": "node",
    "args": ["--import", "tsx", "/Users/you/projects/mcp-arrow/examples/data-server.ts"],
    "cwd": "/Users/you/projects/mcp-arrow" },
  { "name": "vectors", "command": "python3",
    "args": ["/Users/you/projects/mcp-arrow/python/examples/data_server.py"],
    "env": { "TRANSPORTS": "flight-uds" } }
]
```

Other env: `MCP_ARROW_HOME`, `ARROW_FLIGHT_HOSTS` (default loopback),
`ARROW_MAX_FETCH_BYTES`, `ARROW_LOCAL_MAX_ENTRIES`, `ARROW_LOCAL_MAX_BYTES`,
`ARROW_INLINE_HANDLE_ROWS`. See [skills/arrow-dataplane/SKILL.md](skills/arrow-dataplane/SKILL.md).

## Platform notes

| | out-of-band fetch by the bridge | out-of-band production by the target |
|---|---|---|
| macOS (Node bridge) | Flight (uds/grpc) | Node servers: none (inline → bridge converts to local handles). Python servers: shm-posix/Flight. |
| Linux (Node bridge) | shm-posix, Flight | Node servers: shm-posix. Python/C++: shm + Flight. |

`shm-memfd` is never offered: Node cannot receive file descriptors.

## Measured

On macOS arm64 (Node 26, Python 3.12, pyarrow 27.0.0), bridge and servers as
separate processes on one machine — probe runs, not a benchmark suite:

| Case | Path | Result |
|---|---|---|
| 50,000 orders (Node demo server; inline on macOS) | inline → local handle | 1,031-character summary in context; IPC export of 1,414,434 bytes reads back 50,000 × 7 |
| 20,000 × 1024-float embeddings (Python server, `TRANSPORTS=flight-uds`) | handle → Flight fetch | 82,248,890 bytes held in the bridge; call + fetch 1.5 s wall; rerank on the handle moved no bytes through the bridge |

## Security posture

- Flight tickets are only followed to loopback hosts unless `ARROW_FLIGHT_HOSTS`
  names more; `*` disables the restriction (avoid).
- Envelope validation, digest checks and Arrow validation are the mcp-arrow
  library's (`checkEnvelope`, `fetchTable`).
- The bridge executes code from your mcp-arrow checkout (`MCP_ARROW_HOME`) —
  a user-owned, user-configured path.
- Tool slices are bounded (head ≤ 100 rows, slice ≤ 500); full data goes to
  disk via `arrow_export`, never into the context.
