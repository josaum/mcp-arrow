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
  The summary keeps what the target said beside its rows, up to 2000
  characters, so a remark such as "this table was cut" is not lost. A table
  that came with a handle is held even when it is empty.
- Nothing of a large result is lost. Each list of more than 50 rows, and each
  value of more than 2048 bytes, gets a local handle of its own: the answer is
  about the one with the most rows and names the others under `alsoHeld`. The
  rest of the result stays in the answer, with `isError` and pictures. Where
  the target and the bridge use one name, the target's value is in
  `fromTarget`. Rows that are JSON in the text and nowhere else are held too.
- Rows that came as JSON read back as they were sent. A column whose values
  are not of one plain type is held as JSON text, cell by cell, and named
  under `asJson`. A field that a row does not have is null.
- Of two columns with one name the second is renamed, `id_2`, and the answer
  says so.
- `arrow_stats` adds 64-bit integers and decimals up exactly, and writes what
  a double cannot hold as text. It counts NaN apart, and gives times their
  unit.
- What a target writes to its error output goes to the bridge's own, under
  the target's name.
- `arrow_tables / arrow_head / arrow_slice / arrow_schema / arrow_stats /
  arrow_export / arrow_release / arrow_extend / arrow_targets`: bounded
  inspection and disk export (IPC/JSON/CSV).
- `arrow_head` and `arrow_slice` are bounded by rows (100 and 500) and by
  bytes: one answer has at most `ARROW_ANSWER_MAX_BYTES` (65536). When rows
  were left out the answer says `truncated` and `nextOffset`. One row that is
  too wide is an error that says to name fewer columns or to export.
- `arrow_export` writes only inside `ARROW_EXPORT_DIR` (default
  `~/mcp-arrow-exports`), and keeps a file that is there unless the call says
  `overwrite: true`. See [Security posture](#security-posture).
- An export is written beside its place and moved there when it is whole. One
  that fails leaves the old file, and no part of a new one.
- The bridge ends when its input ends or on SIGTERM/SIGINT, releases the
  leases it holds and ends its targets, also one that no longer listens. A
  call that the client cancels is cancelled at the target.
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
`ARROW_INLINE_HANDLE_ROWS`, `ARROW_ANSWER_MAX_BYTES`, `ARROW_EXPORT_DIR`. See
[skills/arrow-dataplane/SKILL.md](skills/arrow-dataplane/SKILL.md).

## Platform notes

| | out-of-band fetch by the bridge | out-of-band production by the target |
|---|---|---|
| macOS (Node bridge) | Flight (uds/grpc) | Node servers: none (inline → bridge converts to local handles). Python servers: shm-posix/Flight. |
| Linux (Node bridge) | shm-posix, Flight | Node servers: shm-posix. Python/C++: shm + Flight. |

`shm-memfd` is never offered: Node cannot receive file descriptors.

## Measured

On macOS arm64 (Node 26, Python 3.12, pyarrow 27.0.0), at commit `e884175`,
bridge and servers as separate processes on one machine — probe runs, not a
benchmark suite:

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
- Tool slices are bounded by rows (head ≤ 100, slice ≤ 500) and by bytes
  (`ARROW_ANSWER_MAX_BYTES`); full data goes to disk via `arrow_export`, never
  into the context.
- `arrow_export` takes its path from the model and its content from the data
  source, so it is kept to one directory, `ARROW_EXPORT_DIR`. A path outside
  it is refused, also one that leaves it through `..` or a symbolic link, and
  an existing file is replaced only with `overwrite: true`. Point the variable
  at a directory whose files may be replaced by a model.

- The model is told the name, the state and the tools of a target, and not its
  command line, which can have a password in it. Why a fetch failed is in the
  log of the bridge only.

## Limits

- A long text that is not JSON goes on to the model as it came: the bridge
  cannot tell rows in it from prose.
- The MCP SDK takes a field named `__proto__` out of structured content, so the
  bridge never sees it there. In JSON that came as text it is held, under
  `otherValues`.
- CSV and JSON have times in whole milliseconds, as `arrow_head` has. Arrow IPC
  keeps them exact.
- A target that has ended is not started again. Its tables stay readable.

## Tested

`test/qwen-bridge.test.ts` starts the bridge with the orders demo as its target
and drives it over stdio as Qwen Code does: handles, the two bounds, where
export may write, and the end of input. A second target, `test/qwen-target.ts`,
gives the answers that the demo does not: rows under another key, a remark
after the rows, integers beyond a double, lists that are no flat table, a
target that dies or hangs. CI runs it with the TypeScript tests,
and `tsc` checks `src/server.ts`. Qwen Code itself is not part of the test, and
an empty table that comes with a handle was tried by hand against
`arrow_mcp_server` only: the two servers in this test send such a table
inline.
