# leio-code data plane

Serve a [leio-code](https://github.com/josaum/leio-code)-indexed repository's
code graph and knowledge wiki over the mcp-arrow data plane: **large
code-intelligence answers leave the model context as a summary + handle**, the
rows stay out of band.

This is a real workload for the data plane, not a demo: a indexed repo carries
hundreds of thousands of symbols and tens of thousands of wiki sections. A
`Symbols` query that matches 5,000 rows would flood a chat context inline; here
it returns a handle and the client fetches the Arrow table out of band (Arrow
Flight on macOS, Flight or shm-posix on Linux) and reads bounded slices.

## What it serves

| Tool | Source | Notes |
|---|---|---|
| `symbols` | `.leio-code/search.arrow` | name/kind/language/path filters; memory-mapped, loaded once |
| `articles` | `.leio-code/exports/knowledge-v1/articles.arrow` | compiled wiki sections; topic/text filters |
| `triples` | `.leio-code/exports/knowledge-v1/formal.nq` | formal wiki graph (subject/predicate/object) |
| `graph` | `leio-code graph … --json` | callers/callees/importers/symbols-in/dead-code |
| `sparql` | `leio-code knowledge sparql … --json` | bindings over the formal graph |
| `explain` | `leio-code knowledge explain … --json` | SPARQL-grounded answer with the FCA lattice trail (functors, coherence, reasoning); refuses when unbound |

Everything is a real on-disk export or a live CLI query — no sample or curated
data. The code-graph N-Quads export (`graph.nq`) can be GB-scale, so `graph`
goes through the leio-code CLI (which has a query cache) and tabulates only the
answer; the raw graph is never loaded into the server process.

## Requirements

- A repo indexed by leio-code: `leio-code status` (or `leio-code index`) and
  `leio-code knowledge compile` must have produced `.leio-code/search.arrow`
  and `.leio-code/exports/knowledge-v1/{articles.arrow,formal.nq}`.
- The `leio-code` binary (`LEIO_BIN`, default `~/.cargo/bin/leio-code`; some
  installs use `~/.local/bin/leio-code`).
- Python 3.11–3.14 with the `mcp_arrow` package (from this repo's `python/`,
  `pip install ./python`), the MCP Python SDK (`mcp.server.mcpserver`,
  `mcp_types`), and `pyarrow`.

## Run

```bash
LEIO_REPO=/path/to/indexed/repo TRANSPORTS=flight-uds \
  python integrations/leio-code/server.py
```

Stdio JSON MCP with the `io.github.josaum/arrow` data-plane extension. Env:
`LEIO_REPO` (default cwd), `LEIO_BIN`, `TRANSPORTS`.

## Wire into the Qwen Code bridge

With a Qwen Code bridge installed (not included in this repository), add this
server as a target so its tools are mirrored as `leio__*` and large results
become local handles. Set the `ARROW_TARGETS` environment variable of the
arrow-bridge process to:

```json
[{ "name": "leio",
   "command": "/path/to/venv/bin/python",
   "args": ["/path/to/mcp-arrow/integrations/leio-code/server.py"],
   "env": { "TRANSPORTS": "flight-uds", "LEIO_REPO": "/path/to/indexed/repo" } }]
```

Then `leio__symbols`, `leio__graph`, `leio__explain`, … appear alongside
`arrow_head` / `arrow_slice` / `arrow_export` for bounded inspection and disk
export of the held tables.

## Verified

Exercised against the Sounio repo (195,558 symbols; 34,554 wiki sections):
symbol search, code-graph importers/callees, FCA `explain` (grounded lattice
trail and an honest refusal for an unbound needle), and an articles query whose
8-row / 10 KB answer became a local handle fetched via `flight-uds` and read
back with `arrow_slice` — no row payload entered the context.
