# leio-code data plane

Serve a [leio-code](https://github.com/josaum/leio-code)-indexed repository's
code graph and knowledge wiki over the mcp-arrow data plane: **large
code-intelligence answers leave the model context as a summary + handle**, the
rows stay out of band.

This is a real workload for the data plane, not a demo: an indexed repo carries
hundreds of thousands of symbols and tens of thousands of wiki sections. A
`Symbols` query that matches 5,000 rows would flood a chat context inline; here
it returns a handle and the client fetches the Arrow table out of band (Arrow
Flight on macOS, Flight or shm-posix on Linux) and reads bounded slices.

## What it serves

| Tool | Source | Notes |
|---|---|---|
| `symbols` | `.leio-code/search.arrow` | name/kind/language/path filters; memory-mapped, loaded once |
| `articles` | `.leio-code/exports/knowledge-v1/articles.arrow` | compiled wiki sections; topic/text filters |
| `triples` | `.leio-code/exports/knowledge-v1/formal.nq` | formal wiki graph (subject/predicate/object/graph, the graph empty for the default graph); says how many lines it could not read |
| `graph` | `leio-code graph … --json` | callers/callees/importers/symbols-in/dead-code; entities and evidence in one table, each with its own fields |
| `sparql` | `leio-code knowledge sparql … --json` | bindings over the formal graph |
| `explain` | `leio-code knowledge explain … --json` | SPARQL-grounded answer with the FCA lattice trail (functors, coherence, reasoning); refuses when unbound. Read whole, with no handle, so it has at most 32,000 characters: the first 50 of each list and 2,000 characters of each text, or fewer items where that is still too long. `left_out` and `shortened_texts` say what is missing |

Everything is a real on-disk export or a live CLI query — no sample or curated
data. The code-graph N-Quads export (`graph.nq`) can be GB-scale, so `graph`
goes through the leio-code CLI (which has a query cache) and tabulates only the
answer; the raw graph is never loaded into the server process.

The CLI runs beside the server: other calls are answered while one waits for it,
and a call that is cancelled ends its command. A CLI that exits with an error, or
does not answer within 180 seconds, is an error of the tool with what it said. A
needle or a query that begins with a dash is refused, since the CLI would read it
as an option.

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

## Wire into a bridge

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

## Tested

`python/tests/test_leio_code.py` starts the server on a small index that it
writes, with a stand-in for the `leio-code` command that answers in the shape the
server reads. It holds what the server makes of an answer, not what leio-code
answers.

Against a real index, by hand: on macOS arm64 with Python 3.12, `mcp_arrow` 2.3.0
and pyarrow 27.0.0, at commit `cd3bde4`, the Sounio repo (195,558 symbols; 34,554
wiki sections):
symbol search, code-graph importers/callees, FCA `explain` (grounded lattice
trail and an honest refusal for an unbound needle), and an articles query whose
8-row / 10 KB answer became a local handle fetched via `flight-uds` and read
back with `arrow_slice` — no row payload entered the context.
