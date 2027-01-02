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

With the [Qwen Code bridge](../qwen-code/README.md) installed, add this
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

- `python/tests/test_leio_code_real.py` starts the server on an index that the
  released `leio-code` makes of a generated repository. Each tool is compared
  with what the command itself answers and with the files that it writes, and
  the server is read through the bridge of `integrations/qwen-code` too.
- `cpp/tests/test_leio_code_sql.py` joins the symbols and the wiki in SQL, in
  `arrow_mcp_server`, by their handles.
- `python/tests/test_leio_code.py` has a stand-in for the command, for what
  leio-code answers seldom: an error, a very long answer, a slow one.

The first two need the command, and CI runs them with it:

```bash
export LEIO_CODE=$(python integrations/leio-code/fetch_leio_code.py ~/.cache/leio-code)
python -m pytest python/tests/test_leio_code_real.py
```

Against a large index, by hand: on macOS arm64 with Python 3.12, `mcp_arrow` 2.3.0
and pyarrow 27.0.0, at commit `cd3bde4`, the Sounio repo (195,558 symbols; 34,554
wiki sections):
symbol search, code-graph importers/callees, FCA `explain` (grounded lattice
trail and an honest refusal for an unbound needle), and an articles query whose
8-row / 10 KB answer became a local handle fetched via `flight-uds` and read
back with `arrow_slice` — no row payload entered the context.

## Measured

What the model reads, and how long the answer takes, for the same question asked
in each of four ways. `command` is the output of `leio-code … --json`, where it
has that question. `rows` is this server with a client that has no data plane,
`handle` with one that has it, until the table is in its memory, and `bridge` is
behind `integrations/qwen-code`.

| Question | Rows | command | rows | handle | bridge |
|---|---:|---:|---:|---:|---:|
| mcp-arrow: every symbol | 3,885 |  | 903,071 B, 35 ms | 846 B, 5 ms | 1,998 B, 5 ms |
| mcp-arrow: functions with "test" in the name | 446 |  | 153,126 B, 5 ms | 843 B, 4 ms | 2,237 B, 6 ms |
| mcp-arrow: every section of the wiki | 174 |  | 264,135 B, 3 ms | 671 B, 4 ms | 1,840 B, 3 ms |
| mcp-arrow: dead code | 637 | 120,382 B, 41 ms | 360,423 B, 52 ms | 1,316 B, 47 ms | 2,866 B, 44 ms |
| mcp-arrow: callers of text_of | 4 | 910 B, 35 ms | 1,579 B, 36 ms | 1,579 B, 36 ms | 1,579 B, 36 ms |
| leio-code: every symbol | 11,790 |  | 2,930,632 B, 123 ms | 850 B, 6 ms | 2,217 B, 6 ms |
| leio-code: functions with "test" in the name | 33 |  | 10,681 B, 2 ms | 10,681 B, 3 ms | 2,288 B, 6 ms |
| leio-code: every section of the wiki | 701 |  | 924,924 B, 13 ms | 671 B, 6 ms | 1,912 B, 5 ms |
| leio-code: dead code | 435 | 86,590 B, 83 ms | 254,133 B, 95 ms | 1,316 B, 89 ms | 2,860 B, 88 ms |
| leio-code: callers of canonical_repo | 5 | 1,018 B, 77 ms | 2,216 B, 80 ms | 2,216 B, 78 ms | 2,216 B, 78 ms |

On Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs, Linux, in a container, on 2027-01-02, with leio-code 2.8.0: the median of 5
runs, for this repository at `94e9e26` and leio-code at `2ef1e3e`. Indexing took
1.2 s and 2.9 s, and the wiki 30 ms and 52 ms.

- **A large answer costs the model about the same whatever its size:** a handle
  is less than 1,400 bytes for 174 rows and for 11,790.
- **A small answer gains nothing.** Below 32 kB the rows are in the message, and
  the callers of one symbol are longer here than from the command.
- **Without the data plane this server is the dearer way.** Dead code is three
  times as long as the output of the command, because each row has its fields
  and the whole entity as JSON beside them.
- **Most of the time of a graph question is the command's own.** Each one starts
  it anew.
- A question about all symbols in SQL, over their handle in `arrow_mcp_server`,
  was 2,387 bytes and 35 ms for leio-code.

leio-code's own MCP server is not in the table. It chooses and ranks a small
context, which is another question than these.

```bash
python integrations/leio-code/benchmark.py --callers-of <symbol> --sql cpp/build/arrow_mcp_server <repository>
```
