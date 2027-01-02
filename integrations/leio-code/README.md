# leio-code with SQL, for any MCP client

Ask questions about a whole repository without filling the chat: how many, which
ones, what belongs together. This server takes what
[leio-code](https://github.com/josaum/leio-code) knows of a repository, its
symbols, its call graph and its documentation, and answers in SQL.

> Which dead code does our documentation still mention?

```sql
-- the tool `sql`, with graph_kind "dead-code"
select distinct g.symbol_name, g.file, a.source_path
from graph g join articles a on contains(a.body, '`' || g.symbol_name || '`')
```

On leio-code's own repository that is 46 rows in 5 kB, after 0.2 seconds.

For "who calls this function?" and for finding your way, use leio-code's own MCP
server beside this one: it chooses a small context for a task, and this one
answers about all of the code.

## Set up

One line, with [uv](https://docs.astral.sh/uv/) and a C++ compiler. In the repository that you want to ask about:

```bash
claude mcp add leio-sql -- uvx --from "mcp-arrow[leio] @ git+https://github.com/josaum/mcp-arrow#subdirectory=python" leio-sql
```

Any other client:

```json
{
  "mcpServers": {
    "leio-sql": {
      "command": "uvx",
      "args": ["--from", "mcp-arrow[leio] @ git+https://github.com/josaum/mcp-arrow#subdirectory=python", "leio-sql"],
      "env": { "LEIO_REPO": "/path/to/your/repository" }
    }
  }
}
```

The first start builds the package, which took 16 seconds here and can be longer
than a client waits. `uvx --from "…" leio-sql --where` does it beforehand, and says
which repository and which commands would be used.

Where there is no `leio-code`, the server downloads the release 2.8.0 of it at the
first question, 49 MB, and keeps it if its checksum is the one written in
`leio_fetch.py`. To use your own, have it on `PATH` or name it with `LEIO_BIN`.
The proof checker `leanbc-arrow` 0.2.1, 2 to 3 MB, comes in the same way at the first
use of `lean_proofs`.

From a clone: `pip install "./python[leio]"`, and the command is `leio-sql`.

Nothing has to be indexed first. Before each answer the server has leio-code bring
its files in `.leio-code/` up to date, which takes about 0.1 seconds when little
has changed. If that fails, the answer is from the files as they are and says how
old they are.

| Variable | Default | |
|---|---|---|
| `LEIO_REPO` | the directory it starts in | the repository |
| `LEIO_BIN` | on `PATH`, in `~/.cargo/bin` or `~/.local/bin`, or downloaded | the `leio-code` command |
| `LEIO_ANSWER_MAX_BYTES` | 65536 | the rows of one answer, for a client without the data plane |
| `LEIO_SQL_SECONDS` | 30 | how long one `sql` may take |
| `LEANBC_ARROW` | on `PATH`, or downloaded | `leanbc-arrow`, for `lean_proofs`. One from before 0.2.1 accepts proofs of `False` |
| `LEANBC_SECONDS` | 300 | how long it may take for one module |
| `LEAN_SYSROOT` | what `lean --print-prefix` says | the Lean that the project is built with |
| `TRANSPORTS` | all of this system | data-plane transports, as `flight-uds` |

## Tools

| Tool | Answers |
|---|---|
| `sql` | SQL of DuckDB over `symbols`, `articles` (the sections of the documentation) and `triples`. With `graph_kind`, what `graph` answers is a table too |
| `symbols` | functions, types and other symbols, by part of the name, kind, language, part of the path |
| `articles` | sections of the documentation, by topic or part of the text |
| `graph` | `leio-code graph`: callers-of, callees-of, callsites-of, symbols-in, imports-in, importers-of, dead-code. Entities and evidence in one table, each with its own fields |
| `sparql` | `leio-code knowledge sparql`: bindings over the formal graph of the wiki |
| `explain` | `leio-code knowledge explain`: an answer grounded in SPARQL, or a refusal. It has at most 32,000 characters: the first 50 of each list and 2,000 characters of each text, or fewer. `left_out` and `shortened_texts` say what is missing |
| `triples` | that formal graph itself, as subject, predicate, object and graph. It says how many lines it could not read |
| `lean_proofs` | what the proofs of a compiled Lean module rest on: see [Lean](#lean) |

- **An answer does not flood the chat.** A client without the data plane gets as
  many rows as fit in 65536 bytes, how many there are, and the advice to ask in
  SQL. It gets the rows as text too, because some hosts show a model only that.
- **With the data plane** (`io.github.josaum/arrow`), a large answer is a summary
  and a handle, and the client fetches the Arrow table out of band.
- `sql` runs in an engine of its own for each call, in memory. It reads those
  tables and nothing else: no file, no network, no extension. A result of more
  than 64 MB is cut, and says so.
- `graph`, `sparql` and `explain` start the command anew. One that ends with an
  error, or takes more than 180 seconds, is an error of the tool with what it
  said. A needle or a query that begins with a dash is refused there, because the
  command would read it as an option.

## Lean

leio-code does not index Lean 4, so this server reads it itself. `sql` has it in
three tables:

| Table | What it has | What it needs |
|---|---|---|
| `lean` | each declaration: name, kind, module, place, statement, doc, whether `sorry` stands in it | nothing |
| `lean_uses` | which declaration names which, as Lean resolved it | `lake build`, which leaves `.ilean` files |
| `lean_proofs` | whether a declaration rests on `sorry` or on an axiom that is not Lean's own, through whatever lies between | `lake build` and the tool `lean_proofs`, which has [leanbc](https://github.com/josaum/leanbc) check the proofs |

```sql
-- theorems that look finished and are not, after lean_proofs for their module
select l.name, l.path, l.line from lean l join lean_proofs p using (name, module)
where p.sorry and not l.has_sorry

-- all that depends on a theorem
with recursive d(name) as (select 'My.theorem' union select u.name from lean_uses u join d on u.uses = d.name)
select * from d
```

- **The source is not parsed.** Lean's syntax can be extended by the code itself.
  Commands that begin a declaration are looked for outside comments and strings. In
  `Init` of Lean 4.36.0 that gives 91.5% of 32,505 declarations the name that Lean
  gives them, and nearly all others are instances without a name. With a build the
  names are Lean's own.
- `lean_uses` is what the source names. A lemma that a tactic found by itself, as
  `simp` does, is not in it. `lean_proofs` misses none, because it is about the proof.
- A file that changed since its build has its names from the source and no uses, and
  the answer says how many files that are.
- `lean_proofs` checks a module with all that it imports: 26 seconds here for a
  module that imports nothing but Lean's own. It is remembered until the next build.
  It reads what Lean 4.34 to 4.37 compiled.

On Lean's own library, 703,598 lines and 85,672 declarations, the first question took 7
seconds and the next ones about 1.3.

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
- `python/tests/test_leio_lean.py` has a small Lean project with the files that
  Lean 4.36.0 wrote of it, and a stand-in that answers as `leanbc-arrow` did. The
  real one, and Lean's library, were tried by hand on 2027-01-02.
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
behind `integrations/qwen-code`. In `rows` the limit on an answer was taken away:
with it, 65536 bytes of rows are the most. Every time has the refresh in it.

| Question | Rows | command | rows | handle | bridge |
|---|---:|---:|---:|---:|---:|
| mcp-arrow: every symbol | 3,885 |  | 903,075 B, 67 ms | 850 B, 15 ms | 2,002 B, 15 ms |
| mcp-arrow: functions with "test" in the name | 446 |  | 153,131 B, 18 ms | 848 B, 14 ms | 2,242 B, 15 ms |
| mcp-arrow: every section of the wiki | 174 |  | 264,140 B, 46 ms | 676 B, 43 ms | 1,845 B, 40 ms |
| mcp-arrow: dead code | 637 | 120,382 B, 45 ms | 360,423 B, 64 ms | 1,316 B, 56 ms | 2,866 B, 54 ms |
| mcp-arrow: callers of text_of | 4 | 910 B, 42 ms | 1,579 B, 42 ms | 1,579 B, 44 ms | 1,579 B, 43 ms |
| leio-code: every symbol | 11,790 |  | 2,930,635 B, 192 ms | 853 B, 23 ms | 2,220 B, 23 ms |
| leio-code: functions with "test" in the name | 33 |  | 10,687 B, 20 ms | 10,687 B, 20 ms | 2,294 B, 22 ms |
| leio-code: every section of the wiki | 701 |  | 924,929 B, 89 ms | 676 B, 69 ms | 1,917 B, 65 ms |
| leio-code: dead code | 435 | 86,590 B, 94 ms | 254,133 B, 105 ms | 1,316 B, 98 ms | 2,860 B, 93 ms |
| leio-code: callers of canonical_repo | 5 | 1,018 B, 83 ms | 2,216 B, 82 ms | 2,216 B, 85 ms | 2,216 B, 82 ms |

On Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs, Linux, in a container, on 2027-01-02, with leio-code 2.8.0: the median of 5
runs of this server as it is since answers are refreshed, for this repository at
`94e9e26` and leio-code at `2ef1e3e`. Indexing took
1.6 s and 3.1 s, and the wiki 34 ms and 58 ms.

- **A large answer costs the model about the same whatever its size:** a handle
  is less than 1,400 bytes for 174 rows and for 11,790.
- **A small answer gains nothing.** Below 32 kB the rows are in the message, and
  the callers of one symbol are longer here than from the command.
- **Without the data plane `graph` is the dearer way.** Dead code is three
  times as long as the output of the command, because each row has its fields
  and the whole entity as JSON beside them.
- **Most of the time of a graph question is the command's own.** Each one starts
  it anew.
- A question about all symbols in SQL, over their handle in `arrow_mcp_server`,
  was 2,387 bytes and 37 ms for leio-code.

### With a model

Claude Code was asked three questions about leio-code at
`2ef1e3e`, twice each, on 2027-01-02: with this server alone, and with Bash, Grep,
Read and the `leio-code` command.

| Question | This server | Its own tools and `leio-code` |
|---|---|---|
| Which dead code do the documents mention in backticks? 11 names | 11 and 11, 14 s, $0.06 | 15 and 12, 31 s, $0.16 |
| Which 5 files under `src/` define the most functions? | right twice, 8 s, $0.05 | right twice, 19 s, $0.12 |
| Who calls `canonical_repo`? | right twice, 4 s, $0.04 | right twice and with both lines, 11 s, $0.06 |

Times and costs are means of the two runs. Twelve runs of one model, on questions
that suit SQL, say that it can be used well, and not how often it is the better way.
The tool's description names the values of `language` and `kind` since then, which
the model had to look up for the second question: it took 4 s in two more runs.

leio-code's own MCP server is in neither table. It chooses and ranks a small
context, which is another question than these.

```bash
python integrations/leio-code/benchmark.py --callers-of <symbol> --sql cpp/build/arrow_mcp_server <repository>
```
