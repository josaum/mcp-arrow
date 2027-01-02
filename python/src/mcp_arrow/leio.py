"""`leio-sql`: what leio-code knows of a repository, as an MCP server that answers in SQL.

Serves a leio-code-indexed repo's `.leio-code` artifacts as Arrow tables with
handles, so a large code-intelligence answer leaves the model context as a
summary + handle instead of inline rows:

  symbols   .leio-code/search.arrow              (indexed code symbols)
  articles  .leio-code/exports/knowledge-v1/articles.arrow  (compiled wiki)
  triples   .leio-code/exports/knowledge-v1/formal.nq       (formal wiki graph)
  sql       DuckDB, in memory, over these three and an answer of `graph`
  graph     `leio-code graph … --json`           (callers/callees/importers/…)
  sparql    `leio-code knowledge sparql … --json`
  explain   `leio-code knowledge explain … --json` (FCA lattice trail; refuses
            when unbound)

And of Lean 4, which leio-code does not index, as tables of `sql`:

  lean         declarations, from the source       (no build is needed)
  lean_uses    which uses which, from the .ilean files of a built project
  lean_proofs  what proofs rest on: a tool of that name has leanbc-arrow
               check a compiled module, and the table has what was checked

Before an answer from these files the server has leio-code bring them up to
date with the repository, which makes them where there are none. What did not
change is not done again. So nobody indexes by hand, and an agent that edits
the code gets answers about the code as it is.

The code-graph N-Quads export can be GB-scale, so graph queries go through the
leio-code CLI (which has a query cache) and only the answer is tabulated — the
raw graph is never loaded into this process.

Everything served is a real on-disk export or a live CLI query; there is no
sample or curated data.

Env:
  LEIO_REPO              repo root                 (default: cwd)
  LEIO_BIN               leio-code binary          (default: the one on PATH, or
                         in ~/.cargo/bin or ~/.local/bin. Where there is none,
                         the release that leio_fetch.py names is downloaded at
                         the first question, and its checksum is compared)
  LEIO_ANSWER_MAX_BYTES  the rows of one answer to a client without the data
                         plane                     (default: 65536)
  LEIO_SQL_SECONDS       how long one `sql` may take  (default: 30)
  LEANBC_ARROW           leanbc-arrow, for lean_proofs (default: the one on PATH.
                         Where there is none, it is downloaded as leio-code is,
                         at the first module that is to be checked)
  LEANBC_SECONDS         how long it may take for one module  (default: 300)
  LEAN_SYSROOT           the Lean that the project is built with  (default:
                         what `lean --print-prefix` says in the repository)
  TRANSPORTS             data-plane transports, comma-separated (e.g. flight-uds)
"""

import argparse
import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import anyio
import pyarrow as pa
import pyarrow.compute as pc
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult, TextContent

from mcp_arrow import DataPlane
from mcp_arrow.envelope import EXT
from mcp_arrow import leio_lean
from mcp_arrow.leio_fetch import LEANBC_ARROW, LEIO_CODE, NotFetched, Program, cache, fetch

REPO = Path(os.environ.get("LEIO_REPO", os.getcwd())).resolve()
LEIO = os.environ.get("LEIO_BIN") or shutil.which("leio-code") or next(
    (str(there) for there in (Path.home() / ".cargo/bin/leio-code", Path.home() / ".local/bin/leio-code") if there.exists()), None)
LEANBC = os.environ.get("LEANBC_ARROW") or shutil.which("leanbc-arrow")
KNOWLEDGE = REPO / ".leio-code/exports/knowledge-v1"
ANSWER_MAX_BYTES = int(os.environ.get("LEIO_ANSWER_MAX_BYTES") or 65536)
SQL_SECONDS = float(os.environ.get("LEIO_SQL_SECONDS") or 30)
LEANBC_SECONDS = float(os.environ.get("LEANBC_SECONDS") or 300)
SQL_MAX_BYTES = 64 * 1024 * 1024  # of a result of `sql`, as Arrow

plane = DataPlane(transports=os.environ["TRANSPORTS"].split(",") if os.environ.get("TRANSPORTS") else None)
server = MCPServer("leio-plane", extensions=[plane])


class Refused(Exception):
    """What a tool answers in place of a result, as a sentence for the model."""


def _refusal(why: object) -> CallToolResult:
    return CallToolResult(content=[{"type": "text", "text": str(why)}], isError=True)


_fetching = anyio.Lock()
_commands = {LEIO_CODE.name: LEIO, LEANBC_ARROW.name: LEANBC}


async def _command(program: Program) -> str:
    """The command to run. One that nobody installed is downloaded, once, when it is first needed."""
    async with _fetching:
        if _commands[program.name] is None:
            try:
                _commands[program.name] = str(await anyio.to_thread.run_sync(fetch, cache(), program))
            except NotFetched as why:
                raise Refused(f"There is no {program.name} here. {why}. {program.variable} names one that is installed") from None
        return _commands[program.name]


async def _cli(args: list[str], timeout: int = 180) -> dict:
    """Runs `leio-code <args> --repo <repo> --json` and returns what it printed as JSON.

    The command runs beside the server and not in it: other calls are answered meanwhile, and a call that is
    cancelled ends its command. What a caller passes on stands after the name of the subcommand, where the command
    would read a word that begins with a dash as one of its own options, so such a word is refused.
    """
    asked = " ".join(args[:2])
    for word in args:
        if word.startswith("-"):
            raise Refused(f"leio-code {asked}: {word[:40]!r} begins with a dash, which the command would read as one of its options")
    command = await _command(LEIO_CODE)
    try:
        with anyio.fail_after(timeout):
            proc = await anyio.run_process([command, *args, "--repo", str(REPO), "--json"], check=False, cwd=str(REPO),
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except TimeoutError:
        raise Refused(f"leio-code {asked} did not answer within {timeout} seconds") from None
    except OSError as error:
        raise Refused(f"leio-code could not be started ({command}: {error.strerror or error}). LEIO_BIN names the binary") from None
    out = proc.stdout.decode("utf-8", "replace")
    said = proc.stderr.decode("utf-8", "replace").strip()[-400:]
    if proc.returncode != 0:
        raise Refused(f"leio-code {asked} ended with {proc.returncode}: {said or out.strip()[-400:] or 'it said nothing'}")
    start = out.find("{")
    if start < 0:
        raise Refused(f"leio-code {asked} produced no JSON: {said}")
    try:
        data, _ = json.JSONDecoder().raw_decode(out[start:])  # the command may print more after its answer
    except ValueError as error:
        raise Refused(f"leio-code {asked} printed JSON that does not parse: {error}") from None
    if not isinstance(data, dict):
        raise Refused(f"leio-code {asked} printed JSON that is no object")
    return data


def _table(rows: list[dict]) -> pa.Table:
    """A table with every field that any row has. A row that lacks one has null there.

    Where the values of one field do not agree on a type, as a line number that is a number in one row and "unknown"
    in another, the column is text: numbers and nested values as JSON writes them.
    """
    if not rows:
        return pa.table({"empty": pa.array([], type=pa.string())})
    names = list(dict.fromkeys(name for row in rows for name in row))
    columns = {}
    for name in names:
        values = [row.get(name) for row in rows]
        try:
            columns[name] = pa.array(values)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            columns[name] = pa.array([None if value is None else value if isinstance(value, str) else json.dumps(value) for value in values], type=pa.string())
    return pa.table(columns)


# One statement of N-Quads: a subject, a predicate, an object and, unless it is in the default graph, a graph.
_NODE = r"(?:<[^>]*>|_:[^\s]+)"
_LITERAL = r'"(?:[^"\\]|\\.)*"(?:@[A-Za-z]+(?:-[A-Za-z0-9]+)*|\^\^<[^>]*>)?'
# A statement about a statement has one in the place of its object. leio-code writes such, as RDF 1.2 has them.
_TRIPLE = rf"<<\(\s*{_NODE}\s+<[^>]*>\s+(?:{_NODE}|{_LITERAL})\s*\)>>"
STATEMENT = re.compile(rf"^({_NODE})\s+(<[^>]*>)\s+({_TRIPLE}|{_NODE}|{_LITERAL})(?:\s+({_NODE}))?\s*\.$")


def _symbols(data: bytes) -> tuple[pa.Table, int]:
    return pa.ipc.open_file(data).read_all(), 0


def _articles(data: bytes) -> tuple[pa.Table, int]:
    return pa.ipc.open_stream(data).read_all(), 0


def _triples(data: bytes) -> tuple[pa.Table, int]:
    """The statements of an N-Quads file, and how many lines are none that this reads."""
    rows, unread = [], 0
    for line in data.decode("utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        m = STATEMENT.match(line)
        if m:
            rows.append(m.groups(default=""))
        else:
            unread += 1
    return pa.table({name: pa.array([row[i] for row in rows], pa.string()) for i, name in enumerate(("s", "p", "o", "graph"))}), unread


@dataclass(frozen=True)
class File:
    path: Path
    refresh: tuple[str, ...]  # the command that brings it up to date
    read: object


FILES = {
    "symbols": File(REPO / ".leio-code/search.arrow", ("status",), _symbols),
    "articles": File(KNOWLEDGE / "articles.arrow", ("knowledge", "compile"), _articles),
    "triples": File(KNOWLEDGE / "formal.nq", ("knowledge", "compile"), _triples),
}
_read: dict[str, tuple[tuple, pa.Table, int]] = {}  # what each file had when it was last read, by its stamp
_refreshing = anyio.Lock()


@dataclass
class Current:
    """Tables as they are now, and what an answer from them has to say about their age."""
    tables: dict[str, pa.Table]
    unread: int = 0
    note: str = ""
    rest: dict | None = None


async def _current(*names: str) -> Current:
    """Has leio-code bring these files up to date, and reads those that changed.

    When that fails, what is on disk is served, and the answer says so: an old answer that looks like a new one is worse
    than none.
    """
    failed = ""
    async with _refreshing:
        for command in dict.fromkeys(FILES[name].refresh for name in names):
            try:
                await _cli(list(command))
            except Refused as why:
                failed = failed or str(why)
        found = Current({}, rest={"refreshed": not failed})
        oldest = None
        for name in names:
            file = FILES[name]
            try:
                there = file.path.stat()
                stamp = (there.st_mtime_ns, there.st_size, there.st_ino)
                if name not in _read or _read[name][0] != stamp:
                    # Read into memory and not mapped: leio-code may write the file again while an answer is made.
                    _read[name] = (stamp, *await anyio.to_thread.run_sync(lambda file=file: file.read(file.path.read_bytes())))
            except FileNotFoundError:
                raise Refused(f"{file.path} is not there, and leio-code did not make it. {failed}".strip()) from None
            except (OSError, ValueError, pa.ArrowException) as error:
                raise Refused(f"{file.path} cannot be read: {error}") from None
            _, found.tables[name], unread = _read[name]
            found.unread += unread
            oldest = min(oldest or there.st_mtime, there.st_mtime)
    if failed:
        written = datetime.fromtimestamp(oldest, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        found.note = f" This is the index of {written}, which could not be brought up to date: {failed}."
        found.rest["indexed_at"] = written
    return found


def _answer(ctx: Context, table: pa.Table, text: str, rest: dict | None = None) -> CallToolResult:
    """A handle for a client that can fetch the table. For any other, as many rows as fit in ANSWER_MAX_BYTES, and how many there are.

    Such a client gets the rows as text as well, a line for each: some hosts give a model nothing else of an answer.
    """
    # No row is shorter than {"a":0}, so more than these are not even made into rows.
    result = plane.result(ctx, table, text=text, rest=rest, inline_limit=ANSWER_MAX_BYTES // 7 + 1)
    rows = (result.structured_content or {}).get("rows")
    if not rows or EXT in (result.meta or {}):
        return result
    lines, used = [], 2
    for row in rows:
        line = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
        used += len(line.encode()) + 1
        if used > ANSWER_MAX_BYTES:
            break
        lines.append(line)
    said = dict(result.structured_content)
    if len(lines) < table.num_rows:
        text += (f" Here are the first {len(lines)} of {table.num_rows} rows" if lines else f" None of the {table.num_rows} rows is here: one row alone is too long")
        text += f", because an answer has at most {ANSWER_MAX_BYTES} bytes. Ask for less, or count, choose and join with `sql`."
        said |= {"rows": rows[:len(lines)], "truncated": True, "totalRows": table.num_rows}
    content = [TextContent(type="text", text=text)]
    if lines and EXT not in (ctx.request_context.meta or {}):
        content.append(TextContent(type="text", text="\n".join(lines)))
    return CallToolResult(content=content, structured_content=said)


def _matches(total: int, shown: pa.Table, what: str) -> str:
    text = f"{total} {what} matches." if total == 1 else f"{total} {what}s match."
    return text + (f" `limit` keeps the first {shown.num_rows}." if shown.num_rows < total else "")


def _with_own_names(table: pa.Table) -> pa.Table:
    """A row has one value under each name, so the second column of a name gets another: line, line_2."""
    names, taken = [], set(table.column_names)
    for name in table.column_names:
        if name in names:
            n = 2
            while f"{name}_{n}" in taken:
                n += 1
            name = f"{name}_{n}"
            taken.add(name)
        names.append(name)
    return table.rename_columns(names)


def _unread(lines: int) -> str:
    if not lines:
        return ""
    return f" {lines} line{'' if lines == 1 else 's'} of formal.nq {'is' if lines == 1 else 'are'} no statement that this reads, and {'is' if lines == 1 else 'are'} left out."


def _contains(col: pa.ChunkedArray, needle: str) -> pa.ChunkedArray:
    return pc.match_substring(pc.utf8_lower(col), needle.lower())


@server.tool()
async def symbols(ctx: Context, name: str = "", kind: str = "", language: str = "",
                  path_contains: str = "", limit: int = 5000) -> CallToolResult:
    """Functions, types and other symbols of the code as it is now: by part of the name, kind, language, part of the path. To count them or to combine them with the documentation, use `sql`."""
    if language.lower() == "lean":
        return _refusal("leio-code does not index Lean, so it is not among the symbols. Ask `sql` about the tables lean and lean_uses.")
    try:
        now = await _current("symbols")
    except Refused as why:
        return _refusal(why)
    t = now.tables["symbols"]
    if name:
        t = t.filter(_contains(t["name"], name))
    if kind:
        t = t.filter(pc.equal(t["kind"], kind))
    if language:
        t = t.filter(pc.equal(t["language"], language))
    if path_contains:
        t = t.filter(_contains(t["path"], path_contains))
    total = t.num_rows
    t = t.slice(0, max(1, min(limit, 200000)))
    return _answer(ctx, t, _matches(total, t, "symbol") + now.note, now.rest)


@server.tool()
async def graph(ctx: Context, kind: str, needle: str) -> CallToolResult:
    """Code-graph query: callers-of, callees-of, callsites-of, symbols-in, imports-in, importers-of, resolved-imports-in, resolved-importers-of, dead-code (needle empty)."""
    try:
        data, t = await _graph(kind, needle)
    except Refused as why:
        return _refusal(why)
    return _answer(ctx, t, data.get("summary", f"graph {kind} {needle}"), {"warnings": data.get("warnings", [])})


async def _graph(kind: str, needle: str) -> tuple[dict, pa.Table]:
    data = await _cli(["graph", kind] + ([needle] if needle else []))
    rows = []
    for e in data.get("entities", []):
        if isinstance(e, dict):
            row = {k: (v if isinstance(v, (str, int, float, bool)) or v is None else json.dumps(v)) for k, v in e.items()}
            row["entity_json"] = json.dumps(e)
            rows.append(row)
        else:
            rows.append({"entity_json": json.dumps(e)})
    for ev in data.get("evidence", []):
        rows.append({"evidence": ev if isinstance(ev, str) else json.dumps(ev)})
    return data, _table(rows)


# What leio-code gives the rows of its graph, whichever kind was asked for. An answer without rows has no fields, and a
# question in SQL about it is right all the same.
GRAPH_TEXTS = ("symbol_name", "name", "qual_name", "symbol", "kind", "file", "path", "language", "reason", "owner", "owner_name", "owner_qual_name", "owner_kind", "expr", "import", "evidence", "entity_json")
GRAPH_NUMBERS = ("line", "caller_count", "importer_count")


def _with_graph_fields(table: pa.Table) -> pa.Table:
    for names, type_ in ((GRAPH_TEXTS, pa.string()), (GRAPH_NUMBERS, pa.int64())):
        for name in names:
            if name not in table.column_names:
                table = table.append_column(name, pa.nulls(table.num_rows, type_))
    return table


LEAN = leio_lean.Lean(REPO)
PROOFS = pa.schema([("name", pa.string()), ("module", pa.string()), ("theorem", pa.bool_()), ("sorry", pa.bool_()), ("custom_axiom", pa.bool_()), ("standard_axiom", pa.bool_()), ("declared", pa.bool_())])
_checked: dict[str, tuple[tuple, pa.Table, int]] = {}  # by module: the build that was checked, what came of it, how many declarations that were
_checking = anyio.Lock()


async def _lean() -> tuple[leio_lean.Read, str]:
    """The Lean of the repository as it is now, and what an answer has to say of it."""
    async with _refreshing:
        try:
            now = await anyio.to_thread.run_sync(LEAN.read)
        except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
            raise Refused(f"The Lean files of {REPO} cannot be read: {type(error).__name__}: {error}") from None
    if not now.files:
        return now, " There is no .lean file in this repository."
    if now.built == now.files:
        return now, ""
    return now, (f" {now.files - now.built} of {now.files} Lean files have no build as new as they are (`lake build`): they are in `lean` by what the source says,"
                 " and not in `lean_uses`.")


def _build(now: leio_lean.Read) -> tuple:
    """What tells this build from another: every compiled module that the checker can read, for a proof can change by what it
    imports, of this repository or not, and which Lean it is."""
    files = {file for library in now.libraries for file in library.rglob("*.olean")} | {REPO / "lean-toolchain"}
    return tuple(sorted((str(file), file.stat().st_mtime_ns, file.stat().st_size) for file in files if file.exists()))


def _proofs(now: leio_lean.Read) -> tuple[pa.Table, str]:
    """What was checked of the build that is there, and what an answer from it has to say."""
    build = _build(now) if _checked else ()
    checked = {name: table for name, (of, table, _) in _checked.items() if of == build}
    text = ""
    if len(checked) < len(now.modules):
        text = f" `lean_proofs` has {len(checked)} of the {len(now.modules)} modules that are built. The tool lean_proofs checks another."
    return pa.concat_tables([PROOFS.empty_table(), *checked.values()]), text


@server.tool()
async def lean_proofs(ctx: Context, module: str) -> CallToolResult:
    """Has the proof checker leanbc check one compiled Lean module with all that it imports, and says for each declaration whether it rests on `sorry` or on an axiom that is not one of Lean's three, also through other theorems.

    It takes from seconds to minutes. What was checked is then the table lean_proofs of `sql`. The modules are in `select distinct module from lean where built`.
    """
    try:
        now, _ = await _lean()
        if module not in now.modules:
            raise Refused(f"{module or 'No module'} is not among the {len(now.modules)} modules with a build as new as their source: {', '.join(sorted(now.modules)[:40]) or 'none. Run `lake build`'}")
        command = await _command(LEANBC_ARROW)
        build = _build(now)
        async with _checking:
            if module not in _checked or _checked[module][0] != build:
                _checked[module] = (build, *await _check(command, module, now))
    except Refused as why:
        return _refusal(why)
    _, table, verified = _checked[module]
    declared = table.filter(table["declared"])
    count = lambda column: pc.sum(declared[column]).as_py() or 0  # noqa: E731
    text = (f"leanbc accepts {module}: {verified} declarations were checked, what it imports among them. Of the {declared.num_rows} that its source declares, {count('sorry')} rest on `sorry`"
            f" and {count('custom_axiom')} on an axiom that is not Lean's own, directly or through others.")
    return _answer(ctx, table.sort_by([("declared", "descending"), ("name", "ascending")]), text, {"verified": verified})


async def _check(command: str, module: str, now: leio_lean.Read) -> tuple[pa.Table, int]:
    async def run(words: list[str], seconds: float):
        try:
            with anyio.fail_after(seconds):
                return await anyio.run_process(words, check=False, cwd=str(REPO), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        except TimeoutError:
            raise Refused(f"{Path(words[0]).name} did not end within {seconds:g} seconds for {module} (LEANBC_SECONDS)") from None
        except OSError as error:
            raise Refused(f"{words[0]} could not be started: {error.strerror or error}") from None
    root = os.environ.get("LEAN_SYSROOT")
    if not root:
        found = await run(["lean", "--print-prefix"], 60)
        root = found.stdout.decode().strip()
        if found.returncode != 0 or not root:
            raise Refused(f"`lean --print-prefix` says nothing in {REPO}: {found.stderr.decode('utf-8', 'replace').strip()[-300:]}. LEAN_SYSROOT names the Lean of the project")
    done = await run([command, str(now.modules[module]), *map(str, now.libraries), str(Path(root) / "lib/lean")], LEANBC_SECONDS)
    if done.returncode != 0:  # what it printed before that counts for nothing
        raise Refused(f"leanbc does not accept {module}: {done.stderr.decode('utf-8', 'replace').strip()[-600:] or f'it ended with {done.returncode}'}")
    try:
        said = pa.ipc.open_stream(done.stdout).read_all()
        about = said.schema.metadata or {}
        if about.get(b"leanbc.format") != b"entry-digests-v1":
            raise ValueError(f"its format is {about.get(b'leanbc.format')}, and entry-digests-v1 was expected")
        names = [leio_lean.plain_name(name)[0] for name in said["name"].to_pylist()]
        ours = now.declarations.filter(pc.equal(now.declarations["module"], module))["name"].to_pylist()
        declared = set(ours)
        table = pa.Table.from_arrays([pa.array(names, pa.string()), pa.array([module] * len(names), pa.string()), *(said[column].combine_chunks() for column in ("theorem", "sorry", "custom_axiom", "standard_axiom")),
                                      pa.array([name in declared for name in names], pa.bool_())], schema=PROOFS)
        return table, int(about[b"leanbc.verified"])
    except (ValueError, KeyError, pa.ArrowException) as error:
        raise Refused(f"What leanbc-arrow printed for {module} cannot be read: {error}") from None


SQL_TABLES = """symbols(domain, name, name_lower, qual_name, qual_name_lower, kind, path, line, language, tokens), articles(title, body, topic, source_path, kind, heading_path, line), triples(s, p, o, graph), lean(name, kind, module, path, line, end_line, statement, doc, private, has_sorry, built), lean_uses(name, uses, module, uses_module, path, line), lean_proofs(name, module, theorem, sorry, custom_axiom, standard_axiom, declared)"""


@server.tool()
async def sql(ctx: Context, query: str, graph_kind: str = "", graph_needle: str = "") -> CallToolResult:
    """SQL (DuckDB) over the repository as it is now. Use it to count, rank or join instead of reading rows.

    Tables: symbols(name, qual_name, kind, path, line, language), articles(title, body, topic, source_path, heading_path, line) from the documentation, triples(s, p, o, graph).
    language and kind are in lower case: 'rust', 'python', 'typescript'; 'function', 'method', 'class', 'struct', 'enum', 'constant', 'variable', 'module'. A method is no 'function': for all functions take both.
    Lean 4 is in tables of its own and not in symbols: lean(name, kind, module, path, line, statement, doc, has_sorry, built), where kind is 'theorem', 'lemma', 'def', 'structure', 'instance', 'axiom' and so on; lean_uses(name, uses, module, uses_module, path, line), what the source of each names; lean_proofs(name, module, sorry, custom_axiom, declared), what the tool lean_proofs has checked. has_sorry is of the text alone: a theorem can rest on another's.
    All that depends on a theorem: with recursive d(name) as (select 'My.thm' union select u.name from lean_uses u join d on u.uses = d.name) select * from d
    With graph_kind, and graph_needle where it needs one, the answer of the `graph` tool is a table too, named graph. For dead-code it has symbol_name, file, line, caller_count.
    Example, dead code that the documentation still names, with graph_kind "dead-code":
    select distinct g.symbol_name, g.file, a.source_path from graph g join articles a on contains(a.body, '`' || g.symbol_name || '`')
    """
    try:
        import duckdb
    except ImportError:
        return _refusal("`sql` needs DuckDB in the environment of this server: pip install 'mcp-arrow[leio]'")
    try:
        now = await _current("symbols", "articles", "triples")
        tables, warnings, lean_note = dict(now.tables), [], ""
        if re.search(r"\blean(_uses|_proofs)?\b", query, re.IGNORECASE):
            lean, lean_note = await _lean()
            tables |= {"lean": lean.declarations, "lean_uses": lean.uses}
            tables["lean_proofs"], unchecked = _proofs(lean)
            if re.search(r"\blean_proofs\b", query, re.IGNORECASE):
                lean_note += unchecked
        if graph_kind:
            data, answer = await _graph(graph_kind, graph_needle)
            tables["graph"], warnings = _with_graph_fields(answer), data.get("warnings", [])
    except Refused as why:
        return _refusal(why)
    # An engine for this call alone, in memory. It reaches these tables and nothing else: no file, no network, no
    # extension, no variable of this process, and the call cannot change that.
    engine = duckdb.connect(":memory:")

    def ask() -> tuple[pa.Table, bool]:
        # One after the other: which of them comes first is left open when they are given to connect() together, and the
        # directory can no longer be set once access is off. The last closes a second time what the one before it closes:
        # an engine in memory has reached a file ':memory:.wal' all the same (docs/upstream/README.md, row 9).
        for setting in ("temp_directory = ''", "memory_limit = '1GB'", "threads = 2", "python_enable_replacements = false", "autoinstall_known_extensions = false",
                        "autoload_known_extensions = false", "enable_external_access = false", "disabled_filesystems = 'LocalFileSystem'"):
            engine.execute(f"SET {setting}")
        for name, table in tables.items():
            engine.register(name, table)
        engine.execute("SET lock_configuration = true")
        asked = engine.sql(query)
        if asked is None:  # a statement that gives no rows, such as CREATE TABLE
            return pa.table({"rows": pa.array([], pa.int64())}), False
        reader = asked.to_arrow_reader(10_000)
        batches, size = [], 0
        for batch in reader:
            if size + batch.nbytes > SQL_MAX_BYTES:
                # As many of its rows as fit, in memory of their own: a slice would keep all of the batch.
                fit = batch.num_rows * (SQL_MAX_BYTES - size) // batch.nbytes
                while fit and size + batch.slice(0, fit).nbytes > SQL_MAX_BYTES:
                    fit = fit * 9 // 10
                batches.append(batch.take(pa.array(range(fit), pa.int64())))
                return pa.Table.from_batches(batches, reader.schema), True
            batches.append(batch)
            size += batch.nbytes
        return pa.Table.from_batches(batches, reader.schema), False

    def run() -> tuple[pa.Table, bool] | Exception:  # an error is handed back: a task group would wrap it
        try:
            return ask()
        except (duckdb.Error, pa.ArrowException) as error:
            return error

    late = _refusal(f"The query did not end within {SQL_SECONDS:g} second{'' if SQL_SECONDS == 1 else 's'} and was stopped (LEIO_SQL_SECONDS).")
    try:
        with anyio.fail_after(SQL_SECONDS):
            done = anyio.Event()
            async with anyio.create_task_group() as both:
                async def stop_when_cancelled():
                    try:
                        await done.wait()
                    finally:
                        if not done.is_set():
                            engine.interrupt()  # the thread ends by it, and is waited for
                both.start_soon(stop_when_cancelled)
                try:
                    got = await anyio.to_thread.run_sync(run)
                finally:
                    done.set()
    except TimeoutError:
        return late
    finally:
        engine.close()
    if isinstance(got, duckdb.InterruptException):
        return late
    if isinstance(got, Exception):
        return _refusal(f"{got}\nThe tables are {SQL_TABLES}" + (", and graph" if graph_kind else "") + ".")
    table, more = got
    text = f"{table.num_rows} row{'' if table.num_rows == 1 else 's'}"
    if more:
        text += f", and there are more: a result of more than {SQL_MAX_BYTES // 2**20} MB is cut"
    text += "."
    rest = {**now.rest, **({"truncated": True} if more else {})}
    if now.unread and re.search(r"\btriples\b", query, re.IGNORECASE):
        text += _unread(now.unread)
        rest["unread_lines"] = now.unread
    text += lean_note
    if warnings:
        text += " leio-code says of its graph: " + "; ".join(map(str, warnings)) + "."
        rest["warnings"] = warnings
    return _answer(ctx, _with_own_names(table), text + now.note, rest)


@server.tool()
async def articles(ctx: Context, topic: str = "", text: str = "", limit: int = 200) -> CallToolResult:
    """Sections of the repository's documentation as it is now: by topic, or by part of the title or the text."""
    try:
        now = await _current("articles")
    except Refused as why:
        return _refusal(why)
    t = now.tables["articles"]
    if topic:
        t = t.filter(pc.equal(t["topic"], topic))
    if text:
        t = t.filter(pc.or_(_contains(t["title"], text), _contains(t["body"], text)))
    total = t.num_rows
    t = t.slice(0, max(1, min(limit, 5000)))
    return _answer(ctx, t, _matches(total, t, "section") + now.note, now.rest)


@server.tool()
async def sparql(ctx: Context, query: str) -> CallToolResult:
    """Raw SPARQL over the formal knowledge graph (wiki citations/headers). Returns bindings as a table."""
    try:
        data = await _cli(["knowledge", "sparql", query])
    except Refused as why:
        return _refusal(why)
    rows = [e for e in data.get("entities", []) if isinstance(e, dict)]
    t = _table(rows)
    return _answer(ctx, t, data.get("summary", "sparql"), {"grounded": data.get("meta", {}).get("grounded"), "warnings": data.get("warnings", [])})


EXPLAIN_ITEMS = 50  # of each list
EXPLAIN_TEXT = 2000  # characters of each text
EXPLAIN_CHARS = 32_000  # of the whole answer


def _fit(payload: dict) -> str:
    """Makes `payload` small enough for a context, in place, and returns it as text.

    The answer of `explain` is read whole, with no handle behind it. What does not fit is taken from it, and the
    answer says so: `shortened_texts` is how many texts were cut, and `left_out` how many items each list had besides.
    """
    shortened = 0

    def cut(value):
        nonlocal shortened
        if isinstance(value, str) and len(value) > EXPLAIN_TEXT:
            shortened += 1
            return f"{value[:EXPLAIN_TEXT]} ... (the first {EXPLAIN_TEXT} of {len(value)} characters)"
        if isinstance(value, list):
            return [cut(item) for item in value]
        if isinstance(value, dict):
            return {name: cut(item) for name, item in value.items()}
        return value

    left_out: dict[str, int] = {}
    for name, value in payload.items():
        if isinstance(value, list) and len(value) > EXPLAIN_ITEMS:
            left_out[name] = len(value) - EXPLAIN_ITEMS
            value = value[:EXPLAIN_ITEMS]
        payload[name] = cut(value)
    while True:
        notes = ({"left_out": left_out} if left_out else {}) | ({"shortened_texts": shortened} if shortened else {})
        text = json.dumps(payload | notes, indent=1)
        lists = [name for name, value in payload.items() if isinstance(value, list) and value]
        if len(text) <= EXPLAIN_CHARS or not lists:
            payload.update(notes)
            return text
        longest = max(lists, key=lambda name: len(json.dumps(payload[name])))
        payload[longest].pop()
        left_out[longest] = left_out.get(longest, 0) + 1


@server.tool()
async def explain(ctx: Context, needle: str) -> CallToolResult:
    """SPARQL-grounded explanation with the FCA lattice trail: functors (wiki_heading_to_lattice, identity_cover_to_owl), coherence, reasoning steps. Refuses when unbound."""
    try:
        data = await _cli(["knowledge", "explain", needle])
    except Refused as why:
        return _refusal(why)
    meta = data.get("meta") or {}
    payload = {
        "summary": data.get("summary"),
        "confidence": data.get("confidence"),
        "grounded": meta.get("grounded"),
        "functors": meta.get("functors", []),
        "reasoning": meta.get("reasoning", []),
        "sparql": meta.get("sparql", []),
        "entities": data.get("entities", []),
        "evidence": data.get("evidence", []),
        "warnings": data.get("warnings", []),
    }
    text = _fit(payload)
    return CallToolResult(content=[{"type": "text", "text": text}], structuredContent=payload)


@server.tool()
async def triples(ctx: Context, subject: str = "", predicate: str = "", limit: int = 5000) -> CallToolResult:
    """The formal wiki graph (formal.nq) as subject/predicate/object rows, filtered by substring."""
    try:
        now = await _current("triples")
    except Refused as why:
        return _refusal(why)
    t = now.tables["triples"]
    if subject:
        t = t.filter(_contains(t["s"], subject))
    if predicate:
        t = t.filter(_contains(t["p"], predicate))
    total = t.num_rows
    t = t.slice(0, max(1, min(limit, 50000)))
    text = _matches(total, t, "triple")
    text += _unread(now.unread)
    return _answer(ctx, t, text + now.note, {"unread_lines": now.unread, **now.rest})


def main() -> None:
    parser = argparse.ArgumentParser(prog="leio-sql", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--where", action="store_true", help="say which repository and which commands this would use, and end")
    if parser.parse_args().where:
        print(f"repository    {REPO}\nleio-code     {LEIO or f'{LEIO_CODE.version}, kept in {cache()} from the first question on'}\n"
              f"leanbc-arrow  {LEANBC or f'{LEANBC_ARROW.version}, kept in {cache()} from the first use of lean_proofs on'}")
        return
    server.run()


if __name__ == "__main__":
    main()
