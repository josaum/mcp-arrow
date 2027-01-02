"""LEIO code graph + knowledge over the mcp-arrow data plane.

Serves a leio-code-indexed repo's `.leio-code` artifacts as Arrow tables with
handles, so a large code-intelligence answer leaves the model context as a
summary + handle instead of inline rows:

  symbols   .leio-code/search.arrow              (indexed code symbols)
  articles  .leio-code/exports/knowledge-v1/articles.arrow  (compiled wiki)
  triples   .leio-code/exports/knowledge-v1/formal.nq       (formal wiki graph)
  graph     `leio-code graph … --json`           (callers/callees/importers/…)
  sparql    `leio-code knowledge sparql … --json`
  explain   `leio-code knowledge explain … --json` (FCA lattice trail; refuses
            when unbound)

The code-graph N-Quads export can be GB-scale, so graph queries go through the
leio-code CLI (which has a query cache) and only the answer is tabulated — the
raw graph is never loaded into this process. symbols/articles are memory-mapped
Arrow IPC and loaded once at startup.

Everything served is a real on-disk export or a live CLI query; there is no
sample or curated data. Run against a repo that has been indexed
(`leio-code status` / `leio-code index`) and knowledge-compiled
(`leio-code knowledge compile`).

Env:
  LEIO_REPO   repo root carrying .leio-code/   (default: cwd)
  LEIO_BIN    leio-code binary                 (default: ~/.cargo/bin/leio-code)
  TRANSPORTS  data-plane transports, comma-separated (e.g. flight-uds)
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import anyio
import pyarrow as pa
import pyarrow.compute as pc
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult

from mcp_arrow import DataPlane

REPO = Path(os.environ.get("LEIO_REPO", os.getcwd())).resolve()
LEIO = os.environ.get("LEIO_BIN", str(Path.home() / ".cargo/bin/leio-code"))
EXPORTS = REPO / ".leio-code/exports"

plane = DataPlane(transports=os.environ["TRANSPORTS"].split(",") if os.environ.get("TRANSPORTS") else None)
server = MCPServer("leio-plane", extensions=[plane])


def _load_ipc(path: Path, stream: bool) -> pa.Table:
    if not path.exists():
        sys.exit(f"leio-plane: {path} not found — index the repo and run "
                 f"`leio-code knowledge compile` first (LEIO_REPO={REPO})")
    with pa.memory_map(str(path), "rb") as src:
        return (pa.ipc.open_stream(src) if stream else pa.ipc.open_file(src)).read_all()


SYMBOLS = _load_ipc(REPO / ".leio-code/search.arrow", stream=False)
ARTICLES = _load_ipc(EXPORTS / "knowledge-v1/articles.arrow", stream=True)


class Refused(Exception):
    """What a tool answers in place of a result, as a sentence for the model."""


def _refusal(why: object) -> CallToolResult:
    return CallToolResult(content=[{"type": "text", "text": str(why)}], isError=True)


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
    try:
        with anyio.fail_after(timeout):
            proc = await anyio.run_process([LEIO, *args, "--repo", str(REPO), "--json"], check=False, cwd=str(REPO),
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except TimeoutError:
        raise Refused(f"leio-code {asked} did not answer within {timeout} seconds") from None
    except OSError as error:
        raise Refused(f"leio-code could not be started ({LEIO}: {error.strerror or error}). LEIO_BIN names the binary") from None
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


def _contains(col: pa.ChunkedArray, needle: str) -> pa.ChunkedArray:
    return pc.match_substring(pc.utf8_lower(col), needle.lower())


@server.tool()
async def symbols(ctx: Context, name: str = "", kind: str = "", language: str = "",
                  path_contains: str = "", limit: int = 5000) -> CallToolResult:
    """Search the indexed code symbols: name substring, kind, language, path. Large answers become handles."""
    t = SYMBOLS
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
    return plane.result(ctx, t, text=f"{total} symbols match; showing {t.num_rows}")


@server.tool()
async def graph(ctx: Context, kind: str, needle: str) -> CallToolResult:
    """Code-graph query: callers-of, callees-of, callsites-of, symbols-in, imports-in, importers-of, resolved-imports-in, resolved-importers-of, dead-code (needle empty)."""
    args = ["graph", kind] + ([needle] if needle else [])
    try:
        data = await _cli(args)
    except Refused as why:
        return _refusal(why)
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
    t = _table(rows)
    return plane.result(ctx, t, text=data.get("summary", f"graph {kind} {needle}"),
                        rest={"warnings": data.get("warnings", [])})


@server.tool()
async def articles(ctx: Context, topic: str = "", text: str = "", limit: int = 200) -> CallToolResult:
    """Search the compiled knowledge wiki: topic exact, text substring in title/body. Large answers become handles."""
    t = ARTICLES
    if topic:
        t = t.filter(pc.equal(t["topic"], topic))
    if text:
        t = t.filter(pc.or_(_contains(t["title"], text), _contains(t["body"], text)))
    total = t.num_rows
    t = t.slice(0, max(1, min(limit, 5000)))
    return plane.result(ctx, t, text=f"{total} articles match; showing {t.num_rows}")


@server.tool()
async def sparql(ctx: Context, query: str) -> CallToolResult:
    """Raw SPARQL over the formal knowledge graph (wiki citations/headers). Returns bindings as a table."""
    try:
        data = await _cli(["knowledge", "sparql", query])
    except Refused as why:
        return _refusal(why)
    rows = [e for e in data.get("entities", []) if isinstance(e, dict)]
    t = _table(rows)
    return plane.result(ctx, t, text=data.get("summary", "sparql"),
                        rest={"grounded": data.get("meta", {}).get("grounded"), "warnings": data.get("warnings", [])})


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


# One statement of N-Quads: a subject, a predicate, an object and, unless it is in the default graph, a graph.
_NODE = r"(?:<[^>]*>|_:[^\s]+)"
_LITERAL = r'"(?:[^"\\]|\\.)*"(?:@[A-Za-z]+(?:-[A-Za-z0-9]+)*|\^\^<[^>]*>)?'
# A statement about a statement has one in the place of its object. leio-code writes such, as RDF 1.2 has them.
_TRIPLE = rf"<<\(\s*{_NODE}\s+<[^>]*>\s+(?:{_NODE}|{_LITERAL})\s*\)>>"
STATEMENT = re.compile(rf"^({_NODE})\s+(<[^>]*>)\s+({_TRIPLE}|{_NODE}|{_LITERAL})(?:\s+({_NODE}))?\s*\.$")


@server.tool()
async def triples(ctx: Context, subject: str = "", predicate: str = "", limit: int = 5000) -> CallToolResult:
    """The formal wiki graph (formal.nq) as subject/predicate/object rows, filtered by substring."""
    path = EXPORTS / "knowledge-v1/formal.nq"
    if not path.exists():
        return CallToolResult(content=[{"type": "text", "text": f"{path} not found — run `leio-code knowledge compile`"}], isError=True)
    most = max(1, min(limit, 50000))
    rows, unread = [], 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            m = STATEMENT.match(line)
            if not m:
                unread += 1  # said below: a statement that is left out without a word reads as one that is not there
                continue
            s, p, o, g = m.groups()
            if subject and subject.lower() not in s.lower():
                continue
            if predicate and predicate.lower() not in p.lower():
                continue
            rows.append({"s": s, "p": p, "o": o, "graph": g or ""})
            if len(rows) >= most:
                break
    t = _table(rows)
    text = f"{t.num_rows} triples" + (", which is the limit that was asked for: there may be more." if len(rows) >= most else ".")
    if unread:
        text += f" {unread} line{'' if unread == 1 else 's'} of formal.nq {'is' if unread == 1 else 'are'} no statement that this reads, and {'is' if unread == 1 else 'are'} left out."
    return plane.result(ctx, t, text=text, rest={"unread_lines": unread})


if __name__ == "__main__":
    server.run()
