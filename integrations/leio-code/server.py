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


def _cli(args: list[str], timeout: int = 180) -> dict:
    proc = subprocess.run([LEIO, *args, "--repo", str(REPO), "--json"],
                          capture_output=True, text=True, timeout=timeout, cwd=str(REPO))
    out = proc.stdout.strip()
    start = out.find("{")
    if start < 0:
        raise RuntimeError(f"leio-code {' '.join(args[:2])} produced no JSON: {proc.stderr[-400:]}")
    return json.loads(out[start:])


def _table(rows: list[dict]) -> pa.Table:
    if not rows:
        return pa.table({"empty": pa.array([], type=pa.string())})
    return pa.Table.from_pylist(rows)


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
    data = _cli(args)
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
    data = _cli(["knowledge", "sparql", query])
    rows = [e for e in data.get("entities", []) if isinstance(e, dict)]
    t = _table(rows)
    return plane.result(ctx, t, text=data.get("summary", "sparql"),
                        rest={"grounded": data.get("meta", {}).get("grounded"), "warnings": data.get("warnings", [])})


@server.tool()
async def explain(ctx: Context, needle: str) -> CallToolResult:
    """SPARQL-grounded explanation with the FCA lattice trail: functors (wiki_heading_to_lattice, identity_cover_to_owl), coherence, reasoning steps. Refuses when unbound."""
    data = _cli(["knowledge", "explain", needle])
    meta = data.get("meta", {})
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
    return CallToolResult(content=[{"type": "text", "text": json.dumps(payload, indent=1)}],
                          structuredContent=payload)


@server.tool()
async def triples(ctx: Context, subject: str = "", predicate: str = "", limit: int = 5000) -> CallToolResult:
    """The formal wiki graph (formal.nq) as subject/predicate/object rows, filtered by substring."""
    path = EXPORTS / "knowledge-v1/formal.nq"
    if not path.exists():
        return CallToolResult(content=[{"type": "text", "text": f"{path} not found — run `leio-code knowledge compile`"}], isError=True)
    rows = []
    pat = re.compile(r'^(\S+)\s+(\S+)\s+("(?:[^"\\]|\\.)*"(?:@\w+|\^\^\S+)?|\S+)\s+(\S+)\s*\.\s*$')
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = pat.match(line.strip())
            if not m:
                continue
            s, p, o, g = m.groups()
            if subject and subject.lower() not in s.lower():
                continue
            if predicate and predicate.lower() not in p.lower():
                continue
            rows.append({"s": s, "p": p, "o": o, "graph": g})
            if len(rows) >= max(1, min(limit, 50000)):
                break
    t = _table(rows)
    return plane.result(ctx, t, text=f"{t.num_rows} triples")


if __name__ == "__main__":
    server.run()
