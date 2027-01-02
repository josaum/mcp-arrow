"""What the answers of leio-code cost a model, with the data plane and without it.

    python integrations/leio-code/benchmark.py --leio "$LEIO_CODE" --callers-of <symbol> [--sql cpp/build/arrow_mcp_server] <repository>

It copies the repository, indexes the copy with the real leio-code, and asks the same questions in each of these ways:

- command: `leio-code ... --json`, whose output is what a model reads that runs the command itself
- rows:    integrations/leio-code, asked by a client without the data plane, with the limit on its answers taken away, so
           that all rows are in the message. With the limit, 65536 bytes of rows are the most
- handle:  the same server, asked by a client with the data plane. The time is until the table is in its memory
- bridge:  the same server behind integrations/qwen-code. The time is until the bridge has the table

"Context" is the length of what the model reads, as JSON: the summary and structuredContent. The rows that such a client
gets a second time as text are not counted twice. Every way has to give the same
number of rows, or the run fails. A time is the median of --runs, after one that is not counted. With --sql, a question
about the symbols is answered by SQL over their handle.

Not compared: leio-code's own MCP server, which chooses and ranks a small context and so answers another question.
"""

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import anyio
from mcp import Client, StdioServerParameters

from mcp_arrow import DataClient

ROOT = Path(__file__).resolve().parents[2]
SERVER = Path(__file__).with_name("server.py")


def size(result) -> int:
    answer = result.model_dump(mode="json", by_alias=True, exclude_none=True, include={"content", "structured_content"})
    answer["content"] = answer["content"][:1]
    return len(json.dumps(answer, ensure_ascii=False, separators=(",", ":")).encode())


def run(command: str, root: Path, *args: str) -> tuple[dict, int, float]:
    began = time.perf_counter()
    done = subprocess.run([command, *args, "--repo", str(root), "--json"], capture_output=True, text=True, cwd=root)
    took = time.perf_counter() - began
    if done.returncode != 0:
        sys.exit(f"leio-code {' '.join(args)} ended with {done.returncode}: {done.stderr[-500:]}")
    text = done.stdout[done.stdout.index("{"):].strip()
    return json.loads(text), len(text.encode()), took


def questions(symbol: str) -> list[dict]:
    """`command` is there where leio-code has the same question, and `rows` says how many rows its answer stands for."""
    def both(data: dict) -> int:
        return len(data["entities"]) + len(data["evidence"])
    return [
        {"name": "every symbol", "tool": "symbols", "args": {"limit": 200000}},
        {"name": "functions with \"test\" in the name", "tool": "symbols", "args": {"name": "test", "kind": "function", "limit": 200000}},
        {"name": "every section of the wiki", "tool": "articles", "args": {"limit": 5000}},
        {"name": "dead code", "tool": "graph", "args": {"kind": "dead-code", "needle": ""}, "command": ["graph", "dead-code"], "rows": both},
        {"name": f"callers of {symbol}", "tool": "graph", "args": {"kind": "callers-of", "needle": symbol}, "command": ["graph", "callers-of", symbol], "rows": both},
    ]


async def timed(runs: int, ask):
    await ask()
    times = []
    for _ in range(runs):
        began = time.perf_counter()
        answer = await ask()
        times.append(time.perf_counter() - began)
    return answer, statistics.median(times)


async def measure(options, root: Path) -> dict:
    env = {**os.environ, "LEIO_REPO": str(root), "LEIO_BIN": options.leio}
    server = StdioServerParameters(command=sys.executable, args=[str(SERVER)], env=env)
    target = {"name": "leio", "command": sys.executable, "args": [str(SERVER)], "env": {k: env[k] for k in ("LEIO_REPO", "LEIO_BIN", "PYTHONPATH", "HOME") if k in env}}
    bridge = StdioServerParameters(command="node", args=["--import", "tsx", "integrations/qwen-code/src/server.ts"], cwd=str(ROOT), env={**os.environ, "ARROW_TARGETS": json.dumps([target])})
    asked = questions(options.callers_of)
    for question in asked:
        question["ways"] = {}

    def same(question, way, rows):
        question.setdefault("count", rows)
        if rows != question["count"]:
            sys.exit(f"{question['name']}: {way} has {rows} rows, and another way {question['count']}")

    def note(question, way, context, took, rows):
        same(question, way, rows)
        question["ways"][way] = {"context_bytes": context, "ms": round(took * 1000, 1)}

    for question in asked:
        if "command" in question:
            async def ask(question=question):
                return run(options.leio, root, *question["command"])
            (data, context, _), took = await timed(options.runs, ask)
            note(question, "command", context, took, question["rows"](data))

    whole = StdioServerParameters(command=server.command, args=server.args, env={**env, "LEIO_ANSWER_MAX_BYTES": str(2**40)})
    async with Client(whole) as client:
        for question in asked:
            answer, took = await timed(options.runs, lambda q=question: client.call_tool(q["tool"], q["args"]))
            note(question, "rows", size(answer), took, len(answer.structured_content["rows"]))

    sql = None
    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        for question in asked:
            async def ask(question=question):
                found = await arrow.call_tool(client, question["tool"], question["args"])
                table = await found.table()
                if found.handle:
                    await arrow.release(client, found)
                return found, table
            (found, table), took = await timed(options.runs, ask)
            note(question, "handle", size(found.result), took, table.num_rows if table is not None else 0)  # an answer without rows has no table
            question["table_bytes"] = table.nbytes if table is not None else 0
        held = await arrow.call_tool(client, "symbols", {"limit": 200000})
        if options.sql and not held.handle:
            print("The symbols are few enough to be in the message, so there is no handle to ask in SQL. --sql is left out.", file=sys.stderr)
        elif options.sql:
            async with Client(StdioServerParameters(command=options.sql, args=[], env=dict(os.environ)), extensions=[arrow]) as other:
                statement = "select language, kind, count(*) as n from symbols group by all order by n desc limit 10"
                found, took = await timed(options.runs, lambda: arrow.call_tool(other, "query_handles", {"tables": {"symbols": held.handle}, "sql": statement}))
                if found.result.is_error:
                    sys.exit(found.result.content[0].text)
                sql = {"statement": statement, "context_bytes": size(found.result), "ms": round(took * 1000, 1)}

    if not options.no_bridge:
        async with Client(bridge) as client:
            with anyio.fail_after(60):
                while not any(tool.name == "leio__symbols" for tool in (await client.list_tools(cache_mode="bypass")).tools):
                    await anyio.sleep(0.1)
            for question in asked:
                answer, took = await timed(options.runs, lambda q=question: client.call_tool("leio__" + q["tool"], q["args"]))
                said = answer.structured_content
                note(question, "bridge", size(answer), took, said["rowCount"] if "localHandle" in said else len(said["rows"]))
    for question in asked:
        for name in ("rows", "command"):
            question.pop(name, None)
    return {"questions": asked, **({"sql": sql} if sql else {})}


def table_of(found: dict) -> str:
    def cell(question, way):
        measured = question["ways"].get(way)
        return f"{measured['context_bytes']:,} B, {measured['ms']:,.0f} ms" if measured else ""
    ways = [way for way in ("command", "rows", "handle", "bridge") if any(way in q["ways"] for q in found["questions"])]
    lines = ["| Question | Rows | " + " | ".join(ways) + " |", "|---|---:|" + "---:|" * len(ways)]
    lines += [f"| {q['name']} | {q['count']:,} | " + " | ".join(cell(q, way) for way in ways) + " |" for q in found["questions"]]
    return "\n".join(lines)


def processor() -> str:
    try:
        return next(line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name"))
    except (OSError, StopIteration):
        return platform.processor() or platform.machine()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("repository", type=Path)
    parser.add_argument("--leio", default=os.environ.get("LEIO_CODE"), help="the leio-code command (default: $LEIO_CODE)")
    parser.add_argument("--callers-of", required=True, help="the symbol whose callers are asked for")
    parser.add_argument("--sql", help="arrow_mcp_server, for a question in SQL over the symbols")
    parser.add_argument("--no-bridge", action="store_true", help="leave integrations/qwen-code out, which needs Node and `npm ci`")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--json", type=Path, help="write all that was measured here as well")
    options = parser.parse_args()
    if not options.leio:
        parser.error("name the command with --leio or LEIO_CODE: integrations/leio-code/fetch_leio_code.py downloads it")
    options.leio = str(Path(options.leio).resolve())
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve() / options.repository.resolve().name
        # leio-code writes into the repository that it indexes, so that is a copy, without what is not source.
        shutil.copytree(options.repository, root, symlinks=True, ignore=shutil.ignore_patterns(".git", ".leio-code", "node_modules", "target", "build", "build-*", "__pycache__", ".claude"))
        _, _, indexing = run(options.leio, root, "index")
        compiled, _, compiling = run(options.leio, root, "knowledge", "compile")
        run(options.leio, root, "graph", "callers-of", options.callers_of)  # the first question makes the graph
        found = anyio.run(measure, options, root)
    version = subprocess.run([options.leio, "--version"], capture_output=True, text=True, check=True).stdout.strip()
    found |= {"repository": root.name, "version": version, "machine": f"{processor()}, {os.cpu_count()} CPUs, {platform.system()}", "runs": options.runs,
              "index_ms": round(indexing * 1000), "compile_ms": round(compiling * 1000), "wiki": compiled["summary"]}
    print(f"{found['repository']}, {found['version']}, {found['machine']}, median of {options.runs}")
    print(f"index {found['index_ms']:,} ms, wiki {found['compile_ms']:,} ms ({found['wiki']})\n")
    print(table_of(found))
    if "sql" in found:
        print(f"\nSQL over the handle of every symbol: {found['sql']['context_bytes']:,} B, {found['sql']['ms']:,.0f} ms: {found['sql']['statement']}")
    if options.json:
        options.json.write_text(json.dumps(found, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
