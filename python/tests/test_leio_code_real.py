"""integrations/leio-code against the real leio-code, which LEIO_CODE names: integrations/leio-code/fetch_leio_code.py
downloads it. What the server hands out is compared with what the command itself answers, and with the files that it writes.
test_leio_code.py holds what the server makes of answers that leio-code gives seldom or not at all.
"""

import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

import anyio
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python/tests"))
from leio_repository import EACH, FILES, SECTIONS, index, leio, write_repository  # noqa: E402

from mcp_arrow import DataClient  # noqa: E402
from mcp_arrow.leio_fetch import LEANBC_ARROW, LEIO_CODE, fetch  # noqa: E402

LEIO = os.environ.get("LEIO_CODE")
SERVER = ROOT / "integrations/leio-code/server.py"
pytestmark = [pytest.mark.anyio, pytest.mark.skipif(not LEIO, reason="LEIO_CODE does not name the leio-code command")]


@pytest.fixture(scope="module")
def repo(tmp_path_factory):
    root = tmp_path_factory.mktemp("leio") / "orders"
    write_repository(root)
    index(LEIO, root)
    return root


@pytest.fixture
def server(repo):
    return StdioServerParameters(command=sys.executable, args=[str(SERVER)], env={**os.environ, "LEIO_REPO": str(repo), "LEIO_BIN": LEIO})


async def asked(arrow, client, tool, arguments):
    found = await arrow.call_tool(client, tool, arguments)
    assert not found.result.is_error, found.result.content[0].text
    return found, await found.table()


async def test_every_symbol_comes_out_of_band_as_leio_code_wrote_it(repo, server):
    arrow = DataClient()
    with pa.memory_map(str(repo / ".leio-code/search.arrow")) as source:
        written = pa.ipc.open_file(source).read_all()
    async with Client(server, extensions=[arrow]) as client:
        found, table = await asked(arrow, client, "symbols", {})
        assert found.handle and "rows" not in found.result.structured_content and table.equals(written)
        steps = table.filter(pc.starts_with(table["name"], "step_"))
        assert steps.num_rows == FILES * EACH and set(steps["kind"].to_pylist()) == {"function"}
        _, some = await asked(arrow, client, "symbols", {"name": "STEP_7_", "kind": "function", "language": "rust", "path_contains": "part_7"})
        assert sorted(some["name"].to_pylist()) == sorted(f"step_7_{n}" for n in range(EACH))
        _, python = await asked(arrow, client, "symbols", {"language": "python"})
        assert python["name"].to_pylist() == ["read_orders"]


async def test_every_section_of_the_wiki_is_served(repo, server):
    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        found, table = await asked(arrow, client, "articles", {"limit": 5000})
        assert found.handle and table.num_rows == SECTIONS + 1
        _, one = await asked(arrow, client, "articles", {"text": "step_19_19`"})
        assert one.num_rows == sum(n % FILES == 19 and n % EACH == 19 for n in range(SECTIONS)) > 0


async def test_every_statement_that_leio_code_writes_can_be_read(repo, server):
    async with Client(server) as client:
        answer = await client.call_tool("triples", {"limit": 50000})
        # Read after the answer: it was made from a file that leio-code has just written, with new names for blank nodes.
        lines = [line for line in (repo / ".leio-code/exports/knowledge-v1/formal.nq").read_text(encoding="utf-8").splitlines() if line.strip()]
        rows = answer.structured_content["rows"]
        assert answer.structured_content["unread_lines"] == 0 and len(rows) == len(lines)
        # Each of them can be written again as it stood in the file.
        assert [" ".join(filter(None, (r["s"], r["p"], r["o"], r["graph"]))) + " ." for r in rows] == lines
        assert any(r["o"].startswith("<<(") for r in rows)  # a statement about a statement, which RDF 1.2 has


@pytest.mark.parametrize("kind, needle", [
    ("callers-of", "shared_total"), ("callees-of", "step_3_4"), ("callsites-of", "shared_total"), ("symbols-in", "src/part_5.rs"), ("imports-in", "src/part_5.rs"),
    ("importers-of", "crate::shared::shared_total"), ("resolved-imports-in", "src/part_5.rs"), ("resolved-importers-of", "src/shared.rs"), ("dead-code", ""), ("callers-of", "not_there"),
])
async def test_the_graph_answers_as_the_command_does(repo, server, kind, needle):
    said = leio(LEIO, repo, "graph", kind, *([needle] if needle else []))
    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        found, table = await asked(arrow, client, "graph", {"kind": kind, "needle": needle})
    rows = table.to_pylist()
    assert found.result.content[0].text == said["summary"] and found.result.structured_content["warnings"] == said["warnings"]
    assert [json.loads(row["entity_json"]) for row in rows if row.get("entity_json")] == said["entities"]
    evidence = [row["evidence"] for row in rows if row.get("evidence")]
    assert [e if isinstance(said["evidence"][i], str) else json.loads(e) for i, e in enumerate(evidence)] == said["evidence"]
    assert len(rows) == len(said["entities"]) + len(said["evidence"])
    if kind == "callers-of" and needle == "shared_total":
        assert {row["name"] for row in rows if row.get("name")} == {f"step_{f}_0" for f in range(FILES)}
    if kind == "dead-code":
        # Only what no file imports counts as dead: each of the Rust files is a module of lib.rs.
        assert [row["symbol_name"] for row in rows if row.get("symbol_name")] == ["read_orders"]


async def test_sparql_and_explain_answer_as_the_command_does(repo, server):
    query = "SELECT ?s ?p ?o WHERE { ?s ?p ?o FILTER(!isBlank(?s)) } ORDER BY ?s ?p ?o"  # a blank node has another name each time
    bindings, explained = leio(LEIO, repo, "knowledge", "sparql", query), leio(LEIO, repo, "knowledge", "explain", "wiki_heading_to_lattice")
    assert explained["meta"]["grounded"] is True and bindings["entities"]
    async with Client(server) as client:
        answer = await client.call_tool("sparql", {"query": query})
        assert [{k: v for k, v in row.items() if v is not None} for row in answer.structured_content["rows"]] == bindings["entities"]
        grounded = (await client.call_tool("explain", {"needle": "wiki_heading_to_lattice"})).structured_content
        assert (grounded["grounded"], grounded["confidence"], grounded["summary"], grounded["entities"]) == (True, explained["confidence"], explained["summary"], explained["entities"])
        refused = (await client.call_tool("explain", {"needle": "nothing of that name"})).structured_content
        assert refused["grounded"] is False and refused["summary"].startswith("refused")


@pytest.fixture
def fresh(tmp_path):
    """A repository that nobody has indexed, and the server on it."""
    root = tmp_path / "orders"
    write_repository(root)
    return root, StdioServerParameters(command=sys.executable, args=[str(SERVER)], env={**os.environ, "LEIO_REPO": str(root), "LEIO_BIN": LEIO})


async def test_answers_are_of_the_code_as_it_is_now(fresh):
    """Nobody indexes by hand, and one server goes through edits, as it does beside an agent that writes code."""
    root, server = fresh
    async with Client(server) as client:
        async def names(name):
            answer = await client.call_tool("symbols", {"name": name})
            assert not answer.is_error and answer.structured_content["refreshed"] is True, answer.content[0].text
            return [row["name"] for row in answer.structured_content["rows"]]
        assert await names("read_orders") == ["read_orders"] and await names("write_orders") == []
        (root / "tools/report.py").write_text("def write_orders(path):\n    return path\n", encoding="utf-8")
        assert await names("write_orders") == ["write_orders"] and await names("read_orders") == []
        assert (await client.call_tool("articles", {"text": "refund"})).structured_content["rows"] == []
        (root / "docs/refunds.md").write_text("# Refunds\n\nA refund calls `write_orders`.\n", encoding="utf-8")
        assert [row["title"] for row in (await client.call_tool("articles", {"text": "refund"})).structured_content["rows"]] == ["Refunds"]
        found = await client.call_tool("sql", {"query": "select s.name from symbols s join articles a on contains(a.body, '`' || s.name || '`') where a.title = 'Refunds'"})
        assert found.structured_content["rows"] == [{"name": "write_orders"}]


async def test_a_client_without_the_data_plane_is_not_flooded(repo, server):
    async with Client(server) as client:
        answer = await client.call_tool("symbols", {})
        said = answer.structured_content
        total = FILES * EACH + 1
        assert said["truncated"] is True and said["totalRows"] >= total and 100 < len(said["rows"]) < said["totalRows"]
        assert len(json.dumps(said["rows"], separators=(",", ":"), ensure_ascii=False).encode()) <= 65536
        # Some hosts give the model the text alone, so the rows are there too, a line for each.
        assert [json.loads(line) for line in answer.content[1].text.splitlines()] == said["rows"]
        assert f"the first {len(said['rows'])} of {said['totalRows']}" in answer.content[0].text and "`sql`" in answer.content[0].text
        few = await client.call_tool("symbols", {"language": "python"})
        assert "truncated" not in few.structured_content and len(few.structured_content["rows"]) == 1
    limited = StdioServerParameters(command=server.command, args=server.args, env={**server.env, "LEIO_ANSWER_MAX_BYTES": "300"})
    async with Client(limited) as client:
        assert len((await client.call_tool("symbols", {})).structured_content["rows"]) == 1
        none = await client.call_tool("articles", {"text": "step_19_19`"})
        assert none.structured_content["rows"] == [] and "one row alone" in none.content[0].text


async def test_sql_answers_what_no_single_tool_does(repo, server):
    async with Client(server) as client:
        async def ask(query, **graph):
            answer = await client.call_tool("sql", {"query": query, **graph})
            return answer.content[0].text if answer.is_error else answer.structured_content["rows"]
        assert await ask("select language, count(*) as n from symbols where kind = 'function' group by language order by n desc") == [{"language": "rust", "n": FILES * EACH + 1}, {"language": "python", "n": 1}]
        assert (await ask("select count(*) as n from triples where p like '%coherence%'"))[0]["n"] >= 2
        # What the graph answers is a table too: which callers of shared_total does the documentation name?
        named = await ask("select distinct g.name from graph g join articles a on contains(a.body, '`' || g.name || '`') order by 1", graph_kind="callers-of", graph_needle="shared_total")
        assert [row["name"] for row in named] == sorted({f"step_{n % FILES}_{n % EACH}" for n in range(SECTIONS) if n % EACH == 0})
        # Two columns with one name are two columns: symbols and articles both have kind and line.
        assert await ask("select 1 as x, 2 as x, 3 as x_2, 4 as x") == [{"x": 1, "x_3": 2, "x_2": 3, "x_4": 4}]
        both = (await ask("select s.name, s.line, a.line from symbols s, articles a where s.name = 'read_orders' and a.title = 'Step 2'"))[0]
        assert set(both) == {"name", "line", "line_2"} and both["line"] == 4 and both["line_2"] > 4
        # A mistake is said as the engine says it, and names the tables.
        assert "nowhere" in await ask("select * from nowhere") and "symbols" in await ask("select * from nowhere")
        # It reads these tables and nothing else: no file, no network, no variable of the server, and nothing of a call before.
        for query in ("select * from read_csv('/etc/hostname')", "select * from '/etc/hostname'", "copy symbols to '/tmp/leio-code-sql.csv'", "attach '/tmp/leio-code-sql.db' as other",
                      "attach ':memory:.wal' as w", "copy symbols to ':memory:.wal'", "install httpfs", "load httpfs", "set enable_external_access = true", "set disabled_filesystems = ''", "select * from REPO", "select * from _CACHE"):
            refused = await client.call_tool("sql", {"query": query})
            assert refused.is_error, (query, refused.structured_content)
        assert not os.path.exists("/tmp/leio-code-sql.csv") and not os.path.exists("/tmp/leio-code-sql.db")
        # Each of the settings has taken, in whatever order this DuckDB would have taken them together.
        names = ("temp_directory", "threads", "python_enable_replacements", "autoinstall_known_extensions", "autoload_known_extensions", "enable_external_access", "lock_configuration")
        set_to = {row["name"]: row["value"] for row in await ask(f"select name, value from duckdb_settings() where name in {names}")}
        assert set_to == {"temp_directory": "", "threads": "2", "python_enable_replacements": "false", "autoinstall_known_extensions": "false", "autoload_known_extensions": "false",
                          "enable_external_access": "false", "lock_configuration": "true"}  # disabled_filesystems reads as empty; that it holds is seen above
        await ask("create table kept as select 1 as n")
        assert "kept" in await ask("select * from kept")


async def test_sql_about_a_graph_answer_without_rows_is_an_answer_without_rows(fresh):
    """A repository with no dead code: the example of the README gives no row there, and no error."""
    root, server = fresh
    (root / "tools/report.py").unlink()
    join = "select distinct g.symbol_name, g.file, a.source_path from graph g join articles a on contains(a.body, '`' || g.symbol_name || '`')"
    async with Client(server) as client:
        for arguments in ({"query": join, "graph_kind": "dead-code"}, {"query": "select name, path, line + 1 as next from graph where name is not null", "graph_kind": "callers-of", "graph_needle": "not_there"}):
            answer = await client.call_tool("sql", arguments)
            assert not answer.is_error and answer.structured_content["rows"] == [], answer.content[0].text


async def test_sql_ends_when_it_takes_too_long_or_gives_too_much(repo, server):
    short = StdioServerParameters(command=server.command, args=server.args, env={**server.env, "LEIO_SQL_SECONDS": "1"})
    async with Client(short) as client:
        slow = await client.call_tool("sql", {"query": "select count(*) as n from range(1000000) a, range(1000000) b where (a.range * b.range) % 7 = 3"})
        assert slow.is_error and "1 second" in slow.content[0].text
        many = await client.call_tool("sql", {"query": "select * from range(20000000)"})
        assert many.structured_content["truncated"] is True and "more than" in many.content[0].text
        assert (await client.call_tool("sql", {"query": "select 1 as n"})).structured_content["rows"] == [{"n": 1}]
    # What is held for a client that fetches it is no more than the limit either.
    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        found, table = await asked(arrow, client, "sql", {"query": "select repeat('x', 20000) as text from range(6000)"})
        assert found.result.structured_content["truncated"] is True and 60 * 2**20 < table.nbytes <= 64 * 2**20


@pytest.mark.skipif(shutil.which("node") is None or not (ROOT / "node_modules").exists(), reason="needs node and node_modules")
async def test_behind_the_typescript_bridge_the_rows_stay_out_of_the_answer(repo, tmp_path):
    """A client without the data plane, as Qwen Code is, gets a summary and a handle, and reads what it needs."""
    target = {"name": "leio", "command": sys.executable, "args": [str(SERVER)], "env": {"LEIO_REPO": str(repo), "LEIO_BIN": LEIO, **{k: os.environ[k] for k in ("PYTHONPATH",) if k in os.environ}}}
    bridge = StdioServerParameters(command="node", args=["--import", "tsx", "integrations/qwen-code/src/server.ts"], cwd=str(ROOT),
                                   env={**os.environ, "ARROW_TARGETS": json.dumps([target]), "ARROW_EXPORT_DIR": str(tmp_path)})
    with pa.memory_map(str(repo / ".leio-code/search.arrow")) as source:
        written = pa.ipc.open_file(source).read_all()
    async with Client(bridge) as client:
        for _ in range(100):
            if any(tool.name == "leio__symbols" for tool in (await client.list_tools(cache_mode="bypass")).tools):
                break
            await anyio.sleep(0.1)
        answer = await client.call_tool("leio__symbols", {})
        said = answer.structured_content
        assert said["rowCount"] == written.num_rows and len(answer.model_dump_json()) < 8000
        last = (await client.call_tool("arrow_slice", {"handle": said["localHandle"], "offset": written.num_rows - 1})).structured_content["rows"]
        assert last == written.slice(written.num_rows - 1).to_pylist()
        await client.call_tool("arrow_export", {"handle": said["localHandle"], "path": "symbols.arrow"})
        with pa.memory_map(str(tmp_path / "symbols.arrow")) as source:
            assert pa.ipc.open_file(source).read_all().equals(written)
        failed = await client.call_tool("leio__graph", {"kind": "no-such-kind", "needle": "x"})
        assert failed.is_error and "no-such-kind" in failed.content[0].text


@pytest.mark.skipif(shutil.which("node") is None or not (ROOT / "node_modules").exists(), reason="needs node and node_modules")
def test_the_benchmark_runs_in_every_way_also_behind_the_typescript_bridge(repo, tmp_path):
    """It ends with an error when two ways do not give the same rows. What is compared here is sizes: times are for a quiet machine."""
    done = subprocess.run([sys.executable, str(ROOT / "integrations/leio-code/benchmark.py"), "--leio", LEIO, "--callers-of", "shared_total", "--runs", "1",
                           "--json", str(tmp_path / "found.json"), str(repo)], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr[-1000:]
    found = json.loads((tmp_path / "found.json").read_text(encoding="utf-8"))
    every = found["questions"][0]
    assert every["count"] > FILES * EACH and set(every["ways"]) == {"rows", "handle", "bridge"}
    assert every["ways"]["rows"]["context_bytes"] > 200_000 and every["ways"]["handle"]["context_bytes"] < 2000 and every["ways"]["bridge"]["context_bytes"] < 4000
    assert set(found["questions"][3]["ways"]) == {"command", "rows", "handle", "bridge"} and "| every symbol |" in done.stdout


async def test_nothing_has_to_be_installed_beside_the_package(tmp_path):
    """No LEIO_BIN, none on PATH and none at home: the server has its own, here from the place where it keeps it."""
    root, kept = tmp_path / "orders", tmp_path / "cache/mcp-arrow"
    write_repository(root)
    kept.mkdir(parents=True)
    shutil.copy2(LEIO, kept / f"{LEIO_CODE.version}-{LEIO_CODE.files[(platform.system(), platform.machine())][0]}")
    env = {**{name: value for name, value in os.environ.items() if name not in ("LEIO_BIN", "LEIO_REPO")}, "PATH": os.defpath, "HOME": str(tmp_path), "XDG_CACHE_HOME": str(tmp_path / "cache")}
    command = [sys.executable, "-m", "mcp_arrow.leio"]
    said = subprocess.run([*command, "--where"], cwd=root, env=env, capture_output=True, text=True, check=True).stdout
    assert str(root) in said and LEIO_CODE.version in said and str(kept) in said
    async with Client(StdioServerParameters(command=command[0], args=command[1:], env=env, cwd=str(root))) as client:
        answer = await client.call_tool("sql", {"query": "select name from symbols where language = 'python'"})
        assert answer.structured_content["rows"] == [{"name": "read_orders"}], answer.content[0].text


def test_the_command_is_the_version_that_is_fetched():
    assert LEIO_CODE.version in subprocess.run([LEIO, "--version"], capture_output=True, text=True, check=True).stdout


def test_the_released_leanbc_arrow_is_the_one_that_was_read(tmp_path):
    """Downloads it. What it says of Lean is tested where it is made, and `lean_proofs` with a stand-in."""
    command = fetch(tmp_path, LEANBC_ARROW)
    (tmp_path / "Nothing.olean").write_bytes(b"no module")
    said = subprocess.run([command, str(tmp_path / "Nothing.olean")], capture_output=True, check=False)
    assert said.returncode == 1 and said.stdout == b"" and said.stderr.startswith(b"leanbc-arrow: ")
