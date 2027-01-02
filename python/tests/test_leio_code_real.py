"""integrations/leio-code against the real leio-code, which LEIO_CODE names: integrations/leio-code/fetch_leio_code.py
downloads it. What the server hands out is compared with what the command itself answers, and with the files that it writes.
test_leio_code.py holds what the server makes of answers that leio-code gives seldom or not at all.
"""

import json
import os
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
    lines = [line for line in (repo / ".leio-code/exports/knowledge-v1/formal.nq").read_text(encoding="utf-8").splitlines() if line.strip()]
    async with Client(server) as client:
        answer = await client.call_tool("triples", {"limit": 50000})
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


def test_the_command_is_the_version_that_is_fetched():
    sys.path.insert(0, str(ROOT / "integrations/leio-code"))
    from fetch_leio_code import VERSION
    assert VERSION in subprocess.run([LEIO, "--version"], capture_output=True, text=True, check=True).stdout
