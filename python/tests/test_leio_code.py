"""integrations/leio-code/server.py, which serves a repository that leio-code has indexed.

It runs against an index that is written here, and against a stand-in for the `leio-code` command that answers in the
shape that the server reads. So this holds what the server makes of an answer, and not what leio-code answers.
"""

import json
import os
import stat
import sys
import time
from pathlib import Path

import anyio
import pyarrow as pa
import pytest
from mcp import Client, StdioServerParameters

from mcp_arrow import DataClient

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "integrations/leio-code/server.py"  # the same as `python -m mcp_arrow.leio` and the command leio-sql
pytestmark = [pytest.mark.anyio, pytest.mark.skipif(sys.platform == "win32", reason="the stand-in for leio-code is a script with a first line that names its interpreter")]

# What `leio-code ... --json` prints, by what it is asked. {"sleep": seconds} waits first.
STAND_IN = r'''#!{python}
import json, sys, time
args = sys.argv[1:]
assert args[-3:-1] == ["--repo", {repo!r}] and args[-1] == "--json", args
asked = args[:-3]
if asked in (["status"], ["knowledge", "compile"]):
    print("{{}}")
elif asked[:2] == ["graph", "callers-of"] and asked[2] == "slow":
    time.sleep(3)
    print(json.dumps({{"summary": "slow", "entities": [], "evidence": []}}))
elif asked[:2] == ["graph", "callers-of"]:
    print("a line that is no JSON")
    print(json.dumps({{
        "summary": "2 callers of " + asked[2],
        "entities": [{{"name": "f", "path": "a.rs", "line": 10, "tags": ["x", "y"]}}, {{"name": "g", "path": "b.rs", "line": "unknown"}}],
        "evidence": ["a.rs:10 calls " + asked[2], {{"file": "b.rs", "why": "imports it"}}],
        "warnings": ["the index is 3 days old"],
    }}))
    print("and something after it")
elif asked[:2] == ["graph", "dead-code"]:
    print("leio-code: the index is locked", file=sys.stderr)
    sys.exit(3)
elif asked[:2] == ["knowledge", "sparql"]:
    print(json.dumps({{"summary": "2 bindings", "entities": [{{"s": "a"}}, {{"s": "b", "label": "B"}}], "meta": {{"grounded": True}}}}))
elif asked[:2] == ["knowledge", "explain"] and asked[2] == "everything":
    many = [{{"name": "entity %d" % n, "about": "x" * 200}} for n in range(5000)]
    print(json.dumps({{"summary": "a long answer", "confidence": 0.9, "entities": many, "evidence": ["e %d" % n for n in range(5000)], "meta": {{"grounded": True, "reasoning": ["step"] * 400}}}}))
elif asked[:2] == ["knowledge", "explain"] and asked[2] == "one long text":
    print(json.dumps({{"summary": "s" * 9000, "confidence": 0.9, "entities": [{{"name": "first", "body": {{"text": ["b" * 1000000]}}}}], "evidence": ["short"], "meta": {{"grounded": True}}}}))
elif asked[:2] == ["knowledge", "explain"] and asked[2] == "many long texts":
    print(json.dumps({{"summary": "s", "confidence": 0.9, "entities": [{{"name": "e%d" % n, "body": "b" * 1900}} for n in range(40)], "evidence": ["short"], "meta": {{"grounded": True}}}}))
elif asked[:2] == ["knowledge", "explain"]:
    print(json.dumps({{"summary": "bound", "confidence": 0.92, "entities": [{{"name": "one"}}], "evidence": ["e"], "meta": {{"grounded": True, "functors": ["wiki_heading_to_lattice"]}}}}))
else:
    sys.exit("unexpected: %r" % (asked,))
'''

QUADS = r'''<http://w/a> <http://w/cites> <http://w/b> <http://w/graph> .
<http://w/a> <http://w/title> "two words" <http://w/graph> .
<http://w/a> <http://w/title> "dois"@pt-BR <http://w/graph> .
<http://w/b> <http://w/cites> <http://w/c> .
<http://w/b> <http://w/title> "in the default graph" .
_:n1 <http://w/count> "3"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://w/r> <http://w/reifies> <<( <http://w/a> <http://w/title> "two words" )>> .
# a comment

<http://w/c> <http://w/title> "say \"hi\" now" _:g1 .
this line is no statement
'''


@pytest.fixture
def indexed(tmp_path):
    """A repository as leio-code leaves it, with the command beside it. Returns how to start the server on it."""
    repo = tmp_path / "repo"
    exports = repo / ".leio-code/exports/knowledge-v1"
    exports.mkdir(parents=True)
    symbols = pa.table({
        "name": ["lower_option", "Lower_Other", "parse"], "kind": ["function", "function", "struct"],
        "language": ["rust", "rust", "python"], "path": ["src/lower.rs", "src/other.rs", "tools/parse.py"],
    })
    with pa.OSFile(str(repo / ".leio-code/search.arrow"), "wb") as sink, pa.ipc.new_file(sink, symbols.schema) as writer:
        writer.write_table(symbols)
    articles = pa.table({"topic": ["lowering", "parsing"], "title": ["How options are lowered", "The parser"], "body": ["Patterns first.", "It reads tokens."]})
    with pa.OSFile(str(exports / "articles.arrow"), "wb") as sink, pa.ipc.new_stream(sink, articles.schema) as writer:
        writer.write_table(articles)
    (exports / "formal.nq").write_text(QUADS, encoding="utf-8")
    command = tmp_path / "leio-code"
    command.write_text(STAND_IN.format(python=sys.executable, repo=str(repo.resolve())), encoding="utf-8")
    command.chmod(command.stat().st_mode | stat.S_IXUSR)

    def parameters(**env):
        return StdioServerParameters(command=sys.executable, args=[str(SERVER)], env={**os.environ, "LEIO_REPO": str(repo), "LEIO_BIN": str(command), **env})

    return parameters


def text_of(result) -> str:
    return result.content[0].text


async def rows_of(arrow, client, tool, arguments):
    found = await arrow.call_tool(client, tool, arguments)
    assert not found.result.is_error, text_of(found.result)
    return (await found.table()).to_pylist(), found.result


async def test_what_is_on_disk_is_served(indexed):
    arrow = DataClient()
    async with Client(indexed(), extensions=[arrow]) as client:
        assert sorted(tool.name for tool in (await client.list_tools()).tools) == ["articles", "explain", "graph", "lean_proofs", "sparql", "sql", "symbols", "triples"]
        rows, result = await rows_of(arrow, client, "symbols", {"name": "lower", "language": "rust"})
        assert [row["name"] for row in rows] == ["lower_option", "Lower_Other"] and text_of(result) == "2 symbols match."
        rows, _ = await rows_of(arrow, client, "articles", {"text": "tokens"})
        assert [row["title"] for row in rows] == ["The parser"]


async def test_every_statement_of_the_formal_graph_is_read_or_counted(indexed):
    """Also those in the default graph, which have three terms and not four."""
    arrow = DataClient()
    async with Client(indexed(), extensions=[arrow]) as client:
        rows, result = await rows_of(arrow, client, "triples", {})
        assert rows == [
            {"s": "<http://w/a>", "p": "<http://w/cites>", "o": "<http://w/b>", "graph": "<http://w/graph>"},
            {"s": "<http://w/a>", "p": "<http://w/title>", "o": '"two words"', "graph": "<http://w/graph>"},
            {"s": "<http://w/a>", "p": "<http://w/title>", "o": '"dois"@pt-BR', "graph": "<http://w/graph>"},
            {"s": "<http://w/b>", "p": "<http://w/cites>", "o": "<http://w/c>", "graph": ""},
            {"s": "<http://w/b>", "p": "<http://w/title>", "o": '"in the default graph"', "graph": ""},
            {"s": "_:n1", "p": "<http://w/count>", "o": '"3"^^<http://www.w3.org/2001/XMLSchema#integer>', "graph": ""},
            {"s": "<http://w/r>", "p": "<http://w/reifies>", "o": '<<( <http://w/a> <http://w/title> "two words" )>>', "graph": ""},
            {"s": "<http://w/c>", "p": "<http://w/title>", "o": '"say \\"hi\\" now"', "graph": "_:g1"},
        ]
        # A count in SQL over what could be read says so as well.
        counted = await arrow.call_tool(client, "sql", {"query": "select count(*) as n from triples"})
        assert (await counted.table())["n"].to_pylist() == [8] and "1 line of formal.nq" in text_of(counted.result) and counted.result.structured_content["unread_lines"] == 1
        other = await client.call_tool("sql", {"query": "select count(*) as n from symbols"})
        assert "formal.nq" not in text_of(other)
        # What is no statement is not left out without a word.
        assert text_of(result) == "8 triples match. 1 line of formal.nq is no statement that this reads, and is left out."
        rows, result = await rows_of(arrow, client, "triples", {"predicate": "CITES", "limit": 1})
        assert len(rows) == 1 and text_of(result).startswith("2 triples match. `limit` keeps the first 1.")


async def test_an_answer_of_the_command_keeps_all_that_it_has(indexed):
    arrow = DataClient()
    async with Client(indexed(), extensions=[arrow]) as client:
        # Entities and evidence have different fields, and one field has a number in one row and a text in another.
        rows, result = await rows_of(arrow, client, "graph", {"kind": "callers-of", "needle": "lower_option"})
        assert [(row["name"], row["line"]) for row in rows[:2]] == [("f", "10"), ("g", "unknown")]
        assert [row["evidence"] for row in rows] == [None, None, "a.rs:10 calls lower_option", '{"file": "b.rs", "why": "imports it"}']
        assert json.loads(rows[0]["entity_json"])["tags"] == ["x", "y"] and text_of(result) == "2 callers of lower_option"
        assert result.structured_content["warnings"] == ["the index is 3 days old"]
        # SQL over that answer says what the command warned of.
        counted = await arrow.call_tool(client, "sql", {"query": "select count(*) as n from graph", "graph_kind": "callers-of", "graph_needle": "lower_option"})
        assert counted.result.structured_content["warnings"] == ["the index is 3 days old"] and "the index is 3 days old" in text_of(counted.result)
        # A variable that the first binding does not have.
        rows, result = await rows_of(arrow, client, "sparql", {"query": "select * where { ?s ?p ?o }"})
        assert rows == [{"s": "a", "label": None}, {"s": "b", "label": "B"}] and result.structured_content["grounded"] is True


async def test_what_goes_wrong_with_the_command_is_said(indexed, tmp_path):
    async with Client(indexed()) as client:
        failed = await client.call_tool("graph", {"kind": "dead-code", "needle": ""})
        assert failed.is_error and "leio-code graph dead-code ended with 3" in text_of(failed) and "the index is locked" in text_of(failed)
        # What begins with a dash would be read as an option of the command.
        for tool, arguments in (("graph", {"kind": "callers-of", "needle": "--repo=/etc"}), ("graph", {"kind": "--help", "needle": "x"}),
                                ("sparql", {"query": "--json"}), ("explain", {"needle": "-h"})):
            refused = await client.call_tool(tool, arguments)
            assert refused.is_error and "begins with a dash" in text_of(refused), (tool, text_of(refused))
    async with Client(indexed(LEIO_BIN=str(tmp_path / "not-there"))) as client:
        missing = await client.call_tool("explain", {"needle": "x"})
        assert missing.is_error and "not-there" in text_of(missing) and "LEIO_BIN" in text_of(missing)
        # What is on disk is served all the same, and the answer says that it may be old.
        old = await client.call_tool("symbols", {"name": "parse"})
        assert not old.is_error and [row["name"] for row in old.structured_content["rows"]] == ["parse"]
        assert "could not be brought up to date" in text_of(old) and "not-there" in text_of(old) and old.structured_content["refreshed"] is False


async def test_an_explanation_is_not_longer_than_a_context_can_take(indexed):
    async with Client(indexed()) as client:
        short = await client.call_tool("explain", {"needle": "one"})
        assert short.structured_content["summary"] == "bound" and short.structured_content["entities"] == [{"name": "one"}] and "left_out" not in short.structured_content
        long = await client.call_tool("explain", {"needle": "everything"})
        said = long.structured_content
        assert len(said["entities"]) == 50 and len(said["evidence"]) == 50 and len(said["reasoning"]) == 50
        assert said["left_out"] == {"entities": 4950, "evidence": 4950, "reasoning": 350}
        assert len(text_of(long)) < 40_000 and "4950" in text_of(long)


async def test_an_explanation_is_bounded_in_its_structured_content_too(indexed):
    async with Client(indexed()) as client:
        # One text that is long is cut, and the answer says how many were.
        one = (await client.call_tool("explain", {"needle": "one long text"})).structured_content
        assert len(json.dumps(one)) < 32_000 and one["evidence"] == ["short"] and one["entities"][0]["name"] == "first"
        cut = one["entities"][0]["body"]["text"][0]
        assert cut.startswith("b" * 2000 + " ...") and "1000000" in cut and one["summary"].startswith("s" * 2000 + " ...")
        assert one["shortened_texts"] == 2 and "left_out" not in one
        # Many that are only together too long: the last of the longest list go, and are counted.
        many = await client.call_tool("explain", {"needle": "many long texts"})
        said = many.structured_content
        assert len(json.dumps(said)) < 32_000 and len(text_of(many)) <= 33_000 and said["evidence"] == ["short"] and "shortened_texts" not in said
        kept = len(said["entities"])
        assert 10 < kept < 20 and [e["name"] for e in said["entities"]] == [f"e{n}" for n in range(kept)] and said["left_out"] == {"entities": 40 - kept}


async def test_a_slow_question_does_not_stop_the_others(indexed):
    async with Client(indexed()) as client:
        took = {}

        async def ask(name, tool, arguments):
            began = time.monotonic()
            await client.call_tool(tool, arguments)
            took[name] = time.monotonic() - began

        async with anyio.create_task_group() as both:
            both.start_soon(ask, "slow", "graph", {"kind": "callers-of", "needle": "slow"})
            await anyio.sleep(0.5)
            both.start_soon(ask, "quick", "symbols", {"name": "parse"})
        assert took["slow"] >= 3 and took["quick"] < 1.5, took
