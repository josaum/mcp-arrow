"""Lean in the server of leio-code. lean_project/ is a small project with the .ilean files that Lean 4.36.0 wrote of it.

leanbc-arrow is a stand-in here: it prints what the real one (leanbc at 1004052) said of the module Orders.Refund.
"""

import json
import os
import shutil
import stat
import sys
from pathlib import Path

import pytest
from mcp import Client, StdioServerParameters

from mcp_arrow.leio_lean import Lean, declarations, plain_name, without_comments

PROJECT = Path(__file__).parent / "lean_project"
LEANBC = r'''#!{python}
import sys, pathlib
import pyarrow as pa
entry, *libraries = sys.argv[1:]
with open({log!r}, "a") as log:
    log.write(entry + "\n")
if pathlib.Path(libraries[0], "broken").exists():
    print("declaration Orders.Refund.helper_eq: type mismatch", file=sys.stderr)
    sys.exit(1)
assert entry.endswith("Orders/Refund.olean") and libraries[-1].endswith("sysroot/lib/lean"), sys.argv
rows = [("Orders.Refund.fee", False, False, True), ("Orders.Refund.uses_helper", True, True, False), ("Orders.Refund.helper_eq", True, True, False), ("_private.Orders.Refund.0.Orders.Refund.helper", False, False, False),
        ("Orders.Refund.fee_self", True, False, True), ("Orders.refund_zero", True, False, False), ("Orders.Refund.fee.made_up", False, False, False)]
table = pa.table({{"const_id": pa.array(range(len(rows)), pa.uint32()), "name": [r[0] for r in rows], "theorem": [r[1] for r in rows], "dag_nodes": pa.array([1] * len(rows), pa.uint32()),
                  "flags": pa.array([0] * len(rows), pa.uint16()), "standard_axiom": [False] * len(rows), "custom_axiom": [r[3] for r in rows], "sorry": [r[2] for r in rows]}})
table = table.replace_schema_metadata({{"leanbc.format": "entry-digests-v1", "leanbc.verified": "66322", "leanbc.entries": str(len(rows))}})
with pa.ipc.new_stream(sys.stdout.buffer, table.schema) as out:
    out.write_table(table)
'''


@pytest.fixture
def project(tmp_path):
    """The project as `lake build` leaves it."""
    root = tmp_path / "proj"
    library = root / ".lake/build/lib/lean/Orders"
    library.mkdir(parents=True)
    (root / "Orders").mkdir()
    for module in ("Basic", "Refund"):
        shutil.copy(PROJECT / f"Orders/{module}.lean", root / "Orders")
        os.utime(root / f"Orders/{module}.lean", (1_700_000_000, 1_700_000_000))
        shutil.copy(PROJECT / f"Orders/{module}.ilean", library)
        (library / f"{module}.olean").write_bytes(b"compiled")
    return root


def rows(table, *columns):
    return [tuple(row[column] for column in columns) for row in table.to_pylist()]


def test_the_names_are_those_of_lean(project):
    now = Lean(project).read()
    assert (now.files, now.built, sorted(now.modules)) == (2, 2, ["Orders.Basic", "Orders.Refund"])
    assert rows(now.declarations, "name", "kind", "line", "has_sorry", "private") == [
        ("Orders.total", "def", 6, False, False), ("Orders.total_nil", "theorem", 8, False, False), ("Orders.Order", "structure", 10, False, False), ("Orders.State", "inductive", 15, False, False),
        ("Orders.trusted_rate", "axiom", 17, False, False), ("Orders.refund_zero", "theorem", 4, False, False), ("Orders.Refund.helper", "def", 11, False, True),
        ("Orders.Refund.helper_eq", "theorem", 14, True, False), ("Orders.Refund.uses_helper", "theorem", 17, False, False), ("Orders.Refund.fee", "def", 19, False, False),
        ("Orders.Refund.fee_self", "theorem", 21, False, False), ("Orders.Refund.instInhabitedState", "instance", 23, False, False), ("Orders.Refund._example_25", "example", 25, False, False)]
    first = now.declarations.to_pylist()[0]
    assert (first["statement"], first["doc"], first["path"], first["module"], first["built"]) == ("def total (items : List Nat) : Nat", "The sum of an order.", "Orders/Basic.lean", "Orders.Basic", True)
    refund = now.declarations.to_pylist()[5]
    assert refund["statement"].split() == "theorem Orders.refund_zero (o : Order) (h : o.items = []) : total o.items = 0".split() and refund["end_line"] == 7


def test_what_uses_what_is_what_lean_resolved(project):
    uses = set(rows(Lean(project).read().uses, "name", "uses", "uses_module", "line"))
    assert {("Orders.Refund.uses_helper", "Orders.Refund.helper_eq", "Orders.Refund", 17), ("Orders.Refund.fee", "Orders.trusted_rate", "Orders.Basic", 19), ("Orders.refund_zero", "Orders.total_nil", "Orders.Basic", 7)} <= uses
    # In the text it is `helper`, and private: here it has its name.
    assert ("Orders.Refund.helper_eq", "Orders.Refund.helper", "Orders.Refund", 14) in uses


def test_a_file_that_changed_since_its_build_is_read_by_its_text(project):
    lean = Lean(project)
    lean.read()
    source = project / "Orders/Refund.lean"
    source.write_text("import Orders.Basic\n\nnamespace Orders.Refund\n\ntheorem fresh : total [] = 0 := by\n  sorry\n\nend Orders.Refund\n", encoding="utf-8")
    now = lean.read()
    assert (now.files, now.built, list(now.modules)) == (2, 1, ["Orders.Basic"])
    assert [row for row in rows(now.declarations, "name", "path", "has_sorry", "built") if "Refund" in row[1]] == [("Orders.Refund.fresh", "Orders/Refund.lean", True, False)]
    assert {row[0] for row in rows(now.uses, "path")} == {"Orders/Basic.lean"}
    source.unlink()
    assert lean.read().files == 1


def test_without_a_build_and_with_sources_in_a_directory_of_their_own(project):
    (project / "src").mkdir()
    (project / "Orders").rename(project / "src/Orders")
    assert Lean(project).read().built == 2
    shutil.rmtree(project / ".lake")
    now = Lean(project).read()
    assert now.built == 0 and now.uses.num_rows == 0 and "Orders.Refund.helper_eq" in now.declarations["name"].to_pylist()


@pytest.mark.parametrize("text, expected", [
    ("", []), ("/- never closed\ntheorem x : True := trivial", []), ("theorem_of x\ndefs := 1", []),
    ('def s := "theorem q : --"\ndef t := \'"\'\ntheorem u : t = \'"\' := rfl', ["s", "t", "u"]),
    ("/- a /- b -/ theorem no : c -/\ndef yes := 1", ["yes"]),
    ('def r := r#"\ntheorem no : "q" "#\ndef k := 1', ["r", "k"]),
    ("namespace A.B\nsection C.D\nnoncomputable section\ntheorem x : True := trivial\nend\nend C.D\ndef _root_.top := 1\nend A.B\ntheorem y : True := trivial", ["A.B.x", "top", "y"]),
    ("mutual\ndef e := 1\ndef o := 2\nend\nend\nend X\ndef after := 3", ["e", "o", "after"]),
    ("section\n  theorem x : True := by\n    sorry\nend\nnamespace A\n  def y := 1\nend A\nmutual\n  def e := 1\n  def o := 2\nend\n  def z := 3", ["x", "A.y", "e", "o", "z"]),
    ("namespace A\nmutual def e := 1\ndef o := 2\nend\ndef z := 3", ["A.e", "A.o", "A.z"]), ("noncomputable section\n  instance : Inhabited Nat := ⟨0⟩\n  example\n    : True := trivial", ["_instance_2", "_example_3"]),
    ("theorem «my name».x' : 1 = 1 := rfl", ["my name.x'"]), ("theorem\n    far : True := trivial", ["far"]),
    ("variable (n : Nat) in\ntheorem v : n = n := rfl\nset_option maxHeartbeats 9 in theorem w : True := trivial", ["v", "w"]),
    ("@[simp, inline]\nprotected theorem N.q : True := trivial\ninstance (priority := low) foo : Inhabited Nat := ⟨0⟩", ["N.q", "foo"]),
])
def test_what_a_source_declares(text, expected):
    assert len(without_comments(text)) == len(text) and [each.name for each in declarations(text)] == expected
    assert [each.name for each in declarations(text.replace("\n", "\r\n"))] == expected


def test_a_statement_ends_where_the_body_begins():
    found = {each.name: each for each in declarations("theorem a (x : Nat := 3) (h : x = x) : x = x := h -- sorry\ndef f : Nat → Nat\n  | 0 => 1\n  | n+1 => f n\ndef b := sorryAx\ntheorem c : not_sorry.sorry := x\n")}
    assert found["a"].statement == "theorem a (x : Nat := 3) (h : x = x) : x = x" and found["f"].statement == "def f : Nat → Nat" and found["f"].end_line == 4
    assert [name for name, each in found.items() if each.has_sorry] == ["b"]
    assert plain_name("_private.Orders.Refund.0.Orders.Refund.helper") == ("Orders.Refund.helper", True) and plain_name("Nat.add") == ("Nat.add", False)


@pytest.fixture
def server(project, tmp_path):
    """The server on the project, with the stand-in for leanbc-arrow. leio-code only has to be there: nothing of its own is asked for."""
    if sys.platform == "win32":
        pytest.skip("the stand-ins for the commands are scripts, which Windows does not start")
    log, leanbc, leio = tmp_path / "log", tmp_path / "leanbc-arrow", tmp_path / "leio-code"
    leanbc.write_text(LEANBC.format(python=sys.executable, log=str(log)), encoding="utf-8")
    import pyarrow as pa
    knowledge = project / ".leio-code/exports/knowledge-v1"
    knowledge.mkdir(parents=True)
    with pa.OSFile(str(project / ".leio-code/search.arrow"), "wb") as sink, pa.ipc.new_file(sink, pa.schema([("name", pa.string())])):
        pass
    with pa.OSFile(str(knowledge / "articles.arrow"), "wb") as sink, pa.ipc.new_stream(sink, pa.schema([("body", pa.string())])) as writer:
        writer.write_table(pa.table({"body": ["The rule `Orders.Refund.helper_eq` is ours."]}))
    (knowledge / "formal.nq").write_text("", encoding="utf-8")
    leio.write_text(f"#!{sys.executable}\nprint('{{}}')\n", encoding="utf-8")
    for script in (leanbc, leio):
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
    env = {**os.environ, "LEIO_REPO": str(project), "LEIO_BIN": str(leio), "LEANBC_ARROW": str(leanbc), "LEAN_SYSROOT": str(tmp_path / "sysroot")}
    return StdioServerParameters(command=sys.executable, args=["-m", "mcp_arrow.leio"], env=env), log


@pytest.mark.anyio
async def test_sql_reasons_about_it(server, project):
    parameters, log = server
    async with Client(parameters) as client:
        async def ask(query):
            answer = await client.call_tool("sql", {"query": query})
            assert not answer.is_error, answer.content[0].text
            return answer.structured_content["rows"], answer.content[0].text
        depends = "with recursive d(name) as (select 'Orders.Refund.helper_eq' union select u.name from lean_uses u join d on u.uses = d.name) select * from d order by 1"
        assert await ask(depends) == ([{"name": "Orders.Refund.helper_eq"}, {"name": "Orders.Refund.uses_helper"}], "2 rows.")
        assert (await ask("select l.name from lean l join articles a on contains(a.body, '`' || l.name || '`')"))[0] == [{"name": "Orders.Refund.helper_eq"}]
        found, said = await ask("select * from lean_proofs")
        assert found == [] and "0 of the 2 modules" in said
        for _ in range(2):  # the second time it is remembered
            proofs = await client.call_tool("lean_proofs", {"module": "Orders.Refund"})
            assert "66322 declarations were checked" in proofs.content[0].text and "Of the 6 that its source declares, 2 rest on `sorry` and 2 on an axiom" in proofs.content[0].text
        assert len(log.read_text().splitlines()) == 1
        hidden, said = await ask("select l.name from lean l join lean_proofs p using (name, module) where p.sorry and not l.has_sorry")
        assert hidden == [{"name": "Orders.Refund.uses_helper"}] and "1 of the 2 modules" in said
        # After another build it counts for nothing.
        (project / ".lake/build/lib/lean/Orders/Basic.olean").write_bytes(b"compiled anew")
        assert (await ask("select * from lean_proofs"))[0] == []
        # So it does after another build of what it imports, which is not of this repository.
        package = project / ".lake/packages/dep/.lake/build/lib/lean/Dep.olean"
        package.parent.mkdir(parents=True)
        for content in (b"one", b"another"):
            assert not (await client.call_tool("lean_proofs", {"module": "Orders.Refund"})).is_error and len((await ask("select * from lean_proofs"))[0]) == 7
            package.write_bytes(content)
            assert (await ask("select * from lean_proofs"))[0] == []
        (project / ".lake/build/lib/lean/broken").touch()
        wrong = await client.call_tool("lean_proofs", {"module": "Orders.Refund"})
        assert wrong.is_error and "does not accept Orders.Refund: declaration Orders.Refund.helper_eq: type mismatch" in wrong.content[0].text
        unknown = await client.call_tool("lean_proofs", {"module": "Nope"})
        assert unknown.is_error and "Orders.Basic, Orders.Refund" in unknown.content[0].text
        other = await client.call_tool("symbols", {"language": "Lean"})
        assert other.is_error and "lean_uses" in other.content[0].text
        os.utime(project / "Orders/Basic.lean")
        assert "1 of 2 Lean files have no build as new as they are" in (await ask("select count(*) as n from lean"))[1]


@pytest.mark.anyio
async def test_what_is_missing_is_said(server, project, tmp_path):
    parameters, _ = server
    # No leanbc-arrow, and a network that lets nothing through.
    nowhere = {**{name: "http://127.0.0.1:9" for name in ("https_proxy", "HTTPS_PROXY")}, "no_proxy": "", "NO_PROXY": "", "XDG_CACHE_HOME": str(tmp_path / "cache"), "HOME": str(tmp_path)}
    async with Client(StdioServerParameters(command=parameters.command, args=parameters.args, env={**parameters.env, **nowhere, "LEANBC_ARROW": "", "PATH": os.defpath})) as client:
        unknown = await client.call_tool("lean_proofs", {"module": "Nope"})
        assert unknown.is_error and "is not among the 2 modules" in unknown.content[0].text  # nothing is downloaded for that
        none = await client.call_tool("lean_proofs", {"module": "Orders.Refund"})
        assert none.is_error and "There is no leanbc-arrow here" in none.content[0].text and "could not be downloaded from https://github.com/josaum/leanbc" in none.content[0].text
        assert "LEANBC_ARROW names one" in none.content[0].text and not (tmp_path / "cache").exists()
        shutil.rmtree(project / "Orders")
        empty = await client.call_tool("sql", {"query": "select * from lean"})
        assert empty.structured_content["rows"] == [] and "no .lean file" in empty.content[0].text
        assert json.dumps(empty.structured_content)
