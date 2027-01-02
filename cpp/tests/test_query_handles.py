"""query_handles: SQL over tables that are behind handles, whatever sources they came from."""

import datetime
import decimal
import json
import sqlite3
import time

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import EXT, text_of
from mcp import Client
from mcp_arrow import DataClient
from test_databases import HANDED, answers_to, numbers, until  # noqa: F401
from test_limits import peer  # noqa: F401 - a fixture
from test_server_dataplane import stdio

RELEASE = "io.github.josaum/arrow/release"


@pytest.fixture(autouse=True)
def duckdb(need):
    need("duckdb", "sqlite")


def keep(server, tool, arguments, **options) -> str:
    return server.ok(tool, arguments, **options)["structuredContent"]["handleId"]


def of_sql(server, sql, **more) -> str:
    return keep(server, "query_database", {"uri": "sqlite://", "sql": sql, **more})


def test_a_database_a_csv_and_a_parquet_file_in_one_question(start, tmp_path):
    with sqlite3.connect(tmp_path / "shop.db") as shop:
        shop.execute("create table orders (order_id integer, customer text, amount real)")
        shop.executemany("insert into orders values (?, ?, ?)", [(1, "ann", 10.5), (2, "bo", 20.0), (3, "ann", 30.0), (4, "cy", 40.0)])
    (tmp_path / "refunds.csv").write_text("order_id,reason\n1,late\n3,broken\n4,late\n")
    pa.parquet.write_table(pa.table({"customer": ["ann", "bo", "cy"], "country": ["no", "se", "no"]}), tmp_path / "people.parquet")
    # Only these may be opened. The tool needs no permission of its own: it opens nothing.
    server = start("--allow", f"sqlite:///{tmp_path}/shop.db", "--allow", f"{tmp_path}/", everything=False)
    tables = {"orders": keep(server, "query_database", {"uri": f"sqlite:///{tmp_path}/shop.db", "sql": "select * from orders"}),
              "refunds": keep(server, "scan_object_storage", {"uri": str(tmp_path / "refunds.csv")}), "people": keep(server, "scan_object_storage", {"uri": str(tmp_path / "people.parquet")})}
    asked = {"tables": tables, "sql": "select country, sum(amount) as lost from orders join refunds using (order_id) join people using (customer) group by country"}
    made = server.ok("query_handles", asked)
    assert '{"country":"no","lost":80.5}' in text_of(made) and made["structuredContent"]["rowCount"] == 1
    assert made["structuredContent"]["prov:wasDerivedFrom"] == [f"urn:mcp:arrow:{handle}" for handle in tables.values()] and "prov:hadPrimarySource" not in made["structuredContent"]
    # What comes out is a handle as any other, also for the next question, and the tables are as they were.
    again = server.ok("query_handles", {"tables": {"result": made["structuredContent"]["handleId"], "o": tables["orders"]}, "sql": "select lost, (select count(*) from o) as n from result"})
    assert '{"lost":80.5,"n":4}' in text_of(again)
    assert server.ok("export_handle_jsonld", {"handleId": made["structuredContent"]["handleId"]})


def test_it_reaches_nothing_but_its_tables(start, tmp_path):
    """Also on a server that may open everything."""
    (tmp_path / "secret.csv").write_text("a\n1\n")
    server = start()
    tables = {"t": of_sql(server, "select 1 as a union all select 2")}
    refused = lambda sql: server.refused("query_handles", {"tables": tables, "sql": sql})
    for sql in (f"select * from '{tmp_path}/secret.csv'", f"copy t to '{tmp_path}/out.csv'", f"attach '{tmp_path}/other.db' as other", "install httpfs"):
        assert "disabled by configuration" in refused(sql), sql
    assert "Cannot enable external access" in refused("set enable_external_access = true")
    assert "is for this server to say" in refused("set memory_limit = '9GB'; select 1") and "is for this server to say" in refused("set temp_directory = '/tmp'")
    assert [path.name for path in tmp_path.iterdir() if path.suffix in (".csv", ".db")] == ["secret.csv"]
    # It may change its own copies, which are gone afterwards, and so is what one call has made for the next.
    assert '{"n":1}' in text_of(server.ok("query_handles", {"tables": tables, "sql": "create table x as select 1; delete from t where a = 1; select count(*) as n from t"}))
    assert '{"n":2}' in text_of(server.ok("query_handles", {"tables": tables, "sql": "select count(*) as n from t"}))
    assert "Table with name x does not exist" in refused("select * from x")


def test_a_database_in_memory_has_no_files_beside_it(start, tmp_path):
    """DuckDB lets a database write its own log beside itself, whatever else is closed to it. One in memory is named
    ":memory:", and its log would be ":memory:.wal" in the directory that the server was started in: a file that SQL
    could write, and that a later call could read."""
    shows = {"io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": ["text/html;profile=mcp-app"]}}}}
    for server in (start(cwd=tmp_path), start(cwd=tmp_path, everything=False)):
        tables = {"t": of_sql(server, "select 'kept for later' as s")}
        calls = [("query_handles", {"tables": tables}, {}), ("query_table_view", {"tables": tables}, {"meta": shows})]
        if server.process.args[1:3] != ["--allow", "*"]:  # a server that may open everything lets its DuckDB reach files, as it says
            calls.append(("query_database", {"uri": "duckdb://"}, {}))
        for tool, arguments, options in calls:
            source = "t" if "tables" in arguments else "(select 1)"
            for name in (":memory:.wal", ":memory:.wal.checkpoint", ":memory:.wal.recovery", ":memory:", f"{tmp_path}/:memory:.wal.checkpoint"):
                for sql in (f"copy {source} to '{name}' (format csv)", f"select * from read_csv('{name}')", f"select * from read_text('{name}')"):
                    said = server.refused(tool, {**arguments, "sql": sql}, **options)
                    assert "disabled by configuration" in said, (tool, sql, said)
            assert "cannot be re-enabled" in server.refused(tool, {**arguments, "sql": "set disabled_filesystems = ''; select 1"}, **options)
            # What it is for still works: tables in memory, and what the engine brings for dates and text.
            assert server.ok(tool, {**arguments, "sql": "create table made as select 1 as a; select timestamptz '2027-01-02 12:00:00+00' as at, count(*) as n from made"}, **options)
    assert list(tmp_path.iterdir()) == []


def test_what_is_wrong_with_a_question(server):
    handle = of_sql(server, "select 1 as customer")
    refused = lambda **arguments: server.refused("query_handles", {"tables": {"t": handle}, "sql": "select 1", **arguments})
    assert 'Candidate bindings: "customer"' in refused(sql="select custmer from t")
    for tables in ({}, [], "t", None):
        assert "'sql' and 'tables' are required" in refused(tables=tables)
    assert "must have a handleId, as a string" in refused(tables={"t": 7}) and "must have a handleId, as a string" in refused(tables={"": handle})
    assert "the name 'T' twice" in refused(tables={"t": handle, "T": handle})
    assert "Table 'gone': Unknown or expired Arrow handle" in refused(tables={"t": handle, "gone": HANDED})
    assert "Table 'x': That is not an Arrow handle: orders" in refused(tables={"x": "orders"})
    assert "at most 32 tables" in refused(tables={f"t{i}": handle for i in range(33)})
    assert server.ok("query_handles", {"tables": {f"t{i}": handle for i in range(32)}, "sql": "select 1 as one"})
    assert "no argument 'uri'" in refused(uri="duckdb://")
    assert '{"n":1}' in text_of(server.ok("query_handles", {"tables": {'a "b" c': handle}, "sql": 'select count(*) as n from "a ""b"" c"'}))


def test_columns_keep_their_types_and_values(server, tmp_path):
    table = pa.table({
        "i": pa.array([1, None], pa.int16()), "u": pa.array([2**63 + 1, 0], pa.uint64()), "d": pa.array([decimal.Decimal("1.25"), None], pa.decimal128(12, 2)),
        "t": pa.array([datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc), None], pa.timestamp("us", "UTC")), "day": pa.array([datetime.date(2026, 1, 2), None]),
        "s": pa.array(["é", None]), "b": pa.array([b"\x00\xff", None]), "l": pa.array([[1, 2], []], pa.list_(pa.int64())), "r": pa.array([{"x": 1}, None], pa.struct({"x": pa.int64()})),
        "c": pa.array(["a", "b"]).dictionary_encode(),
    })
    with pa.ipc.new_file(tmp_path / "t.arrow", table.schema) as writer:
        writer.write_table(table)
    source = keep(server, "scan_object_storage", {"uri": str(tmp_path / "t.arrow")})
    made = server.ok("query_handles", {"tables": {"t": source}, "sql": "select * from t"})["structuredContent"]
    got = flight.connect(made["flightLocation"]).do_get(flight.Ticket(made["handleId"].encode())).read_all()
    assert got.to_pylist() == table.to_pylist()


def test_one_table_under_two_names(server):
    handle = of_sql(server, "select 1 as id, null as boss union all select 2, 1")
    made = server.ok("query_handles", {"tables": {"staff": handle, "bosses": handle}, "sql": "select staff.id, bosses.id as boss from staff join bosses on staff.boss = bosses.id"})
    assert '{"id":2,"boss":1}' in text_of(made) and made["structuredContent"]["prov:wasDerivedFrom"] == [f"urn:mcp:arrow:{handle}"]


def test_names_that_sql_cannot_tell_apart(server):
    handle = of_sql(server, "select 1 as id, 2 as ID, 3 as id_2, 4 as id")
    made = server.ok("query_handles", {"tables": {"t": handle}, "sql": "select * from t"})
    assert '{"id":1,"ID_3":2,"id_2":3,"id_4":4}' in text_of(made) or '{"id":1,"ID_3":2,"id_2":3,"id_3' in text_of(made), text_of(made)
    assert "has columns of one name, and they are called id, ID_" in text_of(made)


def test_a_table_that_was_cut_is_said_to_be(server):
    """A sum over the first rows looks just like a sum over all of them."""
    handle = of_sql(server, "with recursive n(i) as (select 1 union all select i + 1 from n limit 100) select i from n", maxRows=10)
    said = text_of(server.ok("query_handles", {"tables": {"part": handle}, "sql": "select sum(i) as total from part"}))
    assert '{"total":"55"}' in said or '{"total":55}' in said, said
    assert "'part' does not have all rows of its source: it was cut when it was made" in said
    # The result can be cut as well, and says so in the same words as any other.
    assert "cut at maxRows=3" in text_of(server.ok("query_handles", {"tables": {"part": handle}, "sql": "select i from part", "maxRows": 3}))


def test_a_table_of_another_server(server, peer):  # noqa: F811
    schema = pa.schema({"k": pa.int64(), "v": pa.string()})
    other = peer(schema, lambda: iter([pa.table({"k": [1, 2], "v": ["one", "two"]}, schema)]))
    mine = of_sql(server, "select 2 as k")
    made = server.ok("query_handles", {"tables": {"mine": mine, "theirs": HANDED}, "sql": "select v from mine join theirs using (k)"}, meta=other.meta)
    assert '{"v":"two"}' in text_of(made)


@pytest.mark.anyio
async def test_tables_of_two_servers_through_a_client():
    """The client knows which server each handle is from, and passes on how to get what the other one has."""
    arrow = DataClient()
    async with Client(stdio(), extensions=[arrow]) as one, Client(stdio(), extensions=[arrow]) as other:
        names = await arrow.call_tool(one, "query_database", {"uri": "sqlite://", "sql": "select 1 as id, 'ann' as name union all select 2, 'bo'"})
        sums = await arrow.call_tool(other, "query_database", {"uri": "sqlite://", "sql": "select 2 as id, 7.5 as amount"})
        joined = await arrow.call_tool(other, "query_handles", {"tables": {"names": names.handle, "sums": sums.handle}, "sql": "select name, amount from names join sums using (id)"})
        assert not joined.result.is_error, joined.result.content[0].text
        assert '{"name":"bo","amount":7.5}' in joined.result.content[0].text


def test_what_is_to_be_known_of_a_result_is_said(server):
    """The driver gives these numbers as negative ones. In which order a compiler takes the result and that sentence made the sentence disappear."""
    handle = of_sql(server, "select 1 as n")
    sql = "create table big (x uhugeint); insert into big values (170141183460469231731687303715884105728) returning x"
    said = text_of(server.ok("query_handles", {"tables": {"t": handle}, "sql": sql}))
    assert "There are negative numbers of 38 digits in x" in said, said


def test_its_tables_stay_until_it_has_run(server):
    """The handles may be released, or run out, while the call waits for its turn."""
    first, second = of_sql(server, "select 7 as n"), of_sql(server, "select 8 as n")
    slow = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000000) select count(*) as c from n"
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": slow}}) for _ in range(8)]
    asked = server.post("tools/call", {"name": "query_handles", "arguments": {"tables": {"a": first, "b": second}, "sql": "select a.n + b.n as n from a, b"}})
    release = server.post(RELEASE, {"handleIds": [first, second]})
    got = answers_to(server, [*calls, asked, release])
    assert got[release]["released"] == 2 and '{"n":15}' in text_of(got[asked])


def test_many_at_once_do_not_see_each_other(server):
    handles = [of_sql(server, f"select {i} as n") for i in range(20)]
    calls = {server.post("tools/call", {"name": "query_handles", "arguments": {"tables": {"t": handle}, "sql": "create table mine as from t; select n from mine"}}): i for i, handle in enumerate(handles)}
    for call, answer in answers_to(server, calls).items():
        assert f'{{"n":{calls[call]}}}' in text_of(answer), text_of(answer)


def test_it_can_be_cancelled(server):
    handle = of_sql(server, "select 1 as n")
    asked = server.post("tools/call", {"name": "query_handles", "arguments": {"tables": {"t": handle}, "sql": "select count(*) from range(1000000) a, range(1000000) b, t"}})
    time.sleep(0.5)
    began = time.monotonic()
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": asked}})
    assert server.ok("query_handles", {"tables": {"t": handle}, "sql": "select n from t"})
    server.silent()
    assert server.close() == 0 and time.monotonic() - began < 20


def test_tables_that_do_not_fit(start, tmp_path):
    """DuckDB has a share of the memory of the server, and no more. What needs more is refused, and the tables are still there."""
    pa.parquet.write_table(pa.table({"n": pa.array(range(4_000_000), pa.int64()), "s": [f"row {n}" for n in range(4_000_000)]}), tmp_path / "t.parquet")
    server = start("--max-result-bytes", 100_000_000, "--max-held-bytes", 200_000_000)
    handle = keep(server, "scan_object_storage", {"uri": str(tmp_path / "t.parquet"), "previewRows": 0})
    other = keep(server, "scan_object_storage", {"uri": str(tmp_path / "t.parquet"), "previewRows": 0})
    said = server.refused("query_handles", {"tables": {"a": handle, "b": other}, "sql": "select 1"}, timeout=120)  # twice 92 MB, and half of 300 are for DuckDB
    assert "This server gave DuckDB 150.0 MB" in said and "duckdb.org" not in said and "Tables with fewer rows or columns" in said, said
    assert server.ok("query_handles", {"tables": {"a": of_sql(server, "select 1 as n")}, "sql": "select * from a"})
    assert "error" not in server.request("io.github.josaum/arrow/extendLease", {"handleId": handle})


def test_rows_can_be_fetched_as_those_of_any_handle(server, tmp_path):
    pa.parquet.write_table(numbers(100_000), tmp_path / "numbers.parquet")
    handle = keep(server, "scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")})
    made = server.ok("query_handles", {"tables": {"t": handle}, "sql": "select count(*) as rows from t"}, meta={EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}})
    assert made["structuredContent"]["rows"] == [{"rows": 100_000}] and made["_meta"][EXT]["transport"]["kind"] == "shm-memfd"


def test_numbers_of_postgresql_stay_numbers(server, pg):
    """A numeric without fixed digits has no Arrow type: its driver gives it as text. As text, 10 is less than 2, and a question over the table would say so."""
    sql = "select * from (values (2::numeric, 2::numeric(12, 2), 2), (10, 10, 10), (-3.5, -3.5, -3), (null, null, null)) as t(free, fixed, whole)"
    handle = keep(server, "query_database", {"uri": pg.uri, "sql": sql})
    asked = "select min(free) as low, max(free) as high, min(fixed) as fixed, min(whole) as whole, sum(free) as total, any_value(typeof(free)) as kind from t"
    found = server.ok("query_handles", {"tables": {"t": handle}, "sql": asked})
    assert rows_of(found) == [{"low": "-3.5", "high": "10.0", "fixed": "-3.50", "whole": -3, "total": "8.5", "kind": "DECIMAL(3,1)"}], text_of(found)
    # A column of a VALUES list is declared with no digits, whatever the casts in it say: it is as wide as its values.
    assert "In 't', what PostgreSQL has as numeric is a decimal here: free (DECIMAL(3,1)), fixed (DECIMAL(4,2))." in text_of(found) and "text here" not in text_of(found)
    ordered = server.ok("query_handles", {"tables": {"t": handle}, "sql": "select free::double as free from t order by t.free nulls last"})
    assert [row["free"] for row in rows_of(ordered)] == [-3.5, 2.0, 10.0, None]
    # One that was declared with its digits is what it was declared as, whatever values it has now.
    pg("drop table if exists declared_numbers")
    pg("create table declared_numbers (n numeric(12, 0))")
    pg("insert into declared_numbers values (100000), (3)")
    declared = keep(server, "query_database", {"uri": pg.uri, "sql": "select n from declared_numbers"})
    found = server.ok("query_handles", {"tables": {"d": declared}, "sql": "select typeof(n) as kind, (n * n)::varchar as square from d order by n"})
    assert rows_of(found) == [{"kind": "DECIMAL(12,0)", "square": "9"}, {"kind": "DECIMAL(12,0)", "square": "10000000000"}], text_of(found)
    # What no decimal holds stays text, and the answer says so, and what that means for the statement. PostgreSQL has NaN
    # in a numeric that was declared with its digits as well: the decimal that was declared would refuse the table.
    for odd, why in (("'NaN'::numeric", "it has a value that is no number, as NaN is"), ("1e40::numeric", "it has more digits than a decimal holds"),
                     ("'NaN'::numeric(12, 2)", "it has a value that is no number, as NaN is")):
        handle = keep(server, "query_database", {"uri": pg.uri, "sql": f"select * from (values (2::numeric), (10), ({odd})) as t(free)"})
        found = server.ok("query_handles", {"tables": {"odd": handle}, "sql": "select typeof(free) as kind, min(free) as low, count(*) as rows from odd group by 1"})
        assert rows_of(found)[0]["kind"] == "VARCHAR" and rows_of(found)[0]["rows"] == 3, text_of(found)
        assert f"In 'odd', free is a numeric of PostgreSQL and text here: {why}." in text_of(found) and "so 10 comes before 2: CAST it in the SQL" in text_of(found)
    pg("drop table if exists declared_numbers")
    pg("create table declared_numbers (id int, n numeric(12, 2))")
    pg("insert into declared_numbers values (1, 1.50), (2, 'NaN'), (3, 10)")
    held = keep(server, "query_database", {"uri": pg.uri, "sql": "select id, n from declared_numbers"})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select max(try_cast(n as decimal(12, 2)))::varchar as high, count(*) as rows from t"})
    assert rows_of(found) == [{"high": "10.00", "rows": 3}] and "In 't', n is a numeric of PostgreSQL and text here" in text_of(found)
    # One that is inside another column is text as well. Nothing makes a decimal of it, and the answer says that too.
    pg("drop table if exists held_pairs")
    pg("drop type if exists number_pair")
    pg("create type number_pair as (n numeric, x int)")
    pg("create table held_pairs (id int, pair number_pair)")
    pg("insert into held_pairs values (1, row(2, 1)), (2, row(10, 2)), (3, row(-3.5, 3))")
    held = keep(server, "query_database", {"uri": pg.uri, "sql": "select id, pair from held_pairs"})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select max(pair.n::double) as high, typeof(pair.n) as kind from t group by all"})
    assert rows_of(found) == [{"high": 10.0, "kind": "VARCHAR"}], text_of(found)
    assert "In 't', pair.n is a numeric of PostgreSQL inside another column, and text here." in text_of(found) and "so 10 comes before 2: CAST it in the SQL" in text_of(found)


def test_what_an_answer_says_of_numerics_is_as_the_sql_has_them(server, pg, peer):  # noqa: F811
    """Two columns of one name get others in DuckDB, and it is those that a caller writes. The decimals that the load makes of a table of another server are named as well."""
    pg("drop table if exists left_totals, right_totals")
    pg("create table left_totals (id int, total numeric)")
    pg("create table right_totals (id int, total numeric)")
    pg("insert into left_totals values (1, 2), (2, 10)")
    pg("insert into right_totals values (1, 'NaN'), (2, 3.5)")
    held = keep(server, "query_database", {"uri": pg.uri, "sql": "select l.id, l.total, r.total from left_totals l join right_totals r using (id) order by 1"})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select typeof(total) as total, typeof(total_2) as total_2 from t limit 1"})
    assert rows_of(found) == [{"total": "DECIMAL(2,0)", "total_2": "VARCHAR"}], text_of(found)
    assert "In 't', what PostgreSQL has as numeric is a decimal here: total (DECIMAL(2,0))." in text_of(found)
    assert "In 't', total_2 is a numeric of PostgreSQL and text here: it has a value that is no number, as NaN is." in text_of(found)

    says = {"ADBC:postgresql:typname": "numeric"}
    theirs = pa.schema([pa.field("price", pa.string(), metadata=says | {"POSTGRESQL:typmod": str(((12 << 16) | 2) + 4)}), pa.field("free", pa.string(), metadata=says)])
    other = peer(theirs, lambda: iter([pa.table({"price": ["1.50", "10.00"], "free": ["2", "10"]}, theirs)]))
    found = server.ok("query_handles", {"tables": {"t": HANDED}, "sql": "select typeof(price) as price, typeof(free) as free, max(price)::varchar as high from t group by all"}, meta=other.meta)
    assert rows_of(found) == [{"price": "DECIMAL(12,2)", "free": "VARCHAR", "high": "10.00"}], text_of(found)
    assert "In 't', what PostgreSQL has as numeric is a decimal here: price (DECIMAL(12,2))." in text_of(found) and "Text that meets such a decimal in the SQL" in text_of(found)
    assert "free is a PostgreSQL numeric without fixed limits, and was written as text" in text_of(found) and "so 10 comes before 2: CAST it in the SQL" in text_of(found)


def numerics(path, declared=None, **columns) -> None:
    """An Arrow file with columns as PostgreSQL's driver gives a numeric: as text that says what it is. `declared` is what PostgreSQL keeps of numeric(p, s)."""
    says = {"ADBC:postgresql:typname": "numeric"} | ({} if declared is None else {"POSTGRESQL:typmod": str(declared)})
    schema = pa.schema([pa.field(name, pa.string(), metadata=says) for name in columns])
    with pa.ipc.new_file(path, schema) as writer:
        writer.write_table(pa.table(columns, schema), max_chunksize=250_000)


def test_numbers_that_were_text_work_as_numbers(server, tmp_path):
    """They are the narrowest decimal that holds them: a wider one is rounded where two columns meet, and has no room for a product or a sum."""
    numerics(tmp_path / "a.arrow", n=["1000", "2.5", "123456789012", "-7", None], r=["0.33333333333333333333", None, None, None, None], m=[None, "12.50", None, None, None])
    numerics(tmp_path / "b.arrow", n=["1.0", "0.1234567890"])
    numerics(tmp_path / "c.arrow", n=["1", "0.12345678901234567890"])
    numerics(tmp_path / "big.arrow", n=["9000000000000000000000000000"] * 20)
    a, b, c, big = (keep(server, "scan_object_storage", {"uri": str(tmp_path / f"{name}.arrow")}) for name in ("a", "b", "c", "big"))
    ask = lambda sql, **tables: rows_of(server.ok("query_handles", {"tables": tables, "sql": sql}))
    assert ask("select typeof(n) as n, typeof(r) as r, typeof(m) as m from a limit 1", a=a) == [{"n": "DECIMAL(13,1)", "r": "DECIMAL(20,20)", "m": "DECIMAL(4,2)"}]
    assert ask("select (n * n * n)::varchar as cube from a where n in (1000, 2.5) order by n", a=a) == [{"cube": "15.625"}, {"cube": "1000000000.000"}]
    assert ask("select coalesce(r, m)::varchar as both from a where r is not null or m is not null order by 1", a=a) == [{"both": "0.33333333333333333333"}, {"both": "12.50000000000000000000"}]
    assert ask("select n::varchar as n from c where n in (select n from b)", b=b, c=c) == [{"n": "1.00000000000000000000"}]
    assert ask("select n::varchar as n from (select n from c except select n from b)", b=b, c=c) == [{"n": "0.12345678901234567890"}]
    assert ask("select sum(n)::varchar as total, (max(n) * 2)::varchar as twice from big", big=big) == [{"total": "180000000000000000000000000000", "twice": "18000000000000000000000000000"}]
    assert ask("select min(n)::double as low, max(n)::double as high from a", a=a) == [{"low": -7.0, "high": 123456789012.0}]
    # Who saw such a column as text may write a number in quotes, or compare it with a column of text: DuckDB makes the type of
    # the decimal of both, and rounds to it. The answer says so, also when the statement fails for it, and says what to write.
    found = server.ok("query_handles", {"tables": {"a": a}, "sql": "select count(*) as rows from a where n = 2.55"})
    assert rows_of(found) == [{"rows": 0}]
    said = ("In 'a', what PostgreSQL has as numeric is a decimal here: n (DECIMAL(13,1)), r (DECIMAL(20,20)), m (DECIMAL(4,2)). Text that meets such a decimal in the SQL, a number in "
            "quotes or a column of text: where the two are compared or joined, the text becomes the decimal's type, and is rounded to that or refused. In a UNION the decimal becomes text. "
            "Write numbers without quotes, and CAST a column of text to DOUBLE or to a DECIMAL")
    assert said in text_of(found)
    assert said in server.refused("query_handles", {"tables": {"a": a}, "sql": "select n from a where m = '1000'"})
    pa.parquet.write_table(pa.table({"n": ["2.5", "2.55", "1000"]}), tmp_path / "texts.parquet")
    texts = keep(server, "scan_object_storage", {"uri": str(tmp_path / "texts.parquet")})
    assert ask("select texts.n from a join texts on a.n = texts.n::decimal(20, 10) order by 1", a=a, texts=texts) == [{"n": "1000"}, {"n": "2.5"}]
    assert ask("select distinct typeof(v) as kind from (select n as v from a union all select n from texts)", a=a, texts=texts) == [{"kind": "VARCHAR"}]  # as the answer says
    # A type that only its source knows has nothing to do with PostgreSQL, and is not said to be one of its types.
    known = pa.opaque(pa.binary(), "geom", "elsewhere")
    with pa.ipc.new_file(tmp_path / "opaque.arrow", pa.schema({"id": pa.int64(), "shape": known})) as writer:
        writer.write_table(pa.table({"id": [1, 2], "shape": pa.ExtensionArray.from_storage(known, pa.array([b"\x01", b"\x02"], pa.binary()))}))
    held = keep(server, "scan_object_storage", {"uri": str(tmp_path / "opaque.arrow")})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select count(*) as rows from t"})
    assert rows_of(found) == [{"rows": 2}] and "PostgreSQL" not in text_of(found) and "Column shape is of a type that only its source knows (geom)" in text_of(found), text_of(found)
    # The handle itself is what it was: text, as the file has it. As the decimal that the statements saw, 1000 would be 1000.0.
    kept = json.loads(text_of(server.ok("export_handle_jsonld", {"handleId": a})))["@graph"]
    assert [row.get("n") for row in kept] == ["1000", "2.5", "123456789012", "-7", None] and kept[0]["r"] == "0.33333333333333333333"


def test_numerics_that_a_file_declares_wrongly(server, tmp_path):
    """What a file says of its columns need not be so. No digits at all are no decimal, and ended the server; PostgreSQL itself has scales that other decimals have not."""
    typmod = lambda precision, scale: ((precision << 16) | (scale & 0x7FF)) + 4
    for name, declared, values, kind in (("none", typmod(0, 0), ["1", "22"], "DECIMAL(2,0)"), ("none-too", 65539, ["1", "22"], "DECIMAL(2,0)"), ("below", typmod(5, -2), ["12300", "-500"], "DECIMAL(5,0)"),
                                         ("above", typmod(3, 5), ["0.00123"], "DECIMAL(5,5)"), ("narrow", typmod(3, 1), ["12345.5"], "DECIMAL(6,1)"), ("right", typmod(12, 2), ["1.50", "-3.00"], "DECIMAL(12,2)")):
        numerics(tmp_path / f"{name}.arrow", declared, n=values)
        held = keep(server, "scan_object_storage", {"uri": str(tmp_path / f"{name}.arrow")})
        found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select typeof(n) as kind, count(n) as rows, sum(n)::double as total from t group by 1"})
        assert rows_of(found) == [{"kind": kind, "rows": len(values), "total": sum(float(value) for value in values)}], (name, text_of(found))
    assert server.ok("query_database", {"uri": "duckdb://", "sql": "select 1 as alive"})  # it is still there


def test_decimals_that_are_made_fit_one_decimal_together(server, tmp_path):
    """Where two of them meet in a UNION or an IN, DuckDB gives both one type. With more digits than a decimal has, it drops digits after the point and says nothing."""
    numerics(tmp_path / "wide.arrow", n=["5", "7", "100000000000000000000000000000"])
    numerics(tmp_path / "fine.arrow", n=["5.0000000001", "7.0000000000", "6.9999999999"])
    wide, fine = (keep(server, "scan_object_storage", {"uri": str(tmp_path / f"{name}.arrow")}) for name in ("wide", "fine"))
    found = server.ok("query_handles", {"tables": {"a": wide, "b": fine}, "sql": "select n::varchar as n from (select n from a union all select n from b) order by 1", "previewRows": 10})
    assert [row["n"] for row in rows_of(found)] == ["100000000000000000000000000000", "5", "5.0000000001", "6.9999999999", "7", "7.0000000000"], text_of(found)
    assert "In 'a', n is a numeric of PostgreSQL and text here: with the other decimals here it has more digits than one decimal holds." in text_of(found)
    assert "In 'b', what PostgreSQL has as numeric is a decimal here: n (DECIMAL(11,10))." in text_of(found) and "so 10 comes before 2: CAST it in the SQL" in text_of(found)
    # Alone, each of them is a decimal.
    for held, kind in ((wide, "DECIMAL(30,0)"), (fine, "DECIMAL(11,10)")):
        assert rows_of(server.ok("query_handles", {"tables": {"t": held}, "sql": "select distinct typeof(n) as kind from t"})) == [{"kind": kind}]
    # One that was declared counts among them and does not give way: the one that is made beside it does, and only that
    # one, whose digits are in the way. A whole number fits beside the declared one.
    numerics(tmp_path / "declared.arrow", ((38 << 16) | 0) + 4, id=["12345678901234567890123456789012345678", "5"])
    numerics(tmp_path / "whole.arrow", n=["5", "7", "12345678901234567890"])
    declared, whole = (keep(server, "scan_object_storage", {"uri": str(tmp_path / f"{name}.arrow")}) for name in ("declared", "whole"))
    found = server.ok("query_handles", {"tables": {"d": declared, "f": fine, "w": whole}, "previewRows": 10,
                                        "sql": "select v::varchar as v from (select id as v from d union all select n from f union all select n from w) order by 1"})
    assert [row["v"] for row in rows_of(found)] == ["12345678901234567890", "12345678901234567890123456789012345678", "5", "5", "5.0000000001", "6.9999999999", "7", "7.0000000000"], text_of(found)
    assert "In 'd', what PostgreSQL has as numeric is a decimal here: id (DECIMAL(38,0))." in text_of(found) and "In 'w', what PostgreSQL has as numeric is a decimal here: n (DECIMAL(20,0))." in text_of(found)
    assert "In 'f', n is a numeric of PostgreSQL and text here: with the other decimals here it has more digits than one decimal holds." in text_of(found)
    # Two that are in the way alike both give way: neither alone would make room.
    numerics(tmp_path / "fine2.arrow", m=["6.0000000002"])
    fine2 = keep(server, "scan_object_storage", {"uri": str(tmp_path / "fine2.arrow")})
    found = server.ok("query_handles", {"tables": {"d": declared, "f": fine, "g": fine2}, "sql": "select typeof(f.n) as f, typeof(g.m) as g, typeof(d.id) as d from d, f, g limit 1"})
    assert rows_of(found) == [{"f": "VARCHAR", "g": "VARCHAR", "d": "DECIMAL(38,0)"}], text_of(found)
    # A column that is a decimal anyway, as one of a Parquet file is, counts like one that was declared.
    pa.parquet.write_table(pa.table({"id": pa.array([decimal.Decimal("12345678901234567890123456789012345678"), decimal.Decimal(5)], pa.decimal128(38, 0))}), tmp_path / "wide.parquet")
    parquet = keep(server, "scan_object_storage", {"uri": str(tmp_path / "wide.parquet")})
    found = server.ok("query_handles", {"tables": {"p": parquet, "f": fine}, "sql": "select v::varchar as v from (select id as v from p union all select n from f) order by 1", "previewRows": 10})
    assert [row["v"] for row in rows_of(found)] == ["12345678901234567890123456789012345678", "5", "5.0000000001", "6.9999999999", "7.0000000000"], text_of(found)
    assert "In 'f', n is a numeric of PostgreSQL and text here: with the other decimals here it has more digits than one decimal holds." in text_of(found)
    # A whole number beside a decimal is no such case: DuckDB refuses the one that does not fit, and says so.
    pa.parquet.write_table(pa.table({"id": pa.array([5, 2**62], pa.int64())}), tmp_path / "ints.parquet")
    ints = keep(server, "scan_object_storage", {"uri": str(tmp_path / "ints.parquet")})
    assert rows_of(server.ok("query_handles", {"tables": {"i": ints, "f": fine}, "sql": "select typeof(n) as kind from f limit 1"})) == [{"kind": "DECIMAL(11,10)"}]
    numerics(tmp_path / "ratio.arrow", r=["0.33333333333333333333"])
    ratio = keep(server, "scan_object_storage", {"uri": str(tmp_path / "ratio.arrow")})
    assert "Could not cast value" in server.refused("query_handles", {"tables": {"i": ints, "r": ratio}, "sql": "select id as v from i union all select r from r"})


def test_decimals_are_made_as_the_table_is_read(start, tmp_path):
    """One batch of them at a time. All at once, they were 16 bytes a value beside the text, and a table that was answered before was refused for memory."""
    numerics(tmp_path / "many.arrow", n=[str(n % 10) for n in range(2_500_000)])
    server = start("--allow", str(tmp_path) + "/", "--max-held-bytes", 32 << 20, "--max-result-bytes", 16 << 20)
    held = keep(server, "scan_object_storage", {"uri": str(tmp_path / "many.arrow"), "previewRows": 0})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select count(*) as rows, sum(n)::bigint as total, any_value(typeof(n)) as kind from t"})
    assert rows_of(found) == [{"rows": 2_500_000, "total": 11_250_000, "kind": "DECIMAL(1,0)"}], text_of(found)
    # Also where two columns have one name and get others: that is said of each batch as it is read, too.
    says = {"ADBC:postgresql:typname": "numeric"}
    twice = pa.schema([pa.field("n", pa.string(), metadata=says), pa.field("N", pa.string(), metadata=says)])
    with pa.ipc.new_file(tmp_path / "twice.arrow", twice) as writer:
        digits = pa.array([str(n % 10) for n in range(1_200_000)])
        writer.write_table(pa.Table.from_arrays([digits, digits], schema=twice), max_chunksize=100_000)
    held = keep(server, "scan_object_storage", {"uri": str(tmp_path / "twice.arrow"), "previewRows": 0})
    found = server.ok("query_handles", {"tables": {"t": held}, "sql": "select count(*) as rows, (sum(n) + sum(N_2))::bigint as total from t"})
    assert rows_of(found) == [{"rows": 1_200_000, "total": 10_800_000}] and "has columns of one name, and they are called n, N_2 here" in text_of(found), text_of(found)


def rows_of(result) -> list:
    return [__import__("json").loads(line) for line in text_of(result).split("rows:\n")[-1].split("\n") if line.startswith("{")]
