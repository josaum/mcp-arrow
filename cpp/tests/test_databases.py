"""What each database and its driver do in their own way, and that what is read and written is right all the same."""

import json
import os
import socket
import sqlite3
import threading
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from datetime import time as clock
from decimal import Decimal

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import INPUTS, Warehouse, text_of

HANDED = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"  # a handle that another server holds


def hold(server, table: pa.Table, path, **options) -> str:
    """Has the server hold `table`, by way of a file it scans. Returns the handle."""
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table, **options)
    return server.ok("scan_object_storage", {"uri": str(path)})["structuredContent"]["handleId"]


def numbers(rows: int) -> pa.Table:
    return pa.table({"id": pa.array(range(rows), pa.int64()), "name": [f"row {i}" for i in range(rows)]})


def until(true, seconds=30):
    """Waits for something that is about to happen."""
    end = time.monotonic() + seconds
    while not true():
        assert time.monotonic() < end, "it did not happen"
        time.sleep(0.02)


def answers_to(server, requests) -> dict:
    """The answers to requests that run side by side, by request id."""
    got = {}
    while len(got) < len(requests):
        answer = server.read()
        got[answer["id"]] = answer["result"]
    assert set(got) == set(requests)
    return got


class Database:
    """A database, and a way to run SQL in it that has nothing to do with the server."""

    def __init__(self, name, uri, run):
        self.name, self.uri, self.run = name, uri, run

    def load(self, server, handle, table, mode="append", **options):
        return server.ok("ingest_arrow_handle", {"handleId": handle, "uri": self.uri, "table": table, "mode": mode, **options})

    def load_fails(self, server, handle, table, mode="append", **options) -> str:
        return server.refused("ingest_arrow_handle", {"handleId": handle, "uri": self.uri, "table": table, "mode": mode, **options})


@pytest.fixture
def postgresql(pg):
    return Database("postgresql", pg.uri, lambda sql: [tuple(row.values()) for row in (pg(sql) or pa.table({})).to_pylist()])


@pytest.fixture
def duck(tmp_path, need):
    need("duckdb")
    duckdb = pytest.importorskip("duckdb")
    file = tmp_path / "own.duckdb"

    def run(sql):
        with duckdb.connect(str(file)) as connection:
            return connection.execute(sql).fetchall()

    return Database("duckdb", f"duckdb://{file}", run)


@pytest.fixture
def maria(mysql):
    return Database("mysql", mysql.uri, mysql)


@pytest.fixture(params=["postgresql", "duck", "maria"], ids=["postgresql", "duckdb", "mysql"])
def database(request):
    return request.getfixturevalue(request.param)


# ------------------------------------------------------------------------------------------ adding to a table that is there


def test_rows_go_by_name_into_the_types_of_the_table(server, tmp_path, database):
    """Some drivers go by position, and some send the bytes of one type as another. Neither may be seen in the table."""
    database.run("drop table if exists staff")
    database.run("create table staff (last_name varchar(40), first_name varchar(40), salary bigint, share double precision, age bigint)")
    ada = pa.table({"first_name": ["Ada"], "last_name": ["Lovelace"], "age": pa.array([36], pa.int32()), "salary": pa.array([1200.0]), "share": [Decimal("99.99")]})
    grace = pa.table({"share": pa.array([2], pa.int64()), "age": pa.array([85], pa.uint8()), "salary": pa.array([Decimal("3400.00")]), "last_name": ["Hopper"], "first_name": ["Grace"]})
    for n, (people, mode) in enumerate([(ada, "append"), (grace, "create_append")]):
        database.load(server, hold(server, people, tmp_path / f"{n}.arrow"), "staff", mode)
    assert sorted(database.run("select first_name, last_name, age, salary, share from staff")) == [("Ada", "Lovelace", 36, 1200, 99.99), ("Grace", "Hopper", 85, 3400, 2.0)]

    # What would lose something is refused, whole, and says which column it was.
    half = hold(server, ada.set_column(3, "salary", pa.array([1200.5])), tmp_path / "half.arrow")
    said = database.load_fails(server, half, "staff")
    assert "Column 'salary' is int64 in the table" in said and "1200.5" in said and "nothing was" in said
    nick = hold(server, ada.append_column("nick", pa.array(["A"])), tmp_path / "nick.arrow")
    assert "The table has no column named 'nick'. It has: last_name, first_name, salary, share, age" in database.load_fails(server, nick, "staff")


def test_columns_that_the_rows_do_not_have(server, tmp_path, database):
    """They get their defaults, and computed ones are computed. Two of the drivers write to all columns by position, so for them the rows take a detour."""
    more = {"postgresql": ("serial", "stored"), "duckdb": ("int default nextval('ap_ids')", ""), "mysql": ("int auto_increment primary key", "stored")}[database.name]
    if database.name == "duckdb":
        database.run("create sequence ap_ids")
    database.run("drop table if exists ap")
    database.run(f"create table ap (id {more[0]}, name varchar(20), qty int default 7 check (qty > 0), twice int generated always as (qty * 2) {more[1]}, note varchar(5) default 'x')")
    done = database.load(server, hold(server, pa.table({"qty": [1, 2], "name": ["a", "b"]}), tmp_path / "ap.arrow"), "ap", parallelConnections=3)
    assert database.run("select id, name, qty, twice, note from ap order by id") == [(1, "a", 1, 2, "x"), (2, "b", 2, 4, "x")]
    if database.name != "postgresql":
        assert done["structuredContent"]["connections"] == 1 and "One connection was used, because the table has columns that the rows do not have" in text_of(done)
        assert done["structuredContent"]["transactional"] is True
    assert "nothing was written" in database.load_fails(server, hold(server, pa.table({"qty": [3, -1], "name": ["c", "d"]}), tmp_path / "bad.arrow"), "ap")
    said = database.load_fails(server, hold(server, pa.table({"qty": [3], "name": ["c"], "twice": [6]}), tmp_path / "twice.arrow"), "ap")
    assert "'twice' of the table is computed" in said or '"twice" is a generated column' in said, said
    assert database.run("select count(*) from ap") == [(2,)]


def test_what_would_lose_something_is_refused(server, tmp_path, database):
    """Databases round: a time becomes the day that it is on, and 23:59:59.9 the next day. Nobody would notice."""
    database.run("drop table if exists exact")
    database.run(f"create table exact (d date, t {'datetime' if database.name == 'mysql' else 'timestamp(0)'}, p decimal(10,2), n bigint, x double precision, f boolean)")
    day, late = datetime(2024, 5, 1), datetime(2024, 5, 1, 23, 59, 59, 900_000)
    for n, (column, values, stored) in enumerate([
        ("d", pa.array([late]), None),
        ("d", pa.array([day]), day.date()),
        ("t", pa.array([late]), None),
        ("t", pa.array([late.replace(microsecond=0)]), late.replace(microsecond=0)),
        ("p", pa.array([30.555]), None),
        ("p", pa.array([12.5]), Decimal("12.50")),
        ("p", pa.array([Decimal("1.2399")]), None),
        ("p", pa.array([7], pa.int64()), Decimal("7.00")),
        ("p", pa.array(["7.25"]), Decimal("7.25")),
        ("n", pa.array(["30.5"]), None),
        ("n", pa.array(["30"]), 30),
        ("x", pa.array([2**53 + 1]), None),
        ("f", pa.array([2.0]), 2 if database.name == "mysql" else None),  # a boolean is a small number there
        ("f", pa.array([1]), True),
    ]):
        database.run("delete from exact")
        handle = hold(server, pa.table({column: values}), tmp_path / f"{n}.arrow")
        if stored is None:
            assert f"Column '{column}'" in database.load_fails(server, handle, "exact"), (column, values)
            assert database.run("select count(*) from exact") == [(0,)]
        else:
            database.load(server, handle, "exact")
            [(got,)] = database.run(f"select {column} from exact")
            assert (Decimal(got) if column == "p" else got) == stored, (column, values)


def test_a_column_without_values(server, tmp_path, database):
    """In a CSV file nobody can tell the type of an empty column. A table made from it takes the values of the next file."""
    database.run("drop table if exists notes")
    for name, rows in (("day1", "1,\n2,\n"), ("day2", "3,call back\n"), ("day3", "4,\n")):
        (tmp_path / f"{name}.csv").write_text("id,note\n" + rows)
        database.load(server, server.ok("scan_object_storage", {"uri": str(tmp_path / f"{name}.csv")})["structuredContent"]["handleId"], "notes", "create_append")
    assert database.run("select id, note from notes order by id") == [(1, None), (2, None), (3, "call back"), (4, None)]


def test_postgresql_gets_values_and_not_their_bits(server, tmp_path, postgresql):
    """Its driver writes each value in the type it has, and PostgreSQL takes any bytes of the right length: 30.5 for a bigint became 4629278204471803904."""
    postgresql.run("drop type if exists mood cascade")
    postgresql.run("create type mood as enum ('ok', 'sad')")
    for name, of in (("posint", "int check (value > 0)"), ("price", "numeric(8,3)"), ("fair", "price")):  # one of them is a domain over a domain
        postgresql.run(f"drop domain if exists {name} cascade")
        postgresql.run(f"create domain {name} as {of}")
    a, b = uuid.UUID(int=1), uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
    noon = datetime(2024, 5, 1, 12, tzinfo=timezone.utc)
    for n, (kind, values, stored) in enumerate([
        ("bigint", pa.array([30.0, None]), [30, None]),
        ("bigint", pa.array([30.5]), None),
        ("bigint", pa.array(["12"]), [12]),
        ("bigint", pa.array(["twelve"]), None),
        ("bigint", pa.array([noon]), None),
        ("integer", pa.array([7, -1], pa.int64()), [7, -1]),
        ("integer", pa.array([1 << 40], pa.int64()), None),
        ("smallint", pa.array([300], pa.uint32()), [300]),
        ("double precision", pa.array([1 << 40], pa.int64()), [float(1 << 40)]),
        ("double precision", pa.array([(1 << 53) + 1], pa.int64()), None),  # a double has no such number
        ("real", pa.array([0.5]), [0.5]),
        ("real", pa.array([1e300]), None),
        ("numeric", pa.array([7], pa.int16()), [Decimal(7)]),
        ("numeric", pa.array([0.1, 1e20]), [Decimal("0.1"), Decimal(10**20)]),
        ("numeric(12,2)", pa.array([Decimal("8.75")], pa.decimal64(5, 2)), [Decimal("8.75")]),
        ("numeric(12,2)", pa.array([12.5, 0.1]), [Decimal("12.50"), Decimal("0.10")]),
        ("numeric(12,2)", pa.array([Decimal("1.239")]), None),
        ("numeric(12,2)[]", pa.array([[12.5, None]]), ["{12.50,NULL}"]),
        ("numeric(12,2)[]", pa.array([[0.125]]), None),
        ("numeric", pa.array([2**64 - 1], pa.uint64()), [Decimal(2**64 - 1)]),
        ("money", pa.array([100], pa.int64()), None),  # which counts cents
        ("text", pa.array([7, None]), ["7", None]),
        ("varchar(20)", pa.array([Decimal("1.50")]), ["1.50"]),
        ("date", pa.array([date(2024, 5, 1)], pa.date64()), [date(2024, 5, 1)]),
        ("date", pa.array([noon.replace(tzinfo=None)]), None),  # its time of day would be gone
        ("timestamp", pa.array([date(2024, 5, 1)]), [datetime(2024, 5, 1)]),
        ("timestamptz", pa.array([noon], pa.timestamp("ms", "UTC")), [noon]),
        ("timestamp", pa.array([1], pa.timestamp("ns")), None),  # the driver would cut the nanosecond off
        ("timestamp(1)", pa.array([noon.replace(tzinfo=None, microsecond=250_000)]), None),
        ("time", pa.array(["08:30:00.5"]), [clock(8, 30, 0, 500_000)]),
        ("time(0)", pa.array([clock(8, 30, 0, 500_000)]), None),
        ("boolean", pa.array([1, 0], pa.int64()), [True, False]),
        ("boolean", pa.array([2], pa.int64()), None),
        ("uuid", pa.array([a.bytes, b.bytes], pa.uuid()), [a, b]),
        ("uuid", pa.array([str(a), str(b)]), [a, b]),
        ("uuid", pa.array(["not one"]), None),
        ("mood", pa.array(["ok", None]), ["ok", None]),
        ("mood[]", pa.array([["ok", "sad"]]), [["ok", "sad"]]),
        ("posint", pa.array([5], pa.int64()), [5]),
        ("posint", pa.array([5.5]), None),
        ("fair", pa.array([1.125]), [Decimal("1.125")]),
        ("fair", pa.array([1.12345]), None),
        ("bigint", pa.nulls(2), [None, None]),
        ("date", pa.nulls(1), [None]),
        ("numeric", pa.nulls(1), [None]),
        ("jsonb", pa.array(['{"a": 1}']), ['{"a": 1}']),
        ("bytea", pa.array([b"\x00\x01"]), [b"\x00\x01"]),
        ("real[]", pa.array([[0.5, None], []], pa.list_(pa.float64())), [[0.5, None], []]),
        ("integer[]", pa.array([[0.5]], pa.list_(pa.float64())), None),
    ]):
        table = f"kind_{n}"
        postgresql.run(f"drop table if exists {table}")
        postgresql.run(f"create table {table} (n serial, v {kind})")
        handle = hold(server, pa.table({"v": values}), tmp_path / f"{n}.arrow")
        if stored is None:
            assert "Column 'v'" in postgresql.load_fails(server, handle, table), kind
            assert postgresql.run(f"select count(*) from {table}") == [(0,)], kind
        else:
            postgresql.load(server, handle, table)
            as_text = "::text" if kind.startswith("numeric") or kind == "fair" else ""
            got = [row[0] for row in postgresql.run(f"select v{as_text} from {table} order by n")]
            assert ([value and Decimal(value) for value in got] if as_text and "[" not in kind else got) == stored, (kind, values.type)
    # What the database itself does not take, it refuses itself.
    postgresql.run("drop table if exists moods")
    postgresql.run("create table moods (v mood, w posint)")
    for column, value, why in (("v", "fine", "invalid input value for enum mood"), ("w", -5, "violates check constraint")):
        assert why in postgresql.load_fails(server, hold(server, pa.table({column: [value]}), tmp_path / "m.arrow"), "moods")
    # It takes a time without a zone in the zone of the session, and its driver takes it in UTC.
    postgresql.run("create table if not exists zoned (at timestamptz)")
    said = text_of(postgresql.load(server, hold(server, pa.table({"at": [noon.replace(tzinfo=None)]}), tmp_path / "z.arrow"), "zoned"))
    assert "Column at has a time zone in the table and none in the rows: its times were taken as UTC." in said


def test_a_copy_has_the_types_of_the_original(server, postgresql, duck):
    """A numeric leaves PostgreSQL's driver as text, and other drivers have integers that PostgreSQL does not. The copy is still of numbers."""
    postgresql.run("drop table if exists orders")
    postgresql.run("create table orders (id uuid, amount numeric(10,2), note jsonb, loose numeric, prices numeric(10,2)[], cost money, ip inet)")
    postgresql.run("""insert into orders values ('00000000-0000-0000-0000-000000000001', 8.75, '{"a": 1}', 0.125, '{1.50}', '12.34', '10.0.0.1'), (null, 15, null, 'NaN', null, null, null)""")
    asked = server.ok("query_database", {"uri": postgresql.uri, "sql": "select * from orders"})
    assert "Money is counted in the smallest unit of its currency, so 1234 is 12.34: cost." in text_of(asked) and "only as the bytes that PostgreSQL sends: ip (inet)." in text_of(asked)
    held = asked["structuredContent"]["handleId"]
    said = text_of(duck.load(server, held, "orders", "create"))
    assert duck.run("select amount, cost from orders order by amount desc") == [(Decimal("15.00"), None), (Decimal("8.75"), 1234)]
    assert duck.run("select typeof(amount), typeof(loose), typeof(prices) from orders limit 1") == [("DECIMAL(10,2)", "VARCHAR", "VARCHAR[]")]
    for told in ("Column loose is a PostgreSQL numeric without fixed limits, and was written as text.", "Column prices has lists of PostgreSQL numeric without fixed limits",
                 "Column cost is a PostgreSQL money, and was written as a whole number", "Column ip is a PostgreSQL inet, and was written as the bytes"):
        assert told in said, said
    numeric = server.ok("query_database", {"uri": postgresql.uri, "sql": "select prices, amount from orders where cost is not null"})["structuredContent"]["handleId"]
    postgresql.load(server, numeric, "listed", "replace")
    assert postgresql.run("select udt_name from information_schema.columns where table_name = 'listed' order by ordinal_position") == [("_numeric",), ("numeric",)]
    assert postgresql.run("select prices::text, amount::text from listed") == [("{1.5}", "8.75")]

    held = server.ok("query_database", {"uri": postgresql.uri, "sql": "select id, amount, note from orders"})["structuredContent"]["handleId"]
    postgresql.load(server, held, "copied", "replace")
    assert postgresql.run("select column_name, data_type from information_schema.columns where table_name = 'copied' order by ordinal_position") == [("id", "uuid"), ("amount", "numeric"), ("note", "json")]
    held = server.ok("query_database", {"uri": duck.uri, "sql": "select 18446744073709551615::ubigint as h"})["structuredContent"]["handleId"]
    postgresql.load(server, held, "hashes", "replace")
    assert postgresql.run("select h::text from hashes") == [("18446744073709551615",)]


def test_layouts_that_duckdb_misreads_are_rewritten(tmp_path, server, duck):
    """It reads a dictionary inside a fixed-size list as the numbers of its entries. The others it reads itself."""
    words = pa.array(["x", "y", "x", None]).dictionary_encode()
    table = pa.table({"id": [1, 2], "pairs": pa.FixedSizeListArray.from_arrays(words, 2), "coded": pa.array(["a", "a"]).dictionary_encode()})
    done = duck.load(server, hold(server, table, tmp_path / "t.arrow"), "t", "create")
    assert duck.run("select pairs, coded from t order by id") == [(("x", "y"), "a"), (("x", None), "a")]
    assert [column["arrowType"] for column in done["structuredContent"]["columns"]] == ["int64", "fixed_size_list<item: string>[2]", "dictionary<values=string, indices=int32, ordered=0>"]


# ------------------------------------------------------------------------------------------ all or nothing


def test_calls_on_one_duckdb_file(server, tmp_path, duck):
    """DuckDB is a library, and two of its databases on one file undo each other's work. Calls that run side by side use one."""
    handle = hold(server, numbers(20_000), tmp_path / "n.arrow")
    os.symlink(tmp_path, tmp_path / "again")
    file = duck.uri.removeprefix("duckdb://")
    spellings = [file, file.replace("/own.", "/./own."), file.replace("/own.", "/again/own."), file]
    for turn in range(4):
        loads = [server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": f"duckdb://{spelling}", "table": f"t{turn}_{n}"}}) for n, spelling in enumerate(spellings)]
        for answer in answers_to(server, loads).values():
            assert not answer.get("isError"), text_of(answer)
        assert duck.run("select count(*), min(estimated_size), max(estimated_size) from duckdb_tables()") == [(4 * (turn + 1), 20_000, 20_000)]
    # A file that is open in one way cannot be opened in another at the same time, and is free again afterwards.
    assert server.ok("query_database", {"uri": f"{duck.uri}?access_mode=read_only", "sql": "select count(*) as n from t0_0"})["structuredContent"]["rowCount"] == 1
    assert "read-only" in server.refused("query_database", {"uri": f"{duck.uri}?access_mode=read_only", "sql": "create table x (a int)"})


def test_a_duckdb_file_by_any_other_name(server, tmp_path, need, producer):
    """A relative path or a link names a file that is not there yet, and SQL can attach one. The database that is open on it already is still the only one."""
    need("duckdb")
    duckdb = pytest.importorskip("duckdb")
    handle = hold(server, numbers(1000), tmp_path / "n.arrow")
    ingest = lambda name, uri, **more: server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": name, "uri": uri, "table": "b" if name == handle else "a"}}, **more)  # noqa: E731
    query = lambda uri, sql: server.post("tools/call", {"name": "query_database", "arguments": {"uri": uri, "sql": sql}})  # noqa: E731

    def by_link(file):
        return ingest(handle, f"duckdb://{file}.link")

    def by_hard_link(file):
        os.link(file, f"{file}.hard")
        return ingest(handle, f"duckdb://{file}.hard")

    def attached(file):
        return query("duckdb://", f"attach '{file}' as lake; create table lake.b as select 1 as x")

    def attached_to_another(file):
        return query(f"duckdb://{file}.other", f"ATTACH '{file}' AS lake; insert into lake.b select 1 as x")

    for n, second in enumerate((lambda file: ingest(handle, f"duckdb://{os.path.relpath(file)}"), by_link, by_hard_link, attached, attached_to_another)):
        file = tmp_path / f"{n}.duckdb"
        os.symlink(file, f"{file}.link")
        if second is attached_to_another:
            with duckdb.connect(str(file)) as connection:
                connection.execute("create table b (x int)")
        other = producer(numbers(200_000))
        calls = [ingest(HANDED, f"duckdb://{os.path.relpath(file)}", meta=other.meta)]
        until(lambda: other.asked.is_set() and file.exists())  # the first has it open now, and goes on when it is told to
        calls.append(second(file))
        if second in (attached, attached_to_another):
            server.silent()  # it waits until the file is free
        other.go_on.set()
        for answer in answers_to(server, calls).values():
            assert not answer.get("isError"), text_of(answer)
        with duckdb.connect(str(file), read_only=True) as connection:
            assert connection.execute("select (select count(*) from a), (select count(*) from b)").fetchall() == [(200_000, 1000 if n < 3 else 1)], n
    for answer in answers_to(server, [query("duckdb://", f"attach '{file}' as lake; create table lake.t{n} as select * from range(100000)") for n in range(4)]).values():
        assert not answer.get("isError"), text_of(answer)
    with duckdb.connect(str(file), read_only=True) as connection:
        assert connection.execute("select sum(estimated_size) from duckdb_tables() where table_name like 't%'").fetchall() == [(400_000,)]


def test_mysql_keeps_the_old_table_until_the_new_one_is_whole(server, tmp_path, maria):
    """In MySQL making a table ends the transaction. So the rows go into another table first, which then takes the name."""
    maria.run("drop table if exists prices, fresh")
    maria.run("create table prices (id bigint, price double)")
    maria.run("insert into prices values (1, 9.99), (2, 19.99)")
    rows = 9000  # the driver sends them in several statements
    poisoned = pa.table({"id": pa.array(range(rows), pa.int64()), "price": [1.5] * (rows - 1) + [float("nan")]})  # MySQL has no NaN
    bad = hold(server, poisoned, tmp_path / "bad.arrow", max_chunksize=2000)
    for mode, table in (("replace", "prices"), ("create", "fresh"), ("create_append", "fresh")):
        for connections in (1, 3):
            said = maria.load_fails(server, bad, table, mode, parallelConnections=connections)
            assert "Out of range value" in said and ("nothing was changed" if table == "prices" else "nothing was written") in said, said
    assert "rolled back: nothing was written" in maria.load_fails(server, bad, "prices", "append")
    assert maria.run("select * from prices order by id") == [(1, 9.99), (2, 19.99)]
    assert "already exists" in maria.load_fails(server, bad, "prices", "create")
    assert maria.run("show tables like 'fresh'") == () and maria.run("show tables like 'mcp_load%'") == ()  # nothing is left lying about

    good = hold(server, numbers(9000), tmp_path / "good.arrow", max_chunksize=2000)
    done = maria.load(server, good, "prices", "replace", parallelConnections=3)
    assert maria.run("select count(*), count(distinct id), max(name) from prices") == [(9000, 9000, "row 999")]
    assert "took its place when it was complete" in text_of(done) and done["structuredContent"]["staged"] is True and done["structuredContent"]["transactional"] is False
    assert maria.run("show tables like 'mcp_load%'") == ()

    # Some engines have no transactions. There a rollback says that it worked, and the rows stay.
    maria.run("drop table if exists plain")
    maria.run("create table plain (id bigint primary key, name text) engine = MyISAM")
    assert "Tables of the engine MyISAM have no transactions." in text_of(maria.load(server, hold(server, numbers(10), tmp_path / "ten.arrow"), "plain"))
    said = maria.load_fails(server, hold(server, numbers(12).slice(5), tmp_path / "again.arrow"), "plain")
    assert "Duplicate entry" in said and "rows written before the failure stay there" in said, said


def test_mysql_puts_things_back(server, tmp_path, maria, producer):
    """A table that others refer to cannot be replaced, and a load that is cancelled leaves nothing lying about."""
    maria.run("drop table if exists sales, goods")
    maria.run("create table goods (id bigint primary key, name varchar(20))")
    maria.run("create table sales (good bigint, foreign key (good) references goods (id))")
    maria.run("insert into goods values (7, 'old')")
    maria.run("insert into sales values (7)")
    said = maria.load_fails(server, hold(server, numbers(10), tmp_path / "n.arrow"), "goods", "replace")
    assert "foreign key constraint" in said and "nothing was changed" in said, said
    assert maria.run("select id, name from goods") == [(7, "old")]
    assert "REFERENCES `goods` (`id`)" in maria.run("show create table sales")[0][1]  # and not to a table that took its place

    for table, made in (("fresh", "fresh"), ("goods", "mcp_load%")):  # a new table, and one that is there
        maria.run("drop table if exists sales")
        other = producer(numbers(4000))
        load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": maria.uri, "table": table, "mode": "replace"}}, meta=other.meta)
        until(lambda: len(maria.run(f"show tables like '{made}'")) == 1)
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": load}})
        until(lambda: maria.run(f"show tables like '{made}'") == ())
        assert server.result("ping", modern=False) == {} and maria.run("select id, name from goods") == [(7, "old")]


class Relay:
    """Passes connections on to another port, until they are cut."""

    def __init__(self, port):
        self.to, self.door, self.ends = port, socket.create_server(("127.0.0.1", 0)), []
        self.port = self.door.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                near = self.door.accept()[0]
            except OSError:
                return
            far = socket.create_connection(("127.0.0.1", self.to))
            self.ends += [near, far]
            for one, other in ((near, far), (far, near)):
                threading.Thread(target=self.pump, args=(one, other), daemon=True).start()

    @staticmethod
    def pump(one, other):
        try:
            while data := one.recv(1 << 16):
                other.sendall(data)
            other.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def cut(self):
        for end in self.ends:
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:  # it has ended by itself
                pass
        self.ends.clear()


@pytest.mark.parametrize("ending", ["cancelled", "cut off"])
def test_mysql_does_not_put_a_table_in_place_that_nobody_waits_for(server, tmp_path, maria, mysql_database, ending):
    """To rename a table MySQL waits for everyone who reads it, for up to a year, and does not notice when nobody waits for the answer. Then it carries it out."""
    port = int(maria.uri.rsplit(":", 1)[1].split("/")[0])
    relay = Relay(port)
    maria.run("drop table if exists prices")
    maria.run("create table prices (id bigint, name text)")
    maria.run("insert into prices values (1, 'old')")
    arguments = {"handleId": hold(server, numbers(10), tmp_path / "n.arrow"), "uri": maria.uri.replace(f":{port}/", f":{relay.port}/"), "table": "prices", "mode": "replace"}
    waiting = lambda: [row for row in maria.run("show full processlist") if str(row[7]).startswith("RENAME") and "metadata lock" in str(row[6])]  # noqa: E731
    with mysql_database[1](autocommit=False) as reader, reader.cursor() as cursor:
        cursor.execute("select * from prices")
        load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": arguments})
        until(waiting)
        if ending == "cancelled":
            server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": load}})
        else:
            relay.cut()
        until(lambda: not waiting())
        reader.commit()
    if ending == "cancelled":
        until(lambda: maria.run("show tables like 'mcp_load%'") == ())
        server.silent()
    else:
        assert "nothing was changed" in text_of(answers_to(server, [load])[load])
    assert maria.run("select id, name from prices") == [(1, "old")] and maria.run("show tables like 'mcp_load%'") == ()
    relay.door.close()


def test_mysql_users_who_may_only_add(server, tmp_path, maria):
    """Who may make tables and fill them can do that. To replace one takes more, and that is found out before any row is loaded."""
    address, database = maria.uri.rsplit("/", 1)
    user = f"loader_{os.urandom(4).hex()}"
    maria.run(f"create user '{user}'@'%' identified by 'pw'")
    try:
        maria.run(f"grant select, insert, create on {database}.* to '{user}'@'%'")
        maria.run("drop table if exists added")
        loader = Database("mysql", f"mysql://{user}:pw@{address.rsplit('@')[-1]}/{database}", maria.run)
        handle = hold(server, numbers(10), tmp_path / "n.arrow")
        for mode, rows in (("create", 10), ("append", 20)):
            loader.load(server, handle, "added", mode)
            assert maria.run("select count(*) from added") == [(rows,)]
        said = loader.load_fails(server, handle, "added", "replace")
        assert "takes the rights CREATE, INSERT, ALTER and DROP" in said and "Nothing was changed" in said, said
        assert maria.run("select count(*) from added") == [(20,)] and maria.run("show tables like 'mcp_load%'") == ()
    finally:
        maria.run(f"drop user '{user}'@'%'")


def test_a_duckdb_file_behind_a_profile(start, tmp_path, duck):
    """Nobody can tell from its name that a profile leads to a file that another call has open. Calls that open it in different ways take turns."""
    file = duck.uri.removeprefix("duckdb://")
    for name in ("lake", "pond"):
        (tmp_path / f"{name}.toml").write_text(f'profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = "{file}"\n')
    for turn in range(3):
        server = start(env={"ADBC_PROFILE_PATH": str(tmp_path)})
        handle = hold(server, numbers(20_000), tmp_path / "n.arrow")
        uris = ("profile://lake", duck.uri, "profile://pond", "profile://lake")
        loads = {server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": uri, "table": f"t{turn}_{n}"}}): f"t{turn}_{n}" for n, uri in enumerate(uris)}
        for answer in answers_to(server, loads).values():
            assert not answer.get("isError"), text_of(answer)
        assert duck.run("select count(*), min(estimated_size), max(estimated_size) from duckdb_tables()") == [(4 * (turn + 1), 20_000, 20_000)]
    # Somebody points the profile at another file, while the server runs.
    moved = tmp_path / "moved.duckdb"
    (tmp_path / "lake.toml").write_text((tmp_path / "lake.toml").read_text().replace(file, str(moved)))
    loads = [server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": uri, "table": f"m{n}"}}) for n, uri in enumerate([f"duckdb://{moved}", "profile://lake"] * 3)]
    for answer in answers_to(server, loads).values():
        assert not answer.get("isError"), text_of(answer)
    assert server.close() == 0
    with pytest.importorskip("duckdb").connect(str(moved)) as connection:
        assert connection.execute("select count(*), min(estimated_size) from duckdb_tables()").fetchall() == [(6, 20_000)]


def test_mysql_and_postgresql_exchange_tables(server, maria, postgresql):
    maria.run("drop table if exists money")
    maria.run("create table money (id int, amount decimal(10,2), made datetime)")
    maria.run("insert into money values (1, 12.50, '2024-05-01 12:00:00'), (2, null, null)")
    held = server.ok("query_database", {"uri": maria.uri, "sql": "select * from money"})["structuredContent"]
    assert [column["arrowType"] for column in held["columns"]][1] == "decimal128(10, 2)"  # MySQL's driver says decimal64, which few others know
    postgresql.load(server, held["handleId"], "money", "replace")
    assert postgresql.run("select id, amount = 12.50 from money order by id") == [(1, True), (2, None)]
    back = server.ok("query_database", {"uri": postgresql.uri, "sql": "select id, amount::numeric(10,2) as amount from money"})["structuredContent"]["handleId"]
    maria.load(server, back, "money_back", "replace")
    assert maria.run("select id, amount from money_back order by id") == [(1, Decimal("12.50")), (2, None)]


def test_a_source_that_fails_half_way(server, tmp_path, postgresql, producer):
    """Rows that came before an error are not a result, and not a table."""
    count = "with recursive n(i) as (select 0 union all select i + 1 from n limit 10000) "
    said = server.refused("query_database", {"uri": "sqlite://", "sql": count + "select abs(case when i = 5000 then -9223372036854775808 else i end) as v from n"})
    assert "integer overflow" in said
    said = server.refused("query_database", {"uri": postgresql.uri, "sql": "select 1 / (50000 - n) as v from generate_series(1, 100000) n"})
    assert "division by zero" in said

    postgresql.run("drop table if exists part")
    other = producer(numbers(3000))
    other.breaks = True
    other.go_on.set()
    for uri, there in ((postgresql.uri, lambda: postgresql.run("select count(*) from information_schema.tables where table_name = 'part'") == [(0,)]),
                       (f"sqlite:///{tmp_path}/part.db", lambda: sqlite3.connect(tmp_path / "part.db").execute("select count(*) from sqlite_master").fetchall() == [(0,)])):
        said = server.refused("ingest_arrow_handle", {"handleId": HANDED, "uri": uri, "table": "part"}, meta=other.meta)
        assert "the shelf fell down" in said and "nothing was written" in said, said
        assert there()


def test_a_table_goes_where_it_was_told_to(server, tmp_path, postgresql, maria, duck):
    """A schema or a catalog names another table of the same name. The one that was not named is not touched."""
    handle = hold(server, numbers(3), tmp_path / "n.arrow")
    postgresql.run("create schema if not exists staging")
    postgresql.run("drop table if exists public.placed, staging.placed")
    postgresql.run("create table public.placed as select 1 as kept")
    postgresql.load(server, handle, "placed", "replace", schema="staging")
    postgresql.load(server, handle, "placed", "append", schema="staging")
    assert postgresql.run("select count(*) from staging.placed") == [(6,)] and postgresql.run("select kept from public.placed") == [(1,)]
    assert "already exists" in postgresql.load_fails(server, handle, "placed", "create", schema="staging")

    other = maria.uri.rsplit("/", 1)[1] + "_other"
    maria.run(f"create database {other}")
    try:
        maria.run("drop table if exists placed")
        maria.run("create table placed (kept int)")
        for mode, rows in (("create", 3), ("replace", 3), ("append", 6)):
            maria.load(server, handle, "placed", mode, catalog=other)
            assert maria.run(f"select count(*) from {other}.placed") == [(rows,)] and maria.run("select count(*) from placed") == [(0,)]
    finally:
        maria.run(f"drop database {other}")

    duck.run("create schema staging")
    duck.load(server, handle, "elsewhere", "create", schema="", catalog="")  # as a model fills in what it does not need
    duck.load(server, handle, "placed", "create", schema="staging", catalog="own")
    assert duck.run("select table_catalog, table_schema from information_schema.tables where table_name = 'placed'") == [("own", "staging")]


def test_sqlite_has_one_writer(server, tmp_path):
    handle = hold(server, numbers(5000), tmp_path / "n.arrow", max_chunksize=500)
    db = tmp_path / "one.db"
    for _ in range(3):  # several connections to one file got in each other's way, sometimes after the old table was gone
        done = server.ok("ingest_arrow_handle", {"handleId": handle, "uri": f"sqlite:///{db}", "table": "t", "mode": "replace", "parallelConnections": 4})
        assert done["structuredContent"]["connections"] == 1 and "SQLite has one writer at a time" in text_of(done) and "in one transaction" in text_of(done)
    with sqlite3.connect(db) as connection:
        assert connection.execute("select count(*) from t").fetchall() == [(5000,)]


def test_a_database_in_memory_is_no_place_for_a_table(server, tmp_path, need):
    handle = hold(server, numbers(3), tmp_path / "n.arrow")
    for uri in ("sqlite://", "sqlite://:memory:", "sqlite://file:x?mode=memory", "duckdb://", "duckdb://:memory:"):
        assert "gone when this call ends" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "t", "releaseSourceHandle": True}), uri
    assert server.ok("export_handle_jsonld", {"handleId": handle})  # and the handle is still there


# ------------------------------------------------------------------------------------------ statements


def test_a_change_is_carried_out_whatever_is_shown_of_it(server, postgresql):
    """PostgreSQL undoes a statement whose rows are not all taken. A limit on the answer is not a limit on the change."""
    postgresql.run("drop table if exists jobs")
    postgresql.run("create table jobs as select n as id, 'open' as state, repeat('x', 2000) as body from generate_series(1, 5000) n")
    for sql, changed in [("update jobs set state = 'done' returning *", "done"), ("with moved as (update jobs set state = 'moved' returning *) select * from moved", "moved")]:
        done = server.ok("query_database", {"uri": postgresql.uri, "sql": sql, "maxRows": 10})
        assert done["structuredContent"]["rowCount"] == 10 and done["structuredContent"]["truncated"] is True
        assert postgresql.run(f"select count(*) from jobs where state = '{changed}'") == [(5000,)]


def test_a_cut_result_is_not_read_to_its_end(server, maria):
    """MySQL's driver reads all that is left of a result when it is let go. Told to stop first, it does not."""
    maria.run("drop table if exists digits, many")
    maria.run("create table digits (d int)")
    maria.run("insert into digits values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)")
    many = "select a.d, repeat('x', 200) as t from digits a, digits b, digits c, digits d, digits e, digits f"  # 1,000,000 rows, 200 MB
    sent = lambda: int(maria.run("show global status like 'Bytes_sent'")[0][1])  # noqa: E731
    before = sent()
    cut = server.ok("query_database", {"uri": maria.uri, "sql": many, "maxRows": 10})
    assert cut["structuredContent"]["rowCount"] == 10 and cut["structuredContent"]["truncated"] is True
    assert sent() - before < 50_000_000


def test_postgresql_statements_that_copy_does_not_take(server, postgresql):
    """The driver reads results with COPY, which PostgreSQL has for queries only."""
    postgresql.run("create or replace procedure doubled(inout x int) language plpgsql as 'begin x := x * 2; end'")
    for sql, name in [("explain select 1", "QUERY PLAN"), ("/* what */ show server_version", "server_version"), ("call doubled(21)", "x"), ("table pg_am", "amname"), ("values (1), (2)", "column1")]:
        result = server.ok("query_database", {"uri": postgresql.uri, "sql": sql})["structuredContent"]
        assert result["rowCount"] >= 1 and name in [column["name"] for column in result["columns"]], sql


def test_sqlite_columns_change_their_type(server, tmp_path):
    """SQLite has types for values and not for columns, and its driver takes a column's type from the first rows."""
    db = tmp_path / "loose.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (id integer, note)")
        connection.executemany("insert into t values (?, ?)", [(n, None if n < 1400 else f"note {n}") for n in range(1500)])
    whole = server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": "select * from t"})["structuredContent"]
    assert whole["rowCount"] == 1500 and [column["arrowType"] for column in whole["columns"]] == ["int64", "string"]
    none = server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": "select note from t where id < 0"})
    assert "without rows they all read as int64" in text_of(none)
    # Asking twice is for questions. A change is made once, and is not called a failure because of the rows it returned.
    numbers_to = "with recursive n(i) as (select 0 union all select i + 1 from n limit {}) insert into t select i + 10000, {} from n returning note"
    for rows, value, why in ((1500, "case when i < 1400 then null else 'x' end", None), (70_000, "case when i < 69000 then null else 'x' end", "Type mismatch"), (10, "cast(x'ff' as text)", "UTF8")):
        with sqlite3.connect(db) as connection:
            connection.execute("delete from t where id >= 10000")
        done = server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": numbers_to.format(rows, value)})
        with sqlite3.connect(db) as connection:
            assert connection.execute("select count(*) from t where id >= 10000").fetchall() == [(rows,)]
        if why is None:
            assert done["structuredContent"]["rowCount"] == rows
        else:
            assert "What it changed stays changed, but the rows it returned cannot be shown" in text_of(done) and why in text_of(done)

    # It also runs the first of several statements only.
    assert "One statement per call" in server.refused("query_database", {"uri": f"sqlite:///{db}", "sql": "delete from t where id = 1; delete from t where id = 2"})
    trigger = "create trigger keep after delete on t begin insert into t values (old.id, 'a;b'); insert into t values (-1, null); end;"
    assert "returned no table" in text_of(server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": trigger}))
    # And stops at a NUL, in a statement as in a name.
    assert "NUL" in server.refused("query_database", {"uri": f"sqlite:///{db}", "sql": "delete from t\0 where id = 1"})


def test_options_and_users_in_a_uri_reach_the_driver(server, tmp_path, need):
    db = tmp_path / "named #1.db"
    for uri, made in [(f"sqlite:///{db}?mode=rwc", db), (f"sqlite:////{tmp_path}/four.db?cache=shared", tmp_path / "four.db"), (f"SQLite://{tmp_path}/plain.db", tmp_path / "plain.db")]:
        server.ok("query_database", {"uri": uri, "sql": "create table t (a)"})
        assert made.exists(), uri
    assert "failed to open" in server.refused("query_database", {"uri": f"sqlite:///{tmp_path}/none.db?mode=ro", "sql": "select 1"})

    need("flightsql")
    seen = []

    class Watch(flight.ServerMiddlewareFactory):
        def start_call(self, info, headers):
            seen.append(headers.get("authorization"))
            raise flight.FlightUnauthenticatedError("only looking")

    class Door(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0", middleware={"watch": Watch()})

    with Door() as door:
        said = server.refused("query_database", {"uri": f"flightsql://reporter:p%40ss@127.0.0.1:{door.port}", "sql": "select 1"})
        assert "p%40ss" not in said and "p@ss" not in said
    assert "Basic cmVwb3J0ZXI6cEBzcw" in [value.rstrip("=") for (value,) in filter(None, seen)]  # reporter:p@ss


# ------------------------------------------------------------------------------------------ stopping


class Producer(flight.FlightServerBase):
    """Another server that holds a table, and goes quiet until it is told to go on."""

    def __init__(self, table: pa.Table, answers: bool):
        super().__init__("grpc://127.0.0.1:0")
        self.table, self.answers, self.asked, self.go_on, self.breaks = table, answers, threading.Event(), threading.Event(), False

    def do_get(self, context, ticket):
        def batches():
            first, *rest = self.table.to_batches(max_chunksize=self.table.num_rows // 2)
            yield first
            self.asked.set()
            self.go_on.wait(60)
            if self.breaks:
                raise flight.FlightInternalError("the shelf fell down")
            yield from rest

        if not self.answers:
            self.asked.set()
            self.go_on.wait(60)
        return flight.GeneratorStream(self.table.schema, batches())

    @property
    def meta(self) -> dict:
        endpoint = {"ticketBase64": "dA==", "locations": [f"grpc://127.0.0.1:{self.port}"]}
        return {INPUTS: {HANDED: {"version": "1.0.0", "handleId": HANDED, "transport": {"kind": "flight", "endpoints": [endpoint]}}}}


@pytest.fixture
def producer():
    started = []

    def make(table, answers=True) -> Producer:
        started.append(Producer(table, answers))
        return started[-1]

    yield make
    for server in started:
        server.go_on.set()
        server.shutdown()


@pytest.mark.parametrize("answers", [True, False], ids=["stops after a batch", "never answers"])
def test_a_server_that_goes_quiet_is_given_up(start, postgresql, producer, answers):
    """A load holds locks in the database. It does not hold them for as long as another server likes."""
    server = start("--input-timeout-seconds", "1")
    other = producer(numbers(1000), answers)
    postgresql.run("drop table if exists held")
    postgresql.run("create table held as select 1 as id, 'old' as name")
    said = server.refused("ingest_arrow_handle", {"handleId": HANDED, "uri": postgresql.uri, "table": "held", "mode": "replace"}, meta=other.meta)
    assert "it has sent nothing for 1 seconds" in said, said
    assert postgresql.run("select name from held") == [("old",)]
    assert "it has sent nothing for 1 seconds" in server.refused("export_handle_jsonld", {"handleId": HANDED, "maxRows": 1000}, meta=other.meta)
    # The process does not wait for it either.
    assert server.close(timeout=20) == 0


def test_a_cancelled_call_stops(server, postgresql, producer):
    """The statement ends in the database, what it wrote is undone, and nobody is sent an answer that nobody waits for."""
    postgresql.run("drop table if exists kept")
    postgresql.run("create table kept as select 1 as id, 'old' as name")
    busy = "select count(*) from pg_stat_activity where state <> 'idle' and pid <> pg_backend_pid() and (query like '%never_comes%' or query like 'COPY%kept%')"
    query = server.post("tools/call", {"name": "query_database", "arguments": {"uri": postgresql.uri, "sql": "select pg_sleep(600) as never_comes"}})
    other = producer(numbers(1000))
    load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": postgresql.uri, "table": "kept", "mode": "replace"}}, meta=other.meta)
    until(lambda: postgresql.run(busy) == [(2,)])
    for call in (query, load):
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call, "reason": "the user pressed stop"}})
    until(lambda: postgresql.run(busy) == [(0,)])
    assert postgresql.run("select name from kept") == [("old",)]
    assert server.result("ping", modern=False) == {}  # which reads the next line there is: it is the answer to this
    server.silent()


def test_calls_that_never_end_do_not_keep_others_waiting(server):
    """A driver that cannot be interrupted goes on. The place of a cancelled call is free all the same."""
    endless = "with recursive n(i) as (select 0 union all select i + 1 from n) select count(*) as c from n"
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": endless}}) for _ in range(8)]
    waiting = server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": "select 1 as one"}})
    server.silent()  # every thread is taken
    for call in calls:
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
    answer = server.read()
    assert answer["id"] == waiting and '{"one":1}' in text_of(answer["result"])
    server.process.terminate()
    assert server.process.wait(20) == 1 and "8 calls were still running when the signal to stop came, and got no answer. 8 did not stop." in server.stderr()


def test_a_connection_that_breaks(server, postgresql, producer):
    """The database drops an unfinished transaction with its connection. Whoever has to decide about trying again is told so."""
    postgresql.run("drop table if exists broken")
    postgresql.run("create table broken as select 1 as id, 'old' as name")
    other = producer(numbers(200_000))
    load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": postgresql.uri, "table": "broken", "mode": "append"}}, meta=other.meta)
    loading = "from pg_stat_activity where query like 'COPY%broken%' and pid <> pg_backend_pid()"
    until(lambda: postgresql.run(f"select count(*) {loading}") == [(1,)])
    postgresql.run(f"select pg_terminate_backend(pid) {loading}")
    other.go_on.set()
    said = text_of(answers_to(server, [load])[load])
    assert "the connection broke before the commit" in said and "nothing was written" in said, said
    assert postgresql.run("select count(*) from broken") == [(1,)]


# ------------------------------------------------------------------------------------------ what is told


def test_a_profile_keeps_its_address_and_password_to_itself(start, tmp_path, need):
    """A driver that cannot connect quotes what it was given. Of a profile that goes to the operator, not into the conversation."""
    need("postgresql")
    (tmp_path / "warehouse.toml").write_text('profile_version = 1\ndriver = "postgresql"\n\n[Options]\nuri = "postgresql://reporting:{{ env_var(PASSWORD) }}@127.0.0.1:1/sales"\n')
    for password in ("Kj8/vQ2xLm9T", "50%off", "p@ss/w0rd", "plain"):  # only the last one is right in a URI
        server = start(env={"ADBC_PROFILE_PATH": str(tmp_path), "PASSWORD": password})
        said = server.refused("query_database", {"uri": "profile://warehouse", "sql": "select 1"})
        assert said.startswith("Could not") and "profile://warehouse" in said and "error output of this server" in said
        assert not any(part in said for part in ("Kj8", "vQ2x", "50", "w0rd", '"', "127.0.0.1", "reporting")), said
        assert "profile://warehouse: Could not open the database: " in server.stderr()


def test_secrets_in_parameters_are_not_repeated(server, need, tmp_path):
    """Nobody has a list of the names that secrets go by. What is not known to be harmless is not shown."""
    said = server.refused("query_database", {"uri": "nosuchdriver://u@h/db?region=eu-1&motherduck_token=tok-3n&clientSecret=cl13nt&sslpassword=k3ypass&unheard_of=wh0knows", "sql": "select 1"})
    assert not any(secret in said for secret in ("tok-3n", "cl13nt", "k3ypass", "wh0knows")), said
    held = server.ok("query_database", {"uri": f"sqlite:///{tmp_path}/x.db?mode=rwc&key=t0psecret", "sql": "select 1 as one"})
    assert "t0psecret" not in json.dumps(held) and "mode=rwc&key=***" in json.dumps(held)
    need("postgresql", "flightsql")
    # A password that is not percent-encoded falls to pieces, and the driver quotes them.
    for password in ("Kj8/vQ2xLm9T", "Kj8@w0rd/vQ2x", "Kj8?vQ2x"):
        said = server.refused("query_database", {"uri": f"postgresql://u:{password}@127.0.0.1:1/db", "sql": "select 1"})
        assert not any(part in said for part in ("Kj8", "vQ2x", "w0rd")), said
    # Errors that quote the whole address, for a program to read and for a model.
    for name, arguments in (("query_database", {"sql": "select 1"}), ("ingest_arrow_handle", {"table": "t", "handleId": held["structuredContent"]["handleId"]})):
        said = server.refused(name, {"uri": "postgresql://u:hunter2@127.0.0.1:notaport/db", **arguments})
        assert "notaport" in said and "hunter2" not in said, said


def test_a_password_that_is_also_a_name(server, postgresql):
    """postgres:postgres is a common login. To cut the word out everywhere would hide the names, and give the password away."""
    address = postgresql.uri.split("@")[1]
    postgresql.run("create table if not exists test_logs (a int)")
    held = server.ok("query_database", {"uri": f"postgresql://test:test@{address}", "sql": "select * from test_logs"})
    assert held["structuredContent"]["prov:hadPrimarySource"] == f"postgresql://test:***@{address}"
    said = server.refused("query_database", {"uri": f"postgresql://test:test@{address}", "sql": "select * from test_logz"})
    assert 'relation "test_logz" does not exist' in said
    written = server.ok("ingest_arrow_handle", {"uri": f"postgresql://test:hunter2@{address}", "table": "t", "mode": "replace", "handleId": held["structuredContent"]["handleId"]})
    assert f"postgresql://test:***@{address}" in text_of(written) and "hunter2" not in json.dumps(written)
