"""What each database and its driver do in their own way, and that what is read and written is right all the same."""

import contextlib
import json
import os
import re
import socket
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from datetime import time as clock
from decimal import Decimal

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.ipc
import pytest
from conftest import INPUTS, Warehouse, free_port, text_of

HANDED = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"  # a handle that another server holds


def hold(server, table: pa.Table, path, **options) -> str:
    """Has the server hold `table`, by way of a file it scans. Returns the handle."""
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table, **options)
    return server.ok("scan_object_storage", {"uri": str(path)})["structuredContent"]["handleId"]


def numbers(rows: int) -> pa.Table:
    return pa.table({"id": pa.array(range(rows), pa.int64()), "name": [f"row {i}" for i in range(rows)]})


def until(true, seconds=30, pause=0.02):
    """Waits for something that is about to happen."""
    end = time.monotonic() + seconds
    while not true():
        assert time.monotonic() < end, "it did not happen"
        time.sleep(pause)


def has_open(server, file) -> bool:
    """Whether the server's process has a file open. To look at that does not disturb it, as opening the file here could."""
    descriptors = f"/proc/{server.process.pid}/fd"
    return any(os.path.realpath(f"{descriptors}/{number}") == os.path.realpath(file) for number in os.listdir(descriptors))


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
        ("n", pa.array(["30.5"], pa.string_view()), None),  # DuckDB is given some layouts as they are
        ("d", pa.array([late]).dictionary_encode(), None),
        ("p", pa.array([12.5]).dictionary_encode(), Decimal("12.50")),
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


def test_the_fields_of_a_struct_are_values_too(server, tmp_path, duck):
    """DuckDB rounds them as it does columns, and leaves out a field that the table does not have."""
    duck.run("create table nested (s struct(a bigint, b struct(c decimal(10,2))), m map(varchar, integer), l struct(n bigint)[])")
    whole = {"s": {"B": {"c": 1.25}, "a": 3.0}, "m": [("x", 2.0)], "l": [{"n": 4.0}, None]}
    kinds = pa.schema([("s", pa.struct([("B", pa.struct([("c", pa.float64())])), ("a", pa.float64())])), ("m", pa.map_(pa.string(), pa.float64())),
                       ("l", pa.list_(pa.struct([("n", pa.float64())])))])
    duck.load(server, hold(server, pa.Table.from_pylist([{}, whole, whole], kinds).slice(1), tmp_path / "whole.arrow"), "nested")
    row = ({"a": 3, "b": {"c": Decimal("1.25")}}, {"x": 2}, [{"n": 4}, None])
    assert duck.run("select * from nested") == [row, row]
    for n, (column, value) in enumerate([("s", {"B": {"c": 1.255}, "a": 3.0}), ("s", {"B": {"c": 1.25}, "a": 30.5}), ("m", [("x", 2.5)]), ("l", [{"n": 4.5}])]):
        said = duck.load_fails(server, hold(server, pa.Table.from_pylist([{**whole, column: value}], kinds), tmp_path / f"{n}.arrow"), "nested")
        assert f"Column '{column}'" in said, said
    for n, (column, value) in enumerate([("l", [{"n": 1, "other": 2}]), ("s", {"a": 1.0, "A": 2.0})]):  # no place for it, and one place for two
        said = duck.load_fails(server, hold(server, pa.table({column: [value]}), tmp_path / f"more{n}.arrow"), "nested")
        assert f"Column '{column}'" in said and "cannot be made into that without loss" in said and duck.run("select count(*) from nested") == [(2,)], said
    # What is below a null is nobody's value, whatever it is. And a union among the fields takes no nulls from the struct around it.
    hidden = pa.ListArray.from_arrays(pa.array([0, 1, 2], pa.int32()), pa.StructArray.from_arrays([pa.array([0.5, 6.0])], ["n"]), mask=pa.array([True, False]))
    duck.load(server, hold(server, pa.table({"l": hidden}), tmp_path / "hidden.arrow"), "nested")
    assert duck.run("select l from nested offset 2") == [(None,), ([{"n": 6}],)]
    duck.run("create table either (s struct(u union(a bigint, b varchar), n bigint))")
    choice = pa.UnionArray.from_sparse(pa.array([0, 1, 0], pa.int8()), [pa.array([1, None, 3]), pa.array([None, "x", None])], ["a", "b"])
    rows = pa.StructArray.from_arrays([choice, pa.array([1, 2, 3], pa.int32())], ["u", "n"], mask=pa.array([False, True, False]))
    duck.load(server, hold(server, pa.table({"s": rows}), tmp_path / "either.arrow"), "either")
    assert duck.run("select s from either") == [({"u": 1, "n": 1},), (None,), ({"u": 3, "n": 3},)]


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
        ("time", pa.array(["08:30"], pa.large_string()), [clock(8, 30)]),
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
    for value, told in ((noon.replace(tzinfo=None), True), (date(2024, 5, 1), True), (noon, False)):
        said = text_of(postgresql.load(server, hold(server, pa.table({"at": [value]}), tmp_path / "z.arrow"), "zoned"))
        assert ("Column at has a time zone in the table and none in the rows: its times were taken as UTC." in said) is told, said
    # Of rows that are not to be written nothing is said, also when they are in the same batch.
    postgresql.run("drop table if exists counts")
    postgresql.run("create table counts (v integer[])")
    postgresql.load(server, hold(server, pa.table({"v": [[1.0], [2.0, None], [2.5]]}), tmp_path / "l.arrow"), "counts", maxRows=2)
    assert postgresql.run("select v from counts") == [([1],), ([2, None],)]


def test_a_copy_has_the_types_of_the_original(server, tmp_path, postgresql, duck):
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
    duck.run("create table paid (cost decimal(10,2), ip blob)")  # where 1234 looks as if it were the amount
    said = text_of(duck.load(server, server.ok("query_database", {"uri": postgresql.uri, "sql": "select cost, ip from orders"})["structuredContent"]["handleId"], "paid"))
    assert "Column cost is a PostgreSQL money, and was written as a whole number of its smallest unit." in said and "Column ip is a PostgreSQL inet, and was written as the bytes" in said, said
    numeric = server.ok("query_database", {"uri": postgresql.uri, "sql": "select prices, amount from orders where cost is not null"})["structuredContent"]["handleId"]
    postgresql.load(server, numeric, "listed", "replace")
    assert postgresql.run("select udt_name from information_schema.columns where table_name = 'listed' order by ordinal_position") == [("_numeric",), ("numeric",)]
    assert postgresql.run("select prices::text, amount::text from listed") == [("{1.5}", "8.75")]
    said = text_of(server.ok("ingest_arrow_handle", {"handleId": numeric, "uri": f"sqlite:///{tmp_path / 'copy.db'}", "table": "listed", "columns": ["amount"]}))
    assert "Column amount was written as text, which is how it sorts: SQLite has no type for numeric." in said and "without fixed limits" not in said, said

    held = server.ok("query_database", {"uri": postgresql.uri, "sql": "select id, amount, note from orders"})["structuredContent"]["handleId"]
    postgresql.load(server, held, "copied", "replace")
    assert postgresql.run("select column_name, data_type from information_schema.columns where table_name = 'copied' order by ordinal_position") == [("id", "uuid"), ("amount", "numeric"), ("note", "json")]
    held = server.ok("query_database", {"uri": duck.uri, "sql": "select 18446744073709551615::ubigint as h"})["structuredContent"]["handleId"]
    postgresql.load(server, held, "hashes", "replace")
    assert postgresql.run("select h::text from hashes") == [("18446744073709551615",)]


def test_an_end_that_never_comes_is_not_a_date_in_the_past(server, postgresql):
    """PostgreSQL's driver overflows on 'infinity', and hands out a date that is 290,000 years ago. The answer says so."""
    ask = lambda values: text_of(server.ok("query_database", {"uri": postgresql.uri, "sql": f"select {values}"}))  # noqa: E731
    said = ask("'infinity'::timestamptz as valid_to, '-infinity'::timestamp as valid_from, 'infinity'::date as day, now() as made, null::date as gone")
    assert "Dates before 4713 BC are wrong here" in said and "They are in: valid_to, valid_from, day." in said, said
    assert "They are in: late." in ask("'294276-12-31'::timestamp as late, '4713-11-24 BC'::date as first, '4713-11-24 BC'::timestamp as earliest")
    assert "4713" not in ask("nullif('infinity'::timestamptz, 'infinity') as valid_to, '4713-11-24 BC'::date as first, 'infinity'::text as word")


def test_an_array_of_arrays(server, postgresql):
    """PostgreSQL's driver gives one list of all items. The answer says which columns that can be, and to_json() keeps the shape."""
    ask = lambda values: server.ok("query_database", {"uri": postgresql.uri, "sql": f"select {values}"})  # noqa: E731
    assert "in grid, to_json() in the SQL keeps the dimensions" in text_of(ask("array[[1,2],[3,4]] as grid, 1 as n"))
    assert "[[1,2],[3,4]]" in text_of(ask("to_json(array[[1,2],[3,4]]) as grid")) and "dimensions" not in text_of(ask("1 as n"))


def test_the_largest_numbers_of_duckdb(server, need):
    """Its driver gives a UHUGEINT from 2^127 on as a negative number. That is refused, and smaller ones and negative ones of other types are not."""
    need("duckdb")
    ask = lambda sql: {"uri": "duckdb://", "sql": sql}  # noqa: E731
    for sql in (f"select {2**127}::uhugeint as big, 1 as n", f"select [{2**128 - 1}::uhugeint] as big -- all of it", f"set threads = 1; select {{'x': {2**127}::uhugeint}} as big;"):
        said = server.refused("query_database", ask(sql))
        assert "UHUGEINT" in said and "(big)" in said and "CAST(... AS VARCHAR)" in said, said
    found = server.ok("query_database", ask("select 7::uhugeint as big, -7::hugeint as small, -7::decimal(38,0) as d"))
    assert re.search(r'"big":"?7"?,"small":"?-7"?,"d":"?-7"?}', text_of(found)) and "UHUGEINT" not in text_of(found), text_of(found)
    # Where DuckDB cannot say which column it is, or one has both kinds of numbers in it, the answer points at them.
    for sql in ("select {'u': 5::uhugeint, 'h': -1::hugeint} as big", f"create macro m() as table select {2**127}::uhugeint as big; call m()",
                f"create table t (big uhugeint); insert into t values ({2**127}) returning big"):
        said = text_of(server.ok("query_database", ask(sql)))
        assert "negative numbers of 38 digits in big. If they are of DuckDB's type UHUGEINT, they are 2^128 too small" in said, said


def test_postgresql_finds_a_table_as_sql_does(server, tmp_path, postgresql):
    """A table can be in any schema of the search path, and a new one goes into the first of them. There it would hide the one that SQL knows by that name."""
    postgresql.run("drop table if exists found_by_path")
    postgresql.run("create table found_by_path (id bigint, name text)")
    postgresql.run("create schema down")
    try:
        path = Database("postgresql", f"{postgresql.uri}?options=-csearch_path%3Ddown,public", postgresql.run)
        handle, in_down = hold(server, numbers(2), tmp_path / "n.arrow"), "The table is in the schema down."
        for mode, rows in (("create_append", 2), ("append", 4), ("replace", 2)):
            assert in_down not in text_of(path.load(server, handle, "found_by_path", mode))
            assert postgresql.run("select count(*) from public.found_by_path") == [(rows,)]
        assert "already exists" in path.load_fails(server, handle, "found_by_path", "create")
        assert postgresql.run("select count(*) from pg_tables where schemaname = 'down'") == [(0,)]
        for mode, rows in (("create", 2), ("append", 4), ("replace", 2)):
            assert in_down in text_of(path.load(server, handle, "made_by_path", mode))
            assert postgresql.run("select count(*) from down.made_by_path") == [(rows,)]
    finally:
        postgresql.run("drop schema down cascade")


def test_sqlite_keeps_as_text_what_it_has_no_type_for(server, tmp_path):
    db, day = tmp_path / "kinds.db", date(2024, 5, 1)
    table = pa.table({"price": [Decimal("12.50"), Decimal("8.75")], "at": [clock(12, 30), clock(8, 5, 0, 250_000)], "day": [day, day], "later": pa.nulls(2)})
    done = server.ok("ingest_arrow_handle", {"handleId": hold(server, table, tmp_path / "k.arrow"), "uri": f"sqlite:///{db}", "table": "kinds"})
    for column, kind in (("price", "decimal128(4, 2)"), ("at", "time64[us]")):
        assert f"Column {column} was written as text, which is how it sorts: SQLite has no type for {kind}." in text_of(done)
    assert "Column day" not in text_of(done)
    # A column that was empty has no type at all. So the numbers of the next file stay numbers.
    more = pa.table({"price": [Decimal("1.00")], "at": [clock(9)], "day": [day], "later": [10]})
    server.ok("ingest_arrow_handle", {"handleId": hold(server, more, tmp_path / "m.arrow"), "uri": f"sqlite:///{db}", "table": "kinds", "mode": "create_append"})
    with sqlite3.connect(db) as connection:
        assert connection.execute("select price, at, day, later, typeof(later) from kinds").fetchall() == [
            ("12.50", "12:30:00.000000", "2024-05-01", None, "null"), ("8.75", "08:05:00.250000", "2024-05-01", None, "null"), ("1.00", "09:00:00.000000", "2024-05-01", 10, "integer")]


def test_string_views_inside_other_layouts(server, tmp_path):
    """Arrow cannot pick values out of views by their positions. So run ends of them, and lists of them that are not in order, are held with plain values."""
    words = pa.array(["a", "b"], pa.string_view())
    lists = pa.ListViewArray.from_arrays(pa.array([1, 0, 0], pa.int32()), pa.array([1, 1, 2], pa.int32()), words)
    table = pa.table({"runs": pa.RunEndEncodedArray.from_arrays(pa.array([2, 3], pa.int32()), words), "lists": lists})
    with pa.ipc.new_file(tmp_path / "views.arrow", table.schema) as writer:
        writer.write_table(table)
    said = text_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "views.arrow")}))
    assert '{"runs":"a","lists":["b"]}\n{"runs":"a","lists":["a"]}\n{"runs":"b","lists":["a","b"]}' in said, said


def test_layouts_that_duckdb_misreads_are_rewritten(tmp_path, server, duck):
    """It reads a dictionary inside a fixed-size list as the numbers of its entries. The others it reads itself."""
    words = pa.array(["x", "y", "x", None]).dictionary_encode()
    table = pa.table({"id": [1, 2], "pairs": pa.FixedSizeListArray.from_arrays(words, 2), "coded": pa.array(["a", "a"]).dictionary_encode()})
    done = duck.load(server, hold(server, table, tmp_path / "t.arrow"), "t", "create")
    assert duck.run("select pairs, coded from t order by id") == [(("x", "y"), "a"), (("x", None), "a")]
    assert [column["arrowType"] for column in done["structuredContent"]["columns"]] == ["int64", "fixed_size_list<item: string>[2]", "dictionary<values=string, indices=int32, ordered=0>"]
    # What is in a list is converted by the same rules as what is not. DuckDB makes [2, 2] of [1.5, 2.5].
    duck.run("create table l (v int[])")
    assert "Column 'v'" in duck.load_fails(server, hold(server, pa.table({"v": [[1.5, 2.5]]}), tmp_path / "half.arrow"), "l")
    duck.load(server, hold(server, pa.table({"v": [[1.0, None], []]}), tmp_path / "whole.arrow"), "l")
    assert duck.run("select v from l") == [([1, None],), ([],)]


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


def test_a_commit_that_duckdb_refuses(server, tmp_path, duck):
    """Loads of the same keys at one time: DuckDB finds out at the commit, and has ended the transaction by then. Nothing was written, and that is said."""
    uri = f"duckdb://{tmp_path}/keys.duckdb"
    server.ok("query_database", {"uri": uri, "sql": "create table t (id bigint primary key, v varchar)"})
    held = server.ok("query_database", {"uri": "duckdb://", "sql": "select i as id, 'x' as v from range(200000) r(i)"})["structuredContent"]["handleId"]
    load = {"name": "ingest_arrow_handle", "arguments": {"handleId": held, "uri": uri, "table": "t", "mode": "append"}}
    answers = answers_to(server, [server.post("tools/call", load) for _ in range(4)])
    said = [text_of(answer) for answer in answers.values() if answer.get("isError")]
    assert len(said) == 3, said  # one of them wins
    for text in said:
        assert "duplicate key" in text and "not known" not in text, text
        assert "COMMIT" not in text or "the database refused the commit: nothing was written" in text, text
    assert '{"n":200000}' in text_of(server.ok("query_database", {"uri": uri, "sql": "select count(*) as n from t"}))


def test_a_duckdb_file_is_open_in_one_way_at_a_time(server, duck, producer):
    """Who asks to read only does not get the database of somebody who writes: it would let him write, too."""
    duck.run("create table kept as select 1 as id")
    other = producer(numbers(10))
    load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": duck.uri, "table": "loaded"}}, meta=other.meta)
    until(lambda: has_open(server, duck.uri.removeprefix("duckdb://")))  # the load has it
    drop = server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"{duck.uri}?access_mode=read_only", "sql": "drop table kept"}})
    server.silent()  # it waits for its turn
    other.go_on.set()
    got = answers_to(server, [load, drop])
    assert not got[load].get("isError") and "read-only" in text_of(got[drop]), text_of(got[drop])
    assert duck.run("select id from kept") == [(1,)]


def test_a_duckdb_file_by_any_other_name(start, tmp_path, monkeypatch, need, producer):
    """A relative path or a link names a file that is not there yet, and SQL can attach one. The database that is open on it already is still the only one."""
    need("duckdb")
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)  # so that a relative path is a bare name, of which no part is there yet
    server = start()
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
        until(lambda: has_open(server, file))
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


def test_mysql_puts_things_back(server, tmp_path, maria, mysql_database, producer):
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

    maria.run("drop table sales")
    with mysql_database[1]() as looking, looking.cursor() as cursor:
        for table, made in (("fresh", "fresh"), ("goods", "mcp_load%")) * 3:  # a new table, and one that is there
            other = producer(numbers(4000))
            load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": maria.uri, "table": table, "mode": "replace"}}, meta=other.meta)
            until(lambda: cursor.execute(f"show tables like '{made}'"), pause=0)  # the moment that it is made, before the driver has asked for a row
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
    own = maria.uri.rsplit("/", 1)[1]
    waiting = lambda: [row for row in maria.run("show full processlist") if row[3] == own and str(row[7]).startswith("RENAME") and "metadata lock" in str(row[6])]  # noqa: E731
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


@pytest.mark.parametrize("ending", ["cancelled", "cut off"])
def test_mysql_does_not_make_a_table_that_nobody_waits_for(server, tmp_path, maria, mysql_database, ending):
    """To make a table MySQL waits as well, for somebody else who is making one of that name. The load goes away at once, and no table comes of it later."""
    port = int(maria.uri.rsplit(":", 1)[1].split("/")[0])
    relay = Relay(port)
    maria.run("drop table if exists fresh")
    arguments = {"handleId": hold(server, numbers(10), tmp_path / "n.arrow"), "uri": maria.uri.replace(f":{port}/", f":{relay.port}/"), "table": "fresh", "mode": "create"}
    own = maria.uri.rsplit("/", 1)[1]
    doing = lambda sql, state: [row for row in maria.run("show full processlist") if row[3] == own and str(row[7]).startswith(sql) and state in str(row[6])]  # noqa: E731
    with mysql_database[1]() as other, other.cursor() as cursor, ThreadPoolExecutor(1) as beside:
        making = beside.submit(cursor.execute, "create table fresh (n tinyint) as select 1000 * sleep(60) as n")  # an interrupted sleep gives 1, and 1000 is too much
        until(lambda: doing("create table fresh", "User sleep"))
        load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": arguments})
        until(lambda: doing("CREATE TABLE `fresh`", "metadata lock"))
        if ending == "cancelled":
            server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": load}})
        else:
            relay.cut()
        try:
            until(lambda: not doing("CREATE TABLE `fresh`", ""))
        finally:
            maria.run(f"kill query {other.thread_id()}")
        assert "Out of range" in str(making.exception(30))  # so the name is free again
    if ending == "cancelled":
        server.silent()
    else:
        assert "nothing was written" in text_of(answers_to(server, [load])[load])
    assert maria.run("show tables like 'fresh'") == ()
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
        # What a load has made and may not drop is named.
        bad = hold(server, pa.table({"price": [1.5, float("nan")]}), tmp_path / "bad.arrow")  # MySQL has no NaN
        assert "the unfinished table 'unfinished' could not be removed" in loader.load_fails(server, bad, "unfinished", "create")
        maria.run("drop table unfinished")
        # Rows without some of the columns go through a temporary table.
        less = hold(server, numbers(10).select(["id"]), tmp_path / "less.arrow")
        said = loader.load_fails(server, less, "added")
        assert "The rows go through a temporary table" in said and "nothing was written" in said, said
        maria.run(f"grant create temporary tables on {database}.* to '{user}'@'%'")
        loader.load(server, less, "added")
        assert maria.run("select count(*), count(name) from added") == [(30, 20)]
        # The driver finds out that it may not fill a table when it has made it already. That one goes away again.
        maria.run(f"revoke insert on {database}.* from '{user}'@'%'")
        maria.run(f"grant drop on {database}.* to '{user}'@'%'")
        said = loader.load_fails(server, handle, "unfinished", "create")
        assert "INSERT command denied" in said and "nothing was written" in said and maria.run("show tables like 'unfinished'") == (), said
        # Who may not make one has none left behind, and is not sent to look for it.
        maria.run(f"revoke create, drop on {database}.* from '{user}'@'%'")
        said = loader.load_fails(server, handle, "unfinished", "create")
        assert "CREATE command denied" in said and "nothing was written" in said and "could not be removed" not in said, said
        # Who may make one and not look into it cannot be told whether this one was there before. The answer names it.
        maria.run(f"grant create on {database}.* to '{user}'@'%'")
        maria.run(f"revoke select on {database}.* from '{user}'@'%'")
        said = loader.load_fails(server, handle, "unfinished", "create")
        assert "There is a table 'unfinished' now that this user may not read" in said and maria.run("select count(*) from unfinished") == [(0,)], said
        maria.run("drop table unfinished")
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


def test_a_profile_of_another_database_does_not_wait_for_duckdb(start, tmp_path, duck, producer, warehouse):
    """The first time that a profile is used it may lead to a DuckDB file that is open, unless it names the driver of something else."""
    (tmp_path / "ware.toml").write_text(f'profile_version = 1\ndriver = "flightsql"\n\n[Options]\nuri = "grpc+tcp://127.0.0.1:{warehouse(1, rows=3).port}"\n')
    server, other = start(env={"ADBC_PROFILE_PATH": str(tmp_path)}), producer(numbers(1000))
    load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": HANDED, "uri": duck.uri, "table": "t"}}, meta=other.meta)
    until(lambda: has_open(server, duck.uri.removeprefix("duckdb://")))
    assert server.ok("query_database", {"uri": "profile://ware", "sql": "select 1"}, timeout=30)["structuredContent"]["rowCount"] == 3
    other.go_on.set()
    assert not answers_to(server, [load])[load].get("isError")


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


@pytest.mark.parametrize("mode, there, second", [("create_append", True, "u"), ("replace", False, "u"), ("replace", False, "t")])
def test_a_load_into_sqlite_waits_for_another(server, tmp_path, producer, mode, there, second):
    """SQLite waits for the lock of another writer, but not in a transaction that has read before. A load takes it before it looks for its table."""
    db, other = tmp_path / "two.db", producer(numbers(1000))
    if there:
        with sqlite3.connect(db) as connection:
            connection.execute("create table t (id integer, name text)")
            connection.execute("create table u (id integer, name text)")

    def locked():
        with contextlib.closing(sqlite3.connect(db, timeout=0, isolation_level=None)) as connection:
            try:
                connection.execute("begin immediate")
            except sqlite3.OperationalError:
                return True
            connection.execute("rollback")
            return False

    load = lambda handle, table, **more: server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": f"sqlite:///{db}", "table": table, "mode": mode}}, **more)  # noqa: E731
    handle = hold(server, numbers(10), tmp_path / "n.arrow")
    loads = [load(HANDED, "t", meta=other.meta)]
    until(locked)
    loads.append(load(handle, second))
    server.silent()
    other.go_on.set()
    for answer in answers_to(server, loads).values():
        assert not answer.get("isError"), text_of(answer)
    with sqlite3.connect(db) as connection:
        assert connection.execute(f"select count(*) from {second}").fetchall() == [(10,)]
        assert second == "t" or connection.execute("select count(*) from t").fetchall() == [(1000,)]


def test_a_database_in_memory_is_no_place_for_a_table(server, tmp_path, need):
    handle = hold(server, numbers(3), tmp_path / "n.arrow")
    # SQLite reads escapes in a name, and ends a part of it at %00. A table would be gone under any of these.
    odd = ("file:x?mode=memory%00ignored", "file::memory:%00tail", "file:x?mode=%6demory", "file:x?%6dode=memory", "file:x?mode=rwc&mode=memory",
           "file:", "?cache=private", "file:%00abc", "file://localhost")  # and without a path, a database that SQLite removes at the end
    for uri in ("sqlite://", "sqlite://:memory:", "sqlite://file:x?mode=memory", "duckdb://", "duckdb://:memory:", *(f"sqlite://{name}" for name in odd)):
        assert "gone when this call ends" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "t", "releaseSourceHandle": True}), uri
    # And one that only looks like it is a file, where the rows stay.
    kept = f"sqlite://file:{tmp_path}/kept.db?mode=memory&mode=rwc&vfs=memdb&vfs=unix"
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": kept, "table": "t"})
    assert sqlite3.connect(tmp_path / "kept.db").execute("select count(*) from t").fetchall() == [(3,)]
    assert server.ok("export_handle_jsonld", {"handleId": handle})  # and the handle is still there


# ------------------------------------------------------------------------------------------ statements


def test_a_change_is_carried_out_whatever_is_shown_of_it(server, postgresql):
    """PostgreSQL undoes a statement whose rows are not all taken. A limit on the answer is not a limit on the change."""
    postgresql.run("drop table if exists jobs")
    # 40 MB: of a smaller result the driver has every row before the first one can be looked at.
    postgresql.run("create table jobs as select n as id, 'open' as state, repeat('x', 2000) as body from generate_series(1, 20000) n")
    for sql, changed in [("update jobs set state = 'done' returning *", "done"), ("with moved as (update jobs set state = 'moved' returning *) select * from moved", "moved")]:
        done = server.ok("query_database", {"uri": postgresql.uri, "sql": sql, "maxRows": 10})
        assert done["structuredContent"]["rowCount"] == 10 and done["structuredContent"]["truncated"] is True
        assert postgresql.run(f"select count(*) from jobs where state = '{changed}'") == [(20000,)]


def test_a_change_over_flight_sql(server, need):
    """Many of these servers only plan a statement when they are asked for it, and run it when its rows are fetched. A failure there is one of the statement."""
    need("flightsql")
    loose = pa.schema([("part", pa.int32()), ("i", pa.int64())])
    exact = pa.schema([field.with_nullable(False) for field in loose])  # the same columns, described a little differently

    class Late(Warehouse):
        said, sent, broken = loose, (loose, loose), False

        def get_flight_info(self, context, descriptor):
            return flight.FlightInfo(self.said, descriptor, list(super().get_flight_info(context, descriptor).endpoints), -1, -1)

        def do_get(self, context, ticket):
            if self.broken:
                raise flight.FlightServerError("UNIQUE constraint failed: t.i")
            part = int(ticket.ticket.decode()[-1])
            self.fetched.append(part)
            return flight.RecordBatchStream(pa.table({"part": [part], "i": [part]}, schema=self.sent[part]))

    with Late(2) as source:
        ask = lambda sql: server.tool("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": sql})  # noqa: E731
        question, change = "select part, i from t", "update t set x = 1 returning part, i"
        for source.said, source.sent in ((exact, (loose, loose)), (loose, (exact, exact)), (exact, (exact, loose))):
            for sql in (question, change):
                done = ask(sql)
                assert not done.get("isError") and '{"part":0,"i":0}\n{"part":1,"i":1}' in text_of(done), text_of(done)
        # A change has been made by the time its rows come. Those that are not kept are read all the same: the statement is not stopped.
        source.said, source.sent = loose, (loose, loose)
        for sql, read in ((question, 1), (change, 2)):
            source.fetched = []
            cut = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": sql, "maxRows": 1})["structuredContent"]
            assert (cut["rowCount"], cut["truncated"]) == (1, True) and len(source.fetched) >= read, (sql, source.fetched)
        source.broken = True
        for sql, unsure in ((question, False), (change, True)):
            said = ask(sql)
            assert said["isError"] and "UNIQUE constraint failed" in text_of(said), text_of(said)
            assert ("Whether the statement has changed anything is not known" in text_of(said)) is unsure


def test_a_cut_result_is_not_read_to_its_end(server, maria):
    """MySQL's driver reads all that is left of a result when it is let go. Told to stop first, it does not."""
    maria.run("drop table if exists digits, many")
    maria.run("create table digits (d int)")
    maria.run("insert into digits values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)")
    many = "select a.d as updated_at, repeat('x', 200) as is_deleted from digits a, digits b, digits c, digits d, digits e, digits f"  # 1,000,000 rows, 200 MB
    sent = lambda: int(maria.run("show global status like 'Bytes_sent'")[0][1])  # noqa: E731
    for sql in (many, f"with recent as ({many}) select updated_at, replace(is_deleted, 'x', 'y') as t from recent"):  # these names are no changes
        before = sent()
        cut = server.ok("query_database", {"uri": maria.uri, "sql": sql, "maxRows": 10})
        assert cut["structuredContent"]["rowCount"] == 10 and cut["structuredContent"]["truncated"] is True
        assert sent() - before < 50_000_000


def test_a_question_behind_other_statements_is_not_read_to_its_end(server, need):
    """DuckDB takes several statements, and gives the rows of the last one. There are more of them here than anybody could read."""
    need("duckdb")
    cut = server.ok("query_database", {"uri": "duckdb://", "sql": "set threads = 1; select i, i % 7 as d from range(1000000000000) r(i);", "maxRows": 10}, timeout=60)
    assert cut["structuredContent"]["rowCount"] == 10 and cut["structuredContent"]["truncated"] is True
    for uri, sql in (("duckdb://", "--a note\nselect i from range(1000000000000) r(i)"), ("sqlite://", "--a note\nwith recursive n(i) as (select 1 union all select i + 1 from n) select i from n")):
        cut = server.ok("query_database", {"uri": uri, "sql": sql, "maxRows": 10}, timeout=60)
        assert cut["structuredContent"]["rowCount"] == 10 and cut["structuredContent"]["truncated"] is True


@pytest.mark.parametrize("which", ["postgresql", "maria"], ids=["postgresql", "mysql"])
def test_a_question_that_changes_data_and_is_stopped(server, request, which):
    """A function in a SELECT can change data. When the question is stopped, the database undoes that, and the answer says so. One that had come to its end has done it all."""
    database = request.getfixturevalue(which)
    for sql in ("drop table if exists docs, pages", "create table docs (id int primary key, state varchar(10))", "create table pages (id int primary key)", "drop function if exists archive"):
        database.run(sql)
    if which == "postgresql":
        database.run("insert into pages select generate_series(1, 6000)")
        database.run("create function archive(n int) returns int language plpgsql as 'begin update docs set state = ''done'' where id = n; return n; end'")
    else:
        for start in range(6):  # a recursion has 1000 steps at most
            database.run(f"insert into pages with recursive n as (select 1 as i union all select i + 1 from n where i < 1000) select i + {start * 1000} from n")
        # MySQL does not check what a function says about itself. A server with a binary log wants to be told that it is deterministic.
        database.run("create function archive(n int) returns int deterministic begin update docs set state = 'done' where id = n; return n; end")
    database.run("insert into docs select id, 'open' from pages")
    done = lambda: database.run("select count(*) from docs where state = 'done'")[0][0]  # noqa: E731
    ask = lambda sql: text_of(server.ok("query_database", {"uri": database.uri, "sql": sql, "maxRows": 5}))  # noqa: E731
    for name in ("Archive", '"archive"' if which == "postgresql" else "`archive`"):
        said = ask(f"select {name}(id) as id, repeat('x', 50000) as body from pages")  # 300 MB, far more than can be on its way
        assert "The statement was stopped there. If a function in it changes data (archive), that was undone." in said and done() == 0, said
    said = ask("select archive(id) as id from pages where id <= 6")
    assert "cut at maxRows=5" in said and "stopped" not in said and done() == 6, said
    said = ask("select upper(repeat('x', 50000)) as body, now() as at from pages")
    assert "cut at maxRows=5" in said and "stopped" not in said, said


def test_mysql_values_that_are_none_elsewhere(server, maria):
    """A date of zeros, and a time of more than a day: the driver fails the whole query over one. The answer says how to ask around it."""
    maria.run("drop table if exists odd")
    maria.run("create table odd (id int, d date, t time)")
    maria.run("insert ignore into odd values (1, '2024-05-01', '08:30:00'), (2, '0000-00-00', '25:00:00')")  # MySQL takes the date of zeros with a warning
    said = server.refused("query_database", {"uri": maria.uri, "sql": "select id, d from odd"})
    assert "zero datetime" in said and "NULLIF(column, 0) in the SQL leaves them out" in said, said
    said = server.refused("query_database", {"uri": maria.uri, "sql": "select id, t from odd"})
    assert "A TIME in MySQL can be more than a day" in said and "CAST(column AS CHAR)" in said, said
    found = server.ok("query_database", {"uri": maria.uri, "sql": "select id, nullif(d, 0) as d, cast(t as char) as t from odd order by id"})
    assert '{"id":2,"d":null,"t":"25:00:00"}' in text_of(found), text_of(found)


def test_mysql_gives_the_first_result_of_a_procedure(server, maria):
    maria.run("drop procedure if exists two")
    maria.run("create procedure two() begin select 1 as a; select 2 as b, 3 as c; end")
    said = text_of(server.ok("query_database", {"uri": maria.uri, "sql": "call two()"}))
    assert '{"a":1}' in said and "If the procedure returned more than one result, this is the first of them" in said


def test_postgresql_statements_that_copy_does_not_take(server, postgresql):
    """The driver reads results with COPY, which PostgreSQL has for queries only."""
    postgresql.run("create or replace procedure doubled(inout x int) language plpgsql as 'begin x := x * 2; end'")
    postgresql.run("drop table if exists ends")
    postgresql.run("create table ends (a int)")
    for sql, name in [("explain select 1", "QUERY PLAN"), ("/* what */ show server_version", "server_version"), ("call doubled(21)", "x"), ("table pg_am", "amname"), ("values (1), (2)", "column1"),
                      # What stands at the end must not come between the statement and the bracket that the driver puts behind it.
                      ("select 1 as a;\n", "a"), ("select 1 as a ; ;", "a"), ("select 1 as a; -- one", "a"), ("select 1 as a -- one; or two", "a"), ("select ';' as a /* ; */", "a"),
                      ("with x as (select 1 as a)\nselect a from x;\n\n", "a"), ("insert into ends values (2) returning a;\n", "a")]:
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
    assert "One statement per call" in server.refused("query_database", {"uri": f"sqlite:///{db}", "sql": f"{trigger} insert into t values (7, 'after it')"})
    assert "returned no table" in text_of(server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": trigger}))  # so the one above was not made
    # And stops at a NUL, in a statement as in a name.
    assert "NUL" in server.refused("query_database", {"uri": f"sqlite:///{db}", "sql": "delete from t\0 where id = 1"})


def test_sqlite_whole_numbers_beside_real_ones(server, tmp_path):
    """Such a column comes as doubles, which hold no whole number beyond 2^53: 9007199254740993 would arrive as 9007199254740992."""
    uri = f"sqlite:///{tmp_path}/pay.db"
    with sqlite3.connect(tmp_path / "pay.db") as connection:
        connection.execute("create table pay (id integer primary key, amount numeric, fine numeric)")
        connection.executemany("insert into pay (amount, fine) values (?, ?)", [(9007199254740993, 1e300), (1234567890123456789, 2.5), (0.5, 3)])
        connection.executemany("insert into pay (amount, fine) values (?, ?)", [(n, n) for n in range(3000)])
    ask = lambda sql: server.tool("query_database", {"uri": uri, "sql": sql, "previewRows": 3})  # noqa: E731
    for sql in ("select amount from pay order by id", "select amount from pay order by id desc",
                "select amount from pay order by id /* a /* b */; -- done"):  # the real one in the first rows, and after them
        said = text_of(ask(sql))
        assert "Column 'amount' has whole numbers beyond 2^53 next to real numbers" in said and "CAST(... AS TEXT)" in said, said
    assert '{"fine":1e+300}' in text_of(server.ok("query_database", {"uri": uri, "sql": "select fine from pay order by id", "previewRows": 3}))  # large, and real
    assert '{"amount":"9007199254740993"}' in text_of(server.ok("query_database", {"uri": uri, "sql": "select cast(amount as text) as amount from pay order by id"}))
    assert '{"amount":"9007199254740993"}' in text_of(server.ok("query_database", {"uri": uri, "sql": "select amount from pay where id < 3"}))  # whole numbers only
    # SQLite is asked about the rows that were fetched, and no more: this question has no end.
    endless = "with recursive c(i) as (select 1 union all select i + 1 from c) select 1e20 + i as far, i from c"
    assert '{"far":1e+20,"i":1}' in text_of(server.ok("query_database", {"uri": uri, "sql": endless, "maxRows": 2, "previewRows": 1}, timeout=20))
    # A whole number after those rows changed nothing in them.
    late = "select amount from (select 1e300 as amount, 0 as o union all select 9007199254740993, 1) order by o"
    assert '{"amount":1e+300}' in text_of(server.ok("query_database", {"uri": uri, "sql": late, "maxRows": 1}))
    assert "whole numbers beyond 2^53" in text_of(ask(late))
    # A question that answers differently when it is asked again shows nothing, and the answer says what is not known.
    said = text_of(server.ok("query_database", {"uri": uri, "sql": "select 1e20 + abs(random()) * 0 as far"}))
    assert "Column far has numbers beyond 2^53 as doubles. If they were whole numbers, their last digits may be wrong." in said, said
    assert "beyond 2^53" not in text_of(server.ok("query_database", {"uri": uri, "sql": "select 1e20 as far"}))
    # Nor does it show a whole number where none was fetched: the second answer is about other rows.
    either = "select case when abs(random()) % 2 = 0 then 9007199254740993 else 1e20 end as far"
    for _ in range(12):
        said = text_of(server.ok("query_database", {"uri": uri, "sql": either}))
        assert "If they were whole numbers, their last digits may be wrong." in said or '{"far":"9007199254740993"}' in said, said


def test_two_columns_of_one_name_are_told_apart(server, tmp_path):
    """A join selects "id" twice. The answer calls the second one id_2, and that is its name for a load as well."""
    uri = f"sqlite:///{tmp_path}/shop.db"
    with sqlite3.connect(tmp_path / "shop.db") as connection:
        connection.executescript("create table a (id integer, name text); create table b (id integer, a_id integer, name text); insert into a values (1, 'Ada'); insert into b values (7, 1, 'order');")
    joined = server.ok("query_database", {"uri": uri, "sql": "select * from a join b on b.a_id = a.id"})
    assert '{"id":1,"name":"Ada","id_2":7,"a_id":1,"name_2":"order"}' in text_of(joined)
    handle = joined["structuredContent"]["handleId"]
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "whole", "mode": "create"})
    server.ok("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "part", "mode": "create", "columns": ["id_2", "name"], "rename": {"id_2": "order_id"}})
    with sqlite3.connect(tmp_path / "shop.db") as connection:
        assert connection.execute("select id, name, id_2, a_id, name_2 from whole").fetchall() == [(1, "Ada", 7, 1, "order")]
        assert connection.execute("select order_id, name from part").fetchall() == [(7, "Ada")]
    assert "The source has no column named 'id_3'" in server.refused("ingest_arrow_handle", {"handleId": handle, "uri": uri, "table": "none", "columns": ["id_3"]})


def test_sqlite_numbers_beside_texts(server, tmp_path):
    """Where a text follows numbers in a column, SQLite's driver has written the numbers with 7 digits. That is not passed on as what is stored."""
    uri = f"sqlite:///{tmp_path}/sales.db"
    with sqlite3.connect(tmp_path / "sales.db") as connection:
        connection.execute("create table sales (id integer, amount)")
        connection.executemany("insert into sales values (?, ?)", [(n, "n/a" if n in (5, 1400) else n + 1234567.89) for n in range(1500)])
    ask = lambda sql, **more: server.tool("query_database", {"uri": uri, "sql": sql, **more})  # noqa: E731
    for sql, more in (("select id, amount from sales order by id", {}), ("select amount from sales order by id; -- all", {"maxRows": 5}),  # here the text is the first that is not shown
                      ("select amount from sales order by id /* a /* b */;", {}),
                      ("select 'x' as v, amount as v from sales where id < 10 order by id", {})):
        said = ask(sql, **more)
        assert said["isError"] and "has numbers and texts" in text_of(said) and "CAST(" in text_of(said), text_of(said)
    said = ask("select amount from sales where id <> 5 order by id")  # the text comes after the rows that settle the type
    assert said["isError"] and "A CAST in the SQL settles it" in text_of(said), text_of(said)

    for sql, first, last in (("select amount from sales where id < 5 order by id", 1234567.89, 1234571.89),
                             ("select cast(amount as text) from sales where id in (1, 5) order by id", "1234568.89", "n/a"),
                             ("select case when id = 5 then 'n/a' else id + 9007199254740992 end from sales where id in (1, 5) order by id", "9007199254740993", "n/a"),  # whole numbers stay whole
                             ("select '1.234568e+06' union all select 'x'", "1.234568e+06", "x")):  # which only looks like one of those numbers
        shown = [value for line in text_of(ask(sql)).splitlines() if line.startswith("{") for value in json.loads(line).values()]
        assert (shown[0], shown[-1]) == (first, last), sql
    # A change cannot be asked again.
    said = text_of(ask("update sales set id = id where id < 10 returning amount"))
    assert "SQLite's driver may have rounded the numbers to 7 digits" in said, said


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


def test_a_load_that_is_cancelled_during_its_commit(server, tmp_path, postgresql):
    """Checks that were put off are made there, and can take long. A load that nobody waits for any more does not take effect at the end of them."""
    for sql in ("drop table if exists slowly", "create table slowly (id bigint, name text)",
                "create or replace function doze() returns trigger language plpgsql as 'begin perform pg_sleep(600); return null; end'",
                "create constraint trigger late after insert on slowly deferrable initially deferred for each row execute function doze()"):
        postgresql.run(sql)
    dozing = lambda: postgresql.run("select count(*) from pg_stat_activity where wait_event = 'PgSleep'")[0][0]  # noqa: E731
    handle = hold(server, numbers(1), tmp_path / "n.arrow")
    load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": {"handleId": handle, "uri": postgresql.uri, "table": "slowly", "mode": "append"}})
    until(dozing)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": load}})
    until(lambda: not dozing())
    assert postgresql.run("select count(*) from slowly") == [(0,)]
    server.silent()


def test_calls_that_never_end_do_not_keep_others_waiting(server, tmp_path):
    """A driver that cannot be interrupted goes on. The place of a cancelled call is free all the same."""
    files = [tmp_path / f"{n}.db" for n in range(8)]
    for file in files:
        with sqlite3.connect(file) as connection:
            connection.execute("create table start as select 0 as i")
    endless = "with recursive n(i) as (select i from start union all select i + 1 from n) select count(*) as c from n"
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{file}", "sql": endless}}) for file in files]

    def is_read(file) -> bool:  # nobody else can have it to himself then
        with contextlib.closing(sqlite3.connect(file, timeout=0)) as connection:
            try:
                return connection.execute("begin exclusive") is None
            except sqlite3.OperationalError:
                return True

    until(lambda: all(map(is_read, files)))
    waiting = server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": "select 1 as one"}})
    server.silent()  # every thread is taken
    for call in calls:
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
    answer = server.read()
    assert answer["id"] == waiting and '{"one":1}' in text_of(answer["result"])
    assert server.result("ping", modern=False) == {}  # the server has read every cancellation by now: one was enough for the answer above
    # Their client has given them up, so the server does not stay for them, and does not call its end a failure. It says what it left.
    server.process.terminate()
    assert server.process.wait(20) == 0
    assert "8 calls were cancelled and had not stopped when the server left." in server.stderr(), server.stderr()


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


def test_a_profile_says_what_is_wrong_and_not_where(start, tmp_path, need, duck):
    """Some drivers connect only when a statement runs. What they say then is kept back as well, and nothing else is."""
    need("flightsql")
    port, file = free_port(), duck.uri.removeprefix("duckdb://")  # nobody listens at that port
    for name, driver, option in (("ware", "flightsql", f'uri = "grpc+tcp://127.0.0.1:{port}"'), ("lake", "duckdb", f'path = "{file}"'), ("odd", "nosuchdriver", 'uri = "odd://x"')):
        (tmp_path / f"{name}.toml").write_text(f'profile_version = 1\ndriver = "{driver}"\n\n[Options]\n{option}\n')
    server = start(env={"ADBC_PROFILE_PATH": str(tmp_path)})
    handle = hold(server, numbers(1), tmp_path / "n.arrow")
    for tool, arguments in (("query_database", {"sql": "select 1"}), ("ingest_arrow_handle", {"handleId": handle, "table": "t"})):
        said = server.refused(tool, {"uri": "profile://ware", **arguments})
        assert "Could not reach the database that profile://ware names" in said and str(port) not in said and "127.0.0.1" not in said, said
        assert "There is no 'nosuchdriver' driver on this machine, which profile://odd names" in server.refused(tool, {"uri": "profile://odd", **arguments})
    assert f"127.0.0.1:{port}" in server.stderr()
    assert "Table with name lookup does not exist" in server.refused("query_database", {"uri": "profile://lake", "sql": "select * from lookup where x = 1"})


def test_a_database_that_is_not_there_is_not_a_missing_driver(server, maria):
    said = server.refused("query_database", {"uri": maria.uri.rsplit("/", 1)[0] + "/no_such_database", "sql": "select 1"})
    assert "Unknown database 'no_such_database'" in said and "driver on this machine" not in said, said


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


def test_secrets_behind_a_password_with_a_question_mark(server, postgresql):
    """libpq takes a password that is not percent-encoded. Where the parameters begin is harder to tell then, and they may be secret as well."""
    address = postgresql.uri.split("@")[1]
    for password, more in (("a?b=c", "application_name=x&"), ("a?b", "application_name=me@home&")):
        uri = f"postgresql://test:{password}@{address}?{more}sslpassword=TopSecret99"
        held = server.ok("query_database", {"uri": uri, "sql": "select 1 as one"})
        written = server.ok("ingest_arrow_handle", {"uri": uri, "table": "t", "mode": "replace", "handleId": held["structuredContent"]["handleId"]})
        for answer in (held, written):
            assert "TopSecret99" not in json.dumps(answer) and "a?b" not in json.dumps(answer) and "sslpassword=***" in json.dumps(answer), answer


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
