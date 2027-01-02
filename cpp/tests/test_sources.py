"""query_database and scan_object_storage: each source answers the same way, and none of them can hurt the server."""

import bz2
import csv
import datetime
import decimal
import gzip
import json
import os
import sqlite3
import subprocess
import threading
import time
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv
import pyarrow.dataset
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import BINARY, EXT, Raw, text_of
from test_databases import answers_to
from mcp_arrow.fetch import fetch as fetch_envelope
from mcp_arrow.envelope import host_id
from test_databases import until

SALES = pa.table({
    "year": pa.array([2023, 2023, 2024, 2024, 2024], pa.int16()), "month": pa.array([1, 2, 1, 1, 2], pa.int8()),
    "city": ["Oslo", "Rome", "Lima", "Oslo", None], "amount": [1.5, 2.5, 3.5, 4.5, 5.5],
})


def fetch(result) -> pa.Table:
    """The whole table behind a result, read the way the summary tells a program to: Flight, with the handle as the ticket."""
    described = result["structuredContent"]
    return flight.connect(described["flightLocation"]).do_get(flight.Ticket(described["handleId"].encode())).read_all()


def rows_of(result) -> list:
    """The rows the model is shown."""
    lines = text_of(result).split("\n")
    start = next(i for i, line in enumerate(lines) if line.endswith(("rows:", "row:")))
    return [json.loads(line) for line in lines[start + 1:] if line.startswith("{")]


def test_sqlite(server, tmp_path):
    db = f"sqlite:///{tmp_path / 'q.db'}"
    made = server.ok("query_database", {"uri": db, "sql": "create table t (a integer, b text, c real, d blob)"})
    assert text_of(made) == "The statement ran. It returned no table."
    server.ok("query_database", {"uri": db, "sql": "insert into t values (1, 'x', 1.5, x'00ff10'), (2, null, null, null), (9007199254740993, 'quote\" \\ \n é 😀', -0.0, x'')"})
    found = server.ok("query_database", {"uri": db, "sql": "select * from t order by a"})
    assert fetch(found).to_pylist() == [
        {"a": 1, "b": "x", "c": 1.5, "d": b"\x00\xff\x10"}, {"a": 2, "b": None, "c": None, "d": None}, {"a": 9007199254740993, "b": 'quote" \\ \n é 😀', "c": -0.0, "d": b""}]
    # What the model reads is JSON any parser takes: bytes as base64, and integers past 2^53 as text so that none is rounded.
    assert rows_of(found) == [{"a": 1, "b": "x", "c": 1.5, "d": "AP8Q"}, {"a": 2, "b": None, "c": None, "d": None}, {"a": "9007199254740993", "b": 'quote" \\ \n é 😀', "c": -0.0, "d": ""}]
    assert found["structuredContent"]["prov:hadPrimarySource"] == db and found["structuredContent"]["@type"] == ["dcat:Dataset", "prov:Entity"]

    empty = server.ok("query_database", {"uri": db, "sql": "select a, b from t where a < 0"})
    assert empty["structuredContent"]["rowCount"] == 0 and [column["name"] for column in empty["structuredContent"]["columns"]] == ["a", "b"]
    assert fetch(empty).num_rows == 0 and text_of(empty).startswith("0 rows in 2 columns")
    assert "no such table: nowhere" in server.refused("query_database", {"uri": db, "sql": "select * from nowhere"})
    assert "syntax error" in server.refused("query_database", {"uri": db, "sql": "selec 1"})
    # This one fails while its first row is made, when the driver has a stream to release. A sanitizer build tells whether it was.
    assert "integer overflow" in server.refused("query_database", {"uri": db, "sql": "select abs(-9223372036854775808)"})
    for same in ("sqlite://", "sqlite://:memory:", "SQLite://"):
        assert rows_of(server.ok("query_database", {"uri": same, "sql": "select 1 as one"})) == [{"one": 1}]
    assert rows_of(server.ok("query_database", {"uri": db, "sql": "select a, a from t where a = 1", "previewRows": 1})) == [{"a": 1, "a_2": 1}]  # no key twice
    assert "First" not in text_of(server.ok("query_database", {"uri": db, "sql": "select * from t", "previewRows": 0}))


def test_duckdb(server, tmp_path, need):
    need("duckdb")
    duckdb = pytest.importorskip("duckdb")
    sql = """select i::integer as i, [i, i + 1] as l, {'a': i, 'b': 'row ' || i} as s, map([i], ['v']) as m, (i / 7)::decimal(18, 4) as d,
             date '2024-02-29' + i::integer as day, timestamptz '2024-01-02 03:04:05+00' as at, i % 2 = 0 as even, null as nothing,
             'e' || (i % 3) as label from range(5000) t(i) order by i"""
    found = server.ok("query_database", {"uri": "duckdb://", "sql": sql})
    fetched = fetch(found)
    expected = duckdb.sql(sql).to_arrow_table()  # the same engine asked directly
    assert fetched.num_rows == 5000 and fetched.column_names == expected.column_names
    assert fetched.to_pylist() == expected.to_pylist()
    first = rows_of(found)[0]
    assert first["l"] == [0, 1] and first["s"] == {"a": 0, "b": "row 0"} and first["d"] == "0.0000" and first["day"] == "2024-02-29" and first["even"] is True
    assert first["at"].startswith("2024-01-02T03:04:05") and first["nothing"] is None

    # A database in a file, written by one call and read by the next.
    db = f"duckdb://{tmp_path / 'q.duckdb'}"
    server.ok("query_database", {"uri": db, "sql": "create table t as select 42 as answer"})
    assert rows_of(server.ok("query_database", {"uri": db, "sql": "select * from t"})) == [{"answer": 42}]
    assert "does not exist" in server.refused("query_database", {"uri": "duckdb://", "sql": "select * from nowhere"})


def test_postgresql(server, pg):
    sql = """select i::int as i, (i * 1.25)::numeric(12, 2) as n, 'row ' || i as s, array[i, i + 1]::int[] as l, i % 2 = 0 as even,
             timestamptz '2024-01-02 03:04:05+00' + make_interval(secs => i) as at, date '2024-02-29' as day, decode('00ff10', 'hex') as b,
             case when i % 5 = 0 then null else i::bigint end as sparse from generate_series(0, 99999) i order by i"""
    found = server.ok("query_database", {"uri": pg.uri, "sql": sql})
    fetched = fetch(found)
    assert found["structuredContent"]["rowCount"] == 100_000 and fetched.num_rows == 100_000
    assert fetched.to_pylist() == pg(sql).to_pylist()  # the same rows PostgreSQL's Python driver gets
    assert fetched.slice(3, 1).to_pylist() == [{
        "i": 3, "n": decimal.Decimal("3.75") if pa.types.is_decimal(fetched.schema.field("n").type) else "3.75", "s": "row 3", "l": [3, 4], "even": False,
        "at": datetime.datetime(2024, 1, 2, 3, 4, 8, tzinfo=datetime.timezone.utc), "day": datetime.date(2024, 2, 29), "b": b"\x00\xff\x10", "sparse": 3}]
    assert rows_of(found)[0]["l"] == [0, 1] and rows_of(found)[0]["sparse"] is None

    cut = server.ok("query_database", {"uri": pg.uri, "sql": sql, "maxRows": 1234})
    assert cut["structuredContent"]["rowCount"] == 1234 and cut["structuredContent"]["truncated"] is True and fetch(cut)["i"].to_pylist() == list(range(1234))
    said = server.refused("query_database", {"uri": pg.uri, "sql": "select * from nowhere"})
    assert 'relation "nowhere" does not exist' in said and "42P01" in said  # the database's own words and code, for the model to act on
    said = server.refused("query_database", {"uri": "postgresql://reader:hunter2@127.0.0.1:1/db", "sql": "select 1"})
    assert "hunter2" not in said and "Connection refused" in said


def test_partitions_are_read_side_by_side(server, warehouse):
    """A warehouse that splits its result is read on as many connections as there are parts, and asked only once."""
    split = warehouse(6)
    together, alone = threading.Barrier(2), split.do_get

    def do_get(context, ticket):
        together.wait(30)  # until another part is asked for as well, which fails the query if none is
        return alone(context, ticket)

    split.do_get = do_get
    found = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{split.port}", "sql": "select * from big"})
    split.do_get = alone
    table = fetch(found)
    assert split.executions == 1 and sorted(split.fetched) == list(range(6))
    assert table.num_rows == 6000 and table["i"].to_pylist() == list(range(6000))  # in the order of the parts, whichever arrived first

    cut = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{split.port}", "sql": "select * from big", "maxRows": 2500})
    assert cut["structuredContent"]["rowCount"] == 2500 and cut["structuredContent"]["truncated"] is True
    assert fetch(cut)["i"].to_pylist() == list(range(2500))
    many = warehouse(200, rows=10)
    first = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{many.port}", "sql": "select * from big", "maxRows": 1})
    assert fetch(first)["i"].to_pylist() == [0] and len(many.fetched) < 200  # nobody asks for the parts behind the rows that are wanted

    whole = warehouse(1)
    assert fetch(server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{whole.port}", "sql": "select 1"})).num_rows == 1000 and whole.executions == 1
    nothing = warehouse(0)
    empty = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{nothing.port}", "sql": "select 1"})
    assert empty["structuredContent"]["rowCount"] == 0 and [column["name"] for column in empty["structuredContent"]["columns"]] == ["part", "i"]
    assert nothing.executions == 1  # a result with no parts is a result: the query is not run a second time another way


def test_a_question_changes_no_rows(server, need, warehouse):
    """A Flight SQL server says how many rows a result has where others say how many were changed. And DuckDB takes a comment for a statement, without a result."""
    need("duckdb")
    source = warehouse(2)
    told = source.get_flight_info
    source.get_flight_info = lambda context, descriptor: flight.FlightInfo(source.schema, descriptor, told(context, descriptor).endpoints, 2000, -1)
    found = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": "select * from big"})["structuredContent"]
    assert found["rowCount"] == 2000 and "rowsAffected" not in found
    assert "It returned no table." in text_of(server.ok("query_database", {"uri": "duckdb://", "sql": "-- nothing yet"}))


def peak_memory(server) -> int | None:
    """The most memory the server process has had in use at one time, in bytes. None for a sanitizer build, which keeps freed memory."""
    with open(f"/proc/{server.process.pid}/maps") as maps:
        libraries = maps.read()
    if "libasan" in libraries or "libtsan" in libraries:
        return None
    with open(f"/proc/{server.process.pid}/status") as status:
        return next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmHWM:"))


def test_the_size_of_a_result_is_what_it_holds(start, tmp_path):
    """A scanner hands a large batch out in slices of the same memory. That memory is in the result once."""
    table = pa.table({"id": pa.array(range(1_000_000), pa.int64())})  # 8 MB, in one batch and one row group
    with pa.ipc.new_file(tmp_path / "one.arrow", table.schema) as writer:
        writer.write_table(table)
    pa.parquet.write_table(table, tmp_path / "one.parquet", row_group_size=table.num_rows)
    pa.csv.write_csv(table, tmp_path / "one.csv")
    server = start("--max-result-bytes", 32 << 20)
    for name, kind in (("one.arrow", "ipc"), ("one.parquet", "parquet"), ("one.csv", "csv")):
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / name), "format": kind})["structuredContent"]
        assert found["rowCount"] == 1_000_000 and found["truncated"] is False, (name, found["rowCount"])
        assert 8_000_000 <= found["byteSize"] <= 8_400_000, (name, found["byteSize"])

    # Nor are the words of a category there once for every batch: 4 MB of indices, and 0.9 MB of words.
    words = pa.DictionaryArray.from_arrays(pa.array([n % 40_000 for n in range(1_000_000)], pa.int32()), pa.array([f"word number {n:06}" for n in range(40_000)]))
    pa.parquet.write_table(pa.table({"word": words}), tmp_path / "words.parquet")
    found = start("--max-result-bytes", 6 << 20).ok("scan_object_storage", {"uri": str(tmp_path / "words.parquet")})["structuredContent"]
    assert found["rowCount"] == 1_000_000 and found["byteSize"] < 5_000_000


def test_a_result_holds_no_more_than_it_may(start, tmp_path, warehouse):
    """The batch that crosses the limit is cut, however large it is: a source decides how many rows it sends at once."""
    limit = 4 << 20
    server = start("--max-result-bytes", limit)

    table = pa.table({"id": pa.array(range(2_000_000), pa.int64())})  # 16 MB in one batch
    for name, write in (("one.arrow", pa.ipc.new_file), ("one.arrows", pa.ipc.new_stream)):
        with write(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / name), "format": "ipc"})
        said = scanned["structuredContent"]
        assert said["rowCount"] == limit // 8 and said["byteSize"] == limit and said["truncated"] is True
        assert "cut at this server's limit of 4.2 MB" in text_of(scanned)
        assert fetch(scanned)["id"].to_pylist() == list(range(limit // 8))

    one_batch = warehouse(1, rows=1_000_000)  # 12 MB, sent as one batch
    queried = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{one_batch.port}", "sql": "select * from big"})
    said = queried["structuredContent"]
    assert said["truncated"] is True and said["byteSize"] <= limit
    assert 0.9 * limit / 12 <= said["rowCount"] <= limit / 12  # an int32 and an int64 a row
    assert fetch(queried)["i"].to_pylist() == list(range(said["rowCount"]))

    # Rows that are asked for by number are copied out of their batch: twenty rows are not 12 MB.
    few = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{one_batch.port}", "sql": "select * from big", "maxRows": 20})
    assert few["structuredContent"]["rowCount"] == 20 and few["structuredContent"]["byteSize"] <= 20 * 12 + 16 and few["structuredContent"]["truncated"] is True


def test_partitions_share_what_a_result_may_hold(start, warehouse):
    """Sixteen partitions of 24 MB under a limit of 16 MiB: together they are held to the limit, not each of them."""
    limit = 16 << 20
    server = start("--max-result-bytes", limit)
    small = warehouse(2)
    assert server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{small.port}", "sql": "select 1"})["structuredContent"]["rowCount"] == 2000
    before = peak_memory(server)  # with the driver loaded and its connections made once

    large = warehouse(16, rows=2_000_000, chunk=20_000)
    found = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{large.port}", "sql": "select * from big", "maxRows": 50_000_000})
    said = found["structuredContent"]
    assert said["truncated"] is True and said["byteSize"] <= limit and 0.9 * limit / 12 <= said["rowCount"] <= limit / 12
    if before is not None:
        grew = peak_memory(server) - before
        assert grew < 6 * limit, f"reading it took {grew >> 20} MiB more than the server had used before; one result may be {limit >> 20} MiB"
    assert fetch(found)["i"].to_pylist() == list(range(said["rowCount"]))  # the start of the first partition
    assert large.executions == 1
    # A partition is read while its rows could still be part of the result, and no further: 1600 batches were there to be sent.
    assert large.sent < 600, f"{large.sent} batches were read for a result of {limit // (20_000 * 12)}"

    # A result that ends exactly where a partition does: whether there was more is still told exactly.
    parts = warehouse(6)
    uri = f"flightsql://127.0.0.1:{parts.port}"
    for rows, cut in ((3000, True), (5999, True), (6000, False), (6001, False)):
        said = server.ok("query_database", {"uri": uri, "sql": "select * from big", "maxRows": rows})["structuredContent"]
        assert (said["rowCount"], said["truncated"]) == (min(rows, 6000), cut), (rows, said["rowCount"], said["truncated"])


class Requests:
    """The requests a store gets for the files of one folder. They wait for each other until those for `together` files are there at once, or until `patience` seconds have shown that more do not come.

    A Parquet file is asked what is in it first, and for its rows after that. With `rows`, only the latter are counted, and wait."""

    def __init__(self, folder: str, together: int = 0, patience: float = 0, rows: bool = False):
        self.folder, self.together, self.patience, self.rows = folder, together, patience, rows
        self.paths, self.now, self.most, self.asked = [], [], 0, set()
        self.changed = threading.Condition()

    def answer(self, path: str, respond):
        with self.changed:
            first = path not in self.asked
            self.asked.add(path)
        if self.rows and first:
            return respond()
        with self.changed:
            self.paths.append(path)
            self.now.append(path)
            self.most = max(self.most, len(set(self.now)))  # files, not requests: a client asks again when it has waited for long
            self.changed.notify_all()
            # One file is looked at alone, before the others. It says what columns there are.
            if path != self.paths[0] and not self.changed.wait_for(lambda: self.most >= self.together, self.patience):
                self.together = 0
        try:
            return respond()
        finally:
            with self.changed:
                self.now.remove(path)


@pytest.fixture
def watch(s3, monkeypatch):
    """Yields a function that starts to watch what the S3 service is asked for in a folder, as Requests."""
    from moto.moto_server.werkzeug_app import DomainDispatcherApplication

    answer, watched = DomainDispatcherApplication.__call__, []

    def call(app, environ, start_response):
        path = environ["PATH_INFO"].removeprefix("/lake/")
        for requests in watched[-1:]:
            if path.startswith(requests.folder + "/"):
                return requests.answer(path, lambda: answer(app, environ, start_response))
        return answer(app, environ, start_response)

    monkeypatch.setattr(DomainDispatcherApplication, "__call__", call)

    def make(*arguments, **more) -> Requests:
        watched.append(Requests(*arguments, **more))
        return watched[-1]

    return make


def write_lake(base: str, files=None) -> None:
    """One table in every shape this server reads: a Parquet file, a partitioned directory of them, Arrow and CSV."""
    pa.dataset.write_dataset(SALES, f"{base}/sales", filesystem=files, format="parquet", partitioning=["year", "month"], partitioning_flavor="hive")
    pa.parquet.write_table(SALES, f"{base}/one.parquet", filesystem=files)
    if files is None:
        with pa.ipc.new_file(f"{base}/one.arrow", SALES.schema) as writer:
            writer.write_table(SALES)
        pa.csv.write_csv(SALES, f"{base}/one.csv")


BY_CITY = sorted(SALES.to_pylist(), key=lambda row: row["amount"])


def as_rows(table: pa.Table) -> list:
    return sorted(table.to_pylist(), key=lambda row: row["amount"])


def test_files(server, tmp_path):
    base = tmp_path / "lake"
    base.mkdir()
    write_lake(str(base))
    (base / "sales" / "_SUCCESS").write_text("")  # what writers leave behind is not data
    (base / "sales" / ".part.crc").write_bytes(b"\x00\x01")

    whole = server.ok("scan_object_storage", {"uri": f"{base}/one.parquet"})
    assert fetch(whole).equals(SALES) and whole["structuredContent"]["prov:hadPrimarySource"] == f"file://{base}/one.parquet"
    assert fetch(server.ok("scan_object_storage", {"uri": f"file://{base}/one.parquet"})).equals(SALES)
    assert fetch(server.ok("scan_object_storage", {"uri": f"{base}/one.arrow"})).equals(SALES)
    assert as_rows(fetch(server.ok("scan_object_storage", {"uri": f"{base}/one.csv"}))) == [{**row, "city": row["city"] or ""} for row in BY_CITY]  # CSV has no null string

    # A directory is one table, and its key=value directories are columns of it.
    parts = fetch(server.ok("scan_object_storage", {"uri": f"{base}/sales"}))
    assert parts.column_names == ["city", "amount", "year", "month"] and as_rows(parts) == BY_CITY
    assert as_rows(fetch(server.ok("scan_object_storage", {"uri": f"{base}/sales/year=2024"}))) == [{k: v for k, v in row.items() if k != "year"} for row in BY_CITY if row["year"] == 2024]

    some = server.ok("scan_object_storage", {"uri": f"{base}/sales", "columns": ["year", "city"]})
    assert fetch(some).column_names == ["year", "city"] and sorted(fetch(some)["year"].to_pylist()) == [2023, 2023, 2024, 2024, 2024]
    cut = server.ok("scan_object_storage", {"uri": f"{base}/one.parquet", "maxRows": 2, "columns": ["amount"]})
    assert fetch(cut).to_pydict() == {"amount": [1.5, 2.5]} and cut["structuredContent"]["truncated"] is True and "cut at maxRows=2" in text_of(cut)

    said = server.refused("scan_object_storage", {"uri": f"{base}/one.parquet", "columns": ["amount", "nope"]})
    assert "no single column named 'nope'" in said and "year, month, city, amount" in said
    assert "nothing at that location" in server.refused("scan_object_storage", {"uri": f"{base}/missing.parquet"})
    assert "Parquet magic bytes not found" in server.refused("scan_object_storage", {"uri": f"{base}/one.csv", "format": "parquet"})
    assert "Unrecognized filesystem type" in server.refused("scan_object_storage", {"uri": "https://example.org/x.parquet"})

    # Many files, with a dictionary column whose dictionary differs from file to file.
    many = base / "many"
    many.mkdir()
    for n in range(40):
        labels = pa.array([f"label {n}", f"label {n + 1}", None] * 100).dictionary_encode()
        pa.parquet.write_table(pa.table({"n": pa.array([n] * 300, pa.int32()), "label": labels}), many / f"part-{n:03}.parquet")
    found = server.ok("scan_object_storage", {"uri": str(many)})
    table = fetch(found)
    assert table.num_rows == 12_000 and pa.types.is_dictionary(table.schema.field("label").type)
    assert sorted(set(table["label"].to_pylist()) - {None}) == sorted(f"label {n}" for n in range(41))
    assert sorted(zip(table["n"].to_pylist(), map(str, table["label"].to_pylist()))) == sorted((n, str(label)) for n in range(40) for label in [f"label {n}", f"label {n + 1}", None] * 100)


def stream_of(table: pa.Table, rows: int | None = None, **options) -> bytes:
    """`table` as an Arrow stream, in batches of so many rows."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema, options=pa.ipc.IpcWriteOptions(**options)) as writer:
        writer.write_table(table, max_chunksize=rows)
    return sink.getvalue().to_pybytes()


def test_arrow_streams(server, tmp_path):
    """What a program writes that cannot go back in its output: the batches of an Arrow file one after the other, without the footer that says where they are."""
    rows = 3000
    table = pa.table({
        "id": pa.array(range(rows), pa.int64()), "name": [None if n % 7 == 0 else f"row {n}" for n in range(rows)], "kind": pa.array(["a", "b", "c"] * (rows // 3)).dictionary_encode(),
        "parts": pa.array([[n, n + 1] if n % 2 else [] for n in range(rows)], pa.list_(pa.int32())), "vector": pa.array([[0.5] * 64] * rows, pa.list_(pa.float32())),
    })
    scan = lambda name, **more: server.ok("scan_object_storage", {"uri": str(tmp_path / name), **more})  # noqa: E731
    # By its own ending, under the ending of a file, compressed, and under any name when the format is given.
    for name, options, more in (("one.arrows", {}, {}), ("named.arrow", {}, {}), ("z.arrows", {"compression": "zstd"}, {}), ("l.arrows", {"compression": "lz4"}, {}), ("data.bin", {}, {"format": "ipc"})):
        (tmp_path / name).write_bytes(stream_of(table, 1000, **options))
        found = scan(name, **more)
        assert fetch(found).equals(table), name
        assert found["structuredContent"]["truncated"] is False and "end marker" not in text_of(found)
    assert "Parquet magic bytes not found" in server.refused("scan_object_storage", {"uri": str(tmp_path / "data.bin")})

    # Columns, a filter and a limit, as for any other source. A stream cannot be asked for its last batch, so it is read in its order.
    some = scan("one.arrows", columns=["kind", "id"], filter={"kind": "b"})
    assert fetch(some).column_names == ["kind", "id"] and fetch(some)["id"].to_pylist() == list(range(1, rows, 3))
    cut = scan("one.arrows", columns=["id"], maxRows=1500)
    assert fetch(cut)["id"].to_pylist() == list(range(1500)) and "cut at maxRows=1500" in text_of(cut)
    assert scan("one.arrows", columns=["id"])["structuredContent"]["byteSize"] == 8 * rows  # what it keeps in memory for that is in test_memory_trace

    # A directory can have files and streams, and the directories above them are columns.
    for year, write in ((2024, pa.ipc.new_file), (2025, pa.ipc.new_stream)):
        (tmp_path / "years" / f"year={year}").mkdir(parents=True)
        with write(tmp_path / "years" / f"year={year}" / "part.arrow", table.schema) as writer:
            writer.write_table(table.slice(0, 10))
    both = fetch(scan("years", format="ipc", columns=["id", "year"]))
    assert sorted(both.to_pylist(), key=lambda row: (row["year"], row["id"])) == [{"id": n, "year": year} for year in (2024, 2025) for n in range(10)]

    # A stream without rows has its columns all the same.
    (tmp_path / "none.arrows").write_bytes(stream_of(table.slice(0, 0)))
    none = scan("none.arrows")
    assert none["structuredContent"]["rowCount"] == 0 and [column["name"] for column in none["structuredContent"]["columns"]] == table.column_names


def test_an_arrow_stream_that_was_cut(server, tmp_path):
    """A stream that ends between two batches reads like a whole one, so the answer says that its end is missing. One that ends in a batch is refused."""
    table = pa.table({"id": pa.array(range(2000), pa.int64()), "name": [f"row {n}" for n in range(2000)]})
    whole, first = stream_of(table, 1000), stream_of(table.slice(0, 1000), 1000)
    assert whole.endswith(b"\xff\xff\xff\xff\0\0\0\0") and whole.startswith(first[:-8])
    scan = lambda name, **more: server.tool("scan_object_storage", {"uri": str(tmp_path / name), **more})  # noqa: E731
    for name, data in (("no-end.arrows", whole[:-8]), ("half.arrows", first[:-8]), ("in-a-batch.arrows", whole[: len(first) + 5000]), ("in-its-columns.arrows", whole[:100]),
                       ("eight.arrows", whole[:8]), ("four.arrows", whole[:4]), ("empty.arrows", b""), ("text.arrows", b"id,name\n1,x\n" * 40)):
        (tmp_path / name).write_bytes(data)
    with pa.ipc.new_file(tmp_path / "file.arrow", table.schema) as writer:
        writer.write_table(table)
    (tmp_path / "cut-file.arrow").write_bytes((tmp_path / "file.arrow").read_bytes()[:-40])

    for name, rows in (("no-end.arrows", 2000), ("half.arrows", 1000)):
        found = scan(name)
        assert found["structuredContent"]["rowCount"] == rows, name
        assert f"An Arrow stream has no end marker, so it may have been cut short and lack rows: {name}." in text_of(found)
    said = text_of(scan("in-a-batch.arrows"))
    # A file is named with its directories: under key=value directories many have one name.
    assert f"The Arrow stream '{tmp_path}/in-a-batch.arrows' could not be read to its end" in said and "It may have been cut short, or is still being written" in said
    for name in ("in-its-columns.arrows", "eight.arrows", "four.arrows"):  # it begins as a stream does, and is not called something else
        said = f"The Arrow stream '{tmp_path}/{name}' ends in its first message, which says what its columns are. It may have been cut short, or is still being written"
        assert text_of(scan(name)) == said, name
    assert text_of(scan("empty.arrows")) == f"'{tmp_path}/empty.arrows' is empty"
    assert f"'{tmp_path}/text.arrows' is neither an Arrow file nor an Arrow stream" in text_of(scan("text.arrows"))
    said = text_of(scan("cut-file.arrow"))
    assert f"'{tmp_path}/cut-file.arrow' begins as an Arrow file does, and cannot be read as one (Not an Arrow file)" in said and "IPC stream reader" not in said
    # What was wanted came before the end: then it was not looked for.
    few = scan("in-a-batch.arrows", maxRows=10)
    assert few["structuredContent"]["rowCount"] == 10 and "end marker" not in text_of(few)

    # It is the reader that knows whether a stream ended, and not the last bytes of the file. Numbers can look like an end
    # marker, a whole stream can end the older way, and something can follow the end.
    alike = pa.table({"n": pa.array([*range(999), 4294967295], pa.int64())})
    (tmp_path / "alike.arrows").write_bytes(stream_of(alike)[:-8])
    assert (tmp_path / "alike.arrows").read_bytes().endswith(b"\xff\xff\xff\xff\0\0\0\0")
    assert "An Arrow stream has no end marker" in text_of(scan("alike.arrows"))
    (tmp_path / "older.arrows").write_bytes(stream_of(table, 1000, use_legacy_format=True))
    (tmp_path / "padded.arrows").write_bytes(whole + b"\0" * 8)
    for name in ("older.arrows", "padded.arrows"):
        found = scan(name)
        assert found["structuredContent"]["rowCount"] == 2000 and "end marker" not in text_of(found), name

    # A stream that was only read ahead, and has no row in the result, is not spoken of.
    (tmp_path / "ahead").mkdir()
    large = pa.table({"id": pa.array(range(400_000), pa.int64()), "name": [f"row {n}" for n in range(400_000)]})
    (tmp_path / "ahead" / "a.arrows").write_bytes(stream_of(large, 50_000))
    (tmp_path / "ahead" / "b.arrows").write_bytes(first[:-8])
    for _ in range(8):
        found = scan("ahead", format="ipc", maxRows=100_000)
        assert found["structuredContent"]["rowCount"] == 100_000 and "end marker" not in text_of(found)
    assert "no end marker" in text_of(scan("ahead", format="ipc"))
    # Of several, each is named.
    (tmp_path / "two").mkdir()
    for name in ("a.arrows", "b.arrows"):
        (tmp_path / "two" / name).write_bytes(first[:-8])
    (tmp_path / "two" / "c.arrows").write_bytes(first)
    found = scan("two", format="ipc")
    assert found["structuredContent"]["rowCount"] == 3000 and "Some Arrow streams have no end marker, so they may have been cut short and lack rows: a.arrows, b.arrows." in text_of(found)
    # Two of one name are two, and are told apart by their directories.
    for year in (2024, 2025):
        (tmp_path / "years" / f"year={year}").mkdir(parents=True)
        (tmp_path / "years" / f"year={year}" / "part.arrows").write_bytes(first[:-8])
    assert "Some Arrow streams have no end marker, so they may have been cut short and lack rows: year=2024/part.arrows, year=2025/part.arrows." in text_of(scan("years", format="ipc"))
    # With as many directories as tell them apart, and no more.
    for year in (2024, 2025):
        (tmp_path / "months" / f"year={year}" / "month=1").mkdir(parents=True)
        (tmp_path / "months" / f"year={year}" / "month=1" / "part.arrows").write_bytes(first[:-8])
    (tmp_path / "months" / "other.arrows").write_bytes(first[:-8])
    assert "lack rows: other.arrows, year=2024/month=1/part.arrows, year=2025/month=1/part.arrows." in text_of(scan("months", format="ipc"))
    # Also where the others of its name are whole: the name has to tell it from every file of the scan.
    for year, month in ((2023, 1), (2023, 2), (2024, 1), (2024, 2)):
        (tmp_path / "whole" / f"year={year}" / f"month={month}").mkdir(parents=True)
        (tmp_path / "whole" / f"year={year}" / f"month={month}" / "part.arrows").write_bytes(first[:-8] if (year, month) == (2024, 2) else first)
    assert "An Arrow stream has no end marker, so it may have been cut short and lack rows: year=2024/month=2/part.arrows." in text_of(scan("whole", format="ipc"))


def test_what_is_no_arrow_takes_no_memory(start, tmp_path):
    """The first bytes of a stream are a length, and memory is set aside for it. The first letters of a Parquet file are 827 MB, and two empty lines 168 MB."""
    pa.parquet.write_table(pa.table({"n": pa.array(range(2_000_000), pa.int64())}), tmp_path / "held.parquet")
    (tmp_path / "lines.txt").write_bytes(b"\r\n\r\n" + b"some text\r\n" * 50)
    (tmp_path / "names.csv").write_text("name,id\n" + "x,1\n" * 50)
    server = start("--max-result-bytes", 20_000_000, "--max-held-bytes", 20_000_000)
    held = server.ok("scan_object_storage", {"uri": str(tmp_path / "held.parquet"), "previewRows": 0})["structuredContent"]["handleId"]
    for name in ("held.parquet", "lines.txt", "names.csv"):
        said = server.refused("scan_object_storage", {"uri": str(tmp_path / name), "format": "ipc"})
        assert f"'{tmp_path}/{name}' is neither an Arrow file nor an Arrow stream: it begins as neither does" in said, said
    assert "error" not in server.request("io.github.josaum/arrow/extendLease", {"handleId": held})  # nothing had to go for them


def test_several_arrow_streams_in_one_file(server, tmp_path):
    """A program that adds a stream to its file on every run leaves several, each with an end of its own. With the same columns they are one table, and nothing of it is left out."""
    table = pa.table({"id": pa.array(range(2500), pa.int64()), "name": [f"row {n}" for n in range(2500)]})
    first, second = stream_of(table.slice(0, 1000), 400), stream_of(table.slice(1000), 400)
    for name, data in (("both.arrows", first + second), ("first-empty.arrows", stream_of(table.slice(0, 0)) + first), ("other.arrows", first + stream_of(pa.table({"other": ["x"]})) + second),
                       ("legacy.arrows", stream_of(table.slice(0, 1000), 400, use_legacy_format=True) + stream_of(table.slice(1000), 400, use_legacy_format=True)),
                       ("cut.arrows", first + second[:-8]), ("begun.arrows", first + second[:60]), ("marked.arrows", first + second[:6]), ("one-byte.arrows", first + second[:1]),
                       ("padded.arrows", first + b"\0\0\0")):
        (tmp_path / name).write_bytes(data)
    scan = lambda name, **more: server.ok("scan_object_storage", {"uri": str(tmp_path / name), **more})  # noqa: E731
    for name in ("both.arrows", "legacy.arrows"):
        found = scan(name)
        assert fetch(found).equals(table) and "stream" not in text_of(found).split("Schema:")[0], name
        assert fetch(scan(name, columns=["name"])).equals(table.select(["name"])), name
    assert fetch(scan("first-empty.arrows")).equals(table.slice(0, 1000))
    # One with other columns is no more of the same table. It is not read, and the answer says that it is there.
    found = scan("other.arrows")
    assert fetch(found).equals(table.slice(0, 1000))
    assert "After the Arrow stream that was read, a file has another one with other columns, which was not read: other.arrows." in text_of(found)
    # The last of them is the one that can lack its end.
    found = scan("cut.arrows")
    assert fetch(found).equals(table) and "An Arrow stream has no end marker, so it may have been cut short and lack rows: cut.arrows." in text_of(found)
    # Also where it ends in its first message: that is no padding, and its rows are missing.
    for name in ("begun.arrows", "marked.arrows", "one-byte.arrows"):
        found = scan(name)
        assert fetch(found).equals(table.slice(0, 1000)) and f"An Arrow stream has no end marker, so it may have been cut short and lack rows: {name}." in text_of(found), name
    found = scan("padded.arrows")
    assert fetch(found).equals(table.slice(0, 1000)) and "stream" not in text_of(found).split("Schema:")[0]


def test_a_file_of_many_batches_of_which_few_rows_are_wanted(start, tmp_path):
    """Some columns of the first rows, again and again. Arrow's reader for some columns (27.0.0) has work on its threads for every batch of the file, which went on when the scan had its rows and let the reader go: the program ended."""
    schema = pa.schema({"i": pa.int64(), "s": pa.string(), "z": pa.int64()})
    batch = pa.record_batch({"i": pa.array(range(8), pa.int64()), "s": [f"row {n}" for n in range(8)], "z": pa.array(range(8), pa.int64())}, schema)
    with pa.ipc.new_file(tmp_path / "many.arrow", schema) as writer:
        for _ in range(2000):
            writer.write_batch(batch)
    server = start()
    for _ in range(60):
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / "many.arrow"), "columns": ["i"], "maxRows": 3, "previewRows": 0})
        assert found["structuredContent"]["rowCount"] == 3
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "many.arrow"), "columns": ["z", "i"]})).equals(pa.Table.from_batches([batch] * 2000).select(["z", "i"]))


def test_a_stream_of_which_some_columns_are_wanted(start, tmp_path):
    """They are copied out of the message that they came in. That takes no builder, which Arrow (27.0.0) has not for every type, and no second copy of what was decompressed."""
    ids = pa.array([b"0123456789abcdef", b"fedcba9876543210"], pa.uuid())
    runs = pa.table({"id": pa.array(range(5), pa.int64()), "owner": pa.RunEndEncodedArray.from_arrays(pa.array([2, 5], pa.int32()), ids)})
    (tmp_path / "runs.arrows").write_bytes(stream_of(runs))
    server = start("--max-result-bytes", 6_000_000, "--max-held-bytes", 6_000_000)
    found = server.ok("scan_object_storage", {"uri": str(tmp_path / "runs.arrows"), "columns": ["owner"]})
    assert found["structuredContent"]["rowCount"] == 5 and fetch(found).column("owner").to_pylist() == runs.column("owner").to_pylist()
    # A stream of 32 MB, compressed, of which 16 MB are wanted and 6 MB may be kept: it is cut, as the same rows in a file are, and not refused.
    wide = pa.table({"id": pa.array(range(2_000_000), pa.int64()), "z": pa.array(range(2_000_000), pa.int64())})
    (tmp_path / "packed.arrows").write_bytes(stream_of(wide, 500_000, compression="zstd"))
    found = server.ok("scan_object_storage", {"uri": str(tmp_path / "packed.arrows"), "columns": ["id"], "previewRows": 0})["structuredContent"]
    assert found["rowCount"] == 750_000 and found["truncated"] is True


def test_a_stream_whose_dictionary_grows(start, tmp_path):
    """A writer can send only the new values of a dictionary. Arrow (27.0.0) then gives each batch a new dictionary with all values so far, and a hundred batches kept a hundred of them."""
    schema = pa.schema({"i": pa.int64(), "d": pa.dictionary(pa.int32(), pa.string()), "other": pa.int64()})
    words = [f"{n:06} " + "w" * 93 for n in range(200 * 100)]  # 100 bytes each: 20 kB more in every batch
    batches = []
    for b in range(100):
        known = pa.array(words[: 200 * (b + 1)])
        coded = pa.DictionaryArray.from_arrays(pa.array([(row * 37 + b) % len(known) for row in range(100)], pa.int32()), known)
        batches.append(pa.record_batch({"i": pa.array(range(b * 100, (b + 1) * 100), pa.int64()), "d": coded, "other": pa.array([b] * 100, pa.int64())}, schema))
    with pa.ipc.new_stream(tmp_path / "deltas.arrows", schema, options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)) as writer:
        for batch in batches:
            writer.write_batch(batch)
        assert writer.stats.num_dictionary_deltas == 99
    server = start("--max-result-bytes", 8_000_000)
    want = pa.Table.from_batches(batches, schema)
    for columns in (["d"], ["i", "d"], None):
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / "deltas.arrows"), **({} if columns is None else {"columns": columns})})
        assert found["structuredContent"]["rowCount"] == 10_000 and found["structuredContent"]["truncated"] is False, (columns, text_of(found)[:300])
        assert fetch(found).to_pylist() == (want if columns is None else want.select(columns)).to_pylist(), columns


def test_dictionaries_of_a_stream_that_grow_in_other_ways(start, tmp_path):
    """Only the batch that follows a delta has a dictionary of its own: Arrow gives the one after it to all later batches, and a copy for each of them took more than the stream. And what Arrow (27.0.0) cannot cut down is left as it is."""
    def written(name, kind, batches):
        schema = pa.schema({"i": pa.int64(), "d": kind})
        with pa.ipc.new_stream(tmp_path / name, schema, options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)) as writer:
            for n, (known, indices) in enumerate(batches):
                coded = pa.DictionaryArray.from_arrays(pa.array(indices, kind.index_type), pa.array(known, kind.value_type))
                writer.write_batch(pa.record_batch({"i": pa.array(range(n * len(indices), (n + 1) * len(indices)), pa.int64()), "d": coded}, schema))
            assert writer.stats.num_dictionary_deltas > 0
        return pa.ipc.open_stream(tmp_path / name).read_all()

    server = start("--max-result-bytes", 4_000_000)
    # One delta after the first batch, and forty batches that use the same dictionary of half a megabyte after it.
    words = [f"{n:05} " + "w" * 94 for n in range(5000)]
    batches = [(words[:4999], [n % 4999 for n in range(2000)])] + [(words, [(n * 7 + b) % 5000 for n in range(2000)]) for b in range(40)]
    want = written("one-delta.arrows", pa.dictionary(pa.int32(), pa.string()), batches)
    for columns in (None, ["d"]):
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / "one-delta.arrows"), **({} if columns is None else {"columns": columns}), "previewRows": 0})
        assert found["structuredContent"]["rowCount"] == 82_000 and found["structuredContent"]["truncated"] is False, (columns, text_of(found)[:300])
    assert fetch(found).column("d").to_pylist() == want.column("d").to_pylist()
    # A dictionary with as many values as its indices can count, and values that are views.
    for name, kind, total in (("full-int8.arrows", pa.dictionary(pa.int8(), pa.string()), 128), ("full-uint8.arrows", pa.dictionary(pa.uint8(), pa.string()), 256),
                              ("views.arrows", pa.dictionary(pa.int32(), pa.string_view()), 300)):
        texts = [f"a value that is too long to be in its view: {n:05}" for n in range(total)]
        want = written(name, kind, [(texts[:upto], [(n * 7) % upto for n in range(40)] + [upto - 1]) for upto in (total // 2, total)])
        for columns in (None, ["d"]):
            found = server.ok("scan_object_storage", {"uri": str(tmp_path / name), **({} if columns is None else {"columns": columns})})
            assert fetch(found).column("d").to_pylist() == want.column("d").to_pylist(), (name, columns)


def test_some_columns_of_an_arrow_file_on_a_store(server, s3, monkeypatch):
    """What says where the columns of each batch are is asked for at once, and not one request after the other: for two thousand batches that was most of a minute before the first row."""
    from moto.moto_server.werkzeug_app import DomainDispatcherApplication

    table = pa.table({"i": pa.array(range(120_000), pa.int64()), "s": [f"row {n}" for n in range(120_000)]})
    with s3.files.open_output_stream("lake/batched/many.arrow") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table, max_chunksize=2000)
    answer, lock, now, most = DomainDispatcherApplication.__call__, threading.Lock(), [0], [0]

    def call(app, environ, start_response):
        if "/batched/" not in environ["PATH_INFO"] or environ["REQUEST_METHOD"] != "GET":
            return answer(app, environ, start_response)
        with lock:
            now[0] += 1
            most[0] = max(most[0], now[0])
        time.sleep(0.02)  # as a store takes its time
        try:
            return answer(app, environ, start_response)
        finally:
            with lock:
                now[0] -= 1

    monkeypatch.setattr(DomainDispatcherApplication, "__call__", call)
    found = server.ok("scan_object_storage", {"uri": s3("batched/many.arrow"), "columns": ["i"], "maxRows": 3, "previewRows": 0})
    assert found["structuredContent"]["rowCount"] == 3 and most[0] >= 4, most[0]
    assert fetch(server.ok("scan_object_storage", {"uri": s3("batched/many.arrow"), "columns": ["i"]})).equals(table.select(["i"]))


def test_a_store_that_does_not_answer_holds_up_no_other_scan(server, s3, tmp_path, monkeypatch):
    """Some columns of Arrow files on a store are asked for on the threads of their own scan. On Arrow's threads for reading, which all scans share, they kept every other scan of an Arrow file waiting, also of one on the local disk."""
    from moto.moto_server.werkzeug_app import DomainDispatcherApplication

    table = pa.table({"a": pa.array(range(24_000), pa.int64()), "b": [f"row {n}" for n in range(24_000)]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table, max_chunksize=2000)  # twelve batches, each too large for its place to be asked for with its neighbours'
    for n in range(40):
        with s3.files.open_output_stream(f"lake/silent/{n:02}.arrow") as out:
            out.write(sink.getvalue())
    (tmp_path / "here.arrow").write_bytes(sink.getvalue())
    answer, free = DomainDispatcherApplication.__call__, threading.Event()

    size = len(sink.getvalue())

    def call(app, environ, start_response):
        # What is at the end of a file says where its batches are, and is given. Of the batches nothing comes until the test lets it.
        asked_from = int(environ.get("HTTP_RANGE", "bytes=-1").removeprefix("bytes=").split("-")[0] or size)
        if "/silent/" in environ["PATH_INFO"] and asked_from < size - 4096:
            free.wait(30)
        return answer(app, environ, start_response)

    monkeypatch.setattr(DomainDispatcherApplication, "__call__", call)
    asked = server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": s3("silent"), "format": "ipc", "columns": ["a"], "previewRows": 0}})
    try:
        time.sleep(1.5)
        began = time.monotonic()
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / "here.arrow"), "columns": ["a"], "previewRows": 0}, timeout=20)
        assert found["structuredContent"]["rowCount"] == 24_000 and time.monotonic() - began < 5, time.monotonic() - began
    finally:
        free.set()
    assert answers_to(server, {asked: 0})[asked]["structuredContent"]["rowCount"] == 960_000


def test_a_batch_of_a_stream_that_does_not_fit(start, tmp_path):
    """Nothing of it can be left out before it is read, so the advice for files would not help: fewer columns, or fewer rows."""
    wide = pa.table({"id": pa.array(range(300_000), pa.int64()), "pad": pa.array([b"x" * 100] * 300_000, pa.binary())})
    (tmp_path / "wide.arrows").write_bytes(stream_of(wide))
    with pa.ipc.new_file(tmp_path / "wide.arrow", wide.schema) as writer:
        writer.write_table(wide)
    server = start("--max-result-bytes", 8_000_000, "--max-held-bytes", 8_000_000)
    said = server.refused("scan_object_storage", {"uri": str(tmp_path / "wide.arrows"), "columns": ["id"], "maxRows": 10})
    assert "An Arrow stream is read in whole record batches with all their columns, so to ask for less may not help: write it with smaller batches" in said and "fewer rows may not help" not in said
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "wide.arrow"), "columns": ["id"], "maxRows": 10})["structuredContent"]["rowCount"] == 10


def test_what_a_store_finds_and_will_not_give_out(server, s3):
    """An object that has to be fetched back from an archive first is listed, and a read of it is refused. That is what the answer has to say: it says nothing of what the object is."""
    table = pa.table({"id": pa.array(range(100), pa.int64())})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    for key, data in (("cold/file.arrow", sink.getvalue().to_pybytes()), ("cold/stream.arrows", stream_of(table))):
        s3.client.put_object(Bucket="lake", Key=key, Body=data, StorageClass="GLACIER")
        said = server.refused("scan_object_storage", {"uri": s3(key)})
        assert f"'lake/{key}' could not be read: " in said and "neither an Arrow file" not in said and "AWS Error" in said, said


def test_many_small_streams_of_a_store(start, s3, tmp_path):
    """Each is read through memory of its own, so that the store is asked for much at a time. That is no more than the stream is long: 31 of these were read side by side with 8 MiB each."""
    for n in range(64):
        with s3.files.open_output_stream(f"lake/little-streams/{n:02}.arrows") as sink:
            sink.write(stream_of(pa.table({"id": pa.array(range(n * 1000, (n + 1) * 1000), pa.int64())})))
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 265_000_000, "--max-held-bytes", 265_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    found = server.ok("scan_object_storage", {"uri": s3("little-streams"), "format": "ipc", "previewRows": 0})["structuredContent"]
    most = max(int(field.split("=")[1]) for line in trace.read_text().split("\n")[:-1] for field in line.split() if field.startswith("pool="))
    assert found["rowCount"] == 64_000 and most < 8_000_000, most


def test_s3(server, s3):
    write_lake("lake/s3", s3.files)
    whole = server.ok("scan_object_storage", {"uri": s3("s3/one.parquet")})
    assert fetch(whole).equals(SALES)
    parts = server.ok("scan_object_storage", {"uri": s3("s3/sales"), "columns": ["city", "amount", "year"]})
    assert as_rows(fetch(parts)) == [{k: v for k, v in row.items() if k != "month"} for row in BY_CITY]
    # The key that opened the bucket is in no answer: not in the summary, not in the record of where the table came from.
    for result in (whole, parts):
        assert "sekret-key-value" not in json.dumps(result) and "AKIDEXAMPLE:***@lake" in result["structuredContent"]["prov:hadPrimarySource"]
    said = server.refused("scan_object_storage", {"uri": s3("s3/missing.parquet")})
    assert "nothing at that location" in said and "sekret" not in said
    said = server.refused("scan_object_storage", {"uri": s3("s3/one.parquet").replace("@lake/", "@no-such-bucket/")})
    assert "sekret" not in said


def test_the_key_of_a_store_is_not_repeated(server):
    """Such keys have slashes. They have to be escaped in a URI, and where they are not, Arrow quotes all of it in its error."""
    key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
    for uri, shown in ((f"s3://AKIDEXAMPLE:{key}@lake/x@y.parquet", "s3://AKIDEXAMPLE:***@lake/x@y.parquet"), (f"abfss://account:{key}==@lake/x.parquet", "abfss://account:***@lake/x.parquet")):
        said = server.refused("scan_object_storage", {"uri": uri})
        assert shown in said and not any(part in said for part in key.split("/")), said


def test_a_uri_with_characters_that_need_escapes(server, s3):
    """The answer says what is wrong with the URI, and not that something is missing on the machine."""
    pa.parquet.write_table(SALES, "lake/my sales/100%.parquet", filesystem=s3.files)
    for uri, wrong in ((s3("my sales/100%.parquet"), "Cannot parse URI"), (s3("why?.parquet"), "Unexpected query parameter")):
        said = server.refused("scan_object_storage", {"uri": uri})
        assert wrong in said and "a space is %20" in said and "module" not in said, said
    assert fetch(server.ok("scan_object_storage", {"uri": s3("my%20sales/100%25.parquet")})).equals(SALES)


def test_azure(server, azure):
    write_lake("lake/az", azure.files)
    whole = server.ok("scan_object_storage", {"uri": azure("az/one.parquet")})
    assert fetch(whole).equals(SALES)
    for scheme in ("abfs", "abfss", "azure"):  # one store, whichever of its names the URI uses
        parts = server.ok("scan_object_storage", {"uri": azure("az/sales", scheme)})
        assert as_rows(fetch(parts)) == BY_CITY
    signature = azure.token.split("sig=")[1].split("&")[0]
    assert signature not in json.dumps(whole) and "sig=***" in whole["structuredContent"]["prov:hadPrimarySource"]
    assert "nothing at that location" in server.refused("scan_object_storage", {"uri": azure("az/missing.parquet")})
    said = server.refused("scan_object_storage", {"uri": azure("az/one.parquet").replace(signature, "A" * len(signature))})
    assert "authenticate" in said and signature not in said


def bad_strings() -> pa.Array:
    return pa.StringArray.from_buffers(3, pa.py_buffer(pa.array([0, 2, 4, 6], pa.int32()).buffers()[1].to_pybytes()), pa.py_buffer(b"ok\xff\xfeok"))


def test_dictionaries_that_differ_from_file_to_file(start, tmp_path):
    """An Arrow IPC file has one dictionary per column. Batches that come with their own are given one, and every value stays what it is."""
    eager = start("--inline-threshold", "0")
    half = pa.array([1.5, 2.5, -3.5], pa.float16())
    for name, columns in {
        "words": [pa.array(["a", "b", "a"]).dictionary_encode(), pa.array(["b", "c", None]).dictionary_encode()],
        # pandas gives its categories the smallest index there is. Together they can need a larger one.
        "small indices": [pa.DictionaryArray.from_arrays(pa.array(range(100), pa.int8()), pa.array([f"{part}{n}" for n in range(100)])) for part in "xy"],
        "same, with a null among the values": [pa.DictionaryArray.from_arrays(pa.array([0, 1, 2], pa.int8()), pa.array(["a", None, "c"]))] * 2,
        "other nulls among the values": [pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array(values)) for values in (["a", None], [None, "c"])],
        "lists": [pa.DictionaryArray.from_arrays(pa.array([0, 1, 1], pa.int8()), pa.array(values)) for values in ([[1], [2, 3]], [[2, 3], None])],
        "half floats": [pa.DictionaryArray.from_arrays(pa.array(order, pa.int32()), half) for order in ([0, 1, 2], [2, 0, 0])] + [pa.DictionaryArray.from_arrays(pa.array([1, 0], pa.int32()), half[1:])],
        "in lists": [pa.ListArray.from_arrays(pa.array([0, 2, 3]), pa.array(values).dictionary_encode()) for values in (["a", "b", "a"], ["c", "a", "c"])],
        "zeros": [pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array(values)) for values in ([0.0, float("nan")], [-0.0, float("nan")])],
        "beside UUIDs": [pa.StructArray.from_arrays([ids(2), pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array(values))], ["id", "word"]) for values in (["a", None], [None, "c"])],
    }.items():
        folder = tmp_path / name
        folder.mkdir()
        for n, column in enumerate(columns):
            with pa.ipc.new_file(folder / f"{n}.arrow", pa.schema([("v", column.type)])) as writer:
                writer.write_table(pa.table({"v": column}))
        expected = [value for column in columns for value in column.to_pylist()]
        result = eager.ok("scan_object_storage", {"uri": str(folder), "format": "ipc"}, meta={EXT: {"version": "1.0.0", "transports": ["shm-memfd"], "hostId": host_id()}})
        assert result["structuredContent"]["rowCount"] == len(expected), name
        for table in (fetch(result), fetch_envelope(result["_meta"][EXT])):  # over Flight, and from the IPC file in shared memory
            assert repr(table["v"].to_pylist()) == repr(expected), name  # repr: a NaN is itself, and -0.0 is not 0.0


def test_a_dictionary_is_read_as_what_it_is(start, tmp_path):
    """Arrow takes dictionary types for the same that both have a UUID in their values. The decimals beside it are converted all the same, and files that differ are not mixed up."""
    server = start("--inline-threshold", "0")
    accounts = pa.StructArray.from_arrays([ids(4), pa.array([decimal.Decimal(text) for text in ("10.50", "20.25", "30.75", "40.00")], pa.decimal64(10, 2))], ["customer", "balance"])
    (tmp_path / "files").mkdir()

    def write(name, indices, values):
        table = pa.table({"account": pa.DictionaryArray.from_arrays(indices, values)})
        with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
            writer.write_table(table)
        return table["account"].to_pylist()

    expected = write("files/1.arrow", pa.array([0, 1, 2, 3, 0, None], pa.int8()), accounts)
    for kind in ("shm-memfd", "flight-grpc"):
        result = server.ok("scan_object_storage", {"uri": str(tmp_path / "files/1.arrow"), "previewRows": 6}, meta={EXT: {"version": "1.0.0", "transports": [kind], "hostId": host_id()}})
        assert fetch_envelope(result["_meta"][EXT])["account"].to_pylist() == expected, kind
        assert [row["account"] and row["account"]["balance"] for row in rows_of(result)] == ["10.50", "20.25", "30.75", "40.00", "10.50", None], kind

    for indices, values in ((pa.array([1, 0], pa.int32()), accounts), (pa.array([1, 0], pa.int8()), pa.ListArray.from_arrays([0, 1, 2], ids(2)))):
        write("files/2.arrow", indices, values)
        assert "changed its columns between batches" in server.refused("scan_object_storage", {"uri": str(tmp_path / "files"), "format": "ipc"})


def test_partitions_that_differ_are_refused(server, warehouse):
    """Every partition is a stream with types of its own. These two are the same to Arrow, but cannot be parts of one column."""
    values = pa.ListArray.from_arrays([0, 1, 2], ids(2)), pa.StructArray.from_arrays([ids(2)], ["id"])
    parts = [pa.table({"account": pa.DictionaryArray.from_arrays(pa.array([1, 0], pa.int8()), each)}) for each in values]
    source = warehouse(2)
    source.schema = parts[0].schema
    source.do_get = lambda context, ticket: flight.RecordBatchStream(parts[int(ticket.ticket.decode().split("-")[1])])
    assert "changed its columns between batches" in server.refused("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": "select 1"})


def ids(count: int) -> pa.Array:
    return pa.array([uuid.UUID(int=n + 1).bytes for n in range(count)], pa.uuid())


def converted(kind: pa.DataType) -> bool:
    """Whether a type is one that every Arrow library reads: no run ends, no list views and no narrow decimals, at any depth."""
    if pa.types.is_dictionary(kind):
        return converted(kind.value_type)
    if isinstance(kind, pa.BaseExtensionType):
        return converted(kind.storage_type)
    odd = (pa.types.is_run_end_encoded, pa.types.is_list_view, pa.types.is_large_list_view, pa.types.is_decimal32, pa.types.is_decimal64)
    return not any(test(kind) for test in odd) and all(converted(kind.field(n).type) for n in range(kind.num_fields))


def test_layouts_are_converted_wherever_they_are(server, tmp_path):
    """Values of every type, in run ends and in list views that are out of order, by themselves and inside other types. They come as they were, and so do the types that say what they mean."""
    from test_transports import every_type

    values = {name: column.combine_chunks() for name, column in zip(every_type().column_names, every_type().columns)}
    notes = pa.array(["{}", None, '"a note of more than twelve letters"'], pa.string_view())
    values |= {"flag": pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, None, 0], pa.int8())), "notes": pa.ExtensionArray.from_storage(pa.json_(pa.string_view()), notes)}
    layouts = {
        "runs": lambda a: pa.RunEndEncodedArray.from_arrays(pa.array([1, 3, 4], pa.int16()), a),
        "views": lambda a: pa.ListViewArray.from_arrays(pa.array([1, 0, 0, 2], pa.int32()), pa.array([2, 1, 3, 0], pa.int32()), a),
    }
    around = {
        "": lambda a: a,
        "struct of ": lambda a: pa.StructArray.from_arrays([a], ["f"]),
        "dictionary of ": lambda a: pa.DictionaryArray.from_arrays(pa.array([3, 0, None, 0], pa.int8()), a),
        "union of ": lambda a: pa.UnionArray.from_sparse(pa.array([0, 1, 0, 0], pa.int8()), [a, pa.array([1, 2, 3, 4])]),
        "extension of ": lambda a: pa.ExtensionArray.from_storage(pa.opaque(a.type, "odd", "test"), a),
    }
    table = pa.table({f"{outer}{layout} of {name}": wrap(make(column)) for outer, wrap in around.items() for layout, make in layouts.items() for name, column in values.items()
                      if layout == "views" or outer not in ("dictionary of ", "extension of ")})  # Arrow cannot write a dictionary of runs, nor one extension type as the storage of another
    with pa.ipc.new_file(tmp_path / "every.arrow", table.schema) as writer:
        writer.write_table(table)
    found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "every.arrow"), "previewRows": 0}))
    for name in table.column_names:
        assert converted(found.schema.field(name).type) and repr(found[name].to_pylist()) == repr(table[name].to_pylist()), (name, found.schema.field(name).type)


def test_lists_without_items_are_cut_like_any_others(start, tmp_path):
    """A union that has no rows in a file has no buffers there. Lists of those are cut at the rows and at the bytes that a result may have."""
    members = [pa.array([], pa.int64()), pa.array([], pa.string())]
    unions = {"dense": pa.UnionArray.from_dense(pa.array([], pa.int8()), pa.array([], pa.int32()), members), "sparse": pa.UnionArray.from_sparse(pa.array([], pa.int8()), members)}
    table = pa.table({"id": range(1000), **{name: pa.ListArray.from_arrays(pa.array([0] * 1001, pa.int32()), union) for name, union in unions.items()}})
    with pa.ipc.new_file(tmp_path / "empty.arrow", table.schema) as writer:
        writer.write_table(table)
    for limit, wanted, rows in ((1 << 20, 1000, 1000), (1 << 20, 2, 2), (8000, 1000, 499)):  # 16 bytes a row, and 8 for the ends of the last lists
        result = start("--max-result-bytes", limit).ok("scan_object_storage", {"uri": str(tmp_path / "empty.arrow"), "maxRows": wanted})
        assert result["structuredContent"]["truncated"] is (rows < 1000) and fetch(result).to_pylist() == table.slice(0, rows).to_pylist()


def test_files_need_not_have_the_same_columns(server, tmp_path):
    """A column that was added later is there, and is null before. One whose type has changed has a type that holds both."""
    day, moment = datetime.date(2024, 1, 31), datetime.datetime(2024, 2, 1, 5, 30)
    months = [
        pa.table({"id": pa.array([1], pa.int32()), "amount": [10], "price": [7], "note": pa.nulls(1), "day": [day], "tags": [{"a": 1}]}),
        pa.table({"id": pa.array([2**40], pa.int64()), "amount": [30.5], "price": [decimal.Decimal("3.50")], "note": ["late"], "day": pa.array([moment], pa.timestamp("us")), "tags": [{"a": 2, "b": "x"}], "added": ["new"]}),
        pa.table({"id": pa.array([3], pa.int64())}),
    ]
    rows = [
        {"id": 1, "amount": 10.0, "price": decimal.Decimal("7.00"), "note": None, "day": datetime.datetime(2024, 1, 31), "tags": {"a": 1, "b": None}, "added": None},
        {"id": 2**40, "amount": 30.5, "price": decimal.Decimal("3.50"), "note": "late", "day": moment, "tags": {"a": 2, "b": "x"}, "added": "new"},
        {"id": 3, "amount": None, "price": None, "note": None, "day": None, "tags": None, "added": None},
    ]
    for kind in ("parquet", "ipc"):
        folder = tmp_path / kind
        folder.mkdir()
        for n, month in enumerate(months):
            if kind == "parquet":
                pa.parquet.write_table(month, folder / f"{n}")
            else:
                with pa.ipc.new_file(folder / f"{n}", month.schema) as writer:
                    writer.write_table(month)
        source = {"uri": str(folder), "format": kind}
        assert fetch(server.ok("scan_object_storage", source)).to_pylist() == rows, kind
        assert fetch(server.ok("scan_object_storage", {**source, "columns": ["added", "id"], "filter": {"amount": 30.5}})).to_pylist() == [{"added": "new", "id": 2**40}]
        assert fetch(server.ok("scan_object_storage", {**source, "columns": ["id"], "filter": {"price": 7}})).to_pylist() == [{"id": 1}]

    # Text and numbers have no such type. What is in the first file decides, and the answer says so.
    for name, column in (("a", ["5"]), ("b", [6])):
        (tmp_path / "mixed").mkdir(exist_ok=True)
        pa.parquet.write_table(pa.table({"code": column, f"only {name}": [1]}), tmp_path / "mixed" / f"{name}.parquet")
    mixed = server.ok("scan_object_storage", {"uri": str(tmp_path / "mixed")})
    assert fetch(mixed).to_pylist() == [{"code": "5", "only a": 1, "only b": None}, {"code": "6", "only a": None, "only b": 1}]
    assert "do not have the same type in all files, and are read as in the first: 'code' as string." in text_of(mixed)
    assert "same type" not in text_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "mixed"), "columns": ["only a"]})) + text_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "parquet")}))


def test_a_store_is_asked_for_the_columns_of_some_files(server, s3, watch):
    """Each file takes a request. Of a large number some are asked, the last among them, and the answer says so."""
    for n in range(100):
        pa.parquet.write_table(pa.table({"n": [n], **({"added": ["x"]} if n == 99 else {})}), f"lake/hundred/{n:02}.parquet", filesystem=s3.files)
    requests = watch("hundred")
    few = server.ok("scan_object_storage", {"uri": s3("hundred"), "maxRows": 1})
    assert fetch(few).to_pylist() == [{"n": 0, "added": None}] and len(set(requests.paths)) <= 65
    assert "The columns are those of 64 of the 100 files." in text_of(few)
    assert "100 files" not in text_of(server.ok("scan_object_storage", {"uri": s3("hundred"), "columns": ["n"], "maxRows": 1}))
    assert "no single column named 'other' there. The columns are: n, added. The columns are those of 64" in server.refused("scan_object_storage", {"uri": s3("hundred"), "columns": ["other"], "maxRows": 1})
    whole = fetch(server.ok("scan_object_storage", {"uri": s3("hundred")}))
    assert whole["n"].to_pylist() == list(range(100)) and whole["added"].to_pylist() == [None] * 99 + ["x"]


def test_a_store_is_asked_for_a_stream_in_large_steps(server, s3, watch):
    """A stream is read message by message, and each has its length before it. Asked for one by one, these hundred batches would be some three hundred requests."""
    many = pa.table({"id": pa.array(range(50_000), pa.int64()), "name": [f"row {n}" for n in range(50_000)]})
    for name, data in (("one.arrows", stream_of(SALES)), ("many.arrows", stream_of(many, 500))):
        with s3.files.open_output_stream(f"lake/streams/{name}") as sink:
            sink.write(data)
    assert fetch(server.ok("scan_object_storage", {"uri": s3("streams/one.arrows")})).equals(SALES)
    requests = watch("streams")
    found = server.ok("scan_object_storage", {"uri": s3("streams/many.arrows"), "columns": ["name", "id"]})
    assert fetch(found).equals(many.select(["name", "id"])) and "end marker" not in text_of(found)
    assert len(requests.paths) <= 12, len(requests.paths)


def test_a_place_without_anything_to_read(server, tmp_path):
    """That is an error, and not a table without columns."""
    (tmp_path / "skipped" / "_temporary").mkdir(parents=True)
    (tmp_path / "skipped" / "_SUCCESS").write_text("")
    (tmp_path / "skipped" / "_temporary" / "x.parquet").write_text("half of a file")
    for arguments in ({}, {"columns": ["n"]}, {"filter": {"n": 1}}, {"format": "csv"}):
        assert "There are no files to read at that location" in server.refused("scan_object_storage", {"uri": str(tmp_path / "skipped"), **arguments})
    pa.parquet.write_table(SALES.select([]), tmp_path / "bare.parquet")
    assert "no columns" in server.refused("scan_object_storage", {"uri": str(tmp_path / "bare.parquet")})


def test_a_file_with_two_columns_of_one_name(server, tmp_path, need):
    """Arrow does not scan it. The answer names the columns, and another way to read them."""
    need("duckdb")
    twice = pa.Table.from_arrays([pa.array([1]), pa.array([2]), pa.array([3]), pa.array([4])], names=["id", "b", "id", "b"])
    pa.parquet.write_table(twice, tmp_path / "twice.parquet")
    said = server.refused("scan_object_storage", {"uri": str(tmp_path / "twice.parquet")})
    assert "several columns of one name" in said and "in this one that is 'b', 'id'. Rename them" in said
    assert rows_of(server.ok("query_database", {"uri": "duckdb://", "sql": said[said.index("select * from read_parquet"):]})) == [{"id": 1, "b": 2, "id_1": 3, "b_1": 4}]


def test_csv_files_as_people_have_them(server, tmp_path):
    """With line breaks in their values, compressed, with tabs, and with types that differ from month to month."""
    addresses = [[str(n), f"{n} Main Street\nSpringfield"] for n in range(60_000)]
    with open(tmp_path / "addresses.csv", "w", newline="") as file:  # 2 MB, and the reader takes 1 MB at a time
        csv.writer(file).writerows([["id", "address"], *addresses])
    found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "addresses.csv")}))
    assert found["id"].to_pylist() == list(range(60_000)) and found["address"].to_pylist() == [row[1] for row in addresses]

    plain, zstd = b"id,city\n1,Oslo\n2,Rome\n", pa.BufferOutputStream()
    with pa.CompressedOutputStream(zstd, "zstd") as file:
        file.write(plain)
    tabs = plain.replace(b",", b"\t")
    for ending, data in {".csv.gz": gzip.compress(plain), ".csv.bz2": bz2.compress(plain), ".csv.zst": zstd.getvalue().to_pybytes(), ".tsv": tabs,
                         ".tsv.gz": gzip.compress(tabs), ".CSV": plain}.items():
        folder = tmp_path / ending.replace(".", "-")
        folder.mkdir()
        for name in ("a", "b"):
            (folder / (name + ending)).write_bytes(data)
        assert fetch(server.ok("scan_object_storage", {"uri": f"{folder}/a{ending}"})).to_pydict() == {"id": [1, 2], "city": ["Oslo", "Rome"]}, ending
        assert fetch(server.ok("scan_object_storage", {"uri": f"{folder}/", "format": "csv"})).to_pydict() == {"id": [1, 2, 1, 2], "city": ["Oslo", "Rome"] * 2}, ending

    (tmp_path / "semicolons.csv").write_text("id;city\n1;Oslo\n")
    said = text_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "semicolons.csv")}))
    assert "these values are not separated by commas" in said and f"read_csv('{tmp_path}/semicolons.csv')" in said, said
    assert "separated" not in text_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "-csv-gz"), "format": "csv"}))
    (tmp_path / "prices.csv").write_text("id;price\n1;1,5\n")  # where a comma is in the numbers
    assert "these values may be separated by something else than commas" in server.refused("scan_object_storage", {"uri": str(tmp_path / "prices.csv")})

    (tmp_path / "months").mkdir()
    for name, text in {"1": "id,amount,zip,note\n1,10,12345,\n", "2": "id,amount,zip,note\n2,10.5,K1A 0B1,late\n"}.items():
        (tmp_path / "months" / f"{name}.csv").write_text(text)
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "months"), "format": "csv"})).to_pydict() == {"id": [1, 2], "amount": [10.0, 10.5], "zip": ["12345", "K1A 0B1"], "note": ["", "late"]}


def test_a_csv_column_that_changes_its_type_late(server, tmp_path, need):
    """The types come from the first megabyte. The answer names two ways to get at the rows."""
    need("duckdb")
    (tmp_path / "late.csv").write_text("id,code\n" + "1,1\n" * 300_000 + "2,K1A 0B1\n")
    said = server.refused("scan_object_storage", {"uri": str(tmp_path / "late.csv")})
    assert said.startswith("Column 'code' of late.csv looked like int64 in the first megabyte") and "K1A 0B1" in said
    assert "Leave the column out with 'columns'" in said
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "late.csv"), "columns": ["id"]})["structuredContent"]["rowCount"] == 300_001
    text = server.ok("query_database", {"uri": "duckdb://", "sql": said[said.index("select * from read_csv"):]})
    assert fetch(text)["code"].to_pylist()[-2:] == ["1", "K1A 0B1"]


def test_a_description_whose_column_is_left_out(server, tmp_path):
    """A file can say how its rows read as JSON-LD. Without a column that this needs, the table is held without it, and the answer says why."""
    table = pa.table({"id": [1, 2], "name": ["a", "b"]}).replace_schema_metadata({"owner": "me", "jsonld:subject_template": "https://example.org/c/{id}", "jsonld:type": "https://example.org/Customer"})
    pa.parquet.write_table(table, tmp_path / "t.parquet")

    def scan(**more):
        found = server.ok("scan_object_storage", {"uri": str(tmp_path / "t.parquet"), **more})
        return found, text_of(server.ok("export_handle_jsonld", {"handleId": found["structuredContent"]["handleId"]}))

    whole, exported = scan()
    assert '"@id":"https://example.org/c/1"' in exported and "without" not in text_of(whole)
    part, exported = scan(columns=["name"])
    assert '"@graph":[{"name":"a"},{"name":"b"}]' in exported and fetch(part).schema.metadata == {b"owner": b"me"}
    assert "held without the JSON-LD description of the files" in text_of(part) and "uses 'id'" in text_of(part)


def test_a_directory_says_more_than_a_file(server, tmp_path):
    """Where a file has a column of the name that its directories give a value for, the directory counts: that is how such data is found."""
    for year, written in ((2023, 1999), (2024, 2024)):
        (tmp_path / f"year={year}").mkdir()
        pa.parquet.write_table(pa.table({"year": pa.array([written], pa.int16()), "n": [year]}), tmp_path / f"year={year}" / "part.parquet")
    found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path)}))
    assert sorted(zip(found["year"].to_pylist(), found["n"].to_pylist())) == [(2023, 2023), (2024, 2024)]
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path), "filter": {"year": 2023}}))["n"].to_pylist() == [2023]


def test_a_partition_can_be_null(server, tmp_path):
    """A dataset as pyarrow writes it, with a null among the values of its directories, reads as pyarrow reads it."""
    table = pa.table({"amount": [1.5, 2.5, 3.5], "year": pa.array([2023, 2024, None], pa.int32())})
    pa.dataset.write_dataset(table, tmp_path / "sales", format="parquet", partitioning=["year"], partitioning_flavor="hive")
    result = server.ok("scan_object_storage", {"uri": str(tmp_path / "sales")})
    assert "year: int32" in text_of(result)
    assert sorted(fetch(result).to_pylist(), key=lambda row: row["amount"]) == table.to_pylist()


def test_a_filter_keeps_the_rows_that_have_the_values(server, tmp_path):
    """A value is written as answers show it, and compared in the type of its column, which need not be a column of the result."""
    table = pa.table({
        "n": [1, 2, 3, 4], "big": pa.array([2**53 + 1, 2**53, -5, None], pa.int64()), "huge": pa.array([2**64 - 1, 0, 1, None], pa.uint64()), "small": pa.array([1, -1, 1, None], pa.int8()),
        "real": [0.0, -0.0, 0.1, None], "single": pa.array([0.1, 1.5, 1e10, None], pa.float32()), "price": pa.array([decimal.Decimal("4.25"), decimal.Decimal("5.00"), decimal.Decimal("-1.10"), None], pa.decimal128(10, 2)),
        "word": ["a", "", "5", None], "long word": pa.array(["a", "b", "a", None], pa.large_string()), "label": pa.array(["x", "y", "x", None]).dictionary_encode(), "flag": [True, False, True, None],
        "day": [datetime.date(2024, 1, 31), datetime.date(1969, 2, 28), datetime.date(2024, 1, 31), None], "time": pa.array([datetime.time(3, 4, 5), datetime.time(0), datetime.time(23, 59), None], pa.time64("us")),
        "at": pa.array([datetime.datetime(2024, 1, 2, 3, 4, 5, 6), datetime.datetime(2024, 1, 2), datetime.datetime(1969, 1, 1), None], pa.timestamp("us", "UTC")),
        "local": pa.array([datetime.datetime(2024, 1, 2, 3, 4, 5), datetime.datetime(2024, 1, 2), datetime.datetime(1969, 1, 1), None], pa.timestamp("ns")),
        "bytes": [b"\x00\xff\x10", b"", b"eu", None], "code": pa.array([b"ab", b"cd", b"ab", None], pa.binary(2)),
    })
    pa.parquet.write_table(table, tmp_path / "t.parquet", row_group_size=2)
    with pa.ipc.new_file(tmp_path / "t.arrow", table.schema) as writer:
        writer.write_table(table, max_chunksize=2)

    def rows(name, wanted, **more):
        return fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / name), "columns": ["n"], "filter": wanted, **more}))["n"].to_pylist()

    shown = rows_of(server.ok("scan_object_storage", {"uri": str(tmp_path / "t.parquet")}))
    for name in ("t.parquet", "t.arrow"):
        for column in table.column_names:
            for row in shown:
                assert rows(name, {column: row[column]}) == [other["n"] for other in shown if other[column] == row[column]], (name, column, row[column])

    for wanted, found in [
        ({"big": 2**53 + 1}, [1]), ({"huge": 2**64 - 1}, [1]), ({"big": [-5, 2**53, None]}, [2, 3, 4]), ({"small": "1"}, [1, 3]), ({"small": 1.0}, [1, 3]), ({"real": 0}, [1, 2]), ({"price": 4.25}, [1]), ({"price": [5, "-1.1"]}, [2, 3]),
        ({"flag": "false"}, [2]), ({"label": [None, "y"]}, [2, 4]), ({"at": "2024-01-02T02:00:00+02:00"}, [2]), ({"local": "2024-01-02"}, [2]), ({"label": "x", "small": 1, "word": "5"}, [3]), ({"label": "x", "flag": False}, []), ({"n": []}, []), ({}, [1, 2, 3, 4]),
    ]:
        assert rows("t.parquet", wanted) == found and rows("t.arrow", wanted) == found, wanted
    assert rows("t.parquet", {"n": [3, 4]}, maxRows=1) == [3]  # the rows that are counted are those that were asked for

    # An answer shows all of these as null, and only one is. The others have names of their own.
    pa.parquet.write_table(pa.table({"n": range(4), "x": [float("nan"), float("inf"), float("-inf"), None]}), tmp_path / "x.parquet")
    for wanted, found in (("NaN", [0]), ("inf", [1]), ("-inf", [2]), (None, [3])):
        assert rows("x.parquet", {"x": wanted}) == found, wanted
    # A file outside the key=value directories has none of the rows with that value, however few are wanted.
    (tmp_path / "keyed" / "year=2024").mkdir(parents=True)
    pa.parquet.write_table(pa.table({"n": range(100)}), tmp_path / "keyed" / "a.parquet")
    pa.parquet.write_table(pa.table({"n": range(100, 200)}), tmp_path / "keyed" / "year=2024" / "b.parquet")
    assert rows("keyed", {"year": 2024}, maxRows=2) == [100, 101] and rows("keyed", {"year": None}, maxRows=2) == [0, 1]

    (tmp_path / "t.csv").write_text("n,city,day\n1,Oslo,2024-01-31\n2,Rome,2024-02-01\n3,Oslo,\n")
    assert rows("t.csv", {"city": "Oslo"}) == [1, 3] and rows("t.csv", {"day": "2024-02-01"}) == [2] and rows("t.csv", {"day": None}) == [3]


def test_a_filter_takes_files_of_every_type(server, tmp_path):
    """Arrow cannot pick rows from some layouts, which are in files of its own, and in Parquet files that remember them. A filter works with those all the same."""
    from test_transports import every_type

    table = every_type().append_column("n", pa.array([0, 1, 2]))
    with pa.ipc.new_file(tmp_path / "every.arrow", table.schema) as writer:
        writer.write_table(table)
    for n in range(3):
        found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "every.arrow"), "filter": {"n": n}, "previewRows": 0}))
        for name in table.column_names:
            assert repr(found[name].to_pylist()) == repr(table[name].slice(n, 1).to_pylist()), (n, name)

    words = ["a", "a word too long to be kept inline", None, "a"]
    odd = pa.table({
        "n": [0, 1, 2, 3], "view": pa.array(words, pa.string_view()), "in a list": pa.array([[word] for word in words], pa.list_(pa.string_view())),
        "coded": pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 0], pa.uint32()), pa.array(words[:2], pa.string_view())), "runs": pc.run_end_encode(pa.array(words)),
        "ids": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2, 4], pa.int32()), ids(3)),
        "notes": pa.ExtensionArray.from_storage(pa.json_(pa.string_view()), pa.array(["{}", "[]", None, "1"], pa.string_view())),
    })
    with pa.ipc.new_file(tmp_path / "odd.arrow", odd.schema) as writer:
        writer.write_table(odd, max_chunksize=3)
    pa.parquet.write_table(odd.select(["n", "view", "in a list"]), tmp_path / "odd.parquet", row_group_size=3)
    for name, columns in (("odd.arrow", ["view", "coded", "runs"]), ("odd.parquet", ["view"])):
        for column in columns:
            for word, rows in ((words[1], [1]), ("a", [0, 3]), (None, [2])):
                found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / name), "filter": {column: word}}))
                assert found["n"].to_pylist() == rows and found["in a list"].to_pylist() == [[word]] * len(rows), (name, column, word)
    beside = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "odd.arrow"), "filter": {"n": [1, 3]}}))
    assert beside["ids"].to_pylist() == ids(3).take(pa.array([1, 2])).to_pylist() and beside["notes"].to_pylist() == ["[]", "1"]  # which still are UUIDs and JSON


def test_a_filter_that_cannot_work_says_why(server, tmp_path):
    """A value that no row can have is a mistake, not a result without rows."""
    table = pa.table({"year": pa.array([2024], pa.int16()), "zip": ["01234"], "day": [datetime.date(2024, 1, 31)], "at": pa.array([datetime.datetime(2024, 1, 2)], pa.timestamp("us", "UTC")), "tags": [["a"]]})
    pa.parquet.write_table(table, tmp_path / "t.parquet")
    for wanted, says in [
        ({"yaer": 2024}, "no single column named 'yaer' there. The columns are: year, zip, day, at, tags"), ({"year": "soon"}, "\"soon\" for 'year', and that is not a value of type int16"),
        ({"year": [2024, 100_000]}, "100000 for 'year'"), ({"year": 2024.5}, "2024.5 for 'year'"), ({"year": True}, "true for 'year'"), ({"zip": 1234}, "1234 for 'zip', and that is not a value of type string"),
        ({"day": "31.01.2024"}, "way an answer shows them"), ({"at": "2024-01-02T00:00:00"}, "type timestamp[us, tz=UTC]"), ({"tags": "a"}, "does not work on 'tags', a column of type list<"),
        ("year = 2024", "an object of column name to a value or a list of values"), (["year"], "an object of"), ({"year": {"min": 2024}}, "an object of"), ({"year": [[2024]]}, "an object of"),
    ]:
        assert says in server.refused("scan_object_storage", {"uri": str(tmp_path / "t.parquet"), "filter": wanted}), wanted

    # Files that do not agree on a type can be read, but Arrow cannot compare the one with the statistics of the other.
    for name, column in (("a", ["5", "6"]), ("b", [5, 6])):
        (tmp_path / "mixed").mkdir(exist_ok=True)
        pa.parquet.write_table(pa.table({"code": column}), tmp_path / "mixed" / f"{name}.parquet")
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "mixed")}))["code"].to_pylist() == ["5", "6"] * 2
    assert "does not have the same type in all of them" in server.refused("scan_object_storage", {"uri": str(tmp_path / "mixed"), "filter": {"code": "5"}})


def bytes_read(server) -> int:
    """Bytes the server has read since it was started. Waits until it does not read any more."""
    seen = -1
    while True:
        with open(f"/proc/{server.process.pid}/io") as counters:
            now = next(int(line.split()[1]) for line in counters if line.startswith("rchar:"))
        if now == seen:
            return now
        seen = now
        time.sleep(0.2)


def test_a_few_rows_do_not_take_the_whole_dataset(server, tmp_path):
    """Reading stops when the rows asked for are there, give or take what was being read ahead."""
    noise = pa.py_buffer(os.urandom(4 << 20))
    for n in range(40):
        table = pa.table({"n": pa.array([n] * 4096), "noise": pa.FixedSizeBinaryArray.from_buffers(pa.binary(1024), 4096, [None, noise])})
        with pa.ipc.new_file(tmp_path / f"{n:02}.arrow", table.schema) as writer:
            writer.write_table(table)

    before = bytes_read(server)
    result = server.ok("scan_object_storage", {"uri": str(tmp_path), "format": "ipc", "maxRows": 3, "previewRows": 0})
    assert result["structuredContent"]["rowCount"] == 3 and result["structuredContent"]["truncated"] is True and fetch(result)["n"].to_pylist() == [0, 0, 0]
    took = bytes_read(server) - before
    assert took < 80 << 20, f"{took >> 20} of 160 MiB were read for three rows"


def test_a_filter_reads_only_what_can_have_the_rows(server, tmp_path, s3, watch):
    """Directories of other values and row groups whose statistics rule the value out are skipped, not read and thrown away."""
    noise = pa.py_buffer(os.urandom(40 << 20))
    table = pa.table({"id": pa.array(range(40 * 1024)), "noise": pa.FixedSizeBinaryArray.from_buffers(pa.binary(1024), 40 * 1024, [None, noise])})
    pa.parquet.write_table(table, tmp_path / "one.parquet", row_group_size=1024, compression="none", use_dictionary=False)
    before = bytes_read(server)
    found = server.ok("scan_object_storage", {"uri": str(tmp_path / "one.parquet"), "filter": {"id": [20_000, 20_001]}, "previewRows": 0})
    assert fetch(found)["id"].to_pylist() == [20_000, 20_001]
    took = bytes_read(server) - before
    assert took < 4 << 20, f"{took >> 20} of 40 MiB were read for two rows of one row group"

    days = pa.table({"n": range(12), "day": pa.array([1, 2, 3, 4, 5, None] * 2, pa.int32()), "region": ["eu"] * 6 + ["us"] * 6})
    pa.dataset.write_dataset(days, "lake/days", filesystem=s3.files, format="parquet", partitioning=["day", "region"], partitioning_flavor="hive")
    for wanted, rows, places in (
        ({"day": 4}, [3, 9], ["day=4/region=eu", "day=4/region=us"]), ({"day": [2, None], "region": "us"}, [7, 11], ["day=2/region=us", "day=__HIVE_DEFAULT_PARTITION__/region=us"]), ({"day": 7}, [], []),
    ):
        requests = watch("days")
        found = server.ok("scan_object_storage", {"uri": s3("days"), "filter": wanted, "columns": ["n"]})
        assert sorted(fetch(found)["n"].to_pylist()) == rows
        opened = {os.path.dirname(path) for path in requests.paths}
        assert opened == {"days/day=1/region=eu", *(f"days/{place}" for place in places)}, wanted  # the first file says what columns there are


def test_a_filter_does_not_read_the_columns_that_are_left_out(server, tmp_path):
    """Arrow takes a list of as many columns as an Arrow file has for all of them, even if one of them is in it twice: because it was asked for, and is filtered by."""
    noise = pa.FixedSizeBinaryArray.from_buffers(pa.binary(1024), 20 << 10, [None, pa.py_buffer(os.urandom(20 << 20))])
    table = pa.table({"id": pa.array(range(20 << 10)), "noise": noise})
    for year in (2023, 2024):
        (tmp_path / f"year={year}").mkdir()
        with pa.ipc.new_file(tmp_path / f"year={year}" / "part.arrow", table.schema) as writer:
            writer.write_table(table, max_chunksize=1024)
    for uri, columns, rows in ((tmp_path / "year=2024" / "part.arrow", ["id"], [{"id": 7}]), (tmp_path, ["id", "year"], [{"id": 7, "year": 2023}, {"id": 7, "year": 2024}])):
        before = bytes_read(server)
        found = server.ok("scan_object_storage", {"uri": str(uri), "format": "ipc", "columns": columns, "filter": {"id": 7}})
        assert sorted(fetch(found).to_pylist(), key=str) == rows
        took = bytes_read(server) - before
        assert took < 4 << 20, f"{took >> 20} MiB were read for a column of 160 kB"


def test_a_full_server_reads_side_by_side(start, s3, watch, tmp_path):
    """A server that has run for a while is full of handles, and little of its memory is free. It reads ahead all the same."""
    for n in range(12):
        pa.parquet.write_table(pa.table({"n": pa.repeat(n, 50_000)}), f"lake/full/{n:02}.parquet", filesystem=s3.files)  # 400 kB in memory
    pa.parquet.write_table(pa.table({"n": pa.array(range(1_100_000), pa.int64())}), tmp_path / "held.parquet")
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 30_000_000)
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    for _ in range(4):
        server.ok("scan_object_storage", {"uri": str(tmp_path / "held.parquet"), "maxRows": 1_100_000, "previewRows": 0}, meta=offer)
    requests = watch("full", together=8, patience=20, rows=True)
    assert server.ok("scan_object_storage", {"uri": s3("full"), "previewRows": 0})["structuredContent"]["rowCount"] == 600_000
    assert requests.most >= 8, f"the rows of at most {requests.most} files were being read at once"


def test_small_files_are_read_side_by_side_from_a_store(start, s3, watch):
    """A request to a store is mostly waiting, so many small files are waited for at once. Not where a few files have the rows that are wanted, though, and not where files are large, on the store or in memory."""
    def write(folder, count, columns):
        for n in range(count):
            pa.parquet.write_table(pa.table(columns(n)), f"lake/{folder}/{n:02}.parquet", filesystem=s3.files)

    write("small", 48, lambda n: {"n": [n] * 100})
    write("few", 12, lambda n: {"n": [n] * 100})
    write("large", 12, lambda n: {"noise": pa.FixedSizeBinaryArray.from_buffers(pa.binary(300), 1024, [None, pa.py_buffer(os.urandom(300 * 1024))])})
    write("dense", 12, lambda n: {"n": pa.repeat(n, 50_000)})  # 1 kB on the store, and 400 kB in memory

    requests = watch("small", together=16, patience=20)
    found = start().ok("scan_object_storage", {"uri": s3("small"), "previewRows": 0})
    assert requests.most >= 16, f"at most {requests.most} files were being read at once"
    assert fetch(found)["n"].to_pylist() == [n for n in range(48) for _ in range(100)]  # in the order of the files, whichever arrived first
    requests = watch("small", together=16, patience=20, rows=True)
    assert start().ok("scan_object_storage", {"uri": s3("small"), "previewRows": 0})["structuredContent"]["rowCount"] == 4800
    assert requests.most >= 16, f"the rows of at most {requests.most} files were being read at once"

    # To ask what columns there are is nothing but waiting, also where only a few rows are wanted.
    requests = watch("small", together=16, patience=20)
    assert start().ok("scan_object_storage", {"uri": s3("small"), "maxRows": 5})["structuredContent"]["rowCount"] == 5
    assert requests.most >= 16, f"at most {requests.most} files were being asked for their columns at once"

    for folder, limit, rows in (("few", 1 << 30, 5), ("large", 1 << 20, 5_000_000), ("dense", 1 << 20, 5_000_000)):
        requests = watch(folder, together=5, patience=0.5, rows=True)
        found = start("--max-result-bytes", limit).ok("scan_object_storage", {"uri": s3(folder), "maxRows": rows, "previewRows": 0})
        assert found["structuredContent"]["truncated"] is True
        assert requests.most <= 4, f"{requests.most} files of '{folder}' were being read at once"


def test_a_cancelled_scan_asks_for_no_more_files(server, s3, watch):
    """The requests that are on their way come back. No others are sent, and nobody is sent an answer."""
    for n in range(64):
        pa.parquet.write_table(pa.table({"n": [n] * 100}), f"lake/stopped/{n:02}.parquet", filesystem=s3.files)
    requests = watch("stopped", together=1000, patience=60)  # held until they are let go below
    call = server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": s3("stopped")}})
    until(lambda: len(set(requests.paths)) >= 8)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
    server.silent()
    with requests.changed:
        requests.together = 0
        requests.changed.notify_all()
    until(lambda: not requests.now)
    server.silent()
    assert len(set(requests.paths)) < 64 and server.result("ping", modern=False) == {}


def test_the_bytes_of_a_file_count_against_the_limit(start, tmp_path, s3):
    """What is read from a file is in memory before anything is decoded from it. A record batch that is too large for the server is refused before it is read. A row group is read in parts, and may have any size."""
    noise = pa.table({"noise": pa.FixedSizeBinaryArray.from_buffers(pa.binary(1024), 64 << 10, [None, pa.py_buffer(os.urandom(64 << 20))])})
    for folder, files in ((str(tmp_path), None), ("lake/raw", s3.files)):
        pa.parquet.write_table(noise, f"{folder}/one.parquet", filesystem=files, compression="none", use_dictionary=False)
        with files.open_output_stream(f"{folder}/one.arrow") if files else open(f"{folder}/one.arrow", "wb") as sink, pa.ipc.new_file(sink, noise.schema) as writer:
            writer.write_table(noise)
    for name in ("one.parquet", "one.arrow"):
        for uri in (str(tmp_path / name), f"file://{tmp_path / name}", s3(f"raw/{name}")):
            server = start("--max-result-bytes", 8 << 20, "--max-held-bytes", 8 << 20)
            server.result("server/discover")
            before = peak_memory(server)
            if name == "one.arrow":
                said = server.refused("scan_object_storage", {"uri": uri})
                assert said.startswith("Reading this would take more memory than the server allows (16.8 MB for all that it holds and reads at one time; 67.") and "fewer rows may not help" in said, (uri, said)
            else:
                few = server.ok("scan_object_storage", {"uri": uri, "maxRows": 10})
                assert fetch(few)["noise"].to_pylist() == noise["noise"].slice(0, 10).to_pylist(), uri
                before = before and peak_memory(server)  # with the module for the store loaded
                cut = server.ok("scan_object_storage", {"uri": uri, "previewRows": 0})["structuredContent"]
                assert (cut["rowCount"], cut["byteSize"], cut["truncated"]) == (8 << 10, 8 << 20, True), uri
            if before is not None:
                grew = peak_memory(server) - before
                assert grew < 32 << 20, f"{uri}: {grew >> 20} MiB were used for 64 MiB"


def test_a_column_that_is_not_needed_is_not_read(start, tmp_path):
    """An Arrow file with an id and an embedding: to find an id, the embeddings stay where they are, however large they are."""
    embeddings = pa.FixedSizeBinaryArray.from_buffers(pa.binary(1024), 20_000, [None, pa.py_buffer(bytes(20_000 << 10))])
    table = pa.table({"id": pa.array(range(20_000), pa.int64()), "embedding": embeddings})
    with pa.ipc.new_file(tmp_path / "t.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start("--max-result-bytes", 4 << 20, "--max-held-bytes", 4 << 20)
    uri = str(tmp_path / "t.arrow")
    assert "more memory than the server allows" in server.refused("scan_object_storage", {"uri": uri, "filter": {"id": 7}})
    assert server.ok("scan_object_storage", {"uri": uri, "columns": ["id"]})["structuredContent"]["rowCount"] == 20_000
    assert rows_of(server.ok("scan_object_storage", {"uri": uri, "columns": ["id"], "filter": {"id": 7}})) == [{"id": 7}]


def test_only_the_names_of_directories_are_wanted(start, tmp_path):
    """Then the rows are counted, and what is in the files stays there."""
    for year in (2023, 2024):
        (tmp_path / f"year={year}").mkdir()
        table = pa.table({"text": pa.array(["x" * 1000] * 8000), "n": pa.array([1] * 8000, pa.int8())})
        with pa.ipc.new_file(tmp_path / f"year={year}" / "t.arrow", table.schema) as writer:
            writer.write_table(table)
    server = start("--max-result-bytes", 2 << 20, "--max-held-bytes", 2 << 20)
    found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path), "format": "ipc", "columns": ["year"]}))
    assert found["year"].to_pylist() == [2023] * 8000 + [2024] * 8000


def test_parquet_says_what_a_uuid_is(server, tmp_path):
    """A file that Arrow did not write says it in Parquet's own words. The columns are UUID and JSON all the same, and not bytes and text."""
    duckdb = pytest.importorskip("duckdb")
    path = tmp_path / "ids.parquet"
    duckdb.sql(f"""copy (select '0189a3c4-0000-7000-8000-000000000001'::uuid as id, '{{"a": 1}}'::json as doc) to '{path}' (format parquet)""")
    want = pa.parquet.read_table(path)
    assert [str(kind) for kind in want.schema.types] == ["extension<arrow.uuid>", "extension<arrow.json>"]
    found = server.ok("scan_object_storage", {"uri": str(path)})
    assert fetch(found).equals(want) and rows_of(found) == [{"id": "0189a3c4-0000-7000-8000-000000000001", "doc": '{"a": 1}'}]


def test_runs_inside_other_columns(server, tmp_path):
    """Rows stored as runs, inside a list or a struct: with a record batch that has no rows, and beside a file that has no such column."""
    runs = pa.RunEndEncodedArray.from_arrays(pa.array([1, 4], pa.int32()), pa.array([7, -1]))
    columns = {"l": pa.ListArray.from_arrays(pa.array([0, 1, 1, 3, 4], pa.int32()), runs), "s": pa.StructArray.from_arrays([runs], ["a"]), "r": runs}
    for name, column in columns.items():
        (tmp_path / name).mkdir()
        schema = pa.schema([(name, column.type)])
        with pa.ipc.new_file(tmp_path / name / "a.arrow", schema) as writer:
            for part in (column, column.slice(0, 0), column.slice(1, 2)):
                writer.write_batch(pa.RecordBatch.from_arrays([part], schema=schema))
        with pa.ipc.new_file(tmp_path / name / "b.arrow", pa.schema([("id", pa.int64())])) as writer:
            writer.write_table(pa.table({"id": [5, 6]}))
        plain = pa.array(column.to_pylist() + column.slice(1, 2).to_pylist())
        assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / name / "a.arrow")}))[name].to_pylist() == plain.to_pylist(), name
        both = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / name), "format": "ipc"}))
        assert both[name].to_pylist() == plain.to_pylist() + [None, None] and both["id"].to_pylist() == [None] * 6 + [5, 6], name


def test_a_parquet_file_without_rows(server, tmp_path):
    """A row group can have no rows. Nothing is read of it, whatever its columns are: Arrow ends the process over some."""
    places = pa.ExtensionArray.from_storage(pa.opaque(pa.binary(), "geometry", "postgis"), pa.array([b"\x01", b"\x02"]))
    coded = pa.DictionaryArray.from_arrays(pa.array([1, None, 0, 1], pa.int8()), places)
    pa.parquet.write_table(pa.table({"g": coded, "n": [1, 2, 3, 4]}).slice(0, 0), tmp_path / "none.parquet")
    assert pa.parquet.ParquetFile(tmp_path / "none.parquet").metadata.num_row_groups == 1
    found = server.ok("scan_object_storage", {"uri": str(tmp_path / "none.parquet")})["structuredContent"]
    assert found["rowCount"] == 0 and [column["name"] for column in found["columns"]] == ["g", "n"]
    assert server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as alive"})


def test_a_csv_row_of_more_than_a_megabyte(server, tmp_path, need):
    """It cannot be read here. The answer says so, and how to read the file, and not what option of Arrow to set."""
    need("duckdb")
    (tmp_path / "long.csv").write_text("id,text\n1," + "x" * (5 << 19) + "\n2,short\n")
    said = server.refused("scan_object_storage", {"uri": str(tmp_path / "long.csv")})
    assert "A row of long.csv is longer than the megabyte" in said and "block size" not in said, said
    read = server.ok("query_database", {"uri": "duckdb://", "sql": said[said.index("select * from read_csv"):].replace("select *", "select id, length(text) as n")})
    assert rows_of(read) == [{"id": 1, "n": 5 << 19}, {"id": 2, "n": 5}]


def test_a_scan_that_runs_out_of_memory_is_not_cut_there(start, tmp_path):
    """The record batch fits, and a copy of its first 10 MB does not fit beside it. To return what was copied up to then, as if it ended at a limit, would be wrong."""
    table = pa.table({"n": pa.array(range(1_500_000), pa.int64())})  # 12 MB
    with pa.ipc.new_file(tmp_path / "one.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000)
    assert "more memory than the server allows (20.0 MB" in server.refused("scan_object_storage", {"uri": str(tmp_path / "one.arrow")})
    found = server.ok("scan_object_storage", {"uri": str(tmp_path / "one.arrow"), "maxRows": 500_000})
    assert found["structuredContent"]["rowCount"] == 500_000 and "cut at maxRows=500000" in text_of(found)


def test_a_small_file_can_take_much_memory(start, tmp_path):
    """Compressed, a text of 60 MB is a few kilobytes. It is counted when it is decoded, and refused."""
    for kind in ("parquet", "ipc"):
        texts = pa.table({"text": ["-" * (60 << 20)]})
        if kind == "parquet":
            pa.parquet.write_table(texts, tmp_path / kind, compression="zstd", use_dictionary=False)
        else:
            with pa.ipc.new_file(tmp_path / kind, texts.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
                writer.write_table(texts)
        assert os.path.getsize(tmp_path / kind) < 1 << 16
        server = start("--max-result-bytes", 1 << 20, "--max-held-bytes", 1 << 20)
        server.result("server/discover")
        before = peak_memory(server)
        assert "more memory than the server allows (2.1 MB" in server.refused("scan_object_storage", {"uri": str(tmp_path / kind), "format": kind, "maxRows": 1})
        if before is not None:
            assert peak_memory(server) - before < 32 << 20, kind


def test_a_scan_takes_little_memory_beside_its_result(start, tmp_path):
    """However large the row groups are, and however many files there are. It works every time, and ends at the same row."""
    (tmp_path / "large").mkdir()
    for n in range(4):
        table = pa.table({"n": pa.array(range(n * 500_000, (n + 1) * 500_000)), "noise": pa.FixedSizeBinaryArray.from_buffers(pa.binary(16), 500_000, [None, pa.py_buffer(os.urandom(8_000_000))])})
        pa.parquet.write_table(table, tmp_path / "large" / f"{n}.parquet", compression="none", use_dictionary=False)  # 12 MB in one row group
    server = start("--max-result-bytes", 8_000_000, "--max-held-bytes", 8_000_000)
    whole = [server.ok("scan_object_storage", {"uri": str(tmp_path / "large"), "previewRows": 0}) for _ in range(5)]
    assert len({result["structuredContent"]["rowCount"] for result in whole}) == 1 and whole[0]["structuredContent"]["byteSize"] > 7_900_000
    assert "cut at this server's limit of 8.0 MB" in text_of(whole[0])
    for _ in range(5):
        assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "large"), "maxRows": 10}))["n"].to_pylist() == list(range(10))
        assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "large"), "filter": {"n": [3, 1_999_999]}}))["n"].to_pylist() == [3, 1_999_999]


def test_files_that_are_not_what_they_say(server, tmp_path):
    """A file is somebody else's bytes. What is not valid Arrow is refused whole, and the server goes on."""
    good = pa.table({"id": pa.array(range(1000), pa.int64()), "name": [f"row {i}" for i in range(1000)]})
    pa.parquet.write_table(good, tmp_path / "good.parquet")
    whole = (tmp_path / "good.parquet").read_bytes()

    (tmp_path / "noise.parquet").write_bytes(b"PAR1" + bytes(range(256)) * 8 + b"PAR1")
    (tmp_path / "cut.parquet").write_bytes(whole[: len(whole) // 2])
    (tmp_path / "empty.parquet").write_bytes(b"")
    scrambled = bytearray(whole)
    scrambled[len(whole) // 3: len(whole) // 3 + 64] = bytes(64)
    (tmp_path / "scrambled.parquet").write_bytes(bytes(scrambled))
    # Text that is not UTF-8, in a column that says it is: Parquet does not check, so the reader must.
    pa.parquet.write_table(pa.Table.from_arrays([bad_strings()], ["name"]), tmp_path / "text.parquet")
    with pa.ipc.new_file(tmp_path / "text.arrow", pa.schema([("name", pa.string())])) as writer:
        writer.write_batch(pa.RecordBatch.from_arrays([bad_strings()], ["name"]))
    # Offsets that point outside the data.
    offsets = pa.StringArray.from_buffers(3, pa.py_buffer(pa.array([0, 2, 9000, 4], pa.int32()).buffers()[1].to_pybytes()), pa.py_buffer(b"abcd"))
    with pa.ipc.new_file(tmp_path / "offsets.arrow", pa.schema([("name", pa.string())])) as writer:
        writer.write_batch(pa.RecordBatch.from_arrays([offsets], ["name"]))
    with pa.ipc.new_file(tmp_path / "good.arrow", good.schema) as writer:
        writer.write_table(good)
    arrow = (tmp_path / "good.arrow").read_bytes()
    (tmp_path / "cut.arrow").write_bytes(arrow[: len(arrow) // 2])
    (tmp_path / "ragged.csv").write_text("a,b\n1,2\n3\n4,5,6\n")

    for name, says in [("noise.parquet", ""), ("cut.parquet", ""), ("empty.parquet", ""), ("text.parquet", "not valid Arrow"), ("text.arrow", "not valid Arrow"),
                       ("offsets.arrow", "not valid Arrow"), ("cut.arrow", ""), ("ragged.csv", "")]:
        said = server.refused("scan_object_storage", {"uri": str(tmp_path / name)})
        assert says in said, (name, said)
    damaged = server.tool("scan_object_storage", {"uri": str(tmp_path / "scrambled.parquet")})  # refused, or read as different rows: never a crash
    assert damaged.get("isError") or damaged["structuredContent"]["rowCount"] == 1000
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "good.parquet")})).equals(good)
    assert server.process.poll() is None


def test_nothing_is_open_that_nobody_listed(tmp_path, monkeypatch):
    """Started without --allow, the server has databases in memory and nothing else. There SQL cannot open a file either."""
    (tmp_path / "secret.csv").write_text("key\nhunter2\n")
    there = sqlite3.connect(tmp_path / "there.db")
    there.execute("create table t (n)").execute("insert into t values (7)").connection.commit()
    monkeypatch.chdir(tmp_path)  # where a name without a directory would be made
    server = Raw(everything=False)  # as an operator starts it who has said nothing
    try:
        for uri in ("sqlite://", "sqlite://:memory:"):
            assert rows_of(server.ok("query_database", {"uri": uri, "sql": "select 42 as answer"})) == [{"answer": 42}]
        without = "started without a list of sources it may open, so it only opens databases in memory"
        for name, arguments in (("scan_object_storage", {"uri": str(tmp_path / "secret.csv")}), ("scan_object_storage", {"uri": "s3://bucket/key.parquet"}),
                                ("query_database", {"uri": f"sqlite:///{tmp_path}/there.db", "sql": "select 1"}), ("query_database", {"uri": f"duckdb://{tmp_path}/new.duckdb", "sql": "select 1"}),
                                ("query_database", {"uri": "postgresql://127.0.0.1:1/db", "sql": "select 1"}), ("query_database", {"uri": "profile://anything", "sql": "select 1"})):
            assert without in server.refused(name, arguments), arguments
        # Nor under a name that has "memory" in it and is a file all the same, or that SQLite reads in a way of its own.
        for name in (f"file:{tmp_path}/there.db?notmode=memory", f"file:{tmp_path}/there.db?x=mode=memory", f"file:{tmp_path}/there.db#mode=memory", "file::memory:tail",
                     f"file:{tmp_path}/there.db?mode=memory", "file::memory:?cache=shared", f"/{tmp_path}/there.db?mode=ro", ":memory:?cache=shared"):
            assert without in server.refused("query_database", {"uri": f"sqlite://{name}", "sql": "select n from t"}), name
            assert without in server.refused("query_database", {"uri": f"sqlite://{name}", "sql": "update t set n = 8"}), name
        assert without in server.refused("query_database", {"uri": "duckdb://?access_mode=read_only", "sql": "select 1"})
        assert sorted(os.listdir(tmp_path)) == ["secret.csv", "there.db"] and there.execute("select n from t").fetchall() == [(7,)]
        assert "may open another file" in server.refused("query_database", {"uri": "sqlite://", "sql": f"attach '{tmp_path}/there.db' as there"})
        held = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as n"})["structuredContent"]["handleId"]
        assert without in server.refused("ingest_arrow_handle", {"handleId": held, "uri": f"sqlite:///{tmp_path}/there.db", "table": "copied"})
        assert server.ok("export_handle_jsonld", {"handleId": held})
    finally:
        server.stop()
    # With '*' everything is, also beside other entries.
    for entries in (["*"], [f"{tmp_path}/nowhere/", "*"]):
        wide = Raw(*(part for entry in entries for part in ("--allow", entry)))
        try:
            assert fetch(wide.ok("scan_object_storage", {"uri": str(tmp_path / "secret.csv")})).to_pylist() == [{"key": "hunter2"}]
            assert rows_of(wide.ok("query_database", {"uri": f"sqlite://file:{tmp_path}/there.db?notmode=memory", "sql": "select n from t"})) == [{"n": 7}]
        finally:
            wide.stop()


def test_duckdb_in_memory_reads_no_file_that_nobody_listed(tmp_path, need):
    """DuckDB reads files from SQL. Without --allow it has its databases in memory, and no file."""
    need("duckdb")
    (tmp_path / "secret.csv").write_text("key\nhunter2\n")
    server = Raw(everything=False)
    try:
        for uri in ("duckdb://", "duckdb://:memory:"):
            assert rows_of(server.ok("query_database", {"uri": uri, "sql": "select 42 as answer"})) == [{"answer": 42}]
            assert "hunter2" not in server.refused("query_database", {"uri": uri, "sql": f"select * from read_csv('{tmp_path}/secret.csv')"})
            assert "Permission" in server.refused("query_database", {"uri": uri, "sql": f"copy (select 1) to '{tmp_path}/out.csv'"})
        assert sorted(os.listdir(tmp_path)) == ["secret.csv"]
    finally:
        server.stop()
    wide = Raw()
    try:
        assert rows_of(wide.ok("query_database", {"uri": "duckdb://", "sql": f"select * from read_csv('{tmp_path}/secret.csv')"})) == [{"key": "hunter2"}]
    finally:
        wide.stop()


def test_a_listed_source_as_an_operator_writes_it(start, tmp_path, monkeypatch, need):
    """A path from where the server is started, and a database with a parameter that stays in it."""
    need("duckdb")
    (tmp_path / "in" / "sub").mkdir(parents=True)
    (tmp_path / "out").mkdir()
    for place in ("in/a.parquet", "in/sub/b.parquet", "out/o.parquet"):
        pa.parquet.write_table(pa.table({"n": [1]}), tmp_path / place)
    duck = f"duckdb://{tmp_path}/in/x.duckdb"
    monkeypatch.chdir(tmp_path)
    for entry in ("in/", "./in/", "./in/./"):
        server = start("--allow", entry, "--allow", duck)
        for inside in ("in/a.parquet", "in/sub/b.parquet"):
            assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / inside)})).num_rows == 1, (entry, inside)
        assert "not one of them" in server.refused("scan_object_storage", {"uri": str(tmp_path / "out/o.parquet")}), entry
        server.ok("query_database", {"uri": duck, "sql": "create table if not exists t as select 1 as n"})
        assert rows_of(server.ok("query_database", {"uri": duck + "?access_mode=read_only", "sql": "select n from t"})) == [{"n": 1}]
        assert "not one of them" in server.refused("query_database", {"uri": duck + "?temp_directory=/tmp", "sql": "select 1"})
    # Without "/" at its end an entry is one place, also where "." is what ends it.
    for entry in (".", "in", "./in/sub/."):
        server = start("--allow", entry)
        for inside in ("in/a.parquet", "in/sub/b.parquet"):
            assert "not one of them" in server.refused("scan_object_storage", {"uri": str(tmp_path / inside)}), (entry, inside)
    server = start("--allow", "./in/a.parquet")
    assert fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / "in/a.parquet")})).num_rows == 1
    assert "not one of them" in server.refused("scan_object_storage", {"uri": str(tmp_path / "in/sub/b.parquet")})
    assert fetch(start("--allow", "./").ok("scan_object_storage", {"uri": str(tmp_path / "in/sub/b.parquet")})).num_rows == 1  # as it says

    def refused_at_start(entry, cwd) -> str:
        failed = subprocess.run([str(BINARY), "--allow", entry], cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
        assert failed.returncode == 2, (entry, failed.stderr)
        return failed.stderr

    # ".." is taken out of a path as written, and the file system takes it out of where a link leads: "link/../a.parquet"
    # would be the file beside the link here, and the one beside what the link points to there. So it is not accepted.
    os.symlink(tmp_path / "in" / "sub", tmp_path / "link")
    for entry in ("link/../a.parquet", "in/sub/..", "in/sub/../", "..", "../"):
        assert f"--allow {entry} has '..' in it" in refused_at_start(entry, tmp_path)
    assert "--allow . is the root of the file system from here" in refused_at_start(".", "/")  # which is everything, and nobody has said so


def test_an_exact_directory_does_not_allow_its_files(start, tmp_path, monkeypatch):
    (tmp_path / "nested").mkdir()
    pa.parquet.write_table(pa.table({"n": [1]}), tmp_path / "nested" / "one.parquet")
    monkeypatch.chdir(tmp_path)
    for entry in (".", str(tmp_path), f"file://{tmp_path}"):
        server = start("--allow", entry)
        for uri in (str(tmp_path), f"{tmp_path}/", f"file://{tmp_path}"):
            assert "scanning this directory needs a recursive grant" in server.refused("scan_object_storage", {"uri": uri}), (entry, uri)
    assert fetch(start("--allow", "./").ok("scan_object_storage", {"uri": str(tmp_path)})).num_rows == 1
    assert fetch(start("--allow", "./nested/one.parquet").ok("scan_object_storage", {"uri": str(tmp_path / "nested" / "one.parquet")})).num_rows == 1
    odd = tmp_path / "v1..v2"
    odd.mkdir()
    pa.parquet.write_table(pa.table({"n": [2]}), odd / "one.parquet")
    assert fetch(start("--allow", f"{odd}/").ok("scan_object_storage", {"uri": f"{odd}/"})).num_rows == 1


def test_only_listed_sources(start, tmp_path):
    """With --allow, the server opens what the operator listed and nothing else, whatever a prompt says."""
    inside, outside = tmp_path / "inside", tmp_path / "outside"
    for folder in (inside, outside):
        folder.mkdir()
        pa.parquet.write_table(SALES, folder / "one.parquet")
    (tmp_path / "inside-too").mkdir()
    pa.parquet.write_table(SALES, tmp_path / "inside-too" / "one.parquet")
    server = start("--allow", f"{inside}/", "--allow", "sqlite://:memory:", "--allow", f"file://{outside}/one.parquet")

    assert fetch(server.ok("scan_object_storage", {"uri": f"{inside}/one.parquet"})).equals(SALES)
    assert fetch(server.ok("scan_object_storage", {"uri": f"file://{outside}/one.parquet"})).equals(SALES)  # exactly what was listed
    assert server.ok("query_database", {"uri": "sqlite://:memory:", "sql": "select 1 as one"})["structuredContent"]["rowCount"] == 1
    # A listed place is listed however it is written: as a path or a URI, with "/" at its end or without.
    for same in (str(inside), f"file://{inside}", f"file://{inside}/", f"file://{inside}/one.parquet", f"{outside}/one.parquet"):
        assert fetch(server.ok("scan_object_storage", {"uri": same})).equals(SALES), same
    for elsewhere in (str(outside), f"{outside}/two.parquet", f"{tmp_path}/inside-too/one.parquet", f"{tmp_path}/inside-too", f"{inside}/../outside/one.parquet", f"{inside}/%2e%2e/outside/one.parquet",
                      f"file://{outside}/one.parquet?x=1", "/etc/passwd", str(tmp_path), "s3://bucket/key.parquet"):
        assert "sources" in server.refused("scan_object_storage", {"uri": elsewhere}), elsewhere
    for elsewhere in (f"sqlite:///{tmp_path}/x.db", "sqlite://", "duckdb://", "postgresql://u:hunter2@db.example/x", "profile://warehouse"):
        said = server.refused("query_database", {"uri": elsewhere, "sql": "select 1"})
        assert "sources" in said and "hunter2" not in said, elsewhere
    assert not (tmp_path / "x.db").exists()

    # A source that ends in '/' or ':' stands for everything under it.
    wide = start("--allow", "sqlite://", "--allow", "profile:")
    assert wide.ok("query_database", {"uri": f"sqlite:///{tmp_path}/y.db", "sql": "select 1 as one"})["structuredContent"]["rowCount"] == 1
    assert "There is no profile of that name" in wide.refused("query_database", {"uri": "profile://warehouse", "sql": "select 1"})  # allowed, and looked for
    assert "sources" in wide.refused("query_database", {"uri": "duckdb://", "sql": "select 1"})

    # An entry without anything in it is a mistake, as a variable that is not set makes it. It must not open everything.
    for entries in ([""], ["", f"{inside}/"]):
        failed = subprocess.run([str(BINARY), *(part for entry in entries for part in ("--allow", entry))], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
        assert failed.returncode == 2 and "--allow needs a source" in failed.stderr, entries


def test_a_bucket_is_listed_with_or_without_its_slash(start, s3):
    """The address of a store like S3 is for whoever starts the server to say, and then the URIs need no parameter for it."""
    pa.parquet.write_table(SALES, "lake/listed/one.parquet", filesystem=s3.files)
    address = s3("").split("endpoint_override=")[1].split("&")[0]
    server = start("--allow", "s3://lake/listed/", env={"AWS_ENDPOINT_URL": f"http://{address}", "AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY": "sekret-key-value"})
    for uri in ("s3://lake/listed", "s3://lake/listed/", "s3://lake/listed?region=us-east-1", "s3://lake/listed/one.parquet?region=us-east-1"):
        assert fetch(server.ok("scan_object_storage", {"uri": uri})).equals(SALES), uri
    for elsewhere in ("s3://lake", "s3://lake/", "s3://lake/listed-too/one.parquet", s3("listed/one.parquet")):
        assert "sources" in server.refused("scan_object_storage", {"uri": elsewhere}), elsewhere
    exact = start("--allow", "s3://lake/listed", env={"AWS_ENDPOINT_URL": f"http://{address}", "AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY": "sekret-key-value"})
    assert "scanning this directory needs a recursive grant" in exact.refused("scan_object_storage", {"uri": "s3://lake/listed"})


def test_a_list_of_sources_is_not_left_by_other_ways(start, tmp_path, need):
    """A parameter can name another server, a link another file, and SQL can open files of its own."""
    need("duckdb", "sqlite")
    duckdb = pytest.importorskip("duckdb")
    inside, outside = tmp_path / "inside", tmp_path / "outside"
    for folder in (inside, outside):
        folder.mkdir()
        pa.parquet.write_table(SALES, folder / "one.parquet")
        with duckdb.connect(str(folder / "own.duckdb")) as connection:
            connection.execute("create table t as select 1 as a")
    os.symlink(outside / "one.parquet", inside / "link.parquet")
    os.symlink(outside, inside / "more")
    os.symlink(inside / "one.parquet", inside / "same.parquet")
    db = f"postgresql://u:pw@127.0.0.1:1/"
    server = start("--allow", f"{inside}/", "--allow", f"duckdb://{inside}/", "--allow", f"sqlite://{inside}/", "--allow", "s3://reports/", "--allow", db, "--allow", "abfss://lake@acct.dfs.core.windows.net/",
                   "--allow", "s3://exact/one.parquet?endpoint_override=127.0.0.1:1&scheme=http")

    for parameter in ("endpoint_override=127.0.0.1:1", "scheme=http", "ENDPOINT_OVERRIDE=x", "%65ndpoint_override=x", "region=x&endpoint_override=y", "unheard_of=1", "region=a%23&host=b"):
        said = server.refused("scan_object_storage", {"uri": f"s3://reports/q.parquet?{parameter}"})
        assert "in the URI could lead to another one" in said, parameter
    for parameter in ("blob_storage_authority=127.0.0.1:1", "dfs_storage_authority=127.0.0.1:1", "enable_tls=false"):
        assert "could lead to another one" in server.refused("scan_object_storage", {"uri": f"abfss://lake@acct.dfs.core.windows.net/q.parquet?{parameter}"}), parameter
    # What Azure is told about who is asking names no server: it is the parameter after those that is refused.
    for signs_in in ("sv=2024-08-04&ss=b&srt=co&sp=rl&se=2027-01-01T00:00:00Z&spr=https&sig=abc%2Bdef%3D", "credential_kind=environment", "tenant_id=t&client_id=c&client_secret=s3cret"):
        said = server.refused("scan_object_storage", {"uri": f"abfss://lake@acct.dfs.core.windows.net/q.parquet?{signs_in}&dfs_storage_authority=127.0.0.1:1"})
        assert "'dfs_storage_authority' in the URI could lead" in said, said
        assert "in the URI could lead to another one" in server.refused("scan_object_storage", {"uri": f"s3://reports/q.parquet?{signs_in}"})  # it means nothing to other stores
    assert "'sslmode' in the URI could make the connection less secure" in server.refused("query_database", {"uri": f"{db}x?sslmode=disable", "sql": "select 1"})
    for parameter in ("host=other", "hostaddr=10.0.0.1", "port=2", "service=other", "application_name=a#&host=other", "options=-csearch_path=x"):
        assert "could lead to another one" in server.refused("query_database", {"uri": f"{db}x?{parameter}", "sql": "select 1"}), parameter
        assert "could lead to another one" in server.refused("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": f"{db}x?{parameter}", "table": "t"}), parameter
    assert "sources" not in server.refused("query_database", {"uri": f"{db}x?application_name=probe&connect_timeout=2", "sql": "select 1"})  # it tried to connect
    assert "sources" not in server.refused("scan_object_storage", {"uri": "s3://exact/one.parquet?endpoint_override=127.0.0.1:1&scheme=http"})  # as the operator wrote it
    # Who is asking may be said of a single listed place as well, and nothing else may.
    one = start("--allow", "abfss://one@acct.invalid/exact.parquet")
    assert "sources" not in one.refused("scan_object_storage", {"uri": "abfss://one@acct.invalid/exact.parquet?sv=2024-08-04&sp=r&sig=abc"})  # it tried to connect
    for other in ("exact.parquet?dfs_storage_authority=127.0.0.1:1", "exact.parquet?sig=abc&enable_tls=false", "other.parquet?sig=abc"):
        assert "not one of them" in one.refused("scan_object_storage", {"uri": f"abfss://one@acct.invalid/{other}"}), other

    assert server.ok("scan_object_storage", {"uri": f"{inside}/same.parquet"})["structuredContent"]["rowCount"] == SALES.num_rows
    for path in ("link.parquet", "more/one.parquet"):
        assert "a link on this path leads out of them" in server.refused("scan_object_storage", {"uri": f"{inside}/{path}"}), path
    # What follows a "#" in a URI is no part of the path: the link is followed all the same. In a path it is a letter like any other.
    assert "a link on this path leads out of them" in server.refused("scan_object_storage", {"uri": f"file://{inside}/link.parquet#part"})
    assert "nothing at that location" in server.refused("scan_object_storage", {"uri": f"{inside}/link.parquet#part"})
    # The directory itself has such links in it. One that stays inside does no harm, nor does one in a place that is skipped.
    assert "a link in this directory that leads out of them" in server.refused("scan_object_storage", {"uri": f"{inside}/"})
    os.makedirs(inside / "plain" / ".cache")
    os.symlink(inside / "one.parquet", inside / "plain" / "again.parquet")
    os.symlink(outside / "one.parquet", inside / "plain" / ".cache" / "link.parquet")
    assert server.ok("scan_object_storage", {"uri": f"{inside}/plain"})["structuredContent"]["rowCount"] == SALES.num_rows
    # Where every file is allowed, a link in a directory does not matter.
    os.mkdir(tmp_path / "linked")
    os.symlink(outside / "one.parquet", tmp_path / "linked" / "link.parquet")
    for everything in ("file://", "file:", "file:///", "/"):
        wide = start("--allow", everything)
        for uri in (f"file://{tmp_path}/linked", f"{tmp_path}/linked"):
            assert wide.ok("scan_object_storage", {"uri": uri})["structuredContent"]["rowCount"] == SALES.num_rows, (everything, uri)
        assert "sources" in wide.refused("query_database", {"uri": f"duckdb://{tmp_path}/own.duckdb", "sql": "select 1"})
    assert "a link on this path" in server.refused("query_database", {"uri": f"duckdb://{inside}/more/own.duckdb", "sql": "select * from t"})
    assert "a link on this path" in server.refused("query_database", {"uri": f"sqlite://{inside}/more/new.db", "sql": "create table t (a)"})

    own = {"uri": f"duckdb://{inside}/own.duckdb"}
    server.ok("query_database", {**own, "sql": "create table u as select * from t"})
    held = server.ok("scan_object_storage", {"uri": f"{inside}/one.parquet"})["structuredContent"]["handleId"]
    assert server.ok("ingest_arrow_handle", {**own, "handleId": held, "table": "sales"})["structuredContent"]["rowsWritten"] == SALES.num_rows
    # Each entry stands for itself: what a narrow one does not allow, a wider one still may.
    both = start("--allow", f"{inside}/", "--allow", f"{tmp_path}/", "--allow", db, "--allow", "postgresql:")
    assert both.ok("scan_object_storage", {"uri": f"{inside}/link.parquet"}) and "sources" not in both.refused("query_database", {"uri": f"{db}x?port=2", "sql": "select 1"})
    for sql in (f"select * from read_parquet('{outside}/one.parquet')", f"attach '{outside}/own.duckdb' as o", f"copy t to '{outside}/made.csv'", "set enable_external_access = true"):
        assert server.refused("query_database", {**own, "sql": sql}), sql
    # SQLite skips a byte order mark. What begins with a word that is not known may do anything.
    for sql in (f"attach '{outside}/x.db' as o", f"/* */ vacuum into '{outside}/copy.db'", f"\ufeffvacuum\ufeff into '{outside}/copy.db'", f"-- \n\ufeff;ATTACH '{outside}/x.db' as o", "frobnicate"):
        assert "this statement may open another file" in server.refused("query_database", {"uri": f"sqlite://{inside}/x.db", "sql": sql}), sql
    for sql in ("vacuum", "\ufeffselect 1", "pragma user_version", "with a as (select 1) select * from a", "create table if not exists kept (a)", "REPLACE into kept values (1)"):
        server.ok("query_database", {"uri": f"sqlite://{inside}/x.db", "sql": sql})
    assert sorted(path.name for path in outside.iterdir()) == ["one.parquet", "own.duckdb"]


def test_profiles(start, tmp_path, need, pg):
    """profile://name is a connection saved on the machine. What is secret in it comes from the environment, and stays out of every answer."""
    need("sqlite", "duckdb", "postgresql")
    profiles = tmp_path / "profiles"
    profiles.mkdir()
    (profiles / "notes.toml").write_text(f'profile_version = 1\ndriver = "sqlite"\n\n[Options]\nuri = "{tmp_path}/notes.db"\n')
    (profiles / "lake.toml").write_text('profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = "{{ env_var(LAKE_FILE) }}"\n')
    address = pg.uri.split("@")[1]
    (profiles / "warehouse.toml").write_text(f'profile_version = 1\ndriver = "postgresql"\n\n[Options]\nuri = "postgresql://test:{{{{ env_var(WAREHOUSE_PASSWORD) }}}}@{address}"\n')
    server = start(env={"ADBC_PROFILE_PATH": str(profiles), "LAKE_FILE": str(tmp_path / "lake.db"), "WAREHOUSE_PASSWORD": "s3cret-from-env"})

    server.ok("query_database", {"uri": "profile://notes", "sql": "create table t as select 7 as n"})
    assert server.ok("query_database", {"uri": "profile://notes", "sql": "select n from t"})["structuredContent"]["rowCount"] == 1
    assert (tmp_path / "notes.db").exists()
    server.ok("query_database", {"uri": "profile://lake", "sql": "create table t as select 42 as n"})
    assert (tmp_path / "lake.db").exists()  # the path came from the environment

    held = server.ok("query_database", {"uri": "profile://warehouse", "sql": "select 1 as one, current_user as who"})
    assert fetch(held).to_pylist() == [{"one": 1, "who": "test"}]
    assert held["structuredContent"]["prov:hadPrimarySource"] == "profile://warehouse"  # the source is the name, not what the name stands for
    written = server.ok("ingest_arrow_handle", {"handleId": held["structuredContent"]["handleId"], "uri": "profile://warehouse", "table": "from_profile", "mode": "replace"})
    assert pg("select one, who from from_profile").to_pylist() == [{"one": 1, "who": "test"}]
    failed = server.refused("query_database", {"uri": "profile://warehouse", "sql": "select * from no_such_table"})
    assert "42P01" in failed
    assert "s3cret-from-env" not in json.dumps([held, written, failed]) and "s3cret-from-env" not in server.stderr()

    assert "There is no profile of that name" in server.refused("query_database", {"uri": "profile://missing", "sql": "select 1"})
    (profiles / "other.toml").write_text('profile_version = 1\ndriver = "sqlite"\n\n[Options]\nuri = ":memory:"\n')
    for name in ("other.toml", "other.anything", "other/", "./other"):  # one name for a profile: what follows a dot would be ignored
        assert "letters, digits" in server.refused("query_database", {"uri": f"profile://{name}", "sql": "select 1"}), name


def test_a_driver_is_named_never_pointed_at(server, tmp_path):
    """The scheme picks a driver by name. Nothing in a call can make the server load a library by path."""
    for uri in (f"{tmp_path}/evil.so://x", "../evil://x", "./evil://x", "evil.so/..://x", "://x", "sqlite", "SELECT 1", ""):
        assert "scheme://" in server.refused("query_database", {"uri": uri, "sql": "select 1"}), uri
    for uri in ("profile://../../etc/passwd", "profile://.hidden", "profile://a/b", "profile://"):
        assert "profile" in server.refused("query_database", {"uri": uri, "sql": "select 1"}), uri
    said = server.refused("query_database", {"uri": "nosuchdriver://u:hunter2@host/db?password=tops3cret&token=abc123def", "sql": "select 1"})
    assert "nosuchdriver" in said and "hunter2" not in said and "tops3cret" not in said and "abc123def" not in said
    # There is no argument to pass a driver or an entrypoint in.
    for name, value in {"driver": f"{tmp_path}/evil.so", "entrypoint": "x", "options": {"driver": "evil"}}.items():
        assert f"has no argument '{name}'" in server.refused("query_database", {"uri": "sqlite://", "sql": "select 1 as one", name: value})
