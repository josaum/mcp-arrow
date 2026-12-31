"""query_database and scan_object_storage: each source answers the same way, and none of them can hurt the server."""

import datetime
import decimal
import json
import os
import threading
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv
import pyarrow.dataset
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import EXT, text_of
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
    started = time.monotonic()
    found = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{split.port}", "sql": "select * from big"})
    took = time.monotonic() - started
    table = fetch(found)
    assert split.executions == 1 and sorted(split.fetched) == list(range(6))
    assert took < 0.9, f"six parts of 0.2 s each took {took:.2f} s: they were not read together"
    assert table.num_rows == 6000 and table["i"].to_pylist() == list(range(6000))  # in the order of the parts, whichever arrived first

    cut = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{split.port}", "sql": "select * from big", "maxRows": 2500})
    assert cut["structuredContent"]["rowCount"] == 2500 and cut["structuredContent"]["truncated"] is True
    assert fetch(cut)["i"].to_pylist() == list(range(2500))

    whole = warehouse(1)
    assert fetch(server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{whole.port}", "sql": "select 1"})).num_rows == 1000 and whole.executions == 1
    nothing = warehouse(0)
    empty = server.ok("query_database", {"uri": f"flightsql://127.0.0.1:{nothing.port}", "sql": "select 1"})
    assert empty["structuredContent"]["rowCount"] == 0 and [column["name"] for column in empty["structuredContent"]["columns"]] == ["part", "i"]
    assert nothing.executions == 1  # a result with no parts is a result: the query is not run a second time another way


def peak_memory(server) -> int | None:
    """The most memory the server process has had in use at one time, in bytes. None for a sanitizer build, which keeps freed memory."""
    with open(f"/proc/{server.process.pid}/maps") as maps:
        if any(library in maps.read() for library in ("libasan", "libtsan")):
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


def test_a_result_holds_no_more_than_it_may(start, tmp_path, warehouse):
    """The batch that crosses the limit is cut, however large it is: a source decides how many rows it sends at once."""
    limit = 4 << 20
    server = start("--max-result-bytes", limit)

    table = pa.table({"id": pa.array(range(2_000_000), pa.int64())})  # 16 MB in one batch
    with pa.ipc.new_file(tmp_path / "one.arrow", table.schema) as writer:
        writer.write_table(table)
    scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / "one.arrow"), "format": "ipc"})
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
    """The requests a store gets for the files of one folder. They wait for each other until those for `together` files are there at once, or until `patience` seconds have shown that more do not come."""

    def __init__(self, folder: str, together: int = 0, patience: float = 0):
        self.folder, self.together, self.patience = folder, together, patience
        self.paths, self.now, self.most = [], [], 0
        self.changed = threading.Condition()

    def answer(self, path: str, respond):
        with self.changed:
            self.paths.append(path)
            self.now.append(path)
            self.most = max(self.most, len(set(self.now)))  # files, not requests: a client asks again when it has waited for long
            self.changed.notify_all()
            # Up to two files are looked at alone, before the others: the first says what columns there are, and the largest how many rows a file has.
            if path not in list(dict.fromkeys(self.paths))[:2] and not self.changed.wait_for(lambda: self.most >= self.together, self.patience):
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
    })
    with pa.ipc.new_file(tmp_path / "odd.arrow", odd.schema) as writer:
        writer.write_table(odd, max_chunksize=3)
    pa.parquet.write_table(odd.select(["n", "view", "in a list"]), tmp_path / "odd.parquet", row_group_size=3)
    for name, columns in (("odd.arrow", ["view", "coded", "runs"]), ("odd.parquet", ["view"])):
        for column in columns:
            for word, rows in ((words[1], [1]), ("a", [0, 3]), (None, [2])):
                found = fetch(server.ok("scan_object_storage", {"uri": str(tmp_path / name), "filter": {column: word}}))
                assert found["n"].to_pylist() == rows and found["in a list"].to_pylist() == [[word]] * len(rows), (name, column, word)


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

    for folder, limit, rows in (("few", 1 << 30, 5), ("large", 1 << 20, 5_000_000), ("dense", 1 << 20, 5_000_000)):
        requests = watch(folder, together=5, patience=0.5)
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
    """What is read from a file is in memory before anything is decoded from it. A file that is too large for the server is refused before it is read."""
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
            said = server.refused("scan_object_storage", {"uri": uri})
            assert said.startswith("Reading this would take more memory than the server allows (16.8 MB for all scans together; 67."), (uri, said)
            if before is not None:
                grew = peak_memory(server) - before
                assert grew < 32 << 20, f"{uri}: {grew >> 20} MiB were used to refuse 64 MiB"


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
    for elsewhere in (f"{outside}/one.parquet", f"{tmp_path}/inside-too/one.parquet", f"{inside}/../outside/one.parquet", f"{inside}/%2e%2e/outside/one.parquet",
                      f"file://{inside}/one.parquet", f"file://{outside}/one.parquet?x=1", "/etc/passwd", str(tmp_path), "s3://bucket/key.parquet"):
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
    for parameter in ("host=other", "hostaddr=10.0.0.1", "port=2", "service=other", "application_name=a#&host=other", "options=-csearch_path=x"):
        assert "could lead to another one" in server.refused("query_database", {"uri": f"{db}x?{parameter}", "sql": "select 1"}), parameter
        assert "could lead to another one" in server.refused("ingest_arrow_handle", {"handleId": "hdl_" + "0" * 26, "uri": f"{db}x?{parameter}", "table": "t"}), parameter
    assert "sources" not in server.refused("query_database", {"uri": f"{db}x?application_name=probe&connect_timeout=2", "sql": "select 1"})  # it tried to connect
    assert "sources" not in server.refused("scan_object_storage", {"uri": "s3://exact/one.parquet?endpoint_override=127.0.0.1:1&scheme=http"})  # as the operator wrote it

    assert server.ok("scan_object_storage", {"uri": f"{inside}/same.parquet"})["structuredContent"]["rowCount"] == SALES.num_rows
    for path in ("link.parquet", "more/one.parquet"):
        assert "a link on this path leads out of them" in server.refused("scan_object_storage", {"uri": f"{inside}/{path}"}), path
    # The directory itself has such links in it. One that stays inside does no harm.
    assert "a link in this directory that leads out of them" in server.refused("scan_object_storage", {"uri": f"{inside}/"})
    os.mkdir(inside / "plain")
    os.symlink(inside / "one.parquet", inside / "plain" / "again.parquet")
    assert server.ok("scan_object_storage", {"uri": f"{inside}/plain"})["structuredContent"]["rowCount"] == SALES.num_rows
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
