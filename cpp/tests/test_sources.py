"""query_database and scan_object_storage: each source answers the same way, and none of them can hurt the server."""

import datetime
import decimal
import json
import time

import pyarrow as pa
import pyarrow.csv
import pyarrow.dataset
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import text_of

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
    assert fetch(whole).equals(SALES) and whole["structuredContent"]["prov:hadPrimarySource"] == f"{base}/one.parquet"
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
    assert "Profile not found" in wide.refused("query_database", {"uri": "profile://warehouse", "sql": "select 1"})  # allowed, and looked for
    assert "sources" in wide.refused("query_database", {"uri": "duckdb://", "sql": "select 1"})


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

    assert "Profile not found" in server.refused("query_database", {"uri": "profile://missing", "sql": "select 1"})


def test_a_driver_is_named_never_pointed_at(server, tmp_path):
    """The scheme picks a driver by name. Nothing in a call can make the server load a library by path."""
    for uri in (f"{tmp_path}/evil.so://x", "../evil://x", "./evil://x", "evil.so/..://x", "://x", "sqlite", "SELECT 1", ""):
        assert "scheme://" in server.refused("query_database", {"uri": uri, "sql": "select 1"}), uri
    for uri in ("profile://../../etc/passwd", "profile://.hidden", "profile://a/b", "profile://"):
        assert "profile" in server.refused("query_database", {"uri": uri, "sql": "select 1"}), uri
    said = server.refused("query_database", {"uri": "nosuchdriver://u:hunter2@host/db?password=tops3cret&token=abc123def", "sql": "select 1"})
    assert "nosuchdriver" in said and "hunter2" not in said and "tops3cret" not in said and "abc123def" not in said
    # Extra arguments are not options: there is no way to pass a driver or an entrypoint.
    result = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one", "driver": f"{tmp_path}/evil.so", "entrypoint": "x", "options": {"driver": "evil"}})
    assert result["structuredContent"]["rowCount"] == 1
