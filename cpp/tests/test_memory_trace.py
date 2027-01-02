"""The measuring hook that cpp/tests/memory_profile.py reads (MemoryTrace in the server): what the server says about its own memory when it is asked to."""

import ctypes
import io
import mmap
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.csv
import pyarrow.flight as flight
import pyarrow.parquet
import pytest
import memory_profile
from conftest import SIZES_TELL
from test_databases import has_open, numbers, until
from test_limits import HANDED, peer  # noqa: F401 - a fixture

RELEASE = "io.github.josaum/arrow/release"


def last(trace: Path) -> dict:
    """The last whole line of a trace. Empty before there is one."""
    written = trace.read_text().split("\n")[:-1] if trace.exists() else []
    return {name: int(value) for name, value in (field.split("=") for field in written[-1].split())} if written else {}


def test_the_server_says_where_its_memory_is(start, tmp_path):
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 10_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    until(lambda: last(trace))
    idle = last(trace)
    assert idle["pool"] == idle["pooled"] == idle["arrow"] == idle["handles"] == idle["released"] == 0
    assert idle["rss"] == idle["anon"] + idle["file"] + idle["shmem"] > 0 and (idle["malloc_used"] > 0 or idle["malloc_used"] == -1 or not SIZES_TELL) and idle["t"] > 0

    # What a scan keeps is in the server's pool, which is a part of Arrow's.
    pa.parquet.write_table(numbers(100_000), tmp_path / "numbers.parquet")
    scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")})["structuredContent"]
    until(lambda: last(trace)["handles"] == 1)
    held = last(trace)
    assert held["heap"] == scanned["byteSize"] and held["shared"] == 0
    assert held["arrow"] >= held["pooled"] and held["pool"] >= scanned["byteSize"]

    # What a driver allocated is moved there, and what a client can map counts as well.
    asked = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]
    until(lambda: last(trace)["handles"] == 2)
    assert last(trace)["heap"] == scanned["byteSize"] + asked["byteSize"] and last(trace)["pool"] >= held["pool"] + asked["byteSize"]
    before = last(trace)["pool"]
    offer = {"io.github.josaum/arrow": {"version": "1.0.0", "transports": ["shm-memfd"]}}
    shared = server.ok("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")}, meta=offer)["structuredContent"]
    until(lambda: last(trace)["handles"] == 3)
    assert last(trace)["shared"] == shared["byteSize"] and last(trace)["shmem"] > 0 and last(trace)["pool"] >= before + shared["byteSize"]

    assert server.result(RELEASE, {"handleIds": [scanned["handleId"], asked["handleId"], shared["handleId"]], "reason": "consumed"})["released"] == 3
    until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)  # what they kept is freed after they are gone from the table
    assert last(trace)["heap"] == last(trace)["shared"] == 0

    # Asked to, it gives back what the allocators keep, and says that it has.
    for done, what in enumerate(("arrow", "arrow-used", "malloc", "all"), 1):
        Path(f"{trace}.release").write_text(what)
        until(lambda: last(trace)["released"] == done)
        assert not Path(f"{trace}.release").exists()


def test_all_that_handles_keep_counts(start, tmp_path, need):
    """Results of databases, of CSV files and in shared memory count like those of other files: the oldest handles go for them, and a result that was cut counts whole."""
    need("duckdb")
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 30_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    pa.parquet.write_table(numbers(2_000_000), tmp_path / "numbers.parquet")
    pa.csv.write_csv(numbers(2_000_000), tmp_path / "numbers.csv")
    offer = {"io.github.josaum/arrow": {"version": "1.0.0", "transports": ["shm-memfd"]}}
    sqlite = "with recursive n(i) as (select 0 union all select i + 1 from n) select i, i * 1.5 as x from n"
    calls = [("query_database", {"uri": "sqlite://", "sql": sqlite}, None), ("scan_object_storage", {"uri": str(tmp_path / "numbers.csv")}, None),
             ("query_database", {"uri": "duckdb://", "sql": "select i, i * 1.5 as x from range(5000000) t(i)"}, None),
             ("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")}, offer), ("query_database", {"uri": "duckdb://", "sql": "select i from range(5000000) t(i)"}, offer)]
    made = []
    for name, arguments, meta in calls * 2:  # twice 50 MB, each cut at 10 MB
        made.append(server.ok(name, {**arguments, "previewRows": 0}, meta=meta)["structuredContent"])
        assert made[-1]["truncated"] is True and 7_000_000 < made[-1]["byteSize"] <= 10_100_000, made[-1]
        time.sleep(0.05)  # a line of the trace is written every 10 ms
        now = last(trace)
        assert now["heap"] + now["shared"] <= 30_000_000 and now["pool"] >= now["heap"] + now["shared"], now
    assert all(int(field.split("=")[1]) <= 40_000_000 for line in trace.read_text().split("\n")[:-1] for field in line.split() if field.startswith("pool="))
    server.result(RELEASE, {"handleIds": [each["handleId"] for each in made], "reason": "consumed"})
    until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


@pytest.mark.parametrize("values", [[1], []], ids=["one row", "no rows"])
def test_small_shared_memory_counts_a_whole_page(start, tmp_path, values):
    trace = tmp_path / "memory.trace"
    server = start("--inline-threshold", 0, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    pa.parquet.write_table(pa.table({"n": pa.array(values, type=pa.int64())}), tmp_path / "one.parquet")
    offer = {"io.github.josaum/arrow": {"version": "1.0.0", "transports": ["shm-memfd"]}}
    shared = server.ok("scan_object_storage", {"uri": str(tmp_path / "one.parquet")}, meta=offer)["structuredContent"]
    page = os.sysconf("SC_PAGE_SIZE")
    assert 0 < shared["byteSize"] < page
    until(lambda: last(trace).get("handles") == 1)
    assert last(trace)["shared"] == shared["byteSize"] and last(trace)["pool"] >= page
    assert server.result(RELEASE, {"handleIds": [shared["handleId"]], "reason": "consumed"})["released"] == 1
    until(lambda: last(trace)["pool"] == 0)


@pytest.mark.parametrize("form", ["csv", "parquet", "arrow", "arrows"])
def test_rows_count_once_whoever_allocates_them(start, tmp_path, form):
    """Arrow's CSV reader, the filter of a scan and the conversion of a column allocate outside the server's pool, and the other readers inside. All of it counts, and none of it twice."""
    trace = tmp_path / "memory.trace"
    server = start(env={"ARROW_MCP_MEMORY_TRACE": str(trace)})

    def write(name, table):
        (tmp_path / name).parent.mkdir(exist_ok=True)
        if form == "csv":
            pa.csv.write_csv(table, tmp_path / name)
        elif form == "parquet":
            pa.parquet.write_table(table, tmp_path / name)
        else:
            with (pa.ipc.new_stream if form == "arrows" else pa.ipc.new_file)(tmp_path / name, table.schema) as writer:
                writer.write_table(table)

    write(f"one.{form}", pa.table({"kind": [n % 2 for n in range(400_000)], "n": range(400_000)}))
    write(f"two/1.{form}", pa.table({"n": range(400_000)}))
    write(f"two/2.{form}", pa.table({"n": [n + 0.5 for n in range(400_000)]}))  # so the numbers of the first are converted
    # With one column of two as well: a batch of a stream is one piece of memory, which the column that is wanted would keep whole.
    for arguments in ({"uri": f"{tmp_path}/one.{form}"}, {"uri": f"{tmp_path}/one.{form}", "filter": {"kind": 1}}, {"uri": f"{tmp_path}/one.{form}", "columns": ["n"]}, {"uri": f"{tmp_path}/two/", "format": {"arrow": "ipc", "arrows": "ipc"}.get(form, form)}):
        made = server.ok("scan_object_storage", {"previewRows": 0, **arguments})["structuredContent"]
        until(lambda: last(trace)["handles"] == 1)
        time.sleep(0.05)
        now = last(trace)
        assert made["byteSize"] <= now["pool"] < 1.3 * made["byteSize"] and now["arrow"] < 1.3 * now["pool"], (arguments, made["byteSize"], now)
        server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
        until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_a_stream_keeps_only_the_columns_that_are_wanted(start, tmp_path):
    """Each batch of a stream is one piece of memory with all its columns. Texts that are stored as views point into it, and a copy of the views alone would keep all of it."""
    trace = tmp_path / "memory.trace"
    server = start(env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    rows = 20_000
    table = pa.table({"id": pa.array(range(rows), pa.int64()), "view": pa.array([f"a text that is too long to be in its view: {n}" for n in range(rows)], pa.string_view()),
                      "text": [f"row {n}" for n in range(rows)], "pad": pa.array([b"x" * 1000] * rows, pa.binary())})  # 20 MB of pad
    with pa.ipc.new_stream(tmp_path / "wide.arrows", table.schema) as writer:
        writer.write_table(table)  # one batch: a writer puts all the texts of a view column into every batch that is a part of it
    for columns in (["view"], ["text"], ["id", "view"]):
        made = server.ok("scan_object_storage", {"uri": str(tmp_path / "wide.arrows"), "columns": columns, "previewRows": 0})["structuredContent"]
        until(lambda: last(trace)["handles"] == 1)
        time.sleep(0.05)
        assert made["rowCount"] == rows and last(trace)["pool"] < 3_000_000, (columns, made["byteSize"], last(trace))
        server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
        until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_a_dictionary_of_a_stream_is_there_once(start, tmp_path):
    """Its batches share it. A copy of all that a batch points at would have it once for each of them."""
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 20 << 20, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})  # room for twenty of them, and not for a hundred
    words = pa.array([f"{n:05} " + "x" * 200 for n in range(5000)], pa.string_view())  # 1 MB
    word = pa.dictionary(pa.int32(), pa.string_view())
    both = pa.struct({"view": pa.string_view(), "word": word})
    schema = pa.schema({"a": pa.int64(), "word": word, "both": both, "listed": pa.list_(both), "plain": pa.struct({"a": pa.int64(), "word": word})})
    with pa.ipc.new_stream(tmp_path / "shared.arrows", schema) as writer:
        for batch in range(100):
            coded = pa.DictionaryArray.from_arrays(pa.array([batch] * 10, pa.int32()), words)
            views = pa.array([f"a text that is too long to be in its view: {batch}"] * 10, pa.string_view())
            numbers = pa.array([batch] * 10, pa.int64())
            pair = pa.StructArray.from_arrays([views, coded], ["view", "word"])
            listed = pa.ListArray.from_arrays(pa.array(range(11), pa.int32()), pair, type=pa.list_(both))
            writer.write_batch(pa.record_batch({"a": numbers, "word": coded, "both": pair, "listed": listed, "plain": pa.StructArray.from_arrays([numbers, coded], ["a", "word"])}, schema))
    for columns in (["word"], ["both"], ["listed"], ["plain"], ["a", "listed"]):
        made = server.ok("scan_object_storage", {"uri": str(tmp_path / "shared.arrows"), "columns": columns, "previewRows": 0})["structuredContent"]
        until(lambda: last(trace)["handles"] == 1)
        time.sleep(0.05)
        assert made["rowCount"] == 1000 and made["truncated"] is False and last(trace)["pool"] < 4_000_000, (columns, made["rowCount"], last(trace)["pool"])
        server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
        until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_the_first_rows_of_a_batch_with_views(start, tmp_path):
    """A result that is cut in a batch keeps a copy of its first rows. Of views that was the views alone, and what they point at kept all of the batch: 21 MB for ten rows."""
    trace = tmp_path / "memory.trace"
    rows = 20_000
    table = pa.table({"i": pa.array(range(rows), pa.int64()), "v": pa.array([f"a text that is too long to be in its view: {n:06}" for n in range(rows)], pa.string_view()),
                      "nested": pa.array([[f"and one in a list, as long as the other: {n:06}"] for n in range(rows)], pa.list_(pa.string_view())), "pad": pa.array([b"x" * 1000] * rows, pa.binary())})
    with pa.ipc.new_stream(tmp_path / "views.arrows", table.schema) as writer:
        writer.write_table(table)
    with pa.ipc.new_file(tmp_path / "views.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start("--max-result-bytes", 4_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    for name in ("views.arrows", "views.arrow"):
        for wanted, most in (({"maxRows": 10}, 200_000), ({}, 4_600_000)):  # ten rows, and as many as 4 MB hold
            made = server.ok("scan_object_storage", {"uri": str(tmp_path / name), "previewRows": 0, **wanted})["structuredContent"]
            until(lambda: last(trace)["handles"] == 1)
            time.sleep(0.05)
            assert made["truncated"] is True and made["rowCount"] == (10 if wanted else made["rowCount"]) and last(trace)["pool"] < most, (name, wanted, made["rowCount"], made["byteSize"], last(trace)["pool"])
            server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
            until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_rows_of_a_batch_that_the_result_has_already(start, tmp_path):
    """A large batch comes in parts, which are pieces of the same memory. A result that has one part whole and is cut in the next has that memory already: the rows of the cut part were copied, and were there twice."""
    rows = 200_000
    table = pa.table({"id": pa.array(range(rows), pa.int64()), "sv": pa.array([f"a text that is too long to be in its view, {n:06}, and goes on for a while after it" for n in range(rows)], pa.string_view()),
                      "s": [f"row {n}" for n in range(rows)]})
    with pa.ipc.new_file(tmp_path / "large.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start("--max-result-bytes", 256_000_000)
    scan = lambda **wanted: server.ok("scan_object_storage", {"uri": str(tmp_path / "large.arrow"), "previewRows": 0, **wanted})["structuredContent"]  # noqa: E731
    whole = scan()
    assert whole["rowCount"] == rows and whole["truncated"] is False
    for wanted in ({"maxRows": 131_071}, {"maxRows": 196_607}, {"maxRows": 131_071, "columns": ["sv"]}, {"maxRows": 65_537}):
        cut = scan(**wanted)
        assert cut["rowCount"] == wanted["maxRows"] and cut["truncated"] is True
        assert cut["byteSize"] <= (scan(columns=wanted["columns"])["byteSize"] if "columns" in wanted else whole["byteSize"]), (wanted, cut["byteSize"], whole["byteSize"])
    # The first rows of it are still a copy, which keeps none of the rest.
    assert scan(maxRows=10)["byteSize"] < 10_000


def test_the_first_rows_of_a_batch_with_views_beside_what_has_no_builder(start, tmp_path):
    """Arrow (27.0.0) builds no array of an extension type, so the rows could not be built anew, and every buffer of the column was copied for them: as much as the batch, which did not fit, and no row was kept."""
    rows = 100_000
    notes = pa.array(["a note of a hundred bytes, which is too long to be in its view " + "." * 30 + f"{n:06}" for n in range(rows)], pa.string_view())
    ids = pa.ExtensionArray.from_storage(pa.uuid(), pa.array([n.to_bytes(16, "big") for n in range(rows)], pa.binary(16)))
    table = pa.table({"i": pa.array(range(rows), pa.int64()), "s": pa.StructArray.from_arrays([ids, notes], ["id", "note"]), "listed": pa.array([[note] for note in notes.to_pylist()], pa.list_(pa.string_view()))})
    with pa.ipc.new_file(tmp_path / "ext.arrow", table.schema) as writer:
        writer.write_table(table)
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 12_500_000, "--max-held-bytes", 64_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    for wanted, least in (({"maxRows": 10}, 10), ({"maxRows": 20_000}, 20_000), ({}, 20_001)):
        made = server.ok("scan_object_storage", {"uri": str(tmp_path / "ext.arrow"), "columns": ["i", "s"], "previewRows": 0, **wanted})["structuredContent"]
        until(lambda: last(trace)["handles"] == 1)
        time.sleep(0.05)
        assert made["rowCount"] >= least and (made["rowCount"] == least or not wanted) and made["truncated"] is True, (wanted, made["rowCount"])
        assert last(trace)["pool"] < (200_000 if least == 10 else 13_500_000), (wanted, last(trace)["pool"])
        server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
        until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_shared_memory_counts_until_it_is_unmapped(start, tmp_path):
    """The handle of a client that has stopped fetching goes when its memory is needed. A batch that is on its way to that client still keeps all of the shared memory."""
    with pa.ipc.new_file(tmp_path / "held.arrow", pa.schema({"x": pa.binary()})) as writer:
        writer.write_table(pa.table({"x": pa.array([b"x" * (1 << 20)] * 32)}), max_chunksize=1)
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 40 << 20, "--max-held-bytes", 40 << 20, "--lease-seconds", 1, env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    offer = {"io.github.josaum/arrow": {"version": "1.0.0", "transports": ["shm-memfd"]}}
    scan = {"uri": str(tmp_path / "held.arrow"), "previewRows": 0}
    held = server.ok("scan_object_storage", scan, meta=offer)["structuredContent"]
    until(lambda: last(trace)["shared"] > 32 << 20 and last(trace)["pool"] < 40 << 20)
    # A client whose window does not grow: otherwise gRPC may have all the rows before anything is asked of them.
    slow = flight.connect(held["flightLocation"], generic_options=[("grpc.http2.bdp_probe", 0), ("grpc.http2.lookahead_bytes", 1 << 16)])
    reader = slow.do_get(flight.Ticket(held["handleId"].encode()))
    assert reader.read_chunk().data.num_rows == 1
    time.sleep(2)  # its lease is over, and it is quiet
    for meta in (None, offer):  # the second in shared memory needs the room that the rows of the quiet client have
        assert server.ok("scan_object_storage", {**scan, "maxRows": 31}, meta=meta)["structuredContent"]["rowCount"] == 31
    time.sleep(0.1)
    assert last(trace)["pool"] >= 63 << 20, last(trace)  # 32 MB that are still mapped, and 31
    slow.close()


def test_rows_of_another_server_count_during_an_export(start, tmp_path, peer):  # noqa: F811
    """They are held until the document is written."""
    wide = pa.table({"x": pa.array([b"x" * (30 << 10)] * 1000)})

    def batches():
        yield from wide.to_batches(max_chunksize=100)
        time.sleep(0.5)  # the server has all rows now, and waits for the end

    trace = tmp_path / "memory.trace"
    server = start(env={"ARROW_MCP_MEMORY_TRACE": str(trace)})
    other = peer(wide.schema, batches)
    server.ok("export_handle_jsonld", {"handleId": HANDED, "maxRows": 1000}, meta=other.meta)
    most = max(int(field.split("=")[1]) for line in trace.read_text().split("\n")[:-1] for field in line.split() if field.startswith("pool="))
    assert most >= 29 << 20, most
    until(lambda: last(trace)["pool"] == 0)


@pytest.mark.parametrize("second_profile", ["lake", "pond"])
def test_a_shared_database_keeps_its_share(start, tmp_path, need, second_profile):
    """Calls through one or two prewarmed profiles share the file's one reservation until the last call ends."""
    need("duckdb")
    (tmp_path / "lake.toml").write_text(f'profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = "{tmp_path}/lake.duckdb"\n')
    (tmp_path / "pond.toml").write_text(f'profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = "{tmp_path}/lake.duckdb"\n')
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 400_000_000, "--max-held-bytes", 500_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace), "ADBC_PROFILE_PATH": str(tmp_path)})
    lake = {"uri": "profile://lake"}
    other = {"uri": f"profile://{second_profile}"}
    server.ok("query_database", {**lake, "sql": "create table t as select 1 as n"})  # from now on the server knows which file that is
    server.ok("query_database", {**other, "sql": "select 1"})  # learn the second profile before either call holds the file
    until(lambda: last(trace)["pool"] < 1000)
    first_request = {"name": "query_database", "arguments": {**lake, "sql": "select count(*) as n from range(1000000000) a(i), range(100000) b(j) where hash(i, j) = 0"}}
    second_request = {"name": "query_database", "arguments": {**other, "sql": "select count(*) as n from range(1000000000) a(i), range(100000) b(j) where hash(i, j) = 0"}}
    first = server.post("tools/call", first_request)
    until(lambda: last(trace)["pool"] >= 336_000_000)  # 400 MB, and 64 of them are in what is set aside for the process
    second = server.post("tools/call", second_request)
    time.sleep(1)  # until it is in the database as well
    assert 336_000_000 <= last(trace)["pool"] < 400_000_000, last(trace)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": first}})
    time.sleep(2)  # until the first has left it
    assert last(trace)["pool"] >= 336_000_000, last(trace)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": second}})
    until(lambda: last(trace)["pool"] < 1000)


def test_refused_duckdb_settings_do_not_evict_handles(start, tmp_path, need):
    need("duckdb")
    file = tmp_path / "busy.duckdb"
    (tmp_path / "lake.toml").write_text('profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = ":memory:"\n')
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 20_000_000, env={"ADBC_PROFILE_PATH": str(tmp_path)})
    server.ok("query_database", {"uri": "profile://lake", "sql": "select 1"})
    held = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as n"})["structuredContent"]["handleId"]
    query = "select count(*) from range(1000000000) a(i), range(100000) b(j) where hash(i, j) = 0"
    first = server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"duckdb://{file}", "sql": query}})
    until(lambda: has_open(server, str(file)))
    assert "is for this server to say" in server.refused("query_database", {"uri": "duckdb://", "sql": "set memory_limit = '1GB'"})
    assert server.ok("export_handle_jsonld", {"handleId": held, "maxRows": 1})
    assert "is for this server to say" in server.refused("query_database", {"uri": "profile://lake", "sql": "set memory_limit = '1GB'"})
    assert server.ok("export_handle_jsonld", {"handleId": held, "maxRows": 1})
    assert "a database in memory" in server.refused("ingest_arrow_handle", {"handleId": held, "uri": "duckdb://", "table": "t"})
    assert server.ok("export_handle_jsonld", {"handleId": held, "maxRows": 1})
    error = server.refused("query_database", {"uri": "duckdb://", "sql": "select 1"})
    assert "64 MB" in error and "Release handles" in error and "wait for other calls" in error
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": first}})


@pytest.mark.parametrize("failure", ["construction", "finish", "finish and cleanup"])
def test_memory_profile_drains_failed_jobs(monkeypatch, tmp_path, failure):
    attempted, finished, stopped = [], [], []
    permits = threading.Semaphore(3)

    class Permits:
        def acquire(self):
            assert permits.acquire(timeout=2), "a watched-run permit was leaked"

        def release(self):
            permits.release()

    class FakeRun:
        def __init__(self, folder, name, body, allocator, watch, data):
            attempted.append(name)
            if failure == "construction" and name == "job0":
                raise ValueError("construction failed")
            self.name, self.watch, self.due = name, watch, 0
            self.probe = SimpleNamespace(stop=self.stop)

        def finish(self):
            finished.append(self.name)
            if self.name == "job0":
                raise ValueError("finish failed")
            self.stop()
            return {"scenario": self.name}

        def stop(self):
            stopped.append(self.name)
            if failure == "finish and cleanup" and self.name == "job0":
                raise OSError("cleanup failed")

    folder = tmp_path / "profile"
    folder.mkdir()
    output = tmp_path / "result.json"
    monkeypatch.setattr(memory_profile, "BINARY", Path(__file__))
    monkeypatch.setattr(memory_profile, "Data", lambda folder: None)
    monkeypatch.setattr(memory_profile, "Run", FakeRun)
    monkeypatch.setattr(memory_profile, "SCENARIOS", [(f"job{i}", None, ("system",), True) for i in range(6)])
    monkeypatch.setattr(memory_profile.tempfile, "mkdtemp", lambda **kwargs: str(folder))
    monkeypatch.setattr(memory_profile, "threading", SimpleNamespace(Semaphore=lambda count: Permits(), Thread=threading.Thread,
                                                                   Lock=threading.Lock, Event=threading.Event))
    monkeypatch.setattr(sys, "argv", ["memory_profile", "--jobs", "6", "--json", str(output), "--ceiling", "1"])

    with pytest.raises(RuntimeError, match="job\\(s\\) failed") as raised:
        memory_profile.main()
    assert isinstance(raised.value.__cause__, ValueError)
    assert set(attempted) == {f"job{i}" for i in range(6)}
    assert set(finished) == set(attempted) - ({"job0"} if failure == "construction" else set())
    assert set(stopped) == set(finished)
    assert len(stopped) == len(finished)
    assert str(raised.value).startswith("2 " if failure == "finish and cleanup" else "1 ")
    assert all(permits.acquire(timeout=0) for _ in range(3))
    assert not permits.acquire(timeout=0)
    assert not output.exists() and not folder.exists()


@pytest.mark.parametrize("stage", ["constructor", "start", "discovery", "body"])
@pytest.mark.parametrize("cleanup_failure", ["join", "server", "both"])
def test_memory_profile_constructor_attempts_all_cleanup(monkeypatch, tmp_path, stage, cleanup_failure):
    cleaned = []

    class Server:
        process = SimpleNamespace(pid=1)

        def __init__(self, *args, **kwargs):
            pass

        def result(self, method):
            if stage == "discovery":
                raise ValueError("discovery failed")

        def stop(self):
            cleaned.append("server")
            if cleanup_failure in ("server", "both"):
                raise OSError("server cleanup failed")

    class Watcher:
        def __init__(self, **kwargs):
            if stage == "constructor":
                raise MemoryError("constructor failed")

        def start(self):
            if stage == "start":
                raise RuntimeError("start failed")

        def join(self):
            cleaned.append("join")
            if cleanup_failure in ("join", "both"):
                raise OSError("watcher cleanup failed")

    def body(probe, data):
        raise ValueError("body failed")

    trace = tmp_path / "job-system.trace"
    release = Path(str(trace) + ".release")
    trace.write_text("trace")
    release.write_text("release")
    monkeypatch.setattr(memory_profile, "Raw", Server)
    monkeypatch.setattr(memory_profile.threading, "Thread", Watcher)
    monkeypatch.setattr(memory_profile.time, "sleep", lambda seconds: None)

    error_type = {"constructor": MemoryError, "start": RuntimeError}.get(stage, ValueError)
    with pytest.raises(error_type, match=f"{stage} failed") as raised:
        memory_profile.Run(tmp_path, "job", body, "system", True, None)
    assert cleaned == (["server"] if stage == "constructor" else ["join", "server"])
    if stage == "constructor" and cleanup_failure == "join":
        assert raised.value.__cause__ is None
    else:
        assert isinstance(raised.value.__cause__, RuntimeError)
    assert not trace.exists() and not release.exists()


def test_memory_profile_rejects_missing_job_results(monkeypatch, tmp_path):
    folder = tmp_path / "profile"
    folder.mkdir()
    stopped = []

    class NoFinisher:
        def __init__(self, **kwargs):
            pass

        def start(self):
            pass

        def join(self):
            pass

    class InlineWorkers:
        def __init__(self, count):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def submit(self, call, job):
            call(job)
            return SimpleNamespace(result=lambda: None)

    monkeypatch.setattr(memory_profile, "BINARY", Path(__file__))
    monkeypatch.setattr(memory_profile, "Data", lambda folder: None)
    monkeypatch.setattr(memory_profile, "Run", lambda *args: SimpleNamespace(probe=SimpleNamespace(stop=lambda: stopped.append(True))))
    monkeypatch.setattr(memory_profile, "SCENARIOS", [("job", None, ("system",), False)])
    monkeypatch.setattr(memory_profile.tempfile, "mkdtemp", lambda **kwargs: str(folder))
    monkeypatch.setattr(memory_profile.threading, "Thread", NoFinisher)
    monkeypatch.setattr(memory_profile, "ThreadPoolExecutor", InlineWorkers)
    monkeypatch.setattr(sys, "argv", ["memory_profile"])
    with pytest.raises(RuntimeError, match="completed 0 of 1 scheduled jobs"):
        memory_profile.main()
    assert stopped == [True] and not folder.exists()


@pytest.mark.parametrize("error_type", [OSError, KeyError, ValueError, RuntimeError])
@pytest.mark.parametrize("shutting_down", [False, True])
def test_memory_profile_watcher_reports_sampling_failures(monkeypatch, tmp_path, error_type, shutting_down):
    probe = memory_profile.Probe.__new__(memory_profile.Probe)
    probe.pid, probe.outside = 123, []
    probe.over, probe.watch_error = threading.Event(), None
    probe.watcher = SimpleNamespace(join=lambda: None)
    stopped = []
    probe.server = SimpleNamespace(stop=lambda: stopped.append(True))
    probe.trace = tmp_path / "watch.trace"
    release = Path(str(probe.trace) + ".release")
    probe.trace.write_text("trace")
    release.write_text("release")
    failure = error_type("sampling failed")

    def failed_status(pid):
        if shutting_down:
            probe.over.set()
        raise failure

    monkeypatch.setattr(memory_profile, "status", failed_status)
    probe._watch()
    with pytest.raises(RuntimeError, match="cleanup failed") as raised:
        probe.stop()
    assert raised.value.__cause__.__cause__ is failure
    assert stopped == [True] and not probe.trace.exists() and not release.exists()


@pytest.mark.parametrize("hook,busy,watch_failure", [(False, False, False), (True, False, False),
                                                    (False, True, False), (True, True, True)])
def test_memory_profile_requires_busy_outside_samples(monkeypatch, tmp_path, hook, busy, watch_failure):
    folder = tmp_path / "profile"
    folder.mkdir()
    output = tmp_path / "result.json"
    stopped = []

    def sample(t, rss=100, memfd=0):
        return {"t": t, "rss": rss, "anon": rss, "file": 0, "shmem": 0, "memfd": memfd}

    class FakeRun:
        finish = memory_profile.Run.finish

        def __init__(self, folder, name, body, allocator, watch, data):
            self.name, self.allocator, self.watch, self.due = name, allocator, watch, 0
            self.held = {}
            self.probe = probe = memory_profile.Probe.__new__(memory_profile.Probe)
            probe.pid, probe.refused = 123, 0
            probe.marks = {"start": 10, "done": 20, "held": 30, "released": 40}
            probe.outside = [sample(5), *([sample(15, memfd=200)] if busy else []), sample(35)]
            probe.inside = lambda: [sample(5), sample(15), sample(35)] if hook else []
            probe.over = threading.Event()
            probe.watch_error = OSError("sampling failed") if watch_failure else None
            probe.watcher = SimpleNamespace(join=lambda: None)
            probe.server = SimpleNamespace(stop=lambda: stopped.append(True))
            probe.trace = folder / "trace"

    monkeypatch.setattr(memory_profile, "BINARY", Path(__file__))
    monkeypatch.setattr(memory_profile, "Data", lambda folder: SimpleNamespace(bytes=0))
    monkeypatch.setattr(memory_profile, "Run", FakeRun)
    monkeypatch.setattr(memory_profile, "SCENARIOS", [("job", None, ("system",), False)])
    monkeypatch.setattr(memory_profile, "status", lambda pid: {"VmHWM": 100})
    monkeypatch.setattr(memory_profile.tempfile, "mkdtemp", lambda **kwargs: str(folder))
    monkeypatch.setattr(sys, "argv", ["memory_profile", "--json", str(output), "--ceiling", "250"])

    if busy and not watch_failure:
        assert memory_profile.main() == 1
        assert '"with_shared": 300' in output.read_text()
    else:
        with pytest.raises(RuntimeError, match="job\\(s\\) failed") as raised:
            memory_profile.main()
        expected = "watcher failed" if watch_failure else "no outside samples during the busy interval"
        assert expected in str(raised.value.__cause__)
        if watch_failure:
            assert isinstance(raised.value.__cause__.__cause__, OSError)
        assert not output.exists()
    assert stopped == [True] and not folder.exists()


def test_memory_profile_counts_each_memfd_once(monkeypatch):
    descriptors = {
        "1": ("/memfd:mcp-arrow (deleted)", 1, 7, 10),
        "2": ("/memfd:mcp-arrow (deleted)", 1, 7, 10),
        "3": ("memfd:mcp-arrow (deleted)", 2, 7, 20),
        "4": ("/memfd:mcp-arrow (deleted)", 1, 8, 30),
        "5": ("/memfd:unrelated (deleted)", 1, 9, 40),
        "6": ("/memfd:mcp-arrow (deleted)", 1, 10, 50),
    }
    mappings = """100-110 r--s 00000000 00:01 8 /memfd:mcp-arrow (deleted)
200-210 r--s 00000010 00:01 11 /memfd:mcp-arrow (deleted)
300-308 r--s 00000020 00:01 11 /memfd:mcp-arrow (deleted)
400-410 r--s 00000000 00:01 12 /memfd:unrelated (deleted)
500-510 r--s 00000000 00:02 11 /memfd:mcp-arrow (deleted)
"""

    def stat(path):
        if path.endswith("/6"):
            raise FileNotFoundError("closed meanwhile")
        _, device, inode, size = descriptors[Path(path).name]
        return SimpleNamespace(st_dev=device, st_ino=inode, st_size=size)

    def readlink(path):
        if path.endswith("/7"):
            raise FileNotFoundError("descriptor closed meanwhile")
        return descriptors[Path(path).name][0]

    monkeypatch.setattr(memory_profile, "os", SimpleNamespace(listdir=lambda path: [*descriptors, "7"],
                                                           readlink=readlink, stat=stat, makedev=os.makedev))
    monkeypatch.setattr(memory_profile, "open", lambda path: io.StringIO(mappings), raising=False)
    assert memory_profile.shared_memory(123) == 116


@pytest.mark.parametrize("stage", ["listdir", "readlink", "stat", "maps"])
def test_memory_profile_does_not_hide_memfd_inventory_errors(monkeypatch, stage):
    failure = PermissionError("cannot inspect descriptor")

    def fail(*args):
        raise failure

    fake_os = SimpleNamespace(
        listdir=lambda path: ["1"] if path.endswith("/fd") else [],
        readlink=lambda path: "/memfd:mcp-arrow (deleted)",
        stat=lambda path: SimpleNamespace(st_dev=1, st_ino=1, st_size=10),
    )
    if stage == "maps":
        monkeypatch.setattr(memory_profile, "open", fail, raising=False)
    else:
        setattr(fake_os, stage, fail)
    monkeypatch.setattr(memory_profile, "os", fake_os)
    with pytest.raises(PermissionError, match="cannot inspect descriptor"):
        memory_profile.shared_memory(123)


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux memfd and procfs")
def test_memory_profile_counts_memfd_after_last_descriptor_closes():
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
    libc.mmap.restype = ctypes.c_void_p
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    libc.munmap.restype = ctypes.c_int
    size = mmap.PAGESIZE
    baseline = memory_profile.shared_memory(os.getpid())
    fd = os.memfd_create("mcp-arrow", os.MFD_ALLOW_SEALING)
    address = None
    try:
        os.ftruncate(fd, size * 2)
        address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, fd, size)
        assert address != ctypes.c_void_p(-1).value, ctypes.get_errno()
        assert memory_profile.shared_memory(os.getpid()) == baseline + size * 2
        os.close(fd)
        fd = None
        assert memory_profile.shared_memory(os.getpid()) == baseline + size * 2
    finally:
        if fd is not None:
            os.close(fd)
        if address is not None and address != ctypes.c_void_p(-1).value:
            assert libc.munmap(address, size) == 0
    assert memory_profile.shared_memory(os.getpid()) == baseline


@pytest.fixture
def memory_profile_probe():
    def make(results):
        probe = memory_profile.Probe.__new__(memory_profile.Probe)
        answers = iter(results)
        probe.server = SimpleNamespace(tool=lambda *args, **kwargs: next(answers))
        probe.handles, probe.refused = [], 0
        return probe

    return make


@pytest.mark.parametrize("refused", [0, 2, 5])
def test_memory_profile_five_consumes_only_successful_results(memory_profile_probe, refused):
    results = [{"isError": True, "content": [{"text": "more memory than the server allows"}]} for _ in range(refused)]
    results += [{"structuredContent": {"handleId": f"handle{i}"}} for i in range(5 - refused)]
    probe = memory_profile_probe(results)
    consumed = []
    memory_profile.five(lambda data: ("query_database", {}), consumed.append)(probe, None)
    assert consumed == results[refused:]
    assert probe.refused == refused
    assert probe.handles == [f"handle{i}" for i in range(5 - refused)]


@pytest.mark.parametrize("refused", [0, 2, 4])
def test_memory_profile_slow_fetch_skips_refused_handles(monkeypatch, memory_profile_probe, refused):
    refusal = {"isError": True, "content": [{"text": "Out of Memory Error"}]}
    successes = [{"structuredContent": {"handleId": f"handle{i}", "flightLocation": f"flight{i}"}} for i in range(4 - refused)]
    probe = memory_profile_probe([refusal] * refused + successes + [refusal] * 5)
    connected, tickets, chunks, completed, closed = [], [], [], [], []

    def connect(location):
        connected.append(location)
        reader = SimpleNamespace(read_chunk=lambda: chunks.append(location), read_all=lambda: completed.append(location))

        def do_get(ticket):
            tickets.append(ticket)
            return reader

        return SimpleNamespace(do_get=do_get, close=lambda: closed.append(location))

    monkeypatch.setattr(memory_profile, "flight", SimpleNamespace(connect=connect, Ticket=lambda ticket: ticket))
    memory_profile.while_fetched(lambda data: ("query_database", {}))(probe, None)
    assert connected == [f"flight{i}" for i in range(4 - refused)]
    assert tickets == [f"handle{i}".encode() for i in range(4 - refused)]
    assert chunks == completed == closed == connected
    assert probe.refused == refused + 5
    assert probe.handles == [f"handle{i}" for i in range(4 - refused)]
