"""The measuring hook that cpp/tests/memory_profile.py reads (MemoryTrace in the server): what the server says about its own memory when it is asked to."""

import time
from pathlib import Path

import pyarrow as pa
import pyarrow.csv
import pyarrow.parquet
import pytest
from conftest import SIZES_TELL
from test_databases import numbers, until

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
    assert idle["pool"] == idle["arrow"] == idle["handles"] == idle["released"] == 0
    assert idle["rss"] == idle["anon"] + idle["file"] + idle["shmem"] > 0 and (idle["malloc_used"] > 0 or not SIZES_TELL) and idle["t"] > 0

    # What a scan keeps is in the server's pool, which is a part of Arrow's.
    pa.parquet.write_table(numbers(100_000), tmp_path / "numbers.parquet")
    scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")})["structuredContent"]
    until(lambda: last(trace)["handles"] == 1)
    held = last(trace)
    assert held["heap"] == scanned["byteSize"] and held["shared"] == 0
    assert held["arrow"] >= held["pool"] >= scanned["byteSize"]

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
    until(lambda: last(trace)["handles"] == 0)
    assert last(trace)["pool"] == last(trace)["heap"] == last(trace)["shared"] == 0

    # Asked to, it gives back what the allocators keep, and says that it has.
    for done, what in enumerate(("arrow", "arrow-used", "malloc", "all"), 1):
        Path(f"{trace}.release").write_text(what)
        until(lambda: last(trace)["released"] == done)  # noqa: B023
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


@pytest.mark.parametrize("form", ["csv", "parquet", "arrow"])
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
            with pa.ipc.new_file(tmp_path / name, table.schema) as writer:
                writer.write_table(table)

    write(f"one.{form}", pa.table({"kind": [n % 2 for n in range(400_000)], "n": range(400_000)}))
    write(f"two/1.{form}", pa.table({"n": range(400_000)}))
    write(f"two/2.{form}", pa.table({"n": [n + 0.5 for n in range(400_000)]}))  # so the numbers of the first are converted
    for arguments in ({"uri": f"{tmp_path}/one.{form}"}, {"uri": f"{tmp_path}/one.{form}", "filter": {"kind": 1}}, {"uri": f"{tmp_path}/two/", "format": {"arrow": "ipc"}.get(form, form)}):
        made = server.ok("scan_object_storage", {"previewRows": 0, **arguments})["structuredContent"]
        until(lambda: last(trace)["handles"] == 1)
        time.sleep(0.05)
        now = last(trace)
        assert made["byteSize"] <= now["pool"] < 1.3 * made["byteSize"] and now["arrow"] < 1.3 * now["pool"], (arguments, made["byteSize"], now)
        server.result(RELEASE, {"handleIds": [made["handleId"]], "reason": "consumed"})
        until(lambda: last(trace)["handles"] == 0 and last(trace)["pool"] == 0)


def test_a_shared_database_keeps_its_share(start, tmp_path, need):
    """Calls with one profile may lead to one DuckDB file, and are then in one database. It has the limit of the first of them, which may end before the others."""
    need("duckdb")
    (tmp_path / "lake.toml").write_text(f'profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = "{tmp_path}/lake.duckdb"\n')
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 400_000_000, "--max-held-bytes", 500_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace), "ADBC_PROFILE_PATH": str(tmp_path)})
    lake = {"uri": "profile://lake"}
    server.ok("query_database", {**lake, "sql": "create table t as select 1 as n"})  # from now on the server knows which file that is
    until(lambda: last(trace)["pool"] < 1000)
    endless = {"name": "query_database", "arguments": {**lake, "sql": "select count(*) as n from range(1000000000) a(i), range(100000) b(j) where hash(i, j) = 0"}}
    first = server.post("tools/call", endless)
    until(lambda: last(trace)["pool"] >= 336_000_000)  # 400 MB, and 64 of them are in what is set aside for the process
    second = server.post("tools/call", endless)
    until(lambda: last(trace)["pool"] >= 400_000_000)
    time.sleep(1)  # until it is in the database as well
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": first}})
    time.sleep(2)  # until the first has left it
    assert last(trace)["pool"] >= 336_000_000, last(trace)
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": second}})
    until(lambda: last(trace)["pool"] < 1000)
