"""What happens when there is too much of something, or when somebody else misbehaves."""

import contextlib
import fcntl
import gzip
import json
import os
import resource
import signal
import socket
import sqlite3
import struct
import subprocess
import termios
import threading
import time

import pyarrow as pa
import pyarrow.csv
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
import pytest
from conftest import BINARY, EXT, INPUTS, SIZES_TELL, text_of
from mcp_arrow.envelope import file_digest
from mcp_arrow.fetch import fetch
from test_databases import Relay, postgresql, producer  # noqa: F401
from test_databases import HANDED, answers_to, hold, numbers, until


class Peer(flight.FlightServerBase):
    """Another server that holds a table. `batches` is called for every reader, and yields what it is sent."""

    def __init__(self, schema: pa.Schema, batches, **options):
        super().__init__("grpc://127.0.0.1:0")
        self.schema, self.batches, self.options = schema, batches, options

    def do_get(self, context, ticket):
        return flight.GeneratorStream(self.schema, self.batches(), **self.options)

    @property
    def meta(self) -> dict:
        endpoint = {"ticketBase64": "dA==", "locations": [f"grpc://127.0.0.1:{self.port}"]}
        return {INPUTS: {HANDED: {"version": "1.0.0", "handleId": HANDED, "transport": {"kind": "flight", "endpoints": [endpoint]}}}}


@pytest.fixture
def peer():
    started = []

    def make(*args, **options) -> Peer:
        started.append(Peer(*args, **options))
        return started[-1]

    yield make
    for server in started:
        server.shutdown()


def test_rows_of_another_server_stay_within_the_memory_limit(start, tmp_path, peer):
    """A few kilobytes of a compressed stream can be a gigabyte of rows."""
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000)
    zeros = pa.record_batch({"x": pa.array(range(0), pa.int64())}).schema
    bomb = peer(zeros, lambda: iter([pa.record_batch({"x": pa.nulls(10_000_000, pa.int64()).fill_null(0)})]), options=pa.ipc.IpcWriteOptions(compression="zstd"))
    for name, arguments in (("export_handle_jsonld", {"maxRows": 1}), ("ingest_arrow_handle", {"uri": f"sqlite:///{tmp_path}/x.db", "table": "t", "maxRows": 1})):
        assert "more memory than the server allows" in server.refused(name, {"handleId": HANDED, **arguments}, meta=bomb.meta)
    fine = peer(zeros, lambda: iter([pa.record_batch({"x": pa.array([1, 2], pa.int64())})]), options=pa.ipc.IpcWriteOptions(compression="zstd"))
    assert '{"x":2}' in text_of(server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=fine.meta))  # nothing of it is left behind


def test_an_export_holds_no_more_than_a_result(start, peer):
    """Only the start of a table is exported. What its rows bring along that is not in the document can be large, and counts."""
    server = start("--max-result-bytes", 10_000_000)
    schema = pa.schema([("subject", pa.string()), ("predicate", pa.string()), ("object", pa.string()), ("photo", pa.binary())], metadata={"jsonld:layout": "rdf_quads"})
    sent = []

    def rows(photo):
        for n in range(200):
            sent.append(n)
            yield pa.record_batch([[f"https://a.example/{n}"], ["https://a.example/after"], [f"https://a.example/{n + 1}"], [photo]], schema=schema)

    exported = server.ok("export_handle_jsonld", {"handleId": HANDED, "maxRows": 200}, meta=peer(schema, lambda: rows(b"x" * 1_000_000)).meta)
    document = json.loads(text_of(exported))
    assert 5 <= len(document) <= 10 and len(sent) < 60, (len(document), len(sent))  # some more are on their way when the reading stops
    assert f"the first {len(document)} rows of the table, and the table has more (what is read of it is limited by --max-result-bytes)" in exported["content"][1]["text"]
    assert "The first row alone takes more memory" in server.refused("export_handle_jsonld", {"handleId": HANDED}, meta=peer(schema, lambda: rows(b"x" * 11_000_000)).meta)


def test_messages_without_rows_come_to_an_end(server, tmp_path, peer):
    empty = pa.record_batch({"x": pa.array([], pa.int64())})

    def for_ever():
        while True:
            yield empty

    for name, arguments in (("export_handle_jsonld", {}), ("ingest_arrow_handle", {"uri": f"sqlite:///{tmp_path}/x.db", "table": "t"})):
        assert "messages without rows" in server.refused(name, {"handleId": HANDED, **arguments}, meta=peer(empty.schema, for_ever).meta)
    # A table without rows is one, whatever number of batches it comes in.
    none = peer(empty.schema, lambda: iter([empty] * 5))
    assert text_of(server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=none.meta)).endswith("[]}")


def test_a_proxy_is_not_asked_for_this_machine(start, peer):
    """gRPC sends loopback addresses to http_proxy too, which would look for the other server on its own machine."""
    closed = "http://127.0.0.1:1"
    server = start(env={"http_proxy": closed, "https_proxy": closed, "grpc_proxy": closed, "no_proxy": "", "no_grpc_proxy": ""})
    table = pa.record_batch({"x": pa.array([1], pa.int64())})
    assert server.ok("export_handle_jsonld", {"handleId": HANDED}, meta=peer(table.schema, lambda: iter([table])).meta)


def test_a_small_piece_of_memory_can_be_a_large_table(start, tmp_path, place):
    """Another server's table counts as what its rows take, and not as the size of the sealed memory that it is read from."""
    zeros = pa.table({"x": pa.nulls(20_000_000, pa.int64()).fill_null(0)})  # 160 MB
    with pa.ipc.new_file(tmp_path / "zeros.arrow", zeros.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
        writer.write_table(zeros)
    data = (tmp_path / "zeros.arrow").read_bytes()
    assert len(data) < 100_000
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000)
    with open(os.memfd_create("made here", os.MFD_ALLOW_SEALING), "wb") as sealed, socket.socket(socket.AF_UNIX) as shelf:
        sealed.write(data)
        sealed.flush()
        fcntl.fcntl(sealed, 1033, 0x2 | 0x4 | 0x8)  # F_ADD_SEALS: shrink, grow and write
        shelf.bind(str(place / "claim.sock"))
        shelf.listen()

        def give():
            claim = shelf.accept()[0]
            claim.recv(16)
            socket.send_fds(claim, [b"\0"], [sealed.fileno()])
            claim.close()

        threading.Thread(target=give, daemon=True).start()
        transport = {"kind": "shm-memfd", "udsAncillaryPath": str(place / "claim.sock"), "transferToken": "ab" * 16, "offsetBytes": 0, "lengthBytes": len(data)}
        envelope = {"version": "1.0.0", "handleId": HANDED, "integrity": {"algorithm": "sha256", "footerDigestHex": file_digest(data)}, "transport": transport}
        assert "more memory than the server allows" in server.refused("export_handle_jsonld", {"handleId": HANDED, "maxRows": 1}, meta={INPUTS: {HANDED: envelope}})


def test_a_scan_that_names_no_number_of_rows(server, tmp_path):
    table = pa.table({"x": pa.nulls(5_000_001, pa.bool_())})
    pa.parquet.write_table(table, tmp_path / "many.parquet")
    many = server.ok("scan_object_storage", {"uri": str(tmp_path / "many.parquet")})
    assert many["structuredContent"]["rowCount"] == 5_000_000 and "cut at maxRows=5000000" in text_of(many)


def test_old_handles_make_room_for_a_scan(start, tmp_path):
    """What scans read and what handles hold comes from one budget. A full one is no reason to refuse the next scan."""
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 40_000_000)
    half = 380_000  # rows, in 9 MB once they are read. To know that there are more, the reader goes on after them
    pa.parquet.write_table(numbers(2 * half), tmp_path / "big.parquet", row_group_size=half)
    handles = [server.ok("scan_object_storage", {"uri": str(tmp_path / "big.parquet"), "maxRows": half})["structuredContent"]["handleId"] for _ in range(8)]
    assert server.ok("export_handle_jsonld", {"handleId": handles[-1], "maxRows": 1})
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": handles[0]})  # the oldest went first


def test_old_results_make_room_for_a_scan(start, tmp_path, mysql):
    """So do results of a database whose columns had to be converted: that is done in the memory of the scans. MySQL's driver has decimals that few can read."""
    mysql("drop table if exists hundred")
    mysql("create table hundred (n int)")
    mysql("insert into hundred with recursive n as (select 0 as i union all select i + 1 from n where i < 99) select i from n")
    server = start("--max-result-bytes", 4_000_000, "--max-held-bytes", 8_000_000)
    prices = "select cast(a.n + 0.5 as decimal(10, 2)) as price from hundred a, hundred b, hundred c limit 200000"  # in 3.2 MB
    handles = [server.ok("query_database", {"uri": mysql.uri, "sql": prices})["structuredContent"]["handleId"] for _ in range(2)]
    pa.parquet.write_table(numbers(400_000).select(["id"]), tmp_path / "ids.parquet", compression="none", use_dictionary=False, row_group_size=100_000)
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "ids.parquet")})["structuredContent"]["rowCount"] == 400_000
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": handles[0]})


def test_the_first_rows_of_sqlite_are_no_more_than_fit(start, tmp_path):
    """Its driver has a batch in memory before anybody can count it. It is as large as the result may be, and no larger, whatever the rows are."""
    db = tmp_path / "wide.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (i integer)")
    count, wide = "with recursive n(i) as (select 0 union all select i + 1 from n limit 40000)", "hex(zeroblob(10000))"  # 800 MB
    for sql, more in ((f"{count} select i, case when i < 1100 then null else {wide} end as body from n", {}),  # a type that is settled late, so the question is asked twice
                      (f"{count} insert into t select i from n returning i, {wide} as body", {"maxRows": 10})):
        server = start("--max-result-bytes", 20_000_000)
        done = server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": sql, **more})
        assert done["structuredContent"]["truncated"] is True and [column["arrowType"] for column in done["structuredContent"]["columns"]] == ["int64", "string"]
        with open(f"/proc/{server.process.pid}/status") as status:
            peak = next(int(line.split()[1]) for line in status if line.startswith("VmHWM"))
        assert peak < 600_000, sql  # kB, of which a build with sanitizers takes most


def test_a_look_at_a_few_rows_drops_no_handle(start, tmp_path):
    """What handles may hold is theirs, also while somebody looks at files that would not fit beside them."""
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 40_000_000)
    (tmp_path / "large").mkdir()
    for n in range(4):
        pa.parquet.write_table(numbers(380_000), tmp_path / "large" / f"{n}.parquet")  # 9 MB once it is read
    held = [server.ok("scan_object_storage", {"uri": str(tmp_path / "large" / f"{n}.parquet")})["structuredContent"]["handleId"] for n in range(3)]
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "large"), "maxRows": 10})["structuredContent"]["rowCount"] == 10

    # Nor does it matter that files take much more memory than they say: these are small, and 8 MB each once they are read.
    (tmp_path / "small").mkdir()
    zeros = pa.table({"n": pa.array([0] * 1_000_000, pa.int64())})
    for n in range(16):
        with pa.ipc.new_file(tmp_path / "small" / f"{n}.arrow", zeros.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
            writer.write_table(zeros)
    for _ in range(4):
        assert server.ok("scan_object_storage", {"uri": str(tmp_path / "small"), "format": "ipc", "filter": {"n": 1}})["structuredContent"]["rowCount"] == 0
    for handle in held:
        assert server.ok("export_handle_jsonld", {"handleId": handle, "maxRows": 1})


def resident(server, what="VmRSS") -> float:
    """How much memory the server has, in MB: now, or with VmHWM the most that it ever had."""
    with open(f"/proc/{server.process.pid}/status") as status:
        return next(int(line.split()[1]) for line in status if line.startswith(what)) / 1024


@pytest.mark.parametrize("ending", ["released", "expired"])
@pytest.mark.parametrize("source", ["a file", "a database"])
def test_memory_of_handles_that_are_gone_goes_back(start, tmp_path, source, ending):
    """An allocator keeps what was freed for the next request, and the process stays as large as it ever was. The server gives it back, within ten seconds."""
    lease = 10 if ending == "expired" else 600  # all five below have to be there at one time, also on a slow machine
    server = start("--max-result-bytes", 100_000_000, "--max-held-bytes", 400_000_000, "--lease-seconds", lease)
    if source == "a file":  # in the memory of Arrow's pool
        pa.parquet.write_table(numbers(3_600_000), tmp_path / "big.parquet", row_group_size=100_000)  # 86 MB once it is read
        make = lambda rows: server.ok("scan_object_storage", {"uri": str(tmp_path / "big.parquet"), "maxRows": rows, "previewRows": 0})
    else:  # in that of a driver, which Arrow's pool knows nothing about
        rows_of = "with recursive n(i) as (select 0 union all select i + 1 from n limit {}) select i, hex(randomblob(40)) as body from n"  # 95 MB of them
        make = lambda rows: server.ok("query_database", {"uri": "sqlite://", "sql": rows_of.format(rows // 4), "previewRows": 0})

    def gone(made, ending="released"):
        if ending == "released":
            assert server.result("io.github.josaum/arrow/release", {"handleIds": [each["structuredContent"]["handleId"] for each in made]})["released"] == len(made)
        else:
            time.sleep(lease)

    # What a server has that holds nothing, once it has done this before: the driver is loaded, and the threads are there.
    gone([make(1000)])
    time.sleep(3)
    idle = resident(server)
    made = [make(3_600_000) for _ in range(5)]  # the first of them has to go for the last
    full = resident(server)
    assert full > idle + 300 or not SIZES_TELL, (idle, full)
    gone(made[1:], ending)
    # Four fifths of it at least. How near it comes to what it was depends on the allocator: with Arrow's own it is within
    # 15% and 8 MB. With glibc's the end of each of its heaps stays, which the server holds to 4 MiB for each of eight
    # heaps: 48 MB at most here. When it let a heap keep 32 MiB, this failed about one time in twenty-five.
    most, seen = idle + (full - idle) / 5, []

    def back() -> bool:
        seen.append(resident(server))
        return seen[-1] <= most or not SIZES_TELL

    try:
        until(back, seconds=10, pause=0.25)
    finally:
        print(f"resident MB: idle {idle:.0f}, with the handles {full:.0f}, after them {min(seen):.0f} (may be {most:.0f})")


@pytest.mark.parametrize("quotation", ['"""', "'''"])
def test_profile_multiline_values_are_not_duckdb_options(start, tmp_path, need, quotation):
    need("duckdb")
    (tmp_path / "lake.toml").write_text(
        'profile_version = 1\ndriver = "duckdb"\n'
        f'note = {quotation}\nmemory_limit = "3GiB"\ntemp_directory = "/not-an-option"\n{quotation}\n'
        '[Options]\npath = ":memory:"\n'
    )
    server = start("--max-result-bytes", 100_000_000, env={"ADBC_PROFILE_PATH": str(tmp_path)})
    settings = "select name || '=' || value as setting from duckdb_settings() where name in ('memory_limit', 'temp_directory') order by name"
    assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(
        server.ok("query_database", {"uri": "profile://lake", "sql": settings})
    )


@pytest.mark.parametrize("locked", [False, True])
@pytest.mark.parametrize("memory_option", ["memory_limit", "max_memory"])
def test_inline_profile_options_are_preserved(start, tmp_path, need, locked, memory_option):
    need("duckdb")
    lock = ", lock_configuration = 'true'" if locked else ""
    (tmp_path / "lake.toml").write_text(
        f"profile_version = 1\ndriver = 'duckdb'\nOptions = {{ path = ':memory:', {memory_option} = '100MB', temp_directory = ''{lock} }}\n"
    )
    server = start("--max-result-bytes", 200_000_000, env={"ADBC_PROFILE_PATH": str(tmp_path)})
    settings = "select name || '=' || value as setting from duckdb_settings() where name in ('memory_limit', 'temp_directory') order by name"
    assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(
        server.ok("query_database", {"uri": "profile://lake", "sql": settings})
    )


def test_concurrent_profiles_keep_their_own_options(start, tmp_path, need):
    need("duckdb")
    (tmp_path / "small.toml").write_text(
        "profile_version = 1\ndriver = 'duckdb'\nOptions = { path = ':memory:', memory_limit = '100MB', temp_directory = '' }\n"
    )
    (tmp_path / "default.toml").write_text(
        "profile_version = 1\ndriver = 'duckdb'\nnote = '''\nmemory_limit = '100MB'\ntemp_directory = ''\n'''\n[Options]\npath = ':memory:'\n"
    )
    server = start("--max-result-bytes", 200_000_000, "--max-held-bytes", 2_000_000_000, env={"ADBC_PROFILE_PATH": str(tmp_path)})
    sql = "select name || '=' || value as setting from duckdb_settings() where name in ('memory_limit', 'temp_directory') order by name"
    for name in ("small", "default"):
        server.ok("query_database", {"uri": f"profile://{name}", "sql": sql})  # learn each profile before concurrent opens
    requests = {
        server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"profile://{name}", "sql": sql}}): name
        for name in ("small", "default", "small", "default")
    }
    for request, answer in answers_to(server, requests).items():
        expected = "95.3 MiB" if requests[request] == "small" else "190.7 MiB"
        assert f'{{"setting":"memory_limit={expected}"}}\n{{"setting":"temp_directory="}}' in text_of(answer)


def test_duckdb_has_a_share_of_the_memory_and_no_more(start, tmp_path, need, monkeypatch):
    """DuckDB runs in this process. Left to itself it takes four fifths of the machine's memory, and then writes what does not fit into a directory .tmp where the server was started."""
    need("duckdb")
    monkeypatch.chdir(tmp_path)  # so that is where the server is started
    sort = {"sql": "select i, md5(i::varchar) as h from range(6000000) t(i) order by h", "maxRows": 10}  # 400 MB to put in order
    settings = "select name || '=' || value as setting from duckdb_settings() where name in ('memory_limit', 'temp_directory') order by name"
    for allowed in ("*", "duckdb://"):  # with the second, DuckDB may not open what it likes, and its settings for that cannot be changed
        server = start("--max-result-bytes", 100_000_000, "--allow", allowed, everything=False)
        for uri in ("duckdb://", f"duckdb://{tmp_path}/own.duckdb"):
            said = server.refused("query_database", {"uri": uri, **sort}, timeout=300)
            assert "Out of Memory Error" in said and "This server gave DuckDB 100.0 MB for this call" in said and "\n" not in said, said
            assert '{"answer":42}' in text_of(server.ok("query_database", {"uri": uri, "sql": "select 42 as answer"}))
            assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(server.ok("query_database", {"uri": uri, "sql": settings}))
        assert resident(server, "VmHWM") < 400 or not SIZES_TELL, resident(server, "VmHWM")  # 95 MB of it are the server and DuckDB with nothing to do
        assert [name for name in os.listdir(tmp_path) if name.endswith(".tmp")] == []

    # Statements before the one that fails have run. The answer says so, or they would be sent again.
    kept = f"duckdb://{tmp_path}/kept.duckdb"
    said = server.refused("query_database", {"uri": kept, "sql": "create table t as select 1 as n; " + sort["sql"], **{k: v for k, v in sort.items() if k != "sql"}}, timeout=300)
    assert "Out of Memory Error" in said and "what they changed stays" in said, said
    assert '{"n":1}' in text_of(server.ok("query_database", {"uri": kept, "sql": "from t"}))
    # SQL cannot give it more, or a directory: that is what its own error says to do.
    for sql in ("set memory_limit = '90GB'; select 1", "SET GLOBAL \"max_memory\" = '90GB'", "pragma temp_directory='/tmp'", "select 1; reset memory_limit"):
        assert "is for this server to say" in server.refused("query_database", {"uri": "duckdb://", "sql": sql}), sql
    for sql in ("/* a /* b */ select */ set memory_limit = '90GB'; select 1", "set /* /* ; */ ; */ memory_limit = '90GB'; select 1", "select 1 -- \r; set memory_limit = '90GB'"):  # DuckDB would run these
        assert "is for this server to say" in server.refused("query_database", {"uri": "duckdb://", "sql": sql}), sql
    for sql in ("set threads = 1; select 42 as answer", "set threads = 1; select 42 as answer, current_setting('memory_limit') as most"):
        assert '"answer":42' in text_of(server.ok("query_database", {"uri": "duckdb://", "sql": sql})), sql
    # Calls that open one file at one time have one database there. Its limit is theirs together, and not in each other's way.
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"duckdb://{tmp_path}/own.duckdb", "sql": "select count(*) as n from range(3000000) t(i)"}}) for _ in range(6)]
    answers = {answer["id"]: answer["result"] for answer in (server.read(60) for _ in calls)}
    assert all('{"n":3000000}' in text_of(answers[call]) for call in calls), answers

    # Behind a profile it is the same DuckDB. What the profile says about its memory is the operator's, and stays.
    (tmp_path / "lake.toml").write_text('profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = ":memory:"\n')
    (tmp_path / "pond.toml").write_text('profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = ":memory:"\nmemory_limit = "3GiB"\n')
    (tmp_path / "mere.toml").write_text('profile_version = 1\ndriver = "duckdb"\n# no memory_limit = and no temp_directory\n# memory_limit = "3GiB"\n\n[Options]\npath = ":memory:"  # max_memory = "3GiB"\n')
    server = start("--max-result-bytes", 100_000_000, env={"ADBC_PROFILE_PATH": str(tmp_path)})
    assert "Out of Memory Error" in server.refused("query_database", {"uri": "profile://lake", **sort}, timeout=300)
    assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(server.ok("query_database", {"uri": "profile://lake", "sql": settings}))
    assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(server.ok("query_database", {"uri": "profile://mere", "sql": settings}))  # a comment is no setting
    assert '{"setting":"memory_limit=3.0 GiB"}\n{"setting":"temp_directory="}' in text_of(server.ok("query_database", {"uri": "profile://pond", "sql": settings}))
    # A profile may keep this server from changing the directory. Then nothing may be written to it. One that locks all settings is refused, unless it has both itself.
    for name, more in (("closed", 'enable_external_access = "false"'), ("locked", 'lock_configuration = "true"'), ("ready", 'lock_configuration = "true"\nmemory_limit = "100MB"\ntemp_directory = ""')):
        (tmp_path / f"{name}.toml").write_text(f'profile_version = 1\ndriver = "duckdb"\n\n[Options]\npath = ":memory:"\n{more}\n')
    closed, ready = (server.refused("query_database", {"uri": f"profile://{name}", **sort}, timeout=300) for name in ("closed", "ready"))
    assert "Out of Memory Error" in closed and "This server gave DuckDB 100.0 MB" in closed, closed
    assert "Out of Memory Error" in ready and "This server gave" not in ready, ready  # that limit is the profile's
    assert "keep this server from limiting the memory" in server.refused("query_database", {"uri": "profile://locked", "sql": "select 1"})
    assert '{"setting":"memory_limit=95.3 MiB"}\n{"setting":"temp_directory="}' in text_of(server.ok("query_database", {"uri": "profile://ready", "sql": settings}))
    assert [name for name in os.listdir(tmp_path) if name.endswith(".tmp")] == []


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="requires process descriptor inspection")
def test_duckdb_hard_links_share_one_engine_limit(start, tmp_path, need):
    need("duckdb")
    server = start("--max-result-bytes", 100_000_000, "--max-held-bytes", 100_000_000)
    database, alias = tmp_path / "database.duckdb", tmp_path / "alias.duckdb"
    server.ok("query_database", {"uri": f"duckdb://{database}", "sql": "select 1"})
    os.link(database, alias)

    def database_is_open():
        directory = f"/proc/{server.process.pid}/fd"
        for fd in os.listdir(directory):
            try:
                if os.path.samefile(f"{directory}/{fd}", database):
                    return True
            except OSError:  # a descriptor can close while the directory is read
                pass
        return False

    until(lambda: not database_is_open())
    slow = server.post("tools/call", {"name": "query_database", "arguments": {
        "uri": f"duckdb://{database}", "sql": "select sum(length(md5(i::varchar))) from range(1000000000) t(i)",
    }})
    second = None
    try:
        until(database_is_open)
        second = server.post("tools/call", {"name": "query_database", "arguments": {
            "uri": f"duckdb://{alias}", "sql": "select current_setting('memory_limit') as most",
        }})
        answer = server.read(timeout=30)
        assert answer["id"] == second and "error" not in answer, answer
        assert '"most":"95.3 MiB"' in text_of(answer["result"])
    finally:
        for call in (slow, second):
            if call is not None:
                server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})


def test_sqlite_has_a_share_of_the_memory_and_no_more(start, tmp_path):
    """A database in memory is all in memory, and one statement can put into it whatever it likes. SQLite counts what it has taken, for all its connections together."""
    server = start("--max-result-bytes", 20_000_000)  # SQLite has 64 MB, whatever that says
    fill = "create table t as with recursive n(i) as (select 0 union all select i + 1 from n limit 300) select i, randomblob(1000000) as b from n"  # 300 MB
    said = server.refused("query_database", {"uri": "sqlite://", "sql": fill})
    assert "out of memory" in said and "This server gives SQLite 64.0 MB for all that it does at one time." in said, said
    assert '{"answer":42}' in text_of(server.ok("query_database", {"uri": "sqlite://", "sql": "select 42 as answer"}))
    # It is one limit for the process, and SQLite lets a statement lower it: no call could do anything then until the server is started again.
    for sql in ("pragma hard_heap_limit = 1", "PRAGMA main.soft_heap_limit(1)"):
        assert "is for this server to say" in server.refused("query_database", {"uri": "sqlite://", "sql": sql})
    assert '{"hard_heap_limit":64000000}' in text_of(server.ok("query_database", {"uri": "sqlite://", "sql": "pragma hard_heap_limit"}))
    # A file is not in memory, but for the 2 MB of it that each connection keeps. The same rows go into one.
    stored = f"sqlite:///{tmp_path}/stored.db"
    assert "It returned no table." in text_of(server.ok("query_database", {"uri": stored, "sql": fill}))
    assert '{"cache_size":-2000}' in text_of(server.ok("query_database", {"uri": stored, "sql": "pragma cache_size"}))
    assert '{"rows":300,"bytes":300000000}' in text_of(server.ok("query_database", {"uri": stored, "sql": "select count(*) as rows, sum(length(b)) as bytes from t"}))
    assert resident(server, "VmHWM") < 200 or not SIZES_TELL, resident(server, "VmHWM")  # 45 MB of it are the server with nothing to do


def test_scans_that_do_not_fit_side_by_side_take_turns(start, tmp_path):
    """Whether a scan works does not depend on what else is asked for at that moment."""
    table = pa.table({"n": pa.array(range(1_500_000), pa.int64())})  # 12 MB in one record batch, and there is memory for two of them
    with pa.ipc.new_file(tmp_path / "one.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start("--max-result-bytes", 14_000_000, "--max-held-bytes", 14_000_000)
    calls = [server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": str(tmp_path / "one.arrow"), "previewRows": 0}}) for _ in range(16)]
    got = answers_to(server, calls)
    assert [text_of(result) for result in got.values() if result.get("isError")] == []
    assert {result["structuredContent"]["rowCount"] for result in got.values()} == {table.num_rows}


def test_csv_files_that_do_not_fit_side_by_side_take_turns(start, tmp_path):
    """Arrow's CSV parser ends the process when it is refused memory. Here there is not enough for all of these at once, in the middle of a file."""
    rows = 600_000
    table = pa.table({"n": pa.array(range(rows), pa.int64()), "text": pa.array([f"row {n}" for n in range(rows)])})  # 11 MB as text, and 18 as Arrow
    (tmp_path / "many").mkdir()
    pa.csv.write_csv(table, tmp_path / "one.csv")
    for part in range(4):
        pa.csv.write_csv(table.slice(part * 150_000, 150_000), tmp_path / "many" / f"{part}.csv")
    server = start("--max-result-bytes", 20_000_000, "--max-held-bytes", 20_000_000)
    calls = [server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": str(tmp_path / name), "format": "csv", "previewRows": 0}}) for name in ("one.csv", "many") * 8]
    got = answers_to(server, calls)
    assert [text_of(result) for result in got.values() if result.get("isError")] == []
    assert {result["structuredContent"]["rowCount"] for result in got.values()} == {rows}
    # Where there is not enough for one, it is refused, and the server is still there.
    small = start("--max-result-bytes", 2_000_000, "--max-held-bytes", 2_000_000)
    assert "more memory than the server allows (4.0 MB" in small.refused("scan_object_storage", {"uri": str(tmp_path / "one.csv")})
    assert small.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})


WORDY = "with recursive n(i) as (select 0 union all select i + 1 from n limit 50000) select i as {} from n"
NO_WAY = {EXT: {"version": "1.0.0", "transports": []}}  # a client that gets rows in the message or not at all


def test_rows_in_a_message_count_until_it_is_sent(start, tmp_path):
    """A table can be a hundred times as large in JSON as it is in Arrow, and a client may be slow to read it."""
    reading, writing = os.pipe()
    trace = tmp_path / "memory.trace"
    server = start("--max-result-bytes", 30_000_000, "--max-held-bytes", 30_000_000, env={"ARROW_MCP_MEMORY_TRACE": str(trace)}, stdout=writing)
    os.close(writing)
    count = lambda: int(trace.read_text().split("\n")[-2].split("pool=")[1].split()[0]) if trace.exists() and "\n" in trace.read_text() else 0
    for _ in range(3):
        server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": WORDY.format("x" * 200), "previewRows": 0}}, meta=NO_WAY)
    until(lambda: count() > 30_000_000)  # three answers of 10.5 MB
    with os.fdopen(reading, "rb") as lines:
        answers = [json.loads(lines.readline()) for _ in range(3)]
        for answer in answers:
            rows = answer["result"]["structuredContent"]["rows"]
            assert len(rows) == 50_000 and rows[0] == {"x" * 200: 0} and rows[-1] == {"x" * 200: 49_999}
        until(lambda: 0 < count() < 3_000_000)  # what is left are the handles


def test_rows_that_there_is_no_memory_for_in_a_message(start, tmp_path):
    """A question is then refused. A statement that has changed data is not said to have failed."""
    file = f"sqlite:///{tmp_path}/t.db"
    server = start("--max-result-bytes", 4_000_000, "--max-held-bytes", 4_000_000)
    wordy = WORDY.format("x" * 200)
    said = server.refused("query_database", {"uri": "sqlite://", "sql": wordy}, meta=NO_WAY)
    assert "more memory than the server allows (8.0 MB" in said
    assert server.ok("query_database", {"uri": file, "sql": "create table t (i integer)"})
    changed = server.ok("query_database", {"uri": file, "sql": wordy.replace("select i as", "insert into t select i from n where true returning i as").removesuffix(" from n")}, meta=NO_WAY)
    assert "not in this message, because the memory of this server is full" in text_of(changed) and "rows" not in changed["structuredContent"]
    assert changed["structuredContent"]["rowCount"] == 50_000
    assert '{"c":50000}' in text_of(server.ok("query_database", {"uri": file, "sql": "select count(*) as c from t"}))
    # With another way to get the rows, they do not have to be in the message.
    assert server.ok("query_database", {"uri": "sqlite://", "sql": wordy}, meta={EXT: {"version": "1.0.0", "transports": ["flight-uds", "flight-grpc"], "inlineThresholdBytes": 1 << 21}})
    # And one row can be most of a message.
    long = server.ok("query_database", {"uri": "sqlite://", "sql": "select hex(zeroblob(1500000)) as x"}, meta=NO_WAY)
    assert long["structuredContent"]["rows"] == [{"x": "0" * 3_000_000}]


def test_a_result_that_ends_for_want_of_memory(start, warehouse):
    """A question is refused when there is no memory for its rows, as a scan is. To show the first ones would depend on what else the server holds."""
    source = warehouse(1)
    # One batch, and 12 MB when this server has made it decimal128. A copy of 10 MB does not fit beside that.
    prices = pa.table({"price": pa.array(range(750_000), pa.int32()).cast(pa.decimal64(18, 0))})
    source.schema, source.do_get = prices.schema, lambda context, ticket: flight.RecordBatchStream(prices)
    server = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000)
    asked = {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": "select price"}
    assert "more memory than the server allows (20.0 MB" in server.refused("query_database", asked)
    assert server.ok("query_database", {**asked, "maxRows": 1000})["structuredContent"]["rowCount"] == 1000
    # The rows that are wanted are enough, also where the batch that they come in does not fit at all.
    numbers = pa.table({"price": pa.array(range(1_500_000), pa.int64())})  # 12 MB, and no other type is made of it here
    source.schema, source.do_get = numbers.schema, lambda context, ticket: flight.RecordBatchStream(numbers)
    small = start("--max-result-bytes", 4_000_000, "--max-held-bytes", 4_000_000)
    assert small.ok("query_database", {**asked, "maxRows": 1})["structuredContent"]["rowCount"] == 1
    source.schema, source.do_get = prices.schema, lambda context, ticket: flight.RecordBatchStream(prices)
    # A statement that changes data has run. It is not said to have failed: the answer has no rows, or the first ones, and says why.
    changed = server.ok("query_database", {**asked, "sql": "insert into prices values (1) returning price"})
    assert changed["structuredContent"]["truncated"] is True and "the memory of this server is full" in text_of(changed) and "limit" not in text_of(changed)
    assert "changes remain" in text_of(changed) and "ask again" not in text_of(changed)


def test_compressed_csv_prefixes_do_not_prefetch_whole_files(start, tmp_path):
    """Each decoded prefix is accounted for without retaining the rest of every compressed file."""
    for n in range(4):
        with gzip.open(tmp_path / f"{n}.csv.gz", "wt") as file:
            file.write("n,body\n")
            file.write(("1," + "x" * 1000 + "\n") * 20_000)
    server = start("--max-result-bytes", 4_000_000, "--max-held-bytes", 4_000_000)
    made = server.ok("scan_object_storage", {"uri": str(tmp_path), "format": "csv", "maxRows": 1})
    assert made["structuredContent"]["rowCount"] == 1
    assert '{"n":1,"body":"xxx' in text_of(made)


def test_descriptors_are_left_for_everything_else(start):
    """A handle in shared memory keeps a descriptor. Without any left, no driver can be loaded and no file opened."""
    server = start("--inline-threshold", 0, descriptors=128)
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    made = [server.ok("query_database", {"uri": "sqlite://", "sql": f"select {n} as n"}, meta=offer) for n in range(150)]
    assert fetch(made[-1]["_meta"][EXT]).to_pylist() == [{"n": 149}]
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": made[0]["structuredContent"]["handleId"]})


def test_claims_wait_for_descriptors(start):
    """When there are none, a claim is taken up as soon as there is one. Until then the server does not try again and again without a pause."""
    server = start("--inline-threshold", 0, descriptors=128)
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    envelopes = [server.ok("query_database", {"uri": "sqlite://", "sql": f"select {n} as n"}, meta=offer)["_meta"][EXT] for n in range(64)]
    with contextlib.ExitStack() as idle:  # these connect, and say nothing
        for _ in range(60):
            idle.enter_context(socket.socket(socket.AF_UNIX)).connect(envelopes[0]["transport"]["udsAncillaryPath"])
        until(lambda: len(os.listdir(f"/proc/{server.process.pid}/fd")) == 128)

        def computed() -> float:  # for how many seconds the server has done so
            with open(f"/proc/{server.process.pid}/stat") as stat:
                return sum(map(int, stat.read().rsplit(")", 1)[1].split()[11:13])) / os.sysconf("SC_CLK_TCK")

        before = computed()
        time.sleep(1)
        assert computed() - before < 0.5
    assert fetch(envelopes[-1]).to_pylist() == [{"n": 63}]


def test_the_server_takes_the_descriptors_it_may_have():
    """The limit that a login sets is a low one, which every process may raise for itself. Half of the descriptors are for handles."""
    limits = lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (256, 4096))
    with subprocess.Popen([str(BINARY)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, preexec_fn=limits) as process:
        process.stdin.write(b'{"jsonrpc":"2.0","id":1,"method":"ping"}\n')
        process.stdin.flush()
        assert process.stdout.readline() == b'{"jsonrpc":"2.0","id":1,"result":{}}\n'
        assert resource.prlimit(process.pid, resource.RLIMIT_NOFILE) == (4096, 4096)


def test_a_call_that_is_cancelled_before_its_turn_does_not_run(server, tmp_path, gate):
    """Nobody waits for it any more, and nobody would learn that it has changed something."""
    db = tmp_path / "queue.db"
    server.ok("query_database", {"uri": f"sqlite:///{db}", "sql": "create table t (a)"})
    held = gate()
    for _ in range(8):  # as many as run at a time
        server.post("tools/call", held.query)
        assert held.waiting.acquire(timeout=60)
    insert = server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{db}", "sql": "insert into t values (1)"}})
    server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": insert}})
    held.open.set()
    answered = {server.read()["id"] for _ in range(8)}
    assert insert not in answered and server.close() == 0  # which waits for every call there is
    with sqlite3.connect(db) as connection:
        assert connection.execute("select count(*) from t").fetchall() == [(0,)]


def test_a_call_keeps_the_handle_it_names(server):
    """A call may wait for its turn. What happens to its handle after it was sent does not matter to it."""
    handle = server.ok("query_database", {"uri": "sqlite://", "sql": "select 7 as n"})["structuredContent"]["handleId"]
    slow = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000000) select count(*) as c from n"
    calls = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": slow}}) for _ in range(8)]
    export = server.post("tools/call", {"name": "export_handle_jsonld", "arguments": {"handleId": handle}})
    release = server.post("io.github.josaum/arrow/release", {"handleIds": [handle]})
    got = answers_to(server, [*calls, export, release])
    assert got[release]["released"] == 1 and '{"n":7}' in text_of(got[export])
    assert "Unknown or expired" in server.refused("export_handle_jsonld", {"handleId": handle})


def test_a_table_that_is_being_fetched_is_not_dropped_for_a_scan(start, tmp_path):
    """Its memory is in use until the client has the rows. To drop the handle would give nothing back, and it would go before others that can."""
    megabytes = lambda count: pa.table({"x": pa.array([b"x" * (1 << 20)] * count)})
    for name, table, rows in (("held", megabytes(32), 1), ("whole", megabytes(60), 60)):
        with pa.ipc.new_file(tmp_path / f"{name}.arrow", table.schema) as writer:
            writer.write_table(table.combine_chunks(), max_chunksize=rows)
    server = start("--max-result-bytes", 40 << 20, "--max-held-bytes", 75 << 20)
    fetched, other = (server.ok("scan_object_storage", {"uri": str(tmp_path / "held.arrow")})["structuredContent"] for _ in range(2))
    reader = flight.connect(fetched["flightLocation"]).do_get(flight.Ticket(fetched["handleId"].encode()))
    assert reader.read_chunk().data.num_rows == 1  # and then the client pauses
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "whole.arrow"), "maxRows": 1, "previewRows": 0})  # takes more than is free
    assert "Unknown or expired" in server.error("io.github.josaum/arrow/extendLease", {"handleId": other["handleId"]})["message"]
    assert server.result("io.github.josaum/arrow/extendLease", {"handleId": fetched["handleId"]}) and reader.read_all().num_rows == 31


def test_a_table_that_is_being_fetched_is_the_last_to_go(start, tmp_path):
    """New results push out the oldest handles, but first those that nobody is fetching. Who is fetching one that has to go gets all of it."""
    table = pa.table({"x": pa.array([b"x" * (1 << 20)] * 20)})
    with pa.ipc.new_file(tmp_path / "t.arrow", table.schema) as writer:
        writer.write_table(table.combine_chunks(), max_chunksize=1)
    server = start("--max-result-bytes", 60 << 20, "--max-held-bytes", 45 << 20)  # two of them
    make = lambda: server.ok("scan_object_storage", {"uri": str(tmp_path / "t.arrow")})["structuredContent"]
    there = lambda made: "error" not in server.request("io.github.josaum/arrow/extendLease", {"handleId": made["handleId"]})

    def begin(made):  # with a window that does not grow, so that the rest stays with the server
        client = flight.connect(made["flightLocation"], generic_options=[("grpc.http2.bdp_probe", 0), ("grpc.http2.lookahead_bytes", 1 << 16)])
        reader = client.do_get(flight.Ticket(made["handleId"].encode()))
        assert reader.read_chunk().data.num_rows == 1
        return reader

    first, second = make(), make()
    reader = begin(first)
    third = make()
    assert [there(made) for made in (first, second, third)] == [True, False, True]
    other = begin(third)
    fourth = make()  # both are being fetched, so the older goes
    assert [there(made) for made in (first, third, fourth)] == [False, True, True]
    assert reader.read_all().num_rows == other.read_all().num_rows == 19


def test_a_client_that_has_stopped_fetching(start, tmp_path):
    """The rows wait for it for as long as a lease lasts. After that they go when their memory is needed, and it is told so."""
    megabytes = lambda count: pa.table({"x": pa.array([b"x" * (1 << 20)] * count)})
    for name, table, rows in (("held", megabytes(32), 1), ("whole", megabytes(60), 60)):
        with pa.ipc.new_file(tmp_path / f"{name}.arrow", table.schema) as writer:
            writer.write_table(table.combine_chunks(), max_chunksize=rows)
    server = start("--max-result-bytes", 40 << 20, "--max-held-bytes", 40 << 20, "--lease-seconds", 1)
    held = server.ok("scan_object_storage", {"uri": str(tmp_path / "held.arrow")})["structuredContent"]
    # A client whose window does not grow: otherwise gRPC may have all the rows before anything is asked of them.
    slow = flight.connect(held["flightLocation"], generic_options=[("grpc.http2.bdp_probe", 0), ("grpc.http2.lookahead_bytes", 1 << 16)])
    reader = slow.do_get(flight.Ticket(held["handleId"].encode()))
    assert reader.read_chunk().data.num_rows == 1
    whole = {"uri": str(tmp_path / "whole.arrow"), "maxRows": 1, "previewRows": 0}
    assert "more memory than the server allows" in server.refused("scan_object_storage", whole)  # it may still be on its way
    until(lambda: not server.tool("scan_object_storage", whole).get("isError"), pause=0.2)
    with pytest.raises(flight.FlightUnavailableError, match="their memory was needed"):
        reader.read_all()


def test_a_driver_that_prints(start, tmp_path):
    """Drivers are other people's code, and stdout belongs to the protocol. What they print goes to stderr."""
    library = next(iter(BINARY.parent.glob("libnoisy_driver.*")), None)
    if library is None:
        pytest.skip("cpp/build has no libnoisy_driver: it is built with the server")
    (tmp_path / "noisy.toml").write_text(f'manifest_version = 1\nname = "noisy"\nversion = "1.0.0"\n\n[Driver]\nentrypoint = "NoisyDriverInit"\nshared = "{library}"\n')
    server = start(env={"ADBC_DRIVER_PATH": str(tmp_path)})
    assert "this driver only prints" in server.refused("query_database", {"uri": "noisy://x", "sql": "select 1"})  # the first line there is
    assert server.result("ping", modern=False) == {} and "hello, stdout" in server.stderr()


def test_a_client_that_reads_slowly(start):
    """The pipe to it is full most of the time, and may have been set not to wait. Every line arrives whole all the same."""
    reading, writing = os.pipe()
    os.set_blocking(writing, False)
    server = start(stdout=writing)
    os.close(writing)
    for _ in range(200):
        server.post("tools/list")
    server.process.stdin.close()
    with os.fdopen(reading, "rb") as lines:
        assert [json.loads(line)["id"] for line in lines] == list(range(1, 201))
    assert server.process.wait(20) == 0


def stuck(reading: int):
    """Whether answers have filled the pipe that ends at `reading`: what waits in it does not grow any more."""
    seen = []

    def full() -> bool:
        seen.append(struct.unpack("i", fcntl.ioctl(reading, termios.FIONREAD, b"\0" * 4))[0])
        return seen[-1] > 32_000 and seen[-20:] == [seen[-1]] * 20

    return full


@pytest.mark.parametrize("ending", ["a signal", "the end of the input"])
def test_a_client_that_has_stopped_reading(start, ending):
    """An answer is stuck in the pipe, and with it the thread that reads the input. The server hears all the same that it is to leave."""
    reading, writing = os.pipe()
    server = start("--drain-seconds", 1, stdout=writing)
    os.close(writing)
    for _ in range(40):
        server.post("tools/list")
    until(stuck(reading))
    if ending == "a signal":
        server.process.terminate()
    else:
        server.process.stdin.close()
    assert server.process.wait(20) == 0
    os.close(reading)


def test_nothing_begins_after_a_signal(start, tmp_path):
    """The server may have read a request and not come to it yet. Who sends a signal does not expect that to be carried out."""
    db = tmp_path / "late.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (a)")
    reading, writing = os.pipe()
    server = start(stdout=writing)
    os.close(writing)
    insert = {"name": "query_database", "arguments": {"uri": f"sqlite:///{db}", "sql": "insert into t values (1)"}}
    server.send("\n".join(json.dumps({"jsonrpc": "2.0", "id": n, "method": "tools/list" if n < 40 else "tools/call", "params": insert if n >= 40 else {}}) for n in range(45)))
    until(stuck(reading))
    server.process.terminate()
    assert server.process.wait(20) == 0 and "still running" not in server.stderr()  # nothing was
    with sqlite3.connect(db) as connection:
        assert connection.execute("select count(*) from t").fetchall() == [(0,)]
    os.close(reading)


def test_many_claims_at_one_moment(start):
    """They wait until the server has time for them, which here it has only when all of them have come."""
    server = start("--inline-threshold", 0)
    transport = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as n"}, meta={EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}})["_meta"][EXT]["transport"]
    token = bytes.fromhex(transport["transferToken"])
    waiting = []
    server.process.send_signal(signal.SIGSTOP)
    try:
        for _ in range(100):  # all of them connect before any of them says what it wants
            waiting.append(socket.socket(socket.AF_UNIX))
            waiting[-1].settimeout(30)
            waiting[-1].connect(transport["udsAncillaryPath"])
    finally:
        server.process.send_signal(signal.SIGCONT)
    answers = []
    for claim in waiting:
        claim.sendall(token)
    for claim in waiting:
        data, descriptors, _, _ = socket.recv_fds(claim, 1, 1)
        answers.append((data, len(descriptors)))
        for descriptor in descriptors:
            os.close(descriptor)
        claim.close()
    assert answers == [(b"\0", 1)] * 100


def test_a_lost_partition_ends_the_query(server, warehouse):
    """The other partitions are not read to their end first: nobody is going to use them."""
    source = warehouse(4)
    released = threading.Event()
    whole = source.do_get

    def do_get(context, ticket):
        if ticket.ticket == b"part-0":
            until(lambda: len(source.fetched) >= 1)
            raise flight.FlightServerError("this partition was lost")
        first = pa.record_batch({"part": pa.array([1], pa.int32()), "i": pa.array([1], pa.int64())})

        def slowly():
            source.fetched.append(ticket)
            yield first
            released.wait(60)
            yield first

        return flight.GeneratorStream(source.schema, slowly())

    source.do_get = do_get
    try:
        assert "this partition was lost" in server.refused("query_database", {"uri": f"flightsql://127.0.0.1:{source.port}", "sql": "select 1"}, timeout=30)
    finally:
        released.set()
        source.do_get = whole


def cancel(server, *calls):
    for call in calls:
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
    assert server.result("ping", modern=False) == {}  # by now they have been heard


class Door(Relay):
    """A relay that keeps every message with `text` in it, until it is opened."""

    def __init__(self, port, text: bytes = b"\0 never"):
        self.text, self.shut, self.opened, self.kept, self.gone = text, threading.Event(), threading.Event(), 0, 0
        super().__init__(port)

    def pump(self, one, other):
        try:
            while data := one.recv(1 << 16):
                if self.text in data and not self.opened.is_set():
                    self.kept += 1
                    self.shut.set()
                    self.opened.wait()
                other.sendall(data)
            self.gone += 1
            other.shutdown(socket.SHUT_WR)
        except OSError:
            pass


@pytest.fixture
def door():
    """Puts doors in front of services on this machine: gives one, and the URI that leads through it."""
    made = []

    def make(uri: str, **options):
        port = uri.partition("127.0.0.1:")[2].partition("/")[0]
        made.append(Door(int(port), **options))
        return made[-1], uri.replace(f"127.0.0.1:{port}/", f"127.0.0.1:{made[-1].port}/")

    yield make
    for each in made:
        each.opened.set()
        each.door.close()


def sleeping(database, name: str) -> int:
    """How many statements of this name are asleep in PostgreSQL."""
    return database.run(f"select count(*) from pg_stat_activity where query like '%pg_sleep(600)%as {name}%' and state = 'active' and pid <> pg_backend_pid()")[0][0]


def test_a_database_that_hangs_keeps_no_other_call_from_being_stopped(server, postgresql, door):  # noqa: F811
    """When a database does not answer, users press stop. It does not answer that either, and calls to others are told to stop all the same."""
    way, through = door(postgresql.uri)
    asleep = lambda uri, name: server.post("tools/call", {"name": "query_database", "arguments": {"uri": uri, "sql": f"select pg_sleep(600) as {name}"}})
    hanging = [asleep(through, "hanging") for _ in range(6)]
    until(lambda: sleeping(postgresql, "hanging") == 6)
    way.text = b""  # which every message has in it
    cancel(server, *hanging)
    other = asleep(postgresql.uri, "healthy")
    until(lambda: sleeping(postgresql, "healthy") == 1)
    cancel(server, other)
    until(lambda: sleeping(postgresql, "healthy") == 0)
    assert way.shut.is_set() and sleeping(postgresql, "hanging") == 6
    way.opened.set()
    until(lambda: sleeping(postgresql, "hanging") == 0)


def test_a_cancellation_that_comes_between_two_messages(server, postgresql, door):  # noqa: F811
    """A database that waits for its driver's next message does nothing that could be stopped, and forgets that it was asked to. So it is asked again."""
    postgresql.run("drop table if exists unheard")
    postgresql.run("create table unheard (a int)")
    way, through = door(postgresql.uri, text=b"as unheard")
    sql = "with slow as (select pg_sleep(600) as unheard) insert into unheard select 1 from slow"
    call = server.post("tools/call", {"name": "query_database", "arguments": {"uri": through, "sql": sql}})
    assert way.shut.wait(30)  # the statement is on its way
    gone = way.gone
    cancel(server, call)
    until(lambda: way.gone > gone)  # the database has heard it, on a connection of its own
    way.opened.set()
    assert server.close(timeout=25) == 0 and server.stderr() == ""  # it waits for the call, which ends
    assert postgresql.run("select count(*) from unheard") == [(0,)] and sleeping(postgresql, "unheard") == 0


def test_a_cancelled_query_is_not_read_on(server, tmp_path):
    """SQLite's driver cannot be interrupted. But the server can stop to ask it for more rows, and then the file is free."""
    db = tmp_path / "read.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (a)")
        connection.execute("insert into t values (null)")

    def in_use() -> bool:
        with contextlib.closing(sqlite3.connect(db, timeout=0, isolation_level=None)) as other:
            try:
                other.execute("begin exclusive")
            except sqlite3.OperationalError:
                return True
        return False

    endless = "with recursive n(i) as (select 0 union all select i + 1 from n) select a from t, n"
    call = server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{db}", "sql": endless, "maxRows": 10**12}})
    until(in_use)
    cancel(server, call)
    until(lambda: not in_use(), seconds=10)


def test_what_becomes_of_a_cancelled_load(server, postgresql, producer):  # noqa: F811
    """Nobody is sent an answer, so it is in the error output. One transaction is undone. What went over several connections stays."""
    for connections, became in ((1, "the transaction was rolled back: nothing was written"), (3, "3 connections were writing without a transaction")):
        postgresql.run("drop table if exists stopped")
        arguments = {"handleId": HANDED, "uri": postgresql.uri, "table": "stopped", "parallelConnections": connections}
        load = server.post("tools/call", {"name": "ingest_arrow_handle", "arguments": arguments}, meta=producer(numbers(1000)).meta)
        until(lambda: postgresql.run("select count(*) from pg_stat_activity where query like 'COPY%stopped%' and state = 'active' and pid <> pg_backend_pid()") == [(connections,)])
        cancel(server, load)
        until(lambda: f"a load into table stopped was cancelled: The call was cancelled ({became}" in server.stderr())
    server.silent()


def overhear(monkeypatch, folder: str, heard):
    """Has `heard` called with the first and the last byte of every request for a file of this folder, before the S3 service answers it."""
    from moto.moto_server.werkzeug_app import DomainDispatcherApplication

    answer = DomainDispatcherApplication.__call__

    def call(app, environ, start_response):
        if environ["PATH_INFO"].startswith(f"/lake/{folder}/"):
            heard(*map(int, environ["HTTP_RANGE"].removeprefix("bytes=").split("-")))
        return answer(app, environ, start_response)

    monkeypatch.setattr(DomainDispatcherApplication, "__call__", call)


def apart(rows: int, *names: str) -> pa.Table:
    """Columns with so much between them that a store is asked for each by itself."""
    noise = [os.urandom(200) for _ in range(rows)]
    return pa.table({name: values for n, wanted in enumerate(names) for name, values in ((wanted, range(rows)), (f"noise {n}", noise))})


def test_a_store_that_does_not_answer(server, tmp_path, s3, monkeypatch):
    """Its requests take every thread there is for them. A file on this machine is read all the same. Once the scan is cancelled, no other rows are asked for."""
    for n in range(40):
        pa.parquet.write_table(apart(500, *"abcd"), f"lake/mute/{n:02}.parquet", filesystem=s3.files, row_group_size=100)
    hold(server, numbers(3), tmp_path / "here.arrow")
    asked, waiting, answers = [], threading.Semaphore(0), threading.Event()

    def heard(first, last):
        if last - first < 10_000:  # rows. The end of a file, which says what is in it, is asked for in larger pieces
            asked.append(first)
            waiting.release()
            answers.wait(60)

    overhear(monkeypatch, "mute", heard)
    scan = server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": s3("mute"), "columns": [*"abcd"]}})
    try:
        for _ in range(64):
            assert waiting.acquire(timeout=30)
        here = server.ok("scan_object_storage", {"uri": str(tmp_path / "here.arrow")}, timeout=20)
        assert here["structuredContent"]["rowCount"] == 3
        cancel(server, scan)
        sent = len(asked)
    finally:
        answers.set()
    server.silent()
    assert server.close() == 0 and len(asked) == sent


def test_a_scan_that_has_its_rows_asks_for_no_more(server, s3, monkeypatch):
    """What was to be read ahead is not wanted any more. It would take memory from others, and a store is paid by the request."""
    for n in range(3):
        pa.parquet.write_table(apart(10_000, *"ab"), f"lake/ahead/{n}.parquet", filesystem=s3.files, row_group_size=100)
    pa.parquet.write_table(numbers(3), "lake/after.parquet", filesystem=s3.files)
    asked = []
    overhear(monkeypatch, "ahead", lambda first, last: asked.append(first))
    assert server.ok("scan_object_storage", {"uri": s3("ahead"), "columns": ["a", "b"], "maxRows": 10})["structuredContent"]["rowCount"] == 10
    sent = len(asked)
    assert server.ok("scan_object_storage", {"uri": s3("after.parquet")})  # Arrow lets this one begin when no request is on its way any more
    assert len(asked) - sent <= 64  # those that were on their way: there are that many threads, and 600 pieces of the two columns


def test_scans_of_a_store_that_does_not_answer(server, tmp_path, azure, door):
    """Arrow reads some of a store with the threads that it has for files on this machine. A few scans do not take them all."""
    (tmp_path / "here.csv").write_text("n\n1\n")
    for n in range(20):
        with azure.files.open_output_stream(f"lake/mute/{n:02}.csv") as file:
            file.write(b"n\n" + b"1000000\n" * (200_000 if n else 1))  # the first file says what columns there are, and all of it is read for that
    way, through = door(azure("mute"), text=b"bytes=1048576-")  # the second block of each of the others
    scans = [server.post("tools/call", {"name": "scan_object_storage", "arguments": {"uri": through, "format": "csv"}}) for _ in range(4)]
    until(lambda: way.kept >= 64)
    assert server.ok("scan_object_storage", {"uri": str(tmp_path / "here.csv")}, timeout=20)["structuredContent"]["rowCount"] == 1
    cancel(server, *scans)


def test_a_scan_that_hangs_does_not_keep_its_turn(start, tmp_path, s3, monkeypatch):
    """A scan that needs all the memory waits for the others, and they for it. Nobody waits for one whose store has stopped answering."""
    table = pa.table({"n": pa.array(range(1_500_000), pa.int64())})  # 12 MB in one record batch, which is more than there is room for beside its copy
    for path, files in ((str(tmp_path / "large.arrow"), None), ("lake/turns/large.arrow", s3.files)):
        with pa.output_stream(path) if files is None else files.open_output_stream(path) as file, pa.ipc.new_file(file, table.schema) as writer:
            writer.write_table(table)
    asked, stuck, answers = [], threading.Event(), threading.Event()

    def heard(first, last):
        asked.append(first)
        if hang_at is not None and len(asked) > hang_at:
            stuck.set()
            answers.wait(120)

    hang_at = None
    overhear(monkeypatch, "turns", heard)
    server, stored = start("--max-result-bytes", 10_000_000, "--max-held-bytes", 10_000_000), {"uri": s3("turns"), "format": "ipc"}
    assert "more memory than the server allows" in server.refused("scan_object_storage", stored)
    hang_at = len(asked) + len(asked) // 2  # it was tried twice, and the second time alone
    scan = server.post("tools/call", {"name": "scan_object_storage", "arguments": stored})
    try:
        assert stuck.wait(30)
        assert hold(server, numbers(3), tmp_path / "small.arrow")
        assert "more memory than the server allows" in server.refused("scan_object_storage", {"uri": str(tmp_path / "large.arrow")})
    finally:
        answers.set()
    assert answers_to(server, [scan])[scan]["isError"]


def test_a_server_that_gets_no_more_threads(start):
    """A limit on processes is one on threads. The server does with those it has: it runs calls, hears of signals, and leaves in good order."""
    if os.geteuid() == 0:
        pytest.skip("the system does not limit the threads of root")
    idle, busy = start(), start()
    for server in (idle, busy):
        assert server.result("ping", modern=False) == {}
        resource.prlimit(server.process.pid, resource.RLIMIT_NPROC, (0, 0))
    assert idle.close() == 0
    endless = "with recursive n(i) as (select 0 union all select i + 1 from n) select count(*) as c from n"
    for _ in range(2):
        busy.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": endless}})
    assert busy.result("ping", modern=False, timeout=20) == {}
    busy.process.terminate()
    assert busy.process.wait(20) in (0, 1) and "2 calls were still running when the signal to stop came" in busy.stderr()


def test_a_write_waits_for_a_reader(server, tmp_path):
    """SQLite locks the whole file. Calls run side by side, so they have to wait for each other for a moment."""
    db = tmp_path / "busy.db"
    with sqlite3.connect(db) as connection:
        connection.execute("create table t (a)")
        connection.execute("insert into t values (1)")
    reader = sqlite3.connect(db, isolation_level=None)
    reader.execute("begin")
    reader.execute("select * from t").fetchall()  # the lock of a reader is held from here on
    writes = [server.post("tools/call", {"name": "query_database", "arguments": {"uri": f"sqlite:///{db}", "sql": "insert into t values (2)"}})]
    server.silent(0.3)
    reader.execute("rollback")
    assert not answers_to(server, writes)[writes[0]].get("isError")
    assert reader.execute("select count(*) from t").fetchall() == [(2,)]
    reader.close()


def test_a_call_that_is_cancelled_keeps_no_handle(start, tmp_path):
    """Whenever the cancellation comes: a handle that nobody was told of would hold memory for a lease, and push out those in use."""
    table = pa.table({"n": pa.array(range(2_000_000), pa.int64())})
    with pa.ipc.new_file(tmp_path / "n.arrow", table.schema) as writer:
        writer.write_table(table)
    server = start()
    offer = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}
    scan = {"name": "scan_object_storage", "arguments": {"uri": str(tmp_path / "n.arrow"), "previewRows": 0}}
    began = time.monotonic()
    assert server.ok("scan_object_storage", scan["arguments"], meta=offer)
    took, answered = time.monotonic() - began, 1
    for step in range(24):  # from at once to after the answer
        call = server.post("tools/call", scan, meta=offer)
        time.sleep(took * step / 16)
        server.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": call}})
        after = server.post("tools/call", {"name": "query_database", "arguments": {"uri": "sqlite://", "sql": "select 1"}})
        while (answer := server.read())["id"] != after:  # calls run side by side, so the scan may be answered first, or never
            answered += answer["id"] == call and not answer["result"].get("isError")
    links = [os.readlink(f"/proc/{server.process.pid}/fd/{fd}") for fd in os.listdir(f"/proc/{server.process.pid}/fd")]
    assert sum("memfd:mcp-arrow" in link for link in links) == answered, (answered, links)


def test_a_table_of_small_batches_is_sent_as_it_is(server, tmp_path):
    """Rows go out a few megabytes at a time, so a large batch is cut. Small ones are not: that would be a message for every few rows."""
    batch = pa.record_batch({"x": pa.array([b"x" * 800] * 100)})  # 80 kB
    with pa.ipc.new_file(tmp_path / "small.arrow", batch.schema) as writer:
        for _ in range(500):  # 40 MB
            writer.write_batch(batch)
    wide = pa.record_batch({"x": pa.array([b"x" * (1 << 20)] * 24)})  # 24 MB in one
    with pa.ipc.new_file(tmp_path / "wide.arrow", wide.schema) as writer:
        writer.write_batch(wide)
    both = pa.schema([("x", pa.binary())])
    with pa.ipc.new_file(tmp_path / "both.arrow", both) as writer:  # wide rows after many small ones are cut all the same
        for part in [batch] * 500 + [wide]:
            writer.write_batch(part)
    for name, rows, most in (("small", 50_000, 500), ("wide", 24, 24), ("both", 50_024, 524)):
        held = server.ok("scan_object_storage", {"uri": str(tmp_path / f"{name}.arrow"), "previewRows": 0})["structuredContent"]
        sizes = [chunk.data.num_rows for chunk in flight.connect(held["flightLocation"]).do_get(flight.Ticket(held["handleId"].encode()))]
        assert sum(sizes) == rows and len(sizes) <= most, (name, len(sizes))
        assert name == "small" or max(sizes[500:] if name == "both" else sizes) <= 4, sizes  # about 4 MB at a time
        assert name == "wide" or sizes[:500] == [100] * 500, sizes[:5]
