#!/usr/bin/env python3
"""Where the memory of the C++ server goes (requirement R1 of docs/specs/memory-limits.md).

    ADBC_DRIVER_PATH=<drivers> python3 cpp/tests/memory_profile.py [--tmp DIR] [--json FILE] [--only NAME ...] [--jobs N]

Starts the server ($ARROW_MCP_SERVER, or cpp/build/arrow_mcp_server of this tree) with fixed limits, once for every
scenario and allocator, drives it over stdio as the tests do, and prints one table: the peak of resident memory and what
it was made of at that moment, then what was left when every handle had been released. It needs the drivers of SQLite and
DuckDB (`dbc install sqlite duckdb`); the Flight SQL driver is used for one number if it is there. It writes its own
input files (about 350 MB, under --tmp or $TMPDIR) and removes them. Two scenarios run side by side (--jobs), each on a
server of its own. This is not a test: pytest does not collect it.

What is measured, and from where:

  From outside, for any build of the server: /proc/<pid>/status (VmHWM is the kernel's own peak; VmRSS and its parts
  RssAnon, RssFile and RssShmem are sampled every 10 ms), /proc/<pid>/smaps_rollup while the handles are held, and the
  sizes of the `memfd:mcp-arrow` descriptors in /proc/<pid>/fd and mapped extents in /proc/<pid>/maps.
  Mapped extents include file offsets and are rounded to pages; they cannot reveal an unmapped tail of a closed file.
  A watcher failure or no outside samples while busy
  fails the run, rather than omitting sealed shared memory from the ceiling check.

  From inside, if the server was built with the measuring hook (class MemoryTrace in arrow_mcp_server.cpp, switched on
  by ARROW_MCP_MEMORY_TRACE): every 10 ms the bytes in the server's pool, in Arrow's default pool and in the handles,
  glibc's count of what malloc has handed out, and the same /proc numbers of that moment. Without the hook the columns
  from `pool` to `named` and the last three are empty, and anonymous memory is not divided.

Allocators. `system` is the server as it is: Arrow's memory comes from malloc, and glibc counts all of it. `mimalloc` sets
ARROW_DEFAULT_MEMORY_POOL=mimalloc, the allocator that Arrow's packages bring along and use when nobody says otherwise.
`no-thp` is that with MIMALLOC_ALLOW_THP=0, for the scenarios that read files: mimalloc asks for transparent huge pages,
and this shows what they add (on a machine whose /sys/kernel/mm/transparent_hugepage/enabled is `madvise` or `always`).

The columns, in MB (10^6 bytes). From `code` to `other` they divide the moment at which resident memory was highest:

  peak     VmHWM, the most the process ever had              x lim   peak / (--max-held-bytes + --max-result-bytes)
  peak+    the most that resident memory and all sealed shared memory were together, mapped here or not (from
           outside, every 10 ms, so it can miss the moment). A container is charged for that, and for the page cache
  code     RssFile: the program, its libraries and drivers   idle    RssAnon of this process before its first call
  shm      RssShmem: the pages of sealed shared memory that this process has touched through its mapping
  pool     allocated from the server's pool. The two limits bound this and what is counted beside it without being
           allocated there, such as shared memory that was read and what DuckDB may use
  arrow+   allocated from Arrow's default pool, but not through the server's
  malloc   handed out by malloc and not freed, beyond idle (and, with `system`, beyond Arrow's part). Database results
           are here, because their driver allocated them, and so is what drivers and engines work with
  other    the rest of RssAnon, which nobody says is in use: freed memory that an allocator keeps, huge pages that
           are only partly used, memory of allocators that are not counted here (DuckDB has its own), thread stacks.
           Negative where malloc counts memory that was never touched, or that was given back behind its back
  named    the share of the sampled peak that the columns from `code` to `malloc` explain
  memfd    the size of all sealed shared memory at that moment. What of it is not in `shm` is in no other column and
           not in `peak`, but it is memory of this server
  held     resident when the calls are over and the handles are held      thp   AnonHugePages at that moment
  +1s +10s resident 1 s and 10 s after every handle was released (10 s for some scenarios)
  arrow~   then, after MemoryPool::ReleaseUnused of Arrow's default pool, called from a thread that never used the pool
  arrow2~  then, after the same from a thread that has allocated from the pool once
  malloc~  then, after malloc_trim(0)
"""

import argparse
import json
import mmap
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv
import pyarrow.flight as flight
import pyarrow.ipc
import pyarrow.parquet
from conftest import BINARY, EXT, Raw, Warehouse

MAX_RESULT, MAX_HELD = 100_000_000, 430_000_000
LIMITS = ("--max-result-bytes", MAX_RESULT, "--max-held-bytes", MAX_HELD)
RELEASE = "io.github.josaum/arrow/release"
ALL_ROWS = 1_000_000_000  # maxRows, so that results are cut by their bytes
MB, SECOND = 1e6, 1_000_000_000
ALLOCATORS = {"system": {}, "mimalloc": {"ARROW_DEFAULT_MEMORY_POOL": "mimalloc"}, "no-thp": {"ARROW_DEFAULT_MEMORY_POOL": "mimalloc", "MIMALLOC_ALLOW_THP": "0"}}
GIVE_BACK = {"arrow": "after_arrow", "arrow-used": "after_arrow_used", "malloc": "after_malloc"}  # what the hook is asked for, in this order
# Results of more than 100 MB: it is the server that cuts them.
DUCKDB = "select i as id, i * 1.5::double as x, 'row ' || i as name from range(8000000) t(i)"
SQLITE = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000000) select i as id, i * 1.5 as x, printf('%0240d', i) as name from n"
# To sort them, DuckDB keeps all rows in memory of its own, whatever the result is cut to afterwards.
DUCKDB_SORT = "select i as id, hash(i) as h, 'row ' || i as name from range(20000000) t(i) order by h"


def status(pid: int) -> dict:
    """The lines of /proc/<pid>/status about resident memory, in bytes."""
    found = {}
    with open(f"/proc/{pid}/status") as lines:
        for line in lines:
            name, _, value = line.partition(":")
            if name in ("VmHWM", "VmRSS", "RssAnon", "RssFile", "RssShmem"):
                found[name] = int(value.split()[0]) * 1024
    return found


def rollup(pid: int) -> dict:
    with open(f"/proc/{pid}/smaps_rollup") as lines:
        return {line.split(":")[0]: int(line.split()[1]) * 1024 for line in lines if line.rstrip().endswith("kB")}


def shared_memory(pid: int) -> int:
    """The size of all pieces of sealed shared memory open or mapped by the process."""
    pieces = {}
    folder = f"/proc/{pid}/fd"
    for descriptor in os.listdir(folder):
        path = f"{folder}/{descriptor}"
        try:
            link = os.readlink(path)
            if link.lstrip("/").startswith("memfd:mcp-arrow"):
                stat = os.stat(path)
                pieces[(stat.st_dev, stat.st_ino)] = stat.st_size
        except FileNotFoundError:  # descriptor closed meanwhile
            pass
    with open(f"/proc/{pid}/maps") as lines:
        for line in lines:
            fields = line.split(maxsplit=5)
            if len(fields) < 6 or not fields[5].lstrip("/").startswith("memfd:mcp-arrow"):
                continue
            addresses, _, offset, device, inode, _ = fields
            start, end = (int(address, 16) for address in addresses.split("-"))
            major, minor = (int(part, 16) for part in device.split(":"))
            key = (os.makedev(major, minor), int(inode))
            # Multiple mappings can overlap; count the furthest mapped file byte, not their sum.
            pieces[key] = max(pieces.get(key, 0), int(offset, 16) + end - start)
    return sum(pieces.values())


class Probe:
    """One server, and what is seen of its memory while it runs."""

    def __init__(self, folder: Path, name: str, allocator: str):
        self.trace = folder / f"{name}-{allocator}.trace"
        self.server = Raw(*LIMITS, env={"ARROW_MCP_MEMORY_TRACE": str(self.trace), **ALLOCATORS[allocator]})
        self.pid = self.server.process.pid
        self.handles: list[str] = []
        self.refused = 0
        self.marks: dict[str, int] = {}
        self.outside: list[dict] = []
        self.over = threading.Event()
        self.watcher = None
        self.watch_error = None
        try:
            self.watcher = threading.Thread(target=self._watch, daemon=True)
            self.watcher.start()
            self.server.result("server/discover")  # it has started, and so has the hook
        except BaseException as error:
            try:
                self.stop()
            except BaseException as cleanup:
                raise error from cleanup
            raise

    def _watch(self):
        try:
            while not self.over.is_set():
                kernel = status(self.pid)
                sample = {"t": time.monotonic_ns(), "rss": kernel["VmRSS"], "anon": kernel["RssAnon"], "file": kernel["RssFile"], "shmem": kernel["RssShmem"],
                          "memfd": shared_memory(self.pid)}
                self.outside.append(sample)
                time.sleep(0.01)
        except BaseException as error:
            self.watch_error = error

    def check_watcher(self):
        if self.watch_error is not None:
            raise RuntimeError("memory-profile watcher failed") from self.watch_error

    def mark(self, name: str):
        self.marks[name] = time.monotonic_ns()

    # ---- calls
    def took(self, result: dict) -> dict:
        """A result, or a refusal for want of memory, which is an answer as well. Anything else is a fault of this script."""
        if result.get("isError"):
            said = result["content"][0]["text"]
            assert "more memory than the server allows" in said or "This server gave DuckDB" in said or "Out of Memory Error" in said, said
            self.refused += 1
            return result
        if "handleId" in result["structuredContent"]:  # the page's own tool makes none
            self.handles.append(result["structuredContent"]["handleId"])
        return result

    def call(self, name: str, arguments: dict, meta=None) -> dict:
        return self.took(self.server.tool(name, arguments, meta=meta, timeout=300))

    def together(self, calls: list, meta=None) -> list[dict]:
        """Tool calls that are all sent before the first is answered."""
        sent = [self.server.post("tools/call", {"name": name, "arguments": arguments}, meta=meta) for name, arguments in calls]
        got = {}
        while len(got) < len(sent):
            answer = self.server.read(300)
            got[answer["id"]] = answer["result"]
        return [self.took(got[request]) for request in sent]

    def release(self):
        self.server.result(RELEASE, {"handleIds": self.handles, "reason": "consumed"})

    def give_back(self, what: str):
        """Has the hook return what an allocator keeps."""
        asked = Path(str(self.trace) + ".release")
        asked.write_text(what)
        end = time.monotonic() + 5
        while asked.exists() and time.monotonic() < end:
            time.sleep(0.01)

    # ---- what was seen
    def inside(self) -> list[dict]:
        """What the hook wrote, if the server has one."""
        if not self.trace.exists():
            return []
        found = []
        for line in self.trace.read_text().splitlines():
            try:
                found.append({key: int(value) for key, value in (field.split("=") for field in line.split())})
            except ValueError:  # the line that is being written
                pass
        return found

    def stop(self):
        self.over.set()
        errors = []
        cleanups = [self.server.stop, lambda: self.trace.unlink(missing_ok=True),
                    lambda: Path(str(self.trace) + ".release").unlink(missing_ok=True)]
        if self.watcher is not None:
            cleanups.insert(0, self.watcher.join)
            cleanups.insert(1, self.check_watcher)
        for cleanup in cleanups:
            try:
                cleanup()
            except BaseException as error:
                errors.append(error)
        if errors:
            raise RuntimeError(f"memory-profile cleanup failed: {errors!r}") from errors[0]


# ------------------------------------------------------------------------------------------------ input


class Data:
    def __init__(self, folder: Path):
        rows = 4_000_000  # of 39 bytes: more than one result may keep
        ids = pa.array(range(rows), pa.int64())
        name = pc.binary_join_element_wise("row ", ids.cast(pa.string()), "")
        table = pa.table({"id": ids, "x": pc.multiply(ids, 1.5), "k": pc.bit_wise_and(ids, 1023), "name": name})
        self.parquet, self.ipc, self.csv = folder / "big.parquet", folder / "big.arrow", folder / "big.csv"
        pa.parquet.write_table(table, self.parquet, row_group_size=500_000)
        self.filtered = folder / "filtered.parquet"  # a filter copies the rows that it keeps, which are all of them
        pa.parquet.write_table(table.append_column("all", pa.repeat(1, rows)), self.filtered, row_group_size=500_000)
        with pa.ipc.new_file(self.ipc, table.schema) as writer:
            writer.write_table(table, max_chunksize=250_000)
        pa.csv.write_csv(table, self.csv)
        self.stream = folder / "big.arrows"  # the same rows as a program writes them that cannot go back in its output
        with pa.ipc.new_stream(self.stream, table.schema) as writer:
            writer.write_table(table, max_chunksize=250_000)
        self.wordy = folder / "wordy.parquet"  # 140 kB as Arrow, and nearly 16 MB as JSON, which has the name in every row
        pa.parquet.write_table(pa.table({"n" * 100: pc.bit_wise_and(ids, 63).cast(pa.int8())[:140_000]}), self.wordy)
        self.bytes = sum(path.stat().st_size for path in (self.parquet, self.ipc, self.csv))
        self.warehouse = None
        try:
            self.warehouse = Warehouse(1)
            threading.Thread(target=self.warehouse.serve, daemon=True).start()
        except Exception:  # what that driver costs is then not measured
            pass

    @staticmethod
    def scan(path: Path) -> tuple:
        return "scan_object_storage", {"uri": str(path), "maxRows": ALL_ROWS, "previewRows": 0}

    @staticmethod
    def query(uri: str, sql: str) -> tuple:
        return "query_database", {"uri": uri, "sql": sql, "maxRows": ALL_ROWS, "previewRows": 0}


SHM = {EXT: {"version": "1.0.0", "transports": ["shm-memfd"]}}  # what a client on this machine says that can map shared memory


ROWS = {EXT: {"version": "1.0.0", "transports": []}}  # and one that has no other way to get rows than in the message


def map_shared(result: dict) -> int:
    """Takes a result from shared memory as a client does: claims the descriptor, maps it, and reads every page."""
    where = result["_meta"][EXT]["transport"]
    assert where["kind"] == "shm-memfd", where
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(30)
        channel.connect(where["udsAncillaryPath"])
        channel.sendall(bytes.fromhex(where["transferToken"]))
        said, descriptors, _, _ = socket.recv_fds(channel, 1, 1)
    assert said == b"\0" and len(descriptors) == 1
    try:
        with mmap.mmap(descriptors[0], 0, prot=mmap.PROT_READ) as region:
            view = pa.py_buffer(region)
            rows = pa.ipc.open_file(view).read_all().num_rows
            del view
            region[::4096]  # a byte of every page
    finally:
        os.close(descriptors[0])
    return rows


def fetch(result: dict) -> int:
    """Takes a result over Flight, as a client does that knows only the handle."""
    made = result["structuredContent"]
    with flight.connect(made["flightLocation"]) as client:
        return client.do_get(flight.Ticket(made["handleId"].encode())).read_all().num_rows


# ------------------------------------------------------------------------------------------------ scenarios
# Each takes a probe and the input. Five results of 100 MB are one more than --max-held-bytes has room for.


def idle(probe, data):
    time.sleep(0.5)


def drivers(probe, data):
    """What each driver adds for good: one row through it."""
    probe.loaded = {}
    sources = {"sqlite": "sqlite://", "duckdb": "duckdb://"}
    if data.warehouse is not None:
        sources["flightsql"] = f"flightsql://127.0.0.1:{data.warehouse.port}"
    for name, uri in sources.items():
        before = status(probe.pid)["VmRSS"]
        answer = probe.server.tool("query_database", {"uri": uri, "sql": "select 1 as one"})
        time.sleep(0.3)
        probe.loaded[name] = None if answer.get("isError") else status(probe.pid)["VmRSS"] - before


def five(call_of, then=None, meta=None):
    """One client: five results, one after the other. `then` is what the client does with each."""

    def run(probe, data):
        for _ in range(5):
            made = probe.call(*call_of(data), meta=meta)
            if then is not None and not made.get("isError"):
                then(made)

    return run


def ten(call_of, meta=None):
    """Ten calls at once. The server runs eight of them side by side."""

    def run(probe, data):
        probe.together([call_of(data)] * 10, meta=meta)

    return run


def full(then):
    """The same on a server that has loaded its drivers and is full of handles."""

    def run(probe, data):
        drivers(probe, data)
        for _ in range(4):
            probe.call(*parquet(data))
        then(probe, data)

    return run


def questions(probe, data):
    """Ten questions at once about tables that are behind handles. DuckDB has its own copy of each for that."""
    tool, whole = data.scan(data.parquet)
    made = [probe.call(tool, {**whole, "maxRows": 300_000, "columns": ["id", "x", "k"]}) for _ in range(2)]  # 7 MB each
    one, other = (answer["structuredContent"]["handleId"] for answer in made)
    sql = "select a.k, count(*) as n, sum(b.x) as x from a join b using (id) group by a.k"
    probe.together([("query_handles", {"tables": {"a": one, "b": other}, "sql": sql, "previewRows": 0})] * 10)


def page_sorts(probe, data):
    """Ten pages at once that sort the table they show, with the page's own tool. DuckDB has its own copy for each."""
    tool, whole = data.scan(data.parquet)
    handle = probe.call(tool, {**whole, "maxRows": 300_000, "columns": ["id", "x", "k"]})["structuredContent"]["handleId"]
    shows = {"io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": ["text/html;profile=mcp-app"]}}}}
    probe.together([("query_table_view", {"tables": {"t": handle}, "sql": 'SELECT * FROM t ORDER BY "x" DESC NULLS LAST'})] * 10, meta=shows)


def while_fetched(call_of):
    """Four results are on their way to clients that have stopped reading while five more are made."""

    def run(probe, data):
        answers = [probe.call(*call_of(data)) for _ in range(4)]
        made = [answer["structuredContent"] for answer in answers if not answer.get("isError")]
        clients = [flight.connect(each["flightLocation"]) for each in made]
        readers = [client.do_get(flight.Ticket(each["handleId"].encode())) for client, each in zip(clients, made)]
        for reader in readers:
            reader.read_chunk()
        for _ in range(5):
            probe.call(*call_of(data))
        for reader in readers:
            reader.read_all()
        for client in clients:
            client.close()

    return run


def sorts(data):
    return data.query("duckdb://", DUCKDB_SORT)


def parquet(data):
    return data.scan(data.parquet)


def csv(data):
    return data.scan(data.csv)


def wordy(data):
    return data.scan(data.wordy)


def filtered(data):
    name, arguments = data.scan(data.filtered)
    return name, {**arguments, "columns": ["id", "x", "k", "name"], "filter": {"all": 1}}


def duckdb(data):
    return data.query("duckdb://", DUCKDB)


def sqlite(data):
    return data.query("sqlite://", SQLITE)


ONE, BOTH, FILES = ("system",), ("system", "mimalloc"), ("system", "mimalloc", "no-thp")
# name, what it does, the allocators it runs with, whether it is watched for 10 s after the release
SCENARIOS = [
    ("idle", idle, BOTH, False),
    ("drivers loaded", drivers, BOTH, False),
    ("parquet x5", five(parquet), FILES, True),
    ("ipc x5", five(lambda data: data.scan(data.ipc)), FILES, False),
    ("csv x5", five(lambda data: data.scan(data.csv)), FILES, False),
    ("sqlite x5", five(sqlite), BOTH, True),
    ("duckdb x5", five(duckdb), BOTH, True),
    ("duckdb sort", lambda probe, data: probe.call(*sorts(data)), ONE, False),
    ("10 at once duckdb sort", ten(sorts), ONE, False),
    ("10 at once parquet", ten(parquet), FILES, False),
    ("filtered x5", five(filtered), ONE, False),
    ("10 at once filtered", ten(filtered), ONE, False),
    ("10 at once csv", ten(csv), ONE, False),
    ("10 at once arrow stream", ten(lambda data: data.scan(data.stream)), ONE, False),
    ("full, 10 at once csv", full(ten(csv)), ONE, False),
    ("full, 10 long answers", full(ten(wordy, ROWS)), ONE, False),
    ("10 at once query handles", questions, ONE, False),
    ("10 at once page sorts", page_sorts, ONE, False),
    ("10 at once sqlite", ten(sqlite), BOTH, False),
    ("10 at once duckdb", ten(duckdb), BOTH, False),
    ("shm parquet x5", five(parquet, map_shared, SHM), FILES, False),
    ("shm duckdb x5", five(duckdb, map_shared, SHM), BOTH, False),
    ("10 at once shm parquet", ten(parquet, SHM), FILES, False),
    ("10 at once shm duckdb", ten(duckdb, SHM), BOTH, False),
    ("flight parquet x5", five(parquet, fetch), FILES, False),
    ("flight duckdb x5", five(duckdb, fetch), BOTH, False),
    ("fetched slowly parquet", while_fetched(parquet), BOTH, False),
    ("fetched slowly duckdb", while_fetched(duckdb), BOTH, False),
]


# ------------------------------------------------------------------------------------------------ one run


def before(samples: list[dict], moment: int) -> dict:
    """The last sample before a moment."""
    return next((sample for sample in reversed(samples) if sample["t"] <= moment), samples[0])


def after(samples: list[dict], moment: int) -> dict:
    """The first sample after a moment."""
    return next((sample for sample in samples if sample["t"] >= moment), samples[-1])


class Run:
    """A scenario on a server of its own. The server is left alone after the release, and looked at again later."""

    def __init__(self, folder: Path, name: str, body, allocator: str, watch: bool, data: Data):
        self.name, self.allocator, self.watch = name, allocator, watch
        self.probe = probe = Probe(folder, name.replace(" ", "-"), allocator)
        try:
            time.sleep(0.4)
            probe.mark("start")
            body(probe, data)
            probe.mark("done")
            time.sleep(0.3)
            self.held = rollup(probe.pid)
            probe.mark("held")
            probe.release()
            probe.mark("released")
            self.due = time.monotonic() + (10.1 if watch else 1.1)
        except BaseException as error:
            try:
                probe.stop()
            except BaseException as cleanup:
                raise error from cleanup
            raise

    def finish(self) -> dict:
        probe, marks = self.probe, self.probe.marks
        time.sleep(max(0.0, self.due - time.monotonic()))
        hook = bool(probe.inside())
        if hook and self.watch:
            for what in GIVE_BACK:
                probe.give_back(what)
                time.sleep(0.3)
        kernel = status(probe.pid)
        probe.over.set()
        probe.watcher.join()
        probe.check_watcher()
        busy = [marks["start"], marks["held"]]  # from the first call until just before the release
        outside_busy = [sample for sample in probe.outside if busy[0] <= sample["t"] <= busy[1]]
        if not outside_busy:
            raise RuntimeError("memory-profile has no outside samples during the busy interval")
        with_shared = max(sample["rss"] - sample["shmem"] + sample["memfd"] for sample in outside_busy)
        samples = probe.inside() or probe.outside
        start = before(samples, marks["start"])
        peak = max((sample for sample in samples if busy[0] <= sample["t"] <= busy[1]), key=lambda sample: sample["rss"])
        row = {
            "scenario": self.name, "allocator": self.allocator, "hook": hook, "seconds": round((marks["done"] - marks["start"]) / SECOND, 2),
            "peak": kernel["VmHWM"], "sampled_peak": peak["rss"], "code": peak["file"], "idle": start["anon"], "shm": peak["shmem"], "idle_rss": start["rss"],
            "memfd": after(probe.outside, peak["t"])["memfd"], "with_shared": with_shared, "held": before(samples, marks["held"])["rss"], "thp": self.held.get("AnonHugePages"),
            "held_pss": self.held.get("Pss"), "after_1s": after(samples, marks["released"] + SECOND)["rss"],
            "after_10s": after(samples, marks["released"] + 10 * SECOND)["rss"] if self.watch else None, "loaded": getattr(probe, "loaded", None), "refused": probe.refused,
        }
        if hook:
            arrow_in_malloc = peak["arrow"] if self.allocator == "system" else 0
            row |= {"pool": peak["pooled"], "arrow_more": peak["arrow"] - peak["pooled"], "malloc": peak["malloc_used"] - start["malloc_used"] - arrow_in_malloc}
            row["other"] = peak["anon"] - row["idle"] - row["pool"] - row["arrow_more"] - row["malloc"]
            row["named"] = 1 - abs(row["other"]) / peak["rss"]
            row["at_peak"], row["at_hold"], row["at_1s"] = peak, before(samples, marks["held"]), after(samples, marks["released"] + SECOND)
            for done, key in enumerate(GIVE_BACK.values() if self.watch else [], 1):  # the hook counts what it was asked for
                row[key] = next((sample["rss"] for sample in reversed(samples) if sample["released"] == done), None)
        probe.stop()
        return row


# ------------------------------------------------------------------------------------------------ the table

COLUMNS = [("peak", "peak"), ("x lim", None), ("peak+", "with_shared"), ("no", None), ("code", "code"), ("idle", "idle"), ("shm", "shm"), ("pool", "pool"), ("arrow+", "arrow_more"), ("malloc", "malloc"),
           ("other", "other"), ("named", None), ("memfd", "memfd"), ("held", "held"), ("thp", "thp"), ("+1s", "after_1s"), ("+10s", "after_10s"),
           ("arrow~", "after_arrow"), ("arrow2~", "after_arrow_used"), ("malloc~", "after_malloc")]


def cell(row: dict, title: str, key) -> str:
    if title == "x lim":
        return f"{row['peak'] / (MAX_HELD + MAX_RESULT):.2f}"
    if title == "no":
        return str(row["refused"])
    if title == "named":
        return f"{100 * row['named']:.0f}%" if "named" in row else "-"
    value = row.get(key)
    return "-" if value is None else f"{value / MB:.0f}"


def table(rows: list[dict]) -> str:
    head = ["scenario", "allocator"] + [title for title, _ in COLUMNS]
    body = [[row["scenario"], row["allocator"]] + [cell(row, title, key) for title, key in COLUMNS] for row in rows]
    widths = [max(len(line[i]) for line in [head] + body) for i in range(len(head))]
    lines = ["  ".join(text.ljust(width) if i < 2 else text.rjust(width) for i, (text, width) in enumerate(zip(line, widths))) for line in [head] + body]
    lines.insert(1, "  ".join("-" * width for width in widths))
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Where the memory of the C++ server goes. The top of this file says what the columns are.")
    parser.add_argument("--tmp", help="a directory for the input files and the traces (default: $TMPDIR)")
    parser.add_argument("--json", help="write every number to this file as well")
    parser.add_argument("--only", nargs="*", help="run only the scenarios whose names contain one of these")
    parser.add_argument("--allocator", choices=list(ALLOCATORS), nargs="*", default=list(ALLOCATORS))
    parser.add_argument("--ceiling", type=int, metavar="BYTES", help="fail if a server as it is took more than that in any scenario, sealed shared memory included")
    parser.add_argument("--jobs", type=int, default=2, help="how many scenarios run side by side (default 2)")
    options = parser.parse_args()
    if not BINARY.exists():
        print(f"the server is not built: {BINARY}", file=sys.stderr)
        return 2
    for name in ("ARROW_DEFAULT_MEMORY_POOL", "ARROW_MCP_MEMORY_TRACE", "MIMALLOC_ALLOW_THP"):  # this script says which
        os.environ.pop(name, None)
    started = time.monotonic()
    folder = Path(tempfile.mkdtemp(prefix="memory-profile-", dir=options.tmp))
    rows, waiting, failures, lock, all_started = [], [], [], threading.Lock(), threading.Event()
    watched = threading.Semaphore(3)  # servers that keep their memory for ten seconds, and there is only so much

    def run(job):
        name, body, allocator, watch = job
        acquired = False
        if watch:
            watched.acquire()
            acquired = True
        try:
            made = Run(folder, name, body, allocator, watch, data)
            with lock:
                waiting.append(made)
        except BaseException:
            if acquired:
                watched.release()
            raise

    def finish():
        """Looks again at each server when its time has come, and stops it."""
        while True:
            with lock:
                due = next((each for each in waiting if each.due <= time.monotonic()), None)
                if due is not None:
                    waiting.remove(due)
                elif not waiting and all_started.is_set():
                    return
            if due is None:
                time.sleep(0.05)
                continue
            try:
                rows.append(due.finish())
            except BaseException as error:
                with lock:
                    failures.append(error)
                try:
                    due.probe.stop()
                except BaseException as cleanup:
                    with lock:
                        failures.append(cleanup)
            finally:
                if due.watch:
                    watched.release()

    try:
        data = Data(folder)
        made = time.monotonic() - started
        jobs = [(name, body, allocator, watch) for name, body, allocators, watch in SCENARIOS for allocator in allocators
                if allocator in options.allocator and (not options.only or any(word in name for word in options.only))]
        finisher = threading.Thread(target=finish)
        finisher.start()
        try:
            with ThreadPoolExecutor(max(options.jobs, 1)) as workers:
                future_results = [workers.submit(run, job) for job in jobs]
                for future in future_results:
                    try:
                        future.result()
                    except BaseException as error:
                        with lock:
                            failures.append(error)
        finally:
            all_started.set()
            finisher.join()
        if failures:
            raise RuntimeError(f"{len(failures)} memory-profile job(s) failed") from failures[0]
        if len(rows) != len(jobs):
            raise RuntimeError(f"memory-profile completed {len(rows)} of {len(jobs)} scheduled jobs")
    finally:
        try:
            for left in waiting:
                try:
                    left.probe.stop()
                except BaseException as error:
                    failures.append(error)
        finally:
            shutil.rmtree(folder, ignore_errors=True)
    order = [name for name, _, _, _ in SCENARIOS]
    rows.sort(key=lambda row: (order.index(row["scenario"]), list(ALLOCATORS).index(row["allocator"])))

    huge = Path("/sys/kernel/mm/transparent_hugepage/enabled")
    print(f"server {BINARY}; transparent huge pages on this machine: {huge.read_text().strip() if huge.exists() else 'unknown'}")
    print(f"limits --max-result-bytes {MAX_RESULT} --max-held-bytes {MAX_HELD}, together {(MAX_RESULT + MAX_HELD) / MB:.0f} MB. All numbers are MB of 10^6 bytes. "
          f"Hook: {'yes' if all(row['hook'] for row in rows) else 'NO, so the columns from pool to named are empty'}")
    print(table(rows))
    for row in rows:
        if row.get("loaded"):
            loaded = ", ".join(f"{name} {'is not there' if size is None else f'+{size / MB:.0f}'}" for name, size in row["loaded"].items())
            print(f"drivers loaded ({row['allocator']}): resident memory that the first small query through each driver added: {loaded}")
    unseen = max((1 - row["sampled_peak"] / row["peak"] for row in rows), default=0)
    print(f"The sampled peak, which the columns from code to other divide, was at most {100 * unseen:.1f}% below VmHWM.")
    print(f"{len(rows)} runs, {options.jobs} at a time; input of {data.bytes / MB:.0f} MB written in {made:.0f} s; {time.monotonic() - started:.0f} s in all.")
    if options.json:
        Path(options.json).write_text(json.dumps(rows, indent=1))
    if options.ceiling:
        most = {row["scenario"]: max(row["peak"], row["with_shared"]) for row in rows if row["allocator"] == "system"}
        over = {name: taken for name, taken in most.items() if taken > options.ceiling}
        worst = max(most, key=most.get)
        print(f"The ceiling is {options.ceiling / MB:.0f} MB. {len(over)} of {len(most)} scenarios took more. The most was {most[worst] / MB:.0f} MB, by {worst!r}.")
        for name, taken in over.items():
            print(f"  {name}: {taken / MB:.0f} MB")
        return 1 if over else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
