"""The measuring hook that cpp/tests/memory_profile.py reads (MemoryTrace in the server): what the server says about its own memory when it is asked to."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet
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
    assert idle["rss"] == idle["anon"] + idle["file"] + idle["shmem"] > 0 and idle["malloc_used"] > 0 and idle["t"] > 0

    # What a scan keeps is in the server's pool, which is a part of Arrow's.
    pa.parquet.write_table(numbers(100_000), tmp_path / "numbers.parquet")
    scanned = server.ok("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")})["structuredContent"]
    until(lambda: last(trace)["handles"] == 1)
    held = last(trace)
    assert held["pooled"] == scanned["byteSize"] and held["shared"] == held["other"] == 0
    assert held["arrow"] >= held["pool"] >= scanned["byteSize"]

    # What a driver allocated is not, and neither is what a client can map.
    asked = server.ok("query_database", {"uri": "sqlite://", "sql": "select 1 as one"})["structuredContent"]
    until(lambda: last(trace)["handles"] == 2)
    assert last(trace)["other"] == asked["byteSize"] and last(trace)["pool"] == held["pool"]
    offer = {"io.github.josaum/arrow": {"version": "1.0.0", "transports": ["shm-memfd"]}}
    shared = server.ok("scan_object_storage", {"uri": str(tmp_path / "numbers.parquet")}, meta=offer)["structuredContent"]
    until(lambda: last(trace)["handles"] == 3)
    assert last(trace)["shared"] == shared["byteSize"] and last(trace)["shmem"] > 0 and last(trace)["pooled"] == scanned["byteSize"]

    assert server.result(RELEASE, {"handleIds": [scanned["handleId"], asked["handleId"], shared["handleId"]], "reason": "consumed"})["released"] == 3
    until(lambda: last(trace)["handles"] == 0)
    assert last(trace)["pool"] == last(trace)["pooled"] == last(trace)["shared"] == last(trace)["other"] == 0

    # Asked to, it gives back what the allocators keep, and says that it has.
    for done, what in enumerate(("arrow", "arrow-used", "malloc", "all"), 1):
        Path(f"{trace}.release").write_text(what)
        until(lambda: last(trace)["released"] == done)  # noqa: B023
        assert not Path(f"{trace}.release").exists()

