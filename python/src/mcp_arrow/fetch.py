"""Turns a data-plane envelope into a table, after checking everything the producer could have got wrong.

Shared memory is mapped, not copied, when the kernel guarantees it cannot change (a sealed memfd).
"""

from __future__ import annotations

import base64
import mmap
import os
import socket
import stat
import sys
from collections.abc import Collection, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import pyarrow as pa

from . import _core
from .envelope import LOOPBACK, REQUIRED_SEALS, SHM_MEMFD, SHM_POSIX, check_envelope, file_digest


@dataclass(frozen=True)
class FetchPolicy:
    """What a consumer accepts.

    Attributes:
        max_memory: Most memory one fetch may allocate or receive. Mapped shared memory is not counted: it is not copied.
        flight_hosts: Hosts a Flight ticket may send this program to. ``"*"`` allows any. Unix sockets are always allowed.
        trust_posix: Map named POSIX shared memory in place. Without a kernel seal its producer can still change or
            shrink it, which can crash the reader, so by default it is copied first.
    """

    max_memory: int = 1 << 30
    flight_hosts: Collection[str] = LOOPBACK
    trust_posix: bool = False


def map_region(fd: int, offset: int, length: int) -> memoryview:
    """A read-only view of shared memory. The mapping lives as long as the view, or anything built on it."""
    start = offset - offset % mmap.ALLOCATIONGRANULARITY
    mapping = mmap.mmap(fd, length + offset - start, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ, offset=start)
    return memoryview(mapping)[offset - start : offset - start + length]


def _checked_size(fd: int, where: Mapping[str, Any]) -> tuple[int, int]:
    offset, length = where["offsetBytes"], where["lengthBytes"]
    status = os.fstat(fd)
    if sys.platform == "linux" and not stat.S_ISREG(status.st_mode):  # elsewhere shared memory reports no file type
        raise ValueError("The descriptor does not point to shared memory")
    if status.st_size < offset + length:
        raise ValueError("The shared memory is smaller than its descriptor says")
    return offset, length


def _verify(data: Any, envelope: Mapping[str, Any]) -> None:
    integrity = envelope.get("integrity")
    if integrity and file_digest(data) != integrity["footerDigestHex"]:
        raise ValueError("The shared memory does not match its digest")


def _claim(path: str, token: str) -> int:
    """Asks the producer's side socket for the file descriptor behind a token."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as link:
        link.settimeout(10)
        link.connect(path)
        link.sendall(bytes.fromhex(token))
        status, fds, _, _ = socket.recv_fds(link, 1, 4)
    if status != b"\x00" or len(fds) != 1:
        for fd in fds:
            os.close(fd)
        raise ValueError("The producer refused this handle; it may have expired")
    return fds[0]


def _from_memfd(envelope: Mapping[str, Any], policy: FetchPolicy) -> pa.Table:
    where = envelope["transport"]
    fd = _claim(where["udsAncillaryPath"], where["transferToken"])
    try:
        try:
            missing = set(REQUIRED_SEALS) - set(_core.seals(fd))
        except OSError as error:
            raise ValueError("The producer sent something other than sealable memory") from error
        if missing:  # without these the producer could change or shrink the pages under us
            raise ValueError(f"The shared memory is not sealed ({', '.join(sorted(missing))} missing)")
        offset, length = _checked_size(fd, where)
        view = map_region(fd, offset, length)
    finally:
        os.close(fd)  # the mapping keeps the pages
    _verify(view, envelope)
    return _core.read_ipc_file(view, policy.max_memory)


def _from_posix(envelope: Mapping[str, Any], policy: FetchPolicy) -> pa.Table:
    where = envelope["transport"]
    fd = _core.shm_open(where["shmName"], False)
    try:
        offset, length = _checked_size(fd, where)
        if policy.trust_posix:
            data: Any = map_region(fd, offset, length)
        elif length > policy.max_memory:
            raise ValueError("The shared memory is larger than this program accepts")
        elif sys.platform == "linux":  # read() cannot crash if the producer shrinks the memory meanwhile
            data = bytearray(length)
            done = 0
            while done < length:
                count = os.preadv(fd, [memoryview(data)[done:]], offset + done)
                if count == 0:
                    raise ValueError("The shared memory shrank while it was read")
                done += count
        else:  # elsewhere shared memory can only be mapped
            data = bytes(map_region(fd, offset, length))
    finally:
        os.close(fd)
    _verify(data, envelope)
    return _core.read_ipc_file(data, policy.max_memory)


def _location(endpoint: Mapping[str, Any], policy: FetchPolicy) -> str:
    for location in endpoint["locations"]:
        parts = urlsplit(location)
        if parts.scheme == "grpc+unix" or (parts.scheme in ("grpc", "grpc+tcp", "grpc+tls") and ("*" in policy.flight_hosts or parts.hostname in policy.flight_hosts)):
            return location
    raise ValueError(f"This data is at {', '.join(endpoint['locations'])}, which this program is not allowed to reach")


def _flight_batches(endpoint: Mapping[str, Any], policy: FetchPolicy, budget: list[int]) -> Iterator[pa.RecordBatch]:
    import pyarrow.flight as flight

    location = _location(endpoint, policy)
    try:
        with flight.connect(location) as client:
            reader = client.do_get(flight.Ticket(base64.b64decode(endpoint["ticketBase64"])))
            try:
                for chunk in reader:
                    if chunk.data is None:
                        continue
                    budget[0] -= chunk.data.get_total_buffer_size()  # nbytes ends the process at a union without rows (Arrow 27)
                    if budget[0] < 0:
                        raise ValueError("The stream is larger than this program accepts")
                    chunk.data.validate(full=True)  # the bytes come from another program
                    yield chunk.data
            finally:
                reader.cancel()  # stops the server early if we stopped early
    except pa.ArrowException as error:  # one kind of error for callers, whatever the transport
        raise ValueError(f"Could not fetch from {location}: {str(error).split('. Detail:')[0]}") from error


def read(envelope: Any, policy: FetchPolicy = FetchPolicy()) -> Iterator[pa.RecordBatch]:
    """The data batch by batch. Flight streams arrive as they are produced; stop iterating to cancel the rest."""
    envelope = check_envelope(envelope)
    where = envelope["transport"]
    if where["kind"] != "flight":
        yield from fetch(envelope, policy).to_batches()
        return
    budget = [policy.max_memory]
    for endpoint in where["endpoints"]:
        yield from _flight_batches(endpoint, policy, budget)


def fetch(envelope: Any, policy: FetchPolicy = FetchPolicy()) -> pa.Table:
    """The whole table. Raises ValueError when the envelope or the data fails a check."""
    envelope = check_envelope(envelope)
    where = envelope["transport"]
    try:
        if where["kind"] == SHM_MEMFD:
            if not hasattr(_core, "seals"):
                raise ValueError("memfd shared memory needs Linux")
            return _from_memfd(envelope, policy)
        if where["kind"] == SHM_POSIX:
            if not hasattr(_core, "shm_open"):
                raise ValueError("POSIX shared memory is not available on this platform")
            return _from_posix(envelope, policy)
    except OSError as error:
        raise ValueError(f"Could not reach the shared memory: {error}") from error
    endpoints, budget = where["endpoints"], [policy.max_memory]
    if len(endpoints) == 1:
        parts = [list(_flight_batches(endpoints[0], policy, budget))]
    else:  # pull the partitions side by side; the budget is shared, and approximate while they race
        with ThreadPoolExecutor(min(len(endpoints), 8)) as pool:
            parts = list(pool.map(lambda e: list(_flight_batches(e, policy, budget)), endpoints))
    batches = [batch for part in parts for batch in part]
    if not batches:
        schema = envelope["format"].get("schemaIpcBase64")
        if not schema:
            raise ValueError("The stream was empty and carried no schema")
        return pa.Table.from_batches([], pa.ipc.read_schema(pa.py_buffer(base64.b64decode(schema))))  # empty_table() cannot make every type
    return pa.Table.from_batches(batches)
