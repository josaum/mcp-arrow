"""The data-plane descriptor that travels in a tool result's ``_meta``, and what both sides share.

A tool result that carries a handle has three parts:

* ``content``: a short summary for the model, with the handle id.
* ``structuredContent``: the logical description (handle id, rows, bytes, columns, expiry).
* ``_meta[EXT]``: this envelope. It says where the bytes are, and is meant for the client program, not the model.

The format is specified in ``docs/data-plane.md``.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import socket
import sys
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from . import _core

EXT = "io.github.josaum/arrow"
#: Request ``_meta`` key under which a host passes another server's envelopes, by handle id.
INPUTS_META = EXT + "-inputs"
RELEASE = EXT + "/release"
EXTEND_LEASE = EXT + "/extendLease"
VERSION = "1.0.0"

SHM_MEMFD, SHM_POSIX, FLIGHT_UDS, FLIGHT_GRPC = "shm-memfd", "shm-posix", "flight-uds", "flight-grpc"
REQUIRED_SEALS = ("F_SEAL_WRITE", "F_SEAL_SHRINK", "F_SEAL_GROW")
LOOPBACK = ("127.0.0.1", "localhost", "::1")
#: Payloads up to this size are digested whole; larger ones by their footer only.
DIGEST_WHOLE_BYTES = 1 << 20

HANDLE_RE = re.compile(r"hdl_[0-9A-HJKMNP-TV-Z]{26}")
_SHM_NAME_RE = re.compile(r"/[A-Za-z0-9_.-]{1,250}")
_HEX32_RE = re.compile(r"[0-9a-f]{32}")
_HEX64_RE = re.compile(r"[0-9a-f]{64}")
_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def available_transports() -> tuple[str, ...]:
    """What this platform can do, fastest first."""
    if sys.platform == "linux":
        return (SHM_MEMFD, SHM_POSIX, FLIGHT_UDS, FLIGHT_GRPC)
    if sys.platform == "win32":
        return (FLIGHT_GRPC,)
    return (SHM_POSIX, FLIGHT_UDS, FLIGHT_GRPC)


def new_handle_id() -> str:
    """``hdl_`` and a ULID: sortable by time, with 80 random bits, so it cannot be guessed."""
    value = (time.time_ns() // 1_000_000) << 80 | secrets.randbits(80)
    return "hdl_" + "".join(_CROCKFORD[(value >> shift) & 31] for shift in range(125, -1, -5))


def host_id() -> str:
    """Identifies this machine, boot and user. Two processes can share memory only when theirs match."""
    try:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        boot = ""
    user = os.getuid() if hasattr(os, "getuid") else ""
    return hashlib.sha256(f"{socket.gethostname()}|{boot}|{user}".encode()).hexdigest()[:16]


def iso(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def file_digest(data: Any) -> str:
    """SHA-256 of an Arrow IPC file: all of it up to 1 MiB, otherwise its footer (which lists every block)."""
    view = memoryview(data)
    if len(view) > DIGEST_WHOLE_BYTES:
        if bytes(view[-6:]) != b"ARROW1":
            raise ValueError("Not an Arrow IPC file")
        footer = int.from_bytes(view[-10:-6], "little", signed=True)
        if footer <= 0 or footer + 10 > len(view):
            raise ValueError("Not an Arrow IPC file")
        view = view[-(footer + 10) :]
    return hashlib.sha256(view).hexdigest()


def columns_of(schema: pa.Schema) -> list[dict[str, Any]]:
    return [{"name": f.name, "arrowType": str(f.type), "nullable": f.nullable} for f in schema]


def _short(value: Any) -> Any:
    if isinstance(value, str):
        return value if len(value) <= 40 else value[:37] + "..."
    if isinstance(value, list):
        return f"[{len(value)} items]"
    if isinstance(value, dict):
        return "{...}"
    return value


def summarize(handle: str, schema: pa.Schema, rows: int | None, size: int | None, preview: pa.Table | None) -> str:
    """The text the model reads in place of the data."""
    shape = f"{rows:,} rows" if rows is not None else "A stream of rows"
    shape += f" in {len(schema.names)} columns" + (f" ({_human(size)})" if size else "")
    lines = [f"{shape}, held as Arrow handle {handle}."]
    fields = ", ".join(f"{f.name}: {f.type}" for f in schema)
    lines.append(f"Schema: [{fields if len(fields) <= 600 else fields[:597] + '...'}]")
    if preview is not None and preview.num_rows:
        try:
            first = [{k: _short(v) for k, v in row.items()} for row in _core.rows_from_table(preview, 1 << 22)]
            lines.append(f"First rows: {first}"[:800])
        except ValueError:
            pass
    lines.append("The rows are not in this message. Pass the handle to a tool that accepts one.")
    return "\n".join(lines)


def _human(size: int) -> str:
    for unit in ("bytes", "kB", "MB", "GB"):
        if size < 1000 or unit == "GB":
            return f"{size:,.0f} {unit}" if unit == "bytes" else f"{size:.1f} {unit}"
        size /= 1000  # type: ignore[assignment]
    raise AssertionError


def _need(mapping: Any, key: str, kind: type | tuple[type, ...], where: str) -> Any:
    value = mapping.get(key) if isinstance(mapping, Mapping) else None
    if not isinstance(value, kind) or isinstance(value, bool) and kind is int:
        raise ValueError(f"Arrow envelope: {where}{key} is missing or has the wrong type")
    return value


def check_envelope(envelope: Any) -> dict[str, Any]:
    """Checks an envelope received from another program. Raises ValueError unless it is well formed."""
    if not isinstance(envelope, Mapping):
        raise ValueError("Arrow envelope: expected an object")
    if _need(envelope, "version", str, "").split(".")[0] != VERSION.split(".")[0]:
        raise ValueError(f"Arrow envelope: version {envelope['version']} is not supported")
    if not HANDLE_RE.fullmatch(_need(envelope, "handleId", str, "")):
        raise ValueError("Arrow envelope: handleId is malformed")
    fmt = _need(envelope, "format", Mapping, "")
    if _need(fmt, "ipcFraming", str, "format.") not in ("file", "stream"):
        raise ValueError("Arrow envelope: format.ipcFraming must be file or stream")
    if _need(fmt, "compression", str, "format.") not in ("none", "zstd", "lz4_frame"):
        raise ValueError("Arrow envelope: format.compression is not supported")
    lease = _need(envelope, "lease", Mapping, "")
    _need(lease, "expiresAt", str, "lease.")
    integrity = envelope.get("integrity")
    if integrity is not None:
        if _need(integrity, "algorithm", str, "integrity.") != "sha256":
            raise ValueError("Arrow envelope: only sha256 digests are supported")
        if not _HEX64_RE.fullmatch(_need(integrity, "footerDigestHex", str, "integrity.")):
            raise ValueError("Arrow envelope: integrity.footerDigestHex is malformed")
    where = _need(envelope, "transport", Mapping, "")
    kind = _need(where, "kind", str, "transport.")
    if kind in (SHM_MEMFD, SHM_POSIX):
        offset = _need(where, "offsetBytes", int, "transport.")
        length = _need(where, "lengthBytes", int, "transport.")
        if offset < 0 or offset % 64 or length < 1 or fmt["ipcFraming"] != "file":
            raise ValueError("Arrow envelope: shared memory needs file framing, a length, and an offset that is a multiple of 64")
        if kind == SHM_MEMFD:
            _need(where, "udsAncillaryPath", str, "transport.")
            if not _HEX32_RE.fullmatch(_need(where, "transferToken", str, "transport.")):
                raise ValueError("Arrow envelope: transport.transferToken is malformed")
        elif not _SHM_NAME_RE.fullmatch(_need(where, "shmName", str, "transport.")) or where["shmName"] in ("/.", "/.."):
            raise ValueError("Arrow envelope: transport.shmName is malformed")
    elif kind == "flight":
        endpoints = _need(where, "endpoints", list, "transport.")
        if not endpoints:
            raise ValueError("Arrow envelope: transport.endpoints is empty")
        for endpoint in endpoints:
            _need(endpoint, "ticketBase64", str, "transport.endpoints[].")
            locations = _need(endpoint, "locations", list, "transport.endpoints[].")
            if not locations or not all(isinstance(x, str) for x in locations):
                raise ValueError("Arrow envelope: transport.endpoints[].locations is malformed")
    else:
        raise ValueError(f"Arrow envelope: unknown transport {kind!r}")
    return dict(envelope)
