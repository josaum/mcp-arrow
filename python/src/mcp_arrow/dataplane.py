"""The server side of the out-of-band data plane.

MCP stays the control channel, in ordinary JSON. A tool that produces a large table answers with a short
description and a *handle*; the bytes wait in shared memory or behind an Arrow Flight ticket, and only a
client that wants them fetches them. The model sees the description, never the rows.

    plane = DataPlane()
    server = MCPServer("search", extensions=[plane])

    @server.tool()
    async def search(query: str, ctx: Context) -> CallToolResult:
        return plane.result(ctx, find(query))            # a handle, or plain rows for clients without the extension

    @server.tool()
    async def rerank(handle: str, ctx: Context) -> CallToolResult:
        return plane.result(ctx, best(plane.table(ctx, handle)))   # no bytes move: the table is already here

The format is specified in ``docs/data-plane.md``.
"""

from __future__ import annotations

import atexit
import base64
import hashlib
import hmac
import os
import secrets
import shutil
import socket
import sys
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
from mcp import MCPError, Method
from mcp.server.extension import Extension
from mcp.server.mcpserver.exceptions import ToolError
from mcp_types import Annotations, CallToolResult, RequestParams, Result, TextContent

from . import _core
from .codec import byte_size, portable, to_table
from .columns import columns_out
from .envelope import (
    EXT, EXTEND_LEASE, FLIGHT_GRPC, FLIGHT_UDS, HANDLE_RE, INPUTS_META, LOOPBACK, RELEASE, SHM_MEMFD, SHM_POSIX, VERSION,
    available_transports, columns_of, file_digest, host_id, iso, new_handle_id, summarize,
)
from .fetch import FetchPolicy, fetch, map_region


class ReleaseParams(RequestParams):
    handle_ids: list[str]
    reason: str | None = None


class Released(Result):
    released: int


class ExtendLeaseParams(RequestParams):
    handle_id: str
    ttl_ms: int | None = None


class LeaseExtended(Result):
    handle_id: str
    expires_at: str


RELEASE_METHOD = Method(RELEASE, ReleaseParams, Released)
EXTEND_LEASE_METHOD = Method(EXTEND_LEASE, ExtendLeaseParams, LeaseExtended)


@dataclass
class _Entry:
    handle: str
    kind: str
    schema: pa.Schema
    expires: float  # time.time()
    consume_once: bool
    table: pa.Table | None = None
    reader: pa.RecordBatchReader | None = None
    parts: list[pa.Table] = field(default_factory=lambda: [])
    fetched: set[int] = field(default_factory=lambda: set())
    fd: int | None = None
    shm_name: str | None = None
    token: bytes | None = None
    compression: str | None = None


class DataPlane(Extension):
    """Holds tables for clients to fetch out of band. One instance serves a whole process; it is safe to share.

    Args:
        transports: What to offer, best first. Defaults to everything this platform supports: sealed memfd and
            POSIX shared memory for clients on the same machine, then Arrow Flight over a Unix socket and over TCP.
        inline_threshold: Tables smaller than this many bytes are answered in the message itself.
        lease_seconds: How long a handle lives unless its client extends or releases it.
        compression: ``"zstd"`` or ``"lz4"`` for Flight streams, used when the client accepts it.
        portable: Convert column layouts that some Arrow libraries cannot read. The values stay the same.
        flight_location: Where the TCP Flight endpoint listens. Port 0 picks a free one.
        flight_advertise: The address clients should use, if it differs from where the endpoint listens.
        flight: Settings for ``pyarrow.flight.FlightServerBase``, such as ``tls_certificates``.
        max_memory, flight_hosts, trust_posix: Limits for tables this server itself fetches from other servers'
            handles. See ``FetchPolicy``.
    """

    identifier = EXT

    def __init__(
        self,
        *,
        transports: Sequence[str] | None = None,
        inline_threshold: int = 32 * 1024,
        lease_seconds: float = 120.0,
        compression: str | None = None,
        portable: bool = True,
        flight_location: str = "grpc://127.0.0.1:0",
        flight_advertise: str | None = None,
        flight: Mapping[str, Any] | None = None,
        max_memory: int = 1 << 30,
        flight_hosts: Sequence[str] = LOOPBACK,
        trust_posix: bool = False,
    ) -> None:
        supported = available_transports()
        unknown = set(transports or ()) - set(supported)
        if unknown:
            raise ValueError(f"Not available on this platform: {', '.join(sorted(unknown))}")
        if compression not in (None, "zstd", "lz4"):
            raise ValueError(f"Unknown compression: {compression!r}")
        self.transports = tuple(transports) if transports is not None else supported
        self.inline_threshold = inline_threshold
        self.lease_seconds = lease_seconds
        self.host_id = host_id()
        self._compression = compression
        self._portable = portable
        self._flight_location, self._flight_advertise, self._flight_settings = flight_location, flight_advertise, dict(flight or {})
        self._policy = FetchPolicy(max_memory, tuple(flight_hosts), trust_posix)
        self._secret = secrets.token_bytes(32)
        self._entries: dict[str, _Entry] = {}
        self._tokens: dict[bytes, str] = {}
        self._wake = threading.Condition(threading.RLock())
        self._closed = False
        self._keeper: threading.Thread | None = None
        self._directory: str | None = None
        self._claims: socket.socket | None = None
        self._flights: dict[str, tuple[Any, str]] = {}
        _reap_orphans()
        atexit.register(self.close)

    # ------------------------------------------------------------ what the MCP server sees

    def settings(self) -> dict[str, Any]:
        compression = ["none"] if self._compression is None else [{"lz4": "lz4_frame"}.get(self._compression, self._compression), "none"]
        return {
            "version": VERSION, "transports": list(self.transports), "compression": compression, "ipcMetadataVersion": "V5",
            "alignmentBytes": 8, "inlineThresholdBytes": self.inline_threshold, "defaultLeaseTtlMs": int(self.lease_seconds * 1000),
        }

    def methods(self):
        return [RELEASE_METHOD.server_binding(self._on_release), EXTEND_LEASE_METHOD.server_binding(self._on_extend)]

    async def _on_release(self, ctx: Any, params: ReleaseParams) -> Released:
        return Released(released=sum(self.release(handle) for handle in params.handle_ids))

    async def _on_extend(self, ctx: Any, params: ExtendLeaseParams) -> LeaseExtended:
        seconds = self.lease_seconds if params.ttl_ms is None else min(max(params.ttl_ms, 0) / 1000, self.lease_seconds * 10)
        with self._wake:
            entry = self._live(params.handle_id)
            if entry is None:
                raise MCPError(-32602, "Unknown or expired Arrow handle", {"reason": "handle_expired", "handleId": params.handle_id})
            entry.expires = time.time() + seconds
            self._wake.notify_all()
            return LeaseExtended(handle_id=entry.handle, expires_at=iso(entry.expires))

    # ------------------------------------------------------------ for tools

    def result(
        self,
        ctx: Any,
        data: Any,
        *,
        key: str = "rows",
        text: str | None = None,
        rest: Mapping[str, Any] | None = None,
        lease_seconds: float | None = None,
        consume_once: bool = False,
        partitions: int = 1,
        inline_limit: int | None = None,
    ) -> CallToolResult:
        """A tool result for ``data``: a handle when the client can fetch out of band, plain rows otherwise.

        Args:
            data: An Arrow table, a pandas or Polars DataFrame, a DuckDB result, or a ``pyarrow.RecordBatchReader``.
                A reader is not read here: it streams over Flight when the client fetches it, once.
            key: Where the rows go in ``structuredContent`` when they are sent inline.
            text: Replaces the generated summary.
            rest: More fields for ``structuredContent``.
            lease_seconds: How long this handle lives. Defaults to the plane's setting.
            consume_once: Free the data after its first fetch.
            partitions: Split a Flight result into this many tickets, which clients fetch side by side.
            inline_limit: When the rows must go inline, send at most this many and say so.
        """
        offer = self._offer(ctx)
        lazy = isinstance(data, pa.RecordBatchReader)
        table = None if lazy else self._prepared(data)
        kinds = self._choose(offer, table)
        if not kinds and lazy:  # nowhere to stream to: read it, then try again as a table
            table, lazy = self._prepared(data.read_all()), False
            kinds = self._choose(offer, table)
        seconds = self.lease_seconds if lease_seconds is None else lease_seconds
        chosen = (offer or {}).get("compression") or []
        wanted = {"lz4": "lz4_frame"}.get(self._compression or "", self._compression)
        stats: dict[str, Any] = {}
        entry, where, integrity = None, {}, None
        for kind in kinds:
            entry = _Entry(new_handle_id(), kind, (table.schema if table is not None else data.schema), time.time() + seconds, consume_once or lazy)
            entry.compression = self._compression if wanted in chosen else None
            integrity = None
            try:
                if lazy:
                    entry.reader = data
                    where = self._flight_locator(entry, 1)
                elif kind in (SHM_MEMFD, SHM_POSIX):
                    assert table is not None
                    where, integrity = self._share(entry, table)
                else:
                    assert table is not None
                    entry.table = table
                    where = self._flight_locator(entry, max(1, min(partitions, table.num_rows or 1)))
                break
            except (OSError, ValueError, pa.ArrowException):  # no room in shared memory, or no endpoint: try the next way
                entry = None
        if entry is None:
            if table is None:
                table = self._prepared(data.read_all())
            extra = dict(rest or {})
            if inline_limit is not None and table.num_rows > inline_limit:
                extra.update(truncated=True, totalRows=table.num_rows)
                text = (text or f"{table.num_rows} rows") + f" (only the first {inline_limit} are included)"
                table = table.slice(0, inline_limit)
            return columns_out(ctx, table, key=key, text=text or "", rest=extra)
        kind = entry.kind
        size = where.get("lengthBytes") or (byte_size(table) if table is not None else None)
        if entry.table is not None:
            stats = {"numRows": entry.table.num_rows, "numBatches": len(entry.table.to_batches()), "totalBytes": size}
        with self._wake:
            self._entries[entry.handle] = entry
            if entry.token:
                self._tokens[entry.token] = entry.handle
            self._keep()
        shm = kind in (SHM_MEMFD, SHM_POSIX)
        envelope: dict[str, Any] = {
            "version": VERSION,
            "handleId": entry.handle,
            "format": {
                "ipcFraming": "file" if shm else "stream", "metadataVersion": "V5",
                "compression": "none" if shm or not entry.compression else {"lz4": "lz4_frame"}.get(entry.compression, entry.compression),
                "schemaIpcBase64": base64.b64encode(entry.schema.serialize()).decode(),
            },
            "stats": stats,
            "lease": {"issuedAt": iso(time.time()), "expiresAt": iso(entry.expires), "releasePolicy": "consume_once" if entry.consume_once else "explicit_or_ttl"},
            "transport": where,
        }
        if integrity:
            envelope["integrity"] = {"algorithm": "sha256", "footerDigestHex": integrity}
        rows = entry.table.num_rows if entry.table is not None else None
        summary = text or summarize(entry.handle, entry.schema, rows, size, entry.table.slice(0, 3) if entry.table is not None else None)
        return CallToolResult(
            content=[TextContent(type="text", text=summary, annotations=Annotations(audience=["assistant"], priority=0.9))],
            structured_content={
                **(rest or {}), "handleId": entry.handle, "rowCount": -1 if rows is None else rows, "byteSize": -1 if size is None else size,
                "columns": columns_of(entry.schema), "expiresAt": iso(entry.expires),
            },
            _meta={EXT: envelope},
        )

    def table(self, ctx: Any, handle: str) -> pa.Table:
        """The table behind a handle a tool was given.

        A handle this server issued costs nothing: the table is already here. One issued by another server is
        fetched from that server's data plane, when the host passed its descriptor along with the call. That
        fetch blocks; run it with ``anyio.to_thread.run_sync`` if other requests must not wait for it.
        """
        if not isinstance(handle, str) or not HANDLE_RE.fullmatch(handle):
            raise ToolError("That is not an Arrow handle")
        with self._wake:
            entry = self._live(handle)
            if entry is not None and entry.table is not None:
                return entry.table
            reader = None
            if entry is not None:
                reader, entry.reader = entry.reader, None
        if entry is not None:
            if reader is None:
                raise ToolError(f"The stream behind {handle} has already been read")
            table = reader.read_all()  # outside the lock: a stream can be slow. It can be read once, so keep what it gives
            with self._wake:
                entry.table, entry.parts, entry.consume_once = table, [table], False
            return table
        meta = ctx.request_context.meta or {}
        inputs = meta.get(INPUTS_META)
        envelope = inputs.get(handle) if isinstance(inputs, Mapping) else None
        if envelope is None:
            raise ToolError(f"Unknown or expired Arrow handle: {handle}")
        try:
            return fetch(envelope, self._policy)
        except ValueError as error:
            raise ToolError(f"Could not fetch Arrow handle {handle}: {error}") from error

    def release(self, handle: str) -> bool:
        """Frees a handle now. Returns False when it was already gone."""
        with self._wake:
            return self._drop(handle)

    def handles(self) -> list[str]:
        with self._wake:
            return [handle for handle in self._entries if self._live(handle)]

    def close(self) -> None:
        """Frees every handle and stops the side channels. Called by itself when the process exits normally."""
        with self._wake:
            if self._closed:
                return
            self._closed = True
            for handle in list(self._entries):
                self._drop(handle)
            self._wake.notify_all()
            claims, self._claims = self._claims, None
            flights, self._flights = self._flights, {}
            directory, self._directory = self._directory, None
        if claims is not None:
            try:
                claims.shutdown(socket.SHUT_RDWR)  # wakes the thread in accept()
            except OSError:
                pass
            claims.close()
        for server, _ in flights.values():
            server.shutdown()
        if directory:
            shutil.rmtree(directory, ignore_errors=True)
        atexit.unregister(self.close)

    def __enter__(self) -> DataPlane:
        return self

    def __exit__(self, *error: Any) -> None:
        self.close()

    # ------------------------------------------------------------ choosing and storing

    def _offer(self, ctx: Any) -> Mapping[str, Any] | None:
        """What the client said it can receive: on this call, or else in its capabilities."""
        meta = ctx.request_context.meta or {}
        offer = meta.get(EXT)
        if not isinstance(offer, Mapping):
            capabilities = ctx.client_capabilities
            offer = (getattr(capabilities, "extensions", None) or {}).get(EXT)
        if not isinstance(offer, Mapping) or not isinstance(offer.get("transports"), list):
            return None
        return offer

    def _prepared(self, data: Any) -> pa.Table:
        table = to_table(data)
        return portable(table) if self._portable else table

    def _choose(self, offer: Mapping[str, Any] | None, table: pa.Table | None) -> list[str]:
        """The transports to try for this result, best first. Empty means the rows go in the message."""
        if offer is None or self._closed:
            return []
        if table is not None:
            theirs = offer.get("inlineThresholdBytes")
            if byte_size(table) < max(self.inline_threshold, theirs if isinstance(theirs, int) else 0):
                return []
        same_machine = offer.get("hostId") in (None, self.host_id)
        return [
            kind for kind in self.transports
            if kind in offer["transports"] and (kind == FLIGHT_GRPC or same_machine) and (table is not None or kind not in (SHM_MEMFD, SHM_POSIX))
        ]

    def _share(self, entry: _Entry, table: pa.Table) -> tuple[dict[str, Any], str]:
        """Writes the table into shared memory, and keeps only that copy."""
        if entry.kind == SHM_MEMFD:
            fd = _core.memfd_create("mcp-arrow")
        else:
            entry.shm_name = f"/mcpa_{os.getpid():x}_{secrets.token_hex(6)}"  # macOS allows 31 characters
            fd = _core.shm_open(entry.shm_name, True)
        try:
            length = _core.write_ipc_file_shared(table, fd, 8)
            if entry.kind == SHM_MEMFD:
                _core.seal(fd)
            view = map_region(fd, 0, length)
        except BaseException:
            os.close(fd)
            if entry.shm_name:
                _core.shm_unlink(entry.shm_name)
            raise
        entry.table = _core.read_ipc_file(view, self._policy.max_memory, False)  # our own bytes: no need to re-check the data
        where: dict[str, Any] = {"kind": entry.kind, "offsetBytes": 0, "lengthBytes": length}
        if entry.kind == SHM_MEMFD:
            entry.fd, entry.token = fd, secrets.token_bytes(16)
            where.update(udsAncillaryPath=self._claim_path(), transferToken=entry.token.hex(), seals=_core.seals(fd))
        else:
            os.close(fd)
            where.update(shmName=entry.shm_name, modeOctal="0600", unlinkOnAck=True)
        return where, file_digest(view)

    def _live(self, handle: str) -> _Entry | None:
        entry = self._entries.get(handle)
        if entry is not None and entry.expires <= time.time():
            self._drop(handle)
            return None
        return entry

    def _drop(self, handle: str) -> bool:
        entry = self._entries.pop(handle, None)
        if entry is None:
            return False
        if entry.token:
            self._tokens.pop(entry.token, None)
        if entry.fd is not None:
            os.close(entry.fd)  # readers that mapped the memory keep their pages
        if entry.shm_name:
            try:
                _core.shm_unlink(entry.shm_name)
            except OSError:
                pass
        return True

    def _keep(self) -> None:
        """Starts the thread that frees expired handles even when nobody asks for them."""
        self._wake.notify_all()
        if self._keeper is None:
            self._keeper = threading.Thread(target=self._expire, name="mcp-arrow-leases", daemon=True)
            self._keeper.start()

    def _expire(self) -> None:
        with self._wake:
            while not self._closed:
                now = time.time()
                for handle in [h for h, e in self._entries.items() if e.expires <= now]:
                    self._drop(handle)
                soonest = min((e.expires for e in self._entries.values()), default=None)
                self._wake.wait(None if soonest is None else max(0.02, soonest - now))

    def _runtime_directory(self) -> str:
        if self._directory is None:
            # The path of a Unix socket is short: 104 bytes at most on macOS, and a few more on Linux. A place that
            # leaves no room for the name of a socket is passed over, as a temporary directory deep in a tree can be.
            def fits(base: str | None) -> bool:
                return bool(base) and os.access(base, os.W_OK) and len(os.fsencode(os.path.join(base, "mcpa-12345678", "flight.sock"))) < 104

            bases = (os.environ.get("XDG_RUNTIME_DIR"), tempfile.gettempdir(), "/tmp")
            self._directory = tempfile.mkdtemp(prefix="mcpa-", dir=next(filter(fits, bases), None))  # mode 0700
        return self._directory

    # ------------------------------------------------------------ memfd: descriptors over a Unix socket

    def _claim_path(self) -> str:
        with self._wake:
            path = os.path.join(self._runtime_directory(), "fd.sock")
            if self._claims is None:
                self._claims = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self._claims.bind(path)
                os.chmod(path, 0o600)
                self._claims.listen(64)
                threading.Thread(target=self._serve_claims, args=(self._claims,), name="mcp-arrow-claims", daemon=True).start()
            return path

    def _serve_claims(self, listener: socket.socket) -> None:
        while True:
            try:
                link, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=self._answer_claim, args=(link,), daemon=True).start()

    def _answer_claim(self, link: socket.socket) -> None:
        """Sixteen bytes of token in; one status byte out, with the descriptor attached when the token is good."""
        with link:
            try:
                link.settimeout(5)
                token = b""
                while len(token) < 16:
                    more = link.recv(16 - len(token))
                    if not more:
                        return
                    token += more
                with self._wake:
                    entry = self._live(self._tokens.get(token, ""))
                    fd = os.dup(entry.fd) if entry is not None and entry.fd is not None else None
                    if entry is not None and entry.consume_once:
                        self._drop(entry.handle)
                if fd is None:
                    link.sendall(b"\x01")
                    return
                try:
                    socket.send_fds(link, [b"\x00"], [fd])
                finally:
                    os.close(fd)
            except OSError:
                pass

    # ------------------------------------------------------------ Flight: signed tickets

    def _flight_locator(self, entry: _Entry, partitions: int) -> dict[str, Any]:
        location = self._flight_endpoint(entry.kind)
        if entry.table is not None:
            rows = entry.table.num_rows
            cuts = [rows * i // partitions for i in range(partitions + 1)]
            entry.parts = [entry.table.slice(a, b - a) for a, b in zip(cuts, cuts[1:])]
        endpoints = [
            {"ticketBase64": base64.b64encode(self._ticket(entry.handle, part)).decode(), "locations": [location], "expirationTime": iso(entry.expires)}
            for part in range(partitions)
        ]
        return {"kind": "flight", "descriptor": {"type": "PATH", "path": ["mcp-arrow", entry.handle]}, "ordered": True, "endpoints": endpoints}

    def _ticket(self, handle: str, part: int) -> bytes:
        body = f"{handle}.{part}"
        return f"{body}.{hmac.new(self._secret, body.encode(), hashlib.sha256).hexdigest()}".encode()

    def _redeem(self, ticket: bytes) -> tuple[Any, str | None]:
        """What a ticket stands for. A ticket is good for as long as its handle is: until the lease ends or is released."""
        import pyarrow.flight as flight

        try:
            handle, part, signature = ticket.decode("ascii").split(".")
            index = int(part)
            good = hmac.compare_digest(signature.encode(), self._ticket(handle, index).rsplit(b".", 1)[1])
        except ValueError:
            good, handle, index = False, "", 0
        if not good:
            raise flight.FlightUnauthenticatedError("This ticket was not issued by this server")
        with self._wake:
            entry = self._live(handle)
            if entry is None:
                raise flight.FlightServerError("This ticket's handle has expired or was released")
            if entry.reader is not None:  # a stream: hand it over, and it is gone
                data, entry.reader = entry.reader, None
                self._drop(handle)
            elif 0 <= index < len(entry.parts):
                data = entry.parts[index]
                entry.fetched.add(index)
                if entry.consume_once and len(entry.fetched) == len(entry.parts):
                    self._drop(handle)
            else:
                raise flight.FlightServerError("This ticket has already been used")
            return data, entry.compression

    def _flight_endpoint(self, kind: str) -> str:
        import pyarrow.flight as flight

        plane = self

        class Tickets(flight.FlightServerBase):
            def do_get(self, context: Any, ticket: Any) -> Any:
                data, compression = plane._redeem(ticket.ticket)
                return flight.RecordBatchStream(data, options=pa.ipc.IpcWriteOptions(compression=compression))

        with self._wake:
            if kind not in self._flights:
                if kind == FLIGHT_UDS:
                    listen = advertise = f"grpc+unix://{os.path.join(self._runtime_directory(), 'flight.sock')}"
                    server = Tickets(listen)
                else:
                    server = Tickets(self._flight_location, **self._flight_settings)
                    scheme, _, rest = self._flight_location.partition("://")
                    host = rest.rsplit(":", 1)[0]
                    advertise = self._flight_advertise or f"{scheme}://{host}:{server.port}"
                self._flights[kind] = (server, advertise)
            return self._flights[kind][1]


def _reap_orphans() -> None:
    """Removes shared memory left behind by processes of this user that were killed before they could clean up."""
    if sys.platform != "linux":
        return  # elsewhere shared memory cannot be listed
    try:
        names = os.listdir("/dev/shm")
    except OSError:
        return
    for name in names:
        parts = name.split("_")
        if len(parts) != 3 or parts[0] != "mcpa":
            continue
        try:
            if os.stat(f"/dev/shm/{name}").st_uid != os.getuid():
                continue
            os.kill(int(parts[1], 16), 0)
        except ProcessLookupError:
            try:
                os.unlink(f"/dev/shm/{name}")
            except OSError:
                pass
        except (OSError, ValueError):
            continue
