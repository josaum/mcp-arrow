"""The client side of the out-of-band data plane.

    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        found = await arrow.call_tool(client, "search", {"query": "..."})
        found.result            # what the model sees: a short summary and a handle
        await found.table()     # the rows, fetched out of band; mapped, not copied, from sealed shared memory
        await arrow.release(client, found)

The format is specified in ``docs/data-plane.md``.
"""

from __future__ import annotations

import weakref
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import anyio
import pyarrow as pa
from mcp.client.client import Client
from mcp.client.extension import ClientExtension
from mcp_types import CallToolResult

from .columns import _table_in, call_tool_with_columns
from .dataplane import EXTEND_LEASE_METHOD, RELEASE_METHOD, ExtendLeaseParams, ReleaseParams
from .envelope import EXT, HANDLE_RE, INPUTS_META, LOOPBACK, VERSION, available_transports, check_envelope, host_id
from .fetch import FetchPolicy, fetch, read


@dataclass
class DataResult:
    """A tool call's answer. ``handle`` is None when the server gave none: the rows are in the message then."""

    result: CallToolResult
    handle: str | None
    envelope: dict[str, Any] | None
    _owner: DataClient = field(repr=False)
    _table: pa.Table | None = field(default=None, repr=False)
    _key: str | None = field(default=None, repr=False)

    async def table(self) -> pa.Table | None:
        """The rows as a table: fetched from the data plane on first use, or built from the inline rows."""
        if self._table is None and self.envelope is not None:
            self._table = await anyio.to_thread.run_sync(self._owner._fetched, self.result, self.envelope, self._key)
        return self._table

    def read(self) -> Iterator[pa.RecordBatch]:
        """The rows batch by batch, as they arrive. Stop iterating to cancel the rest of a Flight stream."""
        if self.envelope is None:
            return iter(self._table.to_batches() if self._table is not None else ())
        return self._owner.read(self.envelope)


def _texts(value: Any) -> Iterator[str]:
    """Every text in the arguments of a tool: a tool can take handles in a list, or by name in an object."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for each in value.values():
            yield from _texts(each)
    elif isinstance(value, (list, tuple)):
        for each in value:
            yield from _texts(each)


class DataClient(ClientExtension):
    """Advertises the data plane to servers, and fetches what their handles point to.

    Args:
        transports: What to accept, best first. Defaults to everything this platform supports.
        inline_threshold: Ask servers to send tables smaller than this many bytes in the message itself.
        max_memory, flight_hosts, trust_posix: See ``FetchPolicy``. By default Flight tickets may only point
            to this machine; name the hosts you expect, or ``"*"``.
    """

    identifier = EXT

    def __init__(
        self,
        *,
        transports: Sequence[str] | None = None,
        inline_threshold: int = 32 * 1024,
        max_memory: int = 1 << 30,
        flight_hosts: Sequence[str] = LOOPBACK,
        trust_posix: bool = False,
    ) -> None:
        supported = available_transports()
        unknown = set(transports or ()) - set(supported)
        if unknown:
            raise ValueError(f"Not available on this platform: {', '.join(sorted(unknown))}")
        self.policy = FetchPolicy(max_memory, tuple(flight_hosts), trust_posix)
        self.offer: dict[str, Any] = {
            "version": VERSION,
            "transports": list(transports) if transports is not None else list(supported),
            "compression": ["zstd", "lz4_frame", "none"],
            "inlineThresholdBytes": inline_threshold,
            "hostId": host_id(),
        }
        self._known: dict[str, tuple[dict[str, Any], weakref.ref[Client]]] = {}

    def settings(self) -> dict[str, Any]:
        return dict(self.offer)

    async def call_tool(
        self, client: Client, name: str, arguments: Mapping[str, Any] | None = None, *, key: str | None = "rows",
        tables: Mapping[str, Any] | None = None, **options: Any,
    ) -> DataResult:
        """Calls a tool, telling the server what this client can fetch.

        A handle in the arguments that came from another server, at any depth, is passed along with its descriptor, so
        the two servers move the data between themselves and it never passes through this program.

        Args:
            key: Where the result keeps its rows when the server sends them inline.
            tables: One table to send as an argument, by name. See ``call_tool_with_columns``.
            options: Passed on to ``client.call_tool``.
        """
        meta: dict[str, Any] = {**(options.pop("meta", None) or {}), EXT: self.offer}
        foreign = {
            value: known[0]
            for value in _texts(arguments or {})
            if (known := self._known.get(value)) is not None and known[1]() is not client
        }
        if foreign:
            meta[INPUTS_META] = foreign
        answer = await call_tool_with_columns(client, name, arguments, key=key, tables=tables, meta=meta, **options)
        envelope = (answer.result.meta or {}).get(EXT)
        if envelope is None:
            return DataResult(answer.result, None, None, self, answer.table)
        envelope = check_envelope(envelope)
        if len(self._known) > 4096:  # forget the oldest; their leases are long gone
            for handle in list(self._known)[:1024]:
                del self._known[handle]
        self._known[envelope["handleId"]] = (envelope, weakref.ref(client))
        return DataResult(answer.result, envelope["handleId"], envelope, self, _key=key)

    def fetch(self, source: Any) -> pa.Table:
        """The table behind a result, an envelope or a handle id. Blocks while it fetches."""
        return fetch(self._envelope(source), self.policy)

    def read(self, source: Any) -> Iterator[pa.RecordBatch]:
        """Like ``fetch``, batch by batch."""
        return read(self._envelope(source), self.policy)

    async def table(self, source: Any, key: str = "rows") -> pa.Table | None:
        """The rows of any tool result: fetched when it carries a handle, built from its inline rows otherwise."""
        if isinstance(source, DataResult):
            return await source.table()
        if isinstance(source, CallToolResult):
            envelope = (source.meta or {}).get(EXT)
            return _table_in(source, key) if envelope is None else await anyio.to_thread.run_sync(self._fetched, source, envelope, key)
        return await anyio.to_thread.run_sync(self.fetch, source)

    async def release(self, client: Client, *handles: Any, reason: str = "consumed") -> int:
        """Tells the server it can free these handles now. Returns how many it freed."""
        ids = [self._handle(handle) for handle in handles]
        for handle in ids:
            self._known.pop(handle, None)
        return (await client.request(RELEASE_METHOD, ReleaseParams(handle_ids=ids, reason=reason))).released

    async def extend_lease(self, client: Client, handle: Any, seconds: float | None = None) -> str:
        """Keeps a handle alive for longer. Returns the new expiry. Raises ``MCPError`` when it is already gone."""
        params = ExtendLeaseParams(handle_id=self._handle(handle), ttl_ms=None if seconds is None else int(seconds * 1000))
        answer = await client.request(EXTEND_LEASE_METHOD, params)
        known = self._known.get(answer.handle_id)
        if known is not None:
            known[0]["lease"] = {**known[0]["lease"], "expiresAt": answer.expires_at}
        return answer.expires_at

    def _fetched(self, result: CallToolResult, envelope: Any, key: str | None) -> pa.Table | None:
        """The table behind a result's envelope. A small result can have its rows in the message as well. They are less
        exact, as JSON has fewer types, but they are there when the handle is gone or cannot be reached from here."""
        try:
            return self.fetch(envelope)
        except ValueError:
            content = result.structured_content
            rows = content.get(key) if isinstance(content, dict) else None
            table = _table_in(result, key)
            if table is None and rows != []:
                raise
            return table

    def _handle(self, source: Any) -> str:
        if isinstance(source, DataResult):
            source = source.handle
        elif isinstance(source, Mapping):
            source = source.get("handleId")
        if not isinstance(source, str) or not HANDLE_RE.fullmatch(source):
            raise ValueError("Expected a result with a handle, or a handle id")
        return source

    def _envelope(self, source: Any) -> Mapping[str, Any]:
        if isinstance(source, DataResult):
            source = source.envelope
        elif isinstance(source, CallToolResult):
            source = (source.meta or {}).get(EXT)
        elif isinstance(source, str):
            source = self._known.get(source, (None,))[0]
        if not isinstance(source, Mapping):
            raise ValueError("There is no data-plane handle here")
        return source
