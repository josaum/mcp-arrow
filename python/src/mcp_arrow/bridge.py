"""Turns JSON-RPC messages into Arrow bytes and back, and carries tables past the SDK, which only knows JSON.

Every transport here (byte channels, HTTP and Flight) works through one of these.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Any, Final, Literal

import pyarrow as pa

from .codec import Compression, Frame, Message, RowsAt, _put_rows, decode, encode, portable, rows_from_table

COLUMNS_META = "mcp-arrow/columns"
#: For ``Call.want``: take the result's rows as columns whatever they are called.
ANY: Final = object()
TableAt = tuple[pa.Table, RowsAt]


@dataclass(frozen=True)
class WireEvent:
    """``carried`` is what really travelled. When it was JSON, ``data`` is what the message would have been."""

    direction: Literal["sent", "received"]
    data: bytes
    frame: Frame
    carried: Literal["arrow", "json"] = "arrow"


@dataclass
class Call:
    """Tables travelling with one tool call. ``want`` names the result rows the caller will take as columns."""

    input: TableAt | None = None
    output: TableAt | None = None
    want: Any = None


@dataclass(frozen=True)
class Options:
    """Settings every transport takes.

    Attributes:
        compression: ``"lz4"`` or ``"zstd"`` to compress tables. Compressed input is always accepted.
        column_tools: Tools that read their argument rows with ``columns_in``. Every other tool gets plain rows.
        on_wire: Called with each message as it is sent or received.
        portable: Convert column layouts that some Arrow libraries, such as JavaScript's, cannot read. The values stay the same.
        max_frame_bytes: Largest message accepted, as counted on the wire.
        max_memory: Most memory one message may need once decompressed.
    """

    compression: Compression = None
    column_tools: Collection[str] = ()
    on_wire: Callable[[WireEvent], None] | None = None
    portable: bool = True
    max_frame_bytes: int = 64 * 1024 * 1024
    max_memory: int = 1024 * 1024 * 1024


_live: dict[str, ColumnBridge] = {}


def bridge_for(meta: Any) -> ColumnBridge | None:
    """The bridge that delivered a request, while that request can still be answered with columns."""
    mark = meta.get(COLUMNS_META) if meta else None
    via = mark.get("via") if isinstance(mark, dict) else None
    return _live.get(via) if isinstance(via, str) else None


class ColumnBridge:
    def __init__(self, options: Options, *, can_reply: bool = True) -> None:
        """``can_reply`` is False when the other side cannot receive Arrow, so tools must answer with rows."""
        self._options = options
        self._can_reply = can_reply
        self._via = secrets.token_hex(16)
        self._refs: dict[Any, str] = {}
        #: Calls this side is making, by the ``ref`` in their _meta.
        self.outgoing: dict[str, Call] = {}
        #: Calls this side is answering, by request id.
        self.incoming: dict[Any, Call] = {}
        _live[self._via] = self

    def close(self) -> None:
        _live.pop(self._via, None)
        self.outgoing.clear()
        self.incoming.clear()
        self._refs.clear()

    def encode(self, message: Message) -> bytes:
        """Bytes for an outbound message, with any table that belongs to it."""
        table, at = self._table_for(message) or (None, None)
        if table is not None and self._options.portable:
            table = portable(table)
        data = encode(message, table, at, compression=self._options.compression)
        if self._options.on_wire:
            self._options.on_wire(WireEvent("sent", data, decode(data)))
        return data

    def to_json(self, message: Message) -> Message:
        """The outbound message as JSON, for a peer not yet known to read Arrow. Its table becomes rows."""
        attached = self._table_for(message)
        full = _put_rows(message, attached[1], rows_from_table(attached[0])) if attached else message
        self.observe_json("sent", full)
        return full

    def open(self, data: bytes) -> Message:
        """Decodes an inbound frame into what the SDK should see."""
        frame = decode(data, max_memory=self._options.max_memory)
        if self._options.on_wire:
            self._options.on_wire(WireEvent("received", data, frame))
        return self._accept(frame)

    def open_json(self, message: Message) -> Message:
        """An inbound message that came as JSON from a side that can still be answered in Arrow."""
        self.observe_json("received", message)
        return self._accept(Frame(message))

    def observe_json(self, direction: Literal["sent", "received"], message: Message) -> None:
        if self._options.on_wire:
            data = encode(message, compression=self._options.compression)
            self._options.on_wire(WireEvent(direction, data, decode(data), "json"))

    def _table_for(self, message: Message) -> TableAt | None:
        """The table to send with an outbound message, if a caller or a tool attached one."""
        params = message.get("params") or {}
        if "method" in message:
            if message["method"] == "notifications/cancelled":
                self._refs.pop(params.get("requestId"), None)
            mark = (params.get("_meta") or {}).get(COLUMNS_META)
            ref = mark.get("ref") if isinstance(mark, dict) else None
            if message.get("id") is None or ref not in self.outgoing:
                return None
            self._refs[message["id"]] = ref
            return self.outgoing[ref].input
        call = self.incoming.pop(message.get("id"), None)
        result = message.get("result")
        if call is None or not isinstance(result, dict) or result.get("isError") or result.get("resultType") == "input_required":
            return None
        return call.output

    def _accept(self, frame: Frame) -> Message:
        """Decides who gets columns, and hands everyone else ordinary rows."""
        message = frame.message
        if "method" in message:
            params = message.get("params") or {}
            if message["method"] == "notifications/cancelled":
                self.incoming.pop(params.get("requestId"), None)
            columnar = message["method"] == "tools/call" and params.get("name") in self._options.column_tools
            meta = params.get("_meta") or {}
            asked = meta.get(COLUMNS_META)
            if message.get("id") is None or (not asked and not columnar):
                return frame.with_rows()
            keep = columnar and frame.table is not None
            self.incoming[message["id"]] = Call(input=(frame.table, frame.at) if keep else None)
            message = frame.with_rows([]) if keep else frame.with_rows()
            # ``via`` is set here, never trusted from the wire, so a tool only sees it when columns can really be sent.
            wants = self._can_reply and isinstance(asked, dict) and asked.get("result") is True
            params = message["params"]
            meta = {**(params.get("_meta") or {}), COLUMNS_META: {"result": wants, "via": self._via}}
            return {**message, "params": {**params, "_meta": meta}}
        call = self.outgoing.get(self._refs.pop(message.get("id"), ""))
        if frame.table is None or frame.at is None or call is None or call.want is None or call.want not in (ANY, frame.at.key):
            return frame.with_rows()
        call.output = (frame.table, frame.at)
        return frame.with_rows([])
