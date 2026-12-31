"""Which rows of a message travel as columns. The wire format itself is in ``_core.cpp``."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import pyarrow as pa  # loads the Arrow C++ library that _core links to
import pyarrow.compute as pc

from . import _core

Message = dict[str, Any]
Compression = Literal["lz4", "zstd"] | None

rows_from_table = _core.rows_from_table


@dataclass(frozen=True)
class RowsAt:
    """Where a message keeps its rows. ``key`` is None when structuredContent is itself the list."""

    where: Literal["result", "arguments"]
    key: str | None


@dataclass(frozen=True)
class Frame:
    """A decoded message. When ``table`` is set, ``message`` has None where the rows go."""

    message: Message
    table: pa.Table | None = None
    at: RowsAt | None = None
    max_memory: int | None = None

    @property
    def layout(self) -> Literal["control", "table"]:
        return "control" if self.table is None else "table"

    def with_rows(self, rows: list[Any] | None = None) -> Message:
        """The message with ordinary rows in it, or with ``rows`` in their place."""
        if self.table is None or self.at is None:
            return self.message
        return _put_rows(self.message, self.at, rows_from_table(self.table, self.max_memory) if rows is None else rows)


def table_from_rows(rows: Sequence[Mapping[str, Any]]) -> pa.Table:
    """Builds a table from rows, or raises ValueError when they are not flat and uniform."""
    if not rows:
        raise ValueError("There are no rows to take column types from")
    table = _core.plan_table([dict(r) for r in rows])
    if table is None:
        raise ValueError("These rows are not flat and uniform, so they cannot become columns")
    return table


def to_table(data: Any) -> pa.Table:
    """An Arrow table from a table, a pandas or Polars DataFrame, a DuckDB result, or anything else that exports Arrow.

    A pandas index is left out. Call ``reset_index()`` first to keep it.
    """
    if isinstance(data, pa.Table):
        return data
    if type(data).__module__.partition(".")[0] == "pandas" and hasattr(data, "columns"):
        return pa.Table.from_pandas(data, preserve_index=False)
    if hasattr(data, "__arrow_c_stream__") or isinstance(data, pa.RecordBatch):
        return pa.table(data)
    raise TypeError(f"{type(data).__name__} cannot be read as an Arrow table")


def _has_union(kind: pa.DataType) -> bool:
    if isinstance(kind, pa.BaseExtensionType):
        return _has_union(kind.storage_type)
    if pa.types.is_dictionary(kind) or pa.types.is_run_end_encoded(kind):
        return _has_union(kind.value_type)
    return pa.types.is_union(kind) or any(_has_union(kind.field(i).type) for i in range(kind.num_fields))


def byte_size(table: pa.Table) -> int:
    """The bytes a table's rows take, which are fewer than its buffers hold when it is a slice.

    ``nbytes`` says so, but it ends the process at a union without rows that was read from a file or a stream (Arrow 27).
    Columns with a union in them are therefore counted with all that their buffers hold.
    """
    return sum(column.get_total_buffer_size() if _has_union(column.type) else column.nbytes for column in table.columns)


def _find_rows(message: Message) -> tuple[RowsAt, pa.Table] | None:
    result = message.get("result")
    content = result.get("structuredContent") if isinstance(result, dict) else None
    if isinstance(content, list):
        candidates: list[tuple[str | None, list[Any]]] = [(None, content)]
    elif isinstance(content, dict):
        candidates = [(k, v) for k, v in content.items() if isinstance(v, list)]
        candidates.sort(key=lambda kv: -len(kv[1]))
    else:
        return None
    for key, rows in candidates:
        table = _core.plan_table(rows)
        if table is not None:
            return RowsAt("result", key), table
    return None


def _put_rows(message: Message, at: RowsAt, rows: Any) -> Message:
    if at.where == "arguments":
        params = message.get("params") or {}
        return {**message, "params": {**params, "arguments": {**(params.get("arguments") or {}), at.key: rows}}}
    result = message.get("result") or {}
    content = rows if at.key is None else {**(result.get("structuredContent") or {}), at.key: rows}
    return {**message, "result": {**result, "structuredContent": content}}


def encode(message: Message, table: pa.Table | None = None, at: RowsAt | None = None, *, compression: Compression = None) -> bytes:
    """Encodes a message. Pass ``table`` and ``at`` when its rows are already a table; rows in the message are then ignored.

    Compression applies to tables only: control messages are too small to gain from it.
    """
    if table is None or at is None:
        found = _find_rows(message)
        if found is None:
            return _core.encode_control(message)
        at, table = found
    return _core.encode_table(_put_rows(message, at, None), table, at.where, at.key, compression)


def decode(data: Any, *, max_memory: int = 1024 * 1024 * 1024) -> Frame:
    """Opens one frame. Columns stay as columns until ``with_rows()`` is called."""
    message, table, where, key = _core.decode(data, max_memory)
    return Frame(message) if table is None else Frame(message, table, RowsAt(where, key), max_memory)


def _plain_list(views: pa.Array, kind: pa.DataType) -> pa.Array:
    """A list-view array as an ordinary list array. Arrow 27's own cast writes one offset too few, which is invalid memory."""
    ends = pc.cumulative_sum(pc.fill_null(pc.list_value_length(views), 0).cast(pa.int64())).to_pylist()
    make = pa.LargeListArray if pa.types.is_large_list(kind) else pa.ListArray
    offsets = pa.array([0, *ends], pa.int64() if make is pa.LargeListArray else pa.int32())
    return make.from_arrays(offsets, views.flatten(), type=kind, mask=views.is_null())


def portable(table: pa.Table) -> pa.Table:
    """The same values in layouts every Arrow library reads: run-end, list-view and 32/64-bit decimal columns are converted."""
    for i, field in enumerate(table.schema):
        kind, column = field.type, table.column(i)
        if pa.types.is_run_end_encoded(kind):
            column = pa.chunked_array([pc.run_end_decode(c) for c in column.chunks], kind.value_type)
        elif pa.types.is_list_view(kind):
            column = pa.chunked_array([_plain_list(c, pa.list_(kind.value_field)) for c in column.chunks], pa.list_(kind.value_field))
        elif pa.types.is_large_list_view(kind):
            column = pa.chunked_array([_plain_list(c, pa.large_list(kind.value_field)) for c in column.chunks], pa.large_list(kind.value_field))
        elif pa.types.is_decimal32(kind) or pa.types.is_decimal64(kind):
            column = column.cast(pa.decimal128(kind.precision, kind.scale))
        else:
            continue
        table = table.set_column(i, field.with_type(column.type), column)
    return table
