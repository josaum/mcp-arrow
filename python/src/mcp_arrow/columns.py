"""Tools that read and return Arrow tables without going through rows.

When either side cannot use Arrow, the same code sends ordinary rows instead.
"""

from __future__ import annotations

import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import pyarrow as pa
from mcp.client.client import Client
from mcp.server.mcpserver.exceptions import ToolError
from mcp_types import CallToolResult, TextContent

from .bridge import COLUMNS_META, Call, ColumnBridge, bridge_for
from .codec import RowsAt, rows_from_table, table_from_rows, to_table
from .envelope import EXT

ColumnKind = Literal["number", "string", "boolean"]


def _kind(kind: pa.DataType) -> ColumnKind | None:
    if pa.types.is_dictionary(kind):
        kind = kind.value_type
    if pa.types.is_integer(kind) or pa.types.is_floating(kind):
        return "number"
    if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        return "string"
    return "boolean" if pa.types.is_boolean(kind) else None


def check_columns(table: pa.Table, expect: Mapping[str, ColumnKind]) -> pa.Table:
    """Raises ValueError unless the table has every named column with the right kind of values."""
    for name, kind in expect.items():
        found = table.schema.get_all_field_indices(name)
        if len(found) != 1:
            raise ValueError(f'Column "{name}" is {"repeated" if found else "missing"}')
        actual = table.schema.field(found[0]).type
        if _kind(actual) != kind:
            raise ValueError(f'Column "{name}" should hold {kind} values, but it is {actual}')
    return table


def columns_in(ctx: Any, key: str, rows: Sequence[Mapping[str, Any]], expect: Mapping[str, ColumnKind]) -> pa.Table:
    """A tool's argument rows as a table.

    The tool's input schema sees an empty list when columns arrive, so ``expect`` is what checks them: name every
    column you use. Problems are reported to the caller as a tool error.
    """
    request = ctx.request_context
    bridge = bridge_for(request.meta)
    call = bridge.incoming.get(request.request_id) if bridge else None
    try:
        if call and call.input:
            table, at = call.input
            if at.key != key:
                raise ValueError(f'Expected the table in "{key}", but it came in "{at.key}"')
        else:
            table = table_from_rows(rows)
        return check_columns(table, expect)
    except ValueError as error:
        raise ToolError(str(error)) from error  # the SDK hides the text of any other exception from the caller


def columns_out(ctx: Any, data: Any, *, key: str, text: str = "", rest: Mapping[str, Any] | None = None) -> CallToolResult:
    """A tool result carrying a table: as columns when the caller can take them, as rows otherwise.

    ``data`` can be an Arrow table, a pandas or Polars DataFrame, or a DuckDB result.
    """
    table = to_table(data)
    request = ctx.request_context
    mark = (request.meta or {}).get(COLUMNS_META)
    bridge = bridge_for(request.meta) if isinstance(mark, dict) and mark.get("result") else None
    call = bridge.incoming.get(request.request_id) if bridge else None
    if call:
        call.output = (table, RowsAt("result", key))
    return CallToolResult(
        content=[TextContent(type="text", text=text or f"{table.num_rows} rows")],
        structured_content={**(rest or {}), key: [] if call else rows_from_table(table)},
    )


@dataclass(frozen=True)
class ColumnResult:
    """``table`` is None when the tool failed or returned no rows. ``native`` is True when columns came over the wire,
    and then ``result`` has an empty list where the rows would be."""

    result: CallToolResult
    table: pa.Table | None
    native: bool


async def call_tool_with_columns(
    client: Client,
    name: str,
    arguments: Mapping[str, Any] | None = None,
    *,
    key: str | None = None,
    tables: Mapping[str, Any] | None = None,
    expect: Mapping[str, ColumnKind] | None = None,
    **options: Any,
) -> ColumnResult:
    """Calls a tool and gives back its rows as a table.

    Args:
        key: Where the result keeps its rows. Leave out when only sending columns.
        tables: One table to send, by argument name. Takes the same kinds of data as ``columns_out``.
        expect: Columns the result must have. The tool's output schema cannot check them.
        options: Passed on to ``client.call_tool``.
    """
    if tables and len(tables) > 1:
        raise ValueError("A call can carry one table")
    sent = {k: to_table(v) for k, v in (tables or {}).items()}
    bridge = getattr(client.server, "bridge", None)
    if not isinstance(bridge, ColumnBridge):
        rows = {k: rows_from_table(t) for k, t in sent.items()}
        result = await client.call_tool(name, {**(arguments or {}), **rows}, **options)
        return ColumnResult(result, _checked(_table_in(result, key), expect), False)
    call = Call(want=key)
    for argument, table in sent.items():
        call.input = (table, RowsAt("arguments", argument))
    ref = secrets.token_hex(16)
    bridge.outgoing[ref] = call
    meta = {**(options.pop("meta", None) or {}), COLUMNS_META: {"ref": ref, "result": key is not None}}
    try:
        result = await client.call_tool(name, {**(arguments or {}), **{k: [] for k in sent}}, meta=meta, **options)
        table = call.output[0] if call.output else _table_in(result, key)
        return ColumnResult(result, _checked(table, expect), call.output is not None)
    finally:
        bridge.outgoing.pop(ref, None)


def _checked(table: pa.Table | None, expect: Mapping[str, ColumnKind] | None) -> pa.Table | None:
    return check_columns(table, expect) if table is not None and expect else table


def _table_in(result: CallToolResult, key: str | None) -> pa.Table | None:
    content = result.structured_content
    rows = content.get(key) if key is not None and isinstance(content, dict) else None
    if not isinstance(rows, list) or not rows:
        return None
    try:
        return table_from_rows(rows)
    except ValueError:  # nested or uneven rows: let Arrow work out the types as best it can
        try:
            return pa.Table.from_pylist(rows)
        except (pa.ArrowException, AttributeError, OverflowError, TypeError, ValueError) as error:
            if EXT in (result.meta or {}):
                return None  # the table is behind the envelope, with the types it has. JSON may have written one column in two ways
            raise ValueError("These rows cannot become a table") from error
