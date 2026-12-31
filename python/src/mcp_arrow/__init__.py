"""MCP over Apache Arrow IPC. Wire-compatible with the TypeScript package in this repository.

``mcp_arrow.flight`` has the Arrow Flight server and client.
"""

from .bridge import Options, WireEvent
from .channels import process_channel, serve, serve_stdio, stdio_channel
from .codec import rows_from_table, table_from_rows, to_table
from .columns import ColumnResult, call_tool_with_columns, check_columns, columns_in, columns_out
from .http import ArrowMiddleware, arrow_http
from .transport import ArrowTransport

__all__ = [
    "ArrowMiddleware", "ArrowTransport", "ColumnResult", "Options", "WireEvent", "arrow_http", "call_tool_with_columns",
    "check_columns", "columns_in", "columns_out", "process_channel", "rows_from_table", "serve", "serve_stdio",
    "stdio_channel", "table_from_rows", "to_table",
]
