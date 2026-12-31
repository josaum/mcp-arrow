"""MCP server that speaks Arrow IPC on stdin and stdout."""

import os

from demo import COLUMN_TOOLS, create_server

from mcp_arrow import serve_stdio

serve_stdio(create_server(), column_tools=COLUMN_TOOLS, compression="lz4" if os.environ.get("ARROW_LZ4") else None)
