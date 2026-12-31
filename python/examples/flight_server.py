"""The demo server over Arrow Flight, for MCP clients and plain Flight clients alike."""

import os

from demo import COLUMN_TOOLS, create_server

from mcp_arrow.flight import FlightServer

server = FlightServer(create_server(), os.environ.get("LOCATION", "grpc://127.0.0.1:8815"), column_tools=COLUMN_TOOLS)
print(f"Arrow Flight on port {server.port}", flush=True)
server.serve()
