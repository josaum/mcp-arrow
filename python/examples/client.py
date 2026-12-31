"""Fetches orders as a table, uses them in pandas, and sends them back to be summarized.

    python client.py                                    # talks to server.py
    python client.py node --import tsx stdio-server.ts  # or to any other server on this transport
"""

import sys
from pathlib import Path

import anyio
from mcp import Client

from mcp_arrow import ArrowTransport, call_tool_with_columns, process_channel

command = sys.argv[1:] or [sys.executable, str(Path(__file__).with_name("server.py"))]


def show(event) -> None:
    arrow = "->" if event.direction == "sent" else "<-"
    print(f"{arrow} {event.frame.message.get('method', 'response'):24} {event.frame.layout:8} {len(event.data):>8,} B")


async def main() -> None:
    async with Client(ArrowTransport(process_channel(command), on_wire=show)) as client:
        orders = await call_tool_with_columns(client, "query_orders", {"rows": 5000}, key="orders", expect={"unit_price": "number"})
        assert orders.table is not None
        frame = orders.table.to_pandas()
        kept = frame[~frame.returned]
        print(f"\nGot {len(frame)} orders; {len(kept)} were not returned.\n")
        summary = await call_tool_with_columns(client, "summarize_orders", tables={"orders": kept}, key="regions")
        assert summary.table is not None
        print("\nRevenue by region, without returns:")
        print(summary.table.to_pandas().to_string(index=False))


anyio.run(main)
