"""Shows what the model sees and what the program gets when a tool answers with a handle.

    python data_client.py                 # shared memory on Linux and macOS
    TRANSPORTS=flight-grpc python data_client.py
"""

import os
import sys
import time
from pathlib import Path

import anyio
from mcp import Client, StdioServerParameters

from mcp_arrow import DataClient

server = StdioServerParameters(command=sys.executable, args=[str(Path(__file__).with_name("data_server.py"))], env=dict(os.environ))


async def main() -> None:
    arrow = DataClient()
    async with Client(server, extensions=[arrow]) as client:
        found = await arrow.call_tool(client, "search", {"count": 50_000})
        print("What the model sees:\n")
        print(found.result.content[0].text)

        start = time.perf_counter()
        table = await found.table()
        took = (time.perf_counter() - start) * 1000
        kind = found.envelope["transport"]["kind"]
        print(f"\nWhat the program gets: {table.num_rows:,} rows, {table.nbytes / 1e6:.0f} MB, over {kind} in {took:.1f} ms")

        best = await arrow.call_tool(client, "rerank", {"handle": found.handle, "keep": 3})
        print(f"\n{best.result.content[0].text}:")
        print((await best.table()).to_pandas().to_string(index=False))

        await arrow.release(client, found)


anyio.run(main)
