"""A vector-search server that answers with handles, not rows.

It speaks ordinary JSON MCP on stdin and stdout. The embeddings travel out of band: through sealed shared
memory when the client is on this machine, and through Arrow Flight otherwise.
"""

import os

import numpy as np
import pyarrow as pa
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult

from mcp_arrow import DataPlane

plane = DataPlane(transports=os.environ["TRANSPORTS"].split(",") if os.environ.get("TRANSPORTS") else None)
server = MCPServer("vector-search", extensions=[plane])


def candidates(count: int, dim: int) -> pa.Table:
    random = np.random.default_rng(7)
    vectors = random.random((count, dim), dtype=np.float32)
    return pa.table({
        "doc_id": pa.array([f"doc_{i}" for i in range(count)]),
        "score": pa.array(np.sort(random.random(count, dtype=np.float32))[::-1]),
        "embedding": pa.FixedSizeListArray.from_arrays(pa.array(vectors.reshape(-1)), dim),
    })


@server.tool()
async def search(count: int, ctx: Context, dim: int = 1024) -> CallToolResult:
    """Finds candidate documents with their embeddings"""
    return plane.result(ctx, candidates(count, dim))


@server.tool()
async def rerank(handle: str, keep: int, ctx: Context) -> CallToolResult:
    """Keeps the candidates closest to the best one. Takes the handle from an earlier search"""
    table = plane.table(ctx, handle).combine_chunks()
    column = table["embedding"].chunk(0)
    vectors = column.values.to_numpy(zero_copy_only=True).reshape(len(column), -1)  # still the shared pages
    closeness = vectors @ vectors[0]
    best = np.argsort(-closeness)[:keep]
    kept = table.select(["doc_id"]).take(pa.array(best)).append_column("closeness", pa.array(closeness[best]))
    return plane.result(ctx, kept, text=f"Kept the {len(best)} closest of {len(column)} candidates")


@server.tool()
async def scan(batches: int, ctx: Context, rows: int = 10_000) -> CallToolResult:
    """Streams rows as they are produced, without holding them all"""
    schema = pa.schema([("n", pa.int64()), ("square", pa.int64())])

    def produce():
        for b in range(batches):
            n = np.arange(b * rows, (b + 1) * rows, dtype=np.int64)
            yield pa.record_batch([n, n * n], schema=schema)

    return plane.result(ctx, pa.RecordBatchReader.from_batches(schema, produce()))


if __name__ == "__main__":
    server.run()
