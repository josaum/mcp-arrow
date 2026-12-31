"""The demo server's tools, with the same sample orders as the TypeScript one."""

import math

import duckdb
import polars as pl
from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult
from typing_extensions import TypedDict

from mcp_arrow import columns_in, columns_out

REGIONS = ["São Paulo", "Rio de Janeiro", "Minas Gerais", "Bahia", "Paraná"]
SKUS = ["KB-104", "MS-220", "DK-310", "HB-007", "CB-415", "ST-090"]
COLUMN_TOOLS = ["summarize_orders", "top_orders"]


class Order(TypedDict):
    order_id: int
    region: str
    sku: str
    quantity: int
    unit_price: float
    returned: bool
    coupon: str | None


def make_orders(count: int) -> list[Order]:
    seed = 7

    def rand() -> float:
        nonlocal seed
        seed = seed * 16807 % 2147483647
        return seed / 2147483647

    return [
        Order(
            order_id=40001 + i, region=REGIONS[int(rand() * 5)], sku=SKUS[int(rand() * 6)], quantity=1 + int(rand() * 12),
            unit_price=math.floor((8 + rand() * 640) * 100 + 0.5) / 100, returned=rand() < 0.07,
            coupon="ANO-NOVO" if rand() < 0.2 else None,
        )
        for i in range(count)
    ]


_frames: dict[int, pl.DataFrame] = {}


def orders_frame(count: int) -> pl.DataFrame:
    if count not in _frames:
        _frames.clear()
        _frames[count] = pl.DataFrame(make_orders(count), schema_overrides={"region": pl.Categorical, "sku": pl.Categorical})
    return _frames[count]


def create_server() -> MCPServer:
    server = MCPServer("arrow-demo-python")

    @server.tool()
    async def query_orders(rows: int, ctx: Context) -> CallToolResult:
        """Returns sample orders as a table"""
        return columns_out(ctx, orders_frame(rows), key="orders", text=f"{rows} sample orders", rest={"source": "sample data"})

    @server.tool()
    async def summarize_orders(orders: list[Order], ctx: Context) -> CallToolResult:
        """Takes a table of orders and totals the revenue by region, with Polars"""
        table = columns_in(ctx, "orders", orders, {"region": "string", "quantity": "number", "unit_price": "number"})
        regions = (
            pl.from_arrow(table).lazy()
            .group_by(pl.col("region").cast(pl.String))
            .agg((pl.col("quantity") * pl.col("unit_price")).sum().round(2).alias("revenue"))
            .sort("revenue", descending=True).collect()
        )
        return columns_out(ctx, regions, key="regions", text=f"{table.num_rows} orders across {regions.height} regions")

    @server.tool()
    async def top_orders(orders: list[Order], limit: int, ctx: Context) -> CallToolResult:
        """Takes a table of orders and returns the largest, with DuckDB SQL"""
        incoming = columns_in(ctx, "orders", orders, {"order_id": "number", "quantity": "number", "unit_price": "number"})
        with duckdb.connect() as db:
            db.register("incoming", incoming)
            top = db.sql(
                "SELECT order_id, quantity * unit_price AS value FROM incoming ORDER BY value DESC, order_id LIMIT ?", params=[limit]
            ).to_arrow_table()
        return columns_out(ctx, top, key="orders", text=f"Top {top.num_rows} orders")

    return server
