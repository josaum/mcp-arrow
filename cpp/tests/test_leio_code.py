"""SQL over what leio-code knows of a repository: integrations/leio-code has the tables, and this server reads them by their
handles. LEIO_CODE names the command: integrations/leio-code/fetch_leio_code.py downloads it."""

import os
import re
import sys

import pyarrow as pa
import pytest
from conftest import BINARY, ROOT
from mcp import Client, StdioServerParameters

from mcp_arrow import DataClient

sys.path.insert(0, str(ROOT / "python/tests"))
from leio_repository import EACH, FILES, SECTIONS, index, write_repository

LEIO = os.environ.get("LEIO_CODE")
pytestmark = [pytest.mark.anyio, pytest.mark.skipif(not LEIO, reason="LEIO_CODE does not name the leio-code command")]


async def test_sql_over_the_symbols_and_the_wiki_of_a_repository(tmp_path):
    root = tmp_path / "orders"
    write_repository(root)
    index(LEIO, root)
    leio = StdioServerParameters(command=sys.executable, args=[str(ROOT / "integrations/leio-code/server.py")], env={**os.environ, "LEIO_REPO": str(root), "LEIO_BIN": LEIO})
    arrow = DataClient()
    async with Client(leio, extensions=[arrow]) as code, Client(StdioServerParameters(command=str(BINARY), args=[], env=dict(os.environ)), extensions=[arrow]) as sql:
        symbols = await arrow.call_tool(code, "symbols", {})
        articles = await arrow.call_tool(code, "articles", {"limit": 5000})
        assert symbols.handle and articles.handle
        tables = {"symbols": symbols.handle, "articles": articles.handle}

        async def ask(statement):
            found = await arrow.call_tool(sql, "query_handles", {"tables": tables, "sql": statement})
            assert not found.result.is_error, found.result.content[0].text
            return (await found.table()).to_pylist()

        assert await ask("select language, count(*) as n from symbols where kind = 'function' group by language order by n desc") == [
            {"language": "rust", "n": FILES * EACH + 1}, {"language": "python", "n": 1}]
        # Which functions does the documentation name? The answer is in neither table alone.
        named = await ask("select distinct s.name from symbols s join articles a on contains(a.body, '`' || s.name || '`') order by s.name")
        assert [row["name"] for row in named] == sorted({f"step_{n % FILES}_{n % EACH}" for n in range(SECTIONS)})
        # The tables are still those of the first server: nothing was taken from it.
        assert pa.compute.sum(pa.compute.starts_with((await symbols.table())["name"], "step_")).as_py() == FILES * EACH
        assert all(re.fullmatch(r"hdl_\w+", handle) for handle in tables.values())
