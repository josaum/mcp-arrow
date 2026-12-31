"""A server that uses every part of MCP, and one check that exercises all of it from a client."""

import anyio
import mcp_types as types
import pytest
from mcp import MCPError
from mcp.server.mcpserver import Context, MCPServer
from pydantic import BaseModel


class Answer(BaseModel):
    ok: bool


def create_everything() -> MCPServer:
    server = MCPServer("everything", instructions="Try it all")

    @server.tool()
    async def steps(n: int, ctx: Context) -> str:
        for i in range(n):
            await ctx.report_progress(i + 1, n, f"step {i + 1}")
            await ctx.info(f"log {i + 1}")
        return "done"

    @server.tool()
    async def wait(ctx: Context) -> str:
        await anyio.sleep(30)
        return "never"

    @server.tool()
    async def media() -> list[types.ContentBlock]:
        return [
            types.ImageContent(type="image", data="iVBORw0KGgo=", mime_type="image/png"),
            types.AudioContent(type="audio", data="UklGRg==", mime_type="audio/wav"),
            types.ResourceLink(type="resource_link", uri="demo://note", name="note"),
        ]

    @server.tool()
    async def touch(ctx: Context) -> str:
        await ctx.notify_resource_updated("demo://note")
        await ctx.notify_tools_changed()
        return "touched"

    @server.tool()
    async def fail() -> str:
        raise RuntimeError("on purpose")

    @server.resource("demo://note", mime_type="text/plain")
    def note() -> str:
        return "a note — ação"

    @server.resource("demo://blob", mime_type="application/octet-stream")
    def blob() -> bytes:
        return bytes(range(256))

    @server.resource("demo://items/{name}")
    def item(name: str) -> str:
        return f"item {name}"

    @server.prompt()
    def greet(who: str) -> str:
        return f"Say hello to {who}"

    @server.completion()
    async def complete(ref, argument, context):
        return types.Completion(values=[v for v in ("Ana", "Antonio", "Bia") if v.startswith(argument.value)], total=2, has_more=False)

    return server


async def check_everything_in_mcp(client, *, logs: list, modern: bool) -> None:
    assert {t.name for t in (await client.list_tools()).tools} == {"steps", "wait", "media", "touch", "fail"}
    seen = []

    async def progress(value, total, message):
        seen.append((value, total, message))

    assert (await client.call_tool("steps", {"n": 3}, progress_callback=progress)).content[0].text == "done"
    assert seen == [(1, 3, "step 1"), (2, 3, "step 2"), (3, 3, "step 3")]
    assert [m.data for m in logs] == ["log 1", "log 2", "log 3"]
    assert [c.type for c in (await client.call_tool("media")).content] == ["image", "audio", "resource_link"]
    assert (await client.call_tool("fail")).is_error
    with anyio.move_on_after(0.2) as scope:
        await client.call_tool("wait")
    assert scope.cancelled_caught

    assert {str(r.uri) for r in (await client.list_resources()).resources} == {"demo://note", "demo://blob"}
    assert (await client.list_resource_templates()).resource_templates[0].uri_template == "demo://items/{name}"
    assert (await client.read_resource("demo://note")).contents[0].text == "a note — ação"
    assert len((await client.read_resource("demo://blob")).contents[0].blob) == 344
    assert (await client.read_resource("demo://items/x")).contents[0].text == "item x"
    assert (await client.list_prompts()).prompts[0].name == "greet"
    assert "hello to Bia" in (await client.get_prompt("greet", {"who": "Bia"})).messages[0].content.text
    done = await client.complete(types.PromptReference(type="ref/prompt", name="greet"), {"name": "who", "value": "An"})
    assert done.completion.values == ["Ana", "Antonio"]

    if modern:
        async with client.listen(resource_subscriptions=["demo://note"], tools_list_changed=True) as events:
            await client.call_tool("touch")
            got = set()
            with anyio.fail_after(5):
                async for event in events:
                    got.add(type(event).__name__)
                    if len(got) == 2:
                        break
            assert "ResourceUpdated" in got
    else:
        await client.send_ping()
        with pytest.raises(MCPError, match="Method not found"):  # the Python SDK's server does not implement it
            await client.set_logging_level("warning")
