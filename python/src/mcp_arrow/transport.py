"""An MCP transport that carries every message as an Arrow IPC stream over a pipe of bytes."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager, AsyncExitStack
from typing import Any

import anyio
import mcp_types as types
from anyio.abc import ByteReceiveStream, ByteSendStream, ByteStream
from mcp.shared.message import SessionMessage

from ._core import FrameReader
from .bridge import ColumnBridge, Options

Channel = AbstractAsyncContextManager[tuple[ByteReceiveStream, ByteSendStream]]


class ArrowTransport:
    """Pass it to ``Client(...)``, or to ``serve(...)`` with a server.

    ``channel`` is ``stdio_channel()``, ``process_channel(...)``, ``flight_channel(...)``, or any connected anyio byte
    stream such as a socket. The keyword arguments are those of ``Options``.
    """

    def __init__(self, channel: Channel | ByteStream, **options: Any) -> None:
        self._channel = channel
        self._options = Options(**options)
        self._stack: AsyncExitStack | None = None
        self.bridge = ColumnBridge(self._options)

    async def __aenter__(self):
        if self._stack is not None:
            raise RuntimeError("This transport is already open")
        async with AsyncExitStack() as stack:
            if isinstance(self._channel, ByteStream):
                receive = send = await stack.enter_async_context(self._channel)
            else:
                receive, send = await stack.enter_async_context(self._channel)
            inbound_send, inbound = anyio.create_memory_object_stream[SessionMessage | Exception](0)
            outbound, outbound_receive = anyio.create_memory_object_stream[SessionMessage](0)
            for stream in (inbound_send, inbound, outbound, outbound_receive):
                stack.push_async_exit(stream)
            tasks = await stack.enter_async_context(anyio.create_task_group())
            tasks.start_soon(self._read, receive, inbound_send)
            tasks.start_soon(self._write, send, outbound_receive)
            stack.callback(tasks.cancel_scope.cancel)
            stack.callback(self.bridge.close)
            self._stack = stack.pop_all()
        return inbound, outbound

    async def __aexit__(self, *error: Any) -> bool | None:
        stack, self._stack = self._stack, None
        return await stack.__aexit__(*error) if stack else None

    async def _read(self, channel: ByteReceiveStream, inbound: Any) -> None:
        reader = FrameReader(self._options.max_frame_bytes)
        async with inbound:
            try:
                while True:
                    try:
                        frames = reader.push(await channel.receive())
                    except ValueError as error:  # framing is lost, so nothing after this can be trusted
                        await inbound.send(error)
                        return
                    for data in frames:
                        try:
                            message = types.jsonrpc_message_adapter.validate_python(self.bridge.open(data), by_name=False)
                        except Exception as error:  # one bad message; the stream itself is still in step
                            await inbound.send(error)
                            continue
                        await inbound.send(SessionMessage(message))
            except (anyio.EndOfStream, anyio.ClosedResourceError, anyio.BrokenResourceError):
                pass

    async def _write(self, channel: ByteSendStream, outbound: Any) -> None:
        try:
            async with outbound:
                async for item in outbound:
                    await channel.send(self.bridge.encode(item.message.model_dump(by_alias=True, exclude_unset=True, mode="json")))
            await channel.aclose()
        except (anyio.ClosedResourceError, anyio.BrokenResourceError):
            pass
