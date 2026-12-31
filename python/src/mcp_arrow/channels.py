"""Byte channels: this process's stdin and stdout, or a child process's."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import anyio
from anyio.abc import ByteReceiveStream, ByteSendStream
from mcp.client.stdio import get_default_environment

from .transport import ArrowTransport


class _FdReader(ByteReceiveStream):
    def __init__(self, fd: int) -> None:
        self._fd = fd

    async def receive(self, max_bytes: int = 65536) -> bytes:
        data = await anyio.to_thread.run_sync(os.read, self._fd, max_bytes, abandon_on_cancel=True)
        if not data:
            raise anyio.EndOfStream
        return data

    async def aclose(self) -> None:
        await anyio.lowlevel.checkpoint()


class _FdWriter(ByteSendStream):
    def __init__(self, fd: int) -> None:
        self._fd = fd

    def _write(self, item: bytes) -> None:
        view = memoryview(item)
        while view:
            view = view[os.write(self._fd, view) :]

    async def send(self, item: bytes) -> None:
        try:
            await anyio.to_thread.run_sync(self._write, item)
        except OSError as error:
            raise anyio.BrokenResourceError from error

    async def aclose(self) -> None:
        await anyio.lowlevel.checkpoint()


@asynccontextmanager
async def stdio_channel() -> AsyncIterator[tuple[ByteReceiveStream, ByteSendStream]]:
    """This process's stdin and stdout.

    While open, ``print`` and child processes write to stderr instead, so stray output cannot corrupt the stream.
    """
    sys.stdout.flush()
    wire_in, wire_out = os.dup(0), os.dup(1)
    if sys.platform == "win32":  # pragma: no cover
        import msvcrt

        msvcrt.setmode(wire_in, os.O_BINARY)
        msvcrt.setmode(wire_out, os.O_BINARY)
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)
    os.dup2(2, 1)
    try:
        yield _FdReader(wire_in), _FdWriter(wire_out)
    finally:
        sys.stdout.flush()
        os.dup2(wire_in, 0)
        os.dup2(wire_out, 1)
        # The duplicates stay open: a reader thread may still be blocked on one.


@asynccontextmanager
async def process_channel(
    command: Sequence[str], *, env: dict[str, str] | None = None, cwd: str | os.PathLike[str] | None = None
) -> AsyncIterator[tuple[ByteReceiveStream, ByteSendStream]]:
    """Starts a server and talks to it over its stdin and stdout. Its stderr goes to yours.

    As in the MCP SDK, the child gets only a few basic environment variables, plus ``env``.
    """
    process = await anyio.open_process(
        list(command), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=None, cwd=cwd,
        env={**get_default_environment(), **(env or {})},
    )
    assert process.stdin and process.stdout
    try:
        yield process.stdout, process.stdin
    finally:
        with anyio.CancelScope(shield=True):
            try:
                await process.stdin.aclose()
            except (anyio.BrokenResourceError, anyio.ClosedResourceError, OSError):
                pass
            for stop in (process.terminate, process.kill):
                with anyio.move_on_after(2):
                    await process.wait()
                if process.returncode is not None:
                    break
                try:
                    stop()
                except ProcessLookupError:
                    break
            await process.wait()
            await process.stdout.aclose()


def serve_stdio(server: Any, **options: Any) -> None:
    """Runs an ``MCPServer`` over Arrow on stdin and stdout until the client disconnects. Takes the settings in ``Options``."""

    async def run() -> None:
        transport = ArrowTransport(stdio_channel(), **options)
        await serve(server, transport)

    anyio.run(run)


async def serve(server: Any, transport: ArrowTransport) -> None:
    """Runs an ``MCPServer`` (or low-level ``Server``) over one transport until the client disconnects."""
    lowlevel = getattr(server, "_lowlevel_server", server)  # MCPServer has no public way to run on custom streams
    async with transport as (read, write):
        await lowlevel.run(read, write, lowlevel.create_initialization_options())
