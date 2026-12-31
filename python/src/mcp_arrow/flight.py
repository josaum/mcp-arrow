"""MCP over Arrow Flight.

``FlightServer`` serves one MCP server two ways on the same port:

* **To MCP clients.** ``DoExchange`` with the command ``mcp`` is a full session: notifications, questions to the user,
  subscriptions and the rest. Each message is one frame in ``app_metadata``. Connect with ``flight_channel``.
* **To any Flight client**, in any language, with no MCP library. Tools become datasets. The command is JSON:
  ``{"tool": "query_orders", "arguments": {"rows": 100}}``.

  ============= ====================================================================
  GetFlightInfo runs the tool and keeps the result for a minute, for DoGet to fetch
  DoGet         a tool's result as a table, by that ticket or straight from a command
  DoPut         a table into a tool; its reply comes back as metadata
  DoExchange    a table into a tool, and its result table back
  ListFlights   the tools, with their descriptions and schemas
  DoAction      any other MCP request: the action is the method, the body its params
  ============= ====================================================================

A command may also name ``input`` (the argument the table goes to) and ``key`` (the part of the result to return). Both
can be left out when there is only one candidate.
"""

from __future__ import annotations

import itertools
import json
import secrets
import threading
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Any

import anyio
import pyarrow as pa
import pyarrow.flight as fl
from anyio.abc import ByteReceiveStream, ByteSendStream
from anyio.from_thread import start_blocking_portal
from pydantic_core import to_json

from .bridge import ANY, COLUMNS_META, Call, ColumnBridge, Options
from .channels import serve
from .codec import Message, RowsAt, byte_size, portable, table_from_rows
from .transport import ArrowTransport

SESSION = b"mcp"
RESULT_META = b"mcp.result"
_VERSION = "2026-07-28"


# ---------------------------------------------------------------- client


class _FlightReader(ByteReceiveStream):
    def __init__(self, reader: Any) -> None:
        self._reader = reader

    def _next(self) -> bytes | None:
        try:
            while True:
                chunk = self._reader.read_chunk()
                if chunk.app_metadata is not None:
                    return chunk.app_metadata.to_pybytes()
        except (StopIteration, fl.FlightCancelledError):
            return None

    async def receive(self, max_bytes: int = 65536) -> bytes:
        try:
            data = await anyio.to_thread.run_sync(self._next, abandon_on_cancel=True)
        except fl.FlightError as error:
            raise anyio.BrokenResourceError(str(error)) from error
        if data is None:
            raise anyio.EndOfStream
        return data

    async def aclose(self) -> None:
        await anyio.lowlevel.checkpoint()


class _FlightWriter(ByteSendStream):
    def __init__(self, writer: Any) -> None:
        self._writer = writer
        self._done = False

    async def send(self, item: bytes) -> None:
        try:
            await anyio.to_thread.run_sync(self._writer.write_metadata, item)
        except (fl.FlightError, pa.ArrowException, OSError) as error:
            raise anyio.BrokenResourceError(str(error)) from error

    async def aclose(self) -> None:
        if not self._done:
            self._done = True
            try:
                await anyio.to_thread.run_sync(self._writer.done_writing)
            except (fl.FlightError, pa.ArrowException, OSError):
                pass  # the other side is already gone


@asynccontextmanager
async def flight_channel(
    location: str | fl.FlightClient, *, call_options: fl.FlightCallOptions | None = None, **client: Any
) -> AsyncIterator[tuple[ByteReceiveStream, ByteSendStream]]:
    """An MCP session with a ``FlightServer``: ``Client(ArrowTransport(flight_channel("grpc://host:8815")))``.

    ``client`` goes to ``pyarrow.flight.FlightClient`` (``tls_root_certs``, ``middleware``…), and ``call_options`` to the
    call (headers, for instance). An existing ``FlightClient`` is used as it is, and left open.
    """
    connection = location if isinstance(location, fl.FlightClient) else await anyio.to_thread.run_sync(lambda: fl.connect(location, **client))
    descriptor = fl.FlightDescriptor.for_command(SESSION)
    writer, reader = await anyio.to_thread.run_sync(connection.do_exchange, descriptor, call_options)
    sender = _FlightWriter(writer)
    try:
        yield _FlightReader(reader), sender
    finally:
        with anyio.CancelScope(shield=True):
            await sender.aclose()

            def finish() -> None:
                reader.cancel()  # frees a thread still waiting in read_chunk
                try:
                    writer.close()
                except (fl.FlightError, pa.ArrowException, OSError):
                    pass
                if connection is not location:
                    connection.close()

            await anyio.to_thread.run_sync(finish)


# ---------------------------------------------------------------- server


class _Pipe(ByteReceiveStream, ByteSendStream):
    """One direction of an in-memory byte channel."""

    def __init__(self) -> None:
        self._send, self._receive = anyio.create_memory_object_stream[bytes](16)

    async def send(self, item: bytes) -> None:
        await self._send.send(item)

    async def receive(self, max_bytes: int = 65536) -> bytes:
        return await self._receive.receive()

    async def aclose(self) -> None:
        await self._send.aclose()

    async def abandon(self) -> None:
        await self._send.aclose()
        await self._receive.aclose()


@asynccontextmanager
async def _joined(receive: ByteReceiveStream, send: ByteSendStream) -> AsyncIterator[tuple[ByteReceiveStream, ByteSendStream]]:
    yield receive, send


class _Caller:
    """A bare MCP 2026-07-28 client inside the server's event loop, for requests that arrive as plain Flight calls."""

    def __init__(self, options: Options) -> None:
        self._bridge = ColumnBridge(Options(portable=False, max_frame_bytes=options.max_frame_bytes, max_memory=options.max_memory))
        self._ids = itertools.count(1)
        self._waiting: dict[int, tuple[anyio.Event, list[Message]]] = {}
        self.to_server, self.from_server = _Pipe(), _Pipe()

    async def pump(self) -> None:
        try:
            while True:
                message = self._bridge.open(await self.from_server.receive())
                waiting = self._waiting.get(message.get("id")) if "method" not in message else None
                if waiting:
                    waiting[1].append(message)
                    waiting[0].set()
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            pass
        finally:
            for event, _ in self._waiting.values():
                event.set()

    async def request(self, method: str, params: Message, call: Call | None = None) -> Message:
        number, ref = next(self._ids), secrets.token_hex(16)
        meta = {
            **(params.get("_meta") or {}),
            "io.modelcontextprotocol/protocolVersion": _VERSION,
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": {"name": "arrow-flight", "version": "2.3.0"},
        }
        if call:
            self._bridge.outgoing[ref] = call
            meta[COLUMNS_META] = {"ref": ref, "result": True}
        event, answer = anyio.Event(), []
        self._waiting[number] = (event, answer)
        try:
            await self.to_server.send(self._bridge.encode({"jsonrpc": "2.0", "id": number, "method": method, "params": {**params, "_meta": meta}}))
            await event.wait()
        except anyio.get_cancelled_exc_class():
            with anyio.CancelScope(shield=True), anyio.move_on_after(1):
                cancel = {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": number}}
                await self.to_server.send(self._bridge.encode(cancel))
            raise
        finally:
            self._waiting.pop(number, None)
            self._bridge.outgoing.pop(ref, None)
        if not answer:
            raise fl.FlightUnavailableError("The MCP server has stopped")
        reply = answer[0]
        if "error" in reply:
            raise fl.FlightServerError(f"{reply['error'].get('message')} ({reply['error'].get('code')})", to_json(reply["error"]))
        result = reply["result"]
        if result.get("resultType", "complete") != "complete":
            raise fl.FlightServerError("This request needs answers from a person. Use an MCP session instead.")
        return result


def _command(data: bytes) -> dict[str, Any]:
    try:
        command = json.loads(data)
    except ValueError:
        command = None
    if not isinstance(command, dict) or not isinstance(command.get("tool"), str) or not isinstance(command.get("arguments", {}), dict):
        raise fl.FlightServerError('Expected a command such as {"tool": "name", "arguments": {}}')
    return command


class FlightServer(fl.FlightServerBase):
    """Serves an ``MCPServer`` over Arrow Flight. Like any pyarrow Flight server it starts at once; ``serve()`` blocks.

    Args:
        server: The ``MCPServer`` (or low-level ``Server``).
        location: Where to listen, such as ``grpc://0.0.0.0:8815``. Port 0 picks a free one; see ``port``.
        flight: Settings for ``pyarrow.flight.FlightServerBase``: ``tls_certificates``, ``auth_handler``, ``middleware``…
        keep_seconds: How long GetFlightInfo's results wait for DoGet.
        options: Those of ``Options``. Compression applies to every table sent.
    """

    def __init__(
        self, server: Any, location: str = "grpc://127.0.0.1:0", *, flight: dict[str, Any] | None = None, keep_seconds: float = 60, **options: Any
    ) -> None:
        self._mcp = server
        self._raw_options = options
        self._settings = Options(**options)
        self._keep_seconds = keep_seconds
        self._kept: OrderedDict[bytes, tuple[float, pa.Table]] = OrderedDict()
        self._lock = threading.Lock()
        self._inputs: dict[str, list[str]] = {}
        self._caller = _Caller(self._settings)
        self._portal_context = start_blocking_portal()
        self._portal = self._portal_context.__enter__()
        try:
            self._running = [
                self._portal.start_task_soon(self._caller.pump),
                self._portal.start_task_soon(serve, server, ArrowTransport(_joined(self._caller.to_server, self._caller.from_server), **{**options, "portable": False, "compression": None})),
            ]
            super().__init__(location, **(flight or {}))
        except BaseException:
            self._stop_loop()
            raise

    def _stop_loop(self) -> None:
        portal, self._portal_context = self._portal_context, None
        if portal:
            self._portal.call(self._caller.to_server.aclose)
            self._portal.call(self._caller.from_server.abandon)
            portal.__exit__(None, None, None)

    def shutdown(self) -> None:
        super().shutdown()
        self._stop_loop()

    def __exit__(self, *error: Any) -> None:
        self.shutdown()

    # -- tools as datasets

    def _write_options(self) -> pa.ipc.IpcWriteOptions:
        return pa.ipc.IpcWriteOptions(compression=self._settings.compression)

    def _request(self, context: Any, method: str, params: Message, call: Call | None = None) -> Message:
        """Runs a request on the event loop, and gives it up if the caller hangs up."""
        future = self._portal.start_task_soon(self._caller.request, method, params, call)
        while True:
            try:
                return future.result(timeout=0.5)
            except TimeoutError:
                if future.done():
                    raise
                if context.is_cancelled():
                    future.cancel()
                    raise fl.FlightCancelledError("The caller went away") from None

    def _input_name(self, context: Any, command: dict[str, Any]) -> str:
        if isinstance(command.get("input"), str):
            return command["input"]
        if command["tool"] not in self._inputs:
            self._inputs = {
                tool["name"]: [
                    name for name, schema in (tool["inputSchema"].get("properties") or {}).items()
                    if isinstance(schema, dict) and schema.get("type") == "array"
                ]
                for tool in self._list_tools(context)
            }
        names = self._inputs.get(command["tool"])
        if names is None:
            raise fl.FlightServerError(f"Unknown tool: {command['tool']}")
        if len(names) != 1:
            raise fl.FlightServerError(f'Say which argument the table is for, with "input". Candidates: {names or "none"}')
        return names[0]

    def _list_tools(self, context: Any) -> list[Message]:
        tools: list[Message] = []
        params: Message = {}
        while True:
            page = self._request(context, "tools/list", params)
            tools += page["tools"]
            if page.get("nextCursor") is None:
                return tools
            params = {"cursor": page["nextCursor"]}

    def _run(self, context: Any, command: dict[str, Any], table: pa.Table | None = None) -> pa.Table:
        """Calls a tool and gives back its table, with the rest of the reply in the schema metadata."""
        key = command.get("key")
        call = Call(want=ANY if key is None else key)
        arguments = dict(command.get("arguments", {}))
        if table is not None:
            name = self._input_name(context, command)
            call.input = (table, RowsAt("arguments", name))
            arguments[name] = []
        result = self._request(context, "tools/call", {"name": command["tool"], "arguments": arguments}, call)
        text = "\n".join(c["text"] for c in result.get("content") or [] if c.get("type") == "text")
        if result.get("isError"):
            raise fl.FlightServerError(text or "The tool failed")
        if call.output:
            found = call.output[0]
        else:
            content = result.get("structuredContent")
            rows = content.get(key) if key is not None and isinstance(content, dict) else None
            if isinstance(rows, list) and rows:
                found = table_from_rows(rows)
            elif isinstance(rows, list):
                found = pa.table({})
            elif key is not None:
                raise fl.FlightServerError(f'The result has no rows under "{key}"')
            else:  # not a table: one row, so that every tool can be reached this way
                found = pa.table({"text": [text], "structured_content": pa.array([None if content is None else to_json(content).decode()], pa.string())})
        if self._settings.portable:
            found = portable(found)
        return found.replace_schema_metadata({**(found.schema.metadata or {}), RESULT_META: to_json(result)})

    def get_flight_info(self, context: Any, descriptor: fl.FlightDescriptor) -> fl.FlightInfo:
        table = self._run(context, _command(descriptor.command or b""))
        ticket, now = b"kept:" + secrets.token_hex(16).encode(), time.monotonic()
        with self._lock:
            self._kept[ticket] = (now + self._keep_seconds, table)
            while self._kept and (len(self._kept) > 64 or next(iter(self._kept.values()))[0] < now):
                self._kept.popitem(last=False)
        return fl.FlightInfo(table.schema, descriptor, [fl.FlightEndpoint(ticket, [])], table.num_rows, byte_size(table))

    def do_get(self, context: Any, ticket: fl.Ticket) -> Any:
        if ticket.ticket.startswith(b"kept:"):
            with self._lock:
                expires, table = self._kept.get(ticket.ticket, (0.0, None))
            if table is None or expires < time.monotonic():
                raise fl.FlightServerError("This ticket is unknown or has expired")
        else:
            table = self._run(context, _command(ticket.ticket))
        return fl.RecordBatchStream(table, options=self._write_options())

    def do_put(self, context: Any, descriptor: fl.FlightDescriptor, reader: Any, writer: Any) -> None:
        result = self._run(context, _command(descriptor.command or b""), self._read_table(reader))
        writer.write(pa.py_buffer(result.schema.metadata[RESULT_META]))

    def do_exchange(self, context: Any, descriptor: fl.FlightDescriptor, reader: Any, writer: Any) -> None:
        if descriptor.command == SESSION:
            return self._session(context, reader, writer)
        result = self._run(context, _command(descriptor.command or b""), self._read_table(reader))
        writer.begin(result.schema, options=self._write_options())
        writer.write_table(result)

    def _read_table(self, reader: Any) -> pa.Table:
        schema, batches, size = reader.schema, [], 0
        for chunk in reader:
            if chunk.data is not None:
                size += chunk.data.get_total_buffer_size()  # nbytes ends the process at a union without rows (Arrow 27)
                if size > self._settings.max_memory:
                    raise fl.FlightServerError("The table is too large")
                batches.append(chunk.data)
        table = pa.Table.from_batches(batches, schema)
        table.validate(full=True)  # the bytes come from another program
        return table

    def list_flights(self, context: Any, criteria: bytes) -> Iterator[fl.FlightInfo]:
        for tool in self._list_tools(context):
            if criteria.decode() in tool["name"]:
                about = {b"description": (tool.get("description") or "").encode(), b"input_schema": to_json(tool["inputSchema"])}
                if tool.get("outputSchema"):
                    about[b"output_schema"] = to_json(tool["outputSchema"])
                command = fl.FlightDescriptor.for_command(to_json({"tool": tool["name"]}))
                yield fl.FlightInfo(pa.schema([], metadata=about), command, [], -1, -1)

    def list_actions(self, context: Any) -> list[tuple[str, str]]:
        methods = {
            "server/discover": "Who the server is and what it can do", "tools/list": "The tools", "tools/call": "Call a tool, with a JSON reply",
            "resources/list": "The resources", "resources/templates/list": "The resource templates", "resources/read": "Read a resource",
            "prompts/list": "The prompts", "prompts/get": "Fill in a prompt", "completion/complete": "Suggest argument values",
        }
        return [*methods.items(), ("(any other method)", "Extension methods work the same way")]

    def do_action(self, context: Any, action: fl.Action) -> Iterator[bytes]:
        body = action.body.to_pybytes() if action.body is not None else b""
        try:
            params = json.loads(body or b"{}")
        except ValueError:
            params = None
        if not isinstance(params, dict):
            raise fl.FlightServerError("The action body must be a JSON object of params")
        if action.type == "subscriptions/listen":
            raise fl.FlightServerError("Subscriptions need an MCP session")
        yield to_json(self._request(context, action.type, params))

    # -- sessions

    def _session(self, context: Any, reader: Any, writer: Any) -> None:
        inbound = self._portal.call(_Pipe)
        channel = _joined(inbound, _FlightWriter(_NoClose(writer)))
        session = self._portal.start_task_soon(serve, self._mcp, ArrowTransport(channel, **self._raw_options))
        try:
            while not session.done():
                chunk = reader.read_chunk()
                if chunk.app_metadata is not None:
                    self._portal.call(inbound.send, chunk.app_metadata.to_pybytes())
        except (StopIteration, fl.FlightCancelledError, anyio.BrokenResourceError, anyio.ClosedResourceError):
            pass
        finally:
            self._portal.call(inbound.aclose)
            session.result()


class _NoClose:
    """The server's half of a DoExchange ends when the handler returns, not by a call."""

    def __init__(self, writer: Any) -> None:
        self.write_metadata = writer.write_metadata

    def done_writing(self) -> None:
        pass
