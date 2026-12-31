"""Arrow over MCP's Streamable HTTP transport.

    client  async with Client(arrow_http("https://…/mcp")) as client: ...
    server  app = ArrowMiddleware(server.streamable_http_app())

It uses ordinary HTTP content negotiation. The client offers ``application/vnd.apache.arrow.stream`` in Accept, and sends
Arrow itself once the server has answered with it. Either side therefore still works with a JSON-only peer. A response
body is one or more Arrow streams end to end; a bare end-of-stream marker is a keep-alive.
"""

from __future__ import annotations

import codecs
import json
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any

import httpx2
from mcp.client.streamable_http import streamable_http_client
from pydantic_core import to_json

from ._core import FrameReader
from .bridge import ColumnBridge, Options
from .codec import Message

ARROW_STREAM = "application/vnd.apache.arrow.stream"
KEEP_ALIVE = b"\xff\xff\xff\xff\x00\x00\x00\x00"
_LINE = re.compile(r"\r\n|\n|\r(?!\Z)")  # a final \r may be half of \r\n


def _media_type(header: str | None) -> str:
    return (header or "").partition(";")[0].strip().lower()


def _accepts_arrow(header: str) -> bool:
    for part in header.split(","):
        kind, *params = (p.strip().lower() for p in part.split(";"))
        if kind == ARROW_STREAM:
            return not any(re.fullmatch(r"q=0(\.0*)?", p) for p in params)
    return False


def _rpc(text: str | bytes) -> Message | None:
    """The one JSON-RPC message in some text, or None for anything else (batches, sign-in, HTML error pages…)."""
    try:
        message = json.loads(text)
    except ValueError:
        return None
    return message if isinstance(message, dict) and message.get("jsonrpc") == "2.0" else None


class SseReader:
    """Yields each server-sent event's data, or None for a comment, which is a keep-alive."""

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8-sig")("replace")
        self._rest = ""
        self._data: list[str] = []

    def push(self, chunk: bytes) -> Iterator[str | None]:
        self._rest += self._decoder.decode(chunk)
        *lines, self._rest = _LINE.split(self._rest)
        for line in lines:
            if not line:
                data, self._data = "\n".join(self._data), []
                if data:
                    yield data
            elif line.startswith(":"):
                yield None
            elif line.startswith("data:"):
                self._data.append(line[5:].removeprefix(" "))


class _Body(httpx2.AsyncByteStream):
    def __init__(self, chunks: AsyncIterator[bytes], source: httpx2.Response) -> None:
        self._chunks, self._source = chunks, source

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._chunks:
            yield chunk

    async def aclose(self) -> None:
        await self._source.aclose()


class ArrowHttpClient(httpx2.AsyncClient):
    """An ``httpx2.AsyncClient`` that speaks Arrow with MCP servers that can. Everything else passes through unchanged."""

    def __init__(self, options: Options, **settings: Any) -> None:
        super().__init__(**settings)
        self._options = options
        self._peer_reads_arrow = False
        self.bridge = ColumnBridge(options)

    async def send(self, request: httpx2.Request, *, stream: bool = False, **settings: Any) -> httpx2.Response:
        message = None
        if request.method == "POST" and _media_type(request.headers.get("content-type")) == "application/json":
            message = _rpc(await request.aread())
        if message is None:
            return await super().send(request, stream=stream, **settings)
        headers = [(k, v) for k, v in request.headers.multi_items() if k.lower() not in ("content-length", "content-type", "accept", "transfer-encoding")]
        headers.append(("accept", ", ".join(filter(None, (request.headers.get("accept"), ARROW_STREAM)))))
        if self._peer_reads_arrow:
            body, kind = self.bridge.encode(message), ARROW_STREAM
        else:
            body, kind = to_json(self.bridge.to_json(message), inf_nan_mode="null"), "application/json"
        converted = httpx2.Request("POST", request.url, headers=[*headers, ("content-type", kind)], content=body, extensions=request.extensions)
        response = await super().send(converted, stream=True, **settings)
        answer = _media_type(response.headers.get("content-type"))
        if answer == ARROW_STREAM:
            self._peer_reads_arrow = True
            response = await self._from_arrow(response)
        elif self._options.on_wire and answer in ("application/json", "text/event-stream"):
            response = self._rebuilt(response, answer, self._observed(response, answer))
        if not stream:
            await response.aread()
        return response

    @staticmethod
    def _rebuilt(response: httpx2.Response, kind: str, chunks: AsyncIterator[bytes] | bytes) -> httpx2.Response:
        gone = ("content-type", "content-length", "content-encoding", "transfer-encoding")
        headers = [(k, v) for k, v in response.headers.multi_items() if k.lower() not in gone] + [("content-type", kind)]
        body: dict[str, Any] = {"content": chunks} if isinstance(chunks, bytes) else {"stream": _Body(chunks, response)}
        return httpx2.Response(response.status_code, headers=headers, request=response.request, extensions=response.extensions, **body)

    async def _from_arrow(self, response: httpx2.Response) -> httpx2.Response:
        reader = FrameReader(self._options.max_frame_bytes)
        if not response.is_success:  # the SDK reads errors as JSON
            frames = reader.push(await response.aread())
            await response.aclose()
            return self._rebuilt(response, "application/json", to_json(self.bridge.open(frames[0])) if frames else b"")

        async def events() -> AsyncIterator[bytes]:
            async for chunk in response.aiter_bytes():
                for frame in reader.push(chunk):
                    yield b"event: message\ndata: " + to_json(self.bridge.open(frame)) + b"\n\n"

        return self._rebuilt(response, "text/event-stream", events())

    async def _observed(self, response: httpx2.Response, kind: str) -> AsyncIterator[bytes]:
        """Lets ``on_wire`` see what a JSON-only server says."""
        events, whole = SseReader(), bytearray()
        async for chunk in response.aiter_bytes():
            if kind == "application/json":
                whole += chunk
            else:
                for data in events.push(chunk):
                    if data and (message := _rpc(data)):
                        self.bridge.observe_json("received", message)
            yield chunk
        if whole and (message := _rpc(bytes(whole))):
            self.bridge.observe_json("received", message)

    async def __aexit__(self, *error: Any) -> None:
        self.bridge.close()
        await super().__aexit__(*error)


class arrow_http:
    """A transport for ``Client(...)`` that reaches a Streamable HTTP server, in Arrow if the server can.

    Args:
        url: The server's MCP endpoint.
        client: Settings for the ``httpx2.AsyncClient`` underneath: ``headers``, ``auth``, ``verify``, ``proxy``…
        options: Those of ``Options``.
    """

    def __init__(self, url: str, *, client: dict[str, Any] | None = None, **options: Any) -> None:
        settings = {"timeout": httpx2.Timeout(30, read=300), **(client or {})}  # the SDK's own defaults
        self._http = ArrowHttpClient(Options(**options), **settings)
        self._streams = streamable_http_client(url, http_client=self._http)
        self.bridge = self._http.bridge

    async def __aenter__(self):
        await self._http.__aenter__()
        try:
            return await self._streams.__aenter__()
        except BaseException:
            await self._http.__aexit__(None, None, None)
            raise

    async def __aexit__(self, *error: Any) -> bool | None:
        try:
            return await self._streams.__aexit__(*error)
        finally:
            await self._http.__aexit__(None, None, None)


class ArrowMiddleware:
    """ASGI middleware that adds Arrow to a Streamable HTTP app. JSON clients see no difference.

    The keyword arguments are those of ``Options``.
    """

    def __init__(self, app: Any, **options: Any) -> None:
        self.app = app
        self._options = Options(**options)

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope["method"] != "POST":
            return await self.app(scope, receive, send)
        headers = [(k.lower(), v) for k, v in scope["headers"]]
        kind = _media_type(next((v.decode("latin-1") for k, v in headers if k == b"content-type"), None))
        wants = _accepts_arrow(",".join(v.decode("latin-1") for k, v in headers if k == b"accept"))
        if kind != ARROW_STREAM and not (wants and kind == "application/json"):
            return await self.app(scope, receive, send)

        body = bytearray()
        while True:
            part = await receive()
            if part["type"] != "http.request":
                return
            body += part.get("body", b"")
            if len(body) > self._options.max_frame_bytes:
                return await _refuse(send, 413, -32600, "Request is too large")
            if not part.get("more_body"):
                break
        bridge = ColumnBridge(self._options, can_reply=wants)
        try:
            if kind == ARROW_STREAM:
                try:
                    reader = FrameReader(self._options.max_frame_bytes)
                    frames = reader.push(bytes(body))
                    if len(frames) != 1 or reader.pending_bytes:
                        raise ValueError("expected exactly one message")
                    message: Message | None = bridge.open(frames[0])
                except ValueError as error:
                    return await _refuse(send, 400, -32700, f"Unreadable Arrow request: {error}")
            else:
                message = _rpc(bytes(body))
                message = bridge.open_json(message) if message else None
            content = bytes(body) if message is None else to_json(message)
            scope = {**scope, "headers": [
                *((k, v) for k, v in headers if k not in (b"content-type", b"content-length")),
                (b"content-type", b"application/json"), (b"content-length", str(len(content)).encode()),
            ]}
            first = True

            async def replay() -> Any:
                nonlocal first
                if first:
                    first = False
                    return {"type": "http.request", "body": content, "more_body": False}
                return await receive()

            await self.app(scope, replay, _Reply(bridge, send) if wants and message is not None else send)
        finally:
            bridge.close()


class _Reply:
    """Converts one response, JSON or server-sent events, on its way out."""

    def __init__(self, bridge: ColumnBridge, send: Any) -> None:
        self._bridge, self._send = bridge, send
        self._kind = ""
        self._start: Any = None
        self._whole = bytearray()
        self._events = SseReader()

    async def __call__(self, event: Any) -> None:
        if event["type"] == "http.response.start":
            self._kind = _media_type(next((v.decode("latin-1") for k, v in event["headers"] if k.lower() == b"content-type"), None))
            self._start = event
            if self._kind == "text/event-stream":
                await self._send(self._arrow_start())
            elif self._kind != "application/json":
                await self._send(event)
        elif event["type"] != "http.response.body" or self._kind not in ("application/json", "text/event-stream"):
            await self._send(event)
        elif self._kind == "text/event-stream":
            out = b""
            for data in self._events.push(event.get("body", b"")):
                if data is None:
                    out += KEEP_ALIVE
                elif message := _rpc(data):
                    out += self._bridge.encode(message)
            await self._send({**event, "body": out})
        else:
            self._whole += event.get("body", b"")
            if event.get("more_body"):
                return
            message = _rpc(bytes(self._whole))
            await self._send(self._arrow_start() if message else self._start)
            await self._send({"type": "http.response.body", "body": self._bridge.encode(message) if message else bytes(self._whole)})

    def _arrow_start(self) -> Any:
        kept = [(k, v) for k, v in self._start["headers"] if k.lower() not in (b"content-type", b"content-length")]
        return {**self._start, "headers": [*kept, (b"content-type", ARROW_STREAM.encode()), (b"vary", b"Accept")]}


async def _refuse(send: Any, status: int, code: int, text: str) -> None:
    body = to_json({"jsonrpc": "2.0", "id": None, "error": {"code": code, "message": text}})
    headers = [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})
