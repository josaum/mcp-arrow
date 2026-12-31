/**
 * Arrow over MCP's Streamable HTTP transport.
 *
 *   client  await client.connect(arrowHttpTransport(new URL('https://…/mcp')));
 *   server  const handler = arrowHandler(createMcpHandler(createServer));
 *
 * It uses ordinary HTTP content negotiation. The client offers `application/vnd.apache.arrow.stream` in Accept, and
 * sends Arrow itself once the server has answered with it. Either side therefore still works with a JSON-only peer.
 * A response body is one or more Arrow streams end to end; a bare end-of-stream marker is a keep-alive.
 */
import { StreamableHTTPClientTransport, type StreamableHTTPClientTransportOptions } from '@modelcontextprotocol/client';
import { ColumnBridge, type BridgeOptions } from './bridge';
import type { JsonRpc } from './codec';
import { registerBridge } from './columns';
import { FrameReader } from './frames';

export const ARROW_STREAM = 'application/vnd.apache.arrow.stream';
const KEEP_ALIVE = new Uint8Array([255, 255, 255, 255, 0, 0, 0, 0]);
const DEFAULT_MAX = 64 * 1024 * 1024;

const typeOf = (h: Headers) => (h.get('content-type') ?? '').split(';')[0].trim().toLowerCase();
const accepts = (h: Headers) => (h.get('accept') ?? '').split(',').some((part) => {
  const [type, ...params] = part.split(';').map((s) => s.trim().toLowerCase());
  return type === ARROW_STREAM && !params.some((p) => /^q=0(\.0*)?$/.test(p));
});
/** The one JSON-RPC message in some text, or null for anything else (batches, OAuth, HTML error pages…). */
function rpcIn(text: string): JsonRpc | null {
  try {
    const m = JSON.parse(text);
    return m && !Array.isArray(m) && m.jsonrpc === '2.0' ? m : null;
  } catch { return null; }
}
function withType(headers: Headers, type: string): Headers {
  const h = new Headers(headers);
  h.set('content-type', type);
  h.delete('content-length');
  return h;
}

/** Reads server-sent events: calls back with each event's data, or with null for a comment, which is a keep-alive. */
export class SseReader {
  private rest = '';
  private data: string[] = [];
  private started = false;

  push(text: string, each: (data: string | null) => void): void {
    this.rest += text;
    if (!this.started && this.rest) { this.rest = this.rest.replace(/^\uFEFF/, ''); this.started = true; }
    for (;;) {
      const m = /\r\n|\n|\r/.exec(this.rest);
      if (!m || (m[0] === '\r' && m.index === this.rest.length - 1)) return; // that \r may be half of \r\n
      const line = this.rest.slice(0, m.index);
      this.rest = this.rest.slice(m.index + m[0].length);
      if (line === '') {
        const data = this.data.join('\n');
        this.data = [];
        if (data) each(data);
      } else if (line.startsWith(':')) each(null);
      else if (line.startsWith('data:')) this.data.push(line.slice(line[5] === ' ' ? 6 : 5));
    }
  }
}

/** Pipes a body through `step`, which may emit any number of chunks per input. Cancelling reaches the source. */
function convert(body: ReadableStream<Uint8Array>, step: (chunk: Uint8Array, emit: (b: Uint8Array) => void) => void, end: () => void): ReadableStream<Uint8Array<ArrayBuffer>> {
  const reader = body.getReader();
  return new ReadableStream({
    async pull(controller) {
      try {
        for (let sent = false; !sent;) {
          const { done, value } = await reader.read();
          if (done) { end(); controller.close(); return; }
          step(value, (b) => { sent = true; controller.enqueue(b as Uint8Array<ArrayBuffer>); });
        }
      } catch (e) {
        end();
        controller.error(e);
        void reader.cancel(e).catch(() => {});
      }
    },
    cancel(reason) { end(); return reader.cancel(reason); },
  });
}

// ---------------------------------------------------------------- client

export type ArrowHttpOptions = StreamableHTTPClientTransportOptions & BridgeOptions & { maxFrameBytes?: number };

/** The SDK's own HTTP client transport (sign-in, headers and all), speaking Arrow with servers that can. */
export function arrowHttpTransport(url: URL, options: ArrowHttpOptions = {}): StreamableHTTPClientTransport {
  const { compression, onwire, columnTools, maxFrameBytes = DEFAULT_MAX, fetch: inner = globalThis.fetch.bind(globalThis), ...sdk } = options;
  const bridge = new ColumnBridge({ compression, onwire, columnTools });
  let peerReadsArrow = false;
  const encoder = new TextEncoder();

  const transport = new StreamableHTTPClientTransport(url, {
    ...sdk,
    async fetch(target, init) {
      const message = init?.method === 'POST' && typeof init.body === 'string' ? rpcIn(init.body) : null;
      if (!message) return inner(target, init); // GET, DELETE and sign-in requests are not ours to change
      const headers = new Headers(init!.headers);
      headers.append('accept', ARROW_STREAM);
      const arrow = peerReadsArrow;
      const body = arrow ? bridge.encode(message).bytes : JSON.stringify(bridge.toJson(message));
      if (arrow) headers.set('content-type', ARROW_STREAM);
      const response = await inner(target, { ...init, headers, body: body as BodyInit });
      const type = typeOf(response.headers);
      if (type !== ARROW_STREAM) return onwire ? observed(response, type) : response;
      peerReadsArrow = true;
      const reader = new FrameReader(maxFrameBytes);
      if (!response.ok || !response.body) { // the SDK reads errors as JSON
        const [frame] = reader.push(new Uint8Array(await response.arrayBuffer()));
        return new Response(frame ? JSON.stringify(bridge.open(frame)) : null, { status: response.status, statusText: response.statusText, headers: withType(response.headers, 'application/json') });
      }
      const stream = convert(response.body, (chunk, emit) => {
        for (const frame of reader.push(chunk)) emit(encoder.encode(`event: message\ndata: ${JSON.stringify(bridge.open(frame))}\n\n`));
      }, () => {});
      return new Response(stream, { status: response.status, statusText: response.statusText, headers: withType(response.headers, 'text/event-stream') });
    },
  });

  /** Lets `onwire` see what a JSON-only server says. */
  function observed(response: Response, type: string): Response {
    if (!response.body || (type !== 'application/json' && type !== 'text/event-stream')) return response;
    const decoder = new TextDecoder();
    const sse = new SseReader();
    let whole = '';
    const see = (text: string | null) => { const m = text && rpcIn(text); if (m) bridge.observeJson('received', m); };
    const stream = convert(response.body, (chunk, emit) => {
      const text = decoder.decode(chunk, { stream: true });
      if (type === 'text/event-stream') sse.push(text, see); else whole += text;
      emit(chunk);
    }, () => see(whole));
    return new Response(stream, { status: response.status, statusText: response.statusText, headers: response.headers });
  }

  registerBridge(transport, bridge);
  const close = transport.close.bind(transport);
  transport.close = async () => { try { await close(); } finally { bridge.dispose(); } };
  return transport;
}

// ---------------------------------------------------------------- server

type FetchHandler = { fetch(request: Request, options?: any): Promise<Response> };

/** Adds Arrow to a fetch-style MCP handler, such as the one from `createMcpHandler`. JSON clients see no difference. */
export function arrowHandler<H extends FetchHandler>(handler: H, options: BridgeOptions & { maxFrameBytes?: number } = {}): H {
  const { maxFrameBytes = DEFAULT_MAX } = options;
  const refuse = (status: number, code: number, text: string) =>
    Response.json({ jsonrpc: '2.0', id: null, error: { code, message: text } }, { status });

  const fetch: FetchHandler['fetch'] = async (request, extra) => {
    const type = typeOf(request.headers);
    const wants = accepts(request.headers);
    if (request.method !== 'POST' || (type !== ARROW_STREAM && !(wants && type === 'application/json' && extra?.parsedBody === undefined))) {
      return handler.fetch(request, extra);
    }
    if (Number(request.headers.get('content-length')) > maxFrameBytes) return refuse(413, -32600, 'Request is too large');
    const bridge = new ColumnBridge(options, wants);
    let handedOver = false;
    try {
      const raw = new Uint8Array(await request.arrayBuffer());
      let message: JsonRpc | null;
      if (type === ARROW_STREAM) {
        const reader = new FrameReader(maxFrameBytes);
        try {
          const frames = reader.push(raw);
          if (frames.length !== 1 || reader.pendingBytes) throw new Error('expected exactly one message');
          message = bridge.open(frames[0]);
        } catch (e) {
          return refuse(400, -32700, `Unreadable Arrow request: ${(e as Error).message}`);
        }
      } else {
        message = rpcIn(new TextDecoder().decode(raw));
        if (message) message = bridge.openJson(message);
      }
      const response = await handler.fetch(new Request(request.url, {
        method: 'POST', headers: withType(request.headers, 'application/json'), signal: request.signal,
        body: message ? JSON.stringify(message) : raw,
      }), extra);
      const answer = typeOf(response.headers);
      if (!message || !wants || !response.body) return response;
      const init = { status: response.status, statusText: response.statusText, headers: withType(response.headers, ARROW_STREAM) };
      init.headers.append('vary', 'Accept');
      if (answer === 'application/json') {
        const text = await response.text();
        const reply = rpcIn(text);
        return reply ? new Response(bridge.encode(reply).bytes as BodyInit, init) : new Response(text, { ...init, headers: response.headers });
      }
      if (answer !== 'text/event-stream') return response;
      const decoder = new TextDecoder();
      const sse = new SseReader();
      handedOver = true;
      return new Response(convert(response.body, (chunk, emit) => {
        sse.push(decoder.decode(chunk, { stream: true }), (data) => {
          const reply = data === null ? null : rpcIn(data);
          if (data === null) emit(KEEP_ALIVE);
          else if (reply) emit(bridge.encode(reply).bytes);
        });
      }, () => bridge.dispose()), init);
    } finally {
      if (!handedOver) bridge.dispose();
    }
  };
  return new Proxy(handler, {
    get(target, key) {
      if (key === 'fetch') return fetch;
      const value = Reflect.get(target, key, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}
