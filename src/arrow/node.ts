import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Readable, Writable } from 'node:stream';
import { zstdCompressSync } from 'node:zlib';
import { toNodeHandler, type FetchLikeMcpHandler } from '@modelcontextprotocol/node';
import type { BridgeOptions } from './bridge';
import { setZstdEncoder } from './compression';
import { ARROW_STREAM, arrowHandler } from './http';
import type { ByteChannel } from './transport';

/** Node: a readable and writable pair, such as stdin and stdout or a socket. */
export function streamChannel(input: Readable, output: Writable, onClose?: () => void): ByteChannel {
  return {
    open({ data, close, error }) {
      input.on('data', (c: Buffer) => data(c));
      input.once('close', close);
      input.once('end', close);
      input.on('error', error);
      output.on('error', error);
    },
    write: (bytes) => new Promise((resolve, reject) => {
      output.write(bytes, (e) => (e ? reject(e) : resolve()));
    }),
    close() {
      input.pause();
      output.end();
      onClose?.();
    },
  };
}

/** Turns on `compression: 'zstd'` for sending. Needs Node 22.15 or later. */
export function enableZstd(): void {
  if (typeof zstdCompressSync !== 'function') throw new Error('This version of Node has no Zstandard support');
  setZstdEncoder((data) => new Uint8Array(zstdCompressSync(data)));
}

/**
 * Serves a `createMcpHandler` handler from Node's http server (or Express), in Arrow and JSON.
 * The SDK's own `toNodeHandler` reads every body as text, which would destroy Arrow requests.
 */
export function arrowNodeHandler(
  handler: FetchLikeMcpHandler, options: BridgeOptions & { maxFrameBytes?: number } = {},
): (req: IncomingMessage, res: ServerResponse, parsedBody?: unknown) => Promise<void> {
  const arrow = arrowHandler(handler, options);
  const plain = toNodeHandler(arrow);
  const limit = options.maxFrameBytes ?? 64 * 1024 * 1024;
  return async (req, res, parsedBody) => {
    if (req.headers['content-type']?.split(';')[0].trim().toLowerCase() !== ARROW_STREAM) return void await plain(req, res, parsedBody);
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of req as AsyncIterable<Buffer>) {
      size += chunk.length;
      if (size > limit) {
        res.writeHead(413, { connection: 'close' }).end();
        return;
      }
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const once: FetchLikeMcpHandler = {
      fetch: (request, extra) => {
        const { parsedBody: _placeholder, ...rest } = (extra ?? {}) as Record<string, unknown>;
        const headers = new Headers(request.headers);
        headers.set('content-type', ARROW_STREAM);
        headers.set('content-length', String(body.length));
        return arrow.fetch(new Request(request.url, { method: 'POST', headers, body, signal: request.signal }), rest);
      },
    };
    await toNodeHandler(once)(req, res, {}); // {} stands in for the body, which has been read already
  };
}
