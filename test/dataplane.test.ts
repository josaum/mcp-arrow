/** The out-of-band data plane: handles, shared memory, Flight tickets and leases. */
import { existsSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { Client, StreamableHTTPClientTransport, type Transport } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { createMcpHandler, McpServer } from '@modelcontextprotocol/server';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import * as z from 'zod';
import { portChannel } from '../src/arrow/channels';
import { rowsFromTable } from '../src/arrow/codec';
import { checkEnvelope, DataClient, DataPlane, EXT, fetchTable, fileDigest, newHandleId, type Envelope } from '../src/arrow/dataplane';
import { ArrowTransport } from '../src/arrow/transport';
import { makeOrders, ordersTable } from '../src/demo/server';

const linux = process.platform === 'linux';
const MODERN = { pin: '2026-07-28' };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function factory(plane: DataPlane) {
  return () => {
    const server = new McpServer({ name: 'orders', version: '1' }, { extensions: [plane] });
    server.registerTool('orders', { inputSchema: z.object({ rows: z.number() }) }, async ({ rows }, ctx) => plane.result(ctx, ordersTable(rows), { rest: { source: 'sample' } }));
    server.registerTool('both', { inputSchema: z.object({ rows: z.number() }) }, async ({ rows }, ctx) => plane.result(ctx, ordersTable(rows), { rest: { rows: makeOrders(rows).slice(0, 5) } }));
    server.registerTool('head', { inputSchema: z.object({ handle: z.string(), rows: z.number() }) }, async ({ handle, rows }, ctx) => plane.result(ctx, (await plane.table(ctx, handle)).slice(0, rows)));
    server.registerTool('count', { inputSchema: z.object({ handle: z.string() }) }, async ({ handle }, ctx) => ({ content: [{ type: 'text' as const, text: String((await plane.table(ctx, handle)).numRows) }] }));
    return server;
  };
}

const links: Record<string, (plane: DataPlane) => { transport: Transport; stop(): Promise<unknown> }> = {
  'arrow messages': (plane) => {
    const { port1, port2 } = new MessageChannel();
    const server = serveStdio(factory(plane), { transport: new ArrowTransport(portChannel(port2 as any)) });
    return { transport: new ArrowTransport(portChannel(port1 as any)), stop: () => server.close() };
  },
  'json over http': (plane) => {
    const handler = createMcpHandler(factory(plane));
    return { transport: new StreamableHTTPClientTransport(new URL('http://t.local/mcp'), { fetch: (u, i) => handler.fetch(new Request(u, i)) }), stop: () => handler.close() };
  },
};

describe.skipIf(!linux).each(Object.keys(links))('data plane, control channel: %s', (name) => {
  it.each([['2026-07-28', MODERN], ['2025', 'legacy']] as const)('a handle stands in for the rows, %s', async (_era, mode) => {
    const plane = new DataPlane();
    const { transport, stop } = links[name](plane);
    const arrow = new DataClient();
    const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: mode as any }, extensions: [arrow] });
    await client.connect(transport);

    const made = await arrow.callTool(client, { name: 'orders', arguments: { rows: 3000 } });
    const text = (made.result.content[0] as any).text as string;
    expect(made.handle).toMatch(/^hdl_/);
    expect(text).toContain(made.handle);
    expect(text.length).toBeLessThan(1200);
    expect(made.result.structuredContent).toMatchObject({ handleId: made.handle, rowCount: 3000, source: 'sample' });
    expect(JSON.stringify([text, made.result.structuredContent])).not.toMatch(/mcpa_|ticket/i);
    expect(made.envelope!.transport).toMatchObject({ kind: 'shm-posix', unlinkOnAck: true });
    const shm = `/dev/shm${(made.envelope!.transport as any).shmName}`;
    expect(existsSync(shm)).toBe(true);
    expect(rowsFromTable((await made.table())!)).toEqual(makeOrders(3000));

    const first = await arrow.callTool(client, { name: 'head', arguments: { handle: made.handle, rows: 2000 } });
    expect((await first.table())!.numRows).toBe(2000);
    expect(await client.callTool({ name: 'count', arguments: { handle: first.handle } })).toMatchObject({ content: [{ text: '2000' }] });
    expect(await client.callTool({ name: 'count', arguments: { handle: 'hdl_nope' } })).toMatchObject({ isError: true });

    const small = await arrow.callTool(client, { name: 'orders', arguments: { rows: 5 } });
    expect(small.handle).toBeNull();
    expect(rowsFromTable((await small.table())!)).toEqual(makeOrders(5));
    const plain = await client.callTool({ name: 'orders', arguments: { rows: 3000 } }); // no offer on this call: rows
    expect((plain.structuredContent as any).rows).toHaveLength(3000);

    // A server may send rows along with a handle. The client fetches the table, and has those rows when it cannot.
    const [both, late] = [await arrow.callTool(client, { name: 'both', arguments: { rows: 3000 } }), await arrow.callTool(client, { name: 'both', arguments: { rows: 3000 } })];
    expect((await both.table())!.numRows).toBe(3000);
    expect(await arrow.release(client, both, late)).toBe(2);
    expect(rowsFromTable((await late.table())!)).toEqual(makeOrders(5));
    expect(rowsFromTable((await arrow.table(late.result))!)).toEqual(makeOrders(5));

    expect(Date.parse(await arrow.extendLease(client, made, 300))).toBeGreaterThan(Date.now() + 200_000);
    expect(plane.handles()).toHaveLength(2);
    expect(await arrow.release(client, made, first)).toBe(2);
    expect(existsSync(shm)).toBe(false);
    await expect(arrow.extendLease(client, made.handle!)).rejects.toMatchObject({ code: -32602 });
    await expect(fetchTable(made.envelope)).rejects.toThrow(/Could not reach/);
    await client.close();
    await stop();
    plane.close();
  });
});

describe('handles of another server', () => {
  it('passes on their descriptors, wherever they are in the arguments', async () => {
    const arrow = new DataClient(), sent: any[] = [];
    const ids = [newHandleId(), newHandleId(), newHandleId()];
    const answering = (handleId?: string) => ({
      callTool: async (params: any) => {
        sent.push(params);
        const transport = { kind: 'flight', endpoints: [{ ticketBase64: 'dA==', locations: ['grpc://127.0.0.1:1'] }] };
        return { content: [], ...(handleId && { _meta: { [EXT]: { version: '1.0.0', handleId, format: { ipcFraming: 'stream', compression: 'none' }, lease: { expiresAt: '2100-01-01T00:00:00Z' }, transport } } }) };
      },
    }) as any;
    for (const id of ids) await arrow.callTool(answering(id), { name: 'make' });
    const other = answering();
    await arrow.callTool(other, { name: 'join', arguments: { one: ids[0], tables: { a: ids[1], b: 'not a handle' }, list: [{ deep: ids[2] }], when: null, n: 3 } });
    const passed = Object.values(sent.at(-1)._meta).find((each: any) => each[ids[0]!]) as any;
    expect(Object.keys(passed).sort()).toEqual([...ids].sort());
    await arrow.callTool(other, { name: 'join', arguments: { tables: { b: 'not a handle' } } });
    expect(Object.keys(sent.at(-1)._meta)).toEqual([EXT]);
  });
});

describe.skipIf(!linux)('leases and checks', () => {
  it('frees what nobody released, and everything on close', async () => {
    const plane = new DataPlane({ leaseSeconds: 0.15 });
    const { transport, stop } = links['arrow messages'](plane);
    const arrow = new DataClient();
    const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: MODERN as any }, extensions: [arrow] });
    await client.connect(transport);
    const made = await arrow.callTool(client, { name: 'orders', arguments: { rows: 3000 } });
    const shm = `/dev/shm${(made.envelope!.transport as any).shmName}`;
    await sleep(400);
    expect([existsSync(shm), plane.handles()]).toEqual([false, []]);
    const plane2 = new DataPlane();
    const again = plane2.result({ mcpReq: { id: 1, _meta: { [EXT]: arrow.offer } } }, ordersTable(3000));
    const shm2 = `/dev/shm${(again._meta as any)[EXT].transport.shmName}`;
    expect(existsSync(shm2)).toBe(true);
    plane2.close();
    expect(existsSync(shm2)).toBe(false);
    await client.close();
    await stop();
    plane.close();
  });

  it('refuses data that does not match its descriptor', async () => {
    const plane = new DataPlane();
    const offer = new DataClient().offer;
    const envelope = (plane.result({ mcpReq: { id: 1, _meta: { [EXT]: offer } } }, ordersTable(3000))._meta as any)[EXT] as Envelope;
    const where = envelope.transport as any;
    expect((await fetchTable(envelope)).numRows).toBe(3000);
    await expect(fetchTable({ ...envelope, integrity: { algorithm: 'sha256', footerDigestHex: '0'.repeat(64) } })).rejects.toThrow(/digest/);
    await expect(fetchTable({ ...envelope, transport: { ...where, lengthBytes: where.lengthBytes + 1 } })).rejects.toThrow(/smaller/);
    await expect(fetchTable(envelope, { maxBytes: 1000 })).rejects.toThrow(/larger/);
    await expect(fetchTable({ ...envelope, transport: { kind: 'flight', ordered: true, endpoints: [{ ticketBase64: 'eA==', locations: ['grpc://internal.example:1'] }] }, format: { ...envelope.format, ipcFraming: 'stream' } })).rejects.toThrow(/not allowed to reach/);
    // A client on another machine cannot reach this memory, so it gets rows.
    expect(plane.result({ mcpReq: { id: 1, _meta: { [EXT]: { ...offer, hostId: 'elsewhere' } } } }, ordersTable(3000))._meta).toBeUndefined();
    plane.close();
  });
});

it('checks envelopes, ids and digests', () => {
  const good = { version: '1.0.0', handleId: newHandleId(), format: { ipcFraming: 'file', metadataVersion: 'V5', compression: 'none' }, lease: { expiresAt: 'x' }, transport: { kind: 'shm-posix', shmName: '/x', offsetBytes: 0, lengthBytes: 5, unlinkOnAck: true } };
  expect(checkEnvelope(good).handleId).toMatch(/^hdl_[0-9A-HJKMNP-TV-Z]{26}$/);
  const bad: unknown[] = [
    null, [], { ...good, version: '2.0.0' }, { ...good, handleId: 'hdl_x' }, { ...good, lease: undefined }, { ...good, format: { ...good.format, ipcFraming: 'stream' } },
    { ...good, transport: { ...good.transport, shmName: '/../etc/passwd' } }, { ...good, transport: { ...good.transport, shmName: '/..' } },
    { ...good, transport: { ...good.transport, offsetBytes: 8 } }, { ...good, transport: { ...good.transport, lengthBytes: 0 } },
    { ...good, transport: { kind: 'carrier-pigeon' } }, { ...good, transport: { kind: 'flight', endpoints: [] } }, { ...good, integrity: { algorithm: 'md5', footerDigestHex: 'x' } },
  ];
  for (const value of bad) expect(() => checkEnvelope(value)).toThrow(/Arrow envelope/);
  const ids = Array.from({ length: 500 }, newHandleId);
  expect(new Set(ids).size).toBe(500);
  expect(fileDigest(new Uint8Array([1, 2, 3]))).toBe('039058c6f2c0cb492c533b0a4d14ef77cc0f78abccced5287d84a1a2011cfb81');
});

// Set PYTHON to an interpreter that has the mcp-arrow package and its dev extras.
const python = process.env.PYTHON;
describe.skipIf(!python)('with the Python package', () => {
  const kinds = linux ? ['shm-posix', 'flight-uds', 'flight-grpc'] : ['flight-grpc'];
  it.each(kinds)('fetches what a Python server holds, over %s', async (kind) => {
    const arrow = new DataClient();
    const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: 'auto' }, extensions: [arrow] });
    await client.connect(new StdioClientTransport({ command: python!, args: ['python/examples/data_server.py'], env: { ...process.env as Record<string, string>, TRANSPORTS: kind } }));
    const found = await arrow.callTool(client, { name: 'search', arguments: { count: 2000, dim: 64 } });
    expect(found.envelope!.transport.kind).toBe(kind.startsWith('flight') ? 'flight' : kind);
    const table = (await found.table())!;
    expect([table.numRows, table.numCols, table.getChild('doc_id')!.get(1999)]).toEqual([2000, 3, 'doc_1999']);
    expect(table.getChild('embedding')!.get(0).length).toBe(64);
    const best = await arrow.callTool(client, { name: 'rerank', arguments: { handle: found.handle, keep: 4 } });
    expect((await best.table())!.getChild('doc_id')!.get(0)).toBe('doc_0');

    // A second server, in TypeScript, takes the handle and gets the rows from the Python one.
    const plane = new DataPlane();
    const { transport, stop } = links['arrow messages'](plane);
    const other = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: MODERN as any }, extensions: [arrow] });
    await other.connect(transport);
    expect((await arrow.callTool(other, { name: 'count', arguments: { handle: found.handle } })).result).toMatchObject({ content: [{ text: '2000' }] });
    expect(await arrow.release(client, found)).toBe(1);
    await other.close();
    await stop();
    plane.close();
    await client.close();
  });
});
