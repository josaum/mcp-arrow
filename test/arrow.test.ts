import { describe, expect, it } from 'vitest';
import { Client } from '@modelcontextprotocol/client';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { decodeFrame, encodeMessage, encodeWithTable, frameTable, rowsFromTable, type JsonRpc } from '../src/arrow/codec';
import { FrameReader } from '../src/arrow/frames';
import { inspectFrame } from '../src/arrow/inspect';
import { portChannel } from '../src/arrow/channels';
import type { WireEvent } from '../src/arrow/bridge';
import { ArrowTransport } from '../src/arrow/transport';
import { exportSession, importSession } from '../src/session';
import { COLUMN_TOOLS, createDemoServer, makeOrders, ordersTable } from '../src/demo/server';
import { createMcpHandler, McpServer } from '@modelcontextprotocol/server';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { callToolWithColumns, columnsOut } from '../src/arrow/columns';
import { Dictionary, Field, Float64, Int32, Int64, List, makeData, Null, Table, Utf8, Vector, tableFromArrays, Timestamp, TimeUnit, vectorFromArray } from 'apache-arrow';
import * as z from 'zod';

const result = (structuredContent: unknown): JsonRpc => ({ jsonrpc: '2.0', id: 1, result: { content: [], structuredContent } });
const orders = result({ source: 's', orders: makeOrders(300) });

const cases: [string, JsonRpc, 'control' | 'table'][] = [
  ['numeric id', { jsonrpc: '2.0', id: 1, method: 'ping' }, 'control'],
  ['string id that looks numeric', { jsonrpc: '2.0', id: '1', method: 'tools/list', params: {} }, 'control'],
  ['notification', { jsonrpc: '2.0', method: 'notifications/initialized' }, 'control'],
  ['error with null id', { jsonrpc: '2.0', id: null, error: { code: -32700, message: 'ação 🏹 \ud800' } }, 'control'],
  ['orders', orders, 'table'],
  ['one row', result({ rows: [{ a: 1, b: 'x' }] }), 'table'],
  ['bare array', result([{ a: 1 }, { a: 2 }]), 'table'],
  ['nulls and an all-null column', result({ rows: [{ a: null, b: null, c: true }, { a: 1.5, b: null, c: null }] }), 'table'],
  ['int32 limits', result({ rows: [{ a: 2147483647, b: 2147483648 }, { a: -2147483648, b: Number.MAX_SAFE_INTEGER }] }), 'table'],
  ['unicode', result({ rows: [{ a: '' }, { a: '日本 🏹\u0000' }] }), 'table'],
  ['empty rows', result({ rows: [] }), 'control'],
  ['nested values', result({ rows: [{ a: { b: 1 } }] }), 'control'],
  ['missing key', result({ rows: [{ a: 1 }, {}] }), 'control'],
  ['mixed types', result({ rows: [{ a: 1 }, { a: '1' }] }), 'control'],
  ['lone surrogate', result({ rows: [{ a: '\ud800' }] }), 'control'],
];

describe('codec', () => {
  it.each(cases)('round-trips: %s', (_n, message, layout) => {
    const { bytes } = encodeMessage(message);
    expect(decodeFrame(bytes)).toEqual({ message, layout });
  });
  it('refuses a tiny message that claims endless rows', () => {
    const data = makeData({ type: new Null(), length: 1e9 });
    const { bytes } = encodeWithTable({ jsonrpc: '2.0', id: 1, result: {} }, new Table({ a: new Vector([data]) }), { in: 'result', key: 'rows' });
    expect(bytes.length).toBeLessThan(2000);
    expect(() => decodeFrame(bytes)).toThrow(/too large/);
  });
  it('gives repetitive text a dictionary and nulls real nulls', () => {
    const t = frameTable(encodeMessage(orders).bytes);
    expect(String(t.schema.fields.find((f) => f.name === 'region')!.type)).toContain('Dictionary');
    expect(t.getChild('coupon')!.nullCount).toBeGreaterThan(0);
  });
});

describe('lz4', () => {
  it.each(cases)('round-trips and stays labelled: %s', (_n, message) => {
    const { bytes } = encodeMessage(message, { compression: 'lz4' });
    expect(decodeFrame(bytes).message).toEqual(message);
    expect(inspectFrame(bytes).reduce((at, s) => (expect(s.start).toBe(at), s.end), 0)).toBe(bytes.length);
  });
  it('writes the uncompressed length before each buffer', () => {
    const { bytes } = encodeMessage(orders, { compression: 'lz4' });
    expect(bytes.length).toBeLessThan(encodeMessage(orders).bytes.length);
    const prefix = inspectFrame(bytes).find((s) => s.label === 'unit_price: values, full size')!;
    const n = new DataView(bytes.buffer, bytes.byteOffset + prefix.start).getBigInt64(0, true);
    expect(n === -1n || n === 2400n).toBe(true);
    const ids = inspectFrame(bytes).find((s) => s.label === 'order_id: values')!;
    expect(ids.preview).toMatch(/^40001, 40002/);
  });
});

describe('frame reader', () => {
  const all = cases.map((c) => encodeMessage(c[1]).bytes);
  const wire = new Uint8Array(all.reduce((n, b) => n + b.length, 0));
  all.reduce((at, b) => (wire.set(b, at), at + b.length), 0);
  it.each([1, 7, 1000, 1e9])('splits frames arriving %i bytes at a time', (size) => {
    const r = new FrameReader();
    const got: Uint8Array[] = [];
    for (let i = 0; i < wire.length; i += size) got.push(...r.push(wire.subarray(i, i + size)));
    expect(got.map((b) => decodeFrame(b).message)).toEqual(cases.map((c) => c[1]));
    expect(r.pendingBytes).toBe(0);
  });
  it('rejects JSON text and oversized frames', () => {
    expect(() => new FrameReader().push(new TextEncoder().encode('{"jsonrpc":"2.0"}'))).toThrow(/continuation/);
    expect(() => new FrameReader(1000).push(encodeMessage(orders).bytes)).toThrow(/limit/);
  });
});

describe('inspector', () => {
  it.each(cases)('labels every byte once: %s', (_n, message) => {
    const { bytes } = encodeMessage(message);
    let at = 0;
    for (const s of inspectFrame(bytes)) { expect(s.start).toBe(at); expect(s.end).toBeGreaterThan(s.start); at = s.end; }
    expect(at).toBe(bytes.length);
  });
  it('reads values straight from the buffers', () => {
    const segs = inspectFrame(encodeMessage(orders).bytes);
    expect(segs.find((s) => s.label === 'order_id: values')!.preview).toMatch(/^40001, 40002/);
    expect(segs.filter((s) => s.message === 'Dictionary: region')).not.toHaveLength(0);
  });
});

describe.each([['2026-07-28', { pin: '2026-07-28' }], ['2025 handshake', 'legacy']] as const)('real MCP session, %s', (_n, mode) => {
  async function connect() {
    const wire: WireEvent[] = [];
    const errors: Error[] = [];
    const { port1, port2 } = new MessageChannel();
    const server = serveStdio(createDemoServer, { transport: new ArrowTransport(portChannel(port2 as any), { columnTools: COLUMN_TOOLS }), onerror: (e) => errors.push(e) });
    const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: mode as any }, capabilities: { elicitation: { form: {} } } });
    client.setRequestHandler('elicitation/create', async () => ({ action: 'accept', content: { approve: true } }));
    await client.connect(new ArrowTransport(portChannel(port1 as any), { onwire: (e) => wire.push(e) }));
    return { client, wire, errors, done: async () => { await client.close(); await server.close(); } };
  }
  it('lists, calls, reports progress, asks for input', async () => {
    const { client, wire, errors, done } = await connect();
    expect((await client.listTools()).tools).toHaveLength(5);
    const r = await client.callTool({ name: 'query_orders', arguments: { rows: 500 } });
    expect((r.structuredContent as any).orders).toEqual(makeOrders(500));
    expect(wire.some((e) => e.layout === 'table')).toBe(true);
    const seen: number[] = [];
    await client.callTool({ name: 'rebuild_index', arguments: { steps: 3 } }, { onprogress: (p) => { seen.push(p.progress); } });
    expect(seen).toEqual([1, 2, 3]);
    const refund = await client.callTool({ name: 'refund_order', arguments: { order_id: 40001 } });
    expect(refund.content[0]).toMatchObject({ text: 'Order 40001 refunded' });
    expect(wire.some((e) => e.message.method === 'initialize')).toBe(mode === 'legacy');
    expect(errors).toEqual([]);
    await done();
  });
});

describe('saved sessions', () => {
  const ping: JsonRpc = { jsonrpc: '2.0', id: 1, method: 'ping' };
  it('opens files from the first version of the app, and its own', () => {
    const old = JSON.stringify({ version: '1.0', exchanges: [
      { type: 'Sent', source: 'Client', target: 'Server', timestamp: 5, message: ping },
      { type: 'Received', source: 'Server', target: 'Client', timestamp: 6, message: ping },
    ] });
    const records = importSession(old);
    expect(records.map((r) => [r.from, r.message])).toEqual([['client', ping]]);
    expect(importSession(exportSession(records)).map((r) => r.message)).toEqual([ping]);
  });
  it('refuses anything else', () => { expect(() => importSession('{"exchanges":[{"type":"Sent"}]}')).toThrow(); });
});

describe.each([['2026-07-28', { pin: '2026-07-28' }], ['2025 handshake', 'legacy']] as const)('columns, %s', (_n, mode) => {
  async function connect(factory = createDemoServer, columnTools: string[] = COLUMN_TOOLS) {
    const { port1, port2 } = new MessageChannel();
    const st = new ArrowTransport(portChannel(port2 as any), { columnTools });
    const ct = new ArrowTransport(portChannel(port1 as any));
    const server = serveStdio(factory, { transport: st });
    const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: mode as any } });
    await client.connect(ct);
    const idle = () => { for (const t of [st, ct]) expect([t.bridge.incoming.size, t.bridge.outgoing.size, (t.bridge as any).refs.size]).toEqual([0, 0, 0]); };
    return { client, idle, done: async () => { await client.close(); await server.close(); } };
  }
  const revenue = (r: any) => Object.fromEntries(r.structuredContent.regions.map((x: any) => [x.region, x.revenue]));
  const summaryArgs = (n: number) => ({ name: 'summarize_orders', arguments: { orders: makeOrders(n) } });

  it('returns a table, sends it back, and matches the row version', async () => {
    const { client, idle, done } = await connect();
    const got = await callToolWithColumns(client, { name: 'query_orders', arguments: { rows: 700 } }, { key: 'orders' });
    expect(got.native).toBe(true);
    expect(got.result.structuredContent).toEqual({ source: 'sample data', orders: [] });
    expect(got.table!.toArray().map((r) => ({ ...r!.toJSON() }))).toEqual(makeOrders(700));
    const viaColumns = await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table: got.table! } });
    const viaRows = await client.callTool(summaryArgs(700));
    expect(revenue(viaColumns.result)).toEqual(revenue(viaRows));
    expect(viaColumns.result.content[0]).toMatchObject({ text: '700 orders across 5 regions' });
    idle(); await done();
  });
  it('gives rows to callers that did not ask, and to tools that do not read columns', async () => {
    const { client, idle, done } = await connect(createDemoServer, []);
    expect(((await client.callTool({ name: 'query_orders', arguments: { rows: 30 } })).structuredContent as any).orders).toEqual(makeOrders(30));
    const r = await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table: ordersTable(40) } });
    expect(r.result.content[0]).toMatchObject({ text: '40 orders across 5 regions' });
    idle(); await done();
  });
  it('rejects a table with the wrong columns', async () => {
    const { client, idle, done } = await connect();
    const bad = async (table: Table) => (await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table } })).result;
    expect(await bad(tableFromArrays({ region: ['a'] }))).toMatchObject({ isError: true, content: [{ text: expect.stringContaining('"quantity" is missing') }] });
    expect(await bad(tableFromArrays({ region: ['a'], quantity: ['x'], unit_price: [1] }))).toMatchObject({ isError: true });
    idle(); await done();
  });
  it('keeps types JSON cannot hold, and several batches', async () => {
    const part = (n: bigint) => new Table({ big: vectorFromArray([n, null], new Int64()), at: vectorFromArray([1.7e12, 1.8e12], new Timestamp(TimeUnit.MILLISECOND)), x: vectorFromArray([0.5, NaN], new Float64()) });
    const table = part(2n ** 60n).concat(part(5n));
    const { client, done } = await connect(() => {
      const s = new McpServer({ name: 'x', version: '1' });
      s.registerTool('wide', { inputSchema: z.object({}) }, async (_a, ctx) => columnsOut(ctx, table, { key: 'rows', content: [] }));
      return s;
    });
    const got = await callToolWithColumns(client, { name: 'wide' }, { key: 'rows' });
    expect(got.table!.batches).toHaveLength(2);
    await expect(callToolWithColumns(client, { name: 'wide' }, { key: 'rows', expect: { x: 'string' } })).rejects.toThrow(/should hold string/);
    const frame = encodeWithTable({ jsonrpc: '2.0', id: 1, result: {} }, got.table!, { in: 'result', key: 'rows' }).bytes;
    expect(inspectFrame(frame).reduce((at, s) => (expect(s.start).toBe(at), s.end), 0)).toBe(frame.length);
    expect(got.table!.getChild('big')!.toJSON()).toEqual([2n ** 60n, null, 5n, null]);
    const rows: any = (await client.callTool({ name: 'wide' })).structuredContent;
    expect(rows.rows[0]).toMatchObject({ big: String(2n ** 60n), x: 0.5 });
    expect(rows.rows[3]).toMatchObject({ big: null, x: null });
    await done();
  });
});

it('falls back to rows over plain HTTP, even if the client forges the column marker', async () => {
  const handler = createMcpHandler(createDemoServer);
  const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode: 'auto' } });
  await client.connect(new StreamableHTTPClientTransport(new URL('http://test.local/mcp'), { fetch: (u, i) => handler.fetch(new Request(u, i)) }));
  const got = await callToolWithColumns(client, { name: 'query_orders', arguments: { rows: 50 } }, { key: 'orders' });
  expect([got.native, got.table!.numRows]).toEqual([false, 50]);
  const back = await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table: got.table! } });
  expect(back.result.content[0]).toMatchObject({ text: '50 orders across 5 regions' });
  const forged = await client.callTool({ name: 'query_orders', arguments: { rows: 5 }, _meta: { 'mcp-arrow/columns': { result: true, via: 'guess' } } });
  expect((forged.structuredContent as any).orders).toHaveLength(5);
  await client.close();
});

describe('rows of coded values', () => {
  const type = new Dictionary(new Utf8(), new Int32());
  const entries = vectorFromArray(['short', 'x'.repeat(1 << 20)], new Utf8());
  const column = (index: number, chunks: number) =>
    new Table({ d: new Vector(Array.from({ length: chunks }, () => makeData({ type, length: 1, nullCount: 0, data: Int32Array.of(index), dictionary: entries }))) });

  it('cost what the rows have, and not what their dictionary has', () => {
    // 300 chunks share a dictionary with a megabyte that none of them names.
    const rows = rowsFromTable(column(0, 300));
    expect(rows).toHaveLength(300);
    expect(new Set(rows.map((row) => row.d))).toEqual(new Set(['short']));
  });

  it('read of a list only the items that its rows name', () => {
    // 20000 lists of one time each, and every row names another: a list's items are not read again for each of them.
    const lists = vectorFromArray(Array.from({ length: 20000 }, (_, i) => [new Date(i * 1000)]), new List(new Field('item', new Timestamp(TimeUnit.MILLISECOND))));
    const coded = new Dictionary(lists.type, new Int32());
    const table = new Table({ d: new Vector([makeData({ type: coded, length: 20000, nullCount: 0, data: Int32Array.from({ length: 20000 }, (_, i) => i), dictionary: lists })]) });
    const started = performance.now();
    const rows = rowsFromTable(table);
    expect(rows[19999].d).toEqual([19999000]);
    expect(performance.now() - started).toBeLessThan(2000);
    // A slice of a column of lists has the rows of the slice.
    expect(rowsFromTable(new Table({ l: lists.slice(19998, 20000) })).map((row) => row.l)).toEqual([[19998000], [19999000]]);
  });

  it('cost it for every row that names it', () => {
    expect(rowsFromTable(column(1, 200))).toHaveLength(200);
    expect(() => rowsFromTable(column(1, 300))).toThrow('too large to turn into rows');
  });
});
