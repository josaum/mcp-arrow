/** Every transport, against every part of MCP. */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterAll, describe, expect, it } from 'vitest';
import { Client, StreamableHTTPClientTransport, type ClientOptions, type Transport } from '@modelcontextprotocol/client';
import { TasksClientExtension } from '@modelcontextprotocol/client/ext/tasks';
import { acceptedContent, completable, createMcpHandler, inputRequired, McpServer, ResourceTemplate } from '@modelcontextprotocol/server';
import { InMemoryTaskStore, TasksExtension } from '@modelcontextprotocol/server/ext/tasks';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { tableFromArrays } from 'apache-arrow';
import * as z from 'zod';
import type { WireEvent } from '../src/arrow/bridge';
import { portChannel } from '../src/arrow/channels';
import { rowsFromTable } from '../src/arrow/codec';
import { callToolWithColumns } from '../src/arrow/columns';
import { FlightClient } from '../src/arrow/flight';
import { ARROW_STREAM, arrowHandler, arrowHttpTransport, SseReader } from '../src/arrow/http';
import { arrowNodeHandler, enableZstd, streamChannel } from '../src/arrow/node';
import { ArrowTransport } from '../src/arrow/transport';
import { COLUMN_TOOLS, createDemoServer, makeOrders, ordersTable } from '../src/demo/server';

const text = (t: string) => ({ content: [{ type: 'text' as const, text: t }] });

function everything() {
  const store = new InMemoryTaskStore();
  const tasks = new TasksExtension(store);
  return () => {
    const server = new McpServer({ name: 'everything', version: '1' }, { capabilities: { logging: {}, tools: { listChanged: true }, resources: { subscribe: true, listChanged: true } }, extensions: [tasks] });
    server.registerTool('steps', { inputSchema: z.object({ n: z.number() }) }, async ({ n }, ctx) => {
      const progressToken = ctx.mcpReq._meta?.progressToken;
      for (let i = 1; i <= n; i++) {
        if (progressToken !== undefined) await ctx.mcpReq.notify({ method: 'notifications/progress', params: { progressToken, progress: i, total: n } });
        await ctx.mcpReq.log('info', `log ${i}`);
      }
      return text('done');
    });
    server.registerTool('ask', { inputSchema: z.object({}) }, async (_a, ctx) => {
      const r = ctx.mcpReq.inputResponses as any;
      if (!r?.form || !r?.link || !r?.model || !r?.roots) {
        return inputRequired({ inputRequests: {
          form: inputRequired.elicit({ message: 'OK?', requestedSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] } }),
          link: inputRequired.elicitUrl({ message: 'Sign in', url: 'https://example.com/auth' }),
          model: inputRequired.createMessage({ messages: [{ role: 'user', content: { type: 'text', text: 'Hi' } }], maxTokens: 5 }),
          roots: inputRequired.listRoots(),
        } });
      }
      return text(JSON.stringify([acceptedContent(r, 'form', z.object({ ok: z.boolean() }))?.ok, r.link.action, r.model.content.text, r.roots.roots[0].uri]));
    });
    server.registerTool('wait', { inputSchema: z.object({}) }, (_a, ctx) => new Promise((resolve) => {
      ctx.mcpReq.signal.addEventListener('abort', () => { aborted++; resolve(text('stopped')); });
    }));
    server.registerTool('fail', { inputSchema: z.object({}) }, async () => { throw new Error('on purpose'); });
    server.registerTool('job', { inputSchema: z.object({}) }, async (_a, ctx) => {
      const task = await tasks.create(ctx, { ttlMs: 60_000 });
      const handle = store.handle(task.taskId);
      setTimeout(() => void handle.complete(text('job done')), 30);
      return task;
    });
    server.registerResource('note', 'demo://note', {}, async (u) => ({ contents: [{ uri: u.href, text: 'ação 🏹' }] }));
    server.registerResource('item', new ResourceTemplate('demo://items/{name}', { list: undefined }), {}, async (u, { name }) => ({ contents: [{ uri: u.href, text: `item ${name}` }] }));
    server.registerPrompt('greet', { argsSchema: z.object({ who: completable(z.string(), (v) => ['Ana', 'Antonio', 'Bia'].filter((x) => x.startsWith(v ?? ''))) }) },
      ({ who }) => ({ messages: [{ role: 'user', content: { type: 'text', text: `Hello ${who}` } }] }));
    server.registerTool('touch', { inputSchema: z.object({}) }, async () => { await server.server.sendResourceUpdated({ uri: 'demo://note' }); return text('touched'); });
    return server;
  };
}
let aborted = 0;

type Rig = { transport: Transport; stop(): Promise<void>; touch?: () => void };
const rigs: Record<string, (factory: () => McpServer, onwire?: (e: WireEvent) => void) => Promise<Rig>> = {
  async port(factory, onwire) {
    const { port1, port2 } = new MessageChannel();
    const server = serveStdio(factory, { transport: new ArrowTransport(portChannel(port2 as any), { columnTools: COLUMN_TOOLS }) });
    return { transport: new ArrowTransport(portChannel(port1 as any), { onwire }), stop: () => server.close() };
  },
  async fetch(factory, onwire) {
    const inner = createMcpHandler(factory);
    const handler = arrowHandler(inner, { columnTools: COLUMN_TOOLS, compression: 'lz4' });
    const transport = arrowHttpTransport(new URL('http://test.local/mcp'), { onwire, fetch: async (u, i) => handler.fetch(new Request(u, i)) });
    return { transport, stop: async () => { await inner.close(); }, touch: () => inner.notify.resourceUpdated('demo://note') };
  },
  async 'node http'(factory, onwire) {
    const inner = createMcpHandler(factory);
    const handle = arrowNodeHandler(inner, { columnTools: COLUMN_TOOLS });
    const http = createServer((q, s) => void handle(q, s));
    await new Promise<void>((r) => http.listen(0, '127.0.0.1', r));
    const url = new URL(`http://127.0.0.1:${(http.address() as AddressInfo).port}/mcp`);
    return {
      transport: arrowHttpTransport(url, { onwire }), touch: () => inner.notify.resourceUpdated('demo://note'),
      stop: async () => { await inner.close(); http.closeAllConnections(); await new Promise((r) => http.close(r)); },
    };
  },
};

function newClient(mode: any, more: ClientOptions = {}) {
  const client = new Client({ name: 't', version: '1' }, { versionNegotiation: { mode }, capabilities: { elicitation: { form: {}, url: {} }, sampling: {}, roots: {} }, ...more });
  client.setRequestHandler('elicitation/create', async (r) => ((r.params as any).mode === 'url' ? { action: 'accept' } : { action: 'accept', content: { ok: true } }));
  client.setRequestHandler('sampling/createMessage', async () => ({ role: 'assistant', model: 'm', content: { type: 'text', text: 'Hello back' } }));
  client.setRequestHandler('roots/list', async () => ({ roots: [{ uri: 'file:///here' }] }));
  return client;
}
const MODERN = { pin: '2026-07-28' };

describe.each(Object.keys(rigs))('over %s', (name) => {
  // Legacy HTTP is served statelessly here, so a server cannot ask questions or log out of band.
  it.each([['2026-07-28', MODERN], ['2025', 'legacy']] as const)('every MCP feature, %s', async (era, mode) => {
    const modern = era === '2026-07-28';
    const rig = await rigs[name](everything());
    const tasks = new TasksClientExtension();
    const client = newClient(mode, modern ? { extensions: [tasks] } : {});
    const logs: unknown[] = [];
    client.setNotificationHandler('notifications/message', (n) => { logs.push(n.params.data); });
    await client.connect(rig.transport);
    expect((await client.listTools()).tools).toHaveLength(6);
    const seen: number[] = [];
    const meta = modern ? { 'io.modelcontextprotocol/logLevel': 'info' } : undefined;
    expect(await client.callTool({ name: 'steps', arguments: { n: 3 }, _meta: meta as any }, { onprogress: (p) => { seen.push(p.progress); } })).toMatchObject(text('done'));
    expect(seen).toEqual([1, 2, 3]);
    expect(logs).toEqual(['log 1', 'log 2', 'log 3']);
    if (modern || name === 'port') {
      expect(await client.callTool({ name: 'ask' })).toMatchObject(text('[true,"accept","Hello back","file:///here"]'));
    }
    expect(await client.callTool({ name: 'fail' })).toMatchObject({ isError: true });
    const before = aborted;
    await expect(client.callTool({ name: 'wait' }, { signal: AbortSignal.timeout(100) })).rejects.toThrow();
    if (modern || name === 'port') await expect.poll(() => aborted).toBe(before + 1);
    expect((await client.listResources()).resources).toHaveLength(1);
    expect((await client.listResourceTemplates()).resourceTemplates).toHaveLength(1);
    expect((await client.readResource({ uri: 'demo://note' })).contents[0]).toMatchObject({ text: 'ação 🏹' });
    expect((await client.readResource({ uri: 'demo://items/x' })).contents[0]).toMatchObject({ text: 'item x' });
    expect((await client.listPrompts()).prompts).toHaveLength(1);
    expect((await client.getPrompt({ name: 'greet', arguments: { who: 'Bia' } })).messages[0].content).toMatchObject({ text: 'Hello Bia' });
    expect((await client.complete({ ref: { type: 'ref/prompt', name: 'greet' }, argument: { name: 'who', value: 'An' } })).completion.values).toEqual(['Ana', 'Antonio']);
    if (modern) {
      const updated = new Promise((resolve) => client.setNotificationHandler('notifications/resources/updated', (n) => resolve(n.params.uri)));
      const subscription = await client.listen({ resourceSubscriptions: ['demo://note'] });
      if (rig.touch) rig.touch(); else await client.callTool({ name: 'touch' });
      expect(await updated).toBe('demo://note');
      await subscription.close();
      const outcome = await tasks.callTool({ name: 'job' });
      if (outcome.kind !== 'task') throw new Error('expected a task');
      expect(await tasks.waitFor(outcome.task.taskId, { pollIntervalMs: 20 })).toMatchObject({ status: 'completed', result: text('job done') });
    } else await client.ping();
    await client.close();
    await rig.stop();
  });

  it('tables both ways', async () => {
    const wire: WireEvent[] = [];
    const rig = await rigs[name](createDemoServer, (e) => wire.push(e));
    const client = newClient(MODERN);
    await client.connect(rig.transport);
    await checkTables(client);
    expect(wire.filter((e) => e.carried === 'json')).toHaveLength(name === 'port' ? 0 : 1); // HTTP starts out in JSON
    await client.close();
    await rig.stop();
  });
});

async function checkTables(client: Client, native = true) {
  const got = await callToolWithColumns(client, { name: 'query_orders', arguments: { rows: 700 } }, { key: 'orders', expect: { unit_price: 'number' } });
  expect(got.native).toBe(native);
  expect(rowsFromTable(got.table!)).toEqual(makeOrders(700));
  const sum = await callToolWithColumns(client, { name: 'summarize_orders' }, { key: 'regions', input: { key: 'orders', table: got.table! } });
  expect(sum.result.content[0]).toMatchObject({ text: '700 orders across 5 regions' });
  expect(sum.table!.numRows).toBe(5);
  expect(((await client.callTool({ name: 'query_orders', arguments: { rows: 20 } })).structuredContent as any).orders).toEqual(makeOrders(20));
}

describe('http with other peers', () => {
  it('leaves JSON clients and JSON servers alone', async () => {
    const json = createMcpHandler(createDemoServer);
    const wire: WireEvent[] = [];
    const a = newClient(MODERN);
    await a.connect(arrowHttpTransport(new URL('http://x.local/mcp'), { onwire: (e) => wire.push(e), fetch: (u, i) => json.fetch(new Request(u, i)) }));
    await checkTables(a, false);
    expect(new Set(wire.map((e) => e.carried + e.direction))).toEqual(new Set(['jsonsent', 'jsonreceived']));
    await a.close();
    const both = arrowHandler(createMcpHandler(createDemoServer), { columnTools: COLUMN_TOOLS });
    const b = newClient(MODERN);
    await b.connect(new StreamableHTTPClientTransport(new URL('http://x.local/mcp'), { fetch: (u, i) => both.fetch(new Request(u, i)) }));
    await checkTables(b, false);
    await b.close();
  });
  it('refuses unreadable requests', async () => {
    const h = arrowHandler(createMcpHandler(createDemoServer), { maxFrameBytes: 1000 });
    const post = (body: BodyInit) => h.fetch(new Request('http://x/mcp', { method: 'POST', body, headers: { 'content-type': ARROW_STREAM } }));
    expect((await post('{}')).status).toBe(400);
    expect((await post(new Uint8Array(20))).status).toBe(400);
  });
  it('reads server-sent events however they are split', () => {
    const wire = ': hi\r\n\r\nid: 1\r\ndata: {"a":\r\ndata: 1}\r\n\r\ndata:x\n\ndata: y\r\r';
    for (let size = 1; size < 9; size++) {
      const got: (string | null)[] = [];
      const r = new SseReader();
      for (let i = 0; i < wire.length; i += size) r.push(wire.slice(i, i + size), (d) => got.push(d));
      r.push('\n', () => {});
      expect(got.slice(0, 3)).toEqual([null, '{"a":\n1}', 'x']);
    }
  });
});

// Set PYTHON to an interpreter that has the mcp-arrow package and its dev extras.
const python = process.env.PYTHON;
describe.skipIf(!python)('with the Python package', () => {
  const running: ChildProcess[] = [];
  afterAll(() => running.forEach((p) => p.kill()));

  it.each([['2026-07-28', MODERN], ['2025', 'legacy']] as const)('stdio server, %s', async (_n, mode) => {
    const child = spawn(python!, ['python/examples/server.py'], { stdio: ['pipe', 'pipe', 'inherit'], env: { ...process.env, ARROW_LZ4: '1' } });
    running.push(child);
    enableZstd();
    const client = newClient(mode);
    await client.connect(new ArrowTransport(streamChannel(child.stdout!, child.stdin!), { compression: 'zstd' }));
    await checkTables(client);
    await client.close();
    await new Promise((r) => child.once('exit', r));
  });

  it('Flight: a session, DoGet, DoPut, DoExchange, ListFlights, DoAction', async () => {
    const child = spawn(python!, ['python/examples/flight_server.py'], { stdio: ['ignore', 'pipe', 'inherit'], env: { ...process.env, LOCATION: 'grpc://127.0.0.1:0' } });
    running.push(child);
    const port = await new Promise<string>((r) => child.stdout!.once('data', (d) => r(/port (\d+)/.exec(String(d))![1])));
    const flight = new FlightClient(`grpc://127.0.0.1:${port}`, { compression: 'lz4' });
    for (const mode of [MODERN, 'legacy']) {
      const client = newClient(mode);
      await client.connect(new ArrowTransport(flight.session()));
      await checkTables(client);
      await client.close();
    }
    const command = { tool: 'query_orders', arguments: { rows: 900 } };
    const orders = await flight.doGet(command);
    expect(rowsFromTable(orders)).toEqual(makeOrders(900));
    const info = await flight.getFlightInfo(command);
    expect(info.rows).toBe(900);
    expect((await flight.doGet(info.ticket)).numRows).toBe(900);
    expect((await flight.doPut({ tool: 'summarize_orders' }, ordersTable(900))).content[0].text).toBe('900 orders across 5 regions');
    const top = await flight.doExchange({ tool: 'top_orders', arguments: { limit: 4 } }, orders);
    expect(top.numRows).toBe(4);
    expect((await flight.listFlights()).map((f) => f.command.tool).sort()).toEqual(['query_orders', 'summarize_orders', 'top_orders']);
    expect((await flight.doAction('tools/list')).tools).toHaveLength(3);
    await expect(flight.doExchange({ tool: 'summarize_orders' }, tableFromArrays({ region: ['a'] }))).rejects.toThrow(/quantity/);
    flight.close();
  });
});
