/** One live MCP connection plus a record of everything that crossed the wire. */
import { Client, type Transport } from '@modelcontextprotocol/client';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import * as z from 'zod';
import { encodeMessage, type JsonRpc, type Layout } from './arrow/codec';
import { portChannel } from './arrow/channels';
import type { WireEvent } from './arrow/bridge';
import { arrowHttpTransport } from './arrow/http';
import { ArrowTransport } from './arrow/transport';
import { callToolWithColumns } from './arrow/columns';
import { COLUMN_TOOLS, createDemoServer, makeOrders, ORDER_COLUMNS, ordersTable } from './demo/server';

export type Era = 'modern' | 'legacy';
export type Target = { kind: 'demo'; lz4: boolean } | { kind: 'http'; url: string };
export type WireRecord = {
  n: number; at: number; from: 'client' | 'server'; message: JsonRpc; label: string;
  bytes: Uint8Array; layout: Layout; jsonBytes: number;
  /** True when the message really travelled as JSON, and the bytes are what it would have been. */
  projected: boolean;
};
export type Action = { id: string; group: string; name: string; hint: string; args: string };
export type Question = { message: string; schema: any; answer(r: { action: 'accept' | 'decline'; content?: any }): void };

const utf8 = new TextEncoder();
export const jsonSize = (m: unknown) => utf8.encode(JSON.stringify(m)).length;

function sampleArgs(schema: any): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, p] of Object.entries<any>(schema?.properties ?? {})) {
    if (!schema.required?.includes(k)) continue;
    out[k] = p.default ?? p.enum?.[0] ?? (p.type === 'number' || p.type === 'integer' ? p.minimum ?? 1
      : p.type === 'boolean' ? false : p.type === 'array' ? [] : p.type === 'object' ? {} : '');
  }
  return out;
}
const DEMO_ARGS: Record<string, unknown> = {
  query_orders: { rows: 60 }, add: { a: 2, b: 40 }, rebuild_index: { steps: 4 }, refund_order: { order_id: 40007 },
};

/** Builds a numbered record, naming responses after the request they answer. */
export class Recorder {
  records: WireRecord[] = [];
  private methods = new Map<string, string>();
  add(from: 'client' | 'server', message: JsonRpc, bytes: Uint8Array, layout: Layout, projected = false, at = Date.now()) {
    const other = from === 'client' ? 'server' : 'client';
    let label = message.method ?? '';
    if (message.method) {
      const name = message.params?.name ?? message.params?.uri;
      if (typeof name === 'string') label += ` ${name}`;
      if ('id' in message) this.methods.set(from + JSON.stringify(message.id), label);
    } else {
      const asked = this.methods.get(other + JSON.stringify(message.id)) ?? 'request';
      label = message.error ? `error for ${asked}` : message.result?.resultType === 'input_required' ? `needs input for ${asked}` : `result of ${asked}`;
    }
    this.records = [...this.records, { n: this.records.length + 1, at, from, message, label, bytes, layout, jsonBytes: jsonSize(message), projected }];
  }
}

export class Session {
  recorder = new Recorder();
  status: 'connecting' | 'ready' | 'closed' | 'failed' = 'connecting';
  error = '';
  serverName = '';
  protocol = '';
  actions: Action[] = [];
  question: Question | null = null;
  private client?: Client;
  private stopServer?: () => Promise<void>;
  private disposed = false;

  constructor(readonly target: Target, readonly era: Era, private readonly changed: () => void) {}

  async open() {
    try {
      const mode = this.target.kind === 'http' ? 'auto' : this.era === 'modern' ? { pin: '2026-07-28' } : 'legacy';
      const client = new Client({ name: 'arrow-visualizer', version: '2.0.0' }, {
        versionNegotiation: { mode: mode as any }, capabilities: { elicitation: { form: {} } },
      });
      this.client = client;
      client.onerror = (e) => { this.error = e.message; this.emit(); };
      client.onclose = () => { if (!this.disposed) { this.status = 'closed'; this.emit(); } };
      client.setRequestHandler('elicitation/create', (request) => new Promise<any>((resolve) => {
        const p = request.params as any;
        this.question = { message: p.message, schema: p.requestedSchema, answer: (r) => { this.question = null; this.emit(); resolve(r); } };
        this.emit();
      }));
      await client.connect(this.transport());
      this.serverName = client.getServerVersion()?.name ?? 'server';
      this.protocol = client.getNegotiatedProtocolVersion() ?? '';
      const caps = client.getServerCapabilities() ?? {};
      const actions: Action[] = [];
      if (this.target.kind === 'demo') actions.push(
        { id: 'columns:query', group: 'Arrow columns', name: 'query_orders as columns', hint: 'The tool returns an Arrow table and the caller reads it as one. No rows are built.', args: '{"rows":60}' },
        { id: 'columns:summarize', group: 'Arrow columns', name: 'summarize_orders with columns', hint: 'Sends a table of sample orders as the argument. The tool totals revenue by region from the columns.', args: '{"rows":60}' },
      );
      if (caps.tools) for (const t of (await client.listTools()).tools) {
        if (this.target.kind === 'demo' && t.name === 'summarize_orders') { // needs a table; offer two typed-in rows
          actions.push({ id: `tool:${t.name}`, group: 'Tools', name: t.name, hint: t.description ?? '', args: JSON.stringify({ orders: makeOrders(2) }) });
          continue;
        }
        const args = (this.target.kind === 'demo' && DEMO_ARGS[t.name]) || sampleArgs(t.inputSchema);
        actions.push({ id: `tool:${t.name}`, group: 'Tools', name: t.name, hint: t.description ?? '', args: JSON.stringify(args) });
      }
      if (caps.resources) for (const r of (await client.listResources()).resources) {
        actions.push({ id: `resource:${r.uri}`, group: 'Resources', name: r.name, hint: r.description ?? r.uri, args: JSON.stringify({ uri: r.uri }) });
      }
      if (caps.prompts) for (const p of (await client.listPrompts()).prompts) {
        const args = Object.fromEntries((p.arguments ?? []).map((a) => [a.name, this.target.kind === 'demo' ? 'Bahia' : '']));
        actions.push({ id: `prompt:${p.name}`, group: 'Prompts', name: p.name, hint: p.description ?? '', args: JSON.stringify(args) });
      }
      actions.push({ id: 'raw', group: 'Other', name: 'Any request', hint: 'Type a method and its params', args: '{"method":"tools/list","params":{}}' });
      this.actions = actions;
      this.status = 'ready';
    } catch (e) {
      this.status = 'failed';
      this.error = (e as Error).message;
    }
    this.emit();
  }

  /** Sends one action, and returns a note worth showing. Throws on bad JSON or a protocol error. */
  async run(id: string, argsText: string): Promise<string | void> {
    let args: any;
    try { args = JSON.parse(argsText || '{}'); } catch { throw new Error('The arguments are not valid JSON.'); }
    const client = this.client!;
    const name = id.slice(id.indexOf(':') + 1);
    if (id === 'columns:query') {
      const { table, result, native } = await callToolWithColumns(client, { name: 'query_orders', arguments: args }, { key: 'orders', expect: ORDER_COLUMNS });
      if (!table) return result.isError ? 'The tool refused those arguments. See its reply.' : 'The tool returned no rows.';
      const prices = table.getChild('unit_price')!.toArray() as Float64Array;
      return `${native ? 'Got' : 'Rebuilt'} a table of ${table.numRows} rows by ${table.numCols} columns. unit_price arrived as a ${prices.constructor.name} and averages ${(prices.reduce((a, b) => a + b, 0) / prices.length).toFixed(2)}.`;
    }
    if (id === 'columns:summarize') {
      if (!Number.isInteger(args.rows) || args.rows < 1 || args.rows > 20000) throw new Error('"rows" must be a whole number from 1 to 20000.');
      const { result } = await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table: ordersTable(args.rows) } });
      const top = (result.structuredContent as any)?.regions?.[0];
      return top && `${top.region} leads with ${top.revenue.toLocaleString('en-US')} in revenue.`;
    }
    if (id.startsWith('tool:')) await client.callTool({ name, arguments: args }, { onprogress: () => {} });
    else if (id.startsWith('resource:')) await client.readResource(args);
    else if (id.startsWith('prompt:')) await client.getPrompt({ name, arguments: args });
    else {
      if (typeof args?.method !== 'string') throw new Error('A request needs a "method".');
      await client.request({ method: args.method, params: args.params } as any, z.looseObject({}) as any);
    }
  }

  clear() { this.recorder = new Recorder(); this.emit(); }

  async dispose() {
    this.disposed = true;
    this.question?.answer({ action: 'decline' });
    await this.client?.close().catch(() => {});
    await this.stopServer?.().catch(() => {});
  }

  private emit() { if (!this.disposed) this.changed(); }

  private transport(): Transport {
    const onwire = (e: WireEvent) => {
      this.recorder.add(e.direction === 'sent' ? 'client' : 'server', e.message, e.bytes, e.layout, e.carried === 'json');
      this.emit();
    };
    if (this.target.kind === 'http') return arrowHttpTransport(new URL(this.target.url), { onwire });
    const compression = this.target.lz4 ? 'lz4' as const : undefined;
    const { port1, port2 } = new MessageChannel();
    const server = serveStdio(createDemoServer, { transport: new ArrowTransport(portChannel(port2), { compression, columnTools: COLUMN_TOOLS }), onerror: (e) => console.error(e) });
    this.stopServer = () => server.close();
    return new ArrowTransport(portChannel(port1), { onwire, compression });
  }
}

export function exportSession(records: WireRecord[]): string {
  return JSON.stringify({ format: 'mcp-arrow-session', version: 2, messages: records.map(({ at, from, message }) => ({ at, from, message })) }, null, 2);
}
export function importSession(text: string): WireRecord[] {
  const data = JSON.parse(text);
  // Version 1 files (the old app) logged each message twice, once per side.
  const messages = data.format === 'mcp-arrow-session' ? data.messages
    : data.exchanges?.filter((x: any) => x.type === 'Sent').map((x: any) => ({ at: x.timestamp, from: x.source === 'Client' ? 'client' : 'server', message: x.message }));
  if (!Array.isArray(messages)) throw new Error('This is not a saved session.');
  const rec = new Recorder();
  for (const m of messages) {
    if ((m?.from !== 'client' && m?.from !== 'server') || m.message?.jsonrpc !== '2.0') throw new Error('This session has a message that is not JSON-RPC.');
    const { bytes, layout } = encodeMessage(m.message);
    rec.add(m.from, m.message, bytes, layout, true, Number(m.at) || 0);
  }
  return rec.records;
}
