/** Times whole tool calls in this page: real client, real server, bytes through a MessagePort. */
import { Client, type Transport } from '@modelcontextprotocol/client';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { portChannel } from '../arrow/channels';
import { callToolWithColumns } from '../arrow/columns';
import { ArrowTransport } from '../arrow/transport';
import { COLUMN_TOOLS, createDemoServer, ORDER_COLUMNS } from '../demo/server';

/** The baseline: the same pipe carrying JSON text as UTF-8 bytes. */
function jsonTransport(port: MessagePort): Transport {
  const channel = portChannel(port);
  const t: Transport = {
    async start() {
      channel.open({
        data: (b) => t.onmessage?.(JSON.parse(new TextDecoder().decode(b))),
        close: () => t.onclose?.(), error: (e) => t.onerror?.(e),
      });
    },
    async send(m) { await channel.write(new TextEncoder().encode(JSON.stringify(m))); },
    async close() { await channel.close(); t.onclose?.(); },
  };
  return t;
}

export type CallTimes = { json: number; rows: number; columns: number; count: number };

export async function timeCalls(count = 10000, rounds = 7, factory = createDemoServer): Promise<CallTimes> {
  const run = async (make: (p: MessagePort) => Transport, native: boolean) => {
    const { port1, port2 } = new MessageChannel();
    const server = serveStdio(factory, { transport: make(port2) });
    const client = new Client({ name: 'bench', version: '1.0.0' }, { versionNegotiation: { mode: { pin: '2026-07-28' } } });
    await client.connect(make(port1));
    await client.listTools(); // so results are checked against the tool's schema, as in normal use
    const params = { name: 'query_orders', arguments: { rows: count } };
    const times: number[] = [];
    let total = 0;
    for (let i = 0; i <= rounds; i++) {
      const start = performance.now();
      total = 0;
      if (native) {
        const { table } = await callToolWithColumns(client, params, { key: 'orders', expect: ORDER_COLUMNS });
        for (const v of table!.getChild('unit_price')!.toArray()) total += v;
      } else {
        for (const o of ((await client.callTool(params)).structuredContent as any).orders) total += o.unit_price;
      }
      if (i > 0) times.push(performance.now() - start); // the first call warms up
    }
    await client.close();
    await server.close();
    return { ms: times.sort((a, b) => a - b)[rounds >> 1], total };
  };
  const arrow = (p: MessagePort) => new ArrowTransport(portChannel(p), { columnTools: COLUMN_TOOLS });
  const json = await run(jsonTransport, false);
  const rows = await run(arrow, false);
  const columns = await run(arrow, true);
  if (Math.abs(json.total - columns.total) > 0.01 || Math.abs(json.total - rows.total) > 0.01) throw new Error('The three calls disagree');
  return { json: json.ms, rows: rows.ms, columns: columns.ms, count };
}
