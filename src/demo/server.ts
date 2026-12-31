/** The demo MCP server. The browser app, the stdio example and the tests all run this one. */
import { McpServer, ResourceTemplate, acceptedContent, inputRequired } from '@modelcontextprotocol/server';
import type { Table } from 'apache-arrow';
import * as z from 'zod';
import { tableFromRows } from '../arrow/codec';
import { columnsIn, columnsOut } from '../arrow/columns';

const REGIONS = ['São Paulo', 'Rio de Janeiro', 'Minas Gerais', 'Bahia', 'Paraná'];
const SKUS = ['KB-104', 'MS-220', 'DK-310', 'HB-007', 'CB-415', 'ST-090'];
const orderShape = z.object({
  order_id: z.number().int(), region: z.string(), sku: z.string(),
  quantity: z.number().int(), unit_price: z.number(), returned: z.boolean(), coupon: z.string().nullable(),
});
export type Order = z.infer<typeof orderShape>;

/** Same rows for the same count, so sizes are reproducible. */
export function makeOrders(count: number): Order[] {
  let seed = 7;
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const pick = <T,>(a: T[]) => a[Math.floor(rand() * a.length)];
  return Array.from({ length: count }, (_, i) => ({
    order_id: 40001 + i, region: pick(REGIONS), sku: pick(SKUS), quantity: 1 + Math.floor(rand() * 12),
    unit_price: Math.round((8 + rand() * 640) * 100) / 100, returned: rand() < 0.07, coupon: rand() < 0.2 ? 'ANO-NOVO' : null,
  }));
}

let cached: Table | undefined;
/** The demo keeps its orders as columns, the way an analytics store would. */
export function ordersTable(count: number): Table {
  if (cached?.numRows !== count) cached = tableFromRows(makeOrders(count));
  return cached;
}

/** What callers can expect from query_orders when they take columns. */
export const ORDER_COLUMNS = {
  order_id: 'number', region: 'string', sku: 'string', quantity: 'number', unit_price: 'number', returned: 'boolean', coupon: 'string',
} as const;

/** Tools below that read their rows with columnsIn. Pass this to the server's ArrowTransport. */
export const COLUMN_TOOLS = ['summarize_orders'];

export function createDemoServer(): McpServer {
  const server = new McpServer({ name: 'arrow-demo', version: '2.0.0' });

  server.registerTool('query_orders', {
    description: 'Returns sample orders as a table',
    inputSchema: z.object({ rows: z.number().int().min(0).max(20000).describe('How many orders to return') }),
    outputSchema: z.object({ source: z.string(), orders: z.array(orderShape) }),
  }, async ({ rows }, ctx) => {
    const content = [{ type: 'text' as const, text: `${rows} sample orders` }];
    if (rows === 0) return { content, structuredContent: { source: 'sample data', orders: [] } };
    return columnsOut(ctx, ordersTable(rows), { key: 'orders', content, rest: { source: 'sample data' } });
  });

  server.registerTool('summarize_orders', {
    description: 'Takes a table of orders and totals the revenue by region',
    inputSchema: z.object({ orders: z.array(orderShape).max(20000) }),
    outputSchema: z.object({ regions: z.array(z.object({ region: z.string(), revenue: z.number() })) }),
  }, async ({ orders }, ctx) => {
    const table = columnsIn(ctx, 'orders', orders, { region: 'string', quantity: 'number', unit_price: 'number' });
    const [region, quantity, price] = ['region', 'quantity', 'unit_price'].map((n) => table.getChild(n)!);
    const totals = new Map<string, number>();
    for (let i = 0; i < table.numRows; i++) {
      const name = region.get(i) ?? 'Unknown';
      totals.set(name, (totals.get(name) ?? 0) + Number(quantity.get(i)) * Number(price.get(i)));
    }
    const regions = [...totals].map(([name, sum]) => ({ region: name, revenue: Math.round(sum * 100) / 100 })).sort((a, b) => b.revenue - a.revenue);
    return { content: [{ type: 'text' as const, text: `${table.numRows} orders across ${regions.length} regions` }], structuredContent: { regions } };
  });

  server.registerTool('add', {
    description: 'Adds two numbers',
    inputSchema: z.object({ a: z.number(), b: z.number() }),
  }, async ({ a, b }) => ({ content: [{ type: 'text' as const, text: String(a + b) }] }));

  server.registerTool('rebuild_index', {
    description: 'Runs in steps and reports progress',
    inputSchema: z.object({ steps: z.number().int().min(1).max(20) }),
  }, async ({ steps }, ctx) => {
    const progressToken = ctx.mcpReq._meta?.progressToken;
    for (let i = 1; i <= steps; i++) {
      await new Promise((r) => setTimeout(r, 120));
      if (progressToken !== undefined) {
        await ctx.mcpReq.notify({
          method: 'notifications/progress',
          params: { progressToken, progress: i, total: steps, message: `Shard ${i} of ${steps}` },
        });
      }
    }
    return { content: [{ type: 'text' as const, text: `Rebuilt ${steps} shards` }] };
  });

  const approval = z.object({ approve: z.boolean() });
  server.registerTool('refund_order', {
    description: 'Asks you to approve before it finishes',
    inputSchema: z.object({ order_id: z.number().int() }),
  }, async ({ order_id }, ctx) => {
    const responses = ctx.mcpReq.inputResponses;
    const answer = acceptedContent(responses, 'approval', approval);
    if (!answer && responses?.approval === undefined) {
      return inputRequired({
        inputRequests: {
          approval: inputRequired.elicit({
            message: `Refund order ${order_id}?`,
            requestedSchema: { type: 'object', properties: { approve: { type: 'boolean', title: 'Approve the refund' } }, required: ['approve'] },
          }),
        },
      });
    }
    const text = answer?.approve ? `Order ${order_id} refunded` : `Order ${order_id} left as it is`;
    return { content: [{ type: 'text' as const, text }] };
  });

  server.registerResource('notes', 'demo://notes', { description: 'A short text resource', mimeType: 'text/plain' },
    async (uri) => ({ contents: [{ uri: uri.href, mimeType: 'text/plain', text: 'This text came from the demo server.' }] }));
  server.registerResource('order', new ResourceTemplate('demo://orders/{id}', { list: undefined }), { description: 'One order by number' },
    async (uri, { id }) => {
      const order = makeOrders(200).find((o) => String(o.order_id) === id);
      return { contents: [{ uri: uri.href, mimeType: 'application/json', text: JSON.stringify(order ?? null) }] };
    });
  server.registerPrompt('summarize_region', { description: 'Asks for a summary of one region', argsSchema: z.object({ region: z.string() }) },
    ({ region }) => ({ messages: [{ role: 'user' as const, content: { type: 'text' as const, text: `Summarize the orders from ${region}.` } }] }));
  return server;
}
