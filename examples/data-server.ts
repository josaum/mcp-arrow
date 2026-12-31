/**
 * A server that answers with handles, not rows. It speaks ordinary JSON MCP on stdin and stdout;
 * on Linux the rows wait in shared memory, and clients without the extension get them inline.
 */
import { McpServer } from '@modelcontextprotocol/server';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import * as z from 'zod';
import { DataPlane } from '../src/arrow/dataplane';
import { ordersTable } from '../src/demo/server';

const plane = new DataPlane();

serveStdio(() => {
  const server = new McpServer({ name: 'orders', version: '1.0.0' }, { extensions: [plane] });
  server.registerTool('orders', { description: 'Sample orders', inputSchema: z.object({ rows: z.number().int().min(1).max(200_000) }) },
    async ({ rows }, ctx) => plane.result(ctx, ordersTable(rows)));
  server.registerTool('count', { description: 'Counts the rows behind a handle', inputSchema: z.object({ handle: z.string() }) },
    async ({ handle }, ctx) => ({ content: [{ type: 'text' as const, text: String((await plane.table(ctx, handle)).numRows) }] }));
  return server;
});
