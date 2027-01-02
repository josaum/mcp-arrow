/** A target for qwen-bridge.test.ts, with the answers that the orders demo does not give. */
import { McpServer } from '@modelcontextprotocol/server';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { Dictionary, Int32, Int64, Table, vectorFromArray } from 'apache-arrow';
import * as z from 'zod';
import { DataPlane } from '../src/arrow/dataplane';
import { makeOrders, ordersTable } from '../src/demo/server';

const plane = new DataPlane({ inlineThresholdBytes: 0 }); // a handle for every table, also one of 4 rows
const none = z.object({});

serveStdio(() => {
  const server = new McpServer({ name: 'odd', version: '1.0.0' }, { extensions: [plane] });
  // Numbers behind a dictionary, and integers that a double cannot hold.
  server.registerTool('typed', { inputSchema: none }, async (_args, ctx) => plane.result(ctx, new Table({
    code: vectorFromArray([10, 20, 10, 30], new Dictionary(new Int32(), new Int32())),
    big: vectorFromArray([9007199254740993n, 1n, null, 2n], new Int64()),
    small: vectorFromArray([5n, -7n, null, 2n], new Int64()),
  })));
  // Rows under a key of the tool's own, sent in the message whatever the client can fetch.
  server.registerTool('keyed', { inputSchema: z.object({ rows: z.number().int() }) }, async ({ rows }) => ({
    content: [{ type: 'text' as const, text: `${rows} orders` }], structuredContent: { orders: makeOrders(rows), source: 'sample' },
  }));
  // A remark at the end of a long first line, and another on a second line.
  server.registerTool('warned', { inputSchema: none }, async (_args, ctx) => plane.result(ctx, ordersTable(120), {
    text: `120 rows from '${'a'.repeat(300)}'. This table does not have all rows of its source: it was cut when it was made.\nAnd the prices are from yesterday.`,
  }));
  // A megabyte on the error output, and then a line to know it by.
  server.registerTool('noisy', { inputSchema: none }, async () => {
    for (let n = 0; n < 16; n++) process.stderr.write('x'.repeat(65_535) + '\n');
    process.stderr.write('the target has a warning for its operator\n');
    return { content: [{ type: 'text' as const, text: 'said a lot' }] };
  });
  return server;
});
