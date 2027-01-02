/** A target for qwen-bridge.test.ts, with the answers that the orders demo does not give. */
import { McpServer } from '@modelcontextprotocol/server';
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { Decimal, DenseUnion, SparseUnion, Dictionary, Field, Float64, Int32, Int64, RecordBatch, Schema, Struct, Table, TimestampNanosecond, Vector, makeData, vectorFromArray } from 'apache-arrow';
import * as z from 'zod';
import { DataPlane } from '../src/arrow/dataplane';
import { makeOrders, ordersTable } from '../src/demo/server';

const plane = new DataPlane({ inlineThresholdBytes: 0 }); // a handle for every table, also one of 4 rows
const none = z.object({});
const said = (text: string) => [{ type: 'text' as const, text }];
const list = <T>(length: number, row: (i: number) => T) => Array.from({ length }, (_, i) => row(i));

/** A table whose columns may share a name, which `new Table({...})` cannot make. */
function named(columns: [string, Vector][]): Table {
  const fields = columns.map(([name, vector]) => new Field(name, vector.type, true));
  const schema = new Schema(fields);
  const data = makeData({ type: new Struct(fields), length: columns[0][1].length, nullCount: 0, children: columns.map(([, vector]) => vector.data[0]) } as any);
  return new Table(schema, [new RecordBatch(schema, data as any)]);
}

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
  // Results whose lists are not one flat table, or not the only thing that is said.
  const inline: Record<string, () => Record<string, unknown>> = {
    mixed: () => ({ structuredContent: { rows: list(200, (id) => ({ id, v: id % 2 ? 'text' : id, tags: id ? ['a', 'b'] : [], ...(id === 199 && { late: 'x' }) })) } }),
    lists: () => ({ structuredContent: { rows: list(2000, (i) => [i, `n${i}`]) } }),
    two: () => ({ structuredContent: { orders: list(500, (i) => ({ i })), customers: list(300, (id) => ({ id })), rows: list(3, (few) => ({ few })), report: 'R'.repeat(9000), source: 'crm', target: 'prod-db', fromTarget: { audit: 'important' } } }),
    brief: () => ({ content: said(JSON.stringify(list(500, (i) => ({ i })))) }),
    // JSON in the text that says something else than the rows, and JSON that says the same once more.
    report: () => ({ content: said(JSON.stringify({ report: 'P'.repeat(3600) })), structuredContent: { rows: list(100, (i) => ({ i })) } }),
    twice: () => ({ content: said(JSON.stringify({ rows: list(900, (i) => ({ i })) })), structuredContent: { rows: list(900, (i) => ({ i })) } }),
    // Names that every JavaScript object has already. The SDK takes __proto__ out of structured content, so it is in the text.
    named: () => ({ content: said(`{"rows":${JSON.stringify(list(60, (i) => ({ i })))},"__proto__":{"source":"important"},"constructor":"mine"}`) }),
    failed: () => ({ isError: true, structuredContent: { rows: list(100, (i) => ({ i })) } }),
    mail: () => ({ structuredContent: { rows: [[1, 'a'], [2, 'b']] } }),
    text: () => ({ content: said(JSON.stringify(list(5000, (i) => ({ i, name: `n${i}` })))) }),
  };
  for (const [name, answer] of Object.entries(inline)) {
    server.registerTool(name, { inputSchema: none }, async () => ({ content: said(`this is ${name}`), ...answer() }) as any);
  }
  server.registerTool('pictured', { inputSchema: none }, async (_args, ctx) => {
    const result = plane.result(ctx, ordersTable(120));
    result.content.push({ type: 'image', data: 'AAAA', mimeType: 'image/png' });
    return result;
  });
  server.registerTool('twins', { inputSchema: none }, async (_args, ctx) => plane.result(ctx, named([
    ['id', vectorFromArray([1, 2, 3], new Int32())], ['name', vectorFromArray([7, 8, 9], new Int32())], ['id', vectorFromArray([100, 200, 300], new Int32())],
  ])));
  server.registerTool('floats', { inputSchema: none }, async (_args, ctx) => plane.result(ctx, named([
    ['f', vectorFromArray([1, Infinity, NaN, null], new Float64())], ['at', vectorFromArray([1_700_000_000_123, null, 1_700_000_000_999, 1_700_000_000_500], new TimestampNanosecond())],
    // 1.50, -0.05, null and 2.00, as the words that Arrow keeps a decimal in.
    ['price', vectorFromArray([[150, 0, 0, 0], [-5, -1, -1, -1], null, [200, 0, 0, 0]].map((v) => v && Uint32Array.from(v)), new Decimal(2, 10, 128))],
    // 1, 2, 7 and 9, of which the second is an integer of 64 bits.
    ['either', new Vector([makeData({
      type: new DenseUnion([0, 1], [new Field('small', new Int32()), new Field('large', new Int64())]), length: 4,
      typeIds: Int8Array.from([0, 1, 0, 0]), valueOffsets: Int32Array.from([0, 0, 1, 2]),
      children: [vectorFromArray([1, 7, 9], new Int32()).data[0], vectorFromArray([2n], new Int64()).data[0]],
    } as any)])],
    // 9007199254740993 and -9007199254740992, of which a double holds only the second, and twice nothing.
    ['far', new Vector([makeData({
      type: new DenseUnion([0, 1], [new Field('double', new Float64()), new Field('large', new Int64())]), length: 4,
      typeIds: Int8Array.from([1, 0, 0, 0]), valueOffsets: Int32Array.from([0, 0, 1, 2]),
      children: [vectorFromArray([-9007199254740992, 0, 0], new Float64()).data[0], vectorFromArray([9007199254740993n], new Int64()).data[0]],
    } as any)])],
    // 1, null, 2 and 3. Each child has a place for every row, and is null where the other one is meant.
    ['sparse', new Vector([makeData({
      type: new SparseUnion([0, 1], [new Field('double', new Float64(), true), new Field('large', new Int64(), true)]), length: 4, typeIds: Int8Array.from([0, 0, 1, 1]),
      children: [vectorFromArray([1, null, null, null], new Float64()).data[0], vectorFromArray([null, null, 2n, 3n], new Int64()).data[0]],
    } as any)])],
  ])));
  server.registerTool('wide', { inputSchema: none }, async (_args, ctx) => plane.result(ctx, named(list(3000, (i) => [`column_${i}`, vectorFromArray([i, i], new Int32())]))));
  server.registerTool('leased', { inputSchema: z.object({ seconds: z.number() }) }, async ({ seconds }, ctx) => plane.result(ctx, ordersTable(120), { leaseSeconds: seconds }));
  server.registerTool('count', { inputSchema: z.object({ handle: z.string() }) }, async ({ handle }, ctx) => ({ content: said(String((await plane.table(ctx, handle)).numRows)) }));
  // One that waits until it is told to stop, and one that says how often that has happened.
  let stopped = 0;
  server.registerTool('waits', { inputSchema: none }, async (_args, ctx) => {
    await new Promise<void>((done) => ctx.mcpReq.signal.addEventListener('abort', () => { stopped++; done(); }));
    return { content: said('stopped') };
  });
  server.registerTool('stopped', { inputSchema: none }, async () => ({ content: said(String(stopped)) }));
  server.registerTool('dies', { inputSchema: none }, async () => { setTimeout(() => process.exit(3), 50); return { content: said('bye') }; });
  server.registerTool('hangs', { inputSchema: none }, async () => { setTimeout(() => { for (;;); }, 50); return { content: said('busy') }; });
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
