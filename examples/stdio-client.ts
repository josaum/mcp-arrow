/** Starts the server as a separate process, calls it, and saves what it sent to capture.arrows. */
import { spawn } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { callToolWithColumns } from '../src/arrow/columns';
import { ArrowTransport } from '../src/arrow/transport';
import { streamChannel } from '../src/arrow/node';

const server = fileURLToPath(new URL('./stdio-server.ts', import.meta.url));
const child = spawn(process.execPath, ['--import', 'tsx', server], { stdio: ['pipe', 'pipe', 'inherit'] });
const received: Uint8Array[] = [];
const transport = new ArrowTransport(streamChannel(child.stdout, child.stdin), {
  onwire: ({ direction, message, bytes, layout }) => {
    if (direction === 'received') received.push(bytes);
    const json = Buffer.byteLength(JSON.stringify(message));
    console.log(`${direction === 'sent' ? '->' : '<-'} ${(message.method ?? 'response').padEnd(24)} ${layout.padEnd(8)} arrow ${String(bytes.length).padStart(7)} B   json ${String(json).padStart(7)} B`);
  },
});
const client = new Client({ name: 'stdio-example', version: '1.0.0' }, { versionNegotiation: { mode: { pin: '2026-07-28' } } });
await client.connect(transport);
await client.listTools();
await client.callTool({ name: 'add', arguments: { a: 2, b: 3 } });
const { table } = await callToolWithColumns(client, { name: 'query_orders', arguments: { rows: 5000 } }, { key: 'orders' });
const { result } = await callToolWithColumns(client, { name: 'summarize_orders' }, { input: { key: 'orders', table: table! } });
console.log('Revenue by region:', result.structuredContent);
await client.close();
writeFileSync('capture.arrows', Buffer.concat(received));
console.log(`Saved ${received.length} messages to capture.arrows`);
