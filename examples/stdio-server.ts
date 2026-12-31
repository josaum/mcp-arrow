/** MCP server that speaks Arrow IPC on stdin/stdout. Log to stderr only. */
import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { ArrowTransport } from '../src/arrow/transport';
import { streamChannel } from '../src/arrow/node';
import { COLUMN_TOOLS, createDemoServer } from '../src/demo/server';

serveStdio(createDemoServer, {
  transport: new ArrowTransport(streamChannel(process.stdin, process.stdout), {
    compression: process.env.ARROW_LZ4 ? 'lz4' : undefined,
    columnTools: COLUMN_TOOLS,
  }),
  onerror: (e) => console.error('[server]', e.message),
});
