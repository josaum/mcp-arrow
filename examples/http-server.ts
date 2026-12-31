/** The same demo server over Streamable HTTP. It speaks Arrow to clients that ask for it, and JSON to all others. */
import { createServer } from 'node:http';
import { createMcpHandler } from '@modelcontextprotocol/server';
import { arrowNodeHandler } from '../src/arrow/node';
import { COLUMN_TOOLS, createDemoServer } from '../src/demo/server';

const handle = arrowNodeHandler(createMcpHandler(createDemoServer), { columnTools: COLUMN_TOOLS });
const ALLOWED = /^http:\/\/(localhost|127\.0\.0\.1):\d+$/;
createServer((req, res) => {
  const origin = req.headers.origin;
  if (origin && !ALLOWED.test(origin)) return void res.writeHead(403).end();
  if (origin) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Access-Control-Allow-Headers', req.headers['access-control-request-headers'] ?? '*');
    res.setHeader('Access-Control-Allow-Methods', 'POST, GET, DELETE, OPTIONS');
    res.setHeader('Access-Control-Expose-Headers', 'Mcp-Session-Id, Mcp-Protocol-Version');
  }
  if (req.method === 'OPTIONS') return void res.writeHead(204).end();
  void handle(req, res);
}).listen(3001, '127.0.0.1', () => console.log('MCP over HTTP at http://localhost:3001/mcp'));
