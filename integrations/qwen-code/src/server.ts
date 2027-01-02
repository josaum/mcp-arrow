/**
 * mcp-arrow data-plane bridge for Qwen Code.
 *
 * Qwen Code's built-in MCP client does not declare the io.github.josaum/arrow
 * extension, so this bridge is the extension-capable client: it connects to
 * mcp-arrow servers, offers the transports this host can fetch (Flight on
 * macOS/Linux, shm-posix on Linux), and keeps the rows in this process. The
 * model sees summaries and local handles; arrow_* tools serve bounded slices,
 * schemas, stats and exports. Envelopes (socket paths, tokens, tickets) never
 * leave the bridge.
 *
 * All MCP/Arrow library code is loaded from the mcp-arrow checkout
 * (MCP_ARROW_HOME, default ~/projects/mcp-arrow) so the bridge shares the
 * checkout's module instances. Logs go to stderr only; stdout is MCP.
 */
import { homedir } from 'node:os';
import { join, dirname, isAbsolute } from 'node:path';
import { readFileSync, writeFileSync, mkdirSync, existsSync, openSync, writeSync, closeSync } from 'node:fs';
import { pathToFileURL, fileURLToPath } from 'node:url';

/** The mcp-arrow checkout: env override, the repo this file lives in, then the default clone path. */
const here = dirname(fileURLToPath(import.meta.url));
const homeCandidates = [
  process.env.MCP_ARROW_HOME,
  join(here, '..', '..', '..'),
  join(homedir(), 'projects', 'mcp-arrow'),
].filter(Boolean) as string[];
const HOME = homeCandidates.find(c =>
  existsSync(join(c, 'src', 'arrow', 'dataplane.ts')) && existsSync(join(c, 'node_modules', '@modelcontextprotocol')),
) ?? homeCandidates[homeCandidates.length - 1];
const log = (...a: unknown[]) => console.error('[arrow-bridge]', ...a);

/** Resolve a package's ESM entry from the checkout's node_modules via its exports map. */
function pkgUrl(name: string, sub = '.'): string {
  const base = join(HOME, 'node_modules', name);
  const pj = JSON.parse(readFileSync(join(base, 'package.json'), 'utf8'));
  const entry = pj.exports?.[sub];
  const pick = (c: any): string | undefined =>
    typeof c === 'string' ? c
      : c?.import?.default ?? (typeof c?.import === 'string' ? c.import : undefined)
      ?? c?.node?.import?.default ?? c?.default
      ?? c?.require?.default ?? (typeof c?.require === 'string' ? c.require : undefined);
  const rel = pick(entry) ?? (sub === '.' ? (pj.module ?? pj.main) : undefined);
  if (!rel) throw new Error(`cannot resolve ${name}${sub} under ${HOME}`);
  return pathToFileURL(join(base, rel)).href;
}
const tsUrl = (rel: string) => pathToFileURL(join(HOME, rel)).href;

const dp = await import(tsUrl('src/arrow/dataplane.ts'));
const codec = await import(tsUrl('src/arrow/codec.ts'));
const { McpServer, fromJsonSchema } = await import(pkgUrl('@modelcontextprotocol/server'));
const { serveStdio } = await import(pkgUrl('@modelcontextprotocol/server', './stdio'));
const { Client } = await import(pkgUrl('@modelcontextprotocol/client'));
const { StdioClientTransport, getDefaultEnvironment } = await import(pkgUrl('@modelcontextprotocol/client', './stdio'));
const arrow = await import(pkgUrl('apache-arrow'));
const z = await import(pkgUrl('zod'));

const EXT: string = dp.EXT;
const LOCAL_MAX_ENTRIES = Number(process.env.ARROW_LOCAL_MAX_ENTRIES ?? 64);
const LOCAL_MAX_BYTES = Number(process.env.ARROW_LOCAL_MAX_BYTES ?? 1 << 30);
const INLINE_HANDLE_ROWS = Number(process.env.ARROW_INLINE_HANDLE_ROWS ?? 50);
const INLINE_HANDLE_BYTES = 8192;
const HEAD_CAP = 100;
const SLICE_CAP = 500;

type TargetSpec = { name: string; command: string; args?: string[]; cwd?: string; env?: Record<string, string> };
type Target = { spec: TargetSpec; client: any; tools: any[]; error?: string };
type ColumnInfo = { name: string; arrowType: string; nullable: boolean };
type LocalEntry = {
  id: string; target: string; original: string | null; found: any; table: any;
  bytes: number; remoteLive: boolean; expires: number | null; created: number;
  columns: ColumnInfo[]; timer?: ReturnType<typeof setTimeout>;
};

const DEFAULT_TARGETS: TargetSpec[] = [{
  name: 'orders',
  command: process.execPath,
  args: ['--import', 'tsx', join(HOME, 'examples', 'data-server.ts')],
  cwd: HOME,
}];
let specs: TargetSpec[] = DEFAULT_TARGETS;
if (process.env.ARROW_TARGETS) {
  try {
    const parsed = JSON.parse(process.env.ARROW_TARGETS);
    if (Array.isArray(parsed) && parsed.length) specs = parsed;
  } catch (e) { log('ARROW_TARGETS is not valid JSON; using the default orders demo target', e); }
}
for (const s of specs) {
  if (!/^[A-Za-z0-9_-]{1,32}$/.test(s.name ?? '')) throw new Error(`target name must be [A-Za-z0-9_-]{1,32}: ${s.name}`);
}

const dataClient = new dp.DataClient({
  inlineThresholdBytes: 0,
  ...(process.env.ARROW_FLIGHT_HOSTS
    ? { flightHosts: process.env.ARROW_FLIGHT_HOSTS.split(',').map((s: string) => s.trim()).filter(Boolean) }
    : {}),
  ...(process.env.ARROW_MAX_FETCH_BYTES ? { maxBytes: Number(process.env.ARROW_MAX_FETCH_BYTES) } : {}),
});

const targets = new Map<string, Target>();
const locals = new Map<string, LocalEntry>();
let counter = 0;
let totalBytes = 0;

// Arrow type ids that can never yield a number/bigint cell: arrow_stats takes
// their null count from the cached validity bitmap and skips the value scan.
// Anything not listed falls back to the full scan (preserves numeric behavior
// for Int/Float/Timestamp/Date/etc.).
const NON_NUMERIC_IDS = new Set([
  arrow.Type.Utf8, arrow.Type.LargeUtf8, arrow.Type.Utf8View, arrow.Type.Bool,
  arrow.Type.Binary, arrow.Type.LargeBinary, arrow.Type.FixedSizeBinary,
  arrow.Type.Struct, arrow.Type.List, arrow.Type.LargeList, arrow.Type.FixedSizeList,
  arrow.Type.Map, arrow.Type.Null, arrow.Type.Dictionary,
].filter(v => v !== undefined));

const errResult = (text: string) => ({ content: [{ type: 'text', text }], isError: true });
const okJson = (value: unknown) => ({
  content: [{ type: 'text', text: JSON.stringify(value, null, 1) }],
  structuredContent: value as Record<string, unknown>,
});

function tableBytes(table: any): number {
  // Bound memory: a full IPC write of a large inline table doubles resident
  // memory transiently. Serialize a sample and scale for big tables; the
  // result feeds eviction caps and the "~MB" summary, so an estimate is fine.
  try {
    const n = table.numRows;
    if (n <= 2000) return arrow.RecordBatchFileWriter.writeAll(table).toUint8Array(true).length;
    // Two-sample differential cancels the fixed schema/footer overhead so the
    // per-row rate is honest (a single sample scaled by n overestimates).
    const b200 = arrow.RecordBatchFileWriter.writeAll(table.slice(0, 200)).toUint8Array(true).length;
    const b400 = arrow.RecordBatchFileWriter.writeAll(table.slice(0, 400)).toUint8Array(true).length;
    const perRow = Math.max(0, (b400 - b200) / 200);
    return Math.round(b200 + perRow * (n - 200));
  } catch {
    return table.numRows * 64;
  }
}

function scheduleExtend(entry: LocalEntry) {
  if (!entry.expires) return;
  const ttl = entry.expires - Date.now();
  if (ttl <= 0) { entry.remoteLive = false; return; }
  entry.timer = setTimeout(async () => {
    const t = targets.get(entry.target);
    if (!t || !entry.original) { entry.remoteLive = false; return; }
    try {
      const exp = await dataClient.extendLease(t.client, entry.original, 300);
      entry.expires = Date.parse(exp);
      entry.remoteLive = true;
      scheduleExtend(entry);
    } catch {
      entry.remoteLive = false;
      log(`lease for ${entry.original} (${entry.id}) could not be extended; local copy stays usable`);
    }
  }, Math.max(1000, Math.floor(ttl * 0.7)));
  entry.timer.unref?.();
}

async function releaseLocal(id: string): Promise<boolean> {
  const e = locals.get(id);
  if (!e) return false;
  locals.delete(id);
  totalBytes -= e.bytes;
  if (e.timer) clearTimeout(e.timer);
  if (e.remoteLive && e.original) {
    const t = targets.get(e.target);
    if (t) { try { await dataClient.release(t.client, e.original); } catch (err) { log('release failed', err); } }
  }
  return true;
}

function evictIfNeeded(keepId?: string) {
  if (locals.size <= LOCAL_MAX_ENTRIES && totalBytes <= LOCAL_MAX_BYTES) return;
  // Map insertion order is already oldest-first (created is set at insertion);
  // no sort needed. Never evict the just-stored entry — forward would hand the
  // model a dead handle.
  for (const e of [...locals.values()]) {
    if (locals.size <= LOCAL_MAX_ENTRIES && totalBytes <= LOCAL_MAX_BYTES) break;
    if (e.id === keepId) continue;
    log(`evicting ${e.id} (${e.bytes} bytes) to stay under the bridge caps`);
    void releaseLocal(e.id);
  }
}

function storeLocal(targetName: string, found: any, table: any): LocalEntry {
  const id = `ah_${++counter}`;
  const entry: LocalEntry = {
    id, target: targetName, original: found.handle ?? null, found, table,
    bytes: found.envelope?.stats?.totalBytes ?? tableBytes(table),
    remoteLive: Boolean(found.handle),
    expires: found.envelope ? Date.parse(found.envelope.lease.expiresAt) : null,
    created: Date.now(),
    columns: schemaOf(table),
  };
  locals.set(id, entry);
  totalBytes += entry.bytes;
  if (entry.remoteLive) scheduleExtend(entry);
  evictIfNeeded(id);
  return entry;
}

/** Local handle ids in tool arguments become the server's original ids, at any depth. */
function rewriteArgs(value: any): any {
  if (typeof value === 'string') {
    const e = locals.get(value);
    return e?.original ?? value;
  }
  if (Array.isArray(value)) return value.map(rewriteArgs);
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) out[k] = rewriteArgs(v);
    return out;
  }
  return value;
}

function schemaOf(table: any) {
  return table.schema.fields.map((f: any) => ({ name: f.name, arrowType: String(f.type), nullable: f.nullable }));
}

function summarize(entry: LocalEntry, clean: any) {
  const fields = entry.columns.map(f => `${f.name}: ${f.arrowType}`).join(', ');
  let preview = '';
  try {
    preview = JSON.stringify(codec.rowsFromTable(entry.table.slice(0, 3)), (_k: string, v: any) =>
      Array.isArray(v) && v.length > 8 && typeof v[0] !== 'object' ? `[${v.length} items]`
        : typeof v === 'string' && v.length > 40 ? `${v.slice(0, 37)}...` : v,
    ).slice(0, 800);
  } catch { preview = '(preview unavailable)'; }
  const firstLine = typeof clean?.content?.[0]?.text === 'string' ? clean.content[0].text.split('\n')[0].slice(0, 200) : '';
  const text = [
    firstLine,
    `${entry.table.numRows} rows x ${entry.table.numCols} columns (~${(entry.bytes / 1e6).toFixed(2)} MB) held by the bridge as ${entry.id}. The rows are not in this message.`,
    `Schema: [${fields.length > 600 ? fields.slice(0, 597) + '...' : fields}]`,
    `First rows: ${preview}`,
    entry.remoteLive
      ? `Pass ${entry.id} to arrow_* tools, or to any ${entry.target} tool that accepts a handle (it is rewritten to ${entry.original} automatically).`
      : `Local-only handle (the server sent rows inline). Use arrow_* tools or arrow_export; server tools cannot consume it.`,
  ].filter(Boolean).join('\n');
  // Never forward row payloads: drop the default 'rows' key and any bulky
  // value (>2048 B serialized). Assumes the DataPlane default result key
  // 'rows'; a small payload under a custom key would pass through.
  const kept: Record<string, unknown> = {};
  for (const [k, v] of Object.entries((clean?.structuredContent ?? {}) as Record<string, unknown>)) {
    if (k === 'rows') continue;
    try { if (JSON.stringify(v).length <= 2048) kept[k] = v; } catch { /* unserializable: drop */ }
  }
  return {
    content: [{ type: 'text', text }],
    structuredContent: {
      ...kept,
      localHandle: entry.id,
      target: entry.target,
      handleId: entry.original ?? undefined,
      remoteLive: entry.remoteLive,
      rowCount: entry.table.numRows,
      byteSize: entry.bytes,
      columns: entry.columns,
      expiresAt: entry.expires ? new Date(entry.expires).toISOString() : undefined,
    },
  };
}

function bigInline(result: any, table: any): boolean {
  if (table.numRows > INLINE_HANDLE_ROWS) return true;
  try {
    if (JSON.stringify(result?.structuredContent ?? {}).length > INLINE_HANDLE_BYTES) return true;
    // A target may put data in content text rather than structuredContent.
    const textLen = (result?.content ?? []).reduce((a: number, c: any) => a + (typeof c?.text === 'string' ? c.text.length : 0), 0);
    return textLen > INLINE_HANDLE_BYTES;
  } catch { return true; }
}

async function forward(targetName: string, toolName: string, args: any) {
  const t = targets.get(targetName);
  if (!t) return errResult(`unknown target: ${targetName}`);
  if (t.error) return errResult(`target ${targetName} is unavailable: ${t.error}`);
  const found = await dataClient.callTool(t.client, { name: toolName, arguments: rewriteArgs(args ?? {}) });
  const result = found.result ?? {};
  let table: any = null;
  let fetchError: any = null;
  try { table = await found.table(); } catch (e) { fetchError = e; log(`out-of-band fetch failed for ${toolName}:`, e); }
  // A server handle the bridge could not fetch must not dangle in the result:
  // arrow_* tools cannot service a raw hdl_ id. Release it and surface plainly.
  if (found.handle && !table) {
    try { await dataClient.release(t.client, found.handle); } catch { /* best effort */ }
    const why = fetchError ? `the out-of-band fetch failed (${fetchError?.message ?? fetchError})` : 'the server returned no rows';
    return errResult(`${targetName}__${toolName}: the server returned a handle but ${why}. No rows are available; retry or check the target's transport.`);
  }
  const clean: any = { ...result };
  if (clean._meta) {
    const m = { ...clean._meta };
    delete m[EXT];
    delete m[dp.INPUTS_META];
    clean._meta = Object.keys(m).length ? m : undefined;
  }
  if (table && table.numRows > 0 && (found.handle || bigInline(result, table))) {
    return summarize(storeLocal(targetName, found, table), clean);
  }
  return clean;
}

function entryOrError(handle: string): LocalEntry | ReturnType<typeof errResult> {
  const e = locals.get(handle);
  if (!e) return errResult(`unknown local handle: ${handle} (see arrow_tables; server hdl_ ids are not bridge handles)`);
  return e;
}

async function connectTarget(spec: TargetSpec) {
  const transport = new StdioClientTransport({
    command: spec.command, args: spec.args ?? [], cwd: spec.cwd ?? HOME,
    // Least privilege: merge the target's env over the SDK's safe default
    // environment, not over the bridge's full process.env.
    ...(spec.env ? { env: { ...getDefaultEnvironment(), ...spec.env } } : {}),
    stderr: 'pipe',
  });
  const client = new Client({ name: 'qwen-arrow-bridge', version: '0.1.0' }, { extensions: [dataClient] });
  await client.connect(transport);
  const listed = await client.listTools();
  const t: Target = { spec, client, tools: listed.tools ?? [] };
  targets.set(spec.name, t);
  for (const tool of t.tools) {
    server.registerTool(
      `${spec.name}__${tool.name}`,
      {
        description: `[${spec.name}] ${tool.description ?? ''} (data-plane bridge: large results become local handles)`.trim(),
        inputSchema: fromJsonSchema(tool.inputSchema ?? { type: 'object' }),
      },
      async (args: any) => {
        try { return await forward(spec.name, tool.name, args); }
        catch (e: any) { return errResult(`${spec.name}__${tool.name} failed: ${e?.message ?? e}`); }
      },
    );
  }
  log(`target ${spec.name}: ${t.tools.length} tools mirrored`);
}

const server = new McpServer({ name: 'arrow-bridge', version: '0.1.0' }, { capabilities: { tools: { listChanged: true } } });

server.registerTool('arrow_targets', {
  description: 'List the mcp-arrow servers this bridge connects to, their status and mirrored tool names.',
  inputSchema: z.object({}).shape,
}, async () => okJson([...targets.values()].map(t => ({
  name: t.spec.name, command: t.spec.command, args: t.spec.args ?? [], cwd: t.spec.cwd ?? HOME,
  status: t.error ? `error: ${t.error}` : 'connected',
  tools: t.tools.map((x: any) => `${t.spec.name}__${x.name}`),
}))));

server.registerTool('arrow_tables', {
  description: 'List the tables the bridge holds: local handle, target, rows, bytes, schema, lease state.',
  inputSchema: z.object({}).shape,
}, async () => okJson([...locals.values()].map(e => ({
  localHandle: e.id, target: e.target, rowCount: e.table.numRows, byteSize: e.bytes,
  columns: e.columns, remoteHandle: e.original, remoteLive: e.remoteLive,
  expiresAt: e.expires ? new Date(e.expires).toISOString() : null,
}))));

server.registerTool('arrow_head', {
  description: 'First rows of a held table (bounded; default 10, max 100).',
  inputSchema: z.object({ handle: z.string(), n: z.number().int().min(1).max(HEAD_CAP).optional() }).shape,
}, async ({ handle, n }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  return okJson({ localHandle: e.id, rows: codec.rowsFromTable(e.table.slice(0, n ?? 10)) });
});

server.registerTool('arrow_slice', {
  description: 'A bounded window of a held table (default 50 rows, max 500), optionally only some columns.',
  inputSchema: z.object({
    handle: z.string(), offset: z.number().int().min(0).optional(),
    limit: z.number().int().min(1).max(SLICE_CAP).optional(), columns: z.array(z.string()).optional(),
  }).shape,
}, async ({ handle, offset, limit, columns }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  let t = e.table;
  if (columns?.length) {
    const names = t.schema.fields.map((f: any) => f.name);
    const missing = columns.filter((c: string) => !names.includes(c));
    if (missing.length) return errResult(`unknown columns: ${missing.join(', ')} (have: ${names.join(', ')})`);
    t = t.select(columns);
  }
  const off = offset ?? 0;
  const lim = limit ?? 50;
  return okJson({ localHandle: e.id, offset: off, rowCount: t.numRows, rows: codec.rowsFromTable(t.slice(off, off + lim)) });
});

server.registerTool('arrow_schema', {
  description: 'Schema of a held table: column names, Arrow types, nullability.',
  inputSchema: z.object({ handle: z.string() }).shape,
}, async ({ handle }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  return okJson({ localHandle: e.id, rowCount: e.table.numRows, columns: e.columns });
});

server.registerTool('arrow_stats', {
  description: 'Per-column stats of a held table: nulls, and for numeric columns min/max/mean/sum.',
  inputSchema: z.object({ handle: z.string(), column: z.string().optional() }).shape,
}, async ({ handle, column }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  const names = column ? [column] : e.table.schema.fields.map((f: any) => f.name);
  const out: any[] = [];
  for (const name of names) {
    const col = e.table.getChild(name);
    if (!col) return errResult(`unknown column: ${name}`);
    // nullCount is a cached, offset-aware popcount of the validity bitmap.
    const nulls = col.nullCount;
    if (NON_NUMERIC_IDS.has(col.typeId)) {
      out.push({ column: name, count: col.length, nulls, numeric: 0 });
      continue;
    }
    let numeric = 0, min = Infinity, max = -Infinity, sum = 0;
    for (let i = 0; i < col.length; i++) {
      const v = col.get(i);
      if (v === null || v === undefined) continue;
      const num = typeof v === 'bigint' ? Number(v) : typeof v === 'number' ? v : NaN;
      if (Number.isFinite(num)) { numeric++; if (num < min) min = num; if (num > max) max = num; sum += num; }
    }
    out.push({ column: name, count: col.length, nulls, numeric, ...(numeric ? { min, max, sum, mean: sum / numeric } : {}) });
  }
  return okJson({ localHandle: e.id, stats: out });
});

server.registerTool('arrow_export', {
  description: 'Write a held table to disk: Arrow IPC file (default), JSON, or CSV. The rows go to the file, never into the context.',
  inputSchema: z.object({
    handle: z.string(), path: z.string(), format: z.enum(['ipc', 'json', 'csv']).optional(),
  }).shape,
}, async ({ handle, path, format }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  if (!isAbsolute(path)) return errResult('path must be absolute');
  const fmt = format ?? 'ipc';
  mkdirSync(dirname(path), { recursive: true });
  let bytes: number;
  if (fmt === 'ipc') {
    const buf = arrow.RecordBatchFileWriter.writeAll(e.table).toUint8Array(true);
    writeFileSync(path, buf);
    bytes = buf.length;
  } else {
    // Windowed: materialize one bounded slice of rows at a time so peak memory
    // stays flat and rowsFromTable's whole-table size guards (50M cells / 256MB
    // text) never trip on a large held table.
    const cell = (v: any) => {
      if (v === null || v === undefined) return '';
      const s = typeof v === 'object' ? JSON.stringify(v) : String(v);
      return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
    };
    const cols = e.table.schema.fields.map((f: any) => f.name);
    const n = e.table.numRows;
    const WINDOW = 5000;
    const fd = openSync(path, 'w');
    bytes = 0;
    try {
      if (fmt === 'csv') {
        bytes += writeSync(fd, cols.map(cell).join(',') + '\n');
        for (let s = 0; s < n; s += WINDOW) {
          const rows = codec.rowsFromTable(e.table.slice(s, Math.min(s + WINDOW, n)));
          if (!rows.length) continue;
          bytes += writeSync(fd, rows.map((r: any) => cols.map((c: string) => cell(r[c])).join(',')).join('\n') + '\n');
        }
      } else {
        bytes += writeSync(fd, '[');
        let first = true;
        for (let s = 0; s < n; s += WINDOW) {
          const rows = codec.rowsFromTable(e.table.slice(s, Math.min(s + WINDOW, n)));
          if (!rows.length) continue;
          bytes += writeSync(fd, (first ? '' : ',') + rows.map((r: any) => JSON.stringify(r)).join(','));
          first = false;
        }
        bytes += writeSync(fd, ']');
      }
    } finally {
      closeSync(fd);
    }
  }
  return okJson({ localHandle: e.id, path, format: fmt, rowCount: e.table.numRows, bytesWritten: bytes });
});

server.registerTool('arrow_release', {
  description: 'Free a held table here and release its server handle (when it has one).',
  inputSchema: z.object({ handle: z.string() }).shape,
}, async ({ handle }: any) => {
  const freed = await releaseLocal(handle);
  return okJson({ handle, released: freed });
});

server.registerTool('arrow_extend', {
  description: 'Extend the server lease behind a held table (default 300 s). The local copy survives regardless; this keeps the server handle passable to server tools.',
  inputSchema: z.object({ handle: z.string(), seconds: z.number().int().min(1).max(3600).optional() }).shape,
}, async ({ handle, seconds }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  if (!e.remoteLive || !e.original) return errResult(`${handle} has no live server handle (local-only or expired)`);
  const t = targets.get(e.target);
  try {
    const exp = await dataClient.extendLease(t.client, e.original, seconds ?? 300);
    e.expires = Date.parse(exp);
    e.remoteLive = true;
    if (e.timer) clearTimeout(e.timer);
    scheduleExtend(e);
    return okJson({ localHandle: e.id, handleId: e.original, expiresAt: exp });
  } catch (err: any) {
    e.remoteLive = false;
    if (e.timer) clearTimeout(e.timer);
    return errResult(`extend failed (handle expired server-side?): ${err?.message ?? err}`);
  }
});

serveStdio(() => server, { onerror: (e: any) => log('stdio error', e?.message ?? e) });
log(`serving; checkout=${HOME}; targets=${specs.map(s => s.name).join(',')}`);

for (const spec of specs) {
  connectTarget(spec)
    .then(() => { try { server.sendToolListChanged(); } catch { /* older SDK */ } })
    .catch(e => {
      const msg = String(e?.message ?? e);
      targets.set(spec.name, { spec, client: null, tools: [], error: msg });
      log(`target ${spec.name} failed to connect: ${msg}`);
      try { server.sendToolListChanged(); } catch { /* older SDK */ }
    });
}

process.on('unhandledRejection', (e) => log('unhandled rejection', e));

let shuttingDown = false;
async function shutdown(signal: string) {
  if (shuttingDown) return;
  shuttingDown = true;
  const ids = [...locals.keys()];
  log(`${signal}: releasing ${ids.length} held table(s)`);
  await Promise.race([
    Promise.allSettled(ids.map(id => releaseLocal(id))),
    new Promise(r => setTimeout(r, 3000)),
  ]);
  process.exit(0);
}
process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
process.on('SIGINT', () => { void shutdown('SIGINT'); });
