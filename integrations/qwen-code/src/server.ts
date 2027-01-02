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
import { randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { basename, join, dirname, resolve, sep } from 'node:path';
import { readFileSync, mkdirSync, existsSync, openSync, writeSync, closeSync, realpathSync, lstatSync, linkSync, renameSync, unlinkSync, copyFileSync, constants } from 'node:fs';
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
/** A limit from the environment. One that is no number would compare as false everywhere, and so be no limit or none left. */
function limit(name: string, otherwise: number): number {
  const given = process.env[name];
  if (given === undefined || given === '') return otherwise;
  if (Number.isFinite(Number(given)) && Number(given) >= 0) return Number(given);
  log(`${name}=${given} is no number, so it is ${otherwise}`);
  return otherwise;
}
const LOCAL_MAX_ENTRIES = limit('ARROW_LOCAL_MAX_ENTRIES', 64);
const LOCAL_MAX_BYTES = limit('ARROW_LOCAL_MAX_BYTES', 1 << 30);
const INLINE_HANDLE_ROWS = limit('ARROW_INLINE_HANDLE_ROWS', 50);
const INLINE_HANDLE_BYTES = 8192;
// What one value beside the rows may weigh before it gets a handle of its own.
const VALUE_MAX_BYTES = 2048;
const HEAD_CAP = 100;
const SLICE_CAP = 500;
// What one answer of arrow_head or arrow_slice may weigh, as the line that goes to the client. Rows are counted by
// their bytes and not only by their number: 10 rows of 1024 floats are 450 kB.
const ANSWER_MAX_BYTES = limit('ARROW_ANSWER_MAX_BYTES', 65536);
// The one directory that arrow_export writes in. The model names the path and the data decides the content, so
// without it a steered model could put chosen text into any file of the person.
const EXPORT_DIR = resolve(process.env.ARROW_EXPORT_DIR || join(homedir(), 'mcp-arrow-exports'));

type TargetSpec = { name: string; command: string; args?: string[]; cwd?: string; env?: Record<string, string> };
type Target = { spec: TargetSpec; client: any; tools: any[]; error?: string };
type ColumnInfo = { name: string; arrowType: string; nullable: boolean };
type LocalEntry = {
  id: string; target: string; original: string | null; found: any; table: any;
  bytes: number; remoteLive: boolean; expires: number | null; created: number;
  columns: ColumnInfo[]; timer?: ReturnType<typeof setTimeout>;
  asJson: string[]; renamed: string[];
  isError?: undefined; // never set: it tells an entry from a refusal where a tool gets one or the other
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
  if (specs.filter(other => other.name === s.name).length > 1) throw new Error(`two targets have the name ${s.name}`);
}

const dataClient = new dp.DataClient({
  inlineThresholdBytes: 0,
  ...(process.env.ARROW_FLIGHT_HOSTS
    ? { flightHosts: process.env.ARROW_FLIGHT_HOSTS.split(',').map((s: string) => s.trim()).filter(Boolean) }
    : {}),
  ...(process.env.ARROW_MAX_FETCH_BYTES ? { maxBytes: Number(process.env.ARROW_MAX_FETCH_BYTES) } : {}),
});

const targets = new Map<string, Target>();
const transports: any[] = []; // of every target that was started, also of one that never answered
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
  arrow.Type.Map, arrow.Type.Null,
].filter(v => v !== undefined));

const errResult = (text: string) => ({ content: [{ type: 'text', text }], isError: true as const });
// structuredContent is an object in MCP, and a client that checks turns a bare list away.
const okJson = (value: Record<string, unknown>) => ({
  content: [{ type: 'text', text: JSON.stringify(value, null, 1) }],
  structuredContent: value,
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

// A lease is made longer when less than this is left of it, or 60% of a shorter one has gone.
const LEASE_SECONDS = 600;
const LONGEST_TIMER = 12 * 3600_000; // setTimeout takes no more than 2^31 ms, and fires at once when it is given more

function scheduleExtend(entry: LocalEntry) {
  if (entry.timer) clearTimeout(entry.timer);
  if (!entry.expires) return;
  const left = entry.expires - Date.now();
  if (left <= 0) { entry.remoteLive = false; return; }
  const wait = left > 2 * LEASE_SECONDS * 1000 ? left - LEASE_SECONDS * 1000 : left * 0.6;
  entry.timer = setTimeout(async () => {
    if (!locals.has(entry.id) || !entry.remoteLive) return;
    if (entry.expires! - Date.now() > LEASE_SECONDS * 1000) { scheduleExtend(entry); return; }
    const t = targets.get(entry.target);
    if (!t || !entry.original) { entry.remoteLive = false; return; }
    try {
      entry.expires = Date.parse(await dataClient.extendLease(t.client, entry.original, LEASE_SECONDS));
      if (locals.has(entry.id)) scheduleExtend(entry);
    } catch {
      entry.remoteLive = false;
      log(`lease for ${entry.original} (${entry.id}) could not be extended; local copy stays usable`);
    }
  }, Math.min(wait, LONGEST_TIMER));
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

function evictIfNeeded(keep: Set<string>) {
  // Map insertion order is already oldest-first. What the answer being made names is never evicted: it would hand
  // the model a dead handle.
  for (const e of [...locals.values()]) {
    if (locals.size <= LOCAL_MAX_ENTRIES && totalBytes <= LOCAL_MAX_BYTES) break;
    if (keep.has(e.id)) continue;
    log(`evicting ${e.id} (${e.bytes} bytes) to stay under the bridge caps`);
    void releaseLocal(e.id);
  }
}

/** The table with a name of its own for every column: rows, statistics and CSV name a column by its name alone. */
function withOwnNames(table: any): { table: any; renamed: string[] } {
  const fields = table.schema.fields;
  const used = new Set<string>(fields.map((f: any) => f.name));
  if (used.size === fields.length) return { table, renamed: [] };
  const seen = new Set<string>(), renamed: string[] = [];
  const own = fields.map((f: any) => {
    if (!seen.has(f.name)) { seen.add(f.name); return f; }
    let n = 2;
    while (used.has(`${f.name}_${n}`)) n++;
    const name = `${f.name}_${n}`;
    used.add(name);
    renamed.push(name);
    return new arrow.Field(name, f.type, f.nullable, f.metadata);
  });
  const schema = new arrow.Schema(own, table.schema.metadata, table.schema.dictionaries);
  return { table: new arrow.Table(schema, table.batches.map((b: any) => new arrow.RecordBatch(schema, b.data))), renamed };
}

/** `found` is there when the table came with a handle of the server. `keep` has what the same answer names already. */
function storeLocal(targetName: string, found: any, given: any, keep: Set<string>, asJson: string[] = []): LocalEntry {
  const id = `ah_${++counter}`;
  const { table, renamed } = withOwnNames(given);
  const entry: LocalEntry = {
    id, target: targetName, original: found?.handle ?? null, found, table,
    bytes: found?.envelope?.stats?.totalBytes ?? tableBytes(table),
    remoteLive: Boolean(found?.handle),
    expires: found?.envelope ? Date.parse(found.envelope.lease.expiresAt) : null,
    created: Date.now(),
    columns: schemaOf(table), asJson, renamed,
  };
  locals.set(id, entry);
  totalBytes += entry.bytes;
  if (entry.remoteLive) scheduleExtend(entry);
  evictIfNeeded(keep.add(id));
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
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, rewriteArgs(v)]));
  }
  return value;
}

function schemaOf(table: any) {
  return table.schema.fields.map((f: any) => ({ name: f.name, arrowType: String(f.type), nullable: f.nullable }));
}

const jsonBytes = (v: unknown) => Buffer.byteLength(JSON.stringify(v) ?? '');
const isRecord = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v);

/**
 * A table of JSON values from which each of them can be read again. A column is of a plain type when all its values
 * are, and JSON text otherwise: Arrow's own guess at such a column makes null of what does not fit it. A field that a
 * row does not have is null.
 */
function tableOfValues(values: unknown[]): { table: any; asJson: string[] } {
  const rows: Record<string, unknown>[] = values.every(isRecord) ? values : values.map(value => ({ value }));
  const names = new Map<string, string | null>(); // the one type of its values, or null for more than one
  for (const row of rows) {
    for (const [name, v] of Object.entries(row)) {
      const type = typeof v;
      if (v === null) { if (!names.has(name)) names.set(name, ''); continue; }
      const known = names.get(name);
      names.set(name, type !== 'object' && (known === undefined || known === '' || known === type) ? type : null);
    }
  }
  const asJson = [...names].filter(([, type]) => type === null).map(([name]) => name);
  const inJson = new Set(asJson);
  try {
    return { asJson, table: codec.tableFromRows(rows.map(row => Object.fromEntries([...names.keys()].map(name => {
      const v = Object.hasOwn(row, name) ? row[name] : null;
      return [name, v === null ? null : inJson.has(name) ? JSON.stringify(v) : v];
    })))) };
  } catch { // rows without a field, or text that is no Unicode
    return { asJson: ['json'], table: codec.tableFromRows(values.map(v => ({ json: JSON.stringify(v) }))) };
  }
}

/** The columns of a table for an answer: as many as fit in `most` bytes, and how many there are. */
function columnsShown(entry: LocalEntry, most: number) {
  let used = 0, n = 0;
  while (n < entry.columns.length && (used += jsonBytes(entry.columns[n]) + 1) <= most) n++;
  return { columnCount: entry.columns.length, columns: entry.columns.slice(0, n), ...(n < entry.columns.length && { columnsLeftOut: entry.columns.length - n }) };
}

// How much of a target's own text goes on beside the bridge's summary. A target says there what its result does
// not show: that a source was cut, that a type was guessed.
const SAID_MAX_CHARS = 2000;
// What a server writes of the table that its handle is for, which the bridge writes too.
const OF_THE_HANDLE = new Set(['rows', 'handleId', 'rowCount', 'byteSize', 'columns', 'expiresAt']);
const short = (s: string, most: number) => (s.length > most ? s.slice(0, most - 3) + '...' : s);

/** What the model is told of one table. */
function describe(entry: LocalEntry): string {
  let preview = '';
  try {
    preview = JSON.stringify(codec.rowsFromTable(entry.table.slice(0, 3)), (_k: string, v: any) =>
      Array.isArray(v) && v.length > 8 && typeof v[0] !== 'object' ? `[${v.length} items]`
        : typeof v === 'string' && v.length > 40 ? `${v.slice(0, 37)}...` : v,
    ).slice(0, 800);
  } catch { preview = '(preview unavailable)'; }
  return [
    `${entry.table.numRows} rows x ${entry.table.numCols} columns (~${(entry.bytes / 1e6).toFixed(2)} MB) held by the bridge as ${entry.id}. The rows are not in this message, also where the target's text above points to them: ask arrow_head or arrow_slice.`,
    `Schema: [${short(entry.columns.map(f => `${f.name}: ${f.arrowType}`).join(', '), 600)}]`,
    entry.asJson.length && `JSON text, cell by cell, because their values are not of one plain type: ${short(entry.asJson.join(', '), 600)}`,
    entry.renamed.length && `Renamed, because another column has the same name: ${short(entry.renamed.join(', '), 600)}`,
    `First rows: ${preview}`,
    entry.remoteLive
      ? `Pass ${entry.id} to arrow_* tools, or to any ${entry.target} tool that accepts a handle (it is rewritten to ${entry.original} automatically).`
      : `Local-only handle (the server sent rows inline). Use arrow_* tools or arrow_export; server tools cannot consume it.`,
  ].filter(Boolean).join('\n');
}

/**
 * The answer for a result of a target. Nothing of the result is lost: a table that came with a handle, and each value
 * that is too large for the context, is held under a local handle that the answer names, and the rest stays in it.
 * A result with nothing large goes on as it is.
 */
function answer(targetName: string, found: any, fetched: any, result: any) {
  const texts: string[] = (result.content ?? []).filter((c: any) => typeof c?.text === 'string').map((c: any) => c.text);
  let said = texts.join('\n');
  let given: unknown = result.structuredContent;
  // Some servers send their rows as JSON in the text, and nothing beside it.
  let fromText: unknown;
  if (texts.length === 1 && /^\s*[[{]/.test(said)) { try { fromText = JSON.parse(said); } catch { /* a text */ } }
  if (given === undefined && fromText !== undefined && typeof fromText === 'object') {
    given = Array.isArray(fromText) ? { rows: fromText } : fromText;
    said = '';
  }
  const values = Object.entries(isRecord(given) ? given : {}).filter(([k]) => !fetched || !OF_THE_HANDLE.has(k));
  const manyRows = (v: unknown) => Array.isArray(v) && v.length > INLINE_HANDLE_ROWS && v.every(isRecord);
  if (!fetched && !values.some(([, v]) => manyRows(v)) && jsonBytes(given ?? {}) <= INLINE_HANDLE_BYTES) return result;

  const keep = new Set<string>();
  const held: { key: string; entry: LocalEntry }[] = [];
  const hold = (key: string, v: unknown) => {
    const { table, asJson } = tableOfValues(Array.isArray(v) ? v : [v]);
    held.push({ key, entry: storeLocal(targetName, null, table, keep, asJson) });
  };
  if (fetched) held.push({ key: 'rows', entry: storeLocal(targetName, found, fetched, keep) });
  // Without a prototype, a field named __proto__ is a field like any other. The SDK takes it out of an answer all the
  // same, so it is among the values that are held.
  const kept: Record<string, unknown> = Object.create(null), others: Record<string, unknown> = Object.create(null);
  let used = 0;
  for (const [k, v] of values) {
    const size = jsonBytes(v);
    if (k === '__proto__') others[k] = v;
    else if ((manyRows(v) || size > VALUE_MAX_BYTES) && held.length < 16) hold(k, v);
    else if (!manyRows(v) && (used += size + k.length) <= INLINE_HANDLE_BYTES) kept[k] = v;
    else others[k] = v;
  }
  if (Object.keys(others).length) hold('otherValues', others);
  if (said.length > SAID_MAX_CHARS) {
    // Many servers send the structured content once more as the text, and that is held already.
    if (fromText === undefined || ![given, ...Object.values(isRecord(given) ? given : {})].some(v => isDeepStrictEqual(v, fromText))) hold('text', said);
    said = `${said.slice(0, SAID_MAX_CHARS)}\n[The target's text went on: ${said.length} characters, of which the first ${SAID_MAX_CHARS} are above.]`;
  }
  if (!held.length) return result;

  // The one that the answer is about: what came with a handle, or what has the most rows.
  const first = fetched ? held[0] : held.reduce((a, b) => (b.entry.table.numRows > a.entry.table.numRows ? b : a));
  const beside = held.filter(h => h !== first);
  const { entry } = first;
  const own: Record<string, unknown> = {
    localHandle: entry.id, target: entry.target, handleId: entry.original ?? undefined, remoteLive: entry.remoteLive,
    rowCount: entry.table.numRows, byteSize: entry.bytes, ...columnsShown(entry, 4096),
    ...(entry.asJson.length && { asJson: entry.asJson.slice(0, 50) }),
    expiresAt: entry.expires ? new Date(entry.expires).toISOString() : undefined,
    ...(beside.length && { alsoHeld: Object.fromEntries(beside.map(h => [h.key, { localHandle: h.entry.id, rowCount: h.entry.table.numRows, byteSize: h.entry.bytes }])) }),
  };
  let both = Object.entries(kept).filter(([k]) => Object.hasOwn(own, k));
  if (both.length) both = Object.entries(kept).filter(([k]) => Object.hasOwn(own, k) || k === 'fromTarget'); // its own goes in there too
  for (const [k] of both) delete kept[k];
  const text = [
    said, describe(entry),
    ...beside.map(h => `"${h.key}" of the result is held too, as ${h.entry.id}: ${h.entry.table.numRows} row${h.entry.table.numRows === 1 ? '' : 's'}, [${short(h.entry.columns.map(f => `${f.name}: ${f.arrowType}`).join(', '), 200)}]`),
  ].filter(Boolean).join('\n');
  return {
    content: [{ type: 'text', text }, ...(result.content ?? []).filter((c: any) => c?.type !== 'text')],
    structuredContent: { ...kept, ...own, ...(both.length && { fromTarget: Object.fromEntries(both) }) },
    ...(result.isError && { isError: true }),
  };
}

// A key that no result has: the bridge makes its tables itself, from `structuredContent` as it came.
const NO_KEY = '\0arrow-bridge';

async function forward(targetName: string, toolName: string, args: any, signal?: AbortSignal) {
  const t = targets.get(targetName);
  if (!t) return errResult(`unknown target: ${targetName}`);
  if (t.error) return errResult(`target ${targetName} is unavailable: ${t.error}`);
  const found = await dataClient.callTool(t.client, { name: toolName, arguments: rewriteArgs(args ?? {}) }, { key: NO_KEY }, { signal });
  const result: any = { ...found.result };
  if (result._meta) {
    const m = { ...result._meta };
    delete m[EXT];
    delete m[dp.INPUTS_META];
    result._meta = Object.keys(m).length ? m : undefined;
  }
  let table: any = null;
  if (found.handle) {
    try { table = await found.table(); } catch (e) { log(`out-of-band fetch failed for ${targetName}__${toolName}:`, e); }
    // A server handle the bridge could not fetch must not dangle in the result: arrow_* tools cannot service a raw
    // hdl_ id. Why it failed can name a socket or a region, so that is in the log and not in the answer.
    if (!table) {
      try { await dataClient.release(t.client, found.handle); } catch { /* best effort */ }
      // Small results can have their rows in the message as well.
      if (!Array.isArray(result.structuredContent?.rows)) {
        return errResult(`${targetName}__${toolName}: the server returned a handle, and the bridge could not fetch its table. The tool has run. No rows are available; the log of the bridge says why.`);
      }
    }
  }
  return answer(targetName, found, table, result);
}

/**
 * Items `from` to `to` of a list as an answer of at most ANSWER_MAX_BYTES, as many of them as fit. They stand in the
 * answer twice, as text and as structured content, and both are counted, with what JSON adds to a text inside a text.
 * `make` gives the items from a place on. They are made in growing steps, so that 500 are not made to send one.
 */
function bounded(rest: Record<string, unknown>, key: string, from: number, to: number, make: (at: number, count: number) => unknown[], tooLarge: string) {
  const build = (items: unknown[], more: Record<string, unknown>) => {
    const value = { ...rest, returned: items.length, ...more, [key]: items };
    return { content: [{ type: 'text', text: JSON.stringify(value) }], structuredContent: value };
  };
  const asked = Math.max(0, to - from);
  // The frame of the message, and the longest that the notes about a cut can be.
  const fixed = jsonBytes({ jsonrpc: '2.0', id: Number.MAX_SAFE_INTEGER, result: build([], { truncated: true, nextOffset: Number.MAX_SAFE_INTEGER, returned: Number.MAX_SAFE_INTEGER }) }) + 64;
  const items: unknown[] = [];
  let used = fixed, full = false, first = 0;
  for (let step = 8; items.length < asked && !full; step *= 2) {
    for (const item of make(from + items.length, Math.min(step, asked - items.length))) {
      const compact = JSON.stringify(item);
      const cost = Buffer.byteLength(compact) + jsonBytes(compact);
      if (!items.length) first = cost;
      if (used + cost > ANSWER_MAX_BYTES) { full = true; break; }
      items.push(item);
      used += cost;
    }
  }
  if (!items.length && asked > 0) {
    return errResult(`${tooLarge.replace('{}', String(fixed + first))}, more than the ${ANSWER_MAX_BYTES} bytes that one answer may have (ARROW_ANSWER_MAX_BYTES). Ask arrow_slice for fewer columns, or write the table to a file with arrow_export.`);
  }
  return build(items, items.length < asked ? { truncated: true, nextOffset: from + items.length } : {});
}

const rowsAnswer = (e: LocalEntry, table: any, from: number, to: number, rest: Record<string, unknown>) =>
  bounded({ localHandle: e.id, ...rest }, 'rows', from, Math.min(to, table.numRows),
    (at, count) => codec.rowsFromTable(table.slice(at, at + count)),
    `one row of ${table.numCols === e.table.numCols ? 'this table' : 'these columns'} makes an answer of {} bytes`);

/** The statistics of one column. What they leave out is in them: nulls, NaN, the unit of a time. */
function columnStats(table: any, at: number) {
  const field = table.schema.fields[at], col = table.getChildAt(at);
  const { DataType } = arrow;
  // A dictionary has the type of its values: numbers behind one are numbers. Its values can be null as well.
  const type = DataType.isDictionary(field.type) ? field.type.dictionary : field.type;
  let nulls = col.nullCount; // a cached, offset-aware popcount of the validity bitmap
  // Of a union it adds up the nulls of all children, also those in places that no row means.
  if (DataType.isUnion(type) || col.data.some((d: any) => d.dictionary?.nullCount > 0)) {
    nulls = 0;
    for (let i = 0; i < col.length; i++) if (col.get(i) === null) nulls++;
  }
  const head = { column: field.name, count: col.length, nulls };
  if (NON_NUMERIC_IDS.has(type.typeId)) return { ...head, numeric: 0 };
  // What a double holds exactly is a number in the answer, and the rest is text, as arrow_head writes it.
  const plain = (v: number | bigint) => (typeof v === 'number' ? (Number.isFinite(v) ? v : String(v))
    : v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : v.toString());

  if (DataType.isTimestamp(type) || DataType.isDate(type) || DataType.isDecimal(type)) {
    // These are read as arrow_head reads them: whole milliseconds, and the text of a decimal, here without its point.
    const scale = DataType.isDecimal(type) ? Math.max(0, type.scale) : 0;
    const one = table.selectAt([at]);
    let n = 0, least = 0n, most = 0n, total = 0n;
    for (let from = 0; from < col.length; from += 5000) {
      for (const row of codec.rowsFromTable(one.slice(from, from + 5000))) {
        const cell = row[field.name];
        if (cell === null) continue;
        const v = BigInt(String(cell).replace('.', ''));
        if (!n || v < least) least = v;
        if (!n || v > most) most = v;
        total += v;
        n++;
      }
    }
    if (!DataType.isDecimal(type)) return { ...head, numeric: n, unit: 'milliseconds since 1970-01-01', ...(n && { min: plain(least), max: plain(most) }) };
    const text = (v: bigint) => {
      const digits = (v < 0n ? -v : v).toString().padStart(scale + 1, '0');
      return (v < 0n ? '-' : '') + (scale ? `${digits.slice(0, -scale)}.${digits.slice(-scale)}` : digits);
    };
    return { ...head, numeric: n, ...(n && { min: text(least), max: text(most), sum: text(total), mean: Number(text(total)) / n }) };
  }

  // Whole numbers of 64 bits are added up as they are: as a double, 9007199254740993 would be 9007199254740992. A
  // union can have both kinds, and JavaScript compares the two exactly.
  let n = 0, nan = 0, doubles = 0, sum = 0, total = 0n;
  let least: number | bigint = 0, most: number | bigint = 0;
  const union = DataType.isUnion(type);
  for (let i = 0; i < col.length; i++) {
    const v = col.get(i);
    if (typeof v === 'number') {
      if (Number.isNaN(v)) { nan++; continue; }
      // In a union, a whole number is added to the whole numbers, so that it does not make a double of their sum.
      if (union && Number.isInteger(v)) total += BigInt(v);
      else { sum += v; doubles++; }
    } else if (typeof v === 'bigint') {
      total += v;
    } else {
      continue;
    }
    if (!n || v < least) least = v;
    if (!n || v > most) most = v;
    n++;
  }
  const all = doubles ? sum + Number(total) : total;
  return {
    ...head, numeric: n, ...(nan && { nan }),
    ...((DataType.isTime(type) || DataType.isDuration(type)) && { unit: String(type) }),
    ...(n && { min: plain(least), max: plain(most), sum: plain(all), mean: plain(Number(all) / n) }),
  };
}

/** Where arrow_export may write `path`: inside EXPORT_DIR, also after every link on the way is followed. */
function exportTarget(path: string): string {
  const inside = (p: string, root: string) => p.startsWith(root.endsWith(sep) ? root : root + sep);
  const why = `arrow_export writes only inside ${EXPORT_DIR} (ARROW_EXPORT_DIR); a path that is not absolute is read from there`;
  const target = resolve(EXPORT_DIR, path);
  if (!inside(target, EXPORT_DIR)) throw new Error(`${path} is outside of it: ${why}`);
  mkdirSync(EXPORT_DIR, { recursive: true });
  const root = realpathSync(EXPORT_DIR);
  // The nearest directory that is there already says where the new ones would be made.
  let there = dirname(target);
  while (!existsSync(there)) there = dirname(there);
  if (realpathSync(there) !== root && !inside(realpathSync(there), root)) throw new Error(`${path} leads out of it through a link: ${why}`);
  mkdirSync(dirname(target), { recursive: true });
  return target;
}

/** Writes all of it. One write may take only a part, and says so only by the number that it returns. */
function writeAll(fd: number, data: string | Uint8Array): number {
  const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
  for (let at = 0; at < bytes.length;) {
    const written = writeSync(fd, bytes, at, bytes.length - at);
    if (!written) throw new Error('the file takes no more');
    at += written;
  }
  return bytes.length;
}

/**
 * Makes a file whole or not at all. It is written beside its place under a name of its own, and takes its place when
 * it is done: an export that fails leaves the file that was there, and no part of a new one.
 */
function writeWhole(path: string, overwrite: boolean, write: (fd: number) => number): number {
  const there = () => { try { return lstatSync(path); } catch { return null; } };
  const taken = () => new Error('it is there already. It is kept: give another path, or overwrite: true to replace it');
  const before = there();
  if (before && !overwrite) throw taken();
  if (before && !before.isFile()) throw new Error('it is there already and is no plain file, and none is written through a link');
  const part = join(dirname(path), `.${basename(path).slice(0, 100)}.${randomBytes(6).toString('hex')}.part`);
  const fd = openSync(part, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o644);
  try {
    let bytes: number;
    try { bytes = write(fd); } finally { closeSync(fd); }
    if (overwrite) { renameSync(part, path); return bytes; }
    // A link is made only where nothing is, also when something came there meanwhile. Some file systems have none.
    try { linkSync(part, path); } catch (e: any) {
      if (e?.code === 'EEXIST') throw taken();
      try { copyFileSync(part, path, constants.COPYFILE_EXCL); } catch (c: any) {
        if (c?.code === 'EEXIST') throw taken();
        try { unlinkSync(path); } catch { /* it was not made */ }
        throw c;
      }
    }
    return bytes;
  } finally {
    try { unlinkSync(part); } catch { /* it has its place */ }
  }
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
  transports.push(transport);
  // What the target writes there is read, or the pipe fills and a target that waits to write its log answers no
  // more. It goes on to the bridge's own error output, a line at a time, under the target's name.
  let rest = '';
  transport.stderr?.on('data', (chunk: Buffer) => {
    const lines = (rest + chunk.toString('utf8')).split('\n');
    rest = lines.pop() ?? '';
    if (rest.length > 8192) { lines.push(rest); rest = ''; }
    for (const line of lines) if (line.trim()) log(`${spec.name}: ${line.length > 2000 ? line.slice(0, 2000) + ' ...' : line}`);
  });
  const client = new Client({ name: 'qwen-arrow-bridge', version: '0.1.0' }, { extensions: [dataClient] });
  let listed: any;
  try {
    await client.connect(transport);
    listed = await client.listTools();
  } catch (e) { // it may have started all the same
    await client.close().catch(() => {});
    throw e;
  }
  const t: Target = { spec, client, tools: listed.tools ?? [] };
  targets.set(spec.name, t);
  client.onclose = () => {
    if (shuttingDown) return;
    t.error = 'its connection was closed, so it has ended or was stopped';
    for (const e of locals.values()) if (e.target === spec.name) { e.remoteLive = false; if (e.timer) clearTimeout(e.timer); }
    log(`target ${spec.name}: ${t.error}`);
  };
  for (const tool of t.tools) {
    server.registerTool(
      `${spec.name}__${tool.name}`,
      {
        description: `[${spec.name}] ${tool.description ?? ''} (data-plane bridge: large results become local handles)`.trim(),
        inputSchema: fromJsonSchema(tool.inputSchema ?? { type: 'object' }),
      },
      async (args: any, ctx: any) => {
        try { return await forward(spec.name, tool.name, args, ctx?.mcpReq?.signal); }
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
}, async () => okJson({ targets: [...targets.values()].map(t => ({
  // Not how it is started: a command line can have a password in it.
  name: t.spec.name,
  status: t.error ? `error: ${t.error}` : 'connected',
  tools: t.tools.map((x: any) => `${t.spec.name}__${x.name}`),
})) }));

server.registerTool('arrow_tables', {
  description: 'List the tables the bridge holds: local handle, target, rows, bytes, schema, lease state. Go on from nextOffset when truncated is set.',
  inputSchema: z.object({ offset: z.number().int().min(0).optional() }).shape,
}, async ({ offset }: any) => {
  const all = [...locals.values()];
  return bounded({}, 'tables', offset ?? 0, all.length, (at, count) => all.slice(at, at + count).map(e => ({
    localHandle: e.id, target: e.target, rowCount: e.table.numRows, byteSize: e.bytes,
    ...columnsShown(e, 1024), remoteHandle: e.original, remoteLive: e.remoteLive,
    expiresAt: e.expires ? new Date(e.expires).toISOString() : null,
  })), 'one table makes an answer of {} bytes');
});

server.registerTool('arrow_head', {
  description: `First rows of a held table (default 10, max 100, and as many as fit in ${ANSWER_MAX_BYTES} bytes: truncated and nextOffset say when rows were left out).`,
  inputSchema: z.object({ handle: z.string(), n: z.number().int().min(1).max(HEAD_CAP).optional() }).shape,
}, async ({ handle, n }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  return rowsAnswer(e, e.table, 0, n ?? 10, {});
});

server.registerTool('arrow_slice', {
  description: `A window of a held table (default 50 rows, max 500, and as many as fit in ${ANSWER_MAX_BYTES} bytes: go on from nextOffset when truncated is set), optionally only some columns.`,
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
  return rowsAnswer(e, t, off, off + lim, { offset: off, rowCount: t.numRows });
});

server.registerTool('arrow_schema', {
  description: 'Schema of a held table: column names, Arrow types, nullability. Go on from nextOffset when truncated is set.',
  inputSchema: z.object({ handle: z.string(), offset: z.number().int().min(0).optional() }).shape,
}, async ({ handle, offset }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  return bounded({ localHandle: e.id, rowCount: e.table.numRows, columnCount: e.columns.length }, 'columns', offset ?? 0, e.columns.length,
    (at, count) => e.columns.slice(at, at + count), 'one column makes an answer of {} bytes');
});

server.registerTool('arrow_stats', {
  description: 'Per-column stats of a held table: nulls, and for numeric columns min/max/mean/sum, for times min/max. Infinity counts, and NaN is counted apart. Go on from nextOffset, a column, when truncated is set.',
  inputSchema: z.object({ handle: z.string(), column: z.string().optional(), offset: z.number().int().min(0).optional() }).shape,
}, async ({ handle, column, offset }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  const from = column === undefined ? offset ?? 0 : e.columns.findIndex(c => c.name === column);
  if (from < 0) return errResult(`unknown column: ${column}`);
  return bounded({ localHandle: e.id }, 'stats', from, column === undefined ? e.columns.length : from + 1,
    (at, count) => Array.from({ length: count }, (_, i) => columnStats(e.table, at + i)), 'one column makes an answer of {} bytes');
});

server.registerTool('arrow_export', {
  description: `Write a held table to a file: Arrow IPC (default), JSON, or CSV. The rows go to the file, never into the context. The file is made inside ${EXPORT_DIR}: give a path from there. A file that is there already is kept unless overwrite is true.`,
  inputSchema: z.object({
    handle: z.string(), path: z.string(), format: z.enum(['ipc', 'json', 'csv']).optional(), overwrite: z.boolean().optional(),
  }).shape,
}, async ({ handle, path: asked, format, overwrite }: any) => {
  const e = entryOrError(handle); if (e.isError) return e;
  const fmt = format ?? 'ipc';
  try {
    const path = exportTarget(asked);
    const bytes = writeWhole(path, overwrite === true, (fd) => {
      if (fmt === 'ipc') {
        try { return writeAll(fd, arrow.RecordBatchFileWriter.writeAll(e.table).toUint8Array(true)); } catch (err: any) {
          if (err?.code) throw err;
          throw new Error(`this table cannot be an Arrow file (${err?.message ?? err}). format json or csv can hold it`);
        }
      }
      // Windowed: materialize one bounded slice of rows at a time so peak memory
      // stays flat and rowsFromTable's whole-table size guards (50M cells / 256MB
      // text) never trip on a large held table.
      const cell = (v: any) => {
        if (v === null || v === undefined) return '';
        const s = typeof v === 'object' ? JSON.stringify(v) : String(v);
        return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
      };
      const cols = e.columns.map(c => c.name);
      const n = e.table.numRows;
      const WINDOW = 5000;
      let written = writeAll(fd, fmt === 'csv' ? cols.map(cell).join(',') + '\n' : '[');
      for (let s = 0; s < n; s += WINDOW) {
        const rows = codec.rowsFromTable(e.table.slice(s, Math.min(s + WINDOW, n)));
        if (!rows.length) continue;
        written += writeAll(fd, fmt === 'csv'
          ? rows.map((r: any) => cols.map((c: string) => cell(r[c])).join(',')).join('\n') + '\n'
          : (s ? ',' : '') + rows.map((r: any) => JSON.stringify(r)).join(','));
      }
      return fmt === 'csv' ? written : written + writeAll(fd, ']');
    });
    return okJson({ localHandle: e.id, path, format: fmt, rowCount: e.table.numRows, bytesWritten: bytes });
  } catch (err: any) {
    return errResult(`arrow_export wrote nothing to ${asked}: ${err?.message ?? err} (ARROW_EXPORT_DIR is ${EXPORT_DIR}).`);
  }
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
  if (!t) return errResult(`${handle} came from the target ${e.target}, which is not connected`);
  // The server sets the time anew, so a shorter one would end a lease that still has longer.
  const has = e.expires !== null && e.expires >= Date.now() + (seconds ?? 300) * 1000;
  if (has) return okJson({ localHandle: e.id, handleId: e.original, expiresAt: new Date(e.expires!).toISOString(), note: 'The lease is longer than that already, and is left as it is.' });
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
  const within = (ms: number, work: Promise<unknown>) => Promise.race([work, new Promise(r => setTimeout(r, ms))]);
  // The leases first, over connections that are still open, and then the targets themselves: asked by the end of
  // their input, and then told. One that no longer listens does not outlive the bridge.
  await within(1500, Promise.allSettled(ids.map(id => releaseLocal(id))));
  const pids: number[] = transports.map(t => t.pid).filter(Boolean);
  await within(1000, Promise.allSettled(transports.map(t => t.close())));
  const alive = () => pids.filter(pid => { try { process.kill(pid, 0); return true; } catch { return false; } });
  for (const end of ['SIGTERM', 'SIGKILL'] as const) {
    for (const pid of alive()) { try { process.kill(pid, end); } catch { /* it has ended */ } }
    for (let n = 0; n < 15 && alive().length; n++) await new Promise(r => setTimeout(r, 20));
  }
  process.exit(0);
}
process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
process.on('SIGINT', () => { void shutdown('SIGINT'); });
// The client is gone when the input ends: nothing can be asked any more, and a bridge that stayed would keep its
// tables, its leases and its targets for nobody.
process.stdin.on('end', () => { void shutdown('end of input'); });
process.stdin.on('close', () => { void shutdown('end of input'); });
