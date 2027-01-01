/**
 * The out-of-band data plane, for Node. MCP stays the control channel, in ordinary JSON; a tool that produces a
 * large table answers with a short description and a handle, and the bytes wait elsewhere until a client wants them.
 *
 *   server  const plane = new DataPlane();
 *           const server = new McpServer(info, { extensions: [plane] });
 *           server.registerTool('search', {...}, async (args, ctx) => plane.result(ctx, table));
 *
 *   client  const arrow = new DataClient();
 *           const client = new Client(info, { extensions: [arrow] });
 *           const found = await arrow.callTool(client, { name: 'search', arguments: {...} });
 *           found.result          // what the model sees: a summary and a handle
 *           await found.table()   // the rows, fetched out of band
 *
 * This side fetches from Arrow Flight tickets and, on Linux, from POSIX shared memory. It produces POSIX shared
 * memory on Linux. Sealed memfd needs file descriptors over a Unix socket, which Node cannot receive; the Python
 * package has it. The format is specified in docs/data-plane.md.
 */
import { createHash, randomBytes } from 'node:crypto';
import { closeSync, constants, fstatSync, openSync, readFileSync, readSync, unlinkSync, writeFileSync } from 'node:fs';
import { hostname } from 'node:os';
import type { CallToolResult, Client } from '@modelcontextprotocol/client';
import { ProtocolError } from '@modelcontextprotocol/server';
import { RecordBatchFileWriter, tableFromIPC, type Table } from 'apache-arrow';
import * as z from 'zod';
import { rowsFromTable } from './codec';
import { callToolWithColumns, columnsOut, tableIn } from './columns';
import { FlightClient } from './flight';

export const EXT = 'io.github.josaum/arrow';
/** Request `_meta` key under which a host passes another server's envelopes, by handle id. */
export const INPUTS_META = `${EXT}-inputs`;
export const RELEASE = `${EXT}/release`;
export const EXTEND_LEASE = `${EXT}/extendLease`;
const VERSION = '1.0.0';
const DIGEST_WHOLE_BYTES = 1 << 20;
const HANDLE = /^hdl_[0-9A-HJKMNP-TV-Z]{26}$/;
const LOOPBACK = ['127.0.0.1', 'localhost', '::1'];
const SHM_DIR = '/dev/shm'; // on Linux a POSIX shared memory object is a file here

export type TransportKind = 'shm-memfd' | 'shm-posix' | 'flight-uds' | 'flight-grpc';
export type Envelope = {
  version: string;
  handleId: string;
  format: { ipcFraming: 'file' | 'stream'; metadataVersion: 'V5'; compression: 'none' | 'zstd' | 'lz4_frame'; schemaIpcBase64?: string };
  stats?: { numRows?: number; numBatches?: number; totalBytes?: number };
  lease: { issuedAt: string; expiresAt: string; releasePolicy: 'explicit_or_ttl' | 'consume_once' };
  integrity?: { algorithm: 'sha256'; footerDigestHex: string };
  transport:
    | { kind: 'shm-memfd'; udsAncillaryPath: string; transferToken: string; offsetBytes: number; lengthBytes: number; seals: string[] }
    | { kind: 'shm-posix'; shmName: string; offsetBytes: number; lengthBytes: number; modeOctal?: '0600'; unlinkOnAck: boolean }
    | { kind: 'flight'; ordered: boolean; endpoints: { ticketBase64: string; locations: string[]; expirationTime?: string }[]; descriptor?: unknown };
};
type Offer = { version: string; transports: TransportKind[]; compression: string[]; inlineThresholdBytes: number; hostId?: string };
type Ctx = { mcpReq: { id: string | number; _meta?: any } };

const linux = process.platform === 'linux';
const iso = (ms: number) => new Date(ms).toISOString();

/** `hdl_` and a ULID: sortable by time, with 80 random bits, so it cannot be guessed. */
export function newHandleId(): string {
  const alphabet = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
  let value = (BigInt(Date.now()) << 80n) | BigInt(`0x${randomBytes(10).toString('hex')}`);
  let out = '';
  for (let i = 0; i < 26; i++, value >>= 5n) out = alphabet[Number(value & 31n)] + out;
  return `hdl_${out}`;
}

/** Identifies this machine, boot and user, the same way the Python package does. */
export function hostId(): string {
  let boot = '';
  try { boot = readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim(); } catch { /* not Linux */ }
  return createHash('sha256').update(`${hostname()}|${boot}|${process.getuid?.() ?? ''}`).digest('hex').slice(0, 16);
}

/** SHA-256 of an Arrow IPC file: all of it up to 1 MiB, otherwise its footer (which lists every block). */
export function fileDigest(bytes: Uint8Array): string {
  let part = bytes;
  if (bytes.length > DIGEST_WHOLE_BYTES) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const footer = view.getInt32(bytes.length - 10, true);
    if (Buffer.from(bytes.subarray(bytes.length - 6)).toString('latin1') !== 'ARROW1' || footer <= 0 || footer + 10 > bytes.length) {
      throw new Error('Not an Arrow IPC file');
    }
    part = bytes.subarray(bytes.length - footer - 10);
  }
  return createHash('sha256').update(part).digest('hex');
}

/** Checks an envelope received from another program. Throws unless it is well formed. */
export function checkEnvelope(value: unknown): Envelope {
  const bad = (what: string): never => { throw new Error(`Arrow envelope: ${what}`); };
  const object = (v: unknown, what: string): Record<string, any> => (v && typeof v === 'object' && !Array.isArray(v) ? v as any : bad(`${what} is missing`));
  const e = object(value, 'the envelope');
  if (typeof e.version !== 'string' || e.version.split('.')[0] !== '1') bad('this version is not supported');
  if (typeof e.handleId !== 'string' || !HANDLE.test(e.handleId)) bad('handleId is malformed');
  const format = object(e.format, 'format');
  if (!['file', 'stream'].includes(format.ipcFraming) || !['none', 'zstd', 'lz4_frame'].includes(format.compression)) bad('format is not supported');
  if (typeof object(e.lease, 'lease').expiresAt !== 'string') bad('lease.expiresAt is missing');
  if (e.integrity !== undefined && (object(e.integrity, 'integrity').algorithm !== 'sha256' || !/^[0-9a-f]{64}$/.test(e.integrity.footerDigestHex))) bad('integrity is malformed');
  const where = object(e.transport, 'transport');
  if (where.kind === 'shm-memfd' || where.kind === 'shm-posix') {
    const whole = (n: unknown) => Number.isSafeInteger(n) && (n as number) >= 0;
    if (!whole(where.offsetBytes) || where.offsetBytes % 64 || !whole(where.lengthBytes) || where.lengthBytes < 1 || format.ipcFraming !== 'file') {
      bad('shared memory needs file framing, a length, and an offset that is a multiple of 64');
    }
    if (where.kind === 'shm-posix' && (typeof where.shmName !== 'string' || !/^\/[A-Za-z0-9_.-]{1,250}$/.test(where.shmName) || ['/.', '/..'].includes(where.shmName))) bad('transport.shmName is malformed');
    if (where.kind === 'shm-memfd' && (typeof where.udsAncillaryPath !== 'string' || !/^[0-9a-f]{32}$/.test(where.transferToken))) bad('transport is malformed');
  } else if (where.kind === 'flight') {
    if (!Array.isArray(where.endpoints) || !where.endpoints.length) bad('transport.endpoints is empty');
    for (const endpoint of where.endpoints) {
      if (typeof endpoint?.ticketBase64 !== 'string' || !Array.isArray(endpoint.locations) || !endpoint.locations.length || !endpoint.locations.every((l: unknown) => typeof l === 'string')) bad('transport.endpoints is malformed');
    }
  } else bad(`unknown transport ${String(where.kind)}`);
  return e as Envelope;
}

export type FetchPolicy = {
  /** Most bytes one fetch may read. */
  maxBytes?: number;
  /** Hosts a Flight ticket may send this program to. `*` allows any. Unix sockets are always allowed. */
  flightHosts?: readonly string[];
};

/** Turns an envelope into a table, after checking it. Node always reads shared memory into its own buffer. */
export async function fetchTable(value: unknown, policy: FetchPolicy = {}): Promise<Table> {
  const envelope = checkEnvelope(value);
  const where = envelope.transport;
  const maxBytes = policy.maxBytes ?? 1 << 30;
  if (where.kind === 'shm-memfd') throw new Error('Node cannot receive file descriptors; ask for shm-posix or Flight');
  if (where.kind === 'shm-posix') {
    if (!linux) throw new Error('Node reads POSIX shared memory on Linux only');
    if (where.lengthBytes > maxBytes) throw new Error('The shared memory is larger than this program accepts');
    let fd: number;
    try {
      fd = openSync(SHM_DIR + where.shmName, constants.O_RDONLY | constants.O_NOFOLLOW);
    } catch (e) {
      throw new Error(`Could not reach the shared memory: ${(e as Error).message}`);
    }
    const bytes = Buffer.allocUnsafe(where.lengthBytes);
    try {
      const status = fstatSync(fd);
      if (!status.isFile() || status.size < where.offsetBytes + where.lengthBytes) throw new Error('The shared memory is smaller than its descriptor says');
      for (let done = 0; done < bytes.length;) {
        const count = readSync(fd, bytes, done, bytes.length - done, where.offsetBytes + done);
        if (count === 0) throw new Error('The shared memory shrank while it was read');
        done += count;
      }
    } finally {
      closeSync(fd);
    }
    if (envelope.integrity && fileDigest(bytes) !== envelope.integrity.footerDigestHex) throw new Error('The shared memory does not match its digest');
    return tableFromIPC(bytes);
  }
  const allowed = policy.flightHosts ?? LOOPBACK;
  const parts = await Promise.all(where.endpoints.map(async (endpoint) => {
    const location = endpoint.locations.find((l) => {
      const [, scheme, host] = /^(grpc(?:\+tcp|\+tls|\+unix)?):\/\/(\[[^\]]+\]|[^:/]*)/.exec(l) ?? [];
      return scheme === 'grpc+unix' || (scheme !== undefined && (allowed.includes('*') || allowed.includes(host.replace(/^\[|\]$/g, ''))));
    });
    if (!location) throw new Error(`This data is at ${endpoint.locations.join(', ')}, which this program is not allowed to reach`);
    const flight = new FlightClient(location);
    try {
      return await flight.doGet(Buffer.from(endpoint.ticketBase64, 'base64'), maxBytes);
    } catch (e) {
      throw new Error(`Could not fetch from ${location}: ${(e as any).details ?? (e as Error).message}`);
    } finally {
      flight.close();
    }
  }));
  return parts.reduce((all, part) => all.concat(part));
}

// ---------------------------------------------------------------- client

/** A tool call's answer. `handle` is null when the server gave none: the rows are in the message then. */
export type DataResult = {
  result: CallToolResult;
  handle: string | null;
  envelope: Envelope | null;
  /** The rows as a table: fetched from the data plane on first use, or built from the inline rows. */
  table(): Promise<Table | null>;
};

/** Every text in the arguments of a tool: a tool can take handles in a list, or by name in an object. */
function* texts(value: unknown): Generator<string> {
  if (typeof value === 'string') yield value;
  else if (Array.isArray(value) || (value !== null && typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype)) {
    for (const each of Object.values(value)) yield* texts(each);
  }
}

export class DataClient {
  readonly id = EXT;
  readonly offer: Offer;
  private readonly known = new Map<string, { envelope: Envelope; client: WeakRef<Client> }>();

  /** By default Flight tickets may only point to this machine; name the hosts you expect in `flightHosts`, or `*`. */
  constructor(private readonly options: FetchPolicy & { transports?: TransportKind[]; inlineThresholdBytes?: number } = {}) {
    const supported: TransportKind[] = linux ? ['shm-posix', 'flight-uds', 'flight-grpc'] : process.platform === 'win32' ? ['flight-grpc'] : ['flight-uds', 'flight-grpc'];
    const unknown = (options.transports ?? []).filter((t) => !supported.includes(t));
    if (unknown.length) throw new Error(`Not available here: ${unknown.join(', ')}`);
    this.offer = {
      version: VERSION, transports: options.transports ?? supported, compression: ['zstd', 'lz4_frame', 'none'],
      inlineThresholdBytes: options.inlineThresholdBytes ?? 32 * 1024, hostId: hostId(),
    };
  }

  /** Advertises the extension. Pass this object in `new Client(info, { extensions: [arrow] })`. */
  setup(ctx: { capability(settings: Record<string, any>): void }): void {
    ctx.capability({ ...this.offer });
  }

  /**
   * Calls a tool, telling the server what this client can fetch. A handle in the arguments that came from another
   * server, at any depth, is passed along with its descriptor, so the two servers move the data between themselves.
   * `key` is where the result keeps its rows when the server sends them inline.
   */
  async callTool(
    client: Client, params: { name: string; arguments?: Record<string, unknown>; _meta?: Record<string, unknown> },
    { key = 'rows', input }: { key?: string; input?: { key: string; table: Table } } = {}, options?: Parameters<Client['callTool']>[1],
  ): Promise<DataResult> {
    const foreign: Record<string, Envelope> = {};
    for (const value of texts(params.arguments ?? {})) {
      const seen = this.known.get(value);
      if (seen && seen.client.deref() !== client) foreign[value] = seen.envelope;
    }
    const _meta = { ...params._meta, [EXT]: this.offer, ...(Object.keys(foreign).length && { [INPUTS_META]: foreign }) };
    const answer = await callToolWithColumns(client, { ...params, _meta }, { key, input }, options);
    const raw = (answer.result as any)._meta?.[EXT];
    if (raw === undefined) return { result: answer.result, handle: null, envelope: null, table: async () => answer.table };
    const envelope = checkEnvelope(raw);
    if (this.known.size > 4096) for (const old of [...this.known.keys()].slice(0, 1024)) this.known.delete(old);
    this.known.set(envelope.handleId, { envelope, client: new WeakRef(client) });
    let table: Promise<Table | null> | undefined;
    return { result: answer.result, handle: envelope.handleId, envelope, table: () => (table ??= this.fetched(answer.result, envelope, key)) };
  }

  /** The rows of any tool result: fetched when it carries a handle, built from its inline rows otherwise. */
  async table(source: DataResult | CallToolResult | Envelope | string, key = 'rows'): Promise<Table | null> {
    if (typeof source === 'object' && 'table' in source && typeof source.table === 'function') return source.table();
    if (typeof source === 'string') return fetchTable(this.known.get(source)?.envelope, this.options);
    const meta = (source as any)._meta?.[EXT];
    if (meta !== undefined) return this.fetched(source as CallToolResult, meta, key);
    return 'transport' in source ? fetchTable(source, this.options) : tableIn(source as CallToolResult, key);
  }

  /** Tells the server it can free these handles now. Returns how many it freed. */
  async release(client: Client, ...handles: (DataResult | string)[]): Promise<number> {
    const handleIds = handles.map((h) => this.handleOf(h));
    for (const id of handleIds) this.known.delete(id);
    const answer = await client.request({ method: RELEASE, params: { handleIds, reason: 'consumed' } } as any, z.looseObject({ released: z.number() }) as any);
    return (answer as any).released;
  }

  /** Keeps a handle alive for longer. Returns the new expiry. Rejects when it is already gone. */
  async extendLease(client: Client, handle: DataResult | string, seconds?: number): Promise<string> {
    const params = { handleId: this.handleOf(handle), ...(seconds !== undefined && { ttlMs: Math.round(seconds * 1000) }) };
    const answer: any = await client.request({ method: EXTEND_LEASE, params } as any, z.looseObject({ expiresAt: z.string() }) as any);
    const seen = this.known.get(params.handleId);
    if (seen) seen.envelope.lease.expiresAt = answer.expiresAt;
    return answer.expiresAt;
  }

  /**
   * The table behind a result's envelope. A small result can have its rows in the message as well. They are less exact,
   * as JSON has fewer types, but they are there when the handle is gone or out of reach, or when it has a column that
   * Arrow's JavaScript library cannot read.
   */
  private async fetched(result: CallToolResult, envelope: unknown, key: string): Promise<Table | null> {
    try {
      return await fetchTable(envelope, this.options);
    } catch (error) {
      if (!Array.isArray((result.structuredContent as any)?.[key])) throw error;
      return tableIn(result, key);
    }
  }

  private handleOf(source: DataResult | string): string {
    const id = typeof source === 'string' ? source : source.handle;
    if (typeof id !== 'string' || !HANDLE.test(id)) throw new Error('Expected a result with a handle, or a handle id');
    return id;
  }
}

// ---------------------------------------------------------------- server

type Entry = { table: Table; name: string; expires: number };
type ExtensionContext = {
  capability(settings: Record<string, any>): void;
  setRequestHandler(name: string, schemas: { params: any; result?: any }, handler: (params: any, ctx: any) => any): void;
};

export class DataPlane {
  readonly id = EXT;
  private readonly entries = new Map<string, Entry>();
  private readonly timer: NodeJS.Timeout;
  private readonly leaseMs: number;
  private readonly inlineThresholdBytes: number;
  private readonly host = hostId();
  private readonly onExit = () => this.close();

  /** One instance serves a whole process: share it between the servers a factory creates. */
  constructor(private readonly options: FetchPolicy & { inlineThresholdBytes?: number; leaseSeconds?: number } = {}) {
    this.leaseMs = (options.leaseSeconds ?? 120) * 1000;
    this.inlineThresholdBytes = options.inlineThresholdBytes ?? 32 * 1024;
    this.timer = setInterval(() => this.expire(), Math.min(1000, Math.max(20, this.leaseMs / 4)));
    this.timer.unref();
    process.once('exit', this.onExit);
  }

  setup(ctx: ExtensionContext): void {
    ctx.capability({
      version: VERSION, transports: linux ? ['shm-posix'] : [], compression: ['none'], ipcMetadataVersion: 'V5', alignmentBytes: 8,
      inlineThresholdBytes: this.inlineThresholdBytes, defaultLeaseTtlMs: this.leaseMs,
    });
    ctx.setRequestHandler(RELEASE, { params: z.object({ handleIds: z.array(z.string()), reason: z.string().optional() }), result: z.object({ released: z.number() }) },
      ({ handleIds }: { handleIds: string[] }) => ({ released: handleIds.filter((id) => this.release(id)).length }));
    ctx.setRequestHandler(EXTEND_LEASE, { params: z.object({ handleId: z.string(), ttlMs: z.number().optional() }), result: z.object({ handleId: z.string(), expiresAt: z.string() }) },
      ({ handleId, ttlMs }: { handleId: string; ttlMs?: number }) => {
        const entry = this.live(handleId);
        if (!entry) throw new ProtocolError(-32602, 'Unknown or expired Arrow handle', { reason: 'handle_expired', handleId });
        entry.expires = Date.now() + Math.min(Math.max(ttlMs ?? this.leaseMs, 0), this.leaseMs * 10);
        return { handleId, expiresAt: iso(entry.expires) };
      });
  }

  /**
   * A tool result for `table`: a handle when the client can fetch out of band, plain rows otherwise.
   * `key` is where the rows go in structuredContent when they are sent inline.
   */
  result(ctx: Ctx, table: Table, { key = 'rows', text, rest, leaseSeconds }: { key?: string; text?: string; rest?: Record<string, unknown>; leaseSeconds?: number } = {}): CallToolResult {
    const offer = ctx.mcpReq._meta?.[EXT] as Partial<Offer> | undefined;
    const inline = () => columnsOut(ctx, table, { key, content: [{ type: 'text', text: text ?? `${table.numRows} rows` }], rest }) as CallToolResult;
    const reachable = linux && Array.isArray(offer?.transports) && offer.transports.includes('shm-posix') && (offer.hostId === undefined || offer.hostId === this.host);
    if (!reachable || table.numRows === 0) return inline();
    const bytes = RecordBatchFileWriter.writeAll(table).toUint8Array(true);
    if (bytes.length < Math.max(this.inlineThresholdBytes, Number(offer!.inlineThresholdBytes) || 0)) return inline();
    const handleId = newHandleId();
    const name = `/mcpa_${process.pid.toString(16)}_${randomBytes(6).toString('hex')}`;
    try {
      writeFileSync(SHM_DIR + name, bytes, { flag: 'wx', mode: 0o600 });
    } catch { // no room in shared memory (64 MiB by default in containers): send the rows instead
      try { unlinkSync(SHM_DIR + name); } catch { /* nothing was created */ }
      return inline();
    }
    const entry = { table, name, expires: Date.now() + (leaseSeconds === undefined ? this.leaseMs : leaseSeconds * 1000) };
    this.entries.set(handleId, entry);
    const envelope: Envelope = {
      version: VERSION, handleId,
      format: { ipcFraming: 'file', metadataVersion: 'V5', compression: 'none' },
      stats: { numRows: table.numRows, numBatches: table.batches.length, totalBytes: bytes.length },
      lease: { issuedAt: iso(Date.now()), expiresAt: iso(entry.expires), releasePolicy: 'explicit_or_ttl' },
      integrity: { algorithm: 'sha256', footerDigestHex: fileDigest(bytes) },
      transport: { kind: 'shm-posix', shmName: name, offsetBytes: 0, lengthBytes: bytes.length, modeOctal: '0600', unlinkOnAck: true },
    };
    const fields = table.schema.fields.map((f) => `${f.name}: ${f.type}`).join(', ');
    const preview = JSON.stringify(rowsFromTable(table.slice(0, 3)), (_k, v) => (Array.isArray(v) && v.length > 8 && typeof v[0] !== 'object' ? `[${v.length} items]` : typeof v === 'string' && v.length > 40 ? `${v.slice(0, 37)}...` : v)).slice(0, 800);
    const summary = text ?? [
      `${table.numRows.toLocaleString('en-US')} rows in ${table.numCols} columns (${(bytes.length / 1e6).toFixed(1)} MB), held as Arrow handle ${handleId}.`,
      `Schema: [${fields.length > 600 ? `${fields.slice(0, 597)}...` : fields}]`, `First rows: ${preview}`,
      'The rows are not in this message. Pass the handle to a tool that accepts one.',
    ].join('\n');
    return {
      content: [{ type: 'text', text: summary, annotations: { audience: ['assistant'], priority: 0.9 } }],
      structuredContent: {
        ...rest, handleId, rowCount: table.numRows, byteSize: bytes.length, expiresAt: iso(entry.expires),
        columns: table.schema.fields.map((f) => ({ name: f.name, arrowType: String(f.type), nullable: f.nullable })),
      },
      _meta: { [EXT]: envelope },
    } as CallToolResult;
  }

  /**
   * The table behind a handle a tool was given. A handle this server issued costs nothing: the table is already
   * here. One issued by another server is fetched from that server, when the host passed its descriptor along.
   */
  async table(ctx: Ctx, handle: string): Promise<Table> {
    const entry = typeof handle === 'string' ? this.live(handle) : undefined;
    if (entry) return entry.table;
    const envelope = ctx.mcpReq._meta?.[INPUTS_META]?.[handle];
    if (envelope === undefined) throw new Error(`Unknown or expired Arrow handle: ${String(handle).slice(0, 40)}`);
    return fetchTable(envelope, this.options);
  }

  /** Frees a handle now. Returns false when it was already gone. */
  release(handle: string): boolean {
    const entry = this.entries.get(handle);
    if (!entry) return false;
    this.entries.delete(handle);
    try { unlinkSync(SHM_DIR + entry.name); } catch { /* already gone */ }
    return true;
  }

  handles(): string[] {
    this.expire();
    return [...this.entries.keys()];
  }

  /** Frees every handle. Called by itself when the process exits normally. */
  close(): void {
    clearInterval(this.timer);
    process.off('exit', this.onExit);
    for (const handle of [...this.entries.keys()]) this.release(handle);
  }

  private live(handle: string): Entry | undefined {
    const entry = this.entries.get(handle);
    if (entry && entry.expires <= Date.now()) {
      this.release(handle);
      return undefined;
    }
    return entry;
  }

  private expire(): void {
    const now = Date.now();
    for (const [handle, entry] of this.entries) if (entry.expires <= now) this.release(handle);
  }
}
