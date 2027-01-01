/**
 * MCP-over-Arrow codec.
 *
 * One JSON-RPC message = one complete Arrow IPC stream (Schema, optional
 * DictionaryBatches, one RecordBatch, end-of-stream). Two layouts:
 *
 *  control  A one-row batch: kind, id, method, body. `body` is JSON text.
 *  table    A message with rows in it: a result's structuredContent, or a tool
 *           call's arguments. The rows are native Arrow columns, and the rest of
 *           the message travels in the schema's custom metadata.
 *
 * This is an experimental mapping. MCP itself specifies JSON-RPC text on the wire.
 */
import {
  Bool, DataType, DateUnit, Dictionary, Field, Float64, Int32, IntervalUnit, RecordBatchStreamWriter, TimeUnit,
  Schema, Struct, Table, UnionMode, Utf8, Utf8View, Vector, makeData, RecordBatch, tableFromIPC, vectorFromArray,
} from 'apache-arrow';
import { CompressedStreamWriter, type Compression } from './compression';

export type JsonRpc = {
  jsonrpc: '2.0';
  id?: string | number | null;
  method?: string;
  params?: any;
  result?: any;
  error?: { code: number; message: string; data?: unknown };
};
export type EncodeOptions = { compression?: Compression };
export type Layout = 'control' | 'table';
export type Kind = 'request' | 'notification' | 'result' | 'error';
export type Encoded = { bytes: Uint8Array; layout: Layout; rows: number };

export const META_ENVELOPE = 'mcp.envelope';
export const META_ROWS_KEY = 'mcp.rows_key';
export const META_LAYOUT = 'mcp.layout';
export const META_ROWS_IN = 'mcp.rows_in';

/** Where a message keeps its rows. `key` is null when structuredContent is itself the array. */
export type RowsAt = { in: 'result' | 'arguments'; key: string | null };

export function kindOf(m: JsonRpc): Kind {
  if ('method' in m) return 'id' in m ? 'request' : 'notification';
  return 'error' in m ? 'error' : 'result';
}

type Row = Record<string, unknown>;
type ColumnPlan = { name: string; type: DataType; values: unknown[] };

const isRecord = (v: unknown): v is Row => typeof v === 'object' && v !== null && !Array.isArray(v);
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;

/**
 * Column types for a set of rows, or null when they cannot be columnised
 * without losing anything (nested values, uneven keys, mixed types).
 */
export function planColumns(rows: unknown[]): ColumnPlan[] | null {
  if (rows.length === 0 || !isRecord(rows[0])) return null;
  const names = Object.keys(rows[0]);
  if (names.length === 0 || names.some((n) => n === '__proto__' || LONE_SURROGATE.test(n))) return null;
  for (const r of rows) {
    if (!isRecord(r) || Object.keys(r).length !== names.length) return null;
    for (const n of names) if (!Object.hasOwn(r, n)) return null;
  }
  const plans: ColumnPlan[] = [];
  for (const name of names) {
    const values = rows.map((r) => (r as Row)[name]);
    let kind: string | null = null;
    let int32 = true;
    for (const v of values) {
      if (v === null) continue;
      const t = typeof v;
      if (t !== 'string' && t !== 'number' && t !== 'boolean') return null;
      if (kind !== null && kind !== t) return null;
      kind = t;
      if (t === 'number') {
        if (!Number.isFinite(v)) return null;
        if (((v as number) | 0) !== v) int32 = false;
      } else if (t === 'string' && LONE_SURROGATE.test(v as string)) return null;
    }
    let type: DataType;
    if (kind === 'number') type = int32 ? new Int32() : new Float64();
    else if (kind === 'boolean') type = new Bool();
    else {
      const distinct = new Set(values.filter((v) => v !== null)).size;
      // Dictionary-encode repetitive text; string views otherwise.
      type = rows.length >= 16 && distinct > 0 && distinct <= rows.length / 4
        ? new Dictionary(new Utf8(), new Int32(), plans.length)
        : new Utf8View();
    }
    plans.push({ name, type, values });
  }
  return plans;
}

/** The largest columnisable array in structuredContent: itself, or a direct property. */
function findRows(m: JsonRpc): { key: string | null; plans: ColumnPlan[]; rows: unknown[] } | null {
  const sc = m.result?.structuredContent;
  const candidates: [string | null, unknown[]][] = Array.isArray(sc)
    ? [[null, sc]]
    : isRecord(sc)
      ? Object.entries(sc).filter((e): e is [string, unknown[]] => Array.isArray(e[1]))
      : [];
  candidates.sort((a, b) => b[1].length - a[1].length);
  for (const [key, rows] of candidates) {
    const plans = planColumns(rows);
    if (plans) return { key, plans, rows };
  }
  return null;
}

function buildTable(plans: ColumnPlan[], rowCount: number): Table {
  const vectors = plans.map((p) => vectorFromArray(p.values as any[], p.type as any));
  const fields = plans.map((p, i) => new Field(p.name, vectors[i].type, p.values.includes(null)));
  const schema = new Schema(fields);
  const data = makeData({
    type: new Struct(fields) as any,
    length: rowCount,
    nullCount: 0,
    children: vectors.map((v) => v.data[0]),
  } as any);
  return new Table(schema, [new RecordBatch(schema, data as any)]);
}

/** Builds a table from rows, or throws when they are not flat and uniform. */
export function tableFromRows(rows: unknown[]): Table {
  const plans = planColumns(rows);
  if (!plans) throw new Error(rows.length ? 'These rows are not flat and uniform, so they cannot become columns' : 'There are no rows to take column types from');
  return buildTable(plans, rows.length);
}

function writeStream(source: Table, own: Map<string, string>, compression?: Compression): Uint8Array {
  // Our keys go last, so a table that was itself received this way cannot override them.
  const schema = new Schema(source.schema.fields, new Map([...cleanMetadata(source), ...own]), source.schema.dictionaries);
  const table = new Table(schema, source.batches.map((b) => new RecordBatch(schema, b.data)));
  const writer = compression ? new CompressedStreamWriter(compression) : new RecordBatchStreamWriter();
  writer.write(table);
  writer.finish();
  return writer.toUint8Array(true);
}

/** Compression applies to tables only; control messages are too small to gain from it. */
export function encodeMessage(message: JsonRpc, options: EncodeOptions = {}): Encoded {
  const found = findRows(message);
  if (found) {
    const { key, plans, rows } = found;
    const structuredContent = key === null ? null : { ...message.result.structuredContent, [key]: null };
    const envelope = { ...message, result: { ...message.result, structuredContent } };
    const metadata = new Map([[META_LAYOUT, 'table'], [META_ENVELOPE, JSON.stringify(envelope)]]);
    if (key !== null) metadata.set(META_ROWS_KEY, key);
    return { bytes: writeStream(buildTable(plans, rows.length), metadata, options.compression), layout: 'table', rows: rows.length };
  }
  const { jsonrpc: _version, id, method, ...body } = message;
  const column = (name: string, value: string | null): ColumnPlan => ({ name, type: new Utf8View(), values: [value] });
  const plans = [
    column('kind', kindOf(message)),
    column('id', id === undefined ? null : JSON.stringify(id)), // JSON keeps 1 and "1" distinct
    column('method', method === undefined ? null : JSON.stringify(method)),
    column('body', JSON.stringify(body)),
  ];
  return { bytes: writeStream(buildTable(plans, 1), new Map([[META_LAYOUT, 'control']])), layout: 'control', rows: 1 };
}

const cleanMetadata = (t: Table) => [...t.schema.metadata].filter(([k]) => !k.startsWith('mcp.'));

/** Encodes a message whose rows are already an Arrow table. The rows in `message` itself are ignored. */
export function encodeWithTable(message: JsonRpc, table: Table, at: RowsAt, options: EncodeOptions = {}): Encoded {
  const envelope = putRows(message, at, null);
  const metadata = new Map([[META_LAYOUT, 'table'], [META_ENVELOPE, JSON.stringify(envelope)], [META_ROWS_IN, at.in]]);
  if (at.key !== null) metadata.set(META_ROWS_KEY, at.key);
  return { bytes: writeStream(table, metadata, options.compression), layout: 'table', rows: table.numRows };
}

/** A copy of `message` with `rows` in the given place. */
function putRows(message: JsonRpc, at: RowsAt, rows: unknown): JsonRpc {
  if (at.in === 'arguments') {
    if (at.key === null) throw new Error('Argument rows need a name');
    return { ...message, params: { ...message.params, arguments: { ...message.params?.arguments, [at.key]: rows } } };
  }
  const structuredContent = at.key === null ? rows : { ...message.result?.structuredContent, [at.key]: rows };
  return { ...message, result: { ...message.result, structuredContent } };
}

/** The message with a table's rows written into it. */
export const withTableRows = (message: JsonRpc, table: Table, at: RowsAt): JsonRpc => putRows(message, at, rowsFromTable(table));

/** JSON form of an Arrow value. Integers too big for a JSON number become strings. */
function plainValue(v: any): unknown {
  if (typeof v === 'bigint') return Number.isSafeInteger(Number(v)) ? Number(v) : v.toString();
  if (typeof v === 'number') return Number.isFinite(v) ? v : null;
  if (v === null || v === undefined) return null;
  if (typeof v !== 'object') return v;
  if (v instanceof Date) return v.toISOString();
  if (v instanceof Uint8Array) return btoa(Array.from(v, (b) => String.fromCharCode(b)).join(''));
  if (typeof v.toJSON === 'function') v = v.toJSON();
  if (Array.isArray(v) || ArrayBuffer.isView(v)) return Array.from(v as any, plainValue);
  return typeof v === 'object' ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, plainValue(x)])) : plainValue(v);
}

/** What turns values of a type into JSON form. Some need more than the value itself to read correctly, at any depth. */
function plainFor(type: DataType): (v: any) => unknown {
  if (DataType.isDecimal(type)) return (v) => (v === null ? null : decimalText(v, type.scale));
  if (DataType.isTimestamp(type)) return (v) => (v === null ? null : Math.floor(v));
  if (DataType.isInterval(type) && type.unit === IntervalUnit.MONTH_DAY_NANO) { // [months, days, nanoseconds]
    return (v) => (v === null ? null : [v[0], v[1], plainValue((BigInt(v[3]) << 32n) | BigInt(v[2] >>> 0))]);
  }
  if (DataType.isDictionary(type)) return plainFor(type.dictionary);
  if (DataType.isList(type) || DataType.isLargeList(type) || DataType.isFixedSizeList(type)) {
    const item = plainFor(type.children[0].type);
    return (v) => (v === null ? null : Array.from(v, (x) => item(x)));
  }
  if (DataType.isStruct(type)) {
    const fields = type.children.map((f) => plainFor(f.type));
    return (v) => (v === null ? null : Object.fromEntries(Array.from(v as Iterable<[string, unknown]>, ([name, x], i) => [name, fields[i](x)])));
  }
  if (DataType.isMap(type)) { // an object, with keys as text
    const [key, value] = type.children[0].type.children.map((f) => plainFor(f.type));
    const text = keyText(type.children[0].type.children[0].type);
    return (v) => (v === null ? null : Object.fromEntries(Array.from(v as Iterable<[unknown, unknown]>, ([k, x]) => [text(key(k)), value(x)])));
  }
  return plainValue;
}

/** The text of a map's key, as the Python client writes it: there, True and 1.0 are what a boolean and a whole float are called. */
function keyText(type: DataType): (key: unknown) => string {
  if (DataType.isBool(type)) return (key) => (key ? 'True' : 'False');
  if (!DataType.isFloat(type)) return String;
  return (key) => {
    if (typeof key !== 'number') return 'None'; // what is not a number has no place in JSON, and is null in both
    const [digits, power] = key.toExponential().split('e'); // as few digits as tell it from its neighbours
    const exponent = Number(power);
    if (exponent < -4 || exponent >= 16) return `${digits}e${exponent < 0 ? '-' : '+'}${String(Math.abs(exponent)).padStart(2, '0')}`;
    return Object.is(key, -0) ? '-0.0' : Number.isInteger(key) ? `${key}.0` : String(key);
  };
}

/**
 * Whether the values of a type have to be read by their places. A value of a union does not say which of its types it
 * has. A timestamp or a date comes from Arrow as a double, rounded: the last nanosecond of a day would be the next day.
 * And a dictionary whose indices are 64 bits wide cannot be read as a value at all.
 */
function readByPlace(type: DataType): boolean {
  if (DataType.isUnion(type) || DataType.isTimestamp(type) || DataType.isDate(type)) return true;
  if (DataType.isDictionary(type)) return true;
  return (type.children ?? []).some((field) => readByPlace(field.type));
}

/** How many of a timestamp's units are a millisecond, or how many milliseconds one of them is. */
function perMillisecond(unit: TimeUnit): [bigint, bigint] {
  return unit === TimeUnit.SECOND ? [1n, 1000n] : unit === TimeUnit.MILLISECOND ? [1n, 1n] : unit === TimeUnit.MICROSECOND ? [1000n, 1n] : [1000000n, 1n];
}

/** The values of a column in JSON form. What readByPlace names is read from the buffers, and the rest as Arrow hands it out. */
function cellsOf(vector: Vector, type: DataType, spend: (text: number) => void): unknown[] {
  if (!readByPlace(type)) {
    const plain = plainFor(type);
    return Array.from(vector, (v) => {
      spend(v?.length ?? 0);
      return plain(v);
    });
  }
  const out: unknown[] = [];
  for (const data of vector.data) {
    if (data.length === 0) continue; // and its children may be nothing that can be read
    if (DataType.isTimestamp(type) || DataType.isDate(type)) {
      // Whole milliseconds since 1970, rounded down as Python does, and as text where a double cannot hold them.
      const [divide, multiply] = DataType.isTimestamp(type) ? perMillisecond(type.unit) : type.unit === DateUnit.DAY ? [1n, 86400000n] : [1n, 1n];
      const values = data.values as ArrayLike<number | bigint>;
      for (let i = 0; i < data.length; i++) {
        if (!data.getValid(i)) {
          out.push(null);
          continue;
        }
        const value = BigInt(values[i]) * multiply;
        out.push(plainValue(value / divide - (value % divide < 0n ? 1n : 0n)));
      }
      continue;
    }
    if (DataType.isDictionary(type)) {
      // Only the entries that rows name are read, each once, and each costs what it has whenever a row names it:
      // an entry that no row names is in no row.
      const entries = new Map<number, [unknown, number]>();
      const indices = data.values as ArrayLike<number | bigint>;
      for (let i = 0; i < data.length; i++) {
        const at = Number(indices[i]);
        if (!data.getValid(i) || !data.dictionary || at < 0 || at >= data.dictionary.length) {
          out.push(null);
          continue;
        }
        let entry = entries.get(at);
        if (!entry) {
          let cost = 0;
          entry = [cellsOf(data.dictionary.slice(at, at + 1), type.dictionary, (text) => { cost += text; })[0] ?? null, 0];
          entry[1] = cost;
          entries.set(at, entry);
        }
        spend(entry[1]);
        out.push(entry[0]);
      }
      continue;
    }
    const offsets = data.valueOffsets as ArrayLike<number | bigint>;
    // Of a list, only the items that its rows name: a slice of a column, and one entry of a dictionary, keep the items of
    // all the rows there were.
    const ranged = DataType.isList(type) || DataType.isMap(type);
    const first = ranged ? Number(offsets[0]) : 0;
    const children = data.children.map((child, k) =>
      cellsOf(ranged ? new Vector([child]).slice(first, Number(offsets[data.length])) : new Vector([child]), type.children[k].type, spend));
    for (let i = 0; i < data.length; i++) {
      if (DataType.isUnion(type)) {
        const of = children[type.typeIdToChildIndex[data.typeIds[i]]];
        out.push(of[type.mode === UnionMode.Dense ? Number(offsets[i]) : i]);
      } else if (!data.getValid(i)) {
        out.push(null);
      } else if (DataType.isStruct(type)) {
        out.push(Object.fromEntries(type.children.map((field, k) => [field.name, children[k][i]])));
      } else if (DataType.isFixedSizeList(type)) {
        out.push(children[0].slice(i * type.listSize, (i + 1) * type.listSize));
      } else { // a list or a map: its items are among those of all rows
        const items = children[0].slice(Number(offsets[i]) - first, Number(offsets[i + 1]) - first);
        if (!DataType.isMap(type)) {
          out.push(items);
          continue;
        }
        const [key, value] = type.children[0].type.children;
        const text = keyText(key.type);
        out.push(Object.fromEntries((items as Record<string, unknown>[]).map((entry) => [text(entry[key.name]), entry[value.name]])));
      }
    }
  }
  return out;
}

/** A decimal's exact text. Arrow hands it over as little-endian 32-bit words, in two's complement. */
function decimalText(words: Uint32Array, scale: number): string {
  if (Math.abs(scale) > 1000) throw new Error('Decimal scale is out of range'); // each step is a character
  let n = 0n;
  for (let i = words.length - 1; i >= 0; i--) n = (n << 32n) | BigInt(words[i]);
  n = BigInt.asIntN(words.length * 32, n);
  const digits = (n < 0n ? -n : n).toString().padStart(scale + 1, '0');
  const text = scale > 0 ? `${digits.slice(0, -scale)}.${digits.slice(-scale)}` : n === 0n ? '0' : digits + '0'.repeat(-scale);
  return n < 0n ? `-${text}` : text;
}

/** Null columns take no space per row, so a few bytes can claim billions of them. */
const MAX_CELLS = 50_000_000;
const MAX_TEXT = 256 * 1024 * 1024;

export function rowsFromTable(table: Table): Row[] {
  if (table.numRows * (table.numCols + 1) > MAX_CELLS) throw new Error('This table is too large to turn into rows');
  const names = table.schema.fields.map((f) => f.name);
  let text = 0;
  const spend = (length: number) => {
    text += length;
    if (text > MAX_TEXT) throw new Error('This table is too large to turn into rows'); // views may overlap
  };
  const columns = names.map((_, i) => cellsOf(table.getChildAt(i)!, table.schema.fields[i].type, spend));
  return Array.from({ length: table.numRows }, (_, r) => {
    const row: Row = {};
    for (let c = 0; c < names.length; c++) row[names[c]] = columns[c][r];
    return row;
  });
}

export type Frame = { layout: 'control'; message: JsonRpc } | { layout: 'table'; message: JsonRpc; table: Table; at: RowsAt };

/** Opens a frame without turning any columns into rows. Table messages have null where the rows go. */
export function openFrame(bytes: Uint8Array): Frame {
  const table = frameTable(bytes);
  const meta = table.schema.metadata;
  const layout = meta.get(META_LAYOUT);
  if (layout === 'control') return { layout, message: readControl(table) };
  if (layout !== 'table') throw new Error(`Not an MCP-over-Arrow frame (layout: ${layout ?? 'missing'})`);
  const at: RowsAt = { in: meta.get(META_ROWS_IN) === 'arguments' ? 'arguments' : 'result', key: meta.get(META_ROWS_KEY) ?? null };
  const message = JSON.parse(meta.get(META_ENVELOPE) ?? 'null') as JsonRpc | null;
  if (at.in === 'result' ? !message?.result : !message?.params?.arguments || at.key === null) throw new Error('Table frame has no usable envelope');
  const schema = new Schema(table.schema.fields, new Map(cleanMetadata(table)), table.schema.dictionaries);
  return { layout, message: message!, at, table: new Table(schema, table.batches.map((b) => new RecordBatch(schema, b.data))) };
}

/** The message with ordinary JSON rows in it, or with `rows` in their place. */
export function materialize(frame: Frame, rows?: unknown[]): JsonRpc {
  return frame.layout === 'control' ? frame.message : putRows(frame.message, frame.at, rows ?? rowsFromTable(frame.table));
}

/** The Arrow table inside a frame, sharing memory with `bytes`. */
export const frameTable = (bytes: Uint8Array): Table => tableFromIPC(bytes);

function readControl(table: Table): JsonRpc {
  const cell = (name: string): string | null => table.getChild(name)?.get(0) ?? null;
  const id = cell('id');
  const method = cell('method');
  const body = cell('body');
  if (body === null) throw new Error('Control frame has no body');
  return {
    jsonrpc: '2.0',
    ...(id !== null && { id: JSON.parse(id) }),
    ...(method !== null && { method: JSON.parse(method) }),
    ...JSON.parse(body),
  };
}

export function decodeFrame(bytes: Uint8Array): { message: JsonRpc; layout: Layout } {
  const frame = openFrame(bytes);
  return { message: materialize(frame), layout: frame.layout };
}

export const decodeMessage = (bytes: Uint8Array): JsonRpc => decodeFrame(bytes).message;
