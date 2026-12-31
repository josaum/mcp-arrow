/**
 * Turns JSON-RPC messages into Arrow bytes and back, and carries tables past the SDK, which only knows JSON.
 * Every transport here (byte channels and HTTP) works through one of these.
 */
import type { Table } from 'apache-arrow';
import {
  decodeFrame, encodeMessage, encodeWithTable, materialize, openFrame, withTableRows,
  type Encoded, type EncodeOptions, type Frame, type JsonRpc, type Layout, type RowsAt,
} from './codec';

/** Key in `_meta` that asks for a tool result as columns. See columns.ts. */
export const COLUMNS_META = 'mcp-arrow/columns';
export type TableAt = { table: Table; at: RowsAt };
/** Tables travelling with one call. `want` names the result rows a caller will take as columns. */
export type Call = { input?: TableAt; output?: TableAt; want?: string };

export type WireEvent = {
  direction: 'sent' | 'received';
  message: JsonRpc;
  bytes: Uint8Array;
  layout: Layout;
  /** What really travelled. When it was JSON, `bytes` are what the message would have been. */
  carried: 'arrow' | 'json';
};
export type BridgeOptions = EncodeOptions & {
  onwire?: (e: WireEvent) => void;
  /** Tools that read their argument rows with `columnsIn`. Every other tool gets plain rows. */
  columnTools?: readonly string[];
};

/** Unguessable, and unlike crypto.randomUUID it also works on pages served over plain HTTP. */
export const randomId = (): string => Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');

const live = new Map<string, ColumnBridge>();
/** The bridge that delivered a request, while that request can still be answered with columns. */
export const bridgeFor = (meta: any): ColumnBridge | undefined => live.get(meta?.[COLUMNS_META]?.via);

export class ColumnBridge {
  /** Calls this side is making, by the `ref` in their _meta. */
  readonly outgoing = new Map<string, Call>();
  /** Calls this side is answering, by request id. */
  readonly incoming = new Map<string | number, Call>();
  private readonly refs = new Map<string | number, string>();
  private readonly via = randomId();

  /** `canReply` is false when the other side cannot receive Arrow, so tools must answer with rows. */
  constructor(private readonly options: BridgeOptions = {}, private readonly canReply = true) {
    live.set(this.via, this);
  }

  /** Bytes for an outbound message, with any table that belongs to it. */
  encode(message: JsonRpc): Encoded {
    const attached = this.tableFor(message);
    const encoded = attached ? encodeWithTable(message, attached.table, attached.at, this.options) : encodeMessage(message, this.options);
    this.options.onwire?.({ direction: 'sent', message: attached ? decodeFrame(encoded.bytes).message : message, ...encoded, carried: 'arrow' });
    return encoded;
  }

  /** The outbound message as JSON, for a peer not yet known to read Arrow. Its table becomes rows. */
  toJson(message: JsonRpc): JsonRpc {
    const attached = this.tableFor(message);
    const full = attached ? withTableRows(message, attached.table, attached.at) : message;
    this.observeJson('sent', full);
    return full;
  }

  /** Decodes an inbound frame into what the SDK should see. */
  open(bytes: Uint8Array): JsonRpc {
    const frame = openFrame(bytes);
    const message = this.accept(frame);
    this.options.onwire?.({ direction: 'received', message: materialize(frame), bytes, layout: frame.layout, carried: 'arrow' });
    return message;
  }

  /** An inbound message that came as JSON from a side that can still be answered in Arrow. */
  openJson(message: JsonRpc): JsonRpc {
    this.observeJson('received', message);
    return this.accept({ layout: 'control', message });
  }

  observeJson(direction: WireEvent['direction'], message: JsonRpc): void {
    if (this.options.onwire) this.options.onwire({ direction, message, ...encodeMessage(message, this.options), carried: 'json' });
  }

  dispose(): void {
    live.delete(this.via);
    this.outgoing.clear();
    this.incoming.clear();
    this.refs.clear();
  }

  /** The table to send with an outbound message, if a caller or a tool attached one. */
  private tableFor(m: JsonRpc): TableAt | undefined {
    if (m.method !== undefined) {
      if (m.method === 'notifications/cancelled') this.refs.delete(m.params?.requestId);
      const ref = m.params?._meta?.[COLUMNS_META]?.ref;
      if (m.id === undefined || m.id === null || !this.outgoing.has(ref)) return undefined;
      this.refs.set(m.id, ref);
      return this.outgoing.get(ref)!.input;
    }
    if (m.id === undefined || m.id === null) return undefined;
    const output = this.incoming.get(m.id)?.output;
    this.incoming.delete(m.id);
    return m.result && m.result.resultType !== 'input_required' && !m.result.isError ? output : undefined;
  }

  /** Decides who gets columns, and hands everyone else ordinary rows. */
  private accept(frame: Frame): JsonRpc {
    const m = frame.message;
    if (m.method !== undefined) {
      if (m.method === 'notifications/cancelled') this.incoming.delete(m.params?.requestId);
      const columnar = m.method === 'tools/call' && this.options.columnTools?.includes(m.params?.name);
      const asked = m.params?._meta?.[COLUMNS_META];
      if (m.id === undefined || m.id === null || (!asked && !columnar)) return materialize(frame);
      const keep = columnar && frame.layout === 'table';
      this.incoming.set(m.id, keep ? { input: { table: frame.table, at: frame.at } } : {});
      const message = keep ? materialize(frame, []) : materialize(frame);
      // `via` is set here, never trusted from the wire, so a tool only sees it when columns can really be sent.
      const mark = { result: this.canReply && asked?.result === true, via: this.via };
      return { ...message, params: { ...message.params, _meta: { ...message.params._meta, [COLUMNS_META]: mark } } };
    }
    const id = m.id as string | number;
    const call = this.outgoing.get(this.refs.get(id)!);
    this.refs.delete(id);
    if (frame.layout !== 'table' || call?.want === undefined || frame.at.key !== call.want) return materialize(frame);
    call.output = { table: frame.table, at: frame.at };
    return materialize(frame, []);
  }
}
