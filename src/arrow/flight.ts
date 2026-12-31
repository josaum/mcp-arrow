/**
 * Arrow Flight client for Node, for the Python package's FlightServer or any other Flight service.
 *
 *   const flight = new FlightClient('grpc://localhost:8815');
 *   await client.connect(new ArrowTransport(flight.session()));                        // a full MCP session
 *   const orders = await flight.doGet({ tool: 'query_orders', arguments: { rows: 100 } }); // or just the data
 */
import * as grpc from '@grpc/grpc-js';
import { RecordBatchStreamWriter, tableFromIPC, type Table } from 'apache-arrow';
import protobuf from 'protobufjs';
import { CompressedStreamWriter, type Compression } from './compression';
import { CONTINUATION, readMessageHeader } from './frames';
import type { ByteChannel } from './transport';

const { root } = protobuf.parse(`
syntax = "proto3";
message FlightDescriptor { int32 type = 1; bytes cmd = 2; repeated string path = 3; }
message Ticket { bytes ticket = 1; }
message FlightEndpoint { Ticket ticket = 1; }
message FlightInfo { bytes schema = 1; FlightDescriptor flight_descriptor = 2; repeated FlightEndpoint endpoint = 3; int64 total_records = 4; int64 total_bytes = 5; }
message FlightData { FlightDescriptor flight_descriptor = 1; bytes data_header = 2; bytes app_metadata = 3; bytes data_body = 1000; }
message PutResult { bytes app_metadata = 1; }
message Action { string type = 1; bytes body = 2; }
message Result { bytes body = 1; }
message Criteria { bytes expression = 1; }
`, { keepCase: true });

function method(name: string, request: string, response: string, requestStream: boolean, responseStream: boolean): grpc.MethodDefinition<any, any> {
  const codec = (type: string) => {
    const t = root.lookupType(type);
    return {
      serialize: (v: any) => Buffer.from(t.encode(t.create(v)).finish()),
      // protobufjs gives an absent bytes field as an empty array
      deserialize: (b: Buffer) => t.toObject(t.decode(b), { defaults: true, arrays: true, bytes: Buffer }) as any,
    };
  };
  const req = codec(request);
  const res = codec(response);
  return {
    path: `/arrow.flight.protocol.FlightService/${name}`, requestStream, responseStream,
    requestSerialize: req.serialize, requestDeserialize: req.deserialize, responseSerialize: res.serialize, responseDeserialize: res.deserialize,
  };
}
const Service = grpc.makeClientConstructor({
  listFlights: method('ListFlights', 'Criteria', 'FlightInfo', false, true),
  getFlightInfo: method('GetFlightInfo', 'FlightDescriptor', 'FlightInfo', false, false),
  doGet: method('DoGet', 'Ticket', 'FlightData', false, true),
  doPut: method('DoPut', 'FlightData', 'PutResult', true, true),
  doExchange: method('DoExchange', 'FlightData', 'FlightData', true, true),
  doAction: method('DoAction', 'Action', 'Result', false, true),
}, 'FlightService');

/** A tool call as a Flight command. `input` and `key` can be left out when there is only one candidate. */
export type ToolCommand = { tool: string; arguments?: Record<string, unknown>; input?: string; key?: string };
type FlightData = { data_header: Uint8Array; app_metadata: Uint8Array; data_body: Uint8Array };

const json = (v: unknown) => new TextEncoder().encode(JSON.stringify(v));
const parse = (b: Uint8Array) => JSON.parse(new TextDecoder().decode(b));
const CMD = 2;
const descriptor = (command: ToolCommand) => ({ type: CMD, cmd: json(command) });

/** Flight sends an IPC stream's messages one by one, without their length prefixes. */
function toFlightData(table: Table, compression?: Compression): { data_header: Uint8Array; data_body: Uint8Array }[] {
  const writer = compression ? new CompressedStreamWriter(compression) : new RecordBatchStreamWriter();
  writer.write(table);
  writer.finish();
  const bytes = writer.toUint8Array(true);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const out = [];
  for (let at = 0; at + 8 <= bytes.length;) {
    const size = view.getInt32(at + 4, true);
    if (size === 0) break;
    const header = bytes.subarray(at + 8, at + 8 + size);
    const bodyEnd = at + 8 + size + Number(readMessageHeader(header).bodyLength());
    out.push({ data_header: header, data_body: bytes.subarray(at + 8 + size, bodyEnd) });
    at = bodyEnd;
  }
  return out;
}

function fromFlightData(parts: FlightData[]): Table {
  const chunks: Uint8Array[] = [];
  for (const { data_header: header, data_body: body } of parts) {
    if (!header.length) continue; // metadata only
    const size = (header.length + 7) & ~7;
    const prefix = new Uint8Array(8 + size);
    const view = new DataView(prefix.buffer);
    view.setUint32(0, CONTINUATION, true);
    view.setInt32(4, size, true);
    prefix.set(header, 8);
    chunks.push(prefix, body);
  }
  chunks.push(new Uint8Array([255, 255, 255, 255, 0, 0, 0, 0]));
  return tableFromIPC(Buffer.concat(chunks));
}

async function collect<T>(stream: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of stream) out.push(item);
  return out;
}

export class FlightClient {
  private readonly stub: any;
  private readonly metadata: grpc.Metadata;
  private readonly compression?: Compression;

  /** `grpc+tls://` addresses use TLS with the system's certificates, unless `credentials` says otherwise. */
  constructor(location: string, options: { credentials?: grpc.ChannelCredentials; headers?: Record<string, string>; compression?: Compression } = {}) {
    const [, scheme, rest] = /^(grpc|grpc\+tcp|grpc\+tls|grpc\+unix):\/\/(.+)$/.exec(location) ?? [];
    const address = scheme === 'grpc+unix' ? `unix://${rest}` : rest;
    if (!address) throw new Error('Expected an address such as grpc://localhost:8815');
    const credentials = options.credentials ?? (scheme === 'grpc+tls' ? grpc.credentials.createSsl() : grpc.credentials.createInsecure());
    this.stub = new Service(address, credentials, { 'grpc.max_receive_message_length': -1, 'grpc.max_send_message_length': -1 });
    this.metadata = grpc.Metadata.fromHttp2Headers(options.headers ?? {});
    this.compression = options.compression;
  }

  /** A full MCP session, for `new ArrowTransport(flight.session())`. */
  session(): ByteChannel {
    let call: grpc.ClientDuplexStream<any, FlightData>;
    let done = false;
    return {
      open: ({ data, close, error }) => {
        call = this.stub.doExchange(this.metadata);
        // On its own, because servers read the first message for its descriptor only.
        call.write({ flight_descriptor: { type: CMD, cmd: new TextEncoder().encode('mcp') } });
        const finish = () => { if (!done) { done = true; close(); } };
        call.on('data', (d: FlightData) => { if (d.app_metadata.length) data(d.app_metadata); });
        call.on('end', finish);
        call.on('error', (e: grpc.ServiceError) => { if (!done && e.code !== grpc.status.CANCELLED) error(e); finish(); });
      },
      write: (bytes) => new Promise((resolve, reject) => {
        call.write({ app_metadata: bytes }, (e?: Error | null) => (e ? reject(e) : resolve()));
      }),
      close: () => { done = true; call.end(); },
    };
  }

  async listFlights(filter = ''): Promise<{ command: ToolCommand; description: string }[]> {
    const infos: any[] = await collect(this.stub.listFlights({ expression: new TextEncoder().encode(filter) }, this.metadata));
    return infos.map((i) => ({
      command: parse(i.flight_descriptor.cmd),
      description: schemaIn(i.schema).metadata.get('description') ?? '',
    }));
  }

  /** Runs the tool. The result waits on the server for a while; pass the ticket to `doGet`. */
  getFlightInfo(command: ToolCommand): Promise<{ ticket: Uint8Array; rows: number }> {
    return new Promise((resolve, reject) => {
      this.stub.getFlightInfo(descriptor(command), this.metadata, (e: Error | null, info: any) =>
        (e ? reject(e) : resolve({ ticket: info.endpoint[0].ticket.ticket, rows: Number(info.total_records) })));
    });
  }

  /** A tool's result as a table, or whatever a ticket stands for. `maxBytes` stops a stream that grows past it. */
  async doGet(what: ToolCommand | Uint8Array, maxBytes = Infinity): Promise<Table> {
    const call = this.stub.doGet({ ticket: what instanceof Uint8Array ? what : json(what) }, this.metadata);
    const parts: FlightData[] = [];
    let size = 0;
    for await (const part of call as AsyncIterable<FlightData>) {
      size += part.data_body.length + part.data_header.length;
      if (size > maxBytes) {
        call.cancel();
        throw new Error('The stream is larger than this program accepts');
      }
      parts.push(part);
    }
    return fromFlightData(parts);
  }

  /** Sends a table to a tool. Returns the tool's reply. */
  async doPut(command: ToolCommand, table: Table): Promise<any> {
    const [reply] = await collect<any>(this.upload('doPut', command, table));
    return reply && parse(reply.app_metadata);
  }

  /** Sends a table to a tool, and gets its result table back. */
  async doExchange(command: ToolCommand, table: Table): Promise<Table> {
    return fromFlightData(await collect<FlightData>(this.upload('doExchange', command, table)));
  }

  /** Any other MCP request, by method name. */
  async doAction(name: string, params: Record<string, unknown> = {}): Promise<any> {
    const [reply] = await collect<any>(this.stub.doAction({ type: name, body: json(params) }, this.metadata));
    return reply && parse(reply.body);
  }

  close(): void { this.stub.close(); }

  private upload(name: 'doPut' | 'doExchange', command: ToolCommand, table: Table): AsyncIterable<any> {
    const call = this.stub[name](this.metadata);
    toFlightData(table, this.compression).forEach((data, i) => call.write(i ? data : { ...data, flight_descriptor: descriptor(command) }));
    call.end();
    return call;
  }
}

const schemaIn = (bytes: Uint8Array) => tableFromIPC(Buffer.concat([bytes, new Uint8Array([255, 255, 255, 255, 0, 0, 0, 0])])).schema;
