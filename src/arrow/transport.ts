/** An MCP SDK `Transport` that carries every message as an Arrow IPC stream over a pipe of bytes. */
import type { JSONRPCMessage, Transport } from '@modelcontextprotocol/client';
import { ColumnBridge, type BridgeOptions } from './bridge';
import type { JsonRpc } from './codec';
import { FrameReader } from './frames';

/** Any ordered, reliable, two-way pipe of bytes. */
export interface ByteChannel {
  open(handlers: { data(chunk: Uint8Array): void; close(): void; error(e: Error): void }): void;
  write(bytes: Uint8Array): void | Promise<void>;
  close(): void | Promise<void>;
}

export class ArrowTransport implements Transport {
  onclose?: () => void;
  onerror?: (error: Error) => void;
  onmessage?: Transport['onmessage'];
  readonly bridge: ColumnBridge;
  private readonly reader: FrameReader;
  private closed = false;

  constructor(private readonly channel: ByteChannel, options: BridgeOptions & { maxFrameBytes?: number } = {}) {
    this.reader = new FrameReader(options.maxFrameBytes);
    this.bridge = new ColumnBridge(options);
  }

  async start(): Promise<void> {
    this.channel.open({
      data: (chunk) => this.receive(chunk),
      close: () => this.finish(),
      error: (e) => this.onerror?.(e),
    });
  }

  async send(message: JSONRPCMessage): Promise<void> {
    if (this.closed) throw new Error('Transport is closed');
    // Same semantics as JSON text: undefined properties disappear here.
    await this.channel.write(this.bridge.encode(JSON.parse(JSON.stringify(message)) as JsonRpc).bytes);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    await this.channel.close();
    this.finish();
  }

  private receive(chunk: Uint8Array) {
    if (this.closed) return;
    let frames: Uint8Array[];
    try {
      frames = this.reader.push(chunk);
    } catch (e) { // framing is lost, so nothing after this can be trusted
      this.onerror?.(e as Error);
      void this.close();
      return;
    }
    for (const bytes of frames) {
      let message: JsonRpc;
      try {
        message = this.bridge.open(bytes);
      } catch (e) { // one bad message; the stream itself is still in step
        this.onerror?.(e as Error);
        continue;
      }
      this.onmessage?.(message as JSONRPCMessage);
    }
  }

  private finish() {
    if (this.closed) return;
    this.closed = true;
    this.bridge.dispose();
    this.onclose?.();
  }
}
