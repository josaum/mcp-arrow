/** Splits a byte stream into complete Arrow IPC streams, whatever the chunk boundaries. */
import { ByteBuffer } from 'flatbuffers';
import { Message } from 'apache-arrow/fb/message';

export const CONTINUATION = 0xffffffff;
export const readMessageHeader = (metadata: Uint8Array): Message =>
  Message.getRootAsMessage(new ByteBuffer(metadata));

export class FrameReader {
  private buf = new Uint8Array(4096);
  private len = 0;
  /** Offset of the next IPC message within the frame being assembled. */
  private pos = 0;

  constructor(private readonly maxFrameBytes = 64 * 1024 * 1024) {}

  get pendingBytes(): number { return this.len; }

  /** Adds a chunk and returns every frame it completes. Throws if the stream is corrupt. */
  push(chunk: Uint8Array): Uint8Array[] {
    this.append(chunk);
    const frames: Uint8Array[] = [];
    while (this.len - this.pos >= 8) {
      const view = new DataView(this.buf.buffer, this.pos, 8);
      if (view.getUint32(0, true) !== CONTINUATION) {
        throw new Error('Corrupt Arrow stream: expected the 0xFFFFFFFF continuation marker');
      }
      const metaLen = view.getInt32(4, true);
      if (metaLen === 0) { // end-of-stream marker closes the frame
        const end = this.pos + 8;
        if (this.pos === 0) { // on its own it is a keep-alive
          this.buf.copyWithin(0, 8, this.len);
          this.len -= 8;
          continue;
        }
        frames.push(this.buf.slice(0, end));
        this.buf.copyWithin(0, end, this.len);
        this.len -= end;
        this.pos = 0;
        continue;
      }
      if (metaLen < 0) throw new Error('Corrupt Arrow stream: negative metadata length');
      this.checkSize(this.pos + 8 + metaLen);
      if (this.len - this.pos < 8 + metaLen) break;
      const meta = this.buf.subarray(this.pos + 8, this.pos + 8 + metaLen);
      const bodyLen = Number(readMessageHeader(meta).bodyLength());
      if (bodyLen < 0) throw new Error('Corrupt Arrow stream: negative body length');
      const total = 8 + metaLen + bodyLen;
      this.checkSize(this.pos + total);
      if (this.len - this.pos < total) break;
      this.pos += total;
    }
    return frames;
  }

  private checkSize(n: number) {
    if (n > this.maxFrameBytes) throw new Error(`Arrow frame exceeds the ${this.maxFrameBytes}-byte limit`);
  }

  private append(chunk: Uint8Array) {
    const need = this.len + chunk.length;
    if (need > this.buf.length) {
      const grown = new Uint8Array(Math.max(need, this.buf.length * 2));
      grown.set(this.buf.subarray(0, this.len));
      this.buf = grown;
    }
    this.buf.set(chunk, this.len);
    this.len = need;
  }
}
