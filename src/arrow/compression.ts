/** Body compression for Arrow IPC, readable by every Arrow implementation. */
import { CompressionType, compressionRegistry, RecordBatchStreamWriter, type TypeMap } from 'apache-arrow';
import { Decompress } from 'fzstd';
import * as lz4 from 'lz4js';

/** LZ4 and Zstandard can both always be read. Writing Zstandard needs `enableZstd()` from node.ts first. */
export type Compression = 'lz4' | 'zstd';
const TYPES = { lz4: CompressionType.LZ4_FRAME, zstd: CompressionType.ZSTD } as const;
const MAX_DECOMPRESSED = 256 * 1024 * 1024;
const tooLarge = () => new Error('Compressed buffer is too large');

function lz4Decode(data: Uint8Array): Uint8Array {
  if (lz4.decompressBound(data) > MAX_DECOMPRESSED) throw tooLarge();
  return new Uint8Array(lz4.decompress(data));
}

function zstdDecode(data: Uint8Array): Uint8Array {
  const parts: Uint8Array[] = [];
  let size = 0;
  const stream = new Decompress((part) => {
    size += part.length;
    if (size > MAX_DECOMPRESSED) throw tooLarge();
    parts.push(part);
  });
  stream.push(data, true);
  const out = new Uint8Array(size);
  let at = 0;
  for (const part of parts) { out.set(part, at); at += part.length; }
  return out;
}

compressionRegistry.set(CompressionType.LZ4_FRAME, { encode: (d) => new Uint8Array(lz4.compress(d)), decode: lz4Decode });
compressionRegistry.set(CompressionType.ZSTD, { decode: zstdDecode });

/** Supplies the Zstandard compressor, which browsers do not have. */
export function setZstdEncoder(encode: (data: Uint8Array) => Uint8Array): void {
  compressionRegistry.set(CompressionType.ZSTD, { encode, decode: zstdDecode });
}

export function decompress(type: CompressionType, data: Uint8Array): Uint8Array {
  return compressionRegistry.get(type)!.decode!(data);
}

/**
 * Each compressed buffer starts with an int64 holding its *uncompressed* length
 * (-1 when it was left uncompressed). apache-arrow 21.2.0 writes the compressed
 * length there instead, so other readers reject the stream: PyArrow says
 * "Lz4 decompression buffer too small". This writer puts the right number back.
 */
export class CompressedStreamWriter<T extends TypeMap = any> extends RecordBatchStreamWriter<T> {
  constructor(compression: Compression) {
    if (!compressionRegistry.get(TYPES[compression])?.encode) throw new Error('Writing Zstandard needs enableZstd() from node.ts');
    super({ compressionType: TYPES[compression] });
  }

  protected override _compressBodyBuffers(buffers: ArrayBufferView[]) {
    const out = super._compressBodyBuffers(buffers);
    buffers.forEach((original, i) => { // out.buffers alternates prefix, data
      const prefix = out.buffers[i * 2];
      if (prefix.byteLength === 0) return;
      const view = new DataView(prefix.buffer, prefix.byteOffset, 8);
      if (view.getBigInt64(0, true) !== -1n) view.setBigInt64(0, BigInt(original.byteLength), true);
    });
    return out;
  }
}
