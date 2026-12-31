/** Labels every byte of an Arrow IPC stream. */
import { DataType, type Field, tableFromIPC, Type } from 'apache-arrow';
import { MessageHeader } from 'apache-arrow/fb/message-header';
import { RecordBatch } from 'apache-arrow/fb/record-batch';
import { DictionaryBatch } from 'apache-arrow/fb/dictionary-batch';
import { decompress } from './compression';
import { CONTINUATION, readMessageHeader } from './frames';

export type Role = 'frame' | 'meta' | 'validity' | 'offsets' | 'data' | 'pad';
export type Segment = {
  start: number; end: number; role: Role;
  message: string; label: string; detail: string; preview?: string;
};

/** A column type this inspector does not break down. Its buffers are shown without field names. */
class UnknownLayout extends Error {}

type BufferSpec = { role: Role; field: string; kind: string };

function specsFor(name: string, type: DataType, textBuffers: () => number): BufferSpec[] {
  const validity: BufferSpec = { role: 'validity', field: name, kind: 'bitmap' };
  if (DataType.isDictionary(type)) return [validity, { role: 'data', field: name, kind: 'int32 index' }];
  switch (type.typeId) {
    case Type.Utf8: return [validity, { role: 'offsets', field: name, kind: 'int32' }, { role: 'data', field: name, kind: 'utf8' }];
    case Type.Utf8View: return [validity, { role: 'offsets', field: name, kind: 'view' }, ...Array.from({ length: textBuffers() }, (): BufferSpec => ({ role: 'data', field: name, kind: 'utf8' }))];
    case Type.Bool: return [validity, { role: 'data', field: name, kind: 'bits' }];
    case Type.Int: if (String(type) !== 'Int32') return [validity, { role: 'data', field: name, kind: 'raw' }];
      return [validity, { role: 'data', field: name, kind: 'int32' }];
    case Type.Float: if (String(type) !== 'Float64') return [validity, { role: 'data', field: name, kind: 'raw' }];
      return [validity, { role: 'data', field: name, kind: 'float64' }];
    default: throw new UnknownLayout();
  }
}

function preview(b: Uint8Array, kind: string): string {
  const copy = b.slice(0, 64);
  const more = b.length > 64 ? ' …' : '';
  const v = new DataView(copy.buffer);
  if (kind === 'utf8') return new TextDecoder().decode(b.subarray(0, 160)) + (b.length > 160 ? ' …' : '');
  if (kind === 'bitmap' || kind === 'bits') {
    return [...copy.subarray(0, 8)].map((x) => x.toString(2).padStart(8, '0').split('').reverse().join('')).join(' ') + (b.length > 8 ? ' …' : '');
  }
  if (kind === 'view') {
    const items: string[] = [];
    for (let i = 0; i + 16 <= copy.length; i += 16) {
      const len = v.getInt32(i, true);
      items.push(len <= 12 ? `"${new TextDecoder().decode(copy.subarray(i + 4, i + 4 + len))}" stored here`
        : `${len} bytes at ${v.getInt32(i + 12, true)}, starts "${new TextDecoder().decode(copy.subarray(i + 4, i + 8))}"`);
    }
    return items.join('\n') + more;
  }
  const size = kind === 'float64' ? 8 : 4;
  const out: number[] = [];
  for (let i = 0; i + size <= copy.length; i += size) out.push(size === 8 ? v.getFloat64(i, true) : v.getInt32(i, true));
  return out.join(', ') + more;
}

const NOTES: Record<string, string> = {
  raw: 'Column data in a type this view does not decode. See the Arrow table for its values.',
  validity: 'One bit per row, least significant bit first: 1 means present, 0 means null.',
  offsets: 'Where each string starts and ends in the text buffer that follows.',
  view: 'A string view: 16 bytes per row. Up to 12 bytes of text sit right here; longer text is stored elsewhere, and the view holds its length, first 4 bytes and position.',
  utf8: 'Text, end to end, with no quotes or commas.',
  int32: 'Whole numbers, 4 bytes each, little-endian.',
  float64: 'IEEE 754 doubles, 8 bytes each, little-endian.',
  bits: 'Booleans packed eight to a byte.',
  'int32 index': 'Each row stores a number that points into the dictionary, not the text itself.',
};

export function inspectFrame(bytes: Uint8Array): Segment[] {
  const fields: Field[] = tableFromIPC(bytes).schema.fields;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const out: Segment[] = [];
  let pos = 0;
  while (pos + 8 <= bytes.length) {
    if (view.getUint32(pos, true) !== CONTINUATION) throw new Error(`No continuation marker at byte ${pos}`);
    const metaLen = view.getInt32(pos + 4, true);
    if (metaLen === 0) {
      out.push({ start: pos, end: pos + 8, role: 'frame', message: 'End of stream', label: 'End-of-stream marker', detail: 'A continuation marker and a zero length. This is what separates one MCP message from the next.' });
      pos += 8;
      break;
    }
    const metaStart = pos + 8;
    const bodyStart = metaStart + metaLen;
    const header = readMessageHeader(bytes.subarray(metaStart, bodyStart));
    const bodyLen = Number(header.bodyLength());
    const type = header.headerType();
    let batch: RecordBatch | null = null;
    let specs: BufferSpec[] = [];
    let message = 'Schema';
    const variadic = () => Number(batch?.variadicBufferCounts(views++) ?? 0n);
    let views = 0;
    let metaNote = `Field names and types: ${fields.map((f) => `${f.name} ${f.type}`).join(', ')}. Custom metadata sits here too.`;
    if (type === MessageHeader.DictionaryBatch) {
      const dict = header.header(new DictionaryBatch()) as DictionaryBatch;
      batch = dict.data();
      const owner = fields.find((f) => DataType.isDictionary(f.type) && f.type.id === Number(dict.id()));
      const name = owner?.name ?? `#${dict.id()}`;
      message = `Dictionary: ${name}`;
      metaNote = `The ${batch?.length()} distinct values of "${name}", sent once.`;
      if (owner) specs = specsFor(name, (owner.type as any).dictionary, variadic);
    } else if (type === MessageHeader.RecordBatch) {
      batch = header.header(new RecordBatch()) as RecordBatch;
      message = 'Record batch';
      metaNote = `${batch.length()} row(s), and the position of each buffer in the body.`;
      try {
        specs = fields.flatMap((f) => specsFor(f.name, f.type, variadic));
      } catch (e) {
        if (!(e instanceof UnknownLayout)) throw e;
      }
    }
    out.push({ start: pos, end: pos + 4, role: 'frame', message, label: 'Continuation marker', detail: 'Always 0xFFFFFFFF. It says a message follows.' });
    out.push({ start: pos + 4, end: metaStart, role: 'frame', message, label: 'Metadata length', detail: `${metaLen} bytes, as a little-endian int32.` });
    out.push({ start: metaStart, end: bodyStart, role: 'meta', message, label: `${message} metadata`, detail: `Flatbuffer. ${metaNote}` });
    const bodyEnd = bodyStart + bodyLen;
    let at = bodyStart;
    const pad = (to: number) => {
      if (to > at) out.push({ start: at, end: to, role: 'pad', message, label: 'Padding', detail: 'Zeros that keep every buffer aligned to 8 bytes.' });
      at = Math.max(at, to);
    };
    if (batch) {
      const compressed = batch.compression() !== null;
      for (let i = 0; i < batch.buffersLength(); i++) {
        const b = batch.buffers(i)!;
        const len = Number(b.length());
        if (len === 0) continue;
        const start = bodyStart + Number(b.offset());
        const spec = specs[i] ?? { role: 'data' as Role, field: `Buffer ${i + 1}`, kind: 'raw' };
        pad(start);
        const part = spec.role === 'validity' ? 'null bitmap' : spec.kind === 'view' ? 'string views' : spec.role === 'offsets' ? 'offsets' : spec.kind === 'utf8' ? 'text' : 'values';
        let from = start;
        let values = bytes.subarray(start, start + len);
        let detail = NOTES[spec.kind === 'view' ? 'view' : spec.role === 'data' ? spec.kind : spec.role];
        if (compressed) {
          const full = Number(view.getBigInt64(start, true));
          out.push({ start, end: start + 8, role: 'frame', message, label: `${spec.field}: ${part}, full size`, detail: full === -1 ? 'Minus one: compressing this buffer would not have helped, so it was left alone.' : `${full} bytes once decompressed.` });
          from += 8;
          values = values.subarray(8);
          if (full !== -1) {
            detail = `Compressed from ${full} bytes; the preview is decompressed. ${detail}`;
            values = decompress(batch.compression()!.codec(), values);
          }
        }
        out.push({ start: from, end: start + len, role: spec.role, message, label: `${spec.field}: ${part}`, detail, preview: spec.kind === 'raw' ? undefined : preview(values, spec.kind) });
        at = start + len;
      }
    }
    pad(bodyEnd);
    pos = bodyEnd;
  }
  return out;
}
