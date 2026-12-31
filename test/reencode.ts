/** For the Python tests: reads frames on stdin, prints their messages as JSON on line 1, writes them back re-encoded after it. */
import { decodeFrame, encodeMessage } from '../src/arrow/codec';
import { FrameReader } from '../src/arrow/frames';
import { inspectFrame } from '../src/arrow/inspect';

const chunks: Buffer[] = [];
for await (const c of process.stdin) chunks.push(c);
const frames = new FrameReader().push(Buffer.concat(chunks));
frames.forEach(inspectFrame);
const messages = frames.map((f) => decodeFrame(f).message);
process.stdout.write(`${JSON.stringify(messages)}\n`);
messages.forEach((m, i) => process.stdout.write(encodeMessage(m, { compression: i % 2 ? 'lz4' : undefined }).bytes));
