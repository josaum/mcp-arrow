/** integrations/qwen-code: the bridge that keeps tables for a client without the data plane, driven as Qwen Code drives it. */
import { execSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { tableFromIPC } from 'apache-arrow';
import { afterAll, describe, expect, it } from 'vitest';

type Answer = { isError?: boolean; content?: { text: string }[]; structuredContent?: any; bytes: number };

/** The bridge as a process of its own, with one JSON-RPC message to a line on its input and its output. */
function bridge(env: Record<string, string> = {}) {
  const child = spawn(process.execPath, ['--import', 'tsx', 'integrations/qwen-code/src/server.ts'], { env: { ...process.env, ...env }, stdio: ['pipe', 'pipe', 'pipe'] });
  const waiting = new Map<number, (answer: { message: any; bytes: number }) => void>();
  const notJson: string[] = [];
  let id = 0;
  createInterface({ input: child.stdout }).on('line', (line) => {
    let message: any;
    try { message = JSON.parse(line); } catch { notJson.push(line); return; }
    waiting.get(message.id)?.({ message, bytes: Buffer.byteLength(line) });
    waiting.delete(message.id);
  });
  child.stderr.resume();
  const ask = (method: string, params: unknown = {}) => new Promise<{ message: any; bytes: number }>((resolve) => {
    waiting.set(++id, resolve);
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
  });
  const call = async (name: string, args: unknown = {}): Promise<Answer> => {
    const { message, bytes } = await ask('tools/call', { name, arguments: args });
    if (!message.result) throw new Error(JSON.stringify(message.error));
    return { ...message.result, bytes };
  };
  const ended = new Promise<number | null>((resolve) => child.once('exit', resolve));
  return {
    child, call, notJson, ended,
    /** The handshake, and then the tools once the target has been mirrored. */
    async start(): Promise<string[]> {
      await ask('initialize', { protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'test', version: '1' } });
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
      for (let tries = 0; tries < 200; tries++) {
        const names: string[] = ((await ask('tools/list')).message.result?.tools ?? []).map((tool: any) => tool.name);
        if (names.includes('orders__orders')) return names;
        await new Promise((r) => setTimeout(r, 100));
      }
      throw new Error('the target was not mirrored');
    },
    async stop() { child.kill('SIGTERM'); await ended; },
  };
}

const text = (answer: Answer) => answer.content?.[0]?.text ?? '';
const scratch = mkdtempSync(join(tmpdir(), 'qwen-bridge-'));
afterAll(() => rmSync(scratch, { recursive: true, force: true }));

describe('the bridge for Qwen Code', { timeout: 60_000 }, () => {
  it('keeps the rows and gives the model a handle, a bounded look and the server tools', async () => {
    const b = bridge({ ARROW_EXPORT_DIR: join(scratch, 'first') });
    try {
      expect(await b.start()).toEqual(expect.arrayContaining(['arrow_head', 'arrow_slice', 'arrow_export', 'orders__orders', 'orders__count']));
      const held = await b.call('orders__orders', { rows: 20_000 });
      expect(held.structuredContent).toMatchObject({ localHandle: 'ah_1', rowCount: 20_000 });
      expect(held.structuredContent.rows).toBeUndefined();
      expect(held.bytes).toBeLessThan(4000);
      const few = await b.call('orders__orders', { rows: 5 });
      expect(few.structuredContent.rows).toHaveLength(5);
      // The local handle is the server's own again where a server tool takes one.
      if (held.structuredContent.remoteLive) expect(text(await b.call('orders__count', { handle: 'ah_1' }))).toBe('20000');
      const head = await b.call('arrow_head', { handle: 'ah_1', n: 3 });
      expect(head.structuredContent).toMatchObject({ localHandle: 'ah_1', returned: 3, rows: [{ order_id: 40001 }, { order_id: 40002 }, { order_id: 40003 }] });
      expect(head.structuredContent.truncated).toBeUndefined();
      const last = await b.call('arrow_slice', { handle: 'ah_1', offset: 19_998, limit: 500, columns: ['order_id'] });
      expect(last.structuredContent).toMatchObject({ offset: 19_998, rowCount: 20_000, returned: 2, rows: [{ order_id: 59_999 }, { order_id: 60_000 }] });
      expect((await b.call('arrow_release', { handle: 'ah_1' })).structuredContent).toEqual({ handle: 'ah_1', released: true });
      expect((await b.call('arrow_head', { handle: 'ah_1' })).isError).toBe(true);
      expect(b.notJson).toEqual([]);
    } finally { await b.stop(); }
  });

  it('answers with no more bytes than it was given, however wide the rows are', async () => {
    const b = bridge({ ARROW_ANSWER_MAX_BYTES: '3000', ARROW_EXPORT_DIR: join(scratch, 'second') });
    try {
      await b.start();
      await b.call('orders__orders', { rows: 2000 });
      const slice = await b.call('arrow_slice', { handle: 'ah_1', limit: 500 });
      const got = slice.structuredContent;
      expect(slice.bytes).toBeLessThanOrEqual(3000);
      expect(got.returned).toBe(got.rows.length);
      expect(got.returned).toBeGreaterThan(3);
      expect(got.returned).toBeLessThan(500);
      expect(got).toMatchObject({ truncated: true, nextOffset: got.returned });
      expect(text(slice)).toContain(`"nextOffset":${got.returned}`);
      // The next call goes on where this one stopped.
      const next = await b.call('arrow_slice', { handle: 'ah_1', offset: got.nextOffset, limit: 2 });
      expect(next.structuredContent.rows[0].order_id).toBe(40_001 + got.returned);
      const head = await b.call('arrow_head', { handle: 'ah_1', n: 100 });
      expect(head.bytes).toBeLessThanOrEqual(3000);
      expect(head.structuredContent).toMatchObject({ truncated: true });
      // Fewer columns, more rows.
      const narrow = await b.call('arrow_slice', { handle: 'ah_1', limit: 500, columns: ['order_id'] });
      expect(narrow.bytes).toBeLessThanOrEqual(3000);
      expect(narrow.structuredContent.returned).toBeGreaterThan(got.returned);
    } finally { await b.stop(); }

    // A limit that not even one row fits in: the answer says so, and says what to do.
    const tight = bridge({ ARROW_ANSWER_MAX_BYTES: '300', ARROW_EXPORT_DIR: join(scratch, 'second') });
    try {
      await tight.start();
      await tight.call('orders__orders', { rows: 2000 });
      const none = await tight.call('arrow_head', { handle: 'ah_1' });
      expect(none.isError).toBe(true);
      expect(text(none)).toMatch(/one row .* more than the 300 bytes .* fewer columns.* arrow_export/s);
      expect(none.bytes).toBeLessThan(1000);
    } finally { await tight.stop(); }
  });

  it('writes a table only inside its directory for exports, and over no file unless it is told to', async () => {
    const root = join(scratch, 'exports');
    const outside = join(scratch, 'outside');
    mkdirSync(outside);
    writeFileSync(join(outside, 'kept.txt'), 'something the person wants to keep\n');
    const b = bridge({ ARROW_EXPORT_DIR: root });
    try {
      await b.start();
      await b.call('orders__orders', { rows: 6000 });
      const made = await b.call('arrow_export', { handle: 'ah_1', path: 'a/b/orders.arrow' });
      expect(made.structuredContent).toMatchObject({ path: join(root, 'a/b/orders.arrow'), format: 'ipc', rowCount: 6000 });
      const back = tableFromIPC(readFileSync(join(root, 'a/b/orders.arrow')));
      expect([back.numRows, back.numCols, back.getChild('order_id')!.get(5999)]).toEqual([6000, 7, 46_000]);
      // The path may be absolute, when it is inside.
      const csv = await b.call('arrow_export', { handle: 'ah_1', path: join(root, 'orders.csv'), format: 'csv' });
      const lines = readFileSync(join(root, 'orders.csv'), 'utf8').trimEnd().split('\n');
      expect([lines.length, lines[0].split(',')[0], lines[6000].split(',')[0]]).toEqual([6001, 'order_id', '46000']);
      expect(csv.structuredContent.bytesWritten).toBe(readFileSync(join(root, 'orders.csv')).length);
      const json = await b.call('arrow_export', { handle: 'ah_1', path: 'orders.json', format: 'json' });
      expect(JSON.parse(readFileSync(join(root, 'orders.json'), 'utf8'))).toHaveLength(6000);
      expect(json.isError).toBeUndefined();

      // Outside of it: by its whole path, by going up, and through a link that leads out.
      symlinkSync(outside, join(root, 'way-out'));
      symlinkSync(join(outside, 'kept.txt'), join(root, 'linked.txt'));
      for (const path of [join(outside, 'new.arrow'), join(outside, 'kept.txt'), '../outside/new.arrow', 'a/../../outside/new.arrow', 'way-out/new.arrow', 'way-out/deep/new.arrow', root]) {
        const refused = await b.call('arrow_export', { handle: 'ah_1', path });
        expect([path, refused.isError, text(refused)]).toEqual([path, true, expect.stringContaining('ARROW_EXPORT_DIR')]);
      }
      expect((await b.call('arrow_export', { handle: 'ah_1', path: 'linked.txt', overwrite: true })).isError).toBe(true);
      expect(existsSync(join(outside, 'new.arrow')) || existsSync(join(outside, 'deep'))).toBe(false);
      expect(readFileSync(join(outside, 'kept.txt'), 'utf8')).toBe('something the person wants to keep\n');

      // A file that is there stays, unless the call says that it may go.
      const again = await b.call('arrow_export', { handle: 'ah_1', path: 'orders.json', format: 'csv' });
      expect([again.isError, text(again)]).toEqual([true, expect.stringMatching(/is there already.*overwrite/s)]);
      expect(readFileSync(join(root, 'orders.json'), 'utf8').startsWith('[{')).toBe(true);
      expect((await b.call('arrow_export', { handle: 'ah_1', path: 'orders.json', format: 'csv', overwrite: true })).isError).toBeUndefined();
      expect(readFileSync(join(root, 'orders.json'), 'utf8').startsWith('order_id,')).toBe(true);
    } finally { await b.stop(); }
  });

  it('ends when its input ends, and its target with it', async () => {
    const b = bridge({ ARROW_EXPORT_DIR: join(scratch, 'fourth') });
    await b.start();
    await b.call('orders__orders', { rows: 2000 });
    const children = process.platform === 'linux' ? execSync(`pgrep -P ${b.child.pid}`).toString().trim().split('\n').map(Number) : [];
    if (process.platform === 'linux') expect(children.length).toBeGreaterThan(0);
    b.child.stdin.end();
    const code = await Promise.race([b.ended, new Promise<string>((r) => setTimeout(() => r('still running after 8 s'), 8000))]);
    if (code !== 0) await b.stop();
    expect(code).toBe(0);
    await new Promise((r) => setTimeout(r, 500));
    const alive = children.filter((pid) => { try { process.kill(pid, 0); return true; } catch { return false; } });
    expect(alive).toEqual([]);
  });
});
