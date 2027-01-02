/** integrations/qwen-code: the bridge that keeps tables for a client without the data plane, driven as Qwen Code drives it. */
import { execSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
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
  const said: string[] = [];
  createInterface({ input: child.stderr }).on('line', (line) => said.push(line));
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
    child, call, notJson, said, ended,
    tell: (method: string, params: unknown) => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method, params }) + '\n'),
    lastId: () => id,
    /** The handshake, and then the tools once the target has been mirrored. */
    async start(tool = 'orders__orders'): Promise<string[]> {
      await ask('initialize', { protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'test', version: '1' } });
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
      for (let tries = 0; tries < 200; tries++) {
        const names: string[] = ((await ask('tools/list')).message.result?.tools ?? []).map((tool: any) => tool.name);
        if (names.includes(tool)) return names;
        await new Promise((r) => setTimeout(r, 100));
      }
      throw new Error('the target was not mirrored');
    },
    async stop() { child.kill('SIGTERM'); await ended; },
  };
}

const text = (answer: Answer) => answer.content?.[0]?.text ?? '';
const linux = process.platform === 'linux';
/** The bridge with test/qwen-target.ts as its one target, named odd. */
const odd = (env: Record<string, string> = {}) => bridge({
  ARROW_TARGETS: JSON.stringify([{ name: 'odd', command: process.execPath, args: ['--import', 'tsx', 'test/qwen-target.ts', '--password=hunter2'], cwd: process.cwd() }]),
  ARROW_EXPORT_DIR: join(scratch, 'odd'), ...env,
});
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
      // What a client reads as structured content is an object, as MCP has it, and never a bare list.
      expect((await b.call('arrow_tables')).structuredContent).toMatchObject({ tables: [{ localHandle: 'ah_1', target: 'orders', rowCount: 20_000 }] });
      expect((await b.call('arrow_targets')).structuredContent).toMatchObject({ targets: [{ name: 'orders', status: 'connected', tools: ['orders__orders', 'orders__count'] }] });
      expect((await b.call('arrow_release', { handle: 'ah_1' })).structuredContent).toEqual({ handle: 'ah_1', released: true });
      expect((await b.call('arrow_tables')).structuredContent).toEqual({ returned: 0, tables: [] });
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

  it('keeps what a target says beside its rows, and keeps large rows under any key out of the answer', async () => {
    const b = odd();
    try {
      await b.start('odd__warned');
      // The remark is past the 200th character of the first line, and there is a second line.
      const warned = await b.call('odd__warned');
      expect(text(warned)).toContain('does not have all rows of its source: it was cut when it was made.');
      expect(text(warned)).toContain('And the prices are from yesterday.');
      expect(text(warned)).toContain('held by the bridge as ah_1');
      // Rows that the tool keeps under a key of its own are rows all the same.
      const keyed = await b.call('odd__keyed', { rows: 5000 });
      expect(keyed.bytes).toBeLessThan(4000);
      expect(keyed.structuredContent).toMatchObject({ localHandle: 'ah_2', rowCount: 5000, remoteLive: false, source: 'sample' });
      expect(keyed.structuredContent.orders).toBeUndefined();
      expect((await b.call('arrow_slice', { handle: 'ah_2', offset: 4999, columns: ['order_id'] })).structuredContent.rows).toEqual([{ order_id: 45_000 }]);
      // And a few of them stay where they were.
      const few = await b.call('odd__keyed', { rows: 3 });
      expect(few.structuredContent.orders).toHaveLength(3);
      expect(few.structuredContent.localHandle).toBeUndefined();
    } finally { await b.stop(); }
  });

  // A pipe that nobody reads fills up, and a target that waits to write its log answers no more.
  it('gives back every value of a result as it was sent', async () => {
    const b = odd();
    const rowsOf = async (handle: string, args = {}) => (await b.call('arrow_slice', { handle, limit: 500, ...args })).structuredContent.rows;
    try {
      await b.start('odd__mixed');
      // A column that is not of one plain type is held as JSON text, cell by cell, and the answer names it.
      const mixed = await b.call('odd__mixed');
      expect(mixed.structuredContent).toMatchObject({ rowCount: 200, asJson: ['v', 'tags'] });
      expect(text(mixed)).toMatch(/JSON text.*v, tags/s);
      const rows = await rowsOf(mixed.structuredContent.localHandle);
      expect([rows[0], rows[1], rows[199]]).toEqual([
        { id: 0, v: '0', tags: '[]', late: null }, { id: 1, v: '"text"', tags: '["a","b"]', late: null }, { id: 199, v: '"text"', tags: '["a","b"]', late: 'x' }]);
      const lists = await b.call('odd__lists');
      expect((await rowsOf(lists.structuredContent.localHandle))[3]).toEqual({ value: '[3,"n3"]' });
      // Each large value has a handle, and what is small stays, also where the bridge uses the same name.
      const two = (await b.call('odd__two')).structuredContent;
      expect(two).toMatchObject({ rowCount: 500, source: 'crm', rows: [{ few: 0 }, { few: 1 }, { few: 2 }], target: 'odd', fromTarget: { target: 'prod-db', fromTarget: { audit: 'important' } }, alsoHeld: { customers: { rowCount: 300 }, report: { rowCount: 1 } } });
      expect([two.orders, two.customers, two.report]).toEqual([undefined, undefined, undefined]);
      expect(await rowsOf(two.alsoHeld.customers.localHandle, { offset: 299 })).toEqual([{ id: 299 }]);
      expect(await rowsOf(two.alsoHeld.report.localHandle)).toEqual([{ value: 'R'.repeat(9000) }]);
      // Rows that are only in the text, as JSON.
      const inText = await b.call('odd__text');
      expect(inText.bytes).toBeLessThan(8000);
      expect(await rowsOf(inText.structuredContent.localHandle, { offset: 4999 })).toEqual([{ i: 4999, name: 'n4999' }]);
      // Many rows are many also when they are short.
      const brief = await b.call('odd__brief');
      expect(brief.structuredContent).toMatchObject({ rowCount: 500 });
      expect(await rowsOf(brief.structuredContent.localHandle, { offset: 499 })).toEqual([{ i: 499 }]);
      const report = (await b.call('odd__report')).structuredContent;
      expect(report).toMatchObject({ rowCount: 100, alsoHeld: { text: { rowCount: 1 } } });
      expect(JSON.parse((await rowsOf(report.alsoHeld.text.localHandle))[0].value)).toEqual({ report: 'P'.repeat(3600) });
      expect((await b.call('odd__twice')).structuredContent.alsoHeld).toBeUndefined();
      const named = (await b.call('odd__named')).structuredContent;
      expect(named).toMatchObject({ rowCount: 60, constructor: 'mine', alsoHeld: { otherValues: { rowCount: 1 } } });
      expect((await rowsOf(named.alsoHeld.otherValues.localHandle))[0].json).toBe('{"__proto__":{"source":"important"}}');
      // A failure stays one, a small result stays as it was, and a picture comes along.
      expect(await b.call('odd__failed')).toMatchObject({ isError: true, structuredContent: { rowCount: 100 } });
      const mail = await b.call('odd__mail');
      expect([mail.isError, text(mail), mail.structuredContent]).toEqual([undefined, 'this is mail', { rows: [[1, 'a'], [2, 'b']] }]);
      if (linux) expect((await b.call('odd__pictured')).content).toContainEqual({ type: 'image', data: 'AAAA', mimeType: 'image/png' });
    } finally { await b.stop(); }
  });

  it.skipIf(!linux)('tells columns of one name apart, and says what its statistics leave out', async () => {
    const b = odd({ ARROW_ANSWER_MAX_BYTES: '20000' });
    try {
      await b.start('odd__twins');
      const twins = await b.call('odd__twins');
      expect(text(twins)).toContain('id_2');
      const handle = twins.structuredContent.localHandle;
      expect((await b.call('arrow_head', { handle, n: 1 })).structuredContent.rows).toEqual([{ id: 1, name: 7, id_2: 100 }]);
      expect((await b.call('arrow_stats', { handle })).structuredContent.stats.map((c: any) => [c.column, c.min, c.max])).toEqual([['id', 1, 3], ['name', 7, 9], ['id_2', 100, 300]]);
      await b.call('arrow_export', { handle, path: 'twins.csv', format: 'csv' });
      expect(readFileSync(join(scratch, 'odd/twins.csv'), 'utf8').split('\n').slice(0, 2)).toEqual(['id,name,id_2', '1,7,100']);
      const floats = (await b.call('odd__floats')).structuredContent.localHandle;
      expect((await b.call('arrow_stats', { handle: floats })).structuredContent.stats).toEqual([
        { column: 'f', count: 4, nulls: 1, numeric: 2, nan: 1, min: 1, max: 'Infinity', sum: 'Infinity', mean: 'Infinity' },
        { column: 'at', count: 4, nulls: 1, numeric: 3, unit: 'milliseconds since 1970-01-01', min: 1_700_000_000_123, max: 1_700_000_000_999 },
        { column: 'price', count: 4, nulls: 1, numeric: 3, min: '-0.05', max: '2.00', sum: '3.45', mean: expect.closeTo(1.15, 9) },
        { column: 'either', count: 4, nulls: 0, numeric: 4, min: 1, max: 9, sum: 19, mean: 4.75 },
        { column: 'far', count: 4, nulls: 0, numeric: 4, min: -9007199254740992, max: '9007199254740993', sum: 1, mean: 0.25 },
        { column: 'sparse', count: 4, nulls: 1, numeric: 3, min: 1, max: 3, sum: 6, mean: 2 },
      ]);
      // 3000 columns: no answer about them is longer than it may be, and all of them can be read.
      const wide = await b.call('odd__wide');
      expect(wide.bytes).toBeLessThan(16_000);
      expect(wide.structuredContent.columnCount).toBe(3000);
      const args = { handle: wide.structuredContent.localHandle };
      for (const [tool, key] of [['arrow_schema', 'columns'], ['arrow_stats', 'stats']] as const) {
        let seen = 0;
        for (let offset: number | undefined = 0; offset !== undefined;) {
          const part: Answer = await b.call(tool, { ...args, offset });
          expect(part.bytes).toBeLessThanOrEqual(20_000);
          seen += part.structuredContent[key].length;
          offset = part.structuredContent.nextOffset;
        }
        expect([tool, seen]).toEqual([tool, 3000]);
      }
      expect((await b.call('arrow_tables')).bytes).toBeLessThan(20_000);
    } finally { await b.stop(); }
  });

  it.skipIf(!linux)('keeps a lease for as long as it holds the table, and never makes one shorter', async () => {
    const b = odd();
    try {
      await b.start('odd__leased');
      const short = (await b.call('odd__leased', { seconds: 1 })).structuredContent.localHandle;
      const long = (await b.call('odd__leased', { seconds: 60 * 86_400 })).structuredContent;
      const extended = await b.call('arrow_extend', { handle: long.localHandle, seconds: 1 });
      expect(Date.parse(extended.structuredContent.expiresAt)).toBe(Date.parse(long.expiresAt));
      await new Promise((r) => setTimeout(r, 2500));
      expect(text(await b.call('odd__count', { handle: short }))).toBe('120');
      const tables = (await b.call('arrow_tables')).structuredContent.tables;
      expect(tables.map((t: any) => t.remoteLive)).toEqual([true, true]);
      expect(Date.parse(tables[1].expiresAt)).toBe(Date.parse(long.expiresAt));
    } finally { await b.stop(); }
  });

  it('passes a cancelled call on, and says when a target is gone', async () => {
    const b = odd();
    try {
      await b.start('odd__waits');
      // What the model is told of a target is its name and its tools, and not how it was started.
      const targets = await b.call('arrow_targets');
      expect(JSON.stringify(targets)).not.toContain('hunter2');
      void b.call('odd__waits').catch(() => {});
      const waiting = b.lastId();
      await new Promise((r) => setTimeout(r, 300));
      b.tell('notifications/cancelled', { requestId: waiting, reason: 'test' });
      await new Promise((r) => setTimeout(r, 500));
      expect(text(await b.call('odd__stopped'))).toBe('1');
      await b.call('odd__leased', { seconds: 60 });
      await b.call('odd__dies');
      await new Promise((r) => setTimeout(r, 500));
      expect((await b.call('arrow_targets')).structuredContent.targets[0].status).toMatch(/^error: .*closed/);
      expect((await b.call('arrow_tables')).structuredContent.tables[0].remoteLive).toBe(false);
      expect(text(await b.call('odd__stopped'))).toContain('unavailable');
    } finally { await b.stop(); }
  });

  it.skipIf(!linux)('leaves the old file, and nothing else, when an export fails', async () => {
    const b = odd();
    const directory = join(scratch, 'odd/whole');
    try {
      await b.start('odd__keyed');
      await b.call('odd__keyed', { rows: 3000 });
      expect((await b.call('arrow_export', { handle: 'ah_1', path: 'whole/t.csv', format: 'csv' })).isError).toBeUndefined();
      const before = readFileSync(join(directory, 't.csv'), 'utf8');
      // No file of this process may be longer than 20 kB from here on, which is how a full disk answers.
      execSync(`prlimit --pid ${b.child.pid} --fsize=20480:20480`);
      for (const format of ['csv', 'json', 'ipc']) {
        for (const args of [{ path: 'whole/t.csv', overwrite: true }, { path: `whole/new.${format}` }]) {
          const failed = await b.call('arrow_export', { handle: 'ah_1', format, ...args });
          expect([format, args.path, failed.isError]).toEqual([format, args.path, true]);
        }
      }
      expect(readFileSync(join(directory, 't.csv'), 'utf8')).toBe(before);
      expect(readdirSync(directory)).toEqual(['t.csv']);
    } finally { await b.stop(); }
  });

  it.skipIf(!linux)('ends a target that no longer listens', async () => {
    const b = odd();
    await b.start('odd__hangs');
    await b.call('odd__leased', { seconds: 60 });
    const children = execSync(`pgrep -P ${b.child.pid}`).toString().trim().split('\n').map(Number);
    await b.call('odd__hangs');
    await new Promise((r) => setTimeout(r, 200));
    b.child.stdin.end();
    expect(await b.ended).toBe(0);
    const alive = children.filter((pid) => { try { process.kill(pid, 0); return true; } catch { return false; } });
    for (const pid of alive) process.kill(pid, 'SIGKILL');
    expect(alive).toEqual([]);
  });

  it('reads what a target writes to its error output, and passes it on to its own', async () => {
    const b = odd();
    try {
      await b.start('odd__noisy');
      for (let round = 0; round < 3; round++) expect(text(await b.call('odd__noisy'))).toBe('said a lot');
      for (let tries = 0; tries < 50 && b.said.filter((line) => line.includes('a warning for its operator')).length < 3; tries++) await new Promise((r) => setTimeout(r, 100));
      expect(b.said.filter((line) => line === '[arrow-bridge] odd: the target has a warning for its operator')).toHaveLength(3);
    } finally { await b.stop(); }
  });

  // The types are Arrow's only when the table comes out of band, which the TypeScript server does on Linux.
  it.skipIf(!linux)('counts numbers behind a dictionary, and adds integers up exactly', async () => {
    const b = odd();
    try {
      await b.start('odd__typed');
      await b.call('odd__typed');
      const stats = (await b.call('arrow_stats', { handle: 'ah_1' })).structuredContent.stats;
      expect(stats).toEqual([
        { column: 'code', count: 4, nulls: 0, numeric: 4, min: 10, max: 30, sum: 70, mean: 17.5 },
        // What a double cannot hold is written as text, as arrow_head writes it.
        { column: 'big', count: 4, nulls: 1, numeric: 3, min: 1, max: '9007199254740993', sum: '9007199254740996', mean: 3002399751580332 },
        { column: 'small', count: 4, nulls: 1, numeric: 3, min: -7, max: 5, sum: 0, mean: 0 },
      ]);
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
