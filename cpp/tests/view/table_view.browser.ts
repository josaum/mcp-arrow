/**
 * The page that shows a result as a table (cpp/ui/table.html), in a browser.
 *
 * The page is the one that the server serves, and the results are those of the server's tools, but for a few of shapes
 * that the server does not send. The host is host.ts: a sandboxed frame, and the host's end of MCP Apps as the official
 * SDK implements it. cpp/tests/test_table_view.py has what the server does; docs/specs/live-table.md has the
 * requirements that the tests name.
 *
 *   npx vitest run --config cpp/tests/view/vitest.config.ts      ARROW_MCP_SERVER=<binary> tries another build
 */
import { Table, Utf8, tableToIPC, vectorFromArray } from 'apache-arrow';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createInterface } from 'node:readline';
import { chromium, type Browser, type BrowserContext, type Frame, type Page } from 'playwright';
import { build } from 'vite';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type { Seen } from './host';

type Json = Record<string, any>;

const here = fileURLToPath(new URL('.', import.meta.url));
const binary = process.env.ARROW_MCP_SERVER ?? fileURLToPath(new URL('../../build/arrow_mcp_server', import.meta.url));
const HOST = 'http://host.test/';
/**
 * The other way in which a host shows a page: as examples/basic-host of the repository of MCP Apps does, which is the
 * host that its specification describes. A document of another origin than the host's stands between the two. It writes
 * the page into a frame of its own, which has its origin, and passes the messages on. It comes with the policy that
 * that host sends for a page that asks for no domain, under which a page may connect to the origin that it is served from.
 */
const PROXY = 'http://sandbox.test/sandbox.html';
const PROXY_POLICY =
  "default-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline' 'unsafe-eval' blob: data:; style-src 'self' 'unsafe-inline' blob: data:; img-src 'self' data: blob:; font-src 'self' data: blob:; " +
  "media-src 'self' data: blob:; connect-src 'self'; worker-src 'self' blob:; frame-src 'none'; object-src 'none'; base-uri 'none'";
const PROXY_DOCUMENT = `<!doctype html><meta charset="utf-8"><title>sandbox</title>
<style>html, body { margin: 0; height: 100%; } iframe { display: block; width: 100%; height: 100%; border: 0; }</style>
<body><script>
const inner = document.createElement('iframe');
inner.setAttribute('sandbox', 'allow-scripts allow-same-origin allow-forms');
document.body.appendChild(inner);
window.addEventListener('message', (event) => {
  if (event.source === window.parent) {
    if (event.data && event.data.method === 'ui/notifications/sandbox-resource-ready') {
      const written = inner.contentDocument;
      written.open();
      written.write(event.data.params.html);
      written.close();
    } else {
      inner.contentWindow.postMessage(event.data, '*');
    }
  } else if (event.source === inner.contentWindow && event.origin === location.origin) {
    window.parent.postMessage(event.data, '${new URL('http://host.test/').origin}');
  }
});
window.parent.postMessage({ jsonrpc: '2.0', method: 'ui/notifications/sandbox-proxy-ready', params: {} }, '${new URL('http://host.test/').origin}');
</script>`;
const UI = 'io.modelcontextprotocol/ui';
const TYPE = 'text/html;profile=mcp-app';
/** What a client of 2026-07-28 that shows pages sends with every request. */
const META = { 'io.modelcontextprotocol/protocolVersion': '2026-07-28', 'io.modelcontextprotocol/clientCapabilities': { extensions: { [UI]: { mimeTypes: [TYPE] } } } };
const EIGHT = "with recursive n(i) as (select 0 union all select i + 1 from n limit 8) select i, 'row ' || i as label from n";

/** The server, as a client of its standard input and output. */
class Server {
  private readonly child: ChildProcess;
  private readonly waiting = new Map<number, (message: Json) => void>();
  private asked = 0;

  constructor(options: string[] = [], env: Record<string, string> = {}) {
    this.child = spawn(binary, options, { stdio: ['pipe', 'pipe', 'inherit'], env: { ...process.env, ...env } });
    createInterface({ input: this.child.stdout! }).on('line', (line) => {
      const message = JSON.parse(line) as Json;
      this.waiting.get(message.id)?.(message);
      this.waiting.delete(message.id);
    });
  }

  async request(method: string, params: Json = {}): Promise<Json> {
    const id = ++this.asked;
    const answered = new Promise<Json>((resolve) => this.waiting.set(id, resolve));
    this.child.stdin!.write(JSON.stringify({ jsonrpc: '2.0', id, method, params: { ...params, _meta: META } }) + '\n');
    const message = await answered;
    if (message.error) throw new Error(`${method}: ${JSON.stringify(message.error)}`);
    return message.result;
  }

  /** The result of a tool call, as a host passes it on to a page. */
  call(name: string, args: Json): Promise<Json> {
    return this.request('tools/call', { name, arguments: args });
  }

  sql(sql: string, more: Json = {}): Promise<Json> {
    return this.call('query_database', { uri: 'sqlite://', sql, ...more });
  }

  close(): Promise<number | null> {
    const left = new Promise<number | null>((resolve) => this.child.once('exit', resolve));
    this.child.stdin!.end();
    return left;
  }
}

let server: Server;
let browser: Browser;
let bundle: string;
let html: string;
let tools: Json[];

interface Options {
  colorScheme?: 'light' | 'dark';
  /** What the host lets its frame do, where the page is in a frame of its own. */
  sandbox?: string;
  /** The page is in a frame of a document of another origin, as the reference host has it. */
  behindProxy?: boolean;
  /** The host passes the page's calls of the server's tools on. */
  tools?: boolean;
  /** The server that the host passes the page's calls on to, where it is not the one of all tests. */
  server?: Server;
  /** The host answers a statement only once this is done. */
  held?: (sql: string) => Promise<unknown> | undefined;
}

/** The hosts that a test opened. They are closed after it, whether or not the page got ready in them. */
const open: Shown[] = [];

/** One host with the page in it. Everything that a test must not see happen is collected here. */
class Shown {
  readonly requests: string[] = [];
  /** The calls of tools that the page made, as the host passed them on. */
  readonly calls: Json[] = [];
  readonly errors: string[] = [];
  /** The document of the page, inside its frame. */
  view!: Frame;
  private constructor(
    readonly context: BrowserContext,
    readonly page: Page,
  ) {}

  static async open(hostContext: Json = {}, options: Options = {}): Promise<Shown> {
    const context = await browser.newContext({ colorScheme: options.colorScheme ?? 'light' });
    const shown = new Shown(context, await context.newPage());
    open.push(shown);
    // The only things that the network has are the empty document of the host, and the one that stands between it and the
    // page where a test asks for that. The page has to ask for nothing.
    await context.route('**/*', (route) => {
      const url = route.request().url();
      shown.requests.push(url);
      if (url === HOST) return route.fulfill({ contentType: 'text/html', body: '<!doctype html><title>host</title><body style="margin:0">' });
      if (url === PROXY && options.behindProxy) return route.fulfill({ contentType: 'text/html', headers: { 'Content-Security-Policy': PROXY_POLICY }, body: PROXY_DOCUMENT });
      return route.abort();
    });
    shown.page.on('websocket', (socket) => shown.requests.push(socket.url()));
    shown.page.on('pageerror', (error) => shown.errors.push(`error: ${error.message}`));
    shown.page.on('console', (message) => (message.type() === 'error' || message.type() === 'warning') && shown.errors.push(`console: ${message.text()}`));
    shown.page.on('dialog', (dialog) => (shown.errors.push(`dialog: ${dialog.message()}`), dialog.dismiss()));
    await shown.page.goto(HOST);
    if (options.tools) {
      await shown.page.exposeFunction('callServer', (name: string, args: Json) => {
        shown.calls.push({ name, ...args });
        return Promise.resolve(options.held?.(args.sql)).then(() => (options.server ?? server).call(name, args));
      });
    }
    await shown.page.addScriptTag({ content: bundle });
    if (options.tools) await shown.page.evaluate(() => window.host.allowTools());
    await shown.page.evaluate(() => window.addEventListener('message', (event) => event.data === 'reached the host' && document.body.setAttribute('data-reached', '')));
    const ready = options.behindProxy
      ? shown.page.evaluate(([proxy, document, given]) => window.host.openBehind(proxy, document, given), [PROXY, html, hostContext] as const)
      : shown.page.evaluate(([document, given, sandbox]) => window.host.open(document, given, sandbox), [html, hostContext, options.sandbox ?? 'allow-scripts'] as const);
    // A page that never says that it is ready fails its test with what the browser said, and not with the time that ran out.
    let late: ReturnType<typeof setTimeout> | undefined;
    const waited = new Promise<never>((_, reject) => {
      late = setTimeout(() => reject(new Error(`the page did not say that it is ready: ${JSON.stringify({ said: shown.errors, asked: shown.requests, frames: shown.page.frames().map((frame) => frame.url()) })}`)), 15_000);
    });
    await Promise.race([ready, waited]).finally(() => clearTimeout(late));
    shown.view = shown.page.frames().find((frame) => frame.parentFrame()?.parentFrame() === (options.behindProxy ? shown.page.mainFrame() : null) && frame !== shown.page.mainFrame())!;
    return shown;
  }

  state(): Promise<Seen> {
    return this.page.evaluate(() => window.host.state());
  }

  /** Passes the result of a call to the page, and returns when the page has drawn it and said how large it is. */
  async result(result: Json, args: Json = {}): Promise<void> {
    await this.page.evaluate(([given, answered]) => window.host.input(given).then(() => window.host.result(answered as any)), [args, result] as const);
    await this.settled();
  }

  /** Two frames of the page and one of the host: what the page had to draw is drawn, and its size has arrived. */
  async settled(): Promise<void> {
    await this.view.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    await this.page.evaluate(() => new Promise((resolve) => requestAnimationFrame(resolve)));
  }

  status(): Promise<string> {
    return this.view.locator('#status').innerText();
  }

  /** The table as a person reads it: the names with their types, then the rows. */
  async table(): Promise<{ head: string[]; rows: string[][] }> {
    return this.view.evaluate(() => ({
      head: [...document.querySelectorAll('thead th')].map((cell) => [...cell.querySelectorAll('span')].map((part) => part.textContent).join(' : ')), // the spans: a name that sorts is in a button
      rows: [...document.querySelectorAll('tbody tr')].map((row) => [...row.children].map((cell) => cell.textContent ?? '')),
    }));
  }

  /**
   * Nothing went wrong that a test did not ask for: no request but the host's own, no error, and the SDK took every message
   * of the page. `answers` are the ids of requests that a test sent past the SDK, which then does not know the answers.
   */
  async clean(answers: number[] = []): Promise<void> {
    expect(this.requests.filter((url) => url !== PROXY)).toEqual([HOST]);
    expect(this.errors).toEqual([]);
    const faults = (await this.state()).faults.filter((fault) => !answers.some((id) => fault.startsWith(`Error: Received a response for an unknown message ID: {"jsonrpc":"2.0","id":${id},`)));
    expect(faults).toEqual([]);
    expect(await this.page.locator('body[data-reached]').count()).toBe(0);
  }
}

function show(hostContext: Json = {}, options: Options = {}): Promise<Shown> {
  return Shown.open(hostContext, options);
}

beforeAll(async () => {
  if (!existsSync(binary)) throw new Error(`${binary} is not there: build the server (cmake --build cpp/build), or name one with ARROW_MCP_SERVER`);
  server = new Server();
  tools = (await server.request('tools/list')).tools;
  const uri = tools.find((tool) => tool.name === 'query_database')!._meta.ui.resourceUri as string;
  html = (await server.request('resources/read', { uri })).contents[0].text;
  const built = await build({ configFile: false, root: here, logLevel: 'error', build: { write: false, minify: false, lib: { entry: `${here}host.ts`, formats: ['iife'], name: 'tableViewHost' } } });
  const outputs = Array.isArray(built) ? built : [built];
  bundle = outputs.flatMap((one) => ('output' in one ? one.output : [])).find((chunk) => chunk.type === 'chunk')!.code;
  browser = await chromium.launch();
});

afterEach(async () => {
  for (const shown of open.splice(0)) await shown.context.close();
});

afterAll(async () => {
  await browser?.close();
  expect(await server?.close()).toBe(0);
});

describe('the page and its host', () => {
  it('starts as MCP Apps has it, and says how large it is', async () => {
    const shown = await show();
    const seen = await shown.state();
    expect(seen.initialized).toBe(true);
    expect(seen.app).toEqual({ name: 'arrow-mcp-table', version: '1' });
    expect(seen.capabilities).toEqual({ availableDisplayModes: ['inline'] }); // a view has to say which it can be shown in
    expect(await shown.status()).toBe('Waiting for the result.');
    expect(await shown.view.locator('#frame').isVisible()).toBe(false);
    await shown.settled();
    // The host gave it as much room as it asked for, and that is what it takes: nothing to scroll, and nothing empty.
    const { sizes, frameHeight } = await shown.state();
    expect(sizes.length).toBeGreaterThan(0);
    expect(sizes.at(-1)).toEqual({ width: 640, height: frameHeight });
    expect(await shown.view.evaluate(() => document.documentElement.scrollHeight)).toBe(frameHeight);
    await shown.clean();
  });

  it('answers what a host asks, and takes orders from nobody else', async () => {
    const shown = await show();
    expect(await shown.page.evaluate(() => window.host.teardown())).toEqual({});
    expect(await shown.page.evaluate(() => window.host.raw({ jsonrpc: '2.0', id: 899, method: 'ping' }))).toEqual({ jsonrpc: '2.0', id: 899, result: {} });
    expect(await shown.page.evaluate(() => window.host.raw({ jsonrpc: '2.0', id: 900, method: 'tools/call', params: { name: 'query_database', arguments: {} } }))).toEqual({
      jsonrpc: '2.0',
      id: 900,
      error: { code: -32601, message: 'Method not found: tools/call' },
    });
    // What is not a message of the protocol is passed over, and so is a notification that the page does not know.
    for (const message of [null, 'tool-result', 7, [], {}, { jsonrpc: '1.0', method: 'ui/notifications/tool-cancelled' }, { jsonrpc: '2.0', method: 'ui/notifications/something-new', params: {} }, { jsonrpc: '2.0', id: 5, result: {} }]) {
      await shown.page.evaluate((sent) => window.host.raw(sent as any), message);
    }
    // Another frame on the same screen is not the host, whatever it sends.
    await shown.page.evaluate(() => window.host.stranger(`parent.frames[0].postMessage(${JSON.stringify({ jsonrpc: '2.0', method: 'ui/notifications/tool-cancelled', params: { reason: 'a stranger said so' } })}, "*")`));
    await shown.settled();
    expect(await shown.status()).toBe('Waiting for the result.');
    await shown.page.evaluate(() => window.host.cancelled('the person stopped it'));
    await shown.settled();
    expect(await shown.status()).toBe('The call was cancelled: the person stopped it');
    await shown.page.evaluate(() => window.host.cancelled());
    await shown.settled();
    expect(await shown.status()).toBe('The call was cancelled.');
    await shown.clean([899, 900]);
  });

  it('says what it is when it is opened by itself', async () => {
    const context = await browser.newContext();
    const page = await context.newPage();
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    await page.setContent(html);
    expect(await page.locator('#status').innerText()).toMatch(/^A host of MCP Apps shows this page beside the answer of a tool\./);
    expect(errors).toEqual([]);
    await context.close();
  });

  it('says so when its host turns it down', async () => {
    const context = await browser.newContext();
    const page = await context.newPage();
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    await page.setContent('<iframe sandbox="allow-scripts"></iframe>');
    // A host that answers the first request of the page with an error, as one does that shows no pages of this kind.
    await page.evaluate((text) => {
      const frame = document.querySelector('iframe')!;
      window.addEventListener('message', (event) => {
        if (event.source !== frame.contentWindow || event.data?.method !== 'ui/initialize') return;
        frame.contentWindow!.postMessage({ jsonrpc: '2.0', id: event.data.id, error: { code: -32600, message: 'not here' } }, '*');
      });
      frame.srcdoc = text;
    }, html);
    const view = page.frameLocator('iframe');
    await view.locator('#status.failed').waitFor({ timeout: 10_000 });
    expect(await view.locator('#status').innerText()).toBe('The host of this page did not accept it.');
    expect(await view.locator('#frame').isHidden()).toBe(true);
    expect(errors).toEqual([]);
    await context.close();
  });
});

describe('R3: the page shows the result that it was opened for', () => {
  it('shows the columns with their types, the rows of the answer, how many there are, and whether the result was cut', async () => {
    const shown = await show();
    const result = await server.sql(EIGHT);
    await shown.result(result, { uri: 'sqlite://', sql: EIGHT });
    expect(await shown.table()).toEqual({ head: ['i : int64', 'label : string'], rows: [0, 1, 2, 3, 4].map((i) => [String(i), `row ${i}`]) });
    expect(await shown.status()).toBe('8 rows in 2 columns. These are the first 5.');
    expect(await shown.view.locator('#frame').isVisible()).toBe(true);

    // It is read out as a table, and the part that scrolls can be reached from the keyboard and has a name.
    const read = await shown.view.locator('body').ariaSnapshot();
    expect(read).toContain('- status: 8 rows in 2 columns. These are the first 5.');
    expect(read).toMatch(/- region "8 rows in 2 columns\. These are the first 5\.":\n\s+- table:/);
    expect(read).toContain('- columnheader "i int64"');
    expect(read).toContain('- cell "row 4"');
    await shown.page.keyboard.press('Tab');
    expect(await shown.view.evaluate(() => document.activeElement?.id)).toBe('frame');

    // All of a small result, one row, none, and a result that the server cut.
    await shown.result(await server.sql(EIGHT, { previewRows: 50 }));
    expect((await shown.table()).rows).toHaveLength(8);
    expect(await shown.status()).toBe('8 rows in 2 columns.');
    await shown.result(await server.sql(EIGHT, { previewRows: 1 }));
    expect(await shown.status()).toBe('8 rows in 2 columns. This is the first.');
    await shown.result(await server.sql('select 42 as answer'));
    expect(await shown.table()).toEqual({ head: ['answer : int64'], rows: [['42']] });
    expect(await shown.status()).toBe('1 row in 1 column.');
    await shown.result(await server.sql(EIGHT, { previewRows: 0 }));
    expect(await shown.table()).toEqual({ head: ['i : int64', 'label : string'], rows: [] });
    expect(await shown.status()).toBe('8 rows in 2 columns. The rows are not in this answer.');
    await shown.result(await server.sql('select 1 as one where 1 = 0'));
    expect(await shown.status()).toBe('0 rows in 1 column. SQLite has no types for its columns, and without rows they all read as int64.');
    await shown.result(await server.sql(EIGHT, { maxRows: 3 }));
    expect((await shown.table()).rows).toHaveLength(3);
    expect(await shown.status()).toBe('3 rows in 2 columns. The source has more rows: the result was cut.');
    await shown.clean();
  });

  it('says what the answer says of its rows beyond their number', async () => {
    // A sum over a table that was cut: one row, which is not cut itself. Without the remark it would look like the whole sum.
    const shown = await show();
    const cut = await server.sql(EIGHT, { maxRows: 3 });
    const summed = await server.call('query_handles', { tables: { t: cut.structuredContent.handleId }, sql: 'select count(*) as n from t' });
    await shown.result(summed);
    expect(await shown.status()).toBe("1 row in 1 column. 't' does not have all rows of its source: it was cut when it was made.");
    // A change whose rows make no table. The answer says that it returned rows, so the page does not say that there were none.
    const lost = 'What it changed stays changed, but the rows it returned cannot be shown: they are not UTF8';
    await shown.result({ ...summed, structuredContent: { columns: [], rowsAffected: 10 }, _meta: { 'io.github.josaum/arrow-preview': { remark: lost } } });
    expect(await shown.status()).toBe(`The statement ran and changed 10 rows. ${lost}`);
    // A remark that is no text is not shown, and one with markup is shown as its characters.
    await shown.result({ ...summed, _meta: { ...summed._meta, 'io.github.josaum/arrow-preview': { rows: [[3]], remark: { toString: 1 } } } });
    expect(await shown.status()).toBe('1 row in 1 column.');
    await shown.result({ ...summed, _meta: { ...summed._meta, 'io.github.josaum/arrow-preview': { rows: [[3]], remark: '<img src=x onerror=alert(1)>' } } });
    expect(await shown.status()).toBe('1 row in 1 column. <img src=x onerror=alert(1)>');
    expect(shown.errors).toEqual([]);
  });

  it('shows every kind of value as what the answer has', async () => {
    const shown = await show();
    const sql = "select 1.5 as half, NULL as missing, 9007199254740993 as big, x'00ff' as bytes, '' as empty, 'null' as word, 'two\nlines\tand a tab' as lines, 'x' || hex(zeroblob(300)) as long";
    await shown.result(await server.sql(sql));
    const { head, rows } = await shown.table();
    expect(head).toEqual(['half : double', 'missing : int64', 'big : int64', 'bytes : binary', 'empty : string', 'word : string', 'lines : string', 'long : string']);
    expect(rows[0].slice(0, 7)).toEqual(['1.5', 'null', '9007199254740993', 'AP8=', '', 'null', 'two\u21b5lines\u21e5and a tab']);
    expect(rows[0][7]).toMatch(/^x0{199}\.\.\.$/); // the server cut it, and says so with the dots
    // What is no value looks different from the word, and a number stands as numbers do.
    const cells = shown.view.locator('tbody td');
    expect(await cells.nth(1).getAttribute('class')).toBe('null number');
    expect(await cells.nth(5).getAttribute('class')).toBeNull();
    expect(await cells.nth(0).getAttribute('class')).toBe('number');
    expect(await cells.nth(6).getAttribute('title')).toBe('two\nlines\tand a tab');

    // Two columns of one name, and names that a script would take for something else: each value is under its own column.
    const names = ['id', 'id', '__proto__', 'constructor', '2', '1', 'length'];
    await shown.result(await server.sql(`select ${names.map((name, at) => `${at + 10} as "${name}"`).join(', ')}`));
    expect(await shown.table()).toEqual({ head: names.map((name) => `${name} : int64`), rows: [names.map((_, at) => String(at + 10))] });

    // Lists and structs, which DuckDB has, are shown as the JSON that the answer has.
    const nested = await server.call('query_database', { uri: 'duckdb://', sql: "select [1, 2, 3] as list, {'a': 1, 'b': '<b>x</b>'} as struct, DATE '2027-01-02' as day, 1.10::DECIMAL(9, 2) as price" });
    await shown.result(nested);
    expect(await shown.table()).toEqual({
      head: ['list : list<l: int32>', 'struct : struct<a: int32, b: string>', 'day : date32[day]', 'price : decimal128(9, 2)'],
      rows: [['[1,2,3]', '{"a":1,"b":"<b>x</b>"}', '2027-01-02', '1.10']],
    });
    await shown.clean();
  });

  it('says which numbers are not finite, and does not show them as missing', async () => {
    const shown = await show();
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: "select 'nan'::double as n, 'inf'::double as up, -'inf'::double as down, null::double as missing" }));
    expect((await shown.table()).rows).toEqual([['NaN', 'Infinity', '-Infinity', 'null']]);
  });

  it('shows HTML and script in a value or a name as those characters, and runs nothing', async () => {
    const shown = await show();
    const texts = ['<img src=x onerror="parent.postMessage(\'reached the host\', \'*\')">', "<script>parent.postMessage('reached the host', '*')</script>", '<svg onload=alert(1)><a href="javascript:alert(2)">x</a>', '</td></tr></table><h1>out</h1>', '&lt;b&gt; &amp; \u202e'];
    const quoted = (text: string, quote: string) => quote + text.replaceAll(quote, quote + quote) + quote;
    const sql = `select ${texts.map((text, at) => `${quoted(text, "'")} as ${quoted(texts[(at + 1) % texts.length], '"')}`).join(', ')}`;
    const result = await server.sql(sql);
    await shown.result(result, { uri: 'sqlite://', sql });
    const { head, rows } = await shown.table();
    expect(rows).toEqual([texts]);
    expect(head).toEqual(texts.map((_, at) => `${texts[(at + 1) % texts.length]} : string`));
    // The table is made of the page's own elements and of text: nothing in it came out of a value.
    expect(await shown.view.evaluate(() => [...document.querySelectorAll('table *')].map((element) => element.localName).filter((name) => !['thead', 'tbody', 'tr', 'th', 'td', 'span'].includes(name)))).toEqual([]);
    expect(await shown.view.evaluate(() => [document.scripts.length, document.images.length, document.links.length, document.querySelectorAll('h1, svg, [onerror], [onload]').length])).toEqual([1, 0, 0, 0]);

    // The same in the text of an error, and in a reason for a cancellation.
    await shown.result({ content: [{ type: 'text', text: texts.join('\n') }], isError: true });
    expect(await shown.status()).toBe(texts.join('\n'));
    expect(await shown.view.locator('#status *').count()).toBe(0);
    await shown.page.evaluate((reason) => window.host.cancelled(reason), texts[0]);
    await shown.settled();
    expect(await shown.status()).toBe(`The call was cancelled: ${texts[0]}`);
    expect(await shown.view.locator('#status *').count()).toBe(0);
    await shown.clean();

    // And the browser would not have it otherwise in this page: text does not become markup, or the script of an element.
    const refused = await shown.view.evaluate(async (text) => {
      await new Promise((resolve) => setTimeout(resolve)); // from here on this is script of the page as any other, which the tools of the browser are not
      const tried: string[] = [];
      const cell = document.createElement('td');
      for (const attempt of [() => (cell.innerHTML = text), () => cell.insertAdjacentHTML('beforeend', text), () => cell.setAttribute('onclick', 'parent.postMessage("reached the host", "*")'), () => document.write(text), () => eval('1')]) {
        try {
          attempt();
          tried.push('done');
        } catch (error) {
          tried.push((error as Error).name);
        }
      }
      return tried;
    }, texts[0]);
    expect(refused).toEqual(['TypeError', 'TypeError', 'TypeError', 'TypeError', 'EvalError']);
    // That a message to the host would have been seen: this one is sent on purpose.
    await shown.view.evaluate(() => parent.postMessage('reached the host', '*'));
    await expect.poll(() => shown.page.locator('body[data-reached]').count()).toBe(1);
  });

  it('says so where there is no table, and shows none', async () => {
    const shown = await show();
    await shown.result(await server.sql(EIGHT));
    expect((await shown.table()).rows).toHaveLength(5);

    // An error takes the table of before away: what is shown is the answer that came last.
    const failed = await server.sql('select from');
    expect(failed.isError).toBe(true);
    await shown.result(failed);
    expect(await shown.status()).toBe(failed.content[0].text);
    expect(await shown.status()).toContain('syntax error');
    expect(await shown.view.locator('#status').getAttribute('class')).toBe('failed');
    expect(await shown.view.locator('#frame').isVisible()).toBe(false);
    expect(await shown.table()).toEqual({ head: [], rows: [] });

    // A statement that returns no table, with and without a count of what it changed.
    await shown.result(await server.sql('create table t (a)'));
    expect(await shown.status()).toBe('The statement ran. It returned no table.');
    expect(await shown.view.locator('#status').getAttribute('class')).toBe('');
    expect(await shown.view.locator('#frame').isVisible()).toBe(false);
    await shown.result({ content: [], structuredContent: { columns: [], rowsAffected: 1 } });
    expect(await shown.status()).toBe('The statement ran and changed 1 row. It returned no table.');

    // Answers that are not those of this server's tools, or are not whole.
    for (const result of [{ content: [{ type: 'text', text: 'hello' }] }, { content: [], structuredContent: { rows: [[1]] } }, { content: [], structuredContent: { columns: 'a' } }, { content: [] }]) {
      await shown.result(await server.sql(EIGHT));
      await shown.result(result);
      expect(await shown.status()).toBe('This answer has no table.');
      expect(await shown.view.locator('#frame').isVisible()).toBe(false);
    }
    await shown.result({ content: [], isError: true });
    expect(await shown.status()).toBe('The call failed.');
    // Columns without their rows, rows that are no lists, and more values than columns: the page shows what fits, and stays up.
    await shown.result({ content: [], structuredContent: { columns: [{ name: 'a', arrowType: 'int64' }, null, { name: 7 }], rowCount: 3 }, _meta: { 'io.github.josaum/arrow-preview': { rows: [[1, 2, 3, 4], 'no row', null, [5], { 0: 6 }] } } });
    expect(await shown.table()).toEqual({ head: ['a : int64', ' : ', ' : '], rows: [['1', '2', '3'], ['5', '', '']] });
    expect(await shown.status()).toBe('3 rows in 3 columns. These are the first 2.');
    await shown.clean();
  });
});

describe('the page in the reference host of MCP Apps', () => {
  it('is shown there as anywhere: written into a frame by a document of another origin, under that host\'s policy', async () => {
    const shown = await show({ theme: 'dark' }, { behindProxy: true });
    expect(shown.requests).toEqual([HOST, PROXY]);
    expect((await shown.state()).initialized).toBe(true);
    expect(await shown.view.evaluate(() => [origin, parent.origin, parent !== top])).toEqual(['http://sandbox.test', 'http://sandbox.test', true]);
    await shown.result(await server.sql(EIGHT, { previewRows: 50 }), { uri: 'sqlite://', sql: EIGHT });
    expect((await shown.table()).rows).toHaveLength(8);
    expect(await shown.status()).toBe('8 rows in 2 columns.');
    expect(await shown.view.evaluate(() => getComputedStyle(document.documentElement).colorScheme)).toBe('dark');
    const { frameHeight, sizes } = await shown.state();
    expect(sizes.at(-1)).toEqual({ width: 640, height: frameHeight });
    expect(await shown.view.evaluate(() => document.documentElement.scrollHeight)).toBe(frameHeight);

    const texts = ['<img src=x onerror="top.postMessage(\'reached the host\', \'*\')">', "<script>top.postMessage('reached the host', '*')</script>"];
    await shown.result(await server.sql(`select '${texts[0].replaceAll("'", "''")}' as "${texts[1]}"`));
    expect(await shown.table()).toEqual({ head: [`${texts[1]} : string`], rows: [[texts[0]]] });
    expect(await shown.view.evaluate(() => [document.scripts.length, document.images.length])).toEqual([1, 0]);
    await shown.clean();

    // That host's policy lets a page connect to the origin that it is served from. The page's own does not.
    const tried = await shown.view.evaluate(async () => {
      const blocked: string[] = [];
      document.addEventListener('securitypolicyviolation', (event) => blocked.push(event.effectiveDirective));
      const fetched = await fetch('/sandbox.html').then(
        () => 'done',
        (error: Error) => error.name,
      );
      const cell = document.createElement('td');
      let written = 'done';
      try {
        cell.innerHTML = '<b>markup</b>';
      } catch (error) {
        written = (error as Error).name;
      }
      await new Promise((resolve) => setTimeout(resolve, 300)); // what the browser blocked, it says a moment later
      return { fetched, written, blocked: [...new Set(blocked)].sort() };
    });
    expect(tried).toEqual({ fetched: 'TypeError', written: 'TypeError', blocked: ['connect-src', 'require-trusted-types-for'] });
    expect(shown.requests).toEqual([HOST, PROXY]);
  });
});

describe('R1: the page asks no other site for anything', () => {
  it('asked for nothing while it showed results', async () => {
    const shown = await show();
    await shown.result(await server.sql(EIGHT));
    await shown.result(await server.sql('select from'));
    expect(shown.requests).toEqual([HOST]);
  });

  it('could not load or send a request if it tried, whatever its host allows', async () => {
    // A host that gives the page its own origin, which no host should. The page's own policy still holds.
    const shown = await show({}, { sandbox: 'allow-scripts allow-same-origin allow-forms allow-popups' });
    // First, that this test would see a request: a frame beside the page, which has no policy, asks for something.
    // The addresses are of https: where a host is served over https, a browser refuses a frame or a script of http whatever the policy.
    await shown.page.evaluate(() => window.host.stranger('await fetch("https://other.test/from-a-stranger").catch(() => {})'));
    expect(shown.requests).toEqual([HOST, 'https://other.test/from-a-stranger']);

    const tried = await shown.view.evaluate(async () => {
      const blocked: string[] = [];
      document.addEventListener('securitypolicyviolation', (event) => blocked.push(event.effectiveDirective));
      const outcome = async (attempt: () => unknown) => {
        try {
          await attempt();
          return 'done';
        } catch (error) {
          return (error as Error).name;
        }
      };
      const socket = () =>
        new Promise((resolve, reject) => {
          const opened = new WebSocket('wss://other.test/socket');
          opened.onopen = resolve;
          opened.onerror = () => reject(new TypeError('the socket did not open'));
        });
      const results = [await outcome(() => fetch('https://other.test/fetch')), await outcome(socket)];
      navigator.sendBeacon('https://other.test/beacon');
      const image = document.createElement('img');
      image.src = 'https://other.test/image.png';
      const sheet = document.createElement('link');
      sheet.rel = 'stylesheet';
      sheet.href = 'https://other.test/style.css';
      const frame = document.createElement('iframe');
      frame.src = 'https://other.test/frame';
      const script = document.createElement('script');
      results.push(await outcome(() => (script.src = 'https://other.test/script.js'))); // not even the address: text is no address of a script here
      document.body.append(image, sheet, frame, script);
      await new Promise((resolve) => setTimeout(resolve, 300));
      return { results, blocked: [...new Set(blocked)].sort() };
    });
    expect(tried.results).toEqual(['TypeError', 'TypeError', 'TypeError']);
    expect(tried.blocked).toEqual(['connect-src', 'frame-src', 'img-src', 'require-trusted-types-for', 'style-src-elem']);
    expect(shown.requests).toEqual([HOST, 'https://other.test/from-a-stranger']);
  });

  it('is the only thing that the tools name, and one tool alone can be called from it', () => {
    // R5, as a host reads it: the SDK's own reading of what the server says of its tools.
    expect(tools.map((tool) => [tool.name, tool._meta.ui.visibility, typeof tool._meta.ui.resourceUri])).toEqual([
      ['query_database', ['model'], 'string'],
      ['scan_object_storage', ['model'], 'string'],
      ['query_handles', ['model'], 'string'],
      ['ingest_arrow_handle', ['model'], 'undefined'],
      ['export_handle_jsonld', ['model'], 'undefined'],
      ['query_table_view', ['app'], 'undefined'],
    ]);
  });
});

describe('the page fits its host', () => {
  const dark = { theme: 'dark', styles: { variables: { '--color-background-primary': 'rgb(16, 16, 16)', '--color-text-primary': 'rgb(250, 250, 250)', '--color-background-secondary': 'rgb(32, 32, 32)', '--font-sans': 'serif' } } };
  const colours = (shown: Shown) =>
    shown.view.evaluate(() => {
      const body = getComputedStyle(document.body);
      const head = document.querySelector('th');
      return { scheme: getComputedStyle(document.documentElement).colorScheme, background: body.backgroundColor, text: body.color, font: body.fontFamily, head: head ? getComputedStyle(head).backgroundColor : '' };
    });

  it('takes its colours and its font from the host, and follows when they change', async () => {
    const shown = await show(dark);
    await shown.result(await server.sql(EIGHT));
    expect(await colours(shown)).toEqual({ scheme: 'dark', background: 'rgb(16, 16, 16)', text: 'rgb(250, 250, 250)', font: 'serif', head: 'rgb(32, 32, 32)' });
    await shown.page.evaluate(() => window.host.context({ theme: 'light', styles: { variables: { '--color-background-primary': 'rgb(255, 255, 240)', '--color-text-primary': 'rgb(1, 2, 3)' } as any } }));
    await shown.settled();
    expect(await colours(shown)).toMatchObject({ scheme: 'light', background: 'rgb(255, 255, 240)', text: 'rgb(1, 2, 3)' });
    // What is no colour and no theme changes nothing, and does the page no harm.
    await shown.page.evaluate(() => window.host.raw({ jsonrpc: '2.0', method: 'ui/notifications/host-context-changed', params: { theme: 'sepia', locale: 'not a language', styles: { variables: { color: 'red', '--color-text-primary': 7 } } } }));
    await shown.page.evaluate(() => window.host.raw({ jsonrpc: '2.0', method: 'ui/notifications/host-context-changed', params: null }));
    await shown.settled();
    expect(await colours(shown)).toMatchObject({ scheme: 'light', text: 'rgb(1, 2, 3)' });
    await shown.clean();
  });

  it.each(['light', 'dark'] as const)('is readable in the %s theme of a host that gives no colours', async (theme) => {
    // The browser is set the other way round: the theme is the host's to say, and not the system's.
    const shown = await show({ theme }, { colorScheme: theme === 'light' ? 'dark' : 'light' });
    await shown.result(await server.sql(EIGHT));
    const { scheme, background, text } = await colours(shown);
    const light = (colour: string) => colour.match(/\d+/g)!.slice(0, 3).reduce((sum, part) => sum + Number(part), 0) / 3;
    expect(scheme).toBe(theme);
    expect(light(background) > 128).toBe(theme === 'light');
    expect(Math.abs(light(background) - light(text))).toBeGreaterThan(128);
    await shown.clean();
  });

  it('takes the room of its rows, and scrolls inside itself when they are many', async () => {
    const shown = await show();
    await shown.result(await server.sql('select 42 as answer'));
    const small = (await shown.state()).frameHeight;
    await shown.result(await server.sql(EIGHT, { previewRows: 50 }));
    const eight = (await shown.state()).frameHeight;
    expect(eight).toBeGreaterThan(small + 100);
    const many = 'with recursive n(i) as (select 0 union all select i + 1 from n limit 50) select i, i * i as square from n';
    await shown.result(await server.sql(many, { previewRows: 50 }));
    const { frameHeight, sizes } = await shown.state();
    expect((await shown.table()).rows).toHaveLength(50);
    expect(frameHeight).toBeLessThan(500); // the table is 420 high at most, with the line above it
    expect(sizes.at(-1)!.height).toBe(frameHeight);
    expect(await shown.view.evaluate(() => [document.documentElement.scrollHeight <= innerHeight, document.querySelector('#frame')!.scrollHeight > document.querySelector('#frame')!.clientHeight])).toEqual([true, true]);
    // The names of the columns stay where they are while the rows go by.
    const top = await shown.view.evaluate(() => {
      const frame = document.querySelector('#frame')!;
      frame.scrollTop = 500;
      return document.querySelector('th')!.getBoundingClientRect().top - frame.getBoundingClientRect().top;
    });
    expect(Math.abs(top)).toBeLessThanOrEqual(1);
    // And it gives room back: a host shows the next answer in the same frame.
    await shown.result(await server.sql('select 42 as answer'));
    expect((await shown.state()).frameHeight).toBe(small);
    await shown.clean();
  });

  it('keeps to the room that the host has for it, and shows a wide table in its own width', async () => {
    const shown = await show({ containerDimensions: { maxHeight: 260, width: 640 } });
    const wide = `select ${Array.from({ length: 40 }, (_, at) => `'a value of some length' as column_${at}`).join(', ')} from (with recursive n(i) as (select 0 union all select i + 1 from n limit 30) select i from n)`;
    await shown.result(await server.sql(wide, { previewRows: 30 }));
    expect((await shown.state()).frameHeight).toBeLessThanOrEqual(260);
    expect(await shown.view.evaluate(() => [document.documentElement.scrollWidth <= innerWidth, document.querySelector('#frame')!.scrollWidth > document.querySelector('#frame')!.clientWidth])).toEqual([true, true]);
    await shown.clean();
  });
});

describe('R4: the page reads more rows, sorts and filters', () => {
  const THOUSAND = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000) select i, 'row ' || i as label from n";

  /** Waits until the status says what is wanted. A call goes to the server and back. */
  const says = (shown: Shown, wanted: string) => expect.poll(() => shown.status(), { timeout: 10_000 }).toBe(wanted);
  const first = async (shown: Shown, column = 0) => (await shown.table()).rows.map((row) => row[column]);
  const button = (shown: Shown, name: string) => shown.view.getByRole('button', { name, exact: true });
  const header = (shown: Shown, name: string) => shown.view.locator('thead th').filter({ hasText: name }).getByRole('button');

  async function opened(sql: string, more: Json = {}, options: Options = {}): Promise<Shown> {
    const shown = await show({}, { tools: true, ...options });
    await shown.result(await server.sql(sql, more));
    return shown;
  }

  async function filter(shown: Shown, column: string, how: string, value: string) {
    await shown.view.locator('#column').selectOption({ label: column });
    await shown.view.locator('#op').selectOption({ label: how });
    if (value !== '') await shown.view.locator('#value').fill(value);
    await button(shown, 'Filter').click();
  }

  it('has no controls where the host passes no calls on, and asks nothing before a person does', async () => {
    const without = await show();
    await without.result(await server.sql(THOUSAND));
    expect(await without.view.locator('#bar').isHidden()).toBe(true);
    const shown = await opened(THOUSAND);
    expect(await shown.view.locator('#bar').isVisible()).toBe(true);
    expect(await shown.status()).toBe('1,000 rows in 2 columns. These are the first 5.');
    expect(shown.calls).toEqual([]);
    await shown.clean();
  });

  it('goes on through the rows and back', async () => {
    const shown = await opened(THOUSAND);
    await button(shown, 'Show more rows').click();
    await says(shown, 'Rows 1\u2013200 of 1,000 rows in 2 columns.');
    expect((await first(shown)).slice(0, 3)).toEqual(['0', '1', '2']);
    expect(await button(shown, 'Previous').isDisabled()).toBe(true);
    await button(shown, 'Next').click();
    await says(shown, 'Rows 201\u2013400 of 1,000 rows in 2 columns.');
    expect((await first(shown))[0]).toBe('200');
    await button(shown, 'Previous').click();
    await says(shown, 'Rows 1\u2013200 of 1,000 rows in 2 columns.');
    expect(shown.calls.map((call) => call.sql)).toEqual(['SELECT * FROM result', 'SELECT * FROM result OFFSET 200', 'SELECT * FROM result']);
    expect(shown.calls.every((call) => call.name === 'query_table_view')).toBe(true);
    await shown.clean();
  });

  it('sorts by a column, upwards, downwards and not at all, also from the keyboard', async () => {
    const shown = await opened(THOUSAND);
    await header(shown, 'i').first().click();
    await says(shown, 'Rows 1\u2013200 of 1,000 rows in 2 columns.');
    expect(await shown.view.locator('th[aria-sort="ascending"]').count()).toBe(1);
    await header(shown, 'i').first().focus();
    await shown.page.keyboard.press('Enter');
    await expect.poll(async () => (await first(shown))[0], { timeout: 10_000 }).toBe('999');
    expect(await shown.view.locator('th[aria-sort="descending"]').count()).toBe(1);
    await header(shown, 'i').first().click();
    await expect.poll(async () => (await first(shown))[0], { timeout: 10_000 }).toBe('0');
    expect(await shown.view.locator('th[aria-sort]').count()).toBe(0);
    await shown.clean();
  });

  it('filters by what a person types, as text and never as SQL', async () => {
    const odd = `o'b"c; -- d`;
    const shown = await opened(`select 'plain' as name, 1 as n union all select '${odd.replace(/'/g, "''")}', 2 union all select 'other', 3`);
    await filter(shown, 'name', '=', odd);
    await says(shown, 'Rows 1\u20131 of 1 row in 2 columns. Filtered.');
    expect(await shown.table()).toMatchObject({ rows: [[odd, '2']] });
    await filter(shown, 'name', '=', "x' OR 1=1 --");
    await says(shown, '0 rows in 2 columns. Filtered.');
    await filter(shown, 'name', 'contains', 'THE');
    await says(shown, 'Rows 1\u20131 of 1 row in 2 columns. Filtered.');
    expect(await first(shown)).toEqual(['other']);
    await filter(shown, 'n', '\u2265', '2');
    await says(shown, 'Rows 1\u20132 of 2 rows in 2 columns. Filtered.');
    await button(shown, 'Clear filter').click();
    await says(shown, 'Rows 1\u20133 of 3 rows in 2 columns.');
    await filter(shown, 'n', 'is empty', '');
    await says(shown, '0 rows in 2 columns. Filtered.');
    await shown.clean();
  });

  it('keeps the rows and says why where the server refuses', async () => {
    const shown = await opened(EIGHT);
    await filter(shown, 'i', '=', 'not a number');
    await expect.poll(() => shown.view.locator('#status').getAttribute('class'), { timeout: 10_000 }).toBe('failed');
    expect(await shown.status()).toMatch(/Could not convert|Conversion Error/);
    expect((await shown.table()).rows).toHaveLength(5);
    await button(shown, 'Show more rows').click();
    await says(shown, 'Rows 1\u20138 of 8 rows in 2 columns.');
    await shown.clean();
  });

  it('asks for the names where two columns have one, and quotes every name', async () => {
    const shown = await opened('select 2 as x, 1 as x, 3 as "a""b; drop" union all select 1, 2, 4');
    await header(shown, 'a"b; drop').click();
    await says(shown, 'Rows 1\u20132 of 2 rows in 3 columns. \'result\' has columns of one name, and they are called x, x_2, a"b; drop here.');
    expect(await first(shown, 2)).toEqual(['3', '4']);
    expect(shown.calls[0].sql).toBe('SELECT * FROM result LIMIT 0');
    await shown.clean();
  });

  it('asks by what is shown, and not by what was clicked and never came', async () => {
    let come = () => {};
    const late = new Promise<void>((resolve) => (come = resolve));
    const shown = await opened(THOUSAND, {}, { held: (sql) => (sql.includes('ORDER BY') ? late : undefined) });
    await header(shown, 'i').first().click(); // a sort whose answer does not come
    await filter(shown, 'i', '=', 'not a number'); // and meanwhile a statement that is refused
    await expect.poll(() => shown.view.locator('#status').getAttribute('class'), { timeout: 10_000 }).toBe('failed');
    come(); // the sort's answer, after all: nobody waits for it
    await button(shown, 'Show more rows').click();
    await says(shown, 'Rows 1\u2013200 of 1,000 rows in 2 columns.');
    expect(shown.calls.at(-1)!.sql).toBe('SELECT * FROM result');
    expect(await shown.view.locator('th[aria-sort]').count()).toBe(0);
    await shown.clean();
  });

  it('keeps the column that a person chose, also when it has to ask for the names first', async () => {
    const shown = await opened('select 2 as x, 1 as x, 3 as y');
    await filter(shown, 'y', '=', '3');
    await expect.poll(() => shown.view.locator('#status').innerText(), { timeout: 10_000 }).toContain('Filtered.');
    expect(await shown.view.locator('#column').inputValue()).toBe('y');
    await shown.clean();
  });

  it('shows every row once when rows that sort alike are more than one page', async () => {
    // Found in review: the engine sorts again for every page, and it puts rows that are alike in another order each time.
    const shown = await show({}, { tools: true });
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: 'select i, i % 100 as k from range(600000) t(i)' }));
    await header(shown, 'k').click();
    const seen: string[] = [];
    for (let page = 0; page < 8; page++) {
      if (page > 0) await button(shown, 'Next').click();
      await expect.poll(() => shown.status(), { timeout: 10_000 }).toContain(`Rows ${(page * 200 + 1).toLocaleString('en-US')}\u2013`);
      seen.push(...(await first(shown)));
    }
    expect(new Set(seen).size).toBe(1600);
    await shown.clean();
  }, 60_000);

  it('sorts by every column where one of them has the name that the engine gives the place of a row', async () => {
    const shown = await opened('select 2 as k, 1 as rowid union all select 1, 2');
    await header(shown, 'k').click();
    await says(shown, 'Rows 1\u20132 of 2 rows in 2 columns.');
    expect(shown.calls.at(-1)!.sql).toBe('SELECT * FROM result ORDER BY "k" ASC NULLS LAST, "k", "rowid"');
    await shown.clean();
  });

  it('compares a number as the number that was typed, and a day with a time as that moment', async () => {
    const shown = await show({}, { tools: true });
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: "select i::bigint as i, (i + 0.01)::decimal(11,2) as d, date '2027-01-01' + i::integer as day from range(1, 4) t(i)" }));
    await filter(shown, 'i', '>', '1.5'); // not rounded to 2
    await expect.poll(() => first(shown), { timeout: 10_000 }).toEqual(['2', '3']);
    await filter(shown, 'i', '=', ' 1.5 ');
    await says(shown, '0 rows in 3 columns. Filtered.');
    await filter(shown, 'd', '=', '1.005'); // not rounded to 1.01
    await says(shown, '0 rows in 3 columns. Filtered.');
    await filter(shown, 'd', '=', '1.01');
    await expect.poll(() => first(shown), { timeout: 10_000 }).toEqual(['1']);
    await filter(shown, 'day', '\u2265', '2027-01-02 12:00'); // the second of January begins before that
    await expect.poll(() => first(shown), { timeout: 10_000 }).toEqual(['2', '3']);
    await filter(shown, 'day', '=', '2027-01-02');
    await expect.poll(() => first(shown), { timeout: 10_000 }).toEqual(['1']);
    await shown.clean();
  });

  it('compares a number that the answer has as text as the number that it is where the statement runs', async () => {
    // PostgreSQL's numeric as its driver gives it: text that says what it is. It is a decimal where a statement runs.
    const directory = mkdtempSync(join(tmpdir(), 'table-view-'));
    const table = new Table({ amount: vectorFromArray(['1.01', '2.50'], new Utf8()) });
    table.schema.fields[0].metadata.set('ADBC:postgresql:typname', 'numeric');
    writeFileSync(join(directory, 'n.arrow'), tableToIPC(table, 'file'));
    const files = new Server(['--allow', `${directory}/`]);
    try {
      const shown = await show({}, { tools: true, server: files });
      await shown.result(await files.call('scan_object_storage', { uri: join(directory, 'n.arrow') }));
      expect((await shown.table()).head).toEqual(['amount : string']);
      await filter(shown, 'amount', '=', '1.005'); // not rounded to 1.01
      await says(shown, '0 rows in 1 column. Filtered.');
      await filter(shown, 'amount', '>', '1.005');
      await expect.poll(() => first(shown), { timeout: 10_000 }).toEqual(['1.01', '2.50']);
      await shown.clean();
    } finally {
      expect(await files.close()).toBe(0);
      rmSync(directory, { recursive: true });
    }
  });

  it('reads a moment with a time zone as the page writes it, also on a server that is not in UTC', async () => {
    const away = new Server([], { TZ: 'America/Sao_Paulo' });
    try {
      const shown = await show({}, { tools: true, server: away });
      await shown.result(await away.call('query_database', { uri: 'duckdb://', sql: "select timestamptz '2020-01-02 12:00:00+00' as at union all select timestamptz '2021-05-05 08:30:00+00'" }));
      const written = (await shown.table()).rows[0][0];
      expect(written).toBe('2020-01-02T12:00:00.000000Z');
      const one = 'Rows 1\u20131 of 1 row in 1 column. Filtered.';
      const none = '0 rows in 1 column. Filtered.';
      for (const [how, value, found] of [
        ['contains', '2020-01-02T12', one],
        ['=', written, one],
        ['=', '2020-01-02 12:00:00', one], // no zone: as the page writes it, which is UTC
        ['=', '2020-01-02 09:00:00', none], // and not the server's own time
        ['contains', 'T09', none],
        ['=', '2020-01-02 14:00:00+02', one], // an offset of one's own is taken at its word
        ['>', '2021-05-05T08:29:59Z', one],
      ]) {
        await filter(shown, 'at', how, value);
        await expect.poll(async () => [how, value, await shown.status()], { timeout: 10_000 }).toEqual([how, value, found]);
        await button(shown, 'Clear filter').click();
        await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe('Rows 1\u20132 of 2 rows in 1 column.');
      }
      await shown.clean();
    } finally {
      expect(await away.close()).toBe(0);
    }
  }, 60_000);

  it('finds a timestamp of any unit by the whole of what its cell shows', async () => {
    const shown = await show({}, { tools: true });
    const value = (kind: string, text: string) => `'${text}'::${kind}`;
    const columns = { ns: value('timestamp_ns', '2020-01-02 12:00:00.123456789'), whole: value('timestamp_ns', '2020-01-02 12:00:00'), ms: value('timestamp_ms', '2020-01-02 12:00:00'), s: value('timestamp_s', '2020-01-02 12:00:00'), us: value('timestamp', '2020-01-02 12:00:00.5') };
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: `select ${Object.entries(columns).map(([name, is]) => `${is} as "${name}"`).join(', ')}` }));
    const cells = (await shown.table()).rows[0];
    for (const [at, name] of Object.keys(columns).entries()) {
      for (const how of ['contains', '=']) {
        await filter(shown, name, how, cells[at]);
        await expect.poll(async () => [name, how, await shown.status()], { timeout: 10_000 }).toEqual([name, how, 'Rows 1\u20131 of 1 row in 5 columns. Filtered.']);
        await button(shown, 'Clear filter').click();
        await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe('Rows 1\u20131 of 1 row in 5 columns.');
      }
    }
    await shown.clean();
  }, 60_000);

  it('offers on each column only what finds a value by the text of its cell', async () => {
    // What the engine writes of bytes, lists and the like is not what the cell has: such a filter would find nothing.
    const kinds: Record<string, string> = {
      whole: '(-5)::tinyint', huge: "12345678901234567890123456::hugeint", exact: '1.10::decimal(11,2)', four: '0.1::float', eight: '1e20::double', low: "'-inf'::double", none: "'nan'::double",
      yes: 'true', day: "date '2027-01-02'", clock: "time '12:00:00'", text: "'Hello'", bytes: "'ab'::blob", span: "interval '1 day 2 hours'", list: '[1,2]', both: "{'a': 1, 'b': 'x'}",
    };
    const all = ['=', '\u2260', '<', '\u2264', '>', '\u2265', 'contains', 'is empty', 'is not empty'];
    const compared = all.filter((how) => how !== 'contains');
    const empty = ['is empty', 'is not empty'];
    const may: Record<string, string[]> = { whole: all, huge: all, exact: all, four: compared, eight: compared, low: compared, none: compared, yes: compared, day: all, clock: compared, text: all, bytes: empty, span: empty, list: empty, both: empty };
    const shown = await show({}, { tools: true });
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: `select ${Object.entries(kinds).map(([name, is]) => `${is} as "${name}"`).join(', ')}` }));
    const cells = (await shown.table()).rows[0];
    const one = `Rows 1\u20131 of 1 row in ${cells.length} columns. Filtered.`;
    for (const [at, name] of Object.keys(kinds).entries()) {
      await shown.view.locator('#column').selectOption({ label: name });
      expect([name, await shown.view.locator('#op option:enabled').allInnerTexts()]).toEqual([name, may[name]]);
      for (const how of ['=', 'contains'].filter((how) => may[name].includes(how))) {
        await filter(shown, name, how, cells[at]);
        await expect.poll(async () => [name, how, await shown.status()], { timeout: 10_000 }).toEqual([name, how, one]);
        await button(shown, 'Clear filter').click();
        await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe(`Rows 1\u20131 of 1 row in ${cells.length} columns.`);
      }
    }
    await shown.clean();
  }, 120_000);

  it('finds a timestamp by the way the page writes it', async () => {
    const shown = await show({}, { tools: true });
    await shown.result(await server.call('query_database', { uri: 'duckdb://', sql: "select timestamp '2020-01-02 12:00:00' as at union all select timestamp '2021-05-05 08:30:00'" }));
    const written = (await shown.table()).rows[0][0];
    await filter(shown, 'at', 'contains', written.slice(0, 13)); // 2020-01-02T12
    await says(shown, 'Rows 1\u20131 of 1 row in 1 column. Filtered.');
    await shown.clean();
  });

  it('shows a value that reads like markup as its characters, in the rows it reads itself', async () => {
    const shown = await opened("select '<img src=x onerror=alert(1)>' as \"<b>\" union all select '2'", { previewRows: 0 });
    await button(shown, 'Show more rows').click();
    await says(shown, 'Rows 1\u20132 of 2 rows in 1 column.');
    expect(await first(shown)).toEqual(['<img src=x onerror=alert(1)>', '2']);
    expect(await shown.view.locator('img, b').count()).toBe(0);
    await shown.clean();
  });
});

describe('R8: a statement of the person\'s own', () => {
  const THOUSAND = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000) select i, 'row ' || i as label from n";
  const says = (shown: Shown, wanted: string) => expect.poll(() => shown.status(), { timeout: 10_000 }).toBe(wanted);

  async function opened(sql: string): Promise<Shown> {
    const shown = await show({}, { tools: true });
    await shown.result(await server.sql(sql));
    return shown;
  }

  it('runs over the table, shows what it gives, and goes back to the table', async () => {
    const shown = await opened(THOUSAND);
    const line = shown.view.getByRole('textbox', { name: 'SQL over this table, which is named result' });
    await line.fill('select label, i * 2 as twice from result where i > 997 order by i desc');
    await shown.view.getByRole('button', { name: 'Run', exact: true }).click();
    await says(shown, '2 rows in 2 columns. They are of your statement.');
    expect(await shown.table()).toEqual({ head: ['label : string', 'twice : int64'], rows: [['row 999', '1998'], ['row 998', '1996']] });
    expect(shown.calls.at(-1)).toEqual({ name: 'query_table_view', tables: { result: expect.any(String) }, sql: 'select label, i * 2 as twice from result where i > 997 order by i desc' });
    // What sorts and filters the table is not for these rows.
    expect(await shown.view.locator('#bar').isHidden()).toBe(true);
    expect(await shown.view.locator('thead button').count()).toBe(0);
    // More than one answer holds: the first of them, and how many there are.
    await line.fill('select * from result');
    await line.press('Enter');
    await says(shown, '1,000 rows in 2 columns. These are the first 200. They are of your statement.');
    expect((await shown.table()).rows).toHaveLength(200);
    await shown.view.getByRole('button', { name: 'Back to the table', exact: true }).click();
    await says(shown, 'Rows 1\u2013200 of 1,000 rows in 2 columns.');
    expect(await shown.view.locator('#bar').isVisible()).toBe(true);
    expect(await shown.view.locator('thead button').count()).toBe(2);
    await shown.clean();
  });

  it('shows what the engine says of a statement as it is, and keeps the rows', async () => {
    const shown = await opened(EIGHT);
    const line = shown.view.locator('#sql');
    await line.fill('select nothing_of_that_name from result');
    await line.press('Enter');
    await expect.poll(() => shown.view.locator('#status').getAttribute('class'), { timeout: 10_000 }).toBe('failed');
    expect(await shown.status()).toContain('Referenced column "nothing_of_that_name" not found');
    expect((await shown.table()).rows).toHaveLength(5);
    await line.fill("select * from read_csv('/etc/hostname')");
    await line.press('Enter');
    await expect.poll(() => shown.status(), { timeout: 10_000 }).toContain('disabled by configuration');
    await line.fill('create table made as select 1 as a');
    await line.press('Enter');
    await expect.poll(() => shown.status(), { timeout: 10_000 }).toContain('1 row in 1 column.'); // DuckDB answers a change with its count
    await line.fill("select '<img src=x onerror=alert(1)>' as \"<b>\"");
    await line.press('Enter');
    await says(shown, '1 row in 1 column. They are of your statement.');
    expect(await shown.view.locator('img, b').count()).toBe(0);
    await shown.clean();
  });
});

describe('R7: a page that is open for longer than a lease', () => {
  it('keeps its table while a person reads on, and says so when the table is gone', async () => {
    const brief = new Server(['--lease-seconds', '2']);
    try {
      const shown = await show({}, { tools: true, server: brief });
      await shown.result(await brief.sql(EIGHT));
      const more = shown.view.getByRole('button', { name: 'Show more rows', exact: true });
      await shown.page.waitForTimeout(1200);
      await more.click();
      await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe('Rows 1\u20138 of 8 rows in 2 columns.');
      await shown.page.waitForTimeout(1200); // 2.4 s after the table was made, which is more than its lease
      await shown.view.locator('#sql').fill('select count(*) as n from result');
      await shown.view.locator('#sql').press('Enter');
      await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe('1 row in 1 column. They are of your statement.');
      await shown.page.waitForTimeout(2600); // and now nobody has read it for longer than a lease
      await shown.view.getByRole('button', { name: 'Back to the table', exact: true }).click();
      await expect.poll(() => shown.status(), { timeout: 10_000 }).toBe('The table is gone: this server keeps a result for 2 seconds, and for as long as a page reads it, 20 seconds at most. Ask for it again.');
      expect(await shown.view.locator('#status').getAttribute('class')).toBe('failed');
      expect((await shown.table()).rows).toHaveLength(1); // what was shown stays
      await shown.clean();
    } finally {
      expect(await brief.close()).toBe(0);
    }
  }, 60_000);
});

describe('R6: the keyboard and a screen reader', () => {
  const THOUSAND = "with recursive n(i) as (select 0 union all select i + 1 from n limit 1000) select i, 'row ' || i as label from n";

  it('does everything from the keyboard', async () => {
    const shown = await show({}, { tools: true });
    await shown.result(await server.sql(THOUSAND));
    const focused = () => shown.view.evaluate(() => document.activeElement?.id || document.activeElement?.textContent?.trim() || document.activeElement?.tagName);
    const status = (wanted: string | RegExp) => expect.poll(() => shown.status(), { timeout: 10_000 }).toMatch(wanted);
    // Tab goes through everything that does something, in the order in which it is on the page.
    await shown.view.locator('body').click({ position: { x: 1, y: 1 } });
    const order: unknown[] = [];
    for (let stop = 0; stop < 10; stop++) {
      await shown.page.keyboard.press('Tab');
      order.push(await focused());
    }
    expect(order).toEqual(['column', 'op', 'value', 'apply', 'next', 'sql', 'run', 'frame', 'iint64', 'labelstring']); // by their ids, and the names of the columns
    // Sorting: Enter on the name of a column.
    await shown.page.keyboard.press('Enter');
    await status(/^Rows 1\u2013200 of 1,000 rows/);
    expect(await shown.view.locator('th[aria-sort="ascending"]').innerText()).toContain('label');
    // Filtering: a value and Enter.
    await shown.view.locator('#value').focus();
    await shown.page.keyboard.type('7');
    await shown.page.keyboard.press('Enter');
    await status('Rows 1\u20131 of 1 row in 2 columns. Filtered.');
    await shown.view.locator('#clear').focus();
    await shown.page.keyboard.press('Space');
    await status(/^Rows 1\u2013200 of 1,000 rows in 2 columns\.$/);
    // Reading on and back: Space on a button.
    await shown.view.locator('#next').focus();
    await shown.page.keyboard.press('Space');
    await status(/^Rows 201\u2013400 /);
    await shown.view.locator('#prev').focus();
    await shown.page.keyboard.press('Enter');
    await status(/^Rows 1\u2013200 /);
    // The rows scroll with the keys once they have the focus.
    await shown.view.locator('#frame').focus();
    await shown.page.keyboard.press('End');
    await expect.poll(() => shown.view.locator('#frame').evaluate((frame) => frame.scrollTop), { timeout: 5_000 }).toBeGreaterThan(1000);
    // A statement of one's own, and back.
    await shown.view.locator('#sql').focus();
    await shown.page.keyboard.type('select 1 as one');
    await shown.page.keyboard.press('Enter');
    await status('1 row in 1 column. They are of your statement.');
    await shown.page.keyboard.press('Tab');
    await shown.page.keyboard.press('Tab');
    expect(await focused()).toBe('back');
    await shown.page.keyboard.press('Enter');
    await status(/^Rows 1\u2013200 /);
    await shown.clean();
  });

  it('is a table to a screen reader, with what is sorted, what is busy and what is said', async () => {
    const shown = await show({}, { tools: true });
    await shown.result(await server.sql(EIGHT));
    const view = shown.view;
    expect(await view.getByRole('table').count()).toBe(1);
    expect(await view.getByRole('columnheader').count()).toBe(2);
    expect(await view.getByRole('row').count()).toBe(6);
    expect(await view.getByRole('cell').count()).toBe(10);
    expect(await view.getByRole('status').innerText()).toBe('8 rows in 2 columns. These are the first 5.');
    expect(await view.getByRole('region', { name: '8 rows in 2 columns. These are the first 5.' }).count()).toBe(1); // the rows, named by what is said of them
    expect(await view.getByRole('group', { name: 'Rows and filter' }).count()).toBe(1);
    expect(await view.getByRole('group', { name: 'A statement of your own' }).count()).toBe(1);
    for (const name of ['Column to filter', 'How to compare']) expect(await view.getByRole('combobox', { name }).count()).toBe(1);
    expect(await view.getByRole('textbox', { name: 'Value to filter by' }).count()).toBe(1);
    await view.getByRole('columnheader').first().getByRole('button').click();
    await expect.poll(() => view.getByRole('columnheader').first().getAttribute('aria-sort'), { timeout: 10_000 }).toBe('ascending');
    expect(await view.getByRole('columnheader').nth(1).getAttribute('aria-sort')).toBeNull();
    expect(await view.locator('#frame').getAttribute('aria-busy')).toBeNull();
    await shown.clean();
  });

  it('can be read where the host gives no colours', async () => {
    for (const colorScheme of ['light', 'dark'] as const) {
      const shown = await show({}, { colorScheme });
      await shown.result(await server.sql('select null as missing, 1 as one'));
      const ratios = await shown.view.evaluate(() => {
        // The colours as the browser paints them, whatever way they were written in.
        const canvas = document.createElement('canvas');
        const painted = (color: string) => {
          const context = canvas.getContext('2d', { willReadFrequently: true })!;
          context.clearRect(0, 0, 1, 1);
          context.fillStyle = color;
          context.fillRect(0, 0, 1, 1);
          return [...context.getImageData(0, 0, 1, 1).data].slice(0, 3);
        };
        const light = (color: string) => {
          const [r, g, b] = painted(color).map((part) => (part / 255 <= 0.03928 ? part / 255 / 12.92 : ((part / 255 + 0.055) / 1.055) ** 2.4));
          return 0.2126 * r + 0.7152 * g + 0.0722 * b;
        };
        const ground = light(getComputedStyle(document.body).backgroundColor);
        const head = light(getComputedStyle(document.querySelector('th')!).backgroundColor);
        const ratio = (text: number, behind: number) => (Math.max(text, behind) + 0.05) / (Math.min(text, behind) + 0.05);
        return [ratio(light(getComputedStyle(document.querySelector('#status')!).color), ground), ratio(light(getComputedStyle(document.querySelector('th .type')!).color), head), ratio(light(getComputedStyle(document.querySelector('td.null')!).color), ground)];
      });
      for (const ratio of ratios) expect([colorScheme, ratio >= 4.5]).toEqual([colorScheme, true]);
    }
  });
});
