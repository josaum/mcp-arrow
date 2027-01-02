import { useCallback, useEffect, useRef, useState } from 'react';
import { exportSession, importSession, Session, type Era, type Question, type Target, type WireRecord } from '../session';
import { Inspector } from './Inspector';
import { Architecture, Ecosystem, Hero, Integrations, NavBar, Quickstart, type Theme } from './Landing';
import { Sequence } from './Sequence';
import { SizeLab } from './SizeLab';
import { fmt } from './format';

const HOSTED = import.meta.env.VITE_HOSTED === '1';
const REPO = 'https://github.com/josaum/mcp-arrow';

const PRESETS: { label: string; id: string; args: string }[] = [
  { label: 'Query 60 orders (Table)', id: 'columns:query', args: '{"rows":60}' },
  { label: 'Query 500 orders', id: 'columns:query', args: '{"rows":500}' },
  { label: 'Summarize (Columns in)', id: 'columns:summarize', args: '{"rows":200}' },
  { label: 'Progress (4 shards)', id: 'tool:rebuild_index', args: '{"steps":4}' },
  { label: 'Elicitation (Refund)', id: 'tool:refund_order', args: '{"order_id":40007}' },
];

export function App() {
  const [, redraw] = useState(0);
  const [theme, setTheme] = useState<Theme>('system');
  const [era, setEra] = useState<Era>('modern');
  const [target, setTarget] = useState<Target>({ kind: 'demo', lz4: false });
  const [url, setUrl] = useState('http://localhost:3001/mcp');
  const [choice, setChoice] = useState<'demo' | 'http'>('demo');
  const [session, setSession] = useState<Session>();
  const [imported, setImported] = useState<WireRecord[]>();
  const [picked, setPicked] = useState<number>();
  const [action, setAction] = useState('');
  const [args, setArgs] = useState('');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('');
  const [note, setNote] = useState('');
  const file = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (theme === 'system') delete document.documentElement.dataset.theme;
    else document.documentElement.dataset.theme = theme;
  }, [theme]);

  const cycleTheme = () => setTheme((t) => (t === 'system' ? 'light' : t === 'light' ? 'dark' : 'system'));

  useEffect(() => {
    const s = new Session(target, era, () => redraw((n) => n + 1));
    setSession(s); setPicked(undefined); setNotice(''); setNote(''); setBusy(false); setImported(undefined);
    let live = true;
    void s.open().then(async () => {
      if (!live || s.status !== 'ready') return;
      const first = s.actions[0];
      setAction(first.id); setArgs(first.args);
      if (target.kind === 'demo') { // open on a real table, not an empty screen
        const said = await s.run(first.id, first.args).catch(() => {});
        if (live) setNote(said || '');
        if (live) setPicked(s.recorder.records.findLast((r) => r.layout === 'table')?.n);
      }
    });
    return () => { live = false; void s.dispose(); };
  }, [era, target]);

  const records = imported ?? session?.recorder.records ?? [];
  const record = records.find((r) => r.n === picked) ?? records.at(-1);
  const current = session?.actions.find((a) => a.id === action);
  const ready = session?.status === 'ready';

  const runAction = useCallback(async (actionId: string, argsText: string) => {
    if (!session) return;
    setAction(actionId); setArgs(argsText);
    setBusy(true); setNotice(''); setNote(''); setImported(undefined); setPicked(undefined);
    try { setNote(await session.run(actionId, argsText) || ''); } catch (e) { setNotice((e as Error).message); }
    setBusy(false);
  }, [session]);

  const send = useCallback(() => runAction(action, args), [runAction, action, args]);

  const connectHttp = () => {
    try {
      const u = new URL(url);
      if (!/^https?:$/.test(u.protocol)) throw 0;
      setTarget({ kind: 'http', url: u.href });
    } catch { setNotice('Enter a full address that starts with http:// or https://.'); }
  };
  const copy = async () => {
    try { await navigator.clipboard.writeText(exportSession(records)); setNotice('Session copied as JSON.'); } catch { setNotice('The browser did not allow copying.'); }
  };
  const save = (name: string, parts: BlobPart[], type: string) => {
    const a = Object.assign(document.createElement('a'), { href: URL.createObjectURL(new Blob(parts, { type })), download: name });
    a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  };
  const load = async (f?: File) => {
    if (!f) return;
    try { setImported(importSession(await f.text())); setPicked(undefined); setNotice(`Showing the saved session "${f.name}". Send a request to go back to the live one.`); }
    catch (e) { setNotice(`Could not open that file. ${(e as Error).message}`); }
  };

  return (
    <>
      <NavBar theme={theme} onCycleTheme={cycleTheme} />
      <Hero />
      <Architecture />
      <Integrations />

      <div id="demo" className="demo-shell">
        <header className="band demo-head">
          <div>
            <p className="demo-kicker">Interactive Live Demo · Running in your browser</p>
            <h2>Arrow IPC Wire Inspector</h2>
            <p>A real MCP client and server run inside this page over <code>MessagePort</code>, sending every message as Arrow bytes. Pick a message to dissect its framing, FlatBuffers metadata, buffers, table, and JSON.</p>
          </div>
          <p className={`status ${session?.status}`} role="status">
            {ready ? `Connected to ${session.serverName}, protocol ${session.protocol}` : session?.status === 'failed' ? 'Not connected' : session?.status === 'closed' ? 'Connection closed' : 'Connecting…'}
          </p>
        </header>

        {choice === 'demo' && (
          <div className="presets band" role="group" aria-label="Quick demo presets">
            <span className="presets-label">Try one click:</span>
            {PRESETS.map((p) => (
              <button key={p.label} type="button" className="preset-chip" disabled={!ready || busy} onClick={() => void runAction(p.id, p.args)}>
                {p.label}
              </button>
            ))}
          </div>
        )}

        <form className="run band" onSubmit={(e) => { e.preventDefault(); void send(); }}>
          <div className="where">
            {!HOSTED && <label>Server
              <select id="server" value={choice} onChange={(e) => { const v = e.target.value as 'demo' | 'http'; setChoice(v); if (v === 'demo') setTarget({ kind: 'demo', lz4: false }); }}>
                <option value="demo">Built-in demo, over Arrow</option><option value="http">HTTP server</option>
              </select></label>}
            {choice === 'demo' ? <><label>Table compression
              <select id="lz4" value={target.kind === 'demo' && target.lz4 ? 'lz4' : 'none'} onChange={(e) => setTarget({ kind: 'demo', lz4: e.target.value === 'lz4' })}>
                <option value="none">None</option><option value="lz4">LZ4</option>
              </select></label><label>Protocol
              <select id="era" value={era} onChange={(e) => setEra(e.target.value as Era)}>
                <option value="modern">2026-07-28, no handshake</option><option value="legacy">2025, with initialize</option>
              </select></label></>
              : <label>Address <span className="join"><input id="url" value={url} onChange={(e) => setUrl(e.target.value)} /><button type="button" onClick={connectHttp}>Connect</button></span></label>}
          </div>
          <label>Request
            <select id="action" value={action} disabled={!ready} onChange={(e) => { setAction(e.target.value); setArgs(session!.actions.find((a) => a.id === e.target.value)!.args); }}>
              {[...new Set(session?.actions.map((a) => a.group))].map((g) => <optgroup key={g} label={g}>{session!.actions.filter((a) => a.group === g).map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}</optgroup>)}
            </select></label>
          <label className="args">Arguments, as JSON <input id="args" value={args} spellCheck={false} autoCapitalize="off" autoCorrect="off" onChange={(e) => setArgs(e.target.value)} /></label>
          <button className="go" disabled={!ready || busy}>{busy ? 'Waiting…' : 'Send'}</button>
          <p className="hint">{current?.hint}</p>
          {note && <p className="reply" role="status">{note}</p>}
          {(notice || session?.status === 'failed') && <p className="notice" role="alert">{notice || `Could not connect. ${session!.error}`}</p>}
        </form>

        {session?.question && <Ask key={session.question.message} q={session.question} />}

        <main className="band">
          <div>
            <Sequence records={records} selected={record?.n} onSelect={setPicked} />
            <div className="tools">
              <span>{fmt(records.length)} messages, {fmt(records.reduce((n, r) => n + r.bytes.length, 0))} bytes</span>
              <button onClick={copy} disabled={!records.length}>Copy session</button>
              {!HOSTED && <button onClick={() => save('session.json', [exportSession(records)], 'application/json')} disabled={!records.length}>Save JSON</button>}
              {!HOSTED && <button onClick={() => save('session.arrows', records.map((r) => r.bytes as BlobPart), 'application/vnd.apache.arrow.stream')} disabled={!records.length}>Save Arrow</button>}
              <button onClick={() => file.current?.click()}>Open session</button>
              <button onClick={() => { setImported(undefined); session?.clear(); }} disabled={!records.length}>Clear</button>
              <input ref={file} id="session-file" type="file" accept=".json" hidden onChange={(e) => { void load(e.target.files?.[0]); e.target.value = ''; }} />
            </div>
          </div>
          {record ? <Inspector key={`${record.n}-${record.at}-${record.bytes.length}`} record={record} /> : <section className="inspector"><h2>No message selected</h2></section>}
        </main>
      </div>

      <SizeLab />
      <Quickstart />
      <Ecosystem />

      <footer className="band site-footer">
        <p>MCP specifies JSON-RPC text on the wire. Out-of-band handles keep standard JSON MCP; carrying MCP messages themselves as Arrow IPC is an experiment requiring both ends to agree.</p>
        <div className="footer-links">
          <a href={REPO} target="_blank" rel="noreferrer">Repository</a>
          <a href={`${REPO}/blob/main/docs/data-plane.md`} target="_blank" rel="noreferrer">Data Plane Spec</a>
          <a href={`${REPO}/blob/main/python/README.md`} target="_blank" rel="noreferrer">Python Docs</a>
          <a href={`${REPO}/blob/main/cpp/README.md`} target="_blank" rel="noreferrer">C++23 Server</a>
          <a href={`${REPO}/blob/main/cpp/ARCHITECTURE.md`} target="_blank" rel="noreferrer">Architecture</a>
          <a href={`${REPO}/blob/main/integrations/leio-code/README.md`} target="_blank" rel="noreferrer">leio-code SQL</a>
          <a href={`${REPO}/blob/main/integrations/qwen-code/README.md`} target="_blank" rel="noreferrer">Qwen Code Bridge</a>
          <a href={`${REPO}/blob/main/CHANGELOG.md`} target="_blank" rel="noreferrer">Changelog</a>
        </div>
      </footer>
    </>
  );
}

function Ask({ q }: { q: Question }) {
  const props = Object.entries<any>(q.schema?.properties ?? {});
  const [v, setV] = useState<Record<string, any>>(() => Object.fromEntries(props.map(([k, p]) => [k, p.default ?? (p.type === 'boolean' ? false : p.enum?.[0] ?? '')])));
  const set = (k: string, x: unknown) => setV({ ...v, [k]: x });
  const accept = () => q.answer({ action: 'accept', content: Object.fromEntries(props.flatMap(([k, p]) => v[k] === '' && !q.schema.required?.includes(k) ? [] : [[k, p.type === 'number' || p.type === 'integer' ? Number(v[k]) : v[k]]])) });
  return (
    <form className="ask band" onSubmit={(e) => { e.preventDefault(); accept(); }} aria-label="The server is asking">
      <h2>The server asks: {q.message}</h2>
      {props.map(([k, p]) => <label key={k} className={p.type === 'boolean' ? 'check' : ''}>
        {p.type === 'boolean' ? <><input id={`ask-${k}`} type="checkbox" checked={v[k]} onChange={(e) => set(k, e.target.checked)} />{p.title ?? k}</>
          : <>{p.title ?? k}{p.enum ? <select id={`ask-${k}`} value={v[k]} onChange={(e) => set(k, e.target.value)}>{p.enum.map((o: string) => <option key={o}>{o}</option>)}</select>
            : <input id={`ask-${k}`} required={q.schema.required?.includes(k)} type={p.type === 'number' || p.type === 'integer' ? 'number' : 'text'} step="any" value={v[k]} onChange={(e) => set(k, e.target.value)} />}</>}
      </label>)}
      <button className="go">Answer</button><button type="button" onClick={() => q.answer({ action: 'decline' })}>Decline</button>
    </form>
  );
}
