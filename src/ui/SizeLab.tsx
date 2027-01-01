import { useEffect, useRef, useState } from 'react';
import { encodeMessage, frameTable, decodeMessage, planColumns, type JsonRpc } from '../arrow/codec';
import { makeOrders } from '../demo/server';
import { jsonSize } from '../session';
import { timeCalls, type CallTimes } from './bench';
import { fmt } from './format';

const COUNTS = [1, 3, 10, 30, 100, 300, 1000, 3000, 10000];
type Point = { rows: number; json: number; arrow: number; lz4: number; jsonGz: number; arrowGz: number };
type Timing = { json: number; arrow: number; rebuild: number };
const wrap = (orders: unknown[]): JsonRpc => ({ jsonrpc: '2.0', id: 1, result: { content: [], structuredContent: { source: 'sample data', orders } } });

async function gzip(b: Uint8Array): Promise<number> {
  const s = new Blob([b as BlobPart]).stream().pipeThrough(new CompressionStream('gzip'));
  return (await new Response(s).arrayBuffer()).byteLength;
}
async function measure(rows: number): Promise<Point> {
  const m = wrap(makeOrders(rows));
  const json = new TextEncoder().encode(JSON.stringify(m));
  const arrow = encodeMessage(m).bytes;
  return { rows, json: json.length, arrow: arrow.length, lz4: encodeMessage(m, { compression: 'lz4' }).bytes.length, jsonGz: await gzip(json), arrowGz: await gzip(arrow) };
}
function median(fn: () => void): number {
  const t = Array.from({ length: 9 }, () => { const a = performance.now(); fn(); return performance.now() - a; });
  return t.sort((a, b) => a - b)[4];
}
function time(): Timing {
  const m = wrap(makeOrders(10000));
  const json = new TextEncoder().encode(JSON.stringify(m));
  const arrow = encodeMessage(m).bytes;
  let sink = 0;
  const r = {
    json: median(() => { for (const o of JSON.parse(new TextDecoder().decode(json)).result.structuredContent.orders) sink += o.unit_price; }),
    arrow: median(() => { for (const v of frameTable(arrow).getChild('unit_price')!.toArray()) sink += v; }),
    rebuild: median(() => { sink += decodeMessage(arrow).result.structuredContent.orders.length; }),
  };
  if (!sink) throw new Error('unreachable');
  return r;
}
const kb = (n: number) => (n < 1000 ? `${n} B` : n < 1e6 ? `${(n / 1000).toFixed(n < 10000 ? 1 : 0)} kB` : `${(n / 1e6).toFixed(1)} MB`);

export function SizeLab() {
  const [points, setPoints] = useState<Point[]>([]);
  const [cross, setCross] = useState<number>();
  const [times, setTimes] = useState<Timing>();
  const [calls, setCalls] = useState<CallTimes | 'failed'>();
  const [gz, setGz] = useState(false);
  useEffect(() => {
    let live = true;
    (async () => {
      let n = 1;
      while (n < 1000) { const m = wrap(makeOrders(n)); if (encodeMessage(m).bytes.length < jsonSize(m)) break; n++; }
      const all: Point[] = [];
      for (const c of COUNTS) all.push(await measure(c));
      if (!live) return;
      setCross(n); setPoints(all);
      setTimeout(async () => {
        if (!live) return;
        setTimes(time());
        const c = await timeCalls().catch(() => 'failed' as const);
        if (live) setCalls(c);
      }, 50);
    })();
    return () => { live = false; };
  }, []);
  const last = points.at(-1);
  return (
    <section id="benchmarks" className="lab band">
      <h2>{cross ? `Arrow pays off from about ${cross} rows` : 'Measuring sizes'}</h2>
      <p className="lede">The demo server's order table, encoded both ways in this browser. Below that point the schema costs more than it saves.
        {last && ` At 10,000 rows Arrow is ${(last.json / last.arrow).toFixed(1)}× smaller, but only ${(last.jsonGz / last.arrowGz).toFixed(1)}× smaller once both are gzipped.`}</p>
      <div className="labgrid">
        <div>
          <div className="tabs" role="group" aria-label="Compression">
            <button aria-pressed={!gz} onClick={() => setGz(false)}>As sent</button>
            <button aria-pressed={gz} onClick={() => setGz(true)}>Both gzipped</button>
          </div>
          <Chart points={points.map((p) => ({ x: p.rows, a: gz ? p.arrowGz : p.arrow, z: gz ? undefined : p.lz4, j: gz ? p.jsonGz : p.json }))} />
        </div>
        <div>
          <h3>A whole tool call, 10,000 rows</h3>
          {calls === undefined ? <p>Timing…</p> : calls === 'failed' ? <p>This could not be timed here.</p>
            : <Bars rows={[['JSON', calls.json, 'j'], ['Arrow, handed over as rows', calls.rows, 'a'], ['Arrow, handed over as columns', calls.columns, 'a']]} />}
          <p className="note">Call query_orders, then add up one column. Median of 7 calls on your device. The server already holds the orders as columns. For rows, the MCP SDK also checks every row against the tool's schema; columns are checked by type instead.</p>
          <h3 className="next">Only reading the message</h3>
          {times ? <Bars rows={[['JSON: parse, add up one column', times.json, 'j'], ['Arrow: add up one column in place', times.arrow, 'a'], ['Arrow: rebuild every row as objects', times.rebuild, 'a']]} /> : <p>Timing…</p>}
          <p className="note">Median of 9 runs. No client, server or schema checks.</p>
        </div>
      </div>
      <OwnRows />
    </section>
  );
}

function Bars({ rows }: { rows: [string, number, string][] }) {
  const max = Math.max(...rows.map((r) => r[1]), 0.01);
  return <dl className="bars">{rows.map(([name, v, c]) => <div key={name}><dt>{name}</dt><dd><i className={c} style={{ width: `calc((100% - 100px) * ${v / max})` }} /><b>{v < 0.1 ? 'under 0.1' : v.toFixed(1)} ms</b></dd></div>)}</dl>;
}

function Chart({ points }: { points: { x: number; a: number; z?: number; j: number }[] }) {
  const ref = useRef<HTMLDivElement>(null);
  const [w, setW] = useState(600);
  useEffect(() => { const ro = new ResizeObserver(([e]) => setW(e.contentRect.width)); ro.observe(ref.current!); return () => ro.disconnect(); }, []);
  const h = 320, L = 52, R = 78, T = 14, B = 44;
  const X = (v: number) => L + (Math.log10(v) / 4) * (w - L - R);
  const Y = (v: number) => T + (1 - (Math.log10(v) - 2) / 4.3) * (h - T - B);
  const line = (k: 'a' | 'j' | 'z') => points.map((p, i) => `${i ? 'L' : 'M'}${X(p.x)} ${Y(p[k]!)}`).join('');
  const end = points.at(-1);
  return (
    <div ref={ref} style={{ height: h }}>
      {end && <svg width={w} height={h} role="img" aria-label={`Message size by row count. At 10,000 rows: JSON ${kb(end.j)}, Arrow ${kb(end.a)}.`}>
        {[100, 1000, 10000, 100000, 1000000].map((v) => <g key={v}><line x1={L} x2={w - R} y1={Y(v)} y2={Y(v)} className="grid" /><text x={L - 8} y={Y(v) + 5} textAnchor="end">{['100 B', '1 kB', '10 kB', '100 kB', '1 MB'][Math.log10(v) - 2]}</text></g>)}
        {[1, 10, 100, 1000, 10000].map((v) => <text key={v} x={X(v)} y={h - 24} textAnchor="middle">{fmt(v)}</text>)}
        <text x={(L + w - R) / 2} y={h - 4} textAnchor="middle">Rows (both scales are logarithmic)</text>
        {(['j', 'a', 'z'] as const).map((k) => end[k] === undefined ? null : <g key={k} className={k}><path d={line(k)} />{points.map((p) => <circle key={p.x} cx={X(p.x)} cy={Y(p[k]!)} r="4"><title>{`${fmt(p.x)} rows: ${kb(p[k]!)}`}</title></circle>)}
          <text x={X(end.x) + 10} y={Y(end[k]!) + (k === (end.j >= end.a ? 'j' : 'a') ? -3 : k === 'z' ? 17 : 6)}>{{ a: 'Arrow', j: 'JSON', z: 'with LZ4' }[k]}</text></g>)}
      </svg>}
    </div>
  );
}

const SAMPLE = '[\n  {"city": "Recife", "temp": 29.5, "rain": false},\n  {"city": "Curitiba", "temp": 17, "rain": true},\n  {"city": "Manaus", "temp": 31.2, "rain": null}\n]';
function OwnRows() {
  const [text, setText] = useState(SAMPLE);
  let out: React.ReactNode;
  try {
    const rows = JSON.parse(text);
    const plans = Array.isArray(rows) ? planColumns(rows) : null;
    if (!Array.isArray(rows)) out = <p>Paste an array of objects.</p>;
    else {
      const m: JsonRpc = { jsonrpc: '2.0', id: 1, result: { content: [], structuredContent: { rows } } };
      const a = encodeMessage(m).bytes.length;
      out = <><p><b>{fmt(a)} bytes</b> as Arrow, {fmt(jsonSize(m))} as JSON.</p>
        {plans ? <ul className="cols">{plans.map((p) => <li key={p.name}><b>{p.name}</b> {String(p.type).replace(/Dictionary<.*/, 'Dictionary (Utf8)')}{p.values.includes(null) && ', has nulls'}</li>)}</ul>
          : <p>These rows stay as JSON inside the Arrow message. To become columns, every row needs the same keys, with one simple type per key and no nested values.</p>}</>;
    }
  } catch { out = <p>That is not valid JSON yet.</p>; }
  return <div className="own"><div><h3><label htmlFor="own-rows">Try your own rows</label></h3><textarea id="own-rows" rows={7} spellCheck={false} value={text} onChange={(e) => setText(e.target.value)} /></div><div aria-live="polite">{out}</div></div>;
}
