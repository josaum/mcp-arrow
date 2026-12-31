import { useMemo, useState } from 'react';
import { frameTable } from '../arrow/codec';
import { inspectFrame, type Role } from '../arrow/inspect';
import type { WireRecord } from '../session';
import { fmt } from './format';

const ROLES: [Role, string][] = [['frame', 'Framing'], ['meta', 'Metadata'], ['validity', 'Null bitmap'], ['offsets', 'Offsets and views'], ['data', 'Values'], ['pad', 'Padding']];
const PAGE = 256;
const hex = (n: number, w = 2) => n.toString(16).padStart(w, '0');

export function Inspector({ record }: { record: WireRecord }) {
  const [tab, setTab] = useState<'bytes' | 'table' | 'json'>('bytes');
  const { bytes, message, layout, jsonBytes, projected } = record;
  const segments = useMemo(() => inspectFrame(bytes), [bytes]);
  const first = Math.max(0, segments.findIndex((s) => s.preview && (layout === 'table' ? s.message === 'Record batch' && s.role === 'data' : s.label === 'body: text')));
  const [at, setAt] = useState(first);
  const [page, setPage] = useState(Math.floor(segments[first].start / PAGE));
  const seg = segments[at];
  const pages = Math.ceil(bytes.length / PAGE);
  const go = (i: number) => { setAt(i); setPage(Math.floor(segments[i].start / PAGE)); };
  const ratio = bytes.length / jsonBytes;

  return (
    <section className="inspector" aria-label="Selected message">
      <h2>{record.label}</h2>
      <p className="lede">
        <b>{fmt(bytes.length)} bytes</b> as Arrow, {fmt(jsonBytes)} as JSON. {ratio < 1 ? `Arrow is ${(1 / ratio).toFixed(1)}× smaller.` : `Arrow is ${ratio.toFixed(1)}× bigger.`}
        {projected && ' These bytes show what it would be: it travelled as JSON, or comes from a saved session.'}
      </p>
      <div className="ribbon" role="group" aria-label="Parts of the message, to scale">
        {segments.map((s, i) => (
          <button key={i} className={`r-${s.role}`} style={{ flexGrow: s.end - s.start }} aria-pressed={i === at}
            aria-label={`${s.label}, ${s.end - s.start} bytes`} title={s.label} tabIndex={-1} onClick={() => go(i)} />
        ))}
      </div>
      <ul className="key">{ROLES.filter(([r]) => segments.some((s) => s.role === r)).map(([r, name]) => <li key={r}><i className={`r-${r}`} />{name}</li>)}</ul>
      <div className="tabs" role="tablist">
        {(['bytes', 'table', 'json'] as const).map((t) => (
          <button key={t} role="tab" aria-selected={tab === t} onClick={() => setTab(t)}>{{ bytes: 'Bytes', table: 'Arrow table', json: 'JSON-RPC' }[t]}</button>
        ))}
      </div>
      {tab === 'bytes' && (
        <div className="bytes">
          <div>
            <div className="scroll">
              <div className="hex">
                {Array.from({ length: Math.ceil(Math.min(PAGE, bytes.length - page * PAGE) / 16) }, (_, r) => {
                  const base = page * PAGE + r * 16;
                  return (
                    <div key={r}><span>{hex(base, 5)}</span>
                      {[...bytes.subarray(base, base + 16)].map((b, c) => {
                        const i = segments.findIndex((s) => base + c < s.end);
                        return <button key={c} tabIndex={-1} className={`r-${segments[i].role}${i === at ? ' on' : ''}`} onClick={() => setAt(i)}>{hex(b)}</button>;
                      })}
                    </div>
                  );
                })}
              </div>
            </div>
            <div className="pager">
              <button onClick={() => setPage(page - 1)} disabled={page === 0}>Earlier bytes</button>
              <span>{fmt(page * PAGE)} to {fmt(Math.min(bytes.length, (page + 1) * PAGE) - 1)}</span>
              <button onClick={() => setPage(page + 1)} disabled={page >= pages - 1}>Later bytes</button>
            </div>
          </div>
          <div>
            <div className={`callout r-${seg.role}`} aria-live="polite">
              <h3>{seg.label}</h3>
              <p>{fmt(seg.end - seg.start)} bytes, starting at {fmt(seg.start)}. {seg.detail}</p>
              {seg.preview && <pre>{seg.preview}</pre>}
            </div>
            <ol className="parts" tabIndex={0} aria-label="All parts">
              {segments.map((s, i) => s.role === 'pad' ? null : (
                <li key={i}><button aria-pressed={i === at} onClick={() => go(i)}><i className={`r-${s.role}`} /><span>{s.message.startsWith('Dictionary') && s.preview ? `${s.message} ${s.label.split(': ').pop()}` : s.label}</span><em>{fmt(s.end - s.start)}</em></button></li>
              ))}
            </ol>
          </div>
        </div>
      )}
      {tab === 'table' && <ArrowTable bytes={bytes} />}
      {tab === 'json' && <JsonView message={message} />}
    </section>
  );
}

function ArrowTable({ bytes }: { bytes: Uint8Array }) {
  const table = useMemo(() => frameTable(bytes), [bytes]);
  const rows = Math.min(table.numRows, 50);
  return (
    <>
      <div className="scroll"><table>
        <thead><tr>{table.schema.fields.map((f, i) => <th key={i}>{f.name}<small>{String(f.type).replace(/Dictionary<.*/, 'Dictionary (Utf8)')}</small></th>)}</tr></thead>
        <tbody>{Array.from({ length: rows }, (_, r) => <tr key={r}>{table.schema.fields.map((_f, c) => {
          const v = table.getChildAt(c)!.get(r);
          return <td key={c} className={v === null ? 'null' : ''}>{v === null ? 'null' : String(v).slice(0, 600)}</td>;
        })}</tr>)}</tbody>
      </table></div>
      {table.numRows > rows && <p className="note">First {rows} of {fmt(table.numRows)} rows.</p>}
    </>
  );
}

function JsonView({ message }: { message: unknown }) {
  const text = useMemo(() => JSON.stringify(message, null, 2), [message]);
  const cut = text.length > 20000;
  return <><pre className="json">{cut ? text.slice(0, 20000) : text}</pre>{cut && <p className="note">First 20,000 of {fmt(text.length)} characters.</p>}</>;
}
