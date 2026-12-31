import { useEffect, useRef, useState } from 'react';
import type { WireRecord } from '../session';
import { fmt } from './format';

const SHOWN = 300;

export function Sequence({ records, selected, onSelect }: { records: WireRecord[]; selected?: number; onSelect(n: number): void }) {
  const [query, setQuery] = useState('');
  const box = useRef<HTMLOListElement>(null);
  const q = query.trim().toLowerCase();
  const hits = q ? records.filter((r) => r.label.toLowerCase().includes(q) || JSON.stringify(r.message).toLowerCase().includes(q)) : records;
  useEffect(() => { if (box.current) box.current.scrollTop = box.current.scrollHeight; }, [records.length]);
  return (
    <section className="sequence" aria-label="Messages">
      <label className="find">Find a message <input id="find" value={query} onChange={(e) => setQuery(e.target.value)} placeholder="method, id or any text" /></label>
      <div className="ends"><b className="c">Client</b><b className="s">Server</b></div>
      <ol ref={box}>
        {hits.slice(-SHOWN).map((r) => (
          <li key={r.n}><button className={r.from} aria-pressed={r.n === selected} onClick={() => onSelect(r.n)}>
            <span><b>{r.label}</b> <em>{r.layout === 'table' ? 'table, ' : ''}{fmt(r.bytes.length)} B</em></span>
            <svg aria-label={r.from === 'client' ? 'client to server' : 'server to client'} viewBox="0 0 10 10" preserveAspectRatio={r.from === 'client' ? 'xMaxYMid' : 'xMinYMid'}>
              <path d={r.from === 'client' ? 'M1 1 9 5 1 9Z' : 'M9 1 1 5 9 9Z'} />
            </svg>
          </button></li>
        ))}
        {hits.length === 0 && <li className="none">{q ? 'No message matches.' : 'No messages yet. Send a request to start.'}</li>}
      </ol>
      {hits.length > SHOWN && <p className="note">Showing the latest {SHOWN} of {fmt(hits.length)}.</p>}
    </section>
  );
}
