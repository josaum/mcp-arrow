import { useState } from 'react';

const REPO = 'https://github.com/josaum/mcp-arrow';

export type Theme = 'system' | 'light' | 'dark';

export function NavBar({ theme, onCycleTheme }: { theme: Theme; onCycleTheme(): void }) {
  const themeLabel = theme === 'system' ? 'Theme: Auto' : theme === 'light' ? 'Theme: Light' : 'Theme: Dark';
  return (
    <nav className="topnav" aria-label="Primary">
      <div className="topnav-inner">
        <a className="brand" href="#overview">
          <span className="brand-mark" aria-hidden="true">⇄</span>
          <span>mcp-arrow</span>
        </a>
        <div className="nav-links">
          <a href="#overview">Overview</a>
          <a href="#architecture">Architecture</a>
          <a href="#integrations">Integrations</a>
          <a href="#demo">Live Demo</a>
          <a href="#benchmarks">Benchmarks</a>
          <a href="#quickstart">Quickstart</a>
          <a href="#packages">Packages</a>
        </div>
        <div className="nav-actions">
          <button type="button" className="nav-btn" onClick={onCycleTheme} aria-label={`Switch color theme (currently ${theme})`}>
            {themeLabel}
          </button>
          <a className="nav-gh" href={REPO} target="_blank" rel="noreferrer">GitHub ↗</a>
        </div>
      </div>
    </nav>
  );
}

export function Hero() {
  return (
    <section id="overview" className="hero band">
      <div className="hero-inner">
        <p className="eyebrow">MCP 2026-07-28 &amp; 2025 · Apache Arrow 27 / JS 21 · TypeScript · Python · C++23</p>
        <h1>MCP over Apache Arrow</h1>
        <p className="hero-sub">
          Columnar data planes and native Arrow IPC transports for the Model Context Protocol.
          Keep millions of rows out of model context with zero-copy shared-memory handles, view query
          results as interactive MCP Apps tables, carry MCP messages as Arrow IPC streams, or plug in
          <code>leio-sql</code> and the Qwen Code data-plane bridge.
        </p>
        <div className="hero-cta">
          <a className="cta-primary" href="#demo">Try Live Demo ↓</a>
          <a className="cta-secondary" href="#quickstart">Quickstart</a>
          <a className="cta-ghost" href={REPO} target="_blank" rel="noreferrer">View on GitHub ↗</a>
        </div>
        <dl className="metrics" aria-label="Measured highlights">
          <div>
            <dt>206 MB mmap fetch</dt>
            <dd><strong>0.6 ms</strong><span>50,000 embeddings via sealed <code>shm-memfd</code></span></dd>
          </div>
          <div>
            <dt>Model context size</dt>
            <dd><strong>866 chars</strong><span>For those embeddings. As JSON they are about 1 billion</span></dd>
          </div>
          <div>
            <dt>10,000-row tool call</dt>
            <dd><strong>1.7 ms</strong><span>Read as columns. As JSON 23 ms, as Arrow turned into rows 40 ms</span></dd>
          </div>
          <div>
            <dt>Native coverage</dt>
            <dd><strong>3 runtimes</strong><span>TypeScript, Python + C++ core, C++23 ADBC server</span></dd>
          </div>
        </dl>
      </div>
    </section>
  );
}

export function Architecture() {
  return (
    <section id="architecture" className="arch band">
      <div className="section-head">
        <h2>Two ways to pair MCP with Arrow</h2>
        <p className="lede">
          Use out-of-band handles with standard JSON MCP today, or carry messages directly as Arrow IPC streams
          when both ends support it. A standalone C++23 server brings databases and object storage behind the same handles.
        </p>
      </div>

      <div className="cards3">
        <article className="card">
          <p className="card-kicker">Mode 1 · Standard JSON MCP</p>
          <h3>Out-of-Band Data Plane</h3>
          <p>
            MCP stays ordinary JSON-RPC. Tools return a short summary and a leased <strong>handle</strong>;
            the rows stay in sealed shared memory (<code>shm-memfd</code>, <code>shm-posix</code>) or behind
            signed Arrow Flight tickets (<code>flight-uds</code>, <code>flight-grpc</code>).
          </p>
          <ul className="card-list">
            <li>Zero-copy mapping on Linux via <code>F_SEAL_*</code> memfds</li>
            <li>Cross-server handle forwarding, including nested tool arguments like <code>query_handles</code>, and envelopes on small results</li>
            <li>SHA-256 digest verification and Arrow C++ full validation</li>
          </ul>
          <a className="card-link" href={`${REPO}/blob/main/docs/data-plane.md`} target="_blank" rel="noreferrer">Read docs/data-plane.md →</a>
        </article>

        <article className="card">
          <p className="card-kicker">Mode 2 · Native Columnar Wire</p>
          <h3>In-Band Arrow IPC Transport</h3>
          <p>
            Every JSON-RPC message is a self-contained Arrow IPC stream. Tabular results travel as typed
            columns with dictionary encoding and optional LZ4 / Zstd compression, and tools can read and return
            tables directly with <code>columnsIn</code> and <code>columnsOut</code>.
          </p>
          <ul className="card-list">
            <li>Works over stdio, sockets, browser <code>MessagePort</code>, HTTP, and Flight</li>
            <li>HTTP content negotiation falls back seamlessly to JSON peers</li>
            <li>Full MCP 2026-07-28 and 2025 coverage, including progress and elicitation</li>
          </ul>
          <a className="card-link" href="#demo">Inspect live wire bytes below ↓</a>
        </article>

        <article className="card">
          <p className="card-kicker">Standalone Native Server</p>
          <h3>C++23 ADBC &amp; Storage Server</h3>
          <p>
            <code>arrow_mcp_server</code> puts SQL databases and cloud object storage behind Arrow handles in one
            process: PostgreSQL, DuckDB, SQLite, MySQL, MSSQL, Databricks, Flight SQL, plus S3, Azure, and local
            Parquet, Arrow IPC files and streams (<code>.arrows</code>), and CSV.
          </p>
          <ul className="card-list">
            <li>Strict <code>--allow</code> source allow-list and TOML credential profiles</li>
            <li>One budget via <code>--memory-limit</code>: 256 MiB reserved for the process itself, and <code>--max-held-bytes</code> / <code>--max-result-bytes</code> share the rest. Drivers written in Go, such as Flight SQL, are not counted</li>
            <li><code>query_handles</code> for SQL across sources, <code>ingest_arrow_handle</code>, and JSON-LD 1.1 metadata export</li>
            <li>MCP Apps interactive table view (<code>io.modelcontextprotocol/ui</code>): paging, sorting, filtering, and user SQL via <code>query_table_view</code> (up to 200 rows / 256 kB per step, extending leases up to 10 leases)</li>
          </ul>
          <div className="card-links">
            <a className="card-link" href={`${REPO}/blob/main/cpp/ARCHITECTURE.md`} target="_blank" rel="noreferrer">Read cpp/ARCHITECTURE.md →</a>
            <a className="card-link" href={`${REPO}/blob/main/cpp/README.md#a-result-as-a-table-in-the-chat`} target="_blank" rel="noreferrer">Table view docs →</a>
          </div>
        </article>
      </div>

      <div className="diagram-wrap" aria-label="Out-of-band data plane flow">
        <div className="diagram-head">
          <h3>How out-of-band handles keep rows out of the model's context</h3>
          <span>MCP JSON stays small · Arrow rows move directly between programs</span>
        </div>
        <svg className="flow-svg" viewBox="0 0 1040 236" role="img" aria-label="Model calls tool through MCP host. Server stores Arrow table in Data Plane and returns a compact summary and handle to host and model. Host or downstream server fetches columnar bytes directly via sealed shared memory or Arrow Flight.">
          <defs>
            <marker id="arr-c" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
              <path d="M1 1 L9 5 L1 9 z" className="svg-c-fill" />
            </marker>
            <marker id="arr-s" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
              <path d="M1 1 L9 5 L1 9 z" className="svg-s-fill" />
            </marker>
          </defs>

          <rect x="12" y="24" width="190" height="76" rx="6" className="svg-box" />
          <text x="107" y="54" textAnchor="middle" className="svg-title">LLM / Model</text>
          <text x="107" y="76" textAnchor="middle" className="svg-sub">Sees 866-char summary</text>

          <rect x="356" y="24" width="212" height="76" rx="6" className="svg-box svg-box-accent" />
          <text x="462" y="54" textAnchor="middle" className="svg-title">MCP Host / Client</text>
          <text x="462" y="76" textAnchor="middle" className="svg-sub">DataClient · strips _meta</text>

          <rect x="722" y="24" width="196" height="76" rx="6" className="svg-box" />
          <text x="820" y="54" textAnchor="middle" className="svg-title">MCP Server</text>
          <text x="820" y="76" textAnchor="middle" className="svg-sub">Python · Node · C++23</text>

          <rect x="722" y="148" width="196" height="74" rx="6" className="svg-box svg-box-red" />
          <text x="820" y="178" textAnchor="middle" className="svg-title">Data Plane</text>
          <text x="820" y="200" textAnchor="middle" className="svg-sub">memfd · shm · Flight</text>

          <line x1="202" y1="48" x2="348" y2="48" className="svg-line-c" markerEnd="url(#arr-c)" />
          <text x="279" y="38" textAnchor="middle" className="svg-lbl">tool call</text>

          <line x1="356" y1="78" x2="210" y2="78" className="svg-line-c svg-dash" markerEnd="url(#arr-c)" />
          <text x="279" y="96" textAnchor="middle" className="svg-lbl">summary + handle</text>

          <line x1="568" y1="48" x2="714" y2="48" className="svg-line-c" markerEnd="url(#arr-c)" />
          <text x="645" y="38" textAnchor="middle" className="svg-lbl">JSON-RPC</text>

          <line x1="722" y1="78" x2="576" y2="78" className="svg-line-c svg-dash" markerEnd="url(#arr-c)" />
          <text x="645" y="96" textAnchor="middle" className="svg-lbl">summary + envelope</text>

          <line x1="820" y1="100" x2="820" y2="140" className="svg-line-s" markerEnd="url(#arr-s)" />
          <text x="834" y="128" textAnchor="start" className="svg-lbl svg-lbl-s">store + lease</text>

          <path d="M 462 108 L 462 185 L 714 185" className="svg-line-s" fill="none" markerEnd="url(#arr-s)" markerStart="url(#arr-s)" />
          <text x="588" y="173" textAnchor="middle" className="svg-lbl svg-lbl-s">Zero-copy Arrow IPC fetch</text>
          <text x="588" y="205" textAnchor="middle" className="svg-sub">206 MB in 0.6 ms via sealed shm-memfd</text>
        </svg>
      </div>
    </section>
  );
}

export function Integrations() {
  return (
    <section id="integrations" className="integ band">
      <div className="section-head">
        <h2>Integrations</h2>
        <p className="lede">
          Ready-to-run servers and bridges built on the data plane — query a whole repository in SQL from any MCP
          client, or bring Arrow handles to Qwen Code.
        </p>
      </div>

      <div className="cards2">
        <article className="card">
          <p className="card-kicker">integrations/leio-code · Python · Any MCP Client</p>
          <h3>SQL over a whole codebase (<code>leio-sql</code>)</h3>
          <p>
            Serves a <code>leio-code</code>-indexed repository's symbols, compiled documentation wiki, call graph, and
            formal RDF/SPARQL graph in DuckDB SQL (<code>sql</code>, <code>symbols</code>, <code>articles</code>,
            <code>graph</code>, <code>sparql</code>, <code>explain</code>, <code>triples</code>), plus Lean 4
            declarations, references, and proof checks (<code>lean</code>, <code>lean_uses</code>, <code>lean_proofs</code>).
          </p>
          <ul className="card-list">
            <li>Starts in one line with <code>uvx</code> (<code>leio-sql</code>) and downloads <code>leio-code</code> when none is installed</li>
            <li>Refreshes the index before answering; large answers stay out of model context as data-plane handles, while clients without the data plane receive bounded rows</li>
            <li>Joins symbols, dead-code graphs, documentation sections, and Lean 4 declarations in an isolated in-memory DuckDB engine</li>
          </ul>
          <div className="card-links">
            <a className="card-link" href={`${REPO}/blob/main/integrations/leio-code/README.md`} target="_blank" rel="noreferrer">Read integrations/leio-code/README.md →</a>
            <a className="card-link" href={`${REPO}/blob/main/integrations/leio-code/README.md#measured`} target="_blank" rel="noreferrer">Measured results →</a>
          </div>
        </article>

        <article className="card">
          <p className="card-kicker">integrations/qwen-code · TypeScript · Qwen Code Extension</p>
          <h3>Data-plane bridge for Qwen Code</h3>
          <p>
            Bundles <code>arrow-bridge</code>, an extension-capable MCP client that mirrors target server tools as
            <code>&lt;target&gt;__&lt;tool&gt;</code> and holds large results in the bridge as local handles (<code>ah_N</code>).
          </p>
          <ul className="card-list">
            <li>Bounded inspection (<code>arrow_head</code> up to 100 rows, <code>arrow_slice</code> up to 500 rows, <code>ARROW_ANSWER_MAX_BYTES</code> 65,536 B), schema, exact <code>arrow_stats</code>, and atomic export to Arrow IPC, JSON, or CSV inside <code>ARROW_EXPORT_DIR</code></li>
            <li>Rewrites local handles in tool arguments back to server ids and forwards envelopes across servers so bytes move directly between servers</li>
            <li>Envelopes stay out of model context; Flight tickets follow loopback hosts only unless <code>ARROW_FLIGHT_HOSTS</code> names more</li>
          </ul>
          <a className="card-link" href={`${REPO}/blob/main/integrations/qwen-code/README.md`} target="_blank" rel="noreferrer">Read integrations/qwen-code/README.md →</a>
        </article>
      </div>
    </section>
  );
}

const SNIPPETS: { id: string; label: string; caption: string; code: string }[] = [
  {
    id: 'py-handles',
    label: 'Python · Handles',
    caption: 'Keep MCP in standard JSON and pass large tables out of band through sealed shared memory or Arrow Flight.',
    code: `from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult
from mcp_arrow import DataPlane, DataClient

plane = DataPlane()
server = MCPServer("search", extensions=[plane])

@server.tool()
async def search(query: str, ctx: Context) -> CallToolResult:
    return plane.result(ctx, find(query))  # summary + handle; inline rows for plain clients

# Client side
arrow = DataClient()
async with Client(server, extensions=[arrow]) as client:
    found = await arrow.call_tool(client, "search", {"query": "..."})
    table = await found.table()            # mapped in place from sealed shm-memfd or Flight`,
  },
  {
    id: 'py-columns',
    label: 'Python · In-Band',
    caption: 'Pass Polars, pandas, DuckDB, or PyArrow tables straight through MCP over stdio, HTTP, or Arrow Flight.',
    code: `from mcp.server.mcpserver import Context, MCPServer
from mcp_types import CallToolResult
from mcp_arrow import columns_in, columns_out, serve_stdio
import polars as pl

server = MCPServer("sales")

@server.tool()
async def discount(orders: list[dict], ctx: Context) -> CallToolResult:
    table = columns_in(ctx, "orders", orders, {"unit_price": "number"})
    result = pl.from_arrow(table).with_columns(pl.col("unit_price") * 0.9)
    return columns_out(ctx, result, key="orders")

serve_stdio(server, column_tools=["discount"], compression="lz4")`,
  },
  {
    id: 'ts-transport',
    label: 'TypeScript / Node',
    caption: 'Run ArrowTransport over stdio, sockets, MessagePort, or content-negotiated Streamable HTTP.',
    code: `import { serveStdio } from '@modelcontextprotocol/server/stdio';
import { ArrowTransport } from './src/arrow/transport';
import { streamChannel } from './src/arrow/node';
import { columnsIn, columnsOut, callToolWithColumns } from './src/arrow/columns';

serveStdio(createMyServer, {
  transport: new ArrowTransport(streamChannel(process.stdin, process.stdout), {
    compression: 'lz4',
    columnTools: ['discount'],
  }),
});

// Client: receive a native Apache Arrow JS Table with automatic row fallback
const { table, native } = await callToolWithColumns(client, { name: 'discount' }, {
  input: { key: 'orders', table: myTable },
  key: 'orders',
  expect: { unit_price: 'number' },
});`,
  },
  {
    id: 'cpp-server',
    label: 'C++23 ADBC Server',
    caption: 'Expose PostgreSQL, DuckDB, SQLite, MySQL, Flight SQL, S3, and Azure behind Arrow handles with an explicit --allow list.',
    code: `{
  "mcpServers": {
    "arrow": {
      "command": "/path/to/arrow_mcp_server",
      "args": [
        "--allow", "profile://",
        "--allow", "s3://reports/",
        "--memory-limit", "1073741824"
      ],
      "env": {
        "ADBC_DRIVER_PATH": "/home/me/.local/share/adbc-drivers",
        "WAREHOUSE_PASSWORD": "..."
      }
    }
  }
}`,
  },
  {
    id: 'leio-sql',
    label: 'leio-sql · Codebase SQL',
    caption: 'Start leio-sql in one line with uvx, then query symbols, wiki sections, call graphs, and Lean 4 declarations in DuckDB SQL.',
    code: `claude mcp add leio-sql -- \\
  uvx --from "mcp-arrow[leio] @ git+https://github.com/josaum/mcp-arrow#subdirectory=python" leio-sql

-- Example: the tool \`sql\`, with graph_kind "dead-code"
select distinct g.symbol_name, g.file, a.source_path
from graph g join articles a on contains(a.body, '\`' || g.symbol_name || '\`')`,
  },
  {
    id: 'qwen-bridge',
    label: 'Qwen Code · Bridge',
    caption: 'Install the repository root dependencies, link the Qwen Code extension, and configure data-plane targets with ARROW_TARGETS.',
    code: `# From the mcp-arrow checkout root (the bridge loads the MCP SDK and Arrow from here)
npm install
cd integrations/qwen-code
npm install --ignore-scripts
qwen extensions link "$PWD"

# Set ARROW_TARGETS in the bridge process env (e.g. settings.json):
# [{ "name": "orders", "command": "node",
#    "args": ["--import", "tsx", "/path/to/mcp-arrow/examples/data-server.ts"],
#    "cwd": "/path/to/mcp-arrow" }]`,
  },
];

export function Quickstart() {
  const [active, setActive] = useState(SNIPPETS[0].id);
  const [copied, setCopied] = useState(false);
  const current = SNIPPETS.find((s) => s.id === active) ?? SNIPPETS[0];

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(current.code);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      setCopied(false);
    }
  };

  return (
    <section id="quickstart" className="quick band">
      <div className="section-head">
        <h2>Quickstart</h2>
        <p className="lede">Choose your runtime and mode. All three implementations interoperate over the same wire format and data-plane envelope.</p>
      </div>
      <div className="tabs" role="tablist" aria-label="Quickstart language">
        {SNIPPETS.map((s) => (
          <button key={s.id} id={`tab-${s.id}`} type="button" role="tab" aria-selected={active === s.id} onClick={() => { setActive(s.id); setCopied(false); }}>
            {s.label}
          </button>
        ))}
      </div>
      <div className="code-panel" role="tabpanel" aria-labelledby={`tab-${current.id}`}>
        <div className="code-bar">
          <span>{current.caption}</span>
          <button type="button" className="copy-btn" onClick={copy}>{copied ? 'Copied' : 'Copy'}</button>
        </div>
        <pre><code>{current.code}</code></pre>
      </div>
    </section>
  );
}

export function Ecosystem() {
  return (
    <section id="packages" className="eco band">
      <div className="section-head">
        <h2>Packages &amp; platform support</h2>
        <p className="lede">Everything lives in one repository with cross-language integration tests, sanitizer runs, and prebuilt wheels.</p>
      </div>

      <div className="cards3">
        <article className="card">
          <p className="card-kicker">TypeScript · Browser &amp; Node 22+</p>
          <h3><code>src/arrow/</code></h3>
          <p>Arrow IPC codec, LZ4/Zstd compression, <code>ArrowTransport</code>, HTTP negotiation, Flight client, Node <code>DataPlane</code>, and this interactive wire inspector.</p>
          <a className="card-link" href={`${REPO}#use-the-transport`} target="_blank" rel="noreferrer">View TypeScript docs →</a>
        </article>
        <article className="card">
          <p className="card-kicker">Python 3.11+ · C++20 Core</p>
          <h3><code>python/</code> (<code>mcp-arrow</code>)</h3>
          <p>Compiled against Arrow C++ 27 inside PyArrow. Full <code>DataPlane</code>, <code>DataClient</code>, <code>FlightServer</code>, Starlette/ASGI HTTP middleware, Polars/pandas/DuckDB helpers, and the <code>leio-sql</code> command (<code>pip install &quot;./python[leio]&quot;</code>).</p>
          <a className="card-link" href={`${REPO}/blob/main/python/README.md`} target="_blank" rel="noreferrer">Read python/README.md →</a>
        </article>
        <article className="card">
          <p className="card-kicker">C++23 · Linux</p>
          <h3><code>cpp/</code> (<code>arrow_mcp_server</code>)</h3>
          <p>Single-binary MCP server for ADBC databases and Parquet/IPC/CSV object storage, with a built-in MCP Apps table view (<code>cpp/ui/table.html</code>) and process-wide <code>--memory-limit</code>, tested under GCC, Clang, ASan/UBSan, and TSan.</p>
          <a className="card-link" href={`${REPO}/blob/main/cpp/README.md`} target="_blank" rel="noreferrer">Read cpp/README.md →</a>
        </article>
      </div>

      <div className="matrix-wrap">
        <h3>Data-plane transport support</h3>
        <div className="scroll">
          <table className="matrix">
            <thead>
              <tr>
                <th>Runtime &amp; OS</th>
                <th><code>shm-memfd</code></th>
                <th><code>shm-posix</code></th>
                <th>Arrow Flight</th>
                <th>In-band Arrow IPC</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>Python on Linux</td>
                <td>Produce &amp; fetch</td>
                <td>Produce &amp; fetch</td>
                <td>Produce &amp; fetch</td>
                <td>stdio · sockets · HTTP · Flight</td>
              </tr>
              <tr>
                <td>Python on macOS</td>
                <td>—</td>
                <td>Produce &amp; fetch</td>
                <td>Produce &amp; fetch</td>
                <td>stdio · sockets · HTTP · Flight</td>
              </tr>
              <tr>
                <td>Python on Windows</td>
                <td>—</td>
                <td>—</td>
                <td>Produce &amp; fetch (TCP)</td>
                <td>stdio · sockets · HTTP · Flight</td>
              </tr>
              <tr>
                <td>Node.js on Linux</td>
                <td>—</td>
                <td>Produce &amp; fetch</td>
                <td>Fetch</td>
                <td>stdio · sockets · HTTP · Flight client</td>
              </tr>
              <tr>
                <td>Node.js elsewhere</td>
                <td>—</td>
                <td>—</td>
                <td>Fetch</td>
                <td>stdio · sockets · HTTP · Flight client</td>
              </tr>
              <tr>
                <td>Browser (this page)</td>
                <td>—</td>
                <td>—</td>
                <td>—</td>
                <td><code>MessagePort</code> · Streamable HTTP</td>
              </tr>
              <tr>
                <td>C++23 server on Linux</td>
                <td>Produce &amp; fetch</td>
                <td>—</td>
                <td>Produce &amp; fetch</td>
                <td>JSON-RPC stdio + data plane</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}
