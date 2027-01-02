# Architecture of `arrow_mcp_server`

This document explains how the server is put together and why. It is for someone who is about to change the code or has to judge whether a design decision still holds. For how to build, configure and use the server, see the [README](README.md); for the wire format of handles, see [docs/data-plane.md](../docs/data-plane.md).

## What it is for

A language model is good at deciding which data to look at and poor at carrying it. The server lets a model run SQL, read files and load tables while the bulk of the rows stays out of the model's context:

- A tool call returns a short **summary** (row count, schema, a few preview rows) and a **handle**.
- The full result stays in the server. A client fetches it over a separate **data plane**, or passes the handle to the next tool. Only the preview rows are in the answer. A result under the inline threshold has all its rows there, unless they take too much as JSON (more than 1 MiB and more than eight times the threshold), in which case it goes by handle like any other.

Goals, in the order they win when they conflict:

1. **Do not corrupt or silently lose data.** A value that cannot be carried faithfully is refused with a message that says how to ask for it differently.
2. **Open only what the operator listed.** The model chooses among sources; it does not add any.
3. **Stay up.** Bad input, a stuck driver or a client that walks away must not end the process or block other calls.
4. **Be fast** for large results: columnar from the driver to the client, no JSON in between.

## The parts

```mermaid
flowchart LR
    subgraph host["MCP host"]
        model["Model"]
        client["Data client"]
    end

    subgraph server["arrow_mcp_server (one process)"]
        stdio["stdio loop<br/>JSON-RPC, cancellation"]
        calls["Running calls<br/>8 worker threads"]
        tools["Tools<br/>query_database<br/>scan_object_storage<br/>query_handles<br/>ingest_arrow_handle<br/>export_handle_jsonld"]
        store["Handle store<br/>leases, eviction"]
        pool["Budget pool<br/>memory limit"]
        flight["Flight service"]
        shm["Sealed memfd<br/>+ claim socket"]
    end

    adbc[("Databases<br/>via ADBC drivers")]
    files[("S3, Azure, disk<br/>Parquet, IPC, CSV")]

    model -- "tool call" --> stdio
    stdio --> calls --> tools
    tools -- "summary + handle" --> stdio
    tools --> adbc
    tools --> files
    tools --> store
    store --- pool
    store --> flight
    store --> shm
    flight -- "Arrow batches" --> client
    shm -- "file descriptor" --> client
```

Almost everything is in one translation unit, `src/arrow_mcp_server.cpp`, divided by banner comments. The headers hold what has unit tests of its own.

| Part | Where | What it does |
|---|---|---|
| stdio loop | `arrow_mcp_server.cpp`, "stdio" | Reads newline-delimited JSON-RPC, answers handshakes and pings itself, hands tool calls to workers, hears cancellations and signals. |
| Running calls | `RunningCalls` | Eight worker threads. A cancelled call that a driver will not let go of gets a replacement thread, so others do not wait for it. |
| Tools | "MCP" section, `class Server` | Argument checking, the source allow-list, the tools, the text and JSON-LD of an answer. |
| Databases | `include/adbc_session.hpp`, "ADBC" section | Opens connections by driver name or profile, runs a statement, imports the result stream, cancels. |
| Loading | `include/adbc_ingest.hpp` | Plans how a table's types fit the destination, rewrites what Arrow or a driver cannot carry, binds the stream, commits or rolls back. |
| Files | "object storage" section | Finds files with Arrow's dataset layer, reads Parquet and IPC batch by batch with Arrow's readers, unifies differing schemas. |
| Result limits | `include/result_limits.hpp` | Cuts a result at rows or bytes and says so. |
| Handle store | `HandleStore`, "handles" section | Keeps tables under 80-bit random ids with leases; evicts the oldest; a reaper thread drops expired ones. |
| Memory | `BudgetPool`, "memory" section | Arrow's pool behind a limit; asks the store to make room before refusing. |
| Data plane | "Flight" section, `SentRows`, memfd code | Serves a handle over Arrow Flight, or as a sealed memfd handed over a Unix socket. |
| JSON-LD | `include/jsonld_arrow.hpp` | Writes rows as JSON (previews) and as JSON-LD 1.1, and checks that a context fits the table. |
| The table in the chat | `ui/table.html`, "the page" section, `ToolsForPages` | The page that a host of MCP Apps shows beside a result, given out as a resource, and what the tools and the answers say to a client that shows pages. |

## One call, end to end

`query_database` with a client that supports the data-plane extension:

1. **Read.** The stdio loop parses the line and checks the protocol version in use for this client.
2. **Dispatch.** The call goes to a worker with a stop token. A later `notifications/cancelled` with its id requests the stop.
3. **Allow.** `CheckSource` compares the URI with the operator's `--allow` list. SQL for an in-process engine is also checked, because SQL can open files.
4. **Run.** The statement runs through ADBC. Batches arrive as an Arrow C stream and are collected until `maxRows` or `--max-result-bytes`. A question that is cut is stopped in the database. A statement that changes data has already run when its rows arrive, so cutting what is shown of them neither stops nor undoes it.
5. **Check.** Driver-specific faults are looked for (see [Decisions and their costs](#decisions-and-their-costs)). A result that cannot be trusted is refused.
6. **Hold.** The table becomes a handle, and a transport is chosen from what the client accepts and how large the result is. If that is shared memory, the table is copied into a sealed memfd first and the handle points into it. A result small enough to travel in the message names Flight instead, because a memfd costs a file descriptor per handle.
7. **Answer.** The model gets the summary text; `structuredContent` carries the same as JSON-LD; the extension's envelope in `_meta` tells the client how to fetch. A client that shows pages gets the first rows in `_meta` too, as data for the page.
8. **Fetch.** The client claims the memfd or calls Flight `DoGet` with the handle id. Neither path goes through the stdio loop.

`query_handles` joins what is behind several handles. It writes each table into a DuckDB in memory with the same code as a load (`IngestStream`), and runs the statement there as any other query. Every opening of a database in memory makes another one, so the call opens it once and passes it on (`Target::opened`). To copy the tables costs memory and a few tenths of a second per hundred megabytes. DuckDB can read Arrow in place, but not through ADBC, which is how this server reaches every database ([#14]).

`ingest_arrow_handle` runs the other way: it resolves a handle (its own, or another server's, which it claims or fetches and validates in full), plans the types, and binds the stream. With one connection, the default, that is one transaction where the database has one; with `parallelConnections` it is several writers and no single transaction.

## Decisions and their costs

**Refuse rather than repair silently.** Several drivers and Arrow itself mishandle particular values: SQLite infers a column's type per batch and rounds numbers next to text; DuckDB's unsigned 128-bit integers overflow; a Parquet row group without rows can end the process. Each case has a detection and a message that names a way around it. The cost is that some queries fail that other tools would answer wrongly ([#1]).

**One process, drivers loaded into it.** Simple to deploy, and nothing is serialized between a driver and the store: the batches of a driver are read where it made them, and copied once into the server's pool (see [Memory: one budget](#memory-one-budget)). The cost: a driver's memory and threads are the server's, a driver that cannot be interrupted occupies a thread until it returns, and a crash in a driver is a crash of the server. The Flight SQL driver's Go runtime once stalled under load; the server now re-executes itself once at start with a runtime setting that avoids it ([#1]).

**Handles are bearer references.** Whoever knows a handle id can fetch its rows from Flight unless `--private-tickets` is set. Flight listens on loopback without TLS by default; a Unix socket restricts it to one user. This keeps hosts and other servers simple at the cost of relying on the machine's boundaries ([#1]).

**Sources are refused unless the operator listed them.** Until [#4] a server that was started without `--allow` opened every database and path that its process could reach. Now it opens databases in memory only, and `--allow '*'` has to be written out. An entry is one place unless it ends in `/`: `--allow .` once opened the whole tree under the directory that the server was started in ([#5]). An entry with `..` in it that is written from where the server is started is refused at start and not worked out, because a link on the way makes it another place than the path says. One that begins at the root is taken as it is written, and matches nothing. The cost: [#4] broke every setup that had no `--allow`, and the list does not tell reading from writing.

**The allow-list is compared as text, conservatively.** A URI is refused if it is not written plainly enough to check (`..`, percent-escapes of separators) or carries a parameter that could redirect it. Relative entries are made absolute at start. The cost is that some harmless spellings are refused ([#1]).

**Parquet and Arrow files are read by the server's own loop, not Arrow's scanner.** Arrow streams too, which Arrow's dataset layer does not read at all: `ArrowFileOrStream` tries a file first and reads what does not begin as one as a stream. The scanner reads ahead by row count regardless of size. Reading batch by batch lets the memory limit apply; it costs code that Arrow would otherwise provide. CSV has a loop of its own as well, around Arrow's streaming reader. The scanner takes what it needs for a CSV file from Arrow's own pool, where nobody counts it: ten scans at once took 867 to 978 MB of the 798 that were allowed ([#1], CSV in [#10], streams in [#15]).

**The table in the chat is one page, written by hand and compiled in.** A host of MCP Apps shows it beside a result ([README](README.md#a-result-as-a-table-in-the-chat)). It has no library and no build of its own: CMake writes `ui/table.html` into the program as an array of bytes (`cmake/embed.cmake`), and the server gives those out as they are. So what is served is what was reviewed, all of it can be read in one sitting, and its address carries a hash of its bytes (`PageUri`). The page never makes markup out of text. Its own content policy has the browser refuse that (`require-trusted-types-for`), and refuse to load anything or to send a request, whatever a host allows. It does not reach everything: in Chromium 159, script in the page could still send its own frame to another address, open a window where the host allows windows, and send packets with WebRTC. So what stands between a table and another site is that no text of a table becomes script. The costs: what a library would bring, such as a grid that draws only the rows in view, has to be written here. And the policy is stricter than a host asks of a page, so a host that loads a page in another way, or puts something of its own into one, could find that refused. The reference host writes the page into a frame in one piece, which works, and no other host was tried ([#33]).

**Only a client that says that it shows pages is told of the page.** For every other client `tools/list`, `server/discover` and every answer are byte for byte what they were, which [the spec](../docs/specs/live-table.md) asked for. So two answers to the same method differ by the capabilities that came with the request, and both are still marked as cacheable for everybody (`cacheScope` is `public`): the capabilities are parameters of the request, and no answer depends on who asks. A cache that keyed them by the method alone would give one kind of client the list of the other, for the 5 minutes of `ttlMs`: a client that shows no pages ignores what is there for one, and one that shows pages would show none. `resources/list` and `resources/read` answer every client, because a host of 2026-07-28 says what it can do with each request, and need not say it with these. The capability `resources` is only declared to a client that shows pages, so that no other host offers a person the page as something to attach. The cost of all this: a host that shows pages and does not say so shows none. The reference host is one, and `--table-view all` is for it ([#33]).

**The page reads more rows with a tool of its own, which takes SQL.** `query_handles` would have done the reading, and each step would then have left a handle behind, told the model of nothing and counted against the handles that the server keeps. `query_table_view` runs the same statement in the same engine (`QueryHandles`), reads the whole result to count it, and keeps only what one answer can carry (`Limits::count_all`, `ViewAnswer`). That a page may send SQL was the owner's decision ([spec](../docs/specs/live-table.md)): the page can then sort and filter as a person means, and so could a script that got into it, over every handle whose id it has. A read of the page keeps the handle for one lease more, and for ten leases at most from when it was made (`HandleStore::Looked`): a person who reads for ten minutes keeps the table, and a page that is left open does not keep memory for ever. The costs: the table is loaded into the engine once more for every step, and memory stays held for up to ten leases where a page keeps reading.

**The rows for the page are in the answer a second time.** They are in `_meta`, where a model does not read, and each row is a list of values. The page could have read them out of the text instead. It would then parse what is written for a model, every change to that text would break it, and a host that shortens the text for the model would shorten the table. A row is a list and not an object, so that two columns of one name, a column named `2` and a column named `__proto__` cost the page nothing: an object in JavaScript keeps the last of two equal names, puts a name that is a number before the others, and is a trap for whatever copies it where a name is `__proto__`. NaN and the infinities are in these rows by name, and not as the `null` that the text has for them: to a person `null` says that there is no value. What the text remarks on the rows, as that a table they were made of had been cut, is beside them for the same reason, as one text: a table without it shows a part as if it were the whole. The costs: up to 64 KiB more in an answer and its remark twice, for the clients that show pages. And a host that kept `_meta` from its pages would show the names of the columns and no rows, and the page would say that the rows are not in the answer ([#33]).

**No encoder from JSON-LD, no shape validation.** The server describes tables and refuses contexts that would make readers drop data. It does not parse JSON-LD into Arrow or check SHACL ([#1]).

The README's [Notes on the design](README.md#notes-on-the-design) lists further points, including the Arrow 27 workarounds.

## Memory: one budget

The requirements and the decisions behind this section are in [docs/specs/memory-limits.md](../docs/specs/memory-limits.md).

`--max-held-bytes` and `--max-result-bytes` add up to one budget, which `BudgetPool` keeps. Two things count in it:

- **What Arrow allocates through it**, which is what files are read into.
- **Accounts** (`mcp::results::Account`) for what is allocated elsewhere: shared memory before it is created, dictionaries of a driver, what DuckDB may take (`Engines`), answers with many rows in them, and what Arrow allocates from its own pool whatever pool it is given. The filter of a scan does that, and so does the conversion of a column. A buffer knows which pool it is from (`IsForeign`), so this does not depend on what kind of source it was.

Rows of a driver are copied into the pool batch by batch (`TakeOver`). That costs a few percent of a query. It makes the count exact and lets the driver's memory go, which for DuckDB is 1.4 times what its rows need.

When something does not fit, the oldest handles that nobody is fetching are dropped. If that is not enough, the call is refused. It is not queued: a call that waits holds what it has, and several that wait for each other would never end ([#9]).

**Arrow's CSV parser must not be refused.** It ends the process when an allocation fails (27.0.0). So it gets a view of the pool that always hands out and always counts (`BudgetPool::unrefusing`). `CsvInput`, the stream that it reads, and `CsvRows`, which takes its rows, ask `Settle` before they go on. That drops handles for what was taken beyond the limit, or ends the scan. `CsvInput` also keeps the parser from reading far ahead: by itself it has 32 blocks of 1 MiB waiting for each file ([#10]).

**An answer is written once.** Rows in a message can take a hundred times as much as JSON as they do as Arrow, up to 16 MiB for each of eight calls. They are counted while they are written (`AnswerRoom`), a megabyte at a time, and until the client has read them. The rest of the message is put around them in the same memory ([#10]).

**What is free has to go back.** An allocator keeps freed memory in a heap for each thread, where neither another thread nor shared memory can use it. `Trimmer` gives it back a second after things are quiet, and at once when the process is larger than its budget and half of what is set aside for the process itself, or three quarters of that with its code and drivers. Arrow's own allocator kept the most, so the system's is used, with eight heaps at most and not eight for each core. `malloc_trim` gives back the free pages inside a heap and not its end, so a heap may keep 4 MiB there and no more ([#31]). With 32 MiB most of what stayed after a release was at those ends, a different amount each time, and the speed was the same. What stays now is in [the server's README](README.md#before-you-give-it-to-a-model), and what stayed then in [the spec](../docs/specs/memory-limits.md#differs-from-the-goals). The other way was Arrow's own with transparent huge pages turned off: one client that scanned files took 650 MB with that, and about 600 MB with the system's ([#9]).

**What is set aside** for the process itself is 256 MiB: 118 MB for the program and three drivers, 64 MB each for SQLite and for the first DuckDB, and what is left for batches on their way.

`cpp/tests/memory_profile.py` measures 28 ways to use the server. With a budget of 530 MB (798 MB with what is set aside), before and after this design, on a 4-core Linux machine:

| Situation | Before | Now |
|---|---|---|
| One client scanning Parquet | 1,128 MB | 600 MB |
| A 20M-row sort in DuckDB | 1,408 MB | 196 MB, and refused |
| Ten DuckDB calls, shared memory | 1,845 MB | up to 726 MB, and most of them refused |
| Ten Parquet scans, shared memory | 1,382 MB | 707 MB |
| Ten CSV scans, drivers loaded and full of handles | 978 MB | 755 MB |
| Ten answers of 16 MiB, the same | 818 MB | 710 MB |

"Before" is the version before each of them was fixed. The most that any of them took in several runs was 755 MB. CI fails when one of them takes more than the 798 MB.

A server that has run for a while is full of handles, so little of the budget is free. What a scan may read ahead is therefore an eighth of all of it, or half of what is free if that is less. An eighth of what is free made every scan on a full server read one piece after the other.

Not in the budget: one batch for each call before the server has it, the memory of drivers written in Go under load, and a DuckDB whose profile names its own limit.

## Cancellation and shutdown

- **A cancelled call** has its statement cancelled in the database, and keeps no handle, whenever the cancellation arrives. A `query_database` statement that changes data is not undone by stopping the reading of its rows. A load on one connection, the default, is one transaction and is rolled back; what was already committed by then stays. A load over `parallelConnections` is not one transaction, and the rows it has written stay. So a cancelled load is not proof that nothing was written: stderr says what became of it, and the README's [Stopping a call](README.md#stopping-a-call) has the details.
- **End of input:** running calls are answered and clients may go on fetching until `--drain-seconds` is over; a fetch still in progress then is cut off. If nothing had to be stopped, the exit code is 0. Calls still running after `--drain-seconds` are stopped and the exit code is 1. Calls the client had already cancelled are not waited for.
- **SIGTERM or SIGINT:** calls are stopped at once; sockets are removed in every case.

## How it is tested

- **Unit tests** (`tests/test_*.cpp`) for what is in the headers.
- **Server tests** (`tests/test_*.py`) start the real binary and speak JSON-RPC to it, against SQLite, DuckDB, PostgreSQL, MySQL, Flight SQL, and S3 and Azure emulators.
- **Client tests** in `python/tests` and `test/` check that the Python and TypeScript clients read the same rows.
- **The page** is shown in Chromium (`tests/view`), by the host's end of MCP Apps as its official SDK has it, with answers of the real binary and a few that are written in the test.
- **CI** runs all of them. The README says on which builds, and what it requires: [Tested](README.md#tested).

## Known limitations

- Linux only: sealed memfds and the claim socket have no equivalent elsewhere yet.
- A legacy JSON-RPC batch is answered only when its last member is, so one stuck member holds back the others' answers.
- A driver that cannot be interrupted (SQLite) runs on after a cancellation until its statement ends.
- The JSON-LD checks do not follow every feature of a context; what they do not cover is exported unchecked.
- The table in the chat shows the rows of the answer and no others: the page cannot ask for more yet.

[#1]: https://github.com/josaum/mcp-arrow/pull/1
[#4]: https://github.com/josaum/mcp-arrow/pull/4
[#5]: https://github.com/josaum/mcp-arrow/pull/5
[#9]: https://github.com/josaum/mcp-arrow/pull/9
[#10]: https://github.com/josaum/mcp-arrow/pull/10
[#14]: https://github.com/josaum/mcp-arrow/pull/14
[#15]: https://github.com/josaum/mcp-arrow/pull/15
[#31]: https://github.com/josaum/mcp-arrow/pull/31
[#33]: https://github.com/josaum/mcp-arrow/pull/33
