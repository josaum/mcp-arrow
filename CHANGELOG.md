# Changelog

What changed for the people who use the three packages of this repository: the C++ server (`cpp/`), the Python package (`python/`) and the TypeScript package (`src/`). The form is that of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Every line names its package and its pull request.

A pull request that changes what a user or an operator sees adds its line under "Unreleased", in the same pull request. "Changed" is for what can break a setup that worked, and says what to do about it. Changes to tests, to CI and to the inside of a program need no line.

This file starts after commit `842f123` (2026-12-31). The Python and TypeScript packages and the data plane were here by then, at 2.3.0. A release gives "Unreleased" the version and the date, and the three packages have that version together.

The envelope of the data plane has a version of its own, 1.0.0 ([docs/data-plane.md](docs/data-plane.md)). A change to it is named as such under "Changed".

## [Unreleased]

### Added

- integrations: where no `leanbc-arrow` is installed, `leio-sql` downloads 0.2.1 of it at the first use of `lean_proofs`, and keeps it if its checksum is right. Before, it had to be built with Rust. One from before 0.2.1 has to be replaced: it accepts proofs of `False` ([#50])
- site: update the landing page with the MCP Apps table view, process-wide `--memory-limit`, and the `integrations/leio-code` (`leio-sql`) and `integrations/qwen-code` integrations

## [2.4.0] - 2027-01-02

### Added

- cpp: `arrow_mcp_server`, one C++ program that is an MCP server on stdin and stdout. It puts databases and object storage behind the handles of this repository, with the tools `query_database`, `scan_object_storage`, `ingest_arrow_handle` and `export_handle_jsonld`. python, ts: a small result carries its envelope as well as its rows, so that its handle can be passed to another server ([#1])
- cpp: `--memory-limit`, one limit in bytes for the whole process. 256 MiB of it are set aside for the process itself, and `--max-held-bytes` and `--max-result-bytes` share the rest ([#9])
- cpp: `query_handles` runs one SQL statement over any number of earlier results, wherever they came from. python, ts: the clients find a handle of another server inside an argument as well, which is where `query_handles` has them ([#14])
- cpp: `scan_object_storage` reads Arrow streams as well as Arrow files. A stream that ends without an end marker is said to be one, and several streams in one file are one table when they have the same columns ([#15])
- cpp: in a host that shows MCP Apps, the answer of `query_database`, `scan_object_storage` and `query_handles` comes with its first rows as a table in the conversation. The server has a page for that, as its one resource, which any client may read, and names it in its tools only to the clients that say that they show such pages: for every other client the list of tools and every answer of a tool are what they were. `--table-view all` is for a host that shows pages and does not say so, and `--table-view none` leaves the page out. The page shows the rows of the answer. In a host that passes a page's calls on, a person can also read further, sort by a column and filter by one: the page does that with a tool of its own, `query_table_view`, which runs a statement over the handle, makes no handle and answers with 200 rows and 256 kB at most. A table that is read stays: each read of the page keeps its handle for one lease more, for 10 leases at most, and after that the page says that the table is gone. The page has a line for an SQL statement of the person's own over the table, and all of it works from the keyboard. NaN and infinity are named there, and not shown as `null`, and what the answer remarks on its rows is shown with them ([#33], [#34], [#35], [#36])
- cpp: an architecture document, `cpp/ARCHITECTURE.md` ([#7])
- site: a landing page, badges in the README, and deployment to GitHub Pages (`41e0b77`, which was pushed to `main` without a pull request)
- all: the project is licensed under Apache 2.0 ([#12])
- integrations: `integrations/leio-code`, a stdio MCP server with the data-plane extension that serves a leio-code-indexed repo's real exports — symbols (`search.arrow`), the compiled knowledge wiki (`articles.arrow`), the formal wiki graph (`formal.nq`), and live `graph`/`sparql`/`explain` queries (the FCA lattice trail). Large answers leave the model context as a summary + handle, fetched out of band; the GB-scale code-graph N-Quads export is queried through the leio-code CLI, never loaded into the process. It is the command `leio-sql` of the Python package, which one line of `uvx` starts, and it downloads leio-code where there is none. Its tool `sql` joins them, and an answer of the graph, in DuckDB, and has the declarations of Lean 4 and what uses what; `lean_proofs` has leanbc check what a proof rests on. Answers are about the code as it is at that moment, and a client without the data plane gets at most 65536 bytes of rows. Pairs with `integrations/qwen-code` ([#40], [#44], [#45])
- integrations: a Qwen Code extension, `integrations/qwen-code`, that gives Qwen the data plane. Its bridge MCP server is the extension-capable client: a large result stays in the bridge as a local handle, and the model gets a summary, bounded slices, schema, stats and export to Arrow IPC, JSON or CSV. A local handle in a tool argument becomes the server's own id again, and a call to another server carries the source envelope. Flight tickets are followed to this machine only, unless `ARROW_FLIGHT_HOSTS` names more. An answer of `arrow_head` or `arrow_slice` has at most `ARROW_ANSWER_MAX_BYTES` (65536), and `arrow_export` writes only inside `ARROW_EXPORT_DIR` ([#41])

### Changed

- cpp: **the server opens only what is listed.** Started without `--allow`, it opens only databases in memory. Before, it opened every database and path that its process could reach. A setup without `--allow` needs `--allow` for its sources, or `--allow '*'` ([#4])
- cpp: a directory is scanned as a whole only if it was listed with `/` at its end. To scan one that was listed without it, list it with the `/` ([#5])
- cpp: a path that is given to `--allow` from where the server is started may have no `..` in it. The server stops at start and says so: write the path without it ([#5])
- ts: `rowsFromTable` gives the keys of a map as text, and nested lists and structs as the Python client does. A decimal or a timestamp inside a union is read by the place of its value, where it came as digits or with a fraction ([#1])
- cpp: **the process stays within one budget**, which `--max-held-bytes` and `--max-result-bytes` make together. What does not fit is refused, and is not queued. A question that runs out of memory is an error, where it used to answer with its first rows. The defaults are larger, 8 GiB in all on every machine: one with less memory, or a container with a lower limit, needs `--memory-limit` ([#9])
- cpp: DuckDB gets a share of the budget and writes nothing to disk, so a large sort fails. SQL that names `memory_limit`, `max_memory` or `temp_directory` and has `SET`, `RESET` or `PRAGMA` anywhere is refused. A DuckDB profile with `lock_configuration` has to set `memory_limit` and `temp_directory` itself, or it is refused. SQLite has 64 MB for all its connections ([#9])
- cpp: a JSON-RPC batch has at most 4,096 messages, its answers count as memory, and tool calls that wait or run may have 64 MiB of messages in all ([#9])
- cpp: what CSV files and long answers take counts against the budget. A large CSV file needs a `--max-held-bytes` of about 10 MB or more: with less it is refused, where it used to be read without being counted. If there is no room for the rows of an answer, a question is refused ([#10])
- cpp: in `query_handles`, a `numeric` of PostgreSQL is a decimal where every value of the column is a number that one decimal holds. It was text, and as text `MIN` of 2 and 10 was "10". Text that meets such a decimal in the SQL, a number in quotes or a column of text, becomes the decimal's type where the two are compared or joined, and is rounded to it or refused; in a `UNION` the decimal becomes text. Write numbers without quotes, and cast a column of text ([#15])
- cpp: the server says the version of the repository for its own, in `--version` and to its clients. It said 0.1.0 ([#22])

### Fixed

- cpp: SQL in a DuckDB in memory could write three files, `:memory:.wal`, `:memory:.wal.checkpoint` and `:memory:.wal.recovery`, into the directory that the server was started in, and a later call could read them. That went for `query_handles` on every server, and for `query_database` on `duckdb://` unless `--allow '*'` was given. No other file could be reached. Such a database has no file system now ([#35])
- cpp: what three readers reproduced in the server as it was merged. Among it: a Parquet row group without rows is not read any more, where Arrow ended the process over one whose column is a dictionary of an extension type. A call that is cancelled keeps no handle. A table of small batches goes over Flight batch by batch, and not a few rows a message. A JSON-LD context that makes a keyword of a column is refused: readers gave up on such documents, or dropped statements without a word. ts: a timestamp was read up to 1 ms forward, and a dictionary with 64-bit indices threw. The pull request has the whole list ([#5])
- python: the client takes unions and tables without rows. The data plane puts its sockets in `/tmp` when the temporary directory is too deep for the path of a Unix socket, where it offered no shared memory at all ([#1])
- cpp: memory that handles had taken did not all go back after they were released. glibc kept up to 32 MiB at the end of each of its eight heaps, a different amount each time. A heap keeps 4 MiB now ([#31])
- cpp: the keys of a JSON-LD map are not read as properties. The English text of a map by language was refused as "not an IRI" ([#6])
- cpp: the server ended when some columns of an Arrow file with some hundred record batches were read for a few rows, after a few such scans ([#15])
- cpp: the server ended on a table whose numeric column declares no digits at all, which a file can claim ([#15])
- cpp: a result that was cut inside a batch kept the whole batch where a column has views, and did not count it ([#15])
- docs: the READMEs say what the server does now ([#8])
- site: three claims on the landing page were wrong or left something out ([#11])

[#1]: https://github.com/josaum/mcp-arrow/pull/1
[#4]: https://github.com/josaum/mcp-arrow/pull/4
[#5]: https://github.com/josaum/mcp-arrow/pull/5
[#6]: https://github.com/josaum/mcp-arrow/pull/6
[#7]: https://github.com/josaum/mcp-arrow/pull/7
[#8]: https://github.com/josaum/mcp-arrow/pull/8
[#9]: https://github.com/josaum/mcp-arrow/pull/9
[#10]: https://github.com/josaum/mcp-arrow/pull/10
[#11]: https://github.com/josaum/mcp-arrow/pull/11
[#12]: https://github.com/josaum/mcp-arrow/pull/12
[#14]: https://github.com/josaum/mcp-arrow/pull/14
[#15]: https://github.com/josaum/mcp-arrow/pull/15
[#22]: https://github.com/josaum/mcp-arrow/pull/22
[#31]: https://github.com/josaum/mcp-arrow/pull/31
[#33]: https://github.com/josaum/mcp-arrow/pull/33
[#34]: https://github.com/josaum/mcp-arrow/pull/34
[#35]: https://github.com/josaum/mcp-arrow/pull/35
[#36]: https://github.com/josaum/mcp-arrow/pull/36
[#40]: https://github.com/josaum/mcp-arrow/pull/40
[#41]: https://github.com/josaum/mcp-arrow/pull/41
[#44]: https://github.com/josaum/mcp-arrow/pull/44
[#45]: https://github.com/josaum/mcp-arrow/pull/45
[#50]: https://github.com/josaum/mcp-arrow/pull/50
