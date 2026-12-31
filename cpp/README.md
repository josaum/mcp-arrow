# arrow_mcp_server: databases and object storage behind Arrow handles

One C++ program that is an MCP server on stdin and stdout. It runs SQL through Arrow ADBC, reads Parquet, Arrow IPC and CSV from S3, Azure and local disk, and writes either into a database table. Tools answer with a summary and a handle. The rows stay in the server, in sealed shared memory and behind Arrow Flight, and move from tool to tool without passing through the model.

It speaks MCP 2026-07-28, and the 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05 handshake for older clients. JSON-RPC batches are accepted after a handshake on 2025-03-26, the one version that has them. Handles follow this repository's data plane ([docs/data-plane.md](../docs/data-plane.md)), so the Python `DataClient` and `DataPlane` work with it in both directions.

Built against Apache Arrow C++ 27.0.0 and the ADBC 25 driver manager (1.13.0), as C++23. Linux only for now.

## Build

```bash
# Arrow and ADBC from the Apache APT repository (Ubuntu 24.04 shown)
wget https://packages.apache.org/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-noble.deb
sudo apt install -y ./apache-arrow-apt-source-latest-noble.deb
# The repository moves on to later releases. This builds with Arrow 27 and ADBC 25.
printf 'Package: libarrow* libparquet*\nPin: version 27.0.0-*\nPin-Priority: 1001\n\nPackage: libadbc*\nPin: version 25-*\nPin-Priority: 1001\n' \
  | sudo tee /etc/apt/preferences.d/arrow
sudo apt update
sudo apt install -y cmake ninja-build g++ libssl-dev libsimdjson-dev libadbc-driver-manager-dev \
  libarrow-dev libarrow-compute-dev libarrow-dataset-dev libarrow-flight-dev libparquet-dev \
  libarrow-s3-dev libarrow-azure-dev        # the last two only for s3:// and abfss://

cmake -S cpp -B cpp/build -G Ninja
cmake --build cpp/build
ctest --test-dir cpp/build                 # three unit tests. The others are under "Tested" below
```

GCC 13 and Clang 18 both build it without warnings. C++26 is used where CMake lists it for the compiler, which takes a CMake newer than 3.28 and Clang 17 or GCC 14 at least; `-DCMAKE_CXX_STANDARD=23` keeps it off. `-DARROW_MCP_SANITIZE=ON` builds with AddressSanitizer and UBSan.

Two more options are off by default. `-DARROW_MCP_NATIVE=ON` tunes the program for the CPU it is built on, and it may then not run on another. `-DCMAKE_INTERPROCEDURAL_OPTIMIZATION=ON` turns on link-time optimization, and the build takes longer. Both work, and neither makes much of a difference: the heavy work is done in Arrow's libraries and the drivers, which these options do not reach.

## Drivers and connections

A database is reached through an ADBC driver that is installed on the machine. [`dbc`](https://docs.columnar.tech/dbc/) installs them:

```bash
export ADBC_DRIVER_PATH=$HOME/.local/share/adbc-drivers     # any directory; the server must see the same variable
for driver in postgresql mssql mysql databricks duckdb sqlite flightsql; do dbc install $driver; done
```

A tool call names its database by URI. The scheme picks the driver by name; nothing in a call can name a library by path.

| URI | Driver |
|---|---|
| `postgresql://user@host/db` | `postgresql` |
| `mssql://…`, `mysql://…`, `databricks://…` | `mssql`, `mysql`, `databricks`. The `mysql` driver (0.9.0) does not work with MariaDB: it asks for a variable that only MySQL has. |
| `duckdb:///path/to/file.db`, with `?access_mode=read_only` if wanted, or `duckdb://` | `duckdb` |
| `sqlite:///path/to/file.db`, or `sqlite://` | `sqlite` |
| `flightsql://host:port`, `flightsql+tls://host:port` | `flightsql` |
| `profile://name` | Whatever the profile says |
| any other `scheme://…` | Passed to the driver manager, which looks for a driver of that name |

`duckdb://` and `sqlite://` without a file are databases in memory. They last for one call.

DuckDB has to be 2.0 or newer, and the tests run with 2.0.1, the latest release. Older drivers are refused: with them, a load that fails can leave a part of its rows in the table.

A **profile** keeps the address and the secrets out of the conversation. It is a TOML file, `name.toml`, in `~/.config/adbc/profiles/` or a directory listed in `ADBC_PROFILE_PATH`:

```toml
profile_version = 1
driver = "postgresql"

[Options]
uri = "postgresql://reporting:{{ env_var(WAREHOUSE_PASSWORD) }}@db.internal:5432/sales"
```

The model then only ever writes `profile://warehouse`. The driver manager puts the value of the variable into the URI as it is, so a `/`, `@`, `?` or `%` in the password has to be percent-encoded there. When the connection fails, the answer says no more than that and the database's error code. What the driver said is on stderr, because drivers quote the address and pieces of the password.

## Connect a client

```json
{
  "mcpServers": {
    "arrow": {
      "command": "/path/to/arrow_mcp_server",
      "args": ["--allow", "profile://", "--allow", "s3://reports/"],
      "env": { "ADBC_DRIVER_PATH": "/home/me/.local/share/adbc-drivers", "WAREHOUSE_PASSWORD": "…" }
    }
  }
}
```

## Tools

| Tool | What it does |
|---|---|
| `query_database` | Runs one SQL statement and keeps the result as an Arrow table. Partitioned results (Flight SQL, Databricks) are read side by side. |
| `scan_object_storage` | Reads one file, or every file under a prefix as one dataset; `key=value` directories become columns. `filter` chooses the rows. |
| `ingest_arrow_handle` | Writes the table behind a handle into a database table with `AdbcStatementBindStream`. |
| `export_handle_jsonld` | Returns the first rows behind a handle as a JSON-LD 1.1 document. |

An argument that a tool does not have is refused, and the answer lists the ones it has.

An answer looks like this. The model sees the text; `structuredContent` says the same as JSON-LD (`dcat:Dataset`, `prov:Entity`, with the source, the time and the lease).

```
2 rows in 3 columns (71 bytes), held as Arrow handle hdl_01MB5XRNH6F174AYGST7ZABE0G until 2026-12-31T11:32:04.550Z.
Schema: [id: int32, price: decimal128(3, 2), item: string]
All 2 rows:
{"id":1,"price":"3.50","item":"tea"}
{"id":2,"price":"4.25","item":"coffee"}
```

**Running SQL.** A result is cut at `maxRows` and at `--max-result-bytes`, and the answer says so. A question that is cut is stopped in the database. A statement that changes data runs to its end, whatever is shown of its rows. Results come in layouts that every Arrow library reads, as from the Python data plane: run-end encoded columns, list views and 32- and 64-bit decimals are converted. SQLite has no types for its columns: they are taken from the rows, so an empty result has only integers, and a column that changes its type later needs a `CAST`.

**Reading files.** `columns` and `filter` choose what is read. `{"year": 2024, "region": ["eu", "us"]}` keeps the rows where every column named has its value, or one of its values; `null` stands for a missing value, and `maxRows` counts the rows that are kept. Values are written the way an answer shows them, with dates, times and decimals as text and bytes as base64. One that does not fit the type of its column is refused. What cannot have such a row is not read: `key=value` directories, and row groups of Parquet files whose statistics rule it out. With a filter, string and binary views and run-end encoded columns come back in plain types.

On S3 and Azure up to 32 small files are read at a time, and fewer when few rows are wanted or the files are large. The bytes of Parquet and Arrow files count against the server's memory limits from when they are read, not only once they are decoded: a row group or record batch that is larger than `--max-held-bytes` and `--max-result-bytes` together is refused, unless `columns` leaves enough of it out. CSV is read in blocks of 1 MB that are not counted, up to about 50 MB of them for each file being read.

**Storage URIs.** `s3://bucket/prefix?region=eu-west-1` (also `endpoint_override=` and `scheme=` for compatible stores), with credentials from the usual AWS environment and files. `abfss://container@account.dfs.core.windows.net/path` or `abfss://account.blob.core.windows.net/container/path`, with Azure's default credential chain, or `credential_kind`, `tenant_id`, `client_id` and `client_secret` in the query, or a SAS token appended to it. Arrow 27 does not take an account key in the URI. A local path, or `file:///path`. Files whose names start with `.` or `_` are skipped. Arrow IPC means the file format; a stream file is not readable as a dataset.

**Writing.** `mode` is `create`, `append`, `replace` or `create_append`; `columns`, `rename` and `maxRows` choose what is written.

- **All or nothing.** With one connection, the default, the write is one transaction: a failure rolls back, and the error says so. MySQL ends the transaction when a table is made. There a new or replaced table is loaded under a name of its own, and takes its place when it is complete (`staged`). `parallelConnections` up to 16 writes over several connections at once. That is faster on a database server and not one transaction: the error then says how many rows may have stayed. SQLite has one writer at a time, and gets one connection.
- **Into a table that is there.** Columns are matched by name, and their values are given the types of the table. What would lose something is refused, with the name of the column: 30.5 for a `bigint`, a timestamp for a `date`. PostgreSQL fills in the columns that the rows do not have; the drivers of DuckDB and MySQL need all of them.
- **Types.** Layouts that most drivers cannot bind (string and binary views, dictionaries, run-end encoding) are rewritten to plain ones first. DuckDB takes them as they are, and gets the ones that it misreads as plain ones. A `numeric(10,2)` of PostgreSQL arrives as a decimal. One without limits arrives as text, except in PostgreSQL itself, and the answer says so. What a driver has no type for is refused by the driver: PostgreSQL has no struct, SQLite no lists, DuckDB no half floats.
- **How much.** A copy has the rows that its handle has, and a handle is cut at the `maxRows` of its query (1,000,000 unless given) or scan (5,000,000), and at `--max-result-bytes`. If it was, the answer says so (`sourceTruncated`).
- **Side by side.** Calls that name one DuckDB file, by its path or through a profile, share one database in this process. DuckDB itself would let them overwrite each other's work.

**Stopping a call.** `notifications/cancelled` stops the statement in the database and undoes a load. No answer is sent. A driver that cannot be interrupted, such as SQLite's, goes on for itself, and other calls do not wait for it.

**Provenance.** The answers of several calls make one graph in PROV-O. A handle `prov:wasDerivedFrom` the database, file or prefix it was read from; `prov:hadPrimarySource` says the same. A table that was written `prov:wasDerivedFrom` its handle, and has its database as `prov:atLocation`. So the result of a later query of that database, by the same URI, can be followed to the tables that were written there, and to where those came from. Which of them the query read is not claimed: nobody looks into the SQL. (A database in memory is a new one in every call.) All of these are IRIs: a local path becomes `file:///…`, characters that no IRI has are percent-encoded, and a table is the URI of its database with `#schema=archive&table=orders` behind it.

**JSON-LD.** `query_database` takes `jsonldSubjectTemplate` (RFC 6570 levels 1 and 2 over column names; `{first%20name}` is the column `first name`), `jsonldContext`, `jsonldType` and `jsonldLayout`, and stores them in the table's schema metadata (`jsonld:*`), where files can carry them too. If they do not fit what the statement returned, the table is held without them and the answer says why.

- `framed_entities` gives a node per row. A table that brings no context gets one: every column is a property under `urn:mcp:arrow:column:` with the datatype it has, and lists, structs and maps are JSON literals (`@json`), because an array in JSON-LD is a set and would lose its order. A table with a context of its own says itself what its lists are, and its structs are nodes.
- `rdf_quads` reads the text columns `subject`, `predicate`, `object` and optionally `object_datatype`, `object_language` and `graph`, and gives expanded JSON-LD. A term that is not an absolute IRI, or a blank node label where RDF allows one, is refused: readers would drop its statement, or the whole document.
- A context is pinned by the SHA-256 of its canonical form (RFC 8785). One that refers to another context by address is refused unless that address is given with `--allow-context`: an export never makes its reader fetch something.
- Only that metadata speaks JSON-LD. The name of a column, of a struct field or of a map key is data at any depth. One that looks like a keyword (`@context`, `@id`) is written with a leading `_`, as is one that already looks escaped (`_@id` becomes `__@id`), so no two names become one.
- A document is at most 256 kB as written, of whole rows or statements. A second text block says what was left out.

## Fetching the rows

- **A client with the `io.github.josaum/arrow` extension** gets the envelope in the result's `_meta`: `shm-memfd` on the same machine (a sealed memfd passed over a Unix socket), Flight over a Unix socket, or Flight over TCP. Results under the inline threshold arrive as plain rows, unless those take more than 1 MiB as JSON. So do the rows of a client that no transport reaches, up to 16 MiB of them. Leases are extended and released with the extension's requests.
- **Any Arrow Flight client** can use the handle id as the ticket, at the `flightLocation` in `structuredContent`: `pyarrow.flight.connect(location).do_get(pyarrow.flight.Ticket(b"hdl_…"))`. `--private-tickets` turns this off. The location is on TCP, or at the Unix socket that `--flight-uri` names. In that case Flight is not on TCP at all, so no transport reaches a client that only accepts `flight-grpc`.
- **Another MCP server's handle** can be the input of `ingest_arrow_handle` and `export_handle_jsonld`. The host passes its envelope in `_meta["io.github.josaum/arrow-inputs"]`, as `DataClient.call_tool` does. The bytes are claimed from sealed memory or fetched over Flight, and checked: seals, size, digest, full Arrow validation.
- **A small result** whose rows are in the message has its envelope as well, so that its handle can be passed on too. The envelope names Flight if the client takes that, because shared memory costs a file descriptor for each handle.

## Options

```
--allow SOURCE           Only open this source, to read or to write. A SOURCE ending in '/' allows everything under it, and
                         one like profile:// everything of its kind.
--allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Without it, only this machine.
--allow-context URL      A JSON-LD context may refer to the context at URL.
--private-tickets        Do not accept a handle id as a Flight ticket.
--flight-uri URI         Where Flight listens: grpc+tcp://host:port, or grpc+unix:///path for a Unix socket that only this
                         user can reach. Default grpc+tcp://127.0.0.1:0, any free port.
--flight-advertise URI   The address clients should use, if it differs.
--lease-seconds N        Default 180.
--drain-seconds N        How long running calls and clients fetching rows may go on after the input has ended. Default 30.
--inline-threshold N     Default 32768 bytes. The larger of this and the client's applies.
--max-result-bytes N     Default 1 GiB for one result, counted as the memory it keeps. The batch that crosses it is cut,
                         partitions read side by side share it, and the answer says when it was cut.
--max-held-bytes N       Default 4 GiB for all handles; the oldest go first. One result can have no more than this either.
--input-timeout-seconds N  Default 60. A server that holds a handle and sends nothing for so long is given up.
```

**Where Flight listens.** Every host that has the server registered starts one of its own, with the same options. If the port in `--flight-uri` is taken, the server listens on a free one and says so on stderr; clients read the address from the answers. With `--flight-advertise` the address is a promise to others, and a taken port is an error. So is a Unix socket that somebody answers; one that a killed server left is replaced. A server that listens on `0.0.0.0` or `[::]` sends its clients to `127.0.0.1`: those on other machines need `--flight-advertise`.

**When it stops.** At the end of its input the server answers the calls that are still running, lets clients finish the rows they are fetching, and exits with 0. Calls that are still running after `--drain-seconds` are stopped as if they had been cancelled: stderr says how many, and the exit code is 1. SIGTERM and SIGINT stop them at once, also during that wait, and the exit code is 0 unless one does not stop within 3 seconds. The server's sockets are removed in each case. Those of a server that was killed are removed by the next one that starts in the same temporary directory, once they are a minute old.

## Before you give it to a model

- `query_database` runs whatever SQL it is given, including `DROP`. Connect it with a database user that may only do what the model should. The tool is marked destructive so that hosts ask.
- Without `--allow` every database and path the process can reach is open to the model. List the sources. A URI under a listed one is refused if a parameter in it could lead somewhere else (`host`, `endpoint_override` and the like), or if a link on its path does. Give the whole URI with its parameters to allow such a one.
- SQL can open files too. With `--allow`, DuckDB is started with `enable_external_access = false`. SQLite has no such setting, so it only gets statements that are known to stay in their file, and `ATTACH` and `VACUUM INTO` are not among them. A profile is opened as its author wrote it, and what a database server lets SQL do is up to that server.
- A URI in a call can carry a password. It is taken out of every answer and of `prov:hadPrimarySource`, as are the values of parameters that are not known to be harmless, but it has been in the conversation. Use profiles.
- Handles are bearer references with 80 random bits. Flight listens on loopback unless you say otherwise, without TLS. On a shared machine, `--flight-uri grpc+unix:///path` keeps other users out.
- Everything read from files, from other servers and from Flight is validated in full before it is used, and reading is bounded by the memory options above.
- A Flight message of another server that is not compressed is in memory before it can be counted, one at a time.

## Tested

```bash
pip install "./python[dev]" -r cpp/tests/requirements.txt
npm install -g azurite                                              # for the tests against Azure
export ARROW_MCP_TEST_MYSQL=mysql://user:password@127.0.0.1:3306    # for the tests against MySQL
python -m pytest cpp/tests
```

This starts the server as a process and checks it from outside: the protocol with the official MCP SDK in both eras, each transport with this repository's Python client, 57 Arrow types round-tripped, and JSON-LD with `pyld`. With drivers in `ADBC_DRIVER_PATH` it runs against SQLite and DuckDB, a PostgreSQL it starts itself, the MySQL server that is named, and Flight SQL servers written in the tests; with `moto` and Azurite, against S3 and Azure emulators. What is written is read back with other clients. The SQLite driver is needed for all of it. Tests whose driver or server is missing are skipped, and say so. CI has them all, and runs the suite on a sanitizer build as well.

Not exercised against a live service: SQL Server and Databricks (their drivers load and try to connect), real AWS and Azure accounts, and Google Cloud Storage. macOS and Windows are not supported: the shared-memory route is Linux's.

## Notes on the design

Where this differs from the design it started from:

- **Names and envelope.** It uses this repository's `io.github.josaum/arrow` extension and `io.github.josaum/arrow-inputs`, not `org.apache.arrow/*`, so the existing clients work unchanged.
- **Drivers by name only.** The model never supplies a driver path or an entry point.
- **`jsonld_arrow.hpp` is a decoder.** It writes JSON-LD from Arrow. There is no JSON-LD to Arrow encoder, no RDFC-1.0 canonicalization, and digests are SHA-256 only.
- **No `pipe_storage_to_database`.** A scan and an ingest are two calls with a handle between them, so a copy is limited to what one handle holds (see "Writing").
- **No `dcterms:conformsTo`.** An answer says where a table came from, and not which SHACL or OWL shape it conforms to: no tool takes a shape, or checks one.
- **Buffers in shared memory are aligned to 8 bytes**, which is what the Arrow format requires, and not to 64. Arrow's file writer has an option for 64, but it only pads the head of each message. A consumer that needs 64 has to copy them, for example with `arrow::util::EnsureAlignment`.
- **Arrow C++ 27 gaps worked around** (`include/adbc_ingest.hpp`): the list-view to list cast writes one offset too few; dictionaries and run-end encoded columns whose values are string views cannot be cast or decoded, so they are decoded with `take`.
- **No I/O pool of its own.** Scans use Arrow's, which is given 64 threads. What limits the requests to a store is how many files are read at a time.
- **simdjson is linked statically and hidden** (`include/simdjson_private.hpp`): `libparquet.so` exports its own copy of simdjson, and a program that links both dynamically runs a mixture of the two.
