# arrow_mcp_server: databases and object storage behind Arrow handles

One C++ program that is an MCP server on stdin and stdout. It runs SQL through Arrow ADBC, reads Parquet, Arrow IPC and CSV from S3, Azure and local disk, and writes either into a database table. Tools answer with a summary and a handle. The rows stay in the server, in sealed shared memory and behind Arrow Flight, and move from tool to tool without passing through the model.

It speaks MCP 2026-07-28, and the 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05 handshake for older clients. Handles follow this repository's data plane ([docs/data-plane.md](../docs/data-plane.md)), so the Python `DataClient` and `DataPlane` work with it in both directions.

Built against Apache Arrow C++ 27.0.0 and the ADBC 25 driver manager (1.13.0), as C++23. Linux only for now.

## Build

```bash
# Arrow and ADBC from the Apache APT repository (Ubuntu 24.04 shown)
wget https://packages.apache.org/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-noble.deb
sudo apt install -y ./apache-arrow-apt-source-latest-noble.deb && sudo apt update
sudo apt install -y cmake ninja-build g++ libssl-dev libsimdjson-dev libadbc-driver-manager-dev \
  libarrow-dev libarrow-compute-dev libarrow-dataset-dev libarrow-flight-dev libparquet-dev \
  libarrow-s3-dev libarrow-azure-dev        # the last two only for s3:// and abfss://

cmake -S cpp -B cpp/build -G Ninja
cmake --build cpp/build
ctest --test-dir cpp/build                 # three unit tests
python -m pytest cpp/tests                 # the server as a process: see "Tested" below
```

GCC 13 and Clang 18 both build it without warnings. C++26 is used when CMake offers it, or with `-DCMAKE_CXX_STANDARD=26`. `-DARROW_MCP_SANITIZE=ON` builds with AddressSanitizer and UBSan.

## Drivers and connections

A database is reached through an ADBC driver that is installed on the machine. [`dbc`](https://docs.columnar.tech/dbc/) installs them:

```bash
export ADBC_DRIVER_PATH=$HOME/.local/share/adbc-drivers     # any directory; the server must see the same variable
dbc install postgresql mssql mysql databricks duckdb sqlite flightsql
```

A tool call names its database by URI. The scheme picks the driver by name; nothing in a call can name a library by path.

| URI | Driver |
|---|---|
| `postgresql://user@host/db` | `postgresql` |
| `mssql://…`, `mysql://…`, `databricks://…` | `mssql`, `mysql`, `databricks` |
| `duckdb:///path/to/file.db`, `duckdb://` (in memory) | `duckdb` |
| `sqlite:///path/to/file.db`, `sqlite://` (in memory) | `sqlite` |
| `flightsql://host:port`, `flightsql+tls://host:port` | `flightsql` |
| `profile://name` | Whatever the profile says |
| any other `scheme://…` | Passed to the driver manager, which looks for a driver of that name |

A **profile** keeps the address and the secrets out of the conversation. It is a TOML file, `name.toml`, in `~/.config/adbc/profiles/` or a directory listed in `ADBC_PROFILE_PATH`:

```toml
profile_version = 1
driver = "postgresql"

[Options]
uri = "postgresql://reporting:{{ env_var(WAREHOUSE_PASSWORD) }}@db.internal:5432/sales"
```

The model then only ever writes `profile://warehouse`. The driver manager fills in the environment variable when it connects.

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
| `scan_object_storage` | Reads one file, or every file under a prefix as one dataset; `key=value` directories become columns. |
| `ingest_arrow_handle` | Writes the table behind a handle into a database table with `AdbcStatementBindStream`. |
| `export_handle_jsonld` | Returns the first rows behind a handle as a JSON-LD 1.1 document. |

An answer looks like this. The model sees the text; `structuredContent` says the same as JSON-LD (`dcat:Dataset`, `prov:Entity`, with the source, the time and the lease).

```
2 rows in 3 columns (71 bytes), held as Arrow handle hdl_01MB5XRNH6F174AYGST7ZABE0G until 2026-12-31T11:32:04.550Z.
Schema: [id: int32, price: decimal128(3, 2), item: string]
All 2 rows:
{"id":1,"price":"3.50","item":"tea"}
{"id":2,"price":"4.25","item":"coffee"}
```

**Storage URIs.** `s3://bucket/prefix?region=eu-west-1` (also `endpoint_override=` and `scheme=` for compatible stores), with credentials from the usual AWS environment and files. `abfss://container@account.dfs.core.windows.net/path` or `abfss://account.blob.core.windows.net/container/path`, with Azure's default credential chain, or `credential_kind`, `tenant_id`, `client_id` and `client_secret` in the query, or a SAS token appended to it. Arrow 27 does not take an account key in the URI. A local path, or `file:///path`. Files whose names start with `.` or `_` are skipped. Arrow IPC means the file format; a stream file is not readable as a dataset.

**Writing.** `mode` is `create`, `append`, `replace` or `create_append`; `columns`, `rename` and `maxRows` choose what is written. With one connection, the default, the write is one transaction: a failure rolls back, and the error says so. `parallelConnections` up to 16 writes over several connections at once; that is faster on a database server, is not one transaction, and the error then says how many rows may have stayed. Layouts that most drivers cannot bind (string and binary views, list views, dictionaries, run-end encoding) are rewritten to plain ones first, except for DuckDB, which takes them as they are. What a driver has no type for is refused by the driver: PostgreSQL has no struct, SQLite no lists, DuckDB no half floats.

**JSON-LD.** `query_database` takes `jsonldSubjectTemplate` (RFC 6570 levels 1 and 2 over column names), `jsonldContext`, `jsonldType` and `jsonldLayout`, and stores them in the table's schema metadata (`jsonld:*`), where files can carry them too. `framed_entities` gives a node per row. `rdf_quads` reads columns `subject`, `predicate`, `object` and optionally `object_datatype`, `object_language` and `graph`, and gives expanded JSON-LD. A context is pinned by the SHA-256 of its canonical form (RFC 8785), and one that refers to another context by address is refused unless that address is given with `--allow-context`: an export never makes its reader fetch something. Only that metadata speaks JSON-LD: the name of a column, of a struct field or of a map key is data at any depth, and one that looks like a keyword (`@context`, `@id`) is written with a leading `_`, as is one that already looks escaped (`_@id` becomes `__@id`), so no two names become one. In `rdf_quads` a term that is not an IRI is refused where it would be read as a keyword. A document is at most 256 kB as written, of whole rows or statements; a second text block says what was left out.

## Fetching the rows

- **A client with the `io.github.josaum/arrow` extension** gets the envelope in the result's `_meta`: `shm-memfd` on the same machine (a sealed memfd passed over a Unix socket), Flight over a Unix socket, or Flight over TCP. Results under the inline threshold arrive as plain rows. Leases are extended and released with the extension's requests.
- **Any Arrow Flight client** can use the handle id as the ticket, at the `flightLocation` in `structuredContent`: `pyarrow.flight.connect(location).do_get(pyarrow.flight.Ticket(b"hdl_…"))`. `--private-tickets` turns this off.
- **Another MCP server's handle** can be the input of `ingest_arrow_handle` and `export_handle_jsonld`. The host passes its envelope in `_meta["io.github.josaum/arrow-inputs"]`, as `DataClient.call_tool` does. The bytes are claimed from sealed memory or fetched over Flight, and checked: seals, size, digest, full Arrow validation.

## Options

```
--allow SOURCE           Only open this source, to read or to write. A SOURCE ending in '/' or ':' allows everything under it.
--allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Without it, only this machine.
--allow-context URL      A JSON-LD context may refer to the context at URL.
--private-tickets        Do not accept a handle id as a Flight ticket.
--flight-uri URI         Where Flight listens for TCP. Default grpc+tcp://127.0.0.1:0.
--flight-advertise URI   The address clients should use, if it differs.
--lease-seconds N        Default 180.
--inline-threshold N     Default 32768 bytes. The larger of this and the client's applies.
--max-result-bytes N     Default 1 GiB for one result, counted as the memory it keeps. The batch that crosses it is cut,
                         partitions read side by side share it, and the answer says when it was cut.
--max-held-bytes N       Default 4 GiB for all handles; the oldest go first.
```

## Before you give it to a model

- `query_database` runs whatever SQL it is given, including `DROP`. Connect it with a database user that may only do what the model should. The tool is marked destructive so that hosts ask.
- Without `--allow` every database and path the process can reach is open to the model. List the sources.
- A URI in a call can carry a password. It is taken out of every answer and of `prov:hadPrimarySource`, but it has been in the conversation. Use profiles.
- Handles are bearer references with 80 random bits. Flight listens on loopback unless you say otherwise, without TLS.
- Everything read from files, from other servers and from Flight is validated in full before it is used, and reading is bounded by the memory options above.

## Tested

`python -m pytest cpp/tests` starts the server as a process and checks it from outside: the protocol with the official MCP SDK in both eras, each transport with this repository's Python client, 57 Arrow types round-tripped, and JSON-LD with `pyld`. With drivers in `ADBC_DRIVER_PATH` it runs against SQLite and DuckDB, a PostgreSQL it starts itself, and a Flight SQL server written in the test; with `moto` and Azurite installed, against S3 and Azure emulators. Tests whose driver or emulator is missing are skipped. The whole suite also passes on a sanitizer build with no reports.

Not exercised against a live service: MySQL, SQL Server and Databricks (their drivers load and try to connect), real AWS and Azure accounts, and Google Cloud Storage. macOS and Windows are not supported: the shared-memory route is Linux's.

## Notes on the design

Where this differs from the design it started from:

- **Names and envelope.** It uses this repository's `io.github.josaum/arrow` extension and `io.github.josaum/arrow-inputs`, not `org.apache.arrow/*`, so the existing clients work unchanged.
- **Drivers by name only.** The model never supplies a driver path or an entry point.
- **`jsonld_arrow.hpp` is a decoder.** It writes JSON-LD from Arrow. There is no JSON-LD to Arrow encoder, no RDFC-1.0 canonicalization, and digests are SHA-256 only.
- **No `pipe_storage_to_database`.** A scan and an ingest are two calls with a handle between them.
- **Arrow C++ 27 gaps worked around** (`include/adbc_ingest.hpp`): the list-view to list cast writes one offset too few; dictionaries and run-end encoded columns whose values are string views cannot be cast or decoded, so they are decoded with `take`.
- **simdjson is linked statically and hidden** (`include/simdjson_private.hpp`): `libparquet.so` exports its own copy of simdjson, and a program that links both dynamically runs a mixture of the two.
