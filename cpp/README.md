# arrow_mcp_server: databases and object storage behind Arrow handles

One C++ program that is an MCP server on stdin and stdout. It runs SQL through Arrow ADBC, reads Parquet, Arrow IPC and CSV from S3, Azure and local disk, and writes either into a database table. Tools answer with a summary and a handle. The rows stay in the server, in sealed shared memory and behind Arrow Flight, and move from tool to tool without passing through the model.

Before a model uses it, read [Before you give it to a model](#before-you-give-it-to-a-model): the server runs whatever SQL it is given.

It speaks MCP 2026-07-28, and the 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05 handshake for older clients. JSON-RPC batches are accepted after a handshake on 2025-03-26, the one version that has them. A batch may have at most 4,096 items, including notifications and invalid items. A larger batch is rejected as one error with a null id before any item runs. Handles follow this repository's data plane ([docs/data-plane.md](../docs/data-plane.md)), so the Python `DataClient` and `DataPlane` work with it in both directions.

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
ctest --test-dir cpp/build                 # 3 unit tests. The others are under "Tested" below
```

GCC 13 and Clang 18 both build it without warnings. C++26 is used where CMake lists it for the compiler, which takes a CMake newer than 3.28 and Clang 17 or GCC 14 at least; `-DCMAKE_CXX_STANDARD=23` keeps it off. `-DARROW_MCP_SANITIZE=ON` builds with AddressSanitizer and UBSan.

Five more options are off by default. `-DARROW_MCP_THREAD_SANITIZE=ON` builds with ThreadSanitizer, which is of use for the unit tests, run with `ARROW_DEFAULT_MEMORY_POOL=system`: Arrow and gRPC are not built that way. `-DARROW_MCP_WERROR=ON` makes a compiler warning an error, as CI does. `-DARROW_MCP_COVERAGE=ON` counts the lines that run: after the tests, `gcovr --root cpp --object-directory cpp/build --filter cpp/src/ --filter cpp/include/ --merge-mode-functions=merge-use-line-min` says which ones did not, and CI fails below 95%. `-DARROW_MCP_NATIVE=ON` tunes the program for the CPU it is built on, and it may then not run on another. `-DCMAKE_INTERPROCEDURAL_OPTIMIZATION=ON` turns on link-time optimization, and the build takes longer. Both work, and neither makes much of a difference: the heavy work is done in Arrow's libraries and the drivers, which these options do not reach.

## Drivers and connections

A database is reached through an ADBC driver that is installed on the machine. [`dbc`](https://docs.columnar.tech/dbc/) installs them:

```bash
export ADBC_DRIVER_PATH=$HOME/.local/share/adbc-drivers     # any directory; the server must see the same variable
for driver in postgresql mssql mysql databricks duckdb sqlite flightsql; do dbc install $driver; done
```

The tests run with the versions that [build.yml](../.github/workflows/build.yml) installs. Take those or newer ones: older drivers do less, and have faults that this program cannot see. PostgreSQL's 1.12 does not say which column is a `numeric`, and writes a null inside an array as 0. DuckDB's before 2.0 are refused: with them, a load that fails can leave a part of its rows in the table.

A tool call names its database by URI. The scheme picks the driver by name; nothing in a call can name a library by path.

| URI | Driver |
|---|---|
| `postgresql://user@host/db`, or `postgres://…` | `postgresql` |
| `mssql://…` or `sqlserver://…`, `mysql://…` or `mariadb://…`, `databricks://…` | `mssql`, `mysql`, `databricks`. The `mysql` driver (0.9.0) does not work with MariaDB, also when the URI says `mariadb://`: it asks for a variable that only MySQL has. |
| `duckdb:///path/to/file.db`, with `?access_mode=read_only` if wanted, or `duckdb://` | `duckdb` |
| `sqlite:///path/to/file.db`, or `sqlite://` | `sqlite` |
| `flightsql://host:port`, `flightsql+tls://host:port` | `flightsql` |
| `profile://name` | Whatever the profile says |
| any other `scheme://…` | Passed to the driver manager, which looks for a driver of that name |

`duckdb://` and `sqlite://` without a file are databases in memory. They last for one call.

### `GODEBUG`

Drivers that are written in Go, such as `flightsql`, can stand still for one or two minutes: to collect garbage, Go's runtime waits for a thread that has left the driver already, and what would notice that sleeps for a minute at a time. With `GODEBUG=schedtrace=2147483647` in the environment it does not sleep. Go only looks at the environment that a process began with, so on Linux the server starts itself over once with that setting, as the same process. It takes 0.2% of a CPU, and prints a line to stderr, `SCHED …`, once the machine has been up for 24 days. A `schedtrace` of your own is left as it is, and `GODEBUG=schedtrace=0` turns this off. Linux keeps 15 characters of the name of a process, so this one is `arrow_mcp_serve` there: `pgrep -f arrow_mcp_server` finds it, and `pgrep -x arrow_mcp_server` does not.

### Profiles

A **profile** keeps the address and the secrets out of the conversation. It is a TOML file, `name.toml`, in `~/.config/adbc/profiles/` or a directory listed in `ADBC_PROFILE_PATH`:

```toml
profile_version = 1
driver = "postgresql"

[Options]
uri = "postgresql://reporting:{{ env_var(WAREHOUSE_PASSWORD) }}@db.internal:5432/sales"
```

The model then only ever writes `profile://warehouse`. The driver manager puts the value of the variable into the URI as it is, so a `/`, `@`, `?` or `%` in the password has to be percent-encoded there. When the connection fails, the answer says no more than that and the database's error code. What the driver said is on stderr, because drivers quote the address and pieces of the password. If the driver that a profile names is not installed, the answer says which one that is.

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

`arrow` is the host's name for the server. The server tells its clients that it is `arrow-mcp-hyperplane`, with the version that `--version` prints.

To see it answer without a host: the verify skill has a call that can be pasted into a shell, with a database in memory, and says what to expect of it, under [Start and drive](../.claude/skills/verify/SKILL.md#start-and-drive).

## Tools

| Tool | What it does |
|---|---|
| `query_database` | Runs one SQL statement and keeps the result as an Arrow table. Partitioned results (Flight SQL, Databricks) are read side by side. |
| `scan_object_storage` | Reads one file, or every file under a prefix as one dataset; `key=value` directories become columns. `filter` chooses the rows. |
| `query_handles` | Runs SQL over the tables behind one or more handles, wherever they came from, and keeps the result behind a new handle. |
| `ingest_arrow_handle` | Writes the table behind a handle into a database table with `AdbcStatementBindStream`. |
| `export_handle_jsonld` | Returns the first rows behind a handle as a JSON-LD 1.1 document. |

Every argument, with its type and its default, is in [TOOLS.md](TOOLS.md), which is written from what the server says of itself.

An argument that a tool does not have is refused, and the answer lists the ones it has.

A client that shows MCP Apps is told of one tool more, `query_table_view`, which only the page of a table calls: [A result as a table in the chat](#a-result-as-a-table-in-the-chat).

An answer looks like this. The model sees the text; `structuredContent` says the same as JSON-LD (`dcat:Dataset`, `prov:Entity`, with the source, the time and the lease).

```
2 rows in 3 columns (71 bytes), held as Arrow handle hdl_01MB5XRNH6F174AYGST7ZABE0G until 2026-12-31T11:32:04.550Z.
Schema: [id: int32, price: decimal128(3, 2), item: string]
All 2 rows:
{"id":1,"price":"3.50","item":"tea"}
{"id":2,"price":"4.25","item":"coffee"}
```

### Running SQL

A result is cut at `maxRows` and at `--max-result-bytes`, and the answer says so. A question that is cut is stopped in the database. If it was stopped before its end and calls a function that changes data, PostgreSQL and MySQL undo what that has changed, and the answer says so. A statement that changes data itself runs to its end, whatever is shown of its rows.

Some databases and their drivers have ways of their own:

- **PostgreSQL.** `money` comes as a whole number of its smallest unit, usually cents. `inet`, `timetz`, `bit`, ranges and other types that the driver does not know come as the bytes that PostgreSQL sends. The answer names these columns; a `CAST` to `numeric` or `text` in the SQL helps. `infinity`, and dates close to the end of PostgreSQL's range, overflow in the driver and arrive as dates in the distant past, such as the year -290278. The answer names their columns too; `nullif(valid_to, 'infinity')` leaves infinity out. An array of several dimensions comes as one list of all its items. The answer says which columns that can be; `to_json()` keeps the dimensions.
- **MySQL.** Of a procedure that returns several results only the first is given. The answer to a `CALL` says so. A date such as `'0000-00-00'`, and a `TIME` of more than a day or below zero, fail the whole query in the driver; the error says how to write the SQL around them (`NULLIF(column, 0)`, `CAST(column AS CHAR)`).
- **DuckDB.** It takes several statements in one text and gives the rows of the last. A `UHUGEINT` with more than 38 digits is refused, and so is one from 2^127 on, which the driver gives as a negative number: cast it to `VARCHAR`. Where DuckDB cannot say which column has that type, as for the rows of a change or of `CALL`, the answer points at the negative numbers instead. DuckDB runs in the server's process. It has as much memory there as one result may take (`--max-result-bytes`), less while other calls use DuckDB, and 64 MB at least. It has no directory for temporary files, so no rows go to disk. Left to itself it would take four fifths of the machine's memory and then write to a directory `.tmp` where the server was started. A statement that needs more fails with DuckDB's out-of-memory error, and the answer says what the limit is. A profile that leads to DuckDB gets the same two settings unless it names them. One that locks DuckDB's settings (`lock_configuration`) has to name both, or it is refused. SQL that has the name of one of these settings (`memory_limit`, `max_memory`, `temp_directory`) and `SET`, `RESET` or `PRAGMA` anywhere is refused, although DuckDB's own error says to do that. `current_setting('memory_limit')` is no such mention.
- **SQLite.** A column with whole numbers beyond 2^53 next to real numbers would come as doubles with other last digits, so such a result is refused. It has no types for its columns. They are taken from the rows, so an empty result has only integers, and a column whose type changes after the first rows may need a `CAST`. One with a text behind real numbers does: the driver rounds those numbers to 7 digits, so such a result is refused. Of the rows that a change returns, the driver has up to 8,192 in memory at a time, whatever they take. SQLite runs in the server's process too. All its connections together have 64 MB: a database in memory that grows beyond that fails with `out of memory`. A file is not in memory but for 2 MB for each connection. A statement that changes that limit is refused.

### Reading files

`columns` and `filter` choose what is read. `{"year": 2024, "region": ["eu", "us"]}` keeps the rows where every column named has its value, or one of its values; `null` stands for a missing value, and `maxRows` counts the rows that are kept. Values are written the way an answer shows them, with dates, times and decimals as text and bytes as base64. NaN and infinities are shown as `null`, and are asked for as `"NaN"`, `"inf"` and `"-inf"`. A value that does not fit the type of its column is refused. What cannot have such a row is not read: `key=value` directories, and row groups of Parquet files whose statistics rule it out.

### Files that differ

The files under a prefix need not have the same columns. One that only some of them have is null in the others. One that has several types gets a type that holds all of its values: whole numbers and decimals become `double` or a decimal, and where CSV files do not agree the column is text. If there is no such type, as for text and numbers in Parquet files, the first file decides, and the answer names the column. A value that cannot become what it says is an error. On disk every file is asked for its columns. On a store that takes requests, so at most 64 are asked, from the first to the last. When there are more, the answer says so, unless `columns` names what is wanted.

### CSV

CSV means commas, or tabs in `.tsv` files, and a first line with the names. The types are taken from the first megabyte of each file, and a value that does not fit later on is an error that names its column. Files ending in `.gz`, `.bz2`, `.lz4` or `.zst` are unpacked. Under a prefix, the name of the first file says whether there are tabs, or `.zst` files. A file with semicolons or the like comes as one column, or fails at a value with a comma in it, and the answer says what it looks like. A row of more than a megabyte cannot be read, and the error says how DuckDB reads such a file. A file that has two columns of the same name cannot be read.

### One question across several sources

Get a table from each, then name their handles:

```json
{"name": "query_handles", "arguments": {
  "tables": {"orders": "hdl_…", "refunds": "hdl_…", "events": "hdl_…"},
  "sql": "select customer, sum(amount) as lost from orders join refunds using (order_id) join events using (customer) group by customer"}}
```

The model writes the names and the SQL, and sees the first rows of what comes out. It works in any MCP host, as the tables never leave the server. The dialect is DuckDB's, so it needs that driver (`dbc install duckdb`).

- The tables are copied into a DuckDB in memory that is there for this one call. It reads no file, no network and no other database, also with `--allow '*'`, so it needs no entry of its own. SQL may change those copies. The handles stay as they are.
- It gets up to four times the memory of the tables, and at most half of `--max-held-bytes` and `--max-result-bytes` together. With the default limits on a 4-core machine, a sum over 20 million rows (488 MB) took 0.9 s, and a join of two tables of 5 million rows 0.6 s.
- If a table was cut when it was made, the answer says so: a sum over a part looks like any other.
- Columns whose names differ in nothing but capitals get a number, as `id` and `ID_2`.
- PostgreSQL's driver gives a `numeric` as text, and as text 10 comes before 2. What PostgreSQL adds up or averages is such a numeric. Here it is a decimal where every value of the column is a number that one decimal holds: the one that was declared, as `numeric(12,2)`, or the narrowest one that holds the values. The answer names the type of each such column, also when the statement fails. Text that meets such a decimal in the SQL, a number in quotes or a column of text, becomes the decimal's type where the two are compared or joined, and is rounded to it or refused; in a `UNION` the decimal becomes text. So numbers are written without quotes, and a column of text is `CAST`. A column stays text, and the answer says which and why, if it has `NaN` or an infinity, more than 38 digits, more digits together with the other decimal columns of the call than one decimal holds (two decimals that meet in a `UNION` or an `IN` would be rounded to fit one, without a word; columns that were declared, or are decimals anyway, stay what they are), or is inside another column, as a field of a composite is. So does a table of another server. The decimals are made batch by batch as the table is loaded.

### How much is read at a time

Files are read in their order, and the next ones ahead of time: up to 32 files or row groups on S3 and Azure, one for each core on disk, and no more than take an eighth of `--max-held-bytes` and `--max-result-bytes` together, or half of what is free of it if that is less. Where a few rows are wanted, little more is read than what has them. Parquet files are read a batch of rows at a time, so a row group may be of any size, and ten rows of a large file take a few megabytes. A record batch of an Arrow file is read as a whole. One that does not fit into `--max-held-bytes` and `--max-result-bytes` together, next to the rows read before it, is refused, unless `columns` leaves enough of it out. The bytes of both kinds of files count from when they are read, not only once they are decoded. A scan that runs out of memory next to others is tried once more when it is alone. It waits for the others, and they for it, but not for one that has got nowhere for 5 seconds. CSV is read in blocks of 1 MB that are not counted, up to about 50 MB of them for each file being read. A CSV file is only read ahead of time when there is room for that much beside it, and the room stays set aside until the file has been read.

### Layouts

Results of both tools come in layouts that every Arrow library reads, as from the Python data plane: run-end encoded columns, list views and 32- and 64-bit decimals are converted, also inside other columns. Values that have to be picked out of runs or list views come in plain types, string views as strings and dictionaries as their values. A scan with a filter gives string and binary views and run-end encoded columns in plain types as well. A column whose dictionaries differ from file to file or from batch to batch gets one for all of them, with 32-bit indices if its own cannot count that far, or comes as plain values where Arrow cannot make one: with nulls, lists or structs among the values, and for half floats.

### Arrow streams

`ipc` reads Arrow files and Arrow streams: the same batches without the footer that says where each one is, as a program writes them that cannot go back in its output. A name ending in `.arrows` is taken for one, and what is in a `.arrow` file decides, not its name. A stream is read in its order, so nothing of it can be skipped, and the columns that are not wanted are read and then let go. If a stream has no end marker the answer says so: one that was cut between two batches reads like a whole one. One that ends inside a batch is refused. A file can have several streams, one after the other, as a program leaves them that adds one on every run: with the same columns they are one table, and one with other columns is not read, which the answer says. A store is asked for a stream a few megabytes at a time, and for no more than the stream is long.

### Storage URIs

`s3://bucket/prefix?region=eu-west-1` (also `endpoint_override=` and `scheme=` for compatible stores), with credentials from the usual AWS environment and files. `abfss://container@account.dfs.core.windows.net/path` or `abfss://account.blob.core.windows.net/container/path`, with Azure's default credential chain, or `credential_kind`, `tenant_id`, `client_id` and `client_secret` in the query, or a SAS token appended to it; `abfs://` is the same as `abfss://` (both use HTTPS), and `azure://` is read as `abfss://`. Arrow 27 does not take an account key in the URI. `gs://bucket/prefix` or `gcs://…` for Google Cloud Storage, where Arrow's library for it is installed (`libarrow-gcs-dev`); no test reaches it. A local path, or `file:///path`. In a URI, spaces, `%`, `#`, `?` and letters outside ASCII are percent-encoded; a local path is taken as it is. Files whose names start with `.` or `_` are skipped. Arrow IPC means files and streams.

### Writing

`mode` is `create`, `append`, `replace` or `create_append`; `columns`, `rename` and `maxRows` choose what is written.

- **All or nothing.** With one connection, the default, the write is one transaction: a failure rolls back, and the error says so. `parallelConnections` up to 16 writes over several connections at once. That is faster on a database server and not one transaction: the error then says how many rows may have stayed. SQLite has one writer at a time, and gets one connection. It waits up to 5 seconds for another writer.
- **All or nothing in MySQL.** It ends the transaction when a table is made. So a new table is dropped again after a failure; for a user without the right DROP it stays, and the error names it. One that replaces another is loaded beside that one, and takes its place when it is complete (`staged`). To replace a table takes the rights CREATE, INSERT, ALTER and DROP for the whole database. Who does not have them is refused before a row is loaded. Tables of engines without transactions, such as MyISAM, keep the rows that came before a failure, and the error says that.
- **Two columns of one name**, as a join selects them, are told apart as an answer shows them (`id`, `id_2`). Those are their names for `columns` and `rename`, and in a new table.
- **Into a table that is there.** Columns are matched by name, and their values are given the types of the table. What would lose something is refused, with the name of the column: 30.5 for a `bigint`, 1.005 for a `decimal(10,2)`, a time of day for a `date`. Only decimals and wider floats become the nearest number that a `double` or `real` has. SQLite's columns take any value. The fields of a struct are treated like columns. One that the table does not have is refused, and so are two that differ only in the case of their letters. SQL Server and Databricks are left to their drivers.
- **Columns that the rows do not have** get their defaults, and generated ones are computed. DuckDB's and MySQL's drivers write to all columns, so there the rows go through a temporary table, over one connection. MySQL wants the right CREATE TEMPORARY TABLES for that.
- **Which table.** In PostgreSQL a table without a `schema` is the one that SQL finds by that name on the search path, and a new one goes into the first schema there. The answer names the schema if it is not `public`.
- **Types.** Layouts that most drivers cannot bind (string and binary views, dictionaries, run-end encoding) are rewritten to plain ones first. DuckDB takes them as they are, and gets the ones that it misreads as plain ones. A `numeric(10,2)` of PostgreSQL arrives as a decimal. One without limits arrives as text, except in PostgreSQL itself, and so do decimals and times of day in SQLite, which has neither. Times without a zone are taken as UTC by a `timestamptz` of PostgreSQL. `money` and the types that come as bytes are written as they came. The answer says so in each of these cases. What a driver has no type for is refused by the driver: PostgreSQL has no struct, SQLite no lists, DuckDB no half floats.
- **How much.** A copy has the rows that its handle has, and a handle is cut at the `maxRows` of its query (1,000,000 unless given) or scan (5,000,000), and at `--max-result-bytes`. If it was, the answer says so (`sourceTruncated`).
- **Side by side.** Calls that open one DuckDB file in the same way share one database in this process. DuckDB itself would let them overwrite each other's work. Calls that open it in different ways, one by its path and one through a profile, or one of them read-only, take turns. A statement with `ATTACH` runs while no other call has a DuckDB file open, because it may open the same one, and so does the first use of a profile that may lead to DuckDB. A call waits up to 60 seconds for its turn.

### Stopping a call

`notifications/cancelled` stops the statement in the database and undoes a load: in PostgreSQL also during the commit, and in MySQL while it waits to put the new table in the place of the old one. What is committed by then stays, as does what `parallelConnections` have written. No answer is sent. A driver that cannot be interrupted, such as SQLite's, goes on for itself, and other calls do not wait for it. Nor does the end of the server: a cancelled call that is still in its driver gets three seconds, and a line on stderr says how many were left.

### Provenance

The answers of several calls make one graph in PROV-O. A handle `prov:wasDerivedFrom` the database, file or prefix it was read from; `prov:hadPrimarySource` says the same. A table that was written `prov:wasDerivedFrom` its handle, and has its database as `prov:atLocation`. So the result of a later query of that database, by the same URI, can be followed to the tables that were written there, and to where those came from. Which of them the query read is not claimed: nobody looks into the SQL. (A database in memory is a new one in every call.) All of these are IRIs: a local path becomes `file:///…`, characters that no IRI has are percent-encoded, as is white space of any kind, and a table is the URI of its database with `#schema=archive&table=orders` behind it.

### JSON-LD

`query_database` takes `jsonldSubjectTemplate` (RFC 6570 levels 1 and 2 over column names; `{first%20name}` is the column `first name`), `jsonldContext`, `jsonldType` and `jsonldLayout`, and stores them in the table's schema metadata (`jsonld:*`), where files can carry them too. If they do not fit what the statement returned, or cannot give an IRI, the table is held without them and the answer says why. So is a scan whose `columns` leave out what the description in the files needs.

- `framed_entities` gives a node per row. The template has to name it by an absolute IRI or a blank node label (`_:b0`), because readers drop a node with any other name: the export refuses such a row, and says which it is. Only a context with an `@base` makes relative names possible. A table that brings no context gets one: every column is a property under `urn:mcp:arrow:column:` with the datatype it has, and lists, structs and maps are JSON literals (`@json`), because an array in JSON-LD is a set and would lose its order. A value says its datatype itself where the context cannot: in a union, where it depends on the row, and in a column named `urn` or without a name. NaN and infinities are the texts that `xsd:double` has for them (`NaN`, `INF`, `-INF`). Inside a list, struct or map JSON has only `null` for them. A table with a context of its own says itself what its lists are, and its structs are nodes.
- `rdf_quads` reads the text columns `subject`, `predicate`, `object` and optionally `object_datatype`, `object_language` and `graph`, and gives expanded JSON-LD. A term that is not an absolute IRI, or a blank node label where RDF allows one, is refused, as is an `object_language` that is no language tag: readers would drop its statement, or the whole document.
- A context is pinned by the SHA-256 of its canonical form (RFC 8785). One that refers to another context by address is refused unless that address is given with `--allow-context`: an export never makes its reader fetch something.
- **A context has to fit the table it describes.** Two things make readers drop data without a word, and both are refused. One is a context that makes a keyword of a column, or of a field inside a struct (`"id": "@id"`, also by way of another term): `query_database` then holds the table without the description and says why, and the export of a file that brings such a context is refused. The other is a column that the context reads as IRIs (`"@type": "@id"`) with a text in it that names nothing: the export refuses the row and says which value it is, for columns and for fields inside structs. An absolute IRI or a blank node label belongs there, unless the context, or the term's own context, has an `@base`. Numbers and structs in such a column are left alone. The two checks stop at different places. The one for keywords does not look at the fields under a term that is read as `@json`, that has a context of its own, or that has a `@container`: what a name means there is not for the table's context to say. The one for values does not look into `@json` values or maps by language; under a term with a context of its own it reads the values by that context, and of a map by index, id or type it passes over the keys and reads what is under them. A column read with `"@type": "@vocab"` is not checked.
- Only that metadata speaks JSON-LD. The name of a column, of a struct field or of a map key is data at any depth. One that looks like a keyword (`@context`, `@id`) is written with a leading `_`, as is one that already looks escaped (`_@id` becomes `__@id`), so no two names become one.
- A document is at most 256 kB as written, of whole rows or statements. A second text block says what was left out, and how many NaNs and infinities became `null`.

## Fetching the rows

- **A client with the `io.github.josaum/arrow` extension** gets the envelope in the result's `_meta`: `shm-memfd` on the same machine (a sealed memfd passed over a Unix socket), Flight over a Unix socket, or Flight over TCP. Results under the inline threshold arrive as plain rows, unless those take more than 1 MiB, and more than eight times the threshold, as JSON. So do the rows of a client that no transport reaches, up to 16 MiB of them. Leases are extended and released with the extension's requests.
- **Any Arrow Flight client** can use the handle id as the ticket, at the `flightLocation` in `structuredContent`: `pyarrow.flight.connect(location).do_get(pyarrow.flight.Ticket(b"hdl_…"))`. `--private-tickets` turns this off. The location is on TCP, or at the Unix socket that `--flight-uri` names. In that case Flight is not on TCP at all, so no transport reaches a client that only accepts `flight-grpc`.
- **Another MCP server's handle** can be the input of `query_handles`, `ingest_arrow_handle` and `export_handle_jsonld`. The host passes its envelope in `_meta["io.github.josaum/arrow-inputs"]`, as `DataClient.call_tool` does. The bytes are claimed from sealed memory or fetched over Flight, and checked: seals, size, digest, full Arrow validation.
- **A table that is being fetched** stays in memory until the client has all of it or hangs up, also when its handle is released or runs out meanwhile, and beyond `--max-held-bytes`. A client that has taken nothing for as long as a lease lasts loses the rest if a scan needs the memory, and gets an error when it goes on. Rows are sent about 4 MB at a time for that.
- **A small result** whose rows are in the message has its envelope as well, so that its handle can be passed on too. The envelope names Flight if the client takes that, because shared memory costs a file descriptor for each handle.

## A result as a table in the chat

A host that shows MCP Apps (`io.modelcontextprotocol/ui`) can show the answer of `query_database`, `scan_object_storage` and `query_handles` as a table inside the conversation. The server has one page for that. The page begins with the first rows, which are the ones in the text of the answer: `previewRows` says how many. In a host that passes a page's calls on, a person can then read through all rows behind the handle, sort them and filter them. What is still to come is in [the spec](../docs/specs/live-table.md).

- **The page** is the one resource of the server (`resources/list`, `resources/read`): an HTML document of the type `text/html;profile=mcp-app`, compiled into the program from `cpp/ui/table.html` and given out as it is. Its address begins with `ui://mcp-arrow/table-` and carries a hash of the document, so a host that keeps pages by their address does not show the page of another build. The document is one file of 64 kB at most, with its script and its style in it and no library. It asks no other site for anything and asks the host for no domain and no permission: a host has to allow it nothing, and the page's own content policy lets it load nothing and send no request.
- **Who is told of it.** A client says that it shows such pages in its capabilities, with `text/html;profile=mcp-app` among the `mimeTypes` of `extensions["io.modelcontextprotocol/ui"]`: once in `initialize` or, in the protocol of 2026-07-28, with every request. For such a client the three tools name the page in `tools/list` (`_meta.ui.resourceUri`), each of the five tools says that only the model may call it (`_meta.ui.visibility` is `["model"]`), `query_table_view` is listed after them for the page alone, `resources` is among the capabilities of the server, and an answer with a table has its rows for the page. For every other client, what the server says of itself, its list of tools and the answers of its tools are byte for byte what they are without the page. The page itself is given to any client that asks for it: a host need not say what it shows when it reads a resource.
- **The rows for the page** are in the answer's `_meta["io.github.josaum/arrow-preview"]`, as `{"rows": [[1, "tea"], [2, "coffee"]]}`: each row is the list of its values in the order of `structuredContent.columns`, where the page finds their names and types. They are the rows and the values of the text, cut where the text cuts them, so the page shows a person what the model was shown. One difference: where the text has `null` for a number that is NaN or infinite, the page has `"NaN"`, `"Infinity"` or `"-Infinity"`, since a person takes `null` for a value that is missing. Where those words make the rows longer than the limit below, the page gets fewer rows. Where the text says something of the rows beyond their number, as that a table they were made of had been cut or that a driver rounded a column, the same sentences are beside them as `"remark"`: without them a person would take a part for the whole. So is the sentence about a statement that changed data and whose rows cannot be shown, where there is no table and no `rows`. The page reads nothing out of the text. An answer carries those rows twice for that. The second time they are 64 KiB at most.
- **More rows, sorting and filtering.** In a host that passes a page's calls on, the page reads further with a tool of its own, `query_table_view`, which only a client of the above is told of and only a page may call (`_meta.ui.visibility` is `["app"]`). It takes `tables` and `sql` as `query_handles` does and runs the statement in the same engine, which reaches no file, no network and no other database. It makes no handle. It answers with the first rows of what the statement gives, 200 at most, in an answer of 256 kB at most, and with how many rows there are. The page writes the statement: each name in double quotes and each value in single quotes, its own quotes doubled, so that neither is SQL. A number that is compared with a column of numbers stands as it was typed, and only what reads as a number does. Rows that sort alike are put in order by their place in the table, so that no page repeats or leaves out rows. A column offers only what finds a value by the text of its cell: bytes, lists, structs and durations can only be asked whether they are empty, and times and numbers with a point have no `contains`. Each call loads the table into the engine again, so a step on a large table takes as long as a `query_handles` call over it, and a sort that does not fit the memory of the server is refused with a sentence, which the page shows. Each call keeps the handles that it reads for one lease more (`--lease-seconds`), and for 10 leases at most from when a handle was made: 30 minutes as the server is started. After that the page says that the table is gone and to ask for it again. What the model's tools read keeps no handle.
- **A statement of the person's own.** The page has a line for one SQL statement over the table, which the statement names `result`. It goes to `query_table_view` as it is typed. The page shows the first rows of what it gives and how many there are, and what the engine says of a statement that fails. Sorting, filtering and paging are for the table and are put away until the person goes back to it.
- **Keyboard and screen reader.** Everything on the page is a button, a field or a list of the browser's own, in the order in which it stands, so Tab reaches it and Enter or Space does it. The rows are a table with column headers, which say how they are sorted, and the sentence above them is announced when it changes.
- **A host that shows pages and does not say so** is told of none. The reference host of MCP Apps is one ([docs/upstream](../docs/upstream/README.md), row 8). `--table-view all` tells every client what a client that says it is told. `--table-view none` tells nobody: the server then has no resources, and `resources/list` is a method that it does not have.
- **What the page says:** how many rows and columns the result has, which of them it shows, whether the source had more rows than the result kept, and what else the answer remarks on these rows. A statement that returned no table, an error and a call that was cancelled are each said in a sentence. It takes its colours and its font from the host, in the light and in the dark theme, and tells the host how much room it needs.

## Options

What `arrow_mcp_server --help` prints, from its first option on:

```
  --flight-uri URI         Where Flight listens: grpc+tcp://host:port, or grpc+unix:///path for a Unix socket that
                           only this user can reach. Default grpc+tcp://127.0.0.1:0 (any free port).
  --flight-advertise URI   The address clients should use, if it differs from where Flight listens:
                           grpc+tcp://data.example:9000, for example.
  --private-tickets        Do not accept a handle id as a Flight ticket, and do not tell the model where
                           Flight is. Only clients that speak the io.github.josaum/arrow extension can
                           then fetch rows.
  --allow SOURCE           Open this source, to read or to write. Repeat for more. A SOURCE ending in '/'
                           allows everything under it, and a scheme everything of its kind:
                           --allow s3://reports/ --allow profile://
                           Without it, only databases in memory are open (sqlite:// and duckdb://).
                           --allow '*' opens every database and path that this process can reach.
  --allow-flight-host HOST A handle from another server may be fetched from Flight on HOST. Repeat for more;
                           '*' is any host. Without it, only this machine.
  --allow-context URL      A table's JSON-LD context may refer to the context at URL. Repeat for more.
                           Without it, a context has to be written out in full.
  --lease-seconds N        How long a handle lives unless its client extends it. Default 180. Where a host shows
                           a result as a table, each time its page reads the handle keeps it for that long
                           again, and for 10 times that long at most from when it was made.
  --drain-seconds N        How long running calls and clients fetching rows may go on after the input has ended.
                           Default 30.
  --inline-threshold N     Results smaller than N bytes go to data-plane clients as plain rows. Default 32768.
                           The larger of this and the client's applies.
  --max-result-bytes N     One result keeps at most about this much; the answer says when it was cut. Default 1.55 GiB.
                           The batch that crosses it is cut, and partitions read side by side share it.
  --max-held-bytes N       All handles together keep at most this much; the oldest go first. Default 6.2 GiB.
                           One result can have no more than this either.
  --memory-limit N         A budget in bytes for the process as a whole. 256 MiB of it are set aside for the process
                           itself. --max-held-bytes and --max-result-bytes have to fit into the rest, or the server
                           does not start. Where they are not given, they are worked out from the rest, four parts
                           for handles to one for a result, and stderr says what they are. Without it, the two
                           options stand alone.
  --input-timeout-seconds N
                           Give up on a handle of another server that sends nothing for so long. Default 60.
  --table-view WHO         Who is offered the page that shows a result as a table in a host of MCP Apps.
                           declared: the clients that say that they show such pages. This is the default.
                           all: every client. Some hosts show such pages and do not say so.
                           none: nobody. The server then has no resources, and nothing for a page with the
                           tools or in their answers.
  --version, --help
```

### One number for memory

`--memory-limit` sets aside 256 MiB for the process itself: the program, the drivers it has loaded, gRPC. That figure is provisional. Without any of the three options the limits are those of 8 GiB in all, on every machine: one with less memory, or a container with a lower limit, needs `--memory-limit`. `--max-held-bytes` and `--max-result-bytes` share the rest:

- With neither given, handles get four parts of the rest and one result one part. `--memory-limit 1073741824` makes them 644245095 and 161061273. Less than 80 MiB of rest is not divided, so the smallest such limit is 352321536.
- With one given, the other gets what is left. That has to be 16 MiB or more. One result never has more than all handles, so what is left for handles has to be as much as the result given, and what is left for a result need not be more than the handles given.
- With both given, the two and the 256 MiB have to fit into the limit. They may be as small as you like.

Where that does not work out, the server does not start: it exits with 2 and says which numbers to change. Where it does, a line on stderr says what the two limits are. What counts against them is under [Before you give it to a model](#before-you-give-it-to-a-model).

### Where Flight listens

Every host that has the server registered starts one of its own, with the same options. If the port in `--flight-uri` is taken, the server listens on a free one and says so on stderr; clients read the address from the answers. With `--flight-advertise` the address is a promise to others, and a taken port is an error. So is a Unix socket that somebody answers; one that a killed server left is replaced. A server that listens on `0.0.0.0` or `[::]` sends its clients to `127.0.0.1`: those on other machines need `--flight-advertise`.

### When it stops

At the end of its input the server answers the calls that are still running, lets clients finish the rows they are fetching, and exits with 0. Calls that are still running after `--drain-seconds` are stopped as if they had been cancelled: stderr says how many, and the exit code is 1. Answers that the client does not read are given up after the same time. SIGTERM and SIGINT stop calls at once, also during that wait, and the exit code is 0 unless one does not stop within 3 seconds. What became of a load that was stopped is on stderr, also when it was its client that cancelled it. The server's sockets are removed in each case. Those of a server that was killed are removed by the next one that starts in the same temporary directory, once they are a minute old.

## Before you give it to a model

- `query_database` runs whatever SQL it is given, including `DROP`. Connect it with a database user that may only do what the model should. The tool is marked destructive so that hosts ask.
- A path given to `--allow` may be written from where the server is started; calls name files by their whole paths. Without `/` at its end it is that one place, also when it is `.`. One with `..` in it is refused at start: where a link is on the way, that means another place than the path says. A directory is scanned as a whole only if it was listed with `/` at its end. A single listed place can be opened with parameters that stay in it (`access_mode=read_only`) or that say who is asking (an Azure SAS token), and with no others.
- Without `--allow` only databases in memory are open (`sqlite://` and `duckdb://`), and SQL there is kept from files. List the sources that the model is to have. `--allow '*'` opens every database and path that the process can reach: that is for a machine with nothing on it that the model should not see. A listed place may be written with or without the `/` at its end, and a local one as a path or as `file://`. A URI under a listed one is refused if a parameter in it could lead somewhere else (`host`, `endpoint_override` and the like) or changes how the connection is encrypted (`sslmode`), or if a link on its path leads out. What Azure needs to sign in, such as a SAS token, may be added. Give the whole URI with its parameters to allow any other. For an S3-compatible store, set `AWS_ENDPOINT_URL` in the server's `env` and list `s3://bucket/`: the URIs then need no `endpoint_override`.
- The list does not tell reading from writing. A model that may read one source and write to another can move data between them: give it database users that may only do what it should.
- SQL can open files too. Unless `--allow '*'` was given, DuckDB is started with `enable_external_access = false`. One in memory, and the one of `query_handles` always, has no file system at all besides: DuckDB lets a database write its own log beside itself, and for a database in memory that would be a file `:memory:.wal` where the server was started. SQLite has no such setting, so it only gets statements that are known to stay in their file, and `ATTACH` and `VACUUM INTO` are not among them. A profile is opened as its author wrote it, and what a database server lets SQL do is up to that server.
- A URI in a call can carry a password. It is taken out of every answer and of `prov:hadPrimarySource`, as are the values of parameters that are not known to be harmless, but it has been in the conversation. Use profiles.
- Drivers quote addresses and pieces of passwords in their errors, and those go to stderr: keep the server's log as you keep a secret.
- Handles are bearer references with 80 random bits. Flight listens on loopback unless you say otherwise, without TLS. On a shared machine, `--flight-uri grpc+unix:///path` keeps other users out.
- Everything read from files, from other servers and from Flight is validated in full before it is used.
- The first rows of a result are shown to the model. They are data from your sources, and the server does not judge what they say.
- In a host that shows MCP Apps, a person sees those rows as a table too ([A result as a table in the chat](#a-result-as-a-table-in-the-chat)). The page that draws it runs in the host's sandbox and asks no other site for anything. It calls one tool of its own, `query_table_view`, which runs SQL over the tables behind handles. It writes every name and every value as text: nothing in a table is read as markup. `--table-view none` leaves the page out.
- **The process stays within its limit.** `--max-held-bytes` and `--max-result-bytes` are one budget, and everything counts against it: what is read from files, the rows of databases, shared memory, tables that a client is still fetching, answers with many rows in them until the client has read them, and what DuckDB may take for itself. When something does not fit, the oldest handles that nobody is fetching go. A new result that takes the handles beyond `--max-held-bytes` pushes out the same ones first, and one that is being fetched only when no other is left: its client still gets all rows. If that is not enough the call is refused, and the answer says so. It does not wait, and a question is not cut short for it. A statement that changes data has run by then: it is answered with the rows that there was room for, or with none in the message if they did not fit there. With limits of 530 MB, and so 798 MB with what is set aside for the process, 28 ways to use the server, ten calls at once among them, took 755 MB at most in several runs; CI runs them. A CSV file is read a few megabytes ahead, so a large one needs a `--max-held-bytes` of 10 MB or more. Not in the budget: what a driver holds of one batch before the server has it, the memory of drivers written in Go (Flight SQL, Snowflake, BigQuery), what a profile gives DuckDB with a `memory_limit` of its own, and the requests that wait or run: their messages are kept to 64 MiB in all (parsed they take more), and a call beyond that is answered with an error. For tool calls, the reservation also counts 4,096 bytes per message, or per item in a batch. A standalone message may exceed the reservation limit by at most 4,096 bytes when no other reservation is held; a batch has no such exception. The answers of a `2025-03-26` batch, which are kept until the last one is there, count, and a call whose answer does not fit is answered with an error. Nor is shared memory of another server that a load reads from: it is that server's. Clients that have mapped a table keep its pages, also when its handle is gone.
- Ten large questions at once do not all fit into a small budget, and those that do not are refused. DuckDB needs 64 MB for each call and its rows need room as well.
- Shared memory counts in whole system pages; the handle and transport still report the logical IPC file length.
- Memory that is free again goes back to the system: a second after the last handle went or the last call ended, every five seconds while that goes on, and at once when the process comes near its limit. A server that held 500 MB and released them was back at 47 to 96 MB, against 48 MB when idle (about 120 runs on a 4-core Linux machine, 2027-01-02): glibc keeps up to 4 MiB free at the end of each of its eight heaps, and that is not given back. Arrow takes its memory from the system's allocator for that (`ARROW_DEFAULT_MEMORY_POOL=system`, unless the variable is set): its own keeps far more than is in use.
- A Flight message of another server that is not compressed is in memory before it can be counted, one at a time.

[SECURITY.md](../SECURITY.md) says how to report a security problem, and which of these the server is meant to withstand.

## Tested

```bash
sudo apt install -y python3-venv python3-dev                        # Ubuntu's pip installs into an environment of its own only
python3 -m venv .venv && . .venv/bin/activate
pip install "./python[dev]" -r cpp/tests/requirements.txt
npm install -g azurite                                              # for the tests against Azure
export ARROW_MCP_TEST_MYSQL=mysql://user:password@127.0.0.1:3306    # for the tests against MySQL
export LEIO_CODE=$(python integrations/leio-code/fetch_leio_code.py ~/.cache/leio-code)   # for SQL over the index of leio-code
python -m pytest cpp/tests -n 4 --dist loadfile                     # four files at a time; without -n, one test after the other
```

This starts the server as a process and checks it from outside: the protocol with the official MCP SDK in both eras, each transport with this repository's Python client, 57 Arrow types round-tripped, and JSON-LD with `pyld`. With drivers in `ADBC_DRIVER_PATH` it runs against SQLite and DuckDB, a PostgreSQL it starts itself, the MySQL server that is named, and Flight SQL servers written in the tests; with `moto` and Azurite, against S3 and Azure emulators. What is written is read back with other clients. The SQLite driver is needed for all of it. Tests whose driver or server is missing are skipped, and say so. CI has them all. It runs the suite on a sanitizer build as well, and a load that fails with PostgreSQL's older driver.

CI (`.github/workflows/build.yml`) builds with GCC and Clang with warnings as errors, runs this suite on a build with AddressSanitizer and UBSan and the unit tests with ThreadSanitizer, and fails below 95% line coverage of the server.

The page of the table is tested in a browser:

```bash
npm ci                                                              # at the top of the repository: Playwright and the SDK of MCP Apps
npx playwright install chromium                                     # the browser, once
npx vitest run --config cpp/tests/view/vitest.config.ts
```

This starts the server, reads the page from it with `resources/read` and shows it in Chromium, with the host's end of MCP Apps as the official SDK has it (`AppBridge` of `@modelcontextprotocol/ext-apps`): once in a sandboxed frame of its own, and once the way the reference host loads a page, through a document of another origin that writes it into a frame. The results that it shows are answers of the server, but for a few of shapes that the server does not send, which are written in the test. The test fails on a request that the page makes, on a value that is read as markup, and on a message of the page that the SDK does not accept. CI runs it. `ARROW_MCP_SERVER=<binary>` tests another build.

Where the memory of the process goes: `python3 cpp/tests/memory_profile.py` runs its 28 scenarios with fixed limits (files, SQLite and DuckDB, ten calls at once, shared memory and Flight), most of them with more than one allocator, and prints for each run the peak of resident memory, what it was made of, and what was left after every handle was released. With `--allocator system --ceiling BYTES` it runs the server as it is, in half a minute, and fails if it took more than that. All of it takes a minute and a half, and needs the drivers of SQLite and DuckDB. The top of the file says what the columns are. It reads more from a server that was started with `ARROW_MCP_MEMORY_TRACE=<file>`, which makes the server write its own counts to that file every 10 ms; nothing else uses that.

Not exercised against a live service: SQL Server and Databricks (their drivers load and try to connect), real AWS and Azure accounts, and Google Cloud Storage. macOS and Windows are not supported: the shared-memory route is Linux's.

Of the hosts of MCP Apps, the page was shown in one: the reference host, `examples/basic-host` of [modelcontextprotocol/ext-apps](https://github.com/modelcontextprotocol/ext-apps) at its commit `28501ce`, by hand on 2027-01-02, with `--table-view all`, in the light and in the dark theme. It was tried in no product: not in Claude, ChatGPT or VS Code.

## Notes on the design

How the parts fit together, and the reasons for the larger decisions, are in [ARCHITECTURE.md](ARCHITECTURE.md).

Choices that may surprise:

- **Names and envelope.** It uses this repository's `io.github.josaum/arrow` extension and `io.github.josaum/arrow-inputs`, not `org.apache.arrow/*`, so the existing clients work unchanged.
- **Drivers by name only.** The model never supplies a driver path or an entry point.
- **`jsonld_arrow.hpp` is a decoder.** It writes JSON-LD from Arrow. There is no JSON-LD to Arrow encoder, no RDFC-1.0 canonicalization, and digests are SHA-256 only.
- **No tool copies from storage into a database in one call.** A scan and an ingest are two calls with a handle between them, so a copy is limited to what one handle holds (see [Writing](#writing)).
- **No `dcterms:conformsTo`.** An answer says where a table came from, and not which SHACL or OWL shape it conforms to: no tool takes a shape, or checks one.
- **Buffers in shared memory are aligned to 8 bytes**, which is what the Arrow format requires, and not to 64. Arrow's file writer has an option for 64, but it only pads the head of each message. A consumer that needs 64 has to copy them, for example with `arrow::util::EnsureAlignment`.
- **Arrow C++ 27 gaps worked around** (`include/adbc_ingest.hpp`): the list-view to list cast writes one offset too few; dictionaries and run-end encoded columns whose values are string views cannot be cast or decoded, so they are decoded with `take`. That cannot pick views, which therefore become plain first. Two dictionary types are equal to Arrow when both have an extension type in their values, so `SameType` compares what is in them. Measuring rows ends the process at a union without rows, which has no buffers when it comes from a file (`include/result_limits.hpp`). The reader of some columns of an Arrow file leaves work on Arrow's threads that goes by a pointer to it, for every batch of the file, so a scan that had its rows and let the reader go ended the process: the scan waits until what the reader asked for while it was made is there (`ArrowFileInput`), and the reader stays until the batches that were asked for are there. That reader also asks its file which threads to read on, and `ArrowFileInput` answers for the file: those of its own scan, so that a store that does not answer holds up no other scan. After a dictionary delta in a stream the next batch gets a new dictionary with all values so far, so the first batch after each change gets one cut down to the values that its rows use, where Arrow can do that: not for values that are views, and not for a dictionary with as many values as its indices can count. Run-end encoded values of an extension type have no builder, so the wanted columns of a stream are copied buffer by buffer. A copy of rows with views copies the views alone, which keep all of the batch, so such rows are built anew, as what their extension types are made of where they have some, since those have no builder either. Rows of a batch that the result has already, as the later parts of one large batch are, are not copied at all: a slice of them takes nothing more. The reports for Arrow are in [docs/upstream/](../docs/upstream/).
- **Files are read batch by batch**, with Arrow's readers of Parquet, Arrow and CSV files. Arrow's dataset layer finds the files and makes the batches of all files one table, but its scanner is not used to read them: it reads ahead by rows, about a million of each of four files, however much memory that is.
- **Threads of its own for each scan of a store**, up to 64. A request can take long, or never end, and no other scan is to wait behind it. One still does: Arrow 27 lets a scan of S3 begin only when no request of another one is on its way. Local files are read with Arrow's own I/O threads, and so is CSV wherever it is. There are enough of them for eight scans of a store that does not answer.
- **simdjson is linked statically and hidden** (`include/simdjson_private.hpp`): `libparquet.so` exports its own copy of simdjson, and a program that links both dynamically runs a mixture of the two.
