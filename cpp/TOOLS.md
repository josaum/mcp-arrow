# The tools of `arrow_mcp_server`

Written by `cpp/tests/tools_reference.py` from the server's own answers to `server/discover` and `tools/list`, which is what a model reads. Do not edit it by hand.

The server's `instructions`, which a host can give to the model before any call:

> Tables stay on this server. query_database and scan_object_storage answer with a schema, a few rows and a handleId; the rows behind a handle expire after a few minutes. Ask for the columns and rows you need in the SQL itself, and pass handleId values between tools instead of copying rows: query_handles runs SQL over the tables behind one or more handles, which joins data from different places, ingest_arrow_handle writes a handle into a database table, and export_handle_jsonld returns its first rows as JSON-LD.

## `query_database`

Runs SQL through Arrow ADBC and keeps the whole result as an Arrow table behind a handle. The answer has the schema, the first rows and a handleId; pass the handleId to other tools instead of copying rows. 'uri' is profile://&lt;name> for a connection profile saved on this machine, or a database URI: postgresql://, mssql://, mysql://, databricks://, duckdb:///path/to/file.db (duckdb:// alone is a database in memory that lasts for this one call), sqlite:///path/to/file.db, flightsql://host:port.

Hints for the host: `readOnlyHint` false, `destructiveHint` true, `idempotentHint` false, `openWorldHint` true.

| Argument | Type | Default | What it is |
|---|---|---|---|
| `uri` | string | required | profile://&lt;name>, or a database URI |
| `sql` | string | required | One SQL statement, in the database's own dialect |
| `maxRows` | integer, from 1 | `1000000` | Keep at most this many rows. The answer says when the result was cut. A question is then stopped in the database, and a statement that changes data runs to its end all the same. |
| `previewRows` | integer, from 0 to 50 | `5` | How many rows to show in the answer |
| `jsonldLayout` | `framed_entities`, `rdf_quads` | `"framed_entities"` | How the result reads as JSON-LD. framed_entities: every row is a node and every column a property. rdf_quads: every row is a statement, in text columns named subject, predicate and object, with optional object_datatype, object_language and graph. |
| `jsonldSubjectTemplate` | string |  | For framed_entities. An RFC 6570 template over column names, such as https://example.org/customer/{id}. It names each row for export_handle_jsonld. What is not a letter, a digit or _ in a name is percent-encoded: {first%20name}. |
| `jsonldContext` | object or array |  | For framed_entities. The JSON-LD @context for export_handle_jsonld, written out in full: a context that refers to another one by URL is refused. Without one, columns become properties under urn:mcp:arrow:column: |
| `jsonldType` | string |  | For framed_entities. The JSON-LD @type of every row |

## `scan_object_storage`

Reads Parquet, Arrow IPC (files and streams) or CSV into an Arrow table behind a handle: one file, or every file under a prefix as one dataset with the columns of all of them, where key=value directories become columns. Works on Amazon S3 and compatible stores (s3://bucket/prefix), Azure Blob Storage and ADLS Gen2 (abfss://container@account.dfs.core.windows.net/path, or azure://), and local files (file:///path or /path). Name the 'columns' you need, and in 'filter' the values you want: what cannot match is not read. The answer has the schema, the first rows and a handleId.

Hints for the host: `readOnlyHint` true, `openWorldHint` true.

| Argument | Type | Default | What it is |
|---|---|---|---|
| `uri` | string | required | A file or a prefix. Options go in the query, for example ?region=us-east-1. In a URI, percent-encode spaces, %, #, ? and letters outside ASCII in names. A local path is taken as it is. |
| `format` | `parquet`, `ipc`, `csv` |  | Defaults to what the file name says, and to parquet for a prefix. ipc reads Arrow files and Arrow streams (.arrow, .arrows, .feather, .ipc). csv means commas, or tabs in a .tsv file, and a first line with the names. |
| `columns` | array |  | Read only these columns |
| `filter` | object |  | Keep only the rows where every column named here has the value given for it, or one of a list of values: {"year": 2024, "region": ["eu", "us"]}. null stands for a missing value. Dates, times and decimals are text, as an answer shows them: "2024-01-31". NaN and infinity, which answers show as null, are "NaN", "inf" and "-inf". key=value directories and parts of Parquet files that cannot have such a row are not read. |
| `maxRows` | integer, from 1 | `5000000` | Keep at most this many rows. The answer says when the result was cut. |
| `previewRows` | integer, from 0 to 50 | `5` | How many rows to show in the answer |

## `query_handles`

Runs SQL over tables that earlier calls left behind handles, and keeps the result behind a new handle. This is how to join, filter or sum up data from different places: get a table from each with query_database or scan_object_storage, then name them here. 'tables' gives each handleId a name, and 'sql' is one DuckDB statement that uses those names: {"tables": {"orders": "hdl_...", "refunds": "hdl_..."}, "sql": "select region, sum(amount) as total from orders join refunds using (order_id) group by region order by total desc"}. It reads nothing but those tables: no files and no other database. The handles stay as they are.

Hints for the host: `readOnlyHint` true, `openWorldHint` false.

| Argument | Type | Default | What it is |
|---|---|---|---|
| `tables` | object, at least 1 at most 32 | required | The handleId of each table, under the name that the SQL has for it |
| `sql` | string | required | One SQL statement in the dialect of DuckDB |
| `maxRows` | integer, from 1 | `1000000` | Keep at most this many rows. The answer says when the result was cut. |
| `previewRows` | integer, from 0 to 50 | `5` | How many rows to show in the answer |

## `ingest_arrow_handle`

Writes the table behind a handleId into a database table through Arrow ADBC, without the rows passing through this conversation: a query result or a file scan goes straight into PostgreSQL, DuckDB, SQL Server, MySQL, Databricks or SQLite. 'uri' names the destination as in query_database. By default the whole write is one transaction, so a failure leaves nothing behind. The answer says how many rows were written.

Hints for the host: `readOnlyHint` false, `destructiveHint` true, `idempotentHint` false, `openWorldHint` true.

| Argument | Type | Default | What it is |
|---|---|---|---|
| `handleId` | string | required | The handleId of the table to write |
| `uri` | string | required | The destination: profile://&lt;name>, or a database URI |
| `table` | string | required | The table to write to |
| `schema` | string |  | The database schema of the table, when it is not the one that SQL finds without it |
| `catalog` | string |  | The catalog of the table, when it is not the default one |
| `mode` | `create`, `append`, `replace`, `create_append` | `"create"` | create fails if the table exists. append adds to a table that is there: columns are matched by name, those that the rows do not have get their defaults, and a value that would lose something in the table is refused. replace puts a new table in its place. create_append appends, and makes the table when it is missing. |
| `columns` | array |  | Write only these columns, in this order |
| `rename` | object |  | Column names in the handle, and what to call them in the table |
| `maxRows` | integer, from 1 |  | Write at most this many rows |
| `parallelConnections` | integer, from 1 to 16 | `1` | More than 1 writes over several connections at once. That is faster on a database server, but it is not one transaction: rows written before a failure stay, and row order is not kept. |
| `releaseSourceHandle` | boolean | `false` | Free the handle once its rows are written |

## `export_handle_jsonld`

Returns the first rows behind a handleId as a JSON-LD 1.1 document of at most 256 kB; a second text block says so when the table has more. A framed_entities table gives one node per row, named by its subject template or else blank. An rdf_quads table gives its statements in expanded form, grouped by graph and subject.

Hints for the host: `readOnlyHint` true, `openWorldHint` false.

| Argument | Type | Default | What it is |
|---|---|---|---|
| `handleId` | string | required | A handleId from an earlier answer |
| `maxRows` | integer, from 1 to 1000 | `50` |  |
