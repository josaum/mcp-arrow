# Reports for other projects

The text of a report for each fault in [README.md](README.md), as far as it is written. None has been filed. Nobody has looked in the other projects' trackers for them: search there before posting one, and run the script against the project's newest release. When a report is filed, its text here is replaced by the link, and the link goes into the table of README.md.

The scripts are in [repro](repro), and a report has the text of its script pasted in. What is quoted as output was printed on 2027-01-02, with the versions that each report names.

## 1. Arrow C++ 27.0.0: a cast from list-view to list returns an offsets buffer that is one entry short

**Where:** apache/arrow (C++, seen through PyArrow 27.0.0).

**Script:** [arrow_list_view_cast.py](repro/arrow_list_view_cast.py)

**Output**

```
pyarrow 27.0.0
cast: list<item: int32> offsets buffer bytes: 16 needed: 20
validate: Offsets buffer size (bytes): 16 isn't large enough for length: 4 and offset: 0
```

**Expected:** a list array of length n has n + 1 offsets. The result of the cast does not pass its own validation, and anything that reads the last offset reads past the buffer.

**Workaround in this repository:** `ListViewToList` in `cpp/include/adbc_ingest.hpp` and `_plain_list` in `python/src/mcp_arrow/codec.py` build the list themselves.

## 2. Arrow C++ 27.0.0: two dictionary types whose values are different extension types compare equal

**Where:** apache/arrow (C++, seen through PyArrow 27.0.0).

**Script:** [arrow_dictionary_equality.py](repro/arrow_dictionary_equality.py)

**Output**

```
pyarrow 27.0.0
types: dictionary<values=extension<arrow.uuid>, indices=int8, ordered=0> | dictionary<values=extension<arrow.json>, indices=int32, ordered=0>
a.equals(b): True  a == b: True
without extension values: False
```

**Expected:** `False`. The index types differ and so do the value types. With plain value types the comparison is right, so this looks specific to dictionaries whose values are extension types.

**Why it matters:** code that concatenates or unifies chunks after checking that their types are equal goes on with arrays that are not alike. In this server, two files or two partitions with such columns ended the process (`Check failed` in `array_dict.cc`) until it compared the types itself.

**Workaround in this repository:** `SameType` in `cpp/include/adbc_ingest.hpp`.

## 3. ADBC PostgreSQL driver 1.13.0: `infinity` and dates near the end of the range overflow

**Where:** apache/arrow-adbc (the PostgreSQL driver that is built on libpq, installed as `postgresql` 1.13.0).

**Script:** [adbc_postgresql_infinity.py](repro/adbc_postgresql_infinity.py)

**Output** (the raw value of the one cell, from PostgreSQL 16)

```
driver: postgresql_linux_amd64_v1.13.0
select 'infinity'::timestamptz as t              -> timestamp[us, tz=UTC]  raw=-9222425352054775809
select '-infinity'::timestamp as t               -> timestamp[us]  raw=-9222425352054775808
select 'infinity'::date as d                     -> date32[day]  raw=-2147472692
select '294276-12-31'::timestamp as t            -> timestamp[us]  raw=-9222426144109551616
select '2024-05-01'::timestamp as t              -> timestamp[us]  raw=1714521600000000
```

**What happens:** PostgreSQL counts from 2000-01-01 and Arrow from 1970-01-01. Adding the difference to `INT64_MAX`, which is how PostgreSQL sends `infinity`, wraps around, so `infinity` arrives as a valid-looking timestamp about 290,000 years in the past. A real timestamp close to the end of PostgreSQL's range, `294276-12-31`, wraps in the same way. Nothing in the result says so.

**Expected:** an error, a null, or the largest value that the Arrow type holds: anything but a plausible wrong date. `valid_to = 'infinity'` is a common way to write "until further notice", and it now reads as long expired.

**Workaround in this repository:** `OverflownDates` in `cpp/src/arrow_mcp_server.cpp` names the affected columns in the answer. It cannot repair the values.

## 4. DuckDB's ADBC driver 2.0.1: a `UHUGEINT` from 2^127 on is returned as a negative `decimal128(38, 0)`

**Where:** duckdb/duckdb (its ADBC driver, `libduckdb.so` 2.0.1 with the entry point `duckdb_adbc_init`).

**Script:** [duckdb_uhugeint.py](repro/duckdb_uhugeint.py)

**Output**

```
driver: duckdb_linux_amd64_v2.0.1
170141183460469231731687303715884105727::uhugeint -> decimal128(38, 0) 170141183460469231731687303715884105727
170141183460469231731687303715884105728::uhugeint -> decimal128(38, 0) -170141183460469231731687303715884105728
340282366920938463463374607431768211455::uhugeint -> decimal128(38, 0) -1
```

**What happens:** the 128 bits of the unsigned value are handed out as a signed decimal, so every value from 2^127 on is negative, and the largest one is -1. The type, `decimal128(38, 0)`, also cannot hold a number of 39 digits.

**Expected:** an error for values that the Arrow type cannot hold, or a type that can (`decimal256(39, 0)`).

**Workaround in this repository:** `CheckHuge` in `cpp/src/arrow_mcp_server.cpp` refuses such results where DuckDB can say which column is a `UHUGEINT`, and points at the negative numbers where it cannot.

## 5. ADBC Flight SQL driver 1.13.2: every call stands still for one or two minutes, about once in 700 queries

**Where:** apache/arrow-adbc (the Flight SQL driver written in Go, 1.13.2, built with Go 1.26.12), or the Go runtime itself.

**No small reproduction.** What was seen:

- A C++ host with many short-lived threads runs queries whose results come in eight partitions, each read by a thread of its own (`AdbcConnectionReadPartition`). About once in 700 such queries, no call into the driver returns for 60 to 120 seconds. Calls to other drivers in the same process are answered at once meanwhile.
- Not once in 4,400 queries without partitions.
- In a debugger, the Go garbage collector was waiting to stop the world, for a processor slot that belonged to a thread which had already left the driver. The runtime's monitor thread, which would take that slot back, was sleeping in its long interval.
- With `GODEBUG=schedtrace=2147483647` in the environment when the process starts, the monitor does not go into that long sleep, and the standstill did not happen in 1,036 runs of the same queries.

**Expected:** a thread that returns from the driver to its C++ caller gives its processor slot back in a way that a stop-the-world does not have to wait for.

**Workaround in this repository:** on Linux the server starts itself over once with that `GODEBUG` setting (`StartOverForGo` in `cpp/src/arrow_mcp_server.cpp`). `cpp/README.md` describes it under `GODEBUG`.

## 6. Arrow C++ 27.0.0: measuring the bytes of a union without rows ends the process

**Where:** apache/arrow (C++, seen through PyArrow 27.0.0, whose `nbytes` is `arrow::util::ReferencedBufferSize`).

**Script:** [arrow_union_nbytes.py](repro/arrow_union_nbytes.py)

**Output** (the same for a sparse and a dense union, from a file and from a stream)

```
pyarrow 27.0.0 sparse file rows: 3 union rows: 0 union buffers: [None, None, None, 0, None, 4, 0]
Segmentation fault
```

**What happens:** the union is the item of a column of lists that are all empty, so it has no rows. Written to an Arrow file or stream and read back, it has none of its own buffers: the type ids of the sparse union above are the second `None`, where the same union in memory has a buffer of 0 bytes. `nbytes` looks into the buffers all the same, and the process ends. In memory, the union measures as 0 bytes.

**Expected:** a number. Nothing of such a column is referenced, so 0 for the union.

**Workaround in this repository:** `ReferencedBytes` in `cpp/include/result_limits.hpp` gives such a union buffers before it asks, and `byte_size` in `python/src/mcp_arrow/codec.py` counts columns with a union by all that their buffers hold.

## 7. Arrow C++ 27.0.0: the reader of some columns of an Arrow file leaves work behind that goes by a plain pointer to the reader

**Where:** apache/arrow (C++), `RecordBatchFileReader::GetRecordBatchGenerator` in `cpp/src/arrow/ipc/reader.cc`.

**No stand-alone reproduction yet**, so this is not ready to be filed. What is known:

- With `IpcReadOptions::included_fields` naming some of the columns of a file and not all, and a file that cannot be read without a copy, `GetRecordBatchGenerator` asks at once for the metadata of every record batch (`PreBufferMetadata`).
- The continuations that this leaves for each batch capture the reader as `this`, a plain pointer: in `DoPreBufferMetadata`, and in `ReadCachedRecordBatch` for the batches that were asked for. The generator itself holds a shared pointer to the reader.
- A caller that has enough rows lets the generator and the reader go while those continuations have not run. They run later on a thread of Arrow's I/O pool, with a reader that is gone: a use after free, seen as a segmentation fault in `arrow::ipc::ReadMessage`.
- In this server, scans of some columns of a file of some hundred record batches for a few rows ended the process after a few such scans (#15).

**Expected:** the continuations keep the reader alive, as the generator does, or do not run once it is gone.

**Workaround in this repository:** `ArrowFileInput` in `cpp/src/arrow_mcp_server.cpp` stands between the reader and the file, and counts what the reader asks for while the generator is made. The scan waits until all of that has come and Arrow has done its work with it (`Settle`), so none of it is left when the reader goes; the requests still run side by side. The destructor of `ArrowRows` keeps the reader until the batches that were asked for have come. `test_a_file_of_many_batches_of_which_few_rows_are_wanted` in `cpp/tests/test_sources.py` holds both, and `test_some_columns_of_an_arrow_file_on_a_store` that the requests are not made one after the other.

**No way round it:** `ReadRecordBatch(i)`, which leaves nothing behind, reads the whole body of a batch for some of its columns. Reading at once on the thread that asks makes one request after the other where the file is on a store.

## 8. The reference host of MCP Apps does not say that it shows pages

**Where:** modelcontextprotocol/ext-apps, `examples/basic-host`, at commit `28501ce9f6db6f3adf170915ebdbb2dac6915da3`, with `@modelcontextprotocol/ext-apps` 2.2.0 and `@modelcontextprotocol/client` 2.3.1.

**Script:** none. The host was built as its README says and pointed at `arrow_mcp_server`, through a program that passes each HTTP request to the server's standard input as one line and changes nothing.

**Output:** the first line that the host sent, and it sends no capabilities later either:

```
{"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"MCP Apps Host","version":"1.0.0"}},"jsonrpc":"2.0","id":0}
```

`examples/basic-host/src/implementation.ts` makes its client with `new Client(IMPLEMENTATION)`, which gives it no capabilities.

**Expected:** `"capabilities":{"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}`. The specification of 2026-01-26 says under "Client<>Server Capability Negotiation" that clients advertise MCP Apps support in the `initialize` request with that extension, and that servers should check it before they register a tool with a page. A server that checks is shown no page in the reference host. The example servers of that repository register their tools without the check, which is why the host shows theirs.

**Workaround in this repository:** `--table-view all` tells every client of the page. Without it the server goes by what a client says.

## 9. DuckDB 2.0.1: a database in memory without external access can write files named after itself

**Script:** none yet. Seen through `arrow_mcp_server` on 2027-01-02, with DuckDB's ADBC driver 2.0.1, before the workaround.

**What was sent:** to a database opened with `path = :memory:` and `enable_external_access = false`:

```
select current_setting('allowed_paths');
copy (select 'kept') to ':memory:.wal.checkpoint' (format csv);
select * from read_csv(':memory:.wal.checkpoint');
```

**Output:** `allowed_paths` names `:memory:`, `:memory:.wal`, `:memory:.wal.checkpoint` and `:memory:.wal.recovery` under the working directory. The `COPY` writes the file there, and the `read_csv`, also of a later database in the same directory, returns `kept`. Any other path is refused with "file system operations are disabled by configuration". For a database in a file, the same `COPY` is refused: "the file belongs to an attached database".

**Expected:** a database in memory has no log, so nothing is allowed for one.

**Workaround in this repository:** `SET disabled_filesystems = 'LocalFileSystem'` right after such a database is opened. The driver does not take that setting as an option of the database ("Failed to set configuration option").
