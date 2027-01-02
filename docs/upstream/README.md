# Faults of other projects that this repository works around

One row for each fault that has a report drafted, or whose cause is known. A workaround can be taken out when the fault is fixed in a version that this repository builds against or installs. Read this when Arrow or a driver is raised to a new version.

To see whether a fault is still there: CI runs the test of its row for every pull request and for each commit of `main`, and that test fails when the fault is gone. Where a row has no such test, run its script. "Reported" is the other project's issue, and is empty until there is one. The text of each report that has not been filed is in [reports.md](reports.md).

| | Project and version | Fault | Worked around in | Script | Fails when the fault is gone | Reported |
|---|---|---|---|---|---|---|
| 1 | Arrow C++ 27.0.0 | A cast from list-view to list writes one offset too few | `ListViewToList` in `cpp/include/adbc_ingest.hpp`, `_plain_list` in `python/src/mcp_arrow/codec.py` | [arrow_list_view_cast.py](repro/arrow_list_view_cast.py) | `test_list_view_cast_writes_one_offset_too_few` | |
| 2 | Arrow C++ 27.0.0 | Two dictionary types whose values are different extension types compare equal | `SameType` in `cpp/include/adbc_ingest.hpp` | [arrow_dictionary_equality.py](repro/arrow_dictionary_equality.py) | `test_dictionaries_of_different_extension_types_compare_equal` | |
| 3 | ADBC PostgreSQL driver 1.13.0 | `infinity`, and dates near the end of the range, overflow into the distant past | `OverflownDates` in `cpp/src/arrow_mcp_server.cpp` names the columns. It cannot repair the values | [adbc_postgresql_infinity.py](repro/adbc_postgresql_infinity.py) | `test_an_end_that_never_comes_is_not_a_date_in_the_past` | |
| 4 | DuckDB's ADBC driver 2.0.1 | A `UHUGEINT` from 2^127 on comes as a negative `decimal128(38, 0)` | `CheckHuge` in `cpp/src/arrow_mcp_server.cpp` | [duckdb_uhugeint.py](repro/duckdb_uhugeint.py) | `test_the_largest_numbers_of_duckdb` | |
| 5 | ADBC Flight SQL driver 1.13.2, built with Go 1.26.12 | Every call into the driver stands still for one or two minutes, about once in 700 queries with partitions | `StartOverForGo` in `cpp/src/arrow_mcp_server.cpp` | None: there is no small reproduction | None | |
| 6 | Arrow C++ 27.0.0 | Measuring the bytes of a union without rows that was read from a file or a stream ends the process | `ReferencedBytes` in `cpp/include/result_limits.hpp`, `byte_size` in `python/src/mcp_arrow/codec.py` | [arrow_union_nbytes.py](repro/arrow_union_nbytes.py) | `test_nbytes_ends_the_process_at_a_union_without_rows` | |
| 7 | Arrow C++ 27.0.0 | The reader of some columns of an Arrow file leaves work on Arrow's threads that goes by a plain pointer to the reader. A caller that lets the reader go early, as one does that has enough rows, ends with a use after free | `ArrowFileInput`, and the destructor of `ArrowRows`, in `cpp/src/arrow_mcp_server.cpp` | None yet | None | |
| 8 | The reference host of MCP Apps: `examples/basic-host` of modelcontextprotocol/ext-apps at `28501ce`, with its SDK 2.2.0 | It shows pages and does not say so. Its `initialize` has no capabilities, where the specification of MCP Apps has a host name `io.modelcontextprotocol/ui` among its extensions. A server that goes by that, as the specification asks, is shown no page there | `--table-view all`, which the operator has to give (`Offered` in `cpp/src/arrow_mcp_server.cpp`). Without it the server goes by what a client says | None: the host has to be built and run, as the report says | None | |
| 9 | DuckDB 2.0.1 | With `enable_external_access = false` a database may still write its own log beside itself. For one in memory those are files `:memory:.wal`, `:memory:.wal.checkpoint` and `:memory:.wal.recovery` in the working directory, which `COPY` can write and `read_csv` can read | `KeepInside` in `cpp/src/arrow_mcp_server.cpp`, `Database::Open` in `cpp/include/adbc_session.hpp` | None | None | |

The tests of rows 1, 2 and 6 are in `cpp/tests/test_upstream_faults.py`, which runs the scripts with the Arrow that PyArrow brings. Those of rows 3 and 4 are in `cpp/tests/test_databases.py`: they ask for a remark that the server only makes while the driver has the fault.

Rows 5, 7, 8 and 9 have a test that holds the workaround and not the fault: `test_drivers_written_in_go_find_their_setting` in `cpp/tests/test_protocol.py`, `test_a_file_of_many_batches_of_which_few_rows_are_wanted` in `cpp/tests/test_sources.py`, `test_the_page_for_every_client` in `cpp/tests/test_table_view.py`, and `test_a_database_in_memory_has_no_files_beside_it` in `cpp/tests/test_query_handles.py`. All pass whether or not the fault is still there. Nothing in this repository runs the host of row 8, so nothing here fails when it begins to say what it shows. For row 7, the test fails on a server without the workaround while Arrow has the fault (#15).

## Running a script

```bash
python docs/upstream/repro/arrow_list_view_cast.py      # the three of Arrow need pyarrow and nothing else
ADBC_DRIVER_PATH=$HOME/.local/share/adbc-drivers python docs/upstream/repro/duckdb_uhugeint.py   # the two of drivers need the driver, where the server finds it
python -m pytest cpp/tests/test_upstream_faults.py      # what CI runs of them. Like all of cpp/tests, it is skipped where the server is not built
```

The first lines of a script say what it prints while the fault is there. `adbc_postgresql_infinity.py` starts a PostgreSQL server of its own and removes it again.

## Faults without a row

The READMEs name more faults that are worked around, for which no report is drafted and no script is written: [cpp/README.md](../../cpp/README.md#notes-on-the-design) under "Arrow C++ 27 gaps worked around" and in the items after it, and [README.md](../../README.md#good-to-know) under "Upstream bugs worked around", which has the two of the TypeScript package (`src/arrow/compression.ts`, `src/arrow/node.ts`). A fault gets a row here when somebody drafts its report.
