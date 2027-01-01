---
name: verify
description: How to build, start and drive the C++ Arrow MCP server (cpp/) to see a change working.
---

# Verifying a change to `cpp/`

## Build

```bash
cmake -S cpp -B cpp/build -G Ninja && ninja -C cpp/build arrow_mcp_server
```

Other builds go into directories of their own: `-DARROW_MCP_SANITIZE=ON`, `-DARROW_MCP_COVERAGE=ON`,
`-DARROW_MCP_WERROR=ON`, `-DCMAKE_CXX_COMPILER=clang++-18`. After editing a source while it compiles,
`touch` it and build again: ninja can take the stale binary for current.

## Start and drive

The server is a process that reads one JSON-RPC message per line on stdin and answers on stdout. It needs
`ADBC_DRIVER_PATH` to point at installed drivers (`dbc install sqlite` is enough for the calls below). Started
without `--allow` it opens only databases in memory; give it `--allow <path>/` or `--allow '*'` for anything else.

```bash
export ADBC_DRIVER_PATH=<directory with the drivers>
META='"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}'
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{'"$META"'}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"query_database","arguments":{"uri":"sqlite://","sql":"select 42 as answer"},'"$META"'}}' \
  | cpp/build/arrow_mcp_server; echo "exit $?"
```

Expect two JSON-RPC responses. In the response with `id` 2, `result.content[0].text` includes the
preview `{"answer":42}`; `result.structuredContent` contains metadata such as `handleId`, `rowCount`,
and `columns`. Expect `exit 0` when the input ends after the calls finish.

Flows worth driving:

- `query_database` on `sqlite://` or `duckdb://` (databases in memory), `scan_object_storage` on a local Parquet,
  Arrow or CSV file, then `export_handle_jsonld` or `ingest_arrow_handle` with the `handleId` of the answer.
- Wrong input: an unknown option (`exit 2` and a line on stderr), a tool argument of the wrong type
  (`isError` with a sentence that names it).
- Ways out: end of input and SIGTERM (normally `exit 0`), and a call that is still running when the input ends.
  SIGTERM exits with 1 if a running call does not stop within three seconds; input ending also exits with 1
  if a call exceeds `--drain-seconds`.

## Gotchas

- On Linux the server starts itself over once, with `GODEBUG=schedtrace=2147483647`. The pid stays the same.
- The process is called `arrow_mcp_serve` (Linux keeps 15 characters), so look for it with `pgrep -f`.
- It leaves with `_Exit`, so nothing is destroyed and nothing is flushed but stdout. A coverage build writes its
  counts first; a server that is killed writes none.
- Tests that start databases and emulators are in `cpp/tests` (`python -m pytest cpp/tests -n 4 --dist loadfile`);
  `cpp/README.md` says what they need. They are not a substitute for driving the server.

## CI

`.github/workflows/build.yml` runs on every push. To see a change to it working, read the run:
`gh api "repos/<owner>/<repo>/actions/runs?head_sha=<sha>"`, then the jobs and their logs. A green job is not
proof that a step did its work: read the step's own output (the coverage step prints `TOTAL … %`).
