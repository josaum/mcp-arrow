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
`-DARROW_MCP_WERROR=ON`, `-DCMAKE_CXX_COMPILER=clang++-18`. CI builds every job with `-DARROW_MCP_WERROR=ON`, so a
warning that passes here fails there: build with it once before a push. After editing a source while it compiles,
`touch` it and build again: ninja can take the stale binary for current.

## Start and drive

The server is a process that reads one JSON-RPC message per line on stdin and answers on stdout. It needs
`ADBC_DRIVER_PATH` to point at installed drivers (`dbc install sqlite` is enough for the calls below). Started
without `--allow` it opens only databases in memory, `sqlite://` and `duckdb://`. A list replaces that: with
`--allow <path>/` alone those two are refused as well. A flow that needs a file and a database in memory has both in its
list, `--allow <path>/ --allow sqlite://:memory:`, and uses that name as the URI. `--allow '*'` opens everything.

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
- As a client that shows pages (MCP Apps): write
  `{"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}` in place of the `{}`
  of `clientCapabilities` in `META`. `tools/list` then names the page in the `_meta` of the three tools that answer
  with a table, `resources/read` with that `uri` returns it, and an answer with a table has its rows under
  `io.github.josaum/arrow-preview` in `_meta`. With `{}` the tools name no page and an answer has no such rows, unless
  the server was started with `--table-view all`; `resources/list` and `resources/read` give the page to any client
  unless it was started with `none`. What the page does with an answer is seen in a browser: `cpp/README.md`, "Tested".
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

`.github/workflows/build.yml` runs for every pull request, on the result of merging it into `main`, and for each commit of `main`. It also runs every Monday, and when it is started by hand. A branch without a pull request gets no run: open the pull request, as a draft if it is not ready.

The job `ci` stands for the whole run: it passes only when every other job has passed, and the summary of the run has the result of each. When a pull request may be merged is in `CONTRIBUTING.md`. A head commit can be without `ci` for three reasons: the pull request conflicts with `main`, the message of the commit has `[skip ci]`, or the Copilot cloud agent pushed it and the run waits for "Approve and run workflows" on the pull request.

The job `lint` runs the hooks of `.pre-commit-config.yaml`, which check the documents too. Run them before a push, so that CI is not the first to say it:

```bash
uvx pre-commit@4.7.0 run --all-files   # after `npm ci`: one hook is the project's TypeScript compiler
git config core.hooksPath .githooks    # once for each clone: the same before every push
```

One of the hooks, actionlint, checks the shell of `run:` steps only where `shellcheck` is installed. The runners of GitHub have it. On another machine it is installed once, with `uv tool install shellcheck-py==0.12.0.1`.

To see a change to a workflow working, read the run: `gh api "repos/<owner>/<repo>/actions/runs?head_sha=<sha>"`, with the last commit of the pull request's branch, then the jobs and their logs. A green job is not proof that a step did its work: read the step's own output (the coverage step prints `TOTAL … %`). `.github/workflows/release.yml` runs only for a tag `vX.Y.Z`, so a change to it is not seen working before the next release.
