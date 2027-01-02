# Spec: a result can be looked at as a table in the chat

**Status:** Accepted · **Component:** `cpp/` · **Opened:** 2027-01-02 · **Pull requests:** #33, #35, #36

## Outcome

Not implemented. The pull request that sets the status to Implemented writes this section:

- **Measured:** the figures of the goals, each with the commit and the command.
- **Differs from the goals:** what was given up, and why.
- **Left over:** what was not done.

## Problem

A person who asks a question through a model gets what the model tells: a sentence, and the first rows as text. An answer shows 5 rows, and 50 at most (`previewRows`). The table itself is behind a handle, where another tool or a program with Arrow Flight can reach it, and the person cannot. To sort it, to see row 200 or to find the rows of one customer, the person asks the model again, and every time the model reads rows and retells them. Nothing checks what it retells against the table.

MCP has an extension for this, MCP Apps (`io.modelcontextprotocol/ui`, its specification of 2026-01-26). A server offers a page, the host shows it inside the conversation in a sandbox, and the page gets its data from the server through the host. Its repository names ChatGPT, Claude, VS Code, Goose and Postman among the hosts that show such pages. This server offers none.

## Goals

1. In a host that shows MCP Apps, the answer of `query_database`, `scan_object_storage` and `query_handles` comes with a table that the person can page through, sort and filter, over all rows behind the handle and not only the ones in the answer.
2. What the person looks at there does not pass through the model, and takes nothing of the conversation's room.
3. In a host that does not show MCP Apps nothing changes: the same tools in the same list, and the same answers.
4. A page can do no more than the model can do with handles. It runs SQL over handles, in the engine of `query_handles`, which reaches nothing else. It opens no source and writes nothing.
5. The page brings all that it needs. It asks no other site for anything.

## Not goals

- Charts. A table first: what to draw, and from which columns, is a design of its own.
- Data that changes while it is looked at. "Live" means that the person can work with the table, and not that the table follows its source: a handle is the rows of one moment.
- Changing rows, or writing anything back to a database.
- A page for `ingest_arrow_handle` and `export_handle_jsonld`, which answer with no table.
- The servers that are built with the Python and TypeScript packages. They are libraries, and whoever builds a server with them decides what it shows. A page that all three share would be a spec of its own.
- What a host does beyond the specification of MCP Apps.

## Requirements

P0 unless marked. Every box says how it is shown: a test, a step of CI or a command.

**R1. The server offers the page as a resource.**

- [x] Given `resources/list`, then the answer has one resource whose address begins with `ui://` and whose type is `text/html;profile=mcp-app`. Given `resources/read` of that address, then the answer is one HTML document of that type. *Shown by:* `cpp/tests/test_table_view.py`.
- [x] The document names no other origin: no address in `src`, `href`, `url(...)`, `fetch`, `XMLHttpRequest`, `WebSocket` or `import`, and the resource asks the host for no domain and no permission. *Shown by:* the same test, which reads the document, and a test in a browser that fails on any request that the page makes (`cpp/tests/view/table_view.browser.ts`).
- [x] The document is no larger than the size that the owner sets below. *Shown by:* the same test.

**R2. The tools say that they have a page, to clients that can show one.**

- [x] Given a client whose capabilities have `extensions["io.modelcontextprotocol/ui"]` with that type among its `mimeTypes`, then `query_database`, `scan_object_storage` and `query_handles` have `_meta.ui.resourceUri` in `tools/list`. This holds for the capabilities of `initialize` and for those that come with each request in the protocol of 2026-07-28. *Shown by:* `cpp/tests/test_table_view.py`.
- [x] Given any other client, then `tools/list`, `server/discover` and the answer of every tool are byte for byte what they are today. *Shown by:* the same test, against a server that was started with `--table-view none`. That such a server answers as the one before this work did was compared once, by hand, with the server of `3f1416b`: #33 says how.
- [x] `--table-view none` leaves the page out for every client, as the fourth decision asks: the server then has no resources, and says nothing of a page. *Shown by:* the same test.

**R3. The page shows the result that it was opened for.**

- [x] Given the result of a tool call (`ui/notifications/tool-result`), then the page shows the columns with their types, the rows of the answer, how many rows the handle has, and whether the result was cut. *Shown by:* a test in a browser, `cpp/tests/view/table_view.browser.ts`. Its host is the host's end of MCP Apps as the SDK of that repository has it, and the results are answers of the server.
- [x] Given a cell whose text is HTML or script, then the page shows those characters, and runs nothing. *Shown by:* the same test, with `<img src=x onerror=...>` and `<script>` as values and as column names.
- [x] Given a result without a handle, or an error, then the page says so and shows no table. *Shown by:* the same test.

**R4. The page reads more rows through one tool that only a page can call.**

- [x] The tool takes handles by the names that a statement has for them, and one SQL statement, as `query_handles` does, and runs it in the same engine, which reaches no file, no network and no other database. It answers with the first rows of what the statement gives and with how many rows that is. *Shown by:* `cpp/tests/test_table_view.py`, against the same rows read with Arrow Flight, and with the statements that `query_handles` is tested to refuse.
- [x] The page writes the statements for paging, sorting and filtering itself. What the person types as a value, and every name of a column, goes into a statement quoted: a value with a quote, a semicolon or a comment in it filters by that text, and is no SQL. *Shown by:* the test in a browser.
- [x] It has `_meta.ui.visibility` of `["app"]`, and is in `tools/list` only for clients of R2. *Shown by:* the same test.
- [x] It makes no handle, and what it reads to answer counts against the budget: a sort that does not fit is refused with a sentence, and the page shows that sentence. *Shown by:* the same test with a small `--memory-limit`, and `cpp/tests/memory_profile.py` with a scenario for it.
- [x] One call answers with no more rows and no more bytes than the owner sets below. *Shown by:* the same test.

**R5. A page can call nothing else.**

- [x] Every other tool has `_meta.ui.visibility` of `["model"]` for clients of R2, which a host has to refuse when a page calls it. That includes `query_handles`: the page has its own tool, which makes no handle. *Shown by:* `cpp/tests/test_table_view.py`.
- [x] `SECURITY.md` says what a page can reach, and what the server relies on the host for: that a script in the page can run SQL over every handle whose id it has, that R3 is what keeps a value from becoming such a script, and that the host is what keeps a page from the other tools. *Shown by:* `scripts/check_docs.py` for its links, and the review.

**R6. The page fits the host (P1).**

- [x] It takes its colours and fonts from what the host gives (`hostContext.styles`), in the light and in the dark theme, and tells the host its size. *Shown by:* the test in a browser, in both themes.
- [x] Every action can be done from the keyboard, and the table is read out as a table. *Shown by:* the test in a browser.

**R7. Looking does not lose the table (P1).**

- [x] Given a page that is open for longer than a lease, then the person either still gets rows or is told that the table is gone and to ask again, as the owner decides below. *Shown by:* `cpp/tests/test_table_view.py` with `--lease-seconds 2`.

**R8. The person can write the statement (P1).**

- [x] The page has a line for a statement of the person's own over the table. What it gives is shown as any other page of rows, and an error of the engine is shown as it is. *Shown by:* the test in a browser.

**R9. What is shown can be taken out (P2).**

- [ ] The person can copy the rows that are shown. Whether a whole result can be saved from the page waits for the hosts to say how a page may hand over a file.

## Decisions for the owner

Questions that only the owner can answer, each with its options and what each costs. When one is answered, write "Decided by the owner:" and the answer under it.

1. **May a page send SQL?**
   - *No, conditions only (proposed).* The page can sort, and filter by comparisons on columns. It cannot join, group or compute. If a value ever ran as script in the page in spite of R3, that script could read rows of the handles whose ids it has, and nothing else.
   - *Yes, through `query_handles`.* The page could do what the model can. So could a script that got into it, for every handle that it knows.

   Decided by the owner: yes, a page may send SQL (2027-01-02). R4 and R5 are written for that: the page's tool takes a statement, in the engine of `query_handles`.
2. **How much may one call of the page's tool answer with?** Proposed: 200 rows and 256 kB, whichever is less. More makes scrolling smoother and every step heavier for the host, which carries the rows as JSON.

   Decided by the owner: 200 rows and 256 kB, whichever is less (2027-01-02).
3. **Does looking keep a handle alive?** A lease is 180 seconds unless it is extended (`--lease-seconds`).
   - *Yes, each read extends it (proposed), up to a limit of its own.* A person who reads for ten minutes keeps the table. Memory is held for as long as a page is open, which the budget counts, and which pushes out older handles.
   - *No.* After the lease the page says that the table is gone. Nothing is held longer than today.

   Decided by the owner: yes, each read extends the lease, up to a limit of its own (2027-01-02). How long that limit is has not been set: the pull request that meets R7 proposes a figure, and it is the owner's to confirm there.

   Proposed in #36: 10 leases from when the handle was made, which is 30 minutes with the lease of 180 seconds that the server starts with. It is the figure that a client's own extension of a lease is held to already. Fewer would take the table from somebody who reads slowly, and more would hold memory for a page that nobody looks at.

   Decided by the owner: 10 leases (2027-01-02).
4. **Is the page there by default?**
   - *Yes (proposed), with an option to turn it off.* Every client that can show it gets it. The server has one more kind of request to answer (`resources/read`) and one more tool.
   - *No, only with an option.* Nothing changes for anybody who does not ask.

   Decided by the owner: there by default, with an option to turn it off (2027-01-02).
5. **How large may the page be?** It is compiled into the program. Proposed: 64 kB of HTML, script and style together, with no library.

   Decided by the owner: 64 kB, with no library (2027-01-02).
6. **Which results get the page?** Proposed: the three tools that answer with a table. Not a load, and not an export.

   Decided by the owner: `query_database`, `scan_object_storage` and `query_handles` (2027-01-02).
7. **What of a host that shows pages and does not say so?** This question came up in #33. R2 goes by what a client says of itself. The reference host of MCP Apps says nothing: its `initialize` has no capabilities ([docs/upstream](../upstream/README.md), row 8), so by R2 it is shown no page. Of the products that show such pages, VS Code says it in `initialize` (its source on 2027-01-02). For Claude and ChatGPT nothing was found either way.
   - *An option that tells every client (proposed).* R2 stays what the server does unless it is asked. An operator whose host says nothing starts the server with it, and every client of that server is then told of the page and gets the rows of an answer a second time.
   - *Tell every client, always.* The page shows wherever it can be shown. Goal 3 is given up: every client gets a list of tools and answers with more in them.
   - *Nothing.* A host that does not say it shows no page.

   Not decided. #33 has the first as `--table-view all`, so that the page could be tried in the reference host at all. It is the owner's to keep or to strike.

## Open questions

Questions of engineering. When one is answered, say so under it, and where.

- **How is the page tested?** It is script in a browser. The repository's tests are pytest and vitest, and neither runs a page. Playwright would be a new thing that CI installs. The repository of MCP Apps has a host for tests, which has to be tried.

  Answered in #33: with Playwright, which CI installs in the job that tests the server. `cpp/tests/view` starts the server and shows its page in Chromium. The host there is not a stand-in of this repository's own: it is `AppBridge`, the host's end of MCP Apps in the SDK of that repository, which checks every message of the page against its schemas. The page is loaded once the way the reference host loads one. That host itself is an application with a build of its own and is not part of CI: it was run by hand, and [cpp/README.md](../../cpp/README.md#tested) says with what.
- **How are rows sorted and filtered?** Answered by the first decision: with SQL that the page writes, in the DuckDB of `query_handles`. What a sort of 10 million rows takes under the budget has to be measured, and what the page shows when it is refused.
- **Where does a page's call show up?** A call that a page makes is one more call of the server. It should count against the same limits as the model's calls, and the provenance of a result should say nothing of it, since it makes no result.
- **What does the page say to the model?** MCP Apps lets a page tell the model what the person is looking at (`ui/update-model-context`). Sending the filter that the person set would let the next question be about those rows. It would also put words into the conversation that the person did not type.
- **In which pull requests?** One for the resource, the tools' `_meta` and a page that shows the rows of the answer (R1 to R3, R5). One for the tool and for paging, sorting and filtering (R4). One for P1: the host's look, the lease and the person's own statement (R6 to R8).

  #33 is the first. It has the first box of R6 as well, because a page that told its host no size would not be seen. The second box of R5 waited for R4: what `SECURITY.md` says of a page and SQL can only be written when a page can send some. #35 is the second, and #36 the third: it has the second box of R6 with R7 and R8. R9 stays open.
