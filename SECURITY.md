# Security

## Reporting a problem

Report it privately, with GitHub's own form: on the page of this repository, the **Security** tab, then **Report a vulnerability**. That is <https://github.com/josaum/mcp-arrow/security/advisories/new>. Please do not open a public issue or pull request for it.

Say how the server was started, what was sent to it and what came back. Take passwords and connection strings out first: what the server writes to stderr can quote them.

This project has one maintainer, and no time for an answer is promised. Fixes are made on `main`.

## Who is trusted

`arrow_mcp_server` (`cpp/`) opens databases, files and object stores on behalf of a language model.

| Who | Trusted | Why |
|---|---|---|
| The operator, who starts the server | Yes | Chooses the sources (`--allow`), the profiles, the drivers (`ADBC_DRIVER_PATH`), the environment and the limits |
| The model, and whoever can put text in front of it | No | It writes the URI, the SQL, the filter and the JSON-LD context of every call, and the rows that it reads can steer it |
| Files, other MCP servers, Flight streams, rows of a database | No | They are data, and are validated before they are used |
| ADBC drivers and the Arrow libraries | Yes | They are code in the server's process: a driver that is hostile, or that crashes, is the server |
| Other users of the same machine | No | See "Handles" below |
| The host, where it shows the server's page (MCP Apps) | Yes | It keeps the page in a sandbox, and decides what a page may ask of it. See "What a host lets a page do" below |

## What the server is meant to withstand

A way around one of these is a vulnerability. So is a file, a handle or a message that makes the server crash or read memory that it should not. [cpp/README.md](https://github.com/josaum/mcp-arrow/blob/main/cpp/README.md#before-you-give-it-to-a-model) says more about each under "Before you give it to a model".

1. **Only listed sources are opened.** Without `--allow`, databases in memory and nothing else. A URI under a listed source is refused if a parameter in it could lead somewhere else, or if a link on its path leads out.
2. **A call cannot choose code.** A driver is named by the scheme of a URI or by a profile, never by a path or an entry point.
3. **SQL in the server's own engines stays inside the list.** Unless `--allow '*'` was given, DuckDB runs without external access, and SQLite gets only statements that are known to stay in their file. The DuckDB of `query_handles`, and of the page's `query_table_view`, reaches nothing, whatever was allowed.
4. **Secrets stay out of what the server says.** A profile keeps the address and the password out of the server's own words: when its connection fails, the answer has the database's error code and no more, and what the driver said goes to stderr. A password in a URI is taken out of every answer and of the provenance, as are the values of parameters that are not known to be harmless. What SQL can ask a database about itself, its address among it, is up to that database.
5. **Nothing that is read is believed.** Files, rows of drivers, handles of other servers and Flight streams are validated in full. Shared memory is checked for its seals, its size and its digest. Another server's Flight endpoint is used only on this machine, unless its host was given with `--allow-flight-host`.
6. **An export makes no reader fetch anything.** A JSON-LD context that refers to another one by address is refused unless that address was given with `--allow-context`. A name in the data that looks like a keyword is escaped.
7. **Input does not end the process.** Memory, the size of the messages that wait or run, and the number of items in a JSON-RPC batch are limited, and what does not fit is refused.
8. **A value does not become script in the page.** The page that a host of MCP Apps shows beside a result writes every name and every value as text, and its content policy has the browser refuse to make markup or script out of text. It asks no site for anything, and the same policy forbids it to load anything or send a request. A table that makes the page run script, or ask another site for something, is a vulnerability.

## What it does not protect against

These are how the server is meant to be used, and are for the operator to decide. A report about one of them is welcome as an ordinary issue.

- **What a listed source allows.** `query_database` runs the SQL that it is given, `DROP` included, with the rights of the database user. Give it a user that may only do what the model should. A profile is opened as its author wrote it, and what a database server lets SQL do is up to that server.
- **Copying between listed sources.** The list does not tell reading from writing: `--allow` opens a source "to read or to write". A model that may read one source and write to another can move data between them.
- **What the data says.** The first rows of a result are shown to the model. The server does not judge them.
- **`--allow '*'`**, which opens every database and path that the process can reach.
- **Handles.** A handle id is a bearer reference with 80 random bits. Whoever knows one can fetch its rows from Flight, which listens on loopback without TLS. On a shared machine, `--flight-uri grpc+unix:///path` keeps other users out, and `--private-tickets` stops an id from being a ticket.
- **stderr.** Drivers quote addresses and pieces of passwords in their errors, and those go to stderr. Keep the server's log as you keep a secret.
- **A password in a URI.** It is taken out of the answers, but it has been in the conversation. Use profiles.
- **What a host lets a page do.** The page has one tool of its own, `query_table_view`, and the server tells a host that only the page may call it, and only the model may call the others. To hold a page to that is the host's part, as is the sandbox that the page runs in. A script in the page could run SQL over every handle whose id it has, in the engine of `query_handles`, which reaches no file, no network and no other database. Through that tool it reaches nothing else, and it can keep such a handle in memory for 10 leases at most from when the handle was made. It could also ask its host for what a host gives any page: to put words into the conversation, to open a link, to tell the model something. Item 8 above is what keeps a value from being such a script, and whether a host grants those is up to the host.
- **Memory outside the budget**, which `cpp/README.md` lists: drivers written in Go, one batch for each call while a driver has it, and a DuckDB whose profile sets a limit of its own, among others.

## The Python and TypeScript packages

They read bytes that another program wrote. What they check before a table reaches your code, and what cannot be checked on macOS and in Node, is in [docs/data-plane.md](https://github.com/josaum/mcp-arrow/blob/main/docs/data-plane.md#what-a-consumer-checks) under "What a consumer checks".
