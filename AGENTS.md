# Working in this repository

Three packages in one repository, tested against each other. CI (`.github/workflows/build.yml`) tests all of them for every pull request and for each commit of `main`, and `pages.yml` puts the site online from `main`. Branches, commits, merging, versions and releases are in [CONTRIBUTING.md](CONTRIBUTING.md).

| Where | What it is | Set up | Test |
|---|---|---|---|
| `package.json`, `src/`, `test/`, `examples/`, `index.html` | The TypeScript package: the Arrow transport and the Node data plane (`src/arrow/`), and the site (the rest of `src/`) | `npm ci`, and the Python package of the next row: six of the tests start it | `PYTHON=python npx vitest run`, then `npm run build`, which also checks the types. Without `PYTHON` those six are skipped, which CI takes for a failure |
| `python/` | The `mcp-arrow` package. Its core, `_core.cpp`, is compiled against the Arrow inside pyarrow | `pip install "./python[dev]"`, and again after any change under `python/src`: the tests of all three packages import the installed copy | `python -m pytest python/tests` |
| `cpp/` | `arrow_mcp_server`, for Linux | [The verify skill](.claude/skills/verify/SKILL.md): how to build it, start it and drive it | `cmake --build cpp/build`, which builds the unit tests too, then `ctest --test-dir cpp/build` and `python -m pytest cpp/tests -n 4 --dist loadfile`. `ARROW_MCP_SERVER=<binary>` tests another build. The page in `cpp/ui/` has a test in a browser as well: [Tested](cpp/README.md#tested) |
| `docs/` | The wire format of handles, and its JSON Schema, which three test suites read. Specs in `docs/specs/`, faults of other projects in `docs/upstream/` | | |
| everywhere | What the job `lint` of CI checks, the documents among it | `npm ci`, for the check of the types. `git config core.hooksPath .githooks` runs it before every push | `uvx pre-commit@4.7.0 run --all-files`, before a push. `python3 scripts/check_docs.py` is the documents alone |

## Reviewing a pull request

- A change in behaviour whose diff changes no document: name the document that states the old behaviour.
- A sentence in a document that the code of the same diff contradicts.
- A fact that the diff adds to a second file.
- A finding says what was sent and what came back. One about access or limits is marked as the owner's.
- Before proposing another design, read [Decisions and their costs](cpp/ARCHITECTURE.md#decisions-and-their-costs). A proposal that reverses one says what is new since.

## A change is done when

- its tests pass, and a change in behaviour has a test that was seen to fail without it;
- for `cpp/`, the server was driven by hand as the verify skill shows, and not only tested;
- the documents say what the code now does, in the same commit, and `python3 scripts/check_docs.py` passes;
- a change that a user or an operator would notice has its line in `CHANGELOG.md` under "Unreleased";
- the body of the pull request follows `.github/PULL_REQUEST_TEMPLATE.md`, which GitHub fills in only in the browser;
- what it leaves undone is named under "Not done" in the pull request, with its issue where it has one. An issue is opened when the owner has agreed to it, and the pull request that does the work says `Closes #N`.

A rule of access (`--allow`, what SQL may reach, who can fetch a handle) and a limit on memory, size or time are for the owner to decide. Say so in the pull request, and leave the thread open for them.

Where each of these records goes is in [CONTRIBUTING.md](CONTRIBUTING.md#where-the-record-of-a-change-goes).

## Before a review, and after one

- Before asking for a review, or calling a pull request ready, read all of its diff against `main` as somebody who wants to find what is wrong with it: the edges of every input, every way out through an error, what runs side by side, and what one fix does to another. What that finds is fixed first, each with a test that was seen to fail.
- When a review comes back with several findings, sort them by their cause before anything is edited. Findings of one cause are one change. Where the cause is the design, propose another design and do not patch finding by finding.
- **What blocks a merge:** the server ends, a result is wrong and nothing says so, data is lost, a security problem, a regression against `main`. These are fixed in the pull request. Every other finding is named under "Not done" in its description, and is an issue once the owner agrees to it.
- Independent review has an end. It ends with the round that finds nothing above that bar, and with the fourth round at the latest unless the owner asks for another. One round compares with the server of `main` on the same inputs: that is what finds regressions.
- The owner merges, or says who does. A pull request that meets the bar is reported as ready, with its last commit, what CI said of that commit and which reviewers read it, and then it waits. [The pr-ready skill](.claude/skills/pr-ready/SKILL.md) goes through this in order.

## Which document says what

| When this changes | it is said here |
|---|---|
| A tool, an argument, a description | `cpp/README.md`, "Tools". Then write `cpp/TOOLS.md` again: `python3 cpp/tests/tools_reference.py cpp/TOOLS.md` |
| The page that a host shows beside a result (`cpp/ui/`), who is told of it, what an answer carries for it | `cpp/README.md`, "A result as a table in the chat", and `SECURITY.md` if what a page can reach changed |
| An option of the server | Its usage text. "Options" in `cpp/README.md` is what `--help` prints: paste it again. `cpp/tests/test_docs.py` compares both with the server |
| The envelope, a transport, a lease, what a reader checks, a term of a result | `docs/data-plane.md` and `docs/schemas/transport-envelope.schema.json` |
| What `mcp_arrow` or `src/arrow/` exports | `python/README.md`, `README.md` |
| A version that is needed (Arrow, pyarrow, Python, Node, MCP) | `README.md`, `cpp/README.md`, `python/README.md` |
| What CI runs and what it requires | `.github/workflows/build.yml`, whose comments say why each step is there, and `cpp/README.md`, "Tested", for the server. In all three packages CI takes a skipped test for a failure, and it asks for a share of the lines of the server and of the Python package to be run. How to read a run is in the verify skill |
| How the server works inside, a decision and what it costs | `cpp/ARCHITECTURE.md` |
| What an operator has to know before a model uses the server | `cpp/README.md`, "Before you give it to a model", and `SECURITY.md` if what the server withstands changed |
| Work that takes more than one pull request, or a decision of the owner | A spec: `docs/specs/README.md` says how |
| A fault of another project that the code works around | `docs/upstream/` |
| Anything that the top of `README.md` says in short | also `src/ui/Landing.tsx`, which is the page at josaum.github.io/mcp-arrow |

## Writing code

- The code keeps the line breaks of its authors. Do not run `ruff format`, Black or Prettier, and do not wrap again the lines that you did not change. C++ is formatted by the hooks, which leave line breaks alone.
- A pytest fixture that is imported from another test file needs `# noqa: F401` on the import and `# noqa: F811` on each test that takes it. A reason goes after ` - `, as in `# noqa: F401 - a fixture`: after a second colon Ruff ignores the whole comment.

## Writing documents

- A fact has one home. Other files link to it.
- `README.md` and the landing page say less than the documents of the packages, and never more. Where they differ, the document of the package is right.
- A number that the code or CI decides (a default, a limit, a count, a version) is written in digits, so that the check can read it, or it is left out. Do not count tests.
- A number that is measured anew says where and when: the machine, and the commit or the date.
- What a later session needs is in the repository or in an issue. Nothing in the repository cites a file outside it.
- Do not move or rename `README.md`, `cpp/README.md`, `cpp/ARCHITECTURE.md`, `python/README.md`, `docs/data-plane.md` or `docs/schemas/transport-envelope.schema.json`. The site links to them, and answers of the server name them.
- Plain words and short sentences, one paragraph to a line, as in the rest. Nothing that a test or a measurement does not back.
- Keep this file short. A command belongs in the README of its package or in the verify skill, and this file links to it.

## A session of an agent

- What a session starts in the background (a build, a server, a database for the tests, another agent) it stops when the work that needed it is done, by the id that it was started with. It stops nothing that it did not start. Nothing waits in a loop for what announces itself.
- Before a session says that it is done, it lists what is still running and why, and what is open: pull requests that are not merged, findings that have no issue, what it was asked for and did not do.
- A subagent works in a worktree, on a branch `work/<topic>` that is never pushed. `.claude/worktrees/` is not part of the repository.
