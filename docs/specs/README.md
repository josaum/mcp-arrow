# Specs

A spec says what is to be built and how it will be known to be done, before the work starts. One is written for work that takes more than one pull request, or that needs the owner to decide something before it can start. Anything smaller is described in its pull request: the body says what changes and how it was checked, and the merge closes it.

A spec does not describe the server. What the server does is in [cpp/README.md](../../cpp/README.md), why it is built the way it is in [cpp/ARCHITECTURE.md](../../cpp/ARCHITECTURE.md), and the wire format of handles in [data-plane.md](../data-plane.md). Once a spec is implemented it is closed, and those documents carry the truth from then on.

## Files

One file for each piece of work, named for its subject. A new one starts from [TEMPLATE.md](TEMPLATE.md).

[memory-limits.md](memory-limits.md) is older than this directory. It was written in a session's scratch directory, and was checked in after its work had been merged, so its history has no draft.

[live-table.md](live-table.md) is the first that was written here before its work: a result as a table that a person can page through, sort and filter in the chat.

## Status

The line under the title says the status, in one of five words.

| Status | Meaning | Who sets it |
|---|---|---|
| Draft | Being written. Questions for the owner are open. | The author, in the pull request that adds the file |
| Accepted | The owner has answered the questions, and the work may start. | The pull request that writes the owner's answers into the spec. Nobody answers for the owner |
| Implemented | Every box is ticked, and "Outcome" says what was measured, what differs from the goals and what is left over. | The pull request that ticks the last box |
| Withdrawn | It will not be built. A sentence under the status line says why. | A pull request, on the owner's word |
| Superseded | Another spec replaces it. A sentence under the status line links to that one. | The pull request that adds the other spec |

## Rules that keep a spec true

- The state of a requirement is its boxes, and nothing else says it: no "in progress" beside a heading. The pull request that meets one ticks its box and adds its own number to "Pull requests".
- Write the number of a pull request and never its state ("open", "on a branch", "not on `main` yet"). GitHub says that, and says it correctly tomorrow as well.
- A measured figure names the commit that it was measured at and the command that gives it. So does a count that will move, such as the number of tests.
- A decision of the owner is written into the spec, under the question that it answers, and is marked as the owner's. What it costs in the design goes into [cpp/ARCHITECTURE.md](../../cpp/ARCHITECTURE.md#decisions-and-their-costs) with the work.
- An implemented spec has no box that is not ticked. What was not done is named under "Outcome", and is a box no longer.
- An implemented spec is not edited again, but to keep its links alive and to name the issues of what it left over. Work that is left over gets an issue that names the spec, once the owner has agreed to it, or a spec of its own. Look under "Left over" for the issue before opening one.
