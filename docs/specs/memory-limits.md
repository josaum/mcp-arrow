# Spec: memory limits that hold

**Status:** Implemented · **Component:** `cpp/` · **Opened:** 2027-01-01 · **Pull requests:** #9, #10, #31

## Outcome

The process stays within one limit that the operator sets, and CI fails when it does not. #9 and #10 met R1 to R7 and R9. R8 and R10 are not started.

**Measured.** The step "The memory of the process stays below its limit" in `.github/workflows/build.yml` runs `python cpp/tests/memory_profile.py --allocator system --ceiling 798435456` for every pull request and for each commit of `main`. That is every scenario of the script (27 of them at `91f5b38`) with limits of 530 MB, and so with a ceiling of 798 MB: the limits, and the 256 MiB that are set aside for the process. In several runs the most that any of them took was 755 MB, which is 0.95 of the ceiling. [cpp/ARCHITECTURE.md](../../cpp/ARCHITECTURE.md#memory-one-budget) has the figures before and after this work, and is where they are kept.

| Requirement | Outcome |
|---|---|
| R1 Measure | Done: `cpp/tests/memory_profile.py`. Naming 90% of the peak was met in part, and left so. |
| R2 One ceiling | Done: `--memory-limit`. Without a memory option the limits are those of 8 GiB in all. |
| R3 Count all that a handle keeps | Done. Rows of databases are copied into the pool, and every buffer counts by the pool that it came from. A result that the budget has no room for is refused, and is not cut for it any more. |
| R4 Calls at one time share the budget | Done. What does not fit is refused, and does not wait. Of ten DuckDB results of 100 MB at once on 530 MB, about seven are refused (#9). |
| R5 Give memory back | Done. Four fifths of what handles took is back within 10 seconds (`test_memory_of_handles_that_are_gone_goes_back` in `cpp/tests/test_limits.py`). Until #31 that held in most runs and not in all: see below. No allowance in bytes was set. |
| R6 Bound the engines in the process | Done. DuckDB has a share of the budget and no directory for temporary files. All connections of SQLite together have 64 MB. |
| R7 A check in CI | Done: the step above. It counts sealed shared memory as well as resident memory. |
| R9 Fetches in progress | Done. They count, and are the last to go. A client that takes nothing for as long as a lease lasts loses the rest when the memory is needed, with Flight's `UNAVAILABLE`. |
| R8 Default from the container | Not started. |
| R10 Observable | Not started. |

### Differs from the goals

- **Goal 2** is met with one reservation. The process survives, and the refusal names the limit. Handles do not all survive: the oldest that nobody is fetching go first, to make room.
- **R5 held in most runs, and not in all, until #31.** The server let glibc keep 32 MiB free at the end of each of its heaps, of which there are eight at most (`M_TRIM_THRESHOLD` and `M_ARENA_MAX`, set where the program starts), and `malloc_trim` gives back the free pages inside a heap but not its end, other than the first heap's. So what stayed after everything was released differed from run to run: 11 to 139 MB above idle in about fifty runs of the test's steps at `ccbf0d7`, where the test allows 88. It failed in one of the two runs of CI for #22, and in two of those fifty. Since #31 a heap keeps 4 MiB. What stays now is in [cpp/README.md](../../cpp/README.md#before-you-give-it-to-a-model).
- **Goal 4, speed,** was timed by hand for #9. Its description says that a server in steady use was within about 10% of what it was in each kind of call that was timed, and that DuckDB was at 88 to 97% from run to run. No test or script of the repository measures the speed of the server.
- **Goal 5, existing configurations keep working,** was given up where the limit needed it. A question that runs out of memory is an error, and no longer answers with its first rows. SQL that sets `memory_limit`, `max_memory` or `temp_directory` is refused. A DuckDB profile with `lock_configuration` has to name `memory_limit` and `temp_directory` itself (#9). A large CSV file needs a `--max-held-bytes` of 10 MB or more (#10).
- **Of the five success metrics, CI measures the first.** Its stretch, 0.9 of the ceiling, was not reached. The second was not measured: nothing runs the server under a container's limit, or for an hour. The third has no figure, because no allowance was set. The fourth was timed by hand, as said above. The fifth was not counted.
- **Two user stories are open.** A handle that was dropped for memory answers "Unknown or expired Arrow handle" and does not say why, and no answer names the handles that it pushed out. The line on stderr about the limits is printed only with `--memory-limit`.
- **More is outside the budget** than the three things that this spec named. The list is in [cpp/README.md](../../cpp/README.md#before-you-give-it-to-a-model).

### Left over

- R8, the default from the container's limit (#23).
- R10, a report of the memory in use by category. The measuring hook of R1, `ARROW_MCP_MEMORY_TRACE`, is all there is (#24).
- Why a handle is gone, when it was dropped for memory (#25).
- The line at start about the limits, also without `--memory-limit` (#26).
- The gate under a container's limit, and a run of an hour (#27).
- A measure of speed that can be run again (#28).
- The memory of drivers written in Go under load, and with it the 256 MiB that are set aside, which `cpp/README.md` calls provisional (#29).
- What the heaps of glibc keep at their ends after a release, which is why R5 did not hold in every run (#31).
- What is under "P2: future considerations".

The sections below are the spec as it was written before and during the work, with the figures of that time. Their boxes are ticked by what was merged, and a sentence that spoke of the state of the work now says what became of it. The file as it was last written during the work is its first version in the history: `git log --follow docs/specs/memory-limits.md`.

## Problem statement

An operator gives the server two memory options, `--max-result-bytes` and `--max-held-bytes`, and reasonably expects the process to stay near their sum. It does not. With limits of 100 MB and 430 MB (530 MB together), the process was measured at up to 1.1 GB with one client and 1.6 to 1.8 GB with ten calls at once: about two to three and a half times the configured sum.

The people affected are operators who run the server in a container or beside other services. They must either over-provision by a factor they have to guess, or risk the kernel killing the process. A kill drops every handle every client holds, with no error message a model can act on.

When this was written the README stated the overshoot, which was honest but not a fix.

## What the measurement found

Limits 100 MB + 430 MB = 530 MB. Peaks are resident memory.

| Cause | Peak seen | What shows it |
|---|---|---|
| **DuckDB's own working memory** | 1.4 GB for a 20M-row sort; grows with the query | With DuckDB's limit at 300 MB the same query peaks at 556 MB |
| **Arrow's allocator** (huge pages, and freed memory it keeps) | 1.1 GB for one client scanning files | 650 MB with huge pages off; about 600 MB with the system allocator |
| **Database results in flight under concurrency** | 1.2 GB with ten DuckDB calls | None of a database result is in the server's pool |
| **Shared-memory copies** | 1.6 to 1.8 GB with ten calls | 700 to 800 MB of shared memory exists at once |
| **Tables being fetched** (database results) | 1.25 GB | File scans in the same situation stay inside the pool |

Against the first draft's list:

- **Confirmed:** database results are outside the pool; shared-memory copies are outside it and coexist with the table; freed memory is kept; in-process engines have memory of their own.
- **Larger than expected:** DuckDB's working memory is the biggest single item, and the first draft did not rank it.
- **Not anticipated:**
  - Transparent huge pages in Arrow's bundled allocator account for about 450 to 480 MB in file scans. This depends on the machine's setting.
  - Freed memory is not only a problem after release: at the peak itself, 40 to 60% of resident memory in file scans is memory nobody counts as in use.
  - Arrow's call to release unused memory did nothing when made from a thread that had never allocated from the pool. Database-result memory is returned only by trimming the C allocator.
  - CSV scan results are allocated outside the server's pool as well.
  - Resident memory understates shared memory the server owns by up to 380 MB, so a gate that reads only resident memory would pass when it should not.
- **Possible bug, read from the code and not demonstrated:** results that were cut at a limit are marked as being in the pool when nothing of them is. If so, evicting them to make room frees nothing.

**Fixed overhead:** 41 MB idle; the first small query adds about 3 MB for SQLite, 50 MB for DuckDB and 24 MB for Flight SQL, so 118 MB with all three loaded. Behaviour of the Go drivers under load was not measured.

**Not measured:** PostgreSQL, MySQL, SQL Server and Databricks drivers; large results through Flight SQL; S3 and Azure scans; SQLite on a file with a page cache; more than ten calls; a real container limit; machines with huge pages always on or off.

## Goals

1. **One number an operator can trust.** Peak memory stays at or under a single configured ceiling in every tested scenario.
2. **Refusal instead of death.** When a call would cross the ceiling, it fails with a message that names the limit; the process and other clients' handles survive.
3. **The guarantee is tested.** CI fails if any scenario in a fixed matrix exceeds the ceiling.
4. **No large cost for staying inside it.** Throughput on the existing suite's large scans and fetches drops by no more than 10%.
5. **Existing configurations keep working.** Current flags keep their meaning. The default without any flag changes, to 8 GiB in all.

## Non-goals

- **Limiting what clients use.** Pages a client has mapped from shared memory are the client's.
- **Bounding database servers.** PostgreSQL or MySQL memory on another host is out of scope; only in-process engines are ours.
- **Spilling to disk.** This now has a concrete consequence: DuckDB spills to a temporary directory when it reaches its memory limit unless told not to. See the decision under R6.
- **Per-client quotas.** This spec is about the total.
- **Lowering memory use as such.** Reductions are welcome only where they serve the bound.

## User stories

**Operator**

- As an operator running the server in a container, I want to set one memory ceiling so that I can set the container's limit from it without guessing a factor.
- As an operator, I want the server to read the container's own limit when I set nothing, so that the default is safe where I deploy it.
- As an operator, I want a line on stderr at start that says what ceiling applies and how it is divided, so that I can check my configuration.

**Model or agent using the tools**

- As an agent, I want a call that would not fit to be refused with a message that says how to ask for less (fewer columns, `maxRows`, a filter), so that I can retry rather than lose the session.
- As an agent, I want handles I hold to survive another client's large query, or to be told which were released and why.

**Client developer**

- As a client developer, I want a fetch that is paused for memory to fail with a retryable status, so that my code can distinguish it from a broken server.

## Requirements

Listed in the order the measurement recommends. All are P0 unless marked.

**R1. Measure where the memory goes.**
- [x] The script runs in under two minutes and is checked in: `cpp/tests/memory_profile.py`. All of it takes a minute and a half, and the part that CI runs takes half a minute.
- Its output attributes at least 90% of peak memory to a named category. **Met only in part, and left so:** directly for most database-result scenarios (92 to 100%), but not for ten DuckDB calls at once (71 to 99% across runs) or DuckDB results over shared memory (72 to 95%), where the rest is inferred to be freed memory the C allocator keeps. For file scans and the DuckDB sort the remainder was attributed by controlled comparison (changing the allocator, setting DuckDB's limit), because neither Arrow's allocator nor DuckDB exposes its own counters.
- [x] The results decide the order of the rest; this revision is that update.

**R5. Memory that is freed goes back, and the allocator does not hold more than is in use.** *Widened.*

The first draft covered only memory after release. The measurement shows the allocator is the largest item in every file scenario at the peak as well, so the allocator choice belongs here.

- [x] After handles are released or expire, the server returns unused memory to the operating system, from a thread on which the release call takes effect, and trims the C allocator for driver memory. A thread of its own does both (`Trimmer`, `1f2aa3f`).
- [x] Given a server that held its maximum and released everything, then within 10 seconds at least four fifths of what the handles took is back (`test_memory_of_handles_that_are_gone_goes_back` in `cpp/tests/test_limits.py`). As written, this asked for an absolute allowance of the idle value with the same drivers loaded, to be set from what the work reached and stated. None was set. A server that held 500 MB and released them was back at 75 to 115 MB, against 41 MB idle. The first draft's "within 15% of idle" is unreachable: idle is 41 MB and the measured floor after release was 51 to 66 MB for SQLite, about 100 to 110 MB with DuckDB loaded, and 206 to 219 MB for file scans under the default allocator.
- [x] **Allocator: decided by the owner, done in `eb134e0`.** Seven workloads ran at 94% or more of their speed (goal 4 asks for 90%). File scans with one client peak at 1.1 to 1.3 times the limits (Parquet was 2.1); ten Parquet scans at once at 1.5 (was 2.3). DuckDB, and results over shared memory with ten calls, are as before: that is R6, R3 and R4. What was decided: Use the system allocator with trimming instead of Arrow's bundled one, provided throughput stays within goal 4. It gave the lowest peaks (about 1.1 to 1.3 times the limits for one-client scans, down from 2.1) and the lowest floor. The alternative is to keep Arrow's allocator with huge pages turned off, which helps less.

**R6. In-process engines stay inside the budget.**
- [x] DuckDB connections are opened with a memory limit taken from the budget.
- [x] **No spilling: decided by the owner.** DuckDB is also told not to use a temporary directory, so a query that needs more than its limit fails with DuckDB's own out-of-memory error instead of writing query data to disk. `test_duckdb_has_a_share_of_the_memory_and_no_more` in `cpp/tests/test_limits.py` shows it, and that no directory `.tmp` is left behind.
- [x] Given a DuckDB query that sorts more than the budget, then DuckDB reports its own out-of-memory error, which the server passes on, and the process survives and answers the next call. The same test shows it.
- [x] SQLite: all its connections together have 64 MB, and SQL cannot change that. As written, this said that no memory worth bounding was seen for databases in memory, and left a database in a file with a page cache to be checked. Such a file is not in memory, but for 2 MB for each connection (`test_sqlite_has_a_share_of_the_memory_and_no_more`).

**R3. Everything a handle keeps is counted and refusable.**
- [x] Database results count against the same budget as pooled memory, by what the driver really allocated. Measured: DuckDB results cost 1.38 times their counted bytes, SQLite 1.04 to 1.10 times. They are copied into the pool batch by batch (`TakeOver`), so the count is exact and the driver's memory goes.
- [x] Given a database result that would cross the budget, then the query is refused as a file scan is, with the same wording (`test_a_result_that_ends_for_want_of_memory`). As written, this said "cut or refused". Since #9 a question is not cut for memory: what its first rows are would depend on what else the server holds.
- [x] Shared-memory copies count against the budget; while one is made, the table and the copy together stay inside it, or the table is released batch by batch as it is copied.
- [x] CSV scan results are brought inside the budget. Done in #10, with a loop of the server's own around Arrow's streaming reader.
- [x] The marking of cut results as pooled is gone: a buffer knows its pool, and that is asked (`776c0c9`). So whether the marking was wrong no longer matters.

**R4. Concurrent calls share the budget.**
- [x] Given ten concurrent calls that each want the largest result, then peak memory stays under the ceiling and the calls that do not fit are refused with a message saying so; they do not wait (decided by the owner). Measured before the work: eight results in flight are 0.8 to 1.25 GB of driver memory and up to 0.8 GB of shared memory.

**R9. Fetches in progress are inside the budget.** *Raised from P1.* After R3 this is the largest hole a single slow client can open: about 550 MB beyond the limits for database results.
- [x] A table being fetched is counted; when memory is needed, the rule is stated: a table that is being fetched is the last to go, and a client that has taken nothing for as long as a lease lasts loses the rest, with Flight's `UNAVAILABLE` (`test_a_table_that_is_being_fetched_is_the_last_to_go`, `test_a_client_that_has_stopped_fetching`).

**R2. A single ceiling.**
- [x] Given limits whose sum plus the fixed overhead exceeds the ceiling, the server exits with status 2 and a message naming the numbers.
- [x] Given only `--memory-limit`, the two older limits are derived from it (four parts held to one part result) and printed at start.
- [x] Given none of the three, the limits are those of 8 GiB in all: 6.2 GiB held and 1.55 GiB for one result (decided by the owner; they were 4 GiB and 1 GiB before `eb134e0`).
- Decisions approved by the owner: 256 MiB set aside for the process itself (provisional; the measured figure with three drivers loaded is 118 MB, and the Go drivers under load are unmeasured); a smallest ceiling of about 352 MB when given alone; when the ceiling is given with one of the older limits, the other gets what is left and not its default.
- [x] The README's "two to three times the sum" sentence is replaced: `cpp/README.md` says "The process stays within its limit" since `55f40c8`.

**R7. The guarantee is a CI check.**
- [x] The scenario matrix of R1 runs in CI with a fixed ceiling and fails when any scenario exceeds it.
- [x] **The measure is not resident memory alone:** it adds the shared memory the server owns, or reads the container's own accounting. It is the larger of two: the kernel's peak of resident memory, and resident memory with all sealed shared memory counted, mapped or not.
- [x] The job is verified to fail by running it once against a ceiling known to be too low. It failed. The three scenarios that #10 added also failed on `main` before it.

### P1: nice to have

**R8. Default from the container.** *Not started.* With no memory option given, the ceiling is taken from the cgroup's limit where one is set (minus a margin), and the start-up line says so.

**R10. Observable.** *Not started.* A resource or tool result reports current use by category. The measuring hook added for R1 (inactive unless an environment variable is set) is a starting point.

### P2: future considerations

- Per-client shares of the budget.
- Spilling held tables to disk.
- Back-pressure to the database (smaller fetch sizes) as the budget fills.

The budget should be one object with named reservations, so that per-client shares can later be a partition of it rather than a second mechanism.

## Success metrics

| Metric | Target | Stretch | How measured |
|---|---|---|---|
| Peak memory ÷ ceiling, worst scenario | ≤ 1.0 | ≤ 0.9 | R1 script in CI, counting owned shared memory |
| Process deaths under a container limit equal to the ceiling | 0 in the matrix | 0 in a one-hour soak | CI job in a memory-limited cgroup |
| Resident memory 10 s after releasing everything, minus idle with the same drivers | within the stated allowance | half of it | R1 script |
| Throughput of large scans and fetches vs. today | ≥ 90% | ≥ 100% | Timings of the existing large-result tests |
| Refusals for memory that say how to ask for less | 100% | — | Assertions on the message text |

The baseline for the first row, from the measurement before the work: 2.1 for one client scanning files, 2.7 for a DuckDB sort, 3.3 for ten calls with shared memory.

Lagging: no operator report of an out-of-memory kill with a correctly set ceiling in the first three months after release.

## Open questions

**Answered by R1**

- *What is the attribution?* See "What the measurement found". Allocator behaviour and DuckDB's working memory are the two largest items; neither was ranked in the first draft.
- *What is the fixed overhead?* 41 MB idle, 118 MB with three drivers loaded. Go drivers under load remain unmeasured.

**Decided by the owner**

- **Allocator:** the system allocator with trimming, if throughput stays within goal 4.
- **DuckDB spilling:** forbidden. A query over its limit fails; no query data goes to disk.
- **Default:** 8 GiB in all when no memory option is given. Read here as the whole ceiling, with the 256 MiB for the process inside it. R8 would lower it where a container's limit is smaller; until then, a machine with less than 8 GiB has to be given `--memory-limit`.
- **A call that does not fit now:** refused, not queued.

**Engineering, answered by the work**

- **Copy database results into the pool, or count them where they are?** The measurement adds a constraint: counting must use what the driver really allocated, which is more than the bytes counted today. *Answer:* they are copied, batch by batch (`TakeOver`), which makes the count exact and lets the driver's memory go.
- **Does the release call work from the server's own reaper thread?** It did nothing from a thread that had never allocated. *Answer:* with the system's allocator it does not have to. A thread of its own (`Trimmer`) calls `malloc_trim`. With Arrow's own allocator each thread has to give back its own memory (`1f2aa3f`).
- **Is the "cut results marked as pooled" reading correct, and does it have the consequence described?** *Answer:* it no longer arises. Nothing is marked any more (`776c0c9`).
- **Huge pages:** is the effect partly-used huge pages or suppressed purging? It was measured, not explained. *Answer:* none. It is off the default path, because Arrow's own allocator, which asks for huge pages, is not used. `cpp/tests/memory_profile.py` keeps the comparison, as `no-thp`.

## Timeline considerations

No hard deadline is known. Revised phasing, each phase shippable on its own:

1. **Measure** (R1). Done in #9.
2. **Give back and bound the engines** (R5, R6). Done in #9. These are the two largest items and the cheapest to fix, and they change the baseline everything else is measured against.
3. **Count everything** (R3, R4, R9). Done in #9 and #10. The bulk of the work and the part with throughput risk.
4. **One ceiling, enforced in CI** (R2 enforcement, R7). Done in #9. The option already exists; this phase makes it true and replaces the README's caveat.
5. **Defaults and visibility** (R8, R10). Not started.

Dependency: R6 relies on DuckDB honouring its memory limit for all operators the server uses. The pinned 2.0.1 driver honoured it for one sort; other operators were not tried. Since then the gate runs a sort, ten sorts at once, and ten questions at once that join and group tables behind handles. 2.0.1 is still the driver that CI installs.
