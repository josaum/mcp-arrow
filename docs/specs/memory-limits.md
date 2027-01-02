# Spec: memory limits that hold

**Component:** Arrow MCP server (`cpp/`) · **Status:** implemented but for R8 and R10; PR #9 open · **First draft:** 2027-01-01 · **This revision:** 2027-01-01

## Where this stands

Everything below is in pull request #9, which is open and not merged.

| Requirement | State |
|---|---|
| R1 Measure | **Done.** `cpp/tests/memory_profile.py`. |
| R2 Single ceiling option | **Done and enforced.** With limits of 530 MB (798 MB with what is set aside), twenty scenarios took 750 MB at most in several runs. |
| R3 Count everything a handle keeps | **Done.** Rows of databases are moved into the pool; shared memory, CSV batches and dictionaries are charged. |
| R4 Concurrent calls share the budget | **Done.** What does not fit is refused. Of ten large DuckDB calls on 530 MB, about seven are. |
| R5 Give memory back | **Done.** 75 to 115 MB some seconds after 500 MB were released, against 41 MB idle. Not within 15% of idle, which the first draft asked for and which cannot be reached with drivers loaded. |
| R6 Bound in-process engines | **Done.** DuckDB has a share and no directory for temporary files; SQLite has 64 MB. SQL cannot change either. |
| R7 CI gate | **Done.** It fails with a ceiling that is too low. Whether it holds on GitHub's machines shows with the first run of #9. |
| R9 Fetches in progress | **Done.** They keep counting. A client that is quiet for a lease loses the rest. |
| R8 Default from the container, R10 Observable | Not started. |

**Still outside the budget:** one batch for each call before the server has it; the memory of Go drivers under load, which is not measured; a DuckDB whose profile names a `memory_limit` of its own. **Not tested:** a real container limit, and a one-hour soak.

**Throughput:** at least 90% in each kind of call in steady use. The system allocator and the copies cost up to 10% for DuckDB, CSV and shared memory. Full servers had stopped reading ahead once shared memory counted (70%); that is fixed.

The sections below are the specification as it was before this work, with its figures. Where they differ, this table holds.

## Problem statement

An operator gives the server two memory options, `--max-result-bytes` and `--max-held-bytes`, and reasonably expects the process to stay near their sum. It does not. With limits of 100 MB and 430 MB (530 MB together), the process was measured at up to 1.1 GB with one client and 1.6 to 1.8 GB with ten calls at once: about two to three and a half times the configured sum.

The people affected are operators who run the server in a container or beside other services. They must either over-provision by a factor they have to guess, or risk the kernel killing the process. A kill drops every handle every client holds, with no error message a model can act on.

The README states the overshoot, which is honest but not a fix.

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

**R1. Measure where the memory goes.** *Done.*
- [x] The script runs in under two minutes and is checked in (82 to 87 seconds; on a local branch).
- [ ] Its output attributes at least 90% of peak memory to a named category. **Met only in part:** directly for most database-result scenarios (92 to 100%), but not for ten DuckDB calls at once (71 to 99% across runs) or DuckDB results over shared memory (72 to 95%), where the rest is inferred to be freed memory the C allocator keeps. For file scans and the DuckDB sort the remainder was attributed by controlled comparison (changing the allocator, setting DuckDB's limit), because neither Arrow's allocator nor DuckDB exposes its own counters.
- [x] The results decide the order of the rest; this revision is that update.

**R5. Memory that is freed goes back, and the allocator does not hold more than is in use.** *In progress. Widened.*

The first draft covered only memory after release. The measurement shows the allocator is the largest item in every file scenario at the peak as well, so the allocator choice belongs here.

- [ ] After handles are released or expire, the server returns unused memory to the operating system, from a thread on which the release call takes effect, and trims the C allocator for driver memory.
- [ ] Given a server that held its maximum and released everything, then within 10 seconds resident memory is within **an absolute allowance of its idle value with the same drivers loaded**. The first draft's "within 15% of idle" is unreachable: idle is 41 MB and the measured floor after release was 51 to 66 MB for SQLite, about 100 to 110 MB with DuckDB loaded, and 206 to 219 MB for file scans under the default allocator. The allowance is to be set from what R5's implementation reaches, and stated.
- [x] **Allocator: decided by the owner, done on the integration branch.** Seven workloads ran at 94% or more of their speed (goal 4 asks for 90%). File scans with one client peak at 1.1 to 1.3 times the limits (Parquet was 2.1); ten Parquet scans at once at 1.5 (was 2.3). DuckDB, and results over shared memory with ten calls, are as before: that is R6, R3 and R4. What was decided: Use the system allocator with trimming instead of Arrow's bundled one, provided throughput stays within goal 4. It gave the lowest peaks (about 1.1 to 1.3 times the limits for one-client scans, down from 2.1) and the lowest floor. The alternative is to keep Arrow's allocator with huge pages turned off, which helps less.

**R6. In-process engines stay inside the budget.** *In progress.*
- [ ] DuckDB connections are opened with a memory limit taken from the budget.
- [ ] **No spilling: decided by the owner.** DuckDB is also told not to use a temporary directory, so a query that needs more than its limit fails with DuckDB's own out-of-memory error instead of writing query data to disk. Run once by hand: the query failed and the process survived.
- [ ] Given a DuckDB query that sorts more than the budget, then DuckDB reports its own out-of-memory error, which the server passes on, and the process survives and answers the next call.
- [ ] SQLite: no engine-side memory worth bounding was seen for in-memory databases. A file database with a page cache is to be checked before this is closed.

**R3. Everything a handle keeps is counted and refusable.**
- [ ] Database results count against the same budget as pooled memory, by what the driver really allocated. Measured: DuckDB results cost 1.38 times their counted bytes, SQLite 1.04 to 1.10 times.
- [ ] Given a database result that would cross the budget, then the query is cut or refused as a file scan is today, with the same wording.
- [ ] Shared-memory copies count against the budget; while one is made, the table and the copy together stay inside it, or the table is released batch by batch as it is copied.
- [ ] CSV scan results are brought inside the budget.
- [ ] The marking of cut results as pooled is checked and corrected if it is wrong.

**R4. Concurrent calls share the budget.**
- [ ] Given ten concurrent calls that each want the largest result, then peak memory stays under the ceiling and the calls that do not fit are refused with a message saying so; they do not wait (decided by the owner). Measured today: eight results in flight are 0.8 to 1.25 GB of driver memory and up to 0.8 GB of shared memory.

**R9. Fetches in progress are inside the budget.** *Raised from P1.* After R3 this is the largest hole a single slow client can open: about 550 MB beyond the limits for database results.
- [ ] A table being fetched is counted; when memory is needed, the rule is stated (today: a client that has taken nothing for a lease loses the rest).

**R2. A single ceiling.** *Option done; enforcement depends on R3 to R6.*
- [x] Given limits whose sum plus the fixed overhead exceeds the ceiling, the server exits with status 2 and a message naming the numbers.
- [x] Given only `--memory-limit`, the two older limits are derived from it (four parts held to one part result) and printed at start.
- [x] Given none of the three, the limits are those of 8 GiB in all: 6.2 GiB held and 1.55 GiB for one result (decided by the owner; `main` has 4 GiB and 1 GiB).
- Decisions approved by the owner: 256 MiB set aside for the process itself (provisional; the measured figure with three drivers loaded is 118 MB, and the Go drivers under load are unmeasured); a smallest ceiling of about 352 MB when given alone; when the ceiling is given with one of the older limits, the other gets what is left and not its default.
- [ ] The README's "two to three times the sum" sentence is replaced once R3 to R6 make the ceiling hold.

**R7. The guarantee is a CI check.**
- [ ] The scenario matrix of R1 runs in CI with a fixed ceiling and fails when any scenario exceeds it.
- [ ] **The measure is not resident memory alone:** it adds the shared memory the server owns, or reads the container's own accounting.
- [ ] The job is verified to fail by running it once against a ceiling known to be too low.

### P1: nice to have

**R8. Default from the container.** With no memory option given, the ceiling is taken from the cgroup's limit where one is set (minus a margin), and the start-up line says so.

**R10. Observable.** A resource or tool result reports current use by category. The measuring hook added for R1 (inactive unless an environment variable is set) is a starting point.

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

Today's baseline for the first row, from the measurement: 2.1 for one client scanning files, 2.7 for a DuckDB sort, 3.3 for ten calls with shared memory.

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

**Engineering, still open**

- **Copy database results into the pool, or count them where they are?** The measurement adds a constraint: counting must use what the driver really allocated, which is more than the bytes counted today.
- **Does the release call work from the server's own reaper thread?** It did nothing from a thread that had never allocated.
- **Is the "cut results marked as pooled" reading correct, and does it have the consequence described?**
- **Huge pages:** is the effect partly-used huge pages or suppressed purging? It was measured, not explained.

## Timeline considerations

No hard deadline is known. Revised phasing, each phase shippable on its own:

1. **Measure** (R1). Done.
2. **Give back and bound the engines** (R5, R6). In progress. These are the two largest items and the cheapest to fix, and they change the baseline everything else is measured against.
3. **Count everything** (R3, R4, R9). The bulk of the work and the part with throughput risk.
4. **One ceiling, enforced in CI** (R2 enforcement, R7). The option already exists; this phase makes it true and replaces the README's caveat.
5. **Defaults and visibility** (R8, R10).

Dependency: R6 relies on DuckDB honouring its memory limit for all operators the server uses. The pinned 2.0.1 driver honoured it for one sort; other operators were not tried.
