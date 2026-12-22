# STATUS  (updated at every step)

Project: TaskRelay   Step: P3 (the V1 migration)   Last updated: 2026-12-22

## Checkpoint gates

- [x] Design doc: schema, invariants, failure list (`docs/design.md`)
- [ ] Schema and statement tests green on CI
- [ ] Core path implemented (code written with Claude; reviewed and committed by me)
- [ ] Invariant queries green on CI, and each one seen failing on planted damage
- [ ] Mutation checks: 0 of 11 mutants behave as predicted
- [ ] Chaos run with real `SIGKILL`s clean on my laptop (100,000 jobs)
- [ ] Benchmark table filled with my own laptop runs (date, config)
- [ ] README + diagram + failure table + DECISIONS.md + SCALING.md
- [ ] 60-second demo clip
- [ ] I can answer every question in the interview kit without notes

## Steps (plan section 3.17)

| Step | Commit message | State |
|---|---|---|
| P1 | `docs: add TaskRelay design doc (schema, invariants, failure list)` | done |
| P2 | `chore: scaffold two-module build with Flyway, Testcontainers and CI` | done |
| P3 | `feat(db): add jobs, queues and attempts schema with lease, dedupe and status constraints` | done |
| P4 | `test(db): schema and statement tests for claim, fencing, retry and reaping` | next |
| P5 | `docs: add invariants and failure-mode tables` | |
| W1 | enqueue, claim, exclusive claims | |
| W2 | slot pool and poller, heartbeat, fenced completion, retry, reaper | |
| W3 | zombie, graceful shutdown, dead-letter replay, invariant queries | |
| W4 | chaos, mutants, API, the Compose `SIGKILL` run; tag `v0.1-core` | |
| W5 | priorities, pause, cancel, serialization keys | |
| W6 | cron schedules, missed runs, daylight saving | |
| W7 | metrics and dashboard, `max_runtime`, retention | |
| W8 | benchmarks, bloat experiment, README and docs; tag `v1.0` | |

## Checks run

| Date | Where | What | Result |
|---|---|---|---|
| 2026-12-22 | Build sandbox | The plan's schema on PostgreSQL 16.16: deleting 2,000 finished jobs with 100,000 rows in `schedule_runs` | 8.9 s, almost all of it in the foreign key from `schedule_runs.job_id`, which had no index; 13 ms with one. The index goes into V1 |
| 2026-12-22 | Build sandbox | The claim's query with 100,000 delayed jobs at a higher priority than the ready ones | 496 index buffers and 4.2 ms; with the same priority, 5 buffers and 0.08 ms. Recorded as an open question in design.md |
| 2026-12-22 | Build sandbox | `now()` one second into a transaction | still the transaction's start time, so `complete` will use `clock_timestamp()` for `finished_at` |
| 2026-12-22 | Build sandbox | P2: `./mvnw verify` in a clean folder with an empty Maven cache | 5 tests green (2 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | P2: a Spring dependency added to `taskrelay-core` in a copy | the build fails: "taskrelay-core must not depend on Spring" |
| 2026-12-22 | Build sandbox | P2: image build, then `docker compose up` | both containers healthy, `/actuator/health` UP; with PostgreSQL stopped the API's healthcheck fails, as it should |
| 2026-12-22 | GitHub Actions | CI run #1 (P2 commit) | green, 1 min 32 s |
| 2026-12-22 | My laptop (WSL2, Ubuntu 24.04, JDK 25.0.5.1, Docker 29.6.2) | `./mvnw verify` on P2 | 5 tests green, 16.5 s |
| 2026-12-22 | My laptop | `docker compose up --build -d --wait` on P2 | both containers healthy, `/actuator/health` UP |
| 2026-12-22 | GitHub | P1 and P2 pushed; `main` compared with the P2 snapshot | identical |
| 2026-12-22 | Build sandbox | The plan's `retry_delay` with 1,100 attempts, and the plan's reaper statement with one such job among the expired ones | `22003 value out of range: overflow`; the statement fails, and the other expired job stays stuck too. V1 caps the exponent |
| 2026-12-22 | Build sandbox | The dead-letter list among 1,000,000 finished jobs | 14,781 buffers and 70 ms without an index on dead jobs; 2 buffers and 0.05 ms with one. Counting jobs by status for the metrics had the same problem (86 ms) |
| 2026-12-22 | Build sandbox | P3: `./mvnw verify` in a clean folder with an empty Maven cache | 9 tests green (6 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | P3: the P3 image started on a database volume left behind by P2 | V1 applied, six tables; the API healthy |

## This step

Done:      V1: six tables, ten indexes (besides primary keys and UNIQUE constraints), `retry_delay()` and the status
           trigger. It's the plan's schema with four changes, listed in design.md section 3. `MigrationTest` checks that
           it applies and that every table, index and trigger is there. From here on V1 is never edited; changes go
           into a new migration.
           The demo migration (V2, in the app) comes with the demo handlers in week 2.
           CI no longer cancels a commit's build on `main` when the next commit is pushed.
Next:      P4, the statements and one test per rule and per statement.
Blocked:   Nothing.
Not run yet: CI for this commit.
Cut/deferred (and why): The Stretch tier is out of scope for v1.0 (`LISTEN/NOTIFY`, batch enqueue, weighted queues,
           concurrency limits per type, LedgerCore's webhooks on TaskRelay).
