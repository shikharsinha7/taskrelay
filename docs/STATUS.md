# STATUS  (updated at every step)

Project: TaskRelay   Step: P2 (scaffold)   Last updated: 2026-12-22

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
| P3 | `feat(db): add jobs, queues and attempts schema with lease, dedupe and status constraints` | next |
| P4 | `test(db): schema and statement tests for claim, fencing, retry and reaping` | |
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

## This step

Done:      Scaffold, on the versions LedgerCore ended up on: Java 25, Spring Boot 4.2.0, Maven 3.9.16 through the
           wrapper, postgres:16.16. Two modules: `taskrelay-core` (no Spring, and the build enforces it) and
           `taskrelay-app`. `TestDatabase` starts one PostgreSQL container per module's test run and gives each test
           class a database of its own; the app's tests use it through the core's test-jar. Dockerfile, Compose with
           PostgreSQL and the API, CI (tests, then image build).
           Compose runs one app container for now, the API. The plan's worker containers arrive with the worker.
           Flyway logs "No migrations found" until P3 adds V1.
Next:      P3, the V1 migration.
Blocked:   Nothing.
Not run yet: CI on GitHub; `./mvnw verify` and `docker compose up` on my laptop (checkpoint after P2).
Cut/deferred (and why): The Stretch tier is out of scope for v1.0 (`LISTEN/NOTIFY`, batch enqueue, weighted queues,
           concurrency limits per type, LedgerCore's webhooks on TaskRelay).
