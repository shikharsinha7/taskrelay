# STATUS  (updated at every step)

Project: TaskRelay   Step: W6.2 (the scheduler)   Last updated: 2026-12-25

## Checkpoint gates

- [x] Design doc: schema, invariants, failure list (`docs/design.md`)
- [x] Schema and statement tests (`schema/`, `statements/`) green on CI, run #3
- [x] Core path implemented (code written with Claude; reviewed and committed by me)
- [x] Invariant queries green on CI (runs #13 to #17), and each one seen failing on planted damage
- [x] Mutation checks: 11 of 11 mutants behave as the table in design.md says, after two of its cells were corrected
- [x] Chaos run with real `SIGKILL`s clean on my laptop (100,000 jobs)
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
| P4 | `test(db): schema and statement tests for claim, fencing, retry and reaping` | done |
| P5 | `docs: add invariants and failure-mode tables` | done |
| W1.1 | `feat(queue): enqueue with dedupe_key and enqueue_key` | done |
| W1.2 | `feat(queue): claim with SKIP LOCKED, lease and fencing token` | done |
| W1.3 | `test(queue): exclusive claims across 16 workers, attempt rows equal jobs` | done |
| W2.1 | `feat(worker): slot pool and poller that claims only for free slots` | done |
| W2.2 | `feat(worker): heartbeat with lease-loss interruption and self-fencing` | done |
| W2.3 | `feat(worker): fenced completion for plain and transactional handlers` | done |
| W2.4 | `feat(retry): equal-jitter backoff, dead state and permanent failures` | done |
| W2.5 | `feat(reaper): requeue expired leases and count the crashed attempt` | done |
| W3.0 | `ci: build the image from the Maven files the tests have downloaded` (not in the plan) | done |
| W3.1 | `test(fencing): zombie worker is rejected and its transactional effect rolls back` | done |
| W3.2 | `feat(worker): graceful shutdown releases unfinished jobs without burning attempts` | done |
| W3.3 | `feat(dlq): replay dead jobs with a fresh budget and intact history` | done |
| W3.4 | `test(invariants): verify queries plus corruption tests that prove they can fail` | done |
| W4.1 | `test(chaos): in-process chaos run with transactional, plain and idempotent handlers` | done |
| W4.2 | `test(mutants): token-less complete, fail and heartbeat, forgiving reaper and friends must be caught` | done |
| W4.3 | `feat(api): enqueue, inspect, cancel and replay endpoints with problem+json errors` | done |
| W4.4 | `test(chaos): compose-based SIGKILL run with 100k jobs and poison pills` | done |
| W4.5 | `fix(chaos): never start a dead worker container again, so the hits are counted right` (not in the plan) | done |
| W4.6 | `docs: chaos run on my own laptop` (not in the plan), then the tag `v0.1-core` | done |
| W5.1 | `feat(queue): queue settings, pause and resume` | done |
| W5.2 | `perf(claim): visit one priority after the other, and plan the claim once` (not in the plan) | done |
| W5.3 | `test(keys): five keys, twelve workers, no overlapping executions` | done |
| W5.4 | `fix(keys): a handler that asks right after a freeze is told that its lease is lost` (not in the plan) | done |
| W5.5 | `fix(api): refuse unknown parameters and unread bodies on every endpoint` (not in the plan) | done |
| W6.1 | `ci: run the chaos and mutant tests in a job of their own` (not in the plan) | done |
| W6.2 | `feat(schedule): cron schedules with slot records and missed-run policies` | done |
| W6.3 | `feat(api): create, change, trigger and delete schedules` (not in the plan) | next |
| W6.4 | `test(schedule): three competing schedulers never double-fire a slot` | |
| W6.5 | `test(schedule): DST cases with the observed behaviour written down` | |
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
| 2026-12-22 | Build sandbox | P4: `./mvnw verify` in a clean folder with an empty Maven cache | 144 tests green (141 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | P4: 78 statement mutants (one condition, order, lock or value changed at a time in `statements.sql`), all core tests against each | 75 of 78 caught, the plan's M1 to M11 among them. The 3 survivors were predicted. Dropping `id` from the claim's `ORDER BY`, or the final `ORDER BY`, changes nothing today, because the index already returns that order; `ORDER BY` makes it a guarantee. Dropping `status = 'running'` from `complete` changes nothing, because a job that isn't running has no token to match. A fourth survived the first run: the keyed claim took jobs without a key, and the test claimed only once. It now claims until nothing is left, and the mutant fails it |
| 2026-12-22 | Build sandbox | P4: 44 schema mutants (each CHECK, key, index, foreign key action, status move and part of `retry_delay` removed or weakened in V1) | 44 of 44 caught |
| 2026-12-22 | Build sandbox | P5: every test named in `docs/invariants.md` and `docs/failure-modes.md` looked up in `src/test`, every link in the docs followed, and the ids compared with design.md | 46 tests named, all there; no broken link; 12 invariants and 35 failure modes in both places |
| 2026-12-22 | GitHub Actions | CI runs #2 to #4 (P3 to P5) | green, 1 min 37 s to 2 min |
| 2026-12-22 | GitHub | P3 to P5 pushed; `main` compared with the P5 snapshot | identical |
| 2026-12-22 | Build sandbox | W1.1: `./mvnw verify` in a clean folder with an empty Maven cache | 172 tests green (169 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | W1.1: 23 mutants (the look-ups by key, the comparison of a reused key, the retry after a lost race, the error mapping, the limits in `JobSpec`) | 23 of 23 caught. One survived at first: without `setAutoCommit(true)`, a pool that hands out connections with autocommit off would lose every job. `JobClientTest.aJobEnqueuedOnItsOwnIsCommittedWhateverThePoolsSettings` now covers it |
| 2026-12-22 | Build sandbox | W1.2: `./mvnw verify` in a clean folder with an empty Maven cache | 184 tests green (181 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | W1.2: 37 mutants of the claim (24 in its two statements, 13 in `Claimer`) | 35 of 37 caught, one of them because it never stops looking for keyed jobs and the run times out. The 2 survivors are P4's: `ORDER BY` clauses the index satisfies anyway. Two more survived the first run and showed gaps in the tests: a worker with two queues could take more jobs than it had slots, and one with no free slot still took a connection. Both now have a test. A bug no mutant could show turned up on reading the code again: the queue and the kind of job both changed on every call, so with two queues one of them never had its keyed jobs first. `ClaimerTest.bothKindsOfEveryQueueGetTheirTurn` failed on it, and passes now |
| 2026-12-22 | Build sandbox | W1.2: the claim's plan with 100,000 jobs waiting | 4 index pages to pick 5 jobs, as before the lease moved into the statement |
| 2026-12-22 | Build sandbox | W1.3: `./mvnw verify` in a clean folder with an empty Maven cache | 185 tests green (182 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | W1.3: `ExclusiveClaimTest` on its own, 4 times | green every time, 9 to 12 s: 20,000 jobs, 16 workers, each job claimed once |
| 2026-12-22 | Build sandbox | W1.3: `ExclusiveClaimTest` alone against five broken claims | It fails without the row lock, without the attempt row and without counting the attempt, as it should. It passes with plain `FOR UPDATE` (correct, only slower) and with a token that repeats (each job is claimed once here); `ClaimStatementTest` catches those two |
| 2026-12-22 | GitHub Actions | CI runs #5 to #7 (W1.1 to W1.3) | green, 1 min 36 s to 1 min 59 s |
| 2026-12-22 | GitHub | W1.1 to W1.3 pushed; `main` compared with the W1.3 snapshot | identical |
| 2026-12-22 | Build sandbox | W2.1: `./mvnw verify` in a clean folder with an empty Maven cache | 201 tests green (198 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | W2.1: 26 mutants of the poller, the slots and the loop | 24 of 26 caught, 3 of them because the tests hang. The 2 survivors are two guards for one thing: a slot is given back in a `finally`, after a `catch` that lets nothing through. Without either one alone nothing changes; without both, the test fails |
| 2026-12-22 | Build sandbox | W2.2: a row of `jobs` locked by another session, on PostgreSQL 16.16 | A heartbeat with `NOWAIT` fails at once with `55P03`. With `FOR UPDATE` it also fails while a handler's open transaction has a foreign key to its own job; with `FOR NO KEY UPDATE` it goes through |
| 2026-12-22 | Build sandbox | W2.2: a statement sent into a network that has gone silent, with the default limits | given up after 15.0 s, connection closed |
| 2026-12-22 | Build sandbox | W2.2: `./mvnw verify` in a clean folder with an empty Maven cache | 224 tests green (221 in the core, 3 in the app) |
| 2026-12-22 | Build sandbox | W2.2: 34 mutants (the heartbeat's SQL, the deadline, the interrupt, the two threads, the limits) | 33 of 34 caught. The survivor drops `status = 'running'` from the heartbeat, which changes nothing: only a running job has a token. Five more survived the first run, all because of weak tests: nobody measured whether a locked row makes the heartbeat wait, the clock's overflow was tested on one side only (twice), the two threads of the interrupt test hardly ever met, and one assertion about the claim's send time was too loose |
| 2026-12-22 | Build sandbox | W2.3: a completion in a REPEATABLE READ transaction that began before the job's last heartbeat | `40001 could not serialize access due to concurrent update`, so such a job could never be completed. A handler's transaction refuses to leave READ COMMITTED |
| 2026-12-22 | Build sandbox | W2.3: `./mvnw verify` in a clean folder with an empty Maven cache | 247 tests green (240 in the core, 7 in the app) |
| 2026-12-22 | Build sandbox | W2.3: 33 mutants (the completion and its order, the zombie, the heartbeat list, the transaction guard, starting and closing the worker) | 33 of 33 caught. Two survived at first: nothing checked that a plain job and its attempt end in one transaction, or that heartbeats go on while a closing worker waits for its last job |
| 2026-12-22 | Build sandbox | W2.4: `./mvnw verify` in a clean folder with an empty Maven cache | 255 tests green (248 in the core, 7 in the app) |
| 2026-12-22 | Build sandbox | W2.4: 17 mutants (the retry statement, the attempt's record, permanent failures, a zombie that fails, errors PostgreSQL can't store) | 17 of 17 caught. One survived at first: a handler that catches an `InterruptedException`, sets the flag again and throws and finds the pool empty would keep its failure from being written down if the flag weren't cleared first. The code was right, but no test said so |
| 2026-12-22 | Build sandbox | W2.5: the plan's reaper and claim, with a handler's open transaction that has a foreign key to its job | both step over the job (`FOR UPDATE` collides with the foreign key's lock), so it stays stuck until that transaction ends. With `FOR NO KEY UPDATE` it is taken back and claimed |
| 2026-12-22 | Build sandbox | W2.5: `./mvnw verify` in a clean folder with an empty Maven cache | 264 tests green (254 in the core, 10 in the app) |
| 2026-12-22 | Build sandbox | W2.5: 81 statement mutants, three of them new (`FOR UPDATE` in the claims and the reaper), and 8 mutants of the reaper and its place in the worker | 78 of 81 caught; the 3 survivors are those of step P4. 8 of 8 caught. One survived at first, because the test looked too soon after closing the reaper |
| 2026-12-22 | Build sandbox | W2.5: `docker compose up --build -d --wait` without an image or a volume | PostgreSQL, the API and two workers healthy |
| 2026-12-22 | Build sandbox | W2.5: 30 jobs of 5 s, a lease of 5 s; one worker killed with `SIGKILL` and the other paused for 14 s, both with 5 jobs running | 30 succeeded, 30 effects for 30 different jobs. The history: 5 attempts `lease_expired` (the killed worker), 5 `fenced` (the paused one), 30 `succeeded` |
| 2026-12-22 | Build sandbox | W2.5: 30 jobs of 5 s, a lease of 3 s; PostgreSQL paused for 12 s with 10 jobs running | the workers gave their jobs up 3 s after the last answer; in the end 30 succeeded, 30 effects for 30 different jobs, 1 attempt `fenced` |
| 2026-12-23 | GitHub Actions | CI runs #8 to #12 (W2.1 to W2.5) | green, but #10 (W2.3) and #12 (W2.5) only at the second attempt. In both, the job `docker-build` was red at the first: the image build started without a Maven cache, and Maven Central answered 429 (too many requests) when it downloaded Maven. The tests had passed both times. Step W3.0 removes that download |
| 2026-12-23 | GitHub | W2.1 to W2.5 pushed; `main` compared with the W2.5 snapshot | identical |
| 2026-12-23 | Build sandbox | W3.0: the image built without a cache and without a route to Maven Central, before and after the change | before: fails while downloading Maven, as on CI. After, with the `~/.m2` that `./mvnw verify` had just filled from nothing: builds |
| 2026-12-23 | Build sandbox | W3.0: the same Dockerfile without that `~/.m2`, as on a laptop | the first build downloads everything, the next ones nothing, and a build cache from before this change is still used. Then `docker compose up -d --wait`: PostgreSQL, the API and two workers healthy |
| 2026-12-23 | Build sandbox | W3.1: `./mvnw verify` in a clean folder with an empty Maven cache | 267 tests green (257 in the core, 10 in the app) |
| 2026-12-23 | Build sandbox | W3.1: `ZombieWorkerTest` alone against 14 mutants of the claim, the completion, the reaper and the runner | 13 of 14 caught. The survivor closes attempts without looking at the token, which makes no difference here, because the reaper has closed the zombie's attempt already; `FencingStatementTest` catches it. A completion that ignores the token (M1) is noticed only when the zombie wakes up while the second worker is still busy. Once the job is finished, its status alone turns the zombie away |
| 2026-12-23 | Build sandbox | W3.2: the plan's `release_lease` with two jobs waiting: the first is claimed and released at once | the second one is claimed next. The release set `run_at` to now, so a job that a deploy interrupts would go to the end of the line, every time. Without a delay it keeps its `run_at` now |
| 2026-12-23 | Build sandbox | W3.2: `./mvnw verify` in a clean folder with an empty Maven cache | 283 tests green (272 in the core, 11 in the app) |
| 2026-12-23 | Build sandbox | W3.2: 36 mutants (the interrupt and what it's called, the release, the order and the time limits of closing, the statement) | 36 of 36 caught, one of them because the tests hang. One survived at first: nothing checked that the 20 s include the time the poller needs to stop. `WorkerShutdownTest.theGraceIsCountedFromTheMomentItIsAskedToClose` does |
| 2026-12-23 | Build sandbox | W3.2: `docker stop` on a Compose worker with 5 jobs of 5 s running, 20 in all | stopped after 3.2 s, when its jobs were done, exit code 143; 20 succeeded, 20 effects, 20 attempts |
| 2026-12-23 | Build sandbox | W3.2: the same with a grace of 1 s | stopped after 1.2 s; its 5 jobs were queued again at once with 0 attempts, and the other worker did them. 20 succeeded, 20 effects, 20 attempts |
| 2026-12-23 | Build sandbox | W3.2: the same with the default grace, and 5 handlers that hang in an `INSERT`, because another session has locked the table | stopped after 25.2 s, exit code 143 and not 137, so Docker never had to use `SIGKILL`. The 5 jobs stayed `running` until their leases ended and were then done by the other worker. 10 succeeded, 10 effects; 5 attempts `lease_expired`, 10 `succeeded` |
| 2026-12-23 | Build sandbox | W3.3: the plan's `replay_dead` with a job that was enqueued with 1 attempt in a queue whose default is 20 | after the replay it had 20 attempts. A replay grants the job's own number now |
| 2026-12-23 | Build sandbox | W3.3: the plan's `replay_dead` with a job that had used up 5 attempts, and one more failure after the replay | it had to wait 39.6 s instead of 1 to 2 s, because the backoff counted all six; after 20 attempts it would be 34 to 68 minutes. The backoff counts from the replay now (V3) |
| 2026-12-23 | Build sandbox | W3.3: `./mvnw verify` in a clean folder with an empty Maven cache | 299 tests green (288 in the core, 11 in the app) |
| 2026-12-23 | Build sandbox | W3.3: 25 mutants (the replay, the backoff after it, V3, the look-ups, the retries in `JobClient`) | 25 of 25 caught, one of them because the tests hang. One survived at first: any database error was taken for a taken key, and the caller would never have heard of the real one. `ReplayTest.anyOtherErrorIsPassedOnAtOnce` covers it |
| 2026-12-23 | Build sandbox | W3.3: a job that halts its worker's JVM, three times (`PoisonPillTest`) | `dead` after its three attempts, each `lease_expired` with a worker of its own; replayed with a handler that is fixed, it succeeds |
| 2026-12-23 | Build sandbox | W3.3: the new image on a database volume left by W2.5, with 51 jobs | V3 applied, PostgreSQL, the API and two workers healthy |
| 2026-12-23 | Build sandbox | W3.4: the plan's `v_attempts_consistent` with a job whose two attempts are numbered 0 and 2 | it finds nothing, because the highest number equals the number of attempts. The query looks at every number now |
| 2026-12-23 | Build sandbox | W3.4: one job of every demo handler, then `v_effect_exactly_once` with V2's view `effects` | the plain and the idempotent handler's jobs are reported although nothing is wrong with them: the view shows only the transactional handler's table. V4 covers all three |
| 2026-12-23 | Build sandbox | W3.4: `./mvnw verify` in a clean folder with an empty Maven cache | 334 tests green (322 in the core, 12 in the app) |
| 2026-12-23 | Build sandbox | W3.4: 30 damaged databases (`InvariantChecksTest`) | each of the 12 queries has been seen to fail, and each damage was reported by the right query and no other |
| 2026-12-23 | Build sandbox | W3.4: 51 mutants of the queries (each condition, join and name, and psql's settings) | 51 of 51 caught |
| 2026-12-23 | Build sandbox | W3.4: the statement mutants again after this week's changes, 83 now | 80 of 83 caught. The survivors are the three known ones from P4: two drop part of an `ORDER BY` that the index provides anyway, and one drops a status check that the token covers |
| 2026-12-23 | Build sandbox | W3.4: Compose, 620 jobs of all four kinds; one worker killed with `SIGKILL`, the other stopped with `docker stop` while busy; then `scripts/verify.sql` through psql | 620 succeeded with 620 effects, 5 attempts `lease_expired`; the script printed nothing. After one effect had been doubled and five attempts reopened by hand, it printed those six jobs |
| 2026-12-24 | GitHub Actions | CI runs #13 to #17 (W3.0 to W3.4) | green, all at the first attempt, 334 tests at the end. There is only the job `test` now, and it takes 1 min 58 s to 2 min 56 s |
| 2026-12-24 | GitHub | W3.0 to W3.4 pushed; each commit compared with its snapshot | identical |
| 2026-12-24 | Build sandbox | W4.1: `./mvnw verify` in a clean folder with an empty Maven cache | 337 tests green (325 in the core, 12 in the app) in 3 min 16 s, downloads included |
| 2026-12-24 | Build sandbox | W4.1: `ChaosTest`: 12 workers, 3,000 jobs, a lease of 1 s, once with each kind of handler, one plan for all three | with each kind, 55 workers vanished holding their job, 51 stalled past their lease and 172 attempts failed. All 3,000 jobs were still there and succeeded. The transactional and the idempotent handler left 3,000 effects and no violation; the plain one 3,153 effects, reported by `v_effect_exactly_once` and by no other query |
| 2026-12-24 | Build sandbox | W4.1: `ChaosTest` again and again: 15 times on an idle machine and 4 times with six busy loops on its two cores, after the last change to it | green every time, with not one lease lost that the plan hadn't foreseen |
| 2026-12-24 | Build sandbox | W4.1: the same test with crashes or stalls switched off | red, as it should be: it checks that both really happened |
| 2026-12-24 | Build sandbox | W4.1: the same test against five broken queues | a completion that deletes its job, the same for one job in a hundred, and a claim without the row lock: red. A reaper that steps over one job in ten: the run never ends. A reaper that takes healthy jobs away too: green, because the queue survives that and only wastes work; `ReapStatementTest` catches it |
| 2026-12-24 | Build sandbox | W4.1: about one run in twenty hung, for two reasons | Neither was the queue's fault. First: the script that breaks the code on purpose had killed a test run after a timeout, but not the worker process that `PoisonPillTest` had started. It lived on, kept asking its old port for work, and joined a later run that got the same port. That process ends with its parent now. Second: by chance all twelve workers were frozen at once, each until somebody would take its job, and nobody was left to do that. The run has one more reaper now, as the API's process does. It used to hang in the first try of a shorter run with more stalls; now 102 of those in a row didn't |
| 2026-12-24 | Build sandbox | W4.2: `./mvnw verify` in a clean folder with an empty Maven cache | 369 tests green (357 in the core, 12 in the app) in 3 min 56 s |
| 2026-12-24 | Build sandbox | W4.2: M1 to M11 against every test class of the table, each in a process of its own | every one is caught by a statement test. The zombie test catches M1, M6 and M7, the poison pill M5, M6 and M7, the chaos run M6 and M7. Two cells of the plan's table were wrong. M4 as the plan wrote it is caught by the chaos run too, because its statement also overwrites attempts that are over. And the zombie test catches M1 only if the zombie wakes up while the second worker is still busy |
| 2026-12-24 | Build sandbox | W4.2: does the big chaos run notice M1 and M2? Eight runs against each | M1 in none, M2 in two. So "not caught by chaos" is the honest entry for both: a catch that needs luck doesn't count |
| 2026-12-24 | Build sandbox | W4.2: `MutantsTest` with three planted mistakes: a wrong cell, a mutant that changes nothing, a wrong reason | exactly those three tests are red |
| 2026-12-24 | Build sandbox | W4.2: `MutantsTest` and `SmallChaosTest` again and again | green 6 times on an idle machine and 4 times with six busy loops, 46 to 81 s |
| 2026-12-24 | Build sandbox | W4.3: `./mvnw verify` in a clean folder with an empty Maven cache | 492 tests green (383 in the core, 109 in the app) in 4 min 23 s |
| 2026-12-24 | Build sandbox | W4.3: 48 mutants of the core's new parts (cancel, bulk replay, the look-ups, the limits in `JobSpec`) | 48 of 48 caught, one of them because the replay never ends |
| 2026-12-24 | Build sandbox | W4.3: 46 mutants of the API (token, errors, reading requests, defaults, status codes) | 45 of 46 caught. The survivor changes nothing: it reads a string in another way after a check has made sure that it is one. Six more survived at first and showed gaps in the tests: a scheme such as `Digest` with the right token, the missing `WWW-Authenticate`, the token on paths that aren't under `/v1/jobs`, an empty token compared with an empty one, a pool without a free connection, and the filter by type. A seventh showed that a setting had no effect; it's gone |
| 2026-12-24 | Build sandbox | W4.3: the statement mutants again, 83 now | 80 of 83 caught, two of them because the tests hang. The same three survivors as ever |
| 2026-12-24 | Build sandbox | W4.3: `list_jobs` with 1,000,000 finished jobs | a page, or the dead ones: under 1 ms. 50 queued ones: the whole table is read, 70 to 80 ms. Left as it is, see design.md |
| 2026-12-24 | Build sandbox | W4.3: the requests of the README against `docker compose up`: enqueue, the same again with its key, look, list, cancel, replay, no token | as described. A worker killed with `SIGKILL` while it had 5 of 20 jobs: they show two attempts, `lease_expired` and `succeeded`, and `scripts/verify.sql` prints nothing |
| 2026-12-24 | Build sandbox | W4.4: `./mvnw verify` in a clean folder with an empty Maven cache | 493 tests green (383 in the core, 110 in the app) in 4 min 14 s |
| 2026-12-24 | Build sandbox | W4.4: `scripts/chaos.sh` with its defaults: 100,000 jobs, 4 workers of 5 threads, 20 kills, 5 poison pills | clean, twice. The kills hit 88 and 85 running jobs, the pills ended 14 and 15 more workers, and 145 and 152 attempts ended as `lease_expired`. Each time all 100,000 jobs succeeded with 100,000 effects, the five pills were dead after three attempts, and `verify.sql` printed nothing. 406 s and 314 s on two cores |
| 2026-12-24 | Build sandbox | W4.4: the same script, smaller, with `--handler effect_plain` | red: `v_effect_exactly_once` for 7 jobs, after 3 kills that hit 8 running jobs |
| 2026-12-24 | Build sandbox | W4.4: the same with one job deleted, one job turned `dead`, and the view `effects` dropped just before the checks | red each time, and it names the reason. An error in `verify.sql` counts as one |
| 2026-12-24 | Build sandbox | W4.4: the same with three broken queues: a reaper that leaves attempts open, one that finds nothing, and one that gives up on a job after its first lost worker | red each time. The last one satisfies all twelve queries, because a dead job with a reason is a valid end; only the script's own count notices it |
| 2026-12-24 | Build sandbox | W4.4: 100 jobs that take no time, and 5 kills | red: "no kill hit a running job, so this run proves nothing" |
| 2026-12-24 | GitHub Actions | CI runs #18 to #21 (W4.1 to W4.4) | green, 3 min 54 s to 4 min 52 s |
| 2026-12-24 | GitHub | W4.1 to W4.4 pushed; each commit compared with its snapshot | identical |
| 2026-12-24 | Build sandbox | W4.5: the kill lines of a 100,000-job run added up, against the total in its summary | in three of four such runs, one of them on my laptop, the total was 4 or 5 too high. One worker container had died of a poison pill, and `docker compose up` had started it again before the script could replace it. When it was killed later, the jobs it had lost to the pill were counted as hits of the kill. The verdict never depended on that number |
| 2026-12-24 | Build sandbox | W4.5: a dead container that nobody has removed yet, and then the old and the new command | the old one starts it again, the new one leaves it alone |
| 2026-12-24 | Build sandbox | W4.5: `scripts/chaos.sh` with its defaults, and once with `--handler effect_plain` | three full runs, all clean: 75, 85 and 71 jobs hit, and each time the lines add up to the total. With the plain handler, 5,000 jobs and 4 kills: red, as it has to be, with 28 violations of `v_effect_exactly_once` |
| 2026-12-24 | My laptop (i7-1260P, WSL2, Docker Desktop with 6 CPUs and 7.8 GiB of memory) | W4.4 (`4af0147`): `./mvnw verify` | 493 tests green (383 in the core, 110 in the app) in 3 min 47 s. `ChaosTest` with seed 79972136516: with each kind of handler 66 crashes, 63 stalls and 169 failures among 3,000 jobs, and no lease lost that the plan hadn't foreseen. The transactional and the idempotent handler left 3,000 effects and no violation, the plain one 3,161 effects, reported by `v_effect_exactly_once` |
| 2026-12-24 | My laptop | W4.4: `scripts/chaos.sh --jobs 5000 --kills 4` | clean. 4 kills hit 16 running jobs |
| 2026-12-24 | My laptop | W4.4: `scripts/chaos.sh` with its defaults, seed 846473339: 100,000 jobs, 4 workers of 5 threads, 20 kills, 5 poison pills | clean. All 100,000 jobs succeeded with 100,000 effects, the five pills were dead after three attempts, 142 attempts ended with their worker, and `verify.sql` printed nothing. 243 s, or 412 jobs/s while workers died |
| 2026-12-24 | My laptop | W4.4: how many running jobs the 20 kills of that run hit | 80, added up from the script's line for each kill. Its summary said 85, because of the mistake that W4.5 corrects |
| 2026-12-25 | GitHub Actions | CI runs #22 and #23 (W4.5 and W4.6) | green, 5 min 11 s and 4 min 32 s |
| 2026-12-25 | GitHub Actions | nightly-chaos #1, started by hand on `2eb5f2d` | green, 5 min 8 s. GitHub shows a run's summary only to somebody who is signed in, so its numbers aren't here |
| 2026-12-25 | GitHub | W4.5 and W4.6 pushed; each commit compared with its snapshot. The tag `v0.1-core` | identical; the tag points to `2eb5f2d` (W4.6) |
| 2026-12-25 | Build sandbox | Before W5.1: what the plan wants from week 5, looked up in the code | The claim by priority, `claim_keyed` with its unique index, the handling of lost races and `queues.paused` in both claims came with weeks 1 and 2, and cancel with W4.3. So the plan's three steps are replaced by those in the table above |
| 2026-12-25 | Build sandbox | W5.1: `./mvnw verify` in a clean folder with an empty Maven cache | 551 tests green (422 in the core, 129 in the app) in 4 min 41 s, downloads included |
| 2026-12-25 | Build sandbox | W5.1: 44 mutants of the queue's settings (the three statements, the pause and the order in the claims, `QueueAdmin`, the limits) and 23 of the endpoints | 67 of 67 caught, one of them because its worker waits for ever |
| 2026-12-25 | Build sandbox | W5.1: twelve workers with one slot each and 600 jobs of 21 priorities, seven times | 21 to 49 of the 600 jobs started before a more urgent one, and never before more than 5 of them. 11 is what the test allows, because that is what's guaranteed |
| 2026-12-25 | Build sandbox | W5.1: the new tests with six busy loops on the two cores, 8 times | green. In the first complete build, one was red: jobs with and without a key didn't take turns at the start. The test resumed the queue while its worker was in the middle of a look: the plain claim still saw the pause, the keyed one didn't, and then it was the keyed jobs' turn anyway. The worker was right, and the test starts it after the jobs now |
| 2026-12-25 | Build sandbox | W5.1: both claims with 100,000 delayed jobs of a higher priority in front of 100,000 ready ones | `claim_batch` 5.6 ms instead of 1.0, `claim_keyed` 4.4 instead of 0.5. Twelve clients get through 1,000 to 1,400 jobs/s instead of 3,100 without keys, and 350 to 400 instead of 2,000 with keys. With a million in front, both claims take 40 ms. With delayed jobs of the same priority nothing changes. Worth fixing, see design.md, section 9 |
| 2026-12-25 | Build sandbox | W5.2: `./mvnw verify` in a clean folder with an empty Maven cache | 561 tests green (432 in the core, 129 in the app) in 4 min 44 s, downloads included. The first try was red: `MutantsTest` hung on M11, a claim that waits for locked rows, because one of the new tests had no limit for that wait. My own mutant run had shown a timeout there, and I had counted it as caught. Both new tests have a `lock_timeout` now |
| 2026-12-25 | Build sandbox | W5.2: both claims before and after, in turns on one database, with 100,000 ready jobs | `claim_batch` for 5 jobs: 0.83 ms before, 0.67 after; for 1 job: 0.71 and 0.52. `claim_keyed`: 0.49 and 0.53, so it's 0.04 ms slower. With 100,000 delayed jobs of a higher priority in front: 4.4 and 0.65, 3.5 and 0.55. With a million: 46 and 0.87, 49 and 0.77 |
| 2026-12-25 | Build sandbox | W5.2: twelve clients at once, before and after | normal queue: the same, within the noise. With 100,000 delayed jobs in front: 800 to 1,200 jobs/s before and 2,600 to 3,200 after without keys, 310 to 370 and 1,400 to 1,600 with keys |
| 2026-12-25 | Build sandbox | W5.2: why "before" isn't what W5.1 measured (5.6 and 4.4 ms) | the sandbox is faster in one hour than in another. So only numbers from the same run are compared, and there the two versions took turns |
| 2026-12-25 | Build sandbox | W5.2: enqueueing | not measured again: its statement, the table and the indexes are the same as before |
| 2026-12-25 | Build sandbox | W5.2: a plan made while the table was tiny, and then 100,000 jobs at once | 7 to 50 ms per claim until autovacuum's next look at the table, within a minute. That was so before too. On a new database that has never been analyzed, claims without a key got worse for that minute: 7.5 ms instead of 0.64. An open question in design.md, section 9, for week 8 |
| 2026-12-25 | Build sandbox | W5.2: 72 mutants of the two claims and of what lets them be planned once | 70 of 72 caught. The 2 survivors are known since P4: without `id` in the `ORDER BY` the index returns the same order anyway. The mutants of one claim at a time showed that nobody tested the keyed claim's token, its `started_at`, the length of its lease and which rows it locks. Two tests more |
| 2026-12-25 | Build sandbox | W5.2: `scripts/chaos.sh --jobs 20000 --kills 8` | clean. 8 kills hit 31 running jobs, 88 attempts ended with their worker, 20,000 effects for 20,000 jobs |
| 2026-12-25 | Build sandbox | W5.3: `./mvnw verify` in a clean folder with an empty Maven cache | 564 tests green (435 in the core, 129 in the app) in 4 min 32 s |
| 2026-12-25 | Build sandbox | W5.3: five keys, 300 jobs and twelve workers, 12 times, and 8 times with six busy loops on the two cores | green each time, no two handlers of one key at once. The unique index refused 38 to 72 claims per run, and 16 to 50 under load. In the first version of the test the keys took turns and only 3 to 13 were refused, so a run without any was only a matter of time |
| 2026-12-25 | Build sandbox | W5.3: a frozen worker with a keyed job | two handlers of one key at once, although only one job is `running`. No bug, but more than the docs admitted. They say now what a key guarantees and what not (design.md, section 6) |
| 2026-12-25 | Build sandbox | W5.3: `ChaosTest`, with a third of the jobs keyed | clean. 27 to 122 times per run two handlers of one key were there at once, each time because the first one's worker had been frozen past its lease. The count that the transactional handlers keep for each key was right for all 25 keys |
| 2026-12-25 | Build sandbox | W5.3: the same tests with the keys' protection taken away | Without the unique index: all three chaos tests and the one with five keys red. In the first version the keys took turns, and one of the three stayed green, so four jobs of a key come in a row now. Without the condition in the claim, but with the index: only the test with five keys is red, because different keys don't get to run side by side |
| 2026-12-25 | Build sandbox | W5.3: `ChaosTest`, `SmallChaosTest`, `MutantsTest` and `SerializationKeyTest`, three times, and four times with six busy loops | green |
| 2026-12-25 | Build sandbox | W5.3: `scripts/chaos.sh --keys 50` with 20,000 jobs and 8 kills | clean. 27 running jobs hit, 17 of them with a key |
| 2026-12-25 | Build sandbox | W5.3: the same script against a queue without the keys' protection, 3,000 jobs | red: 1,101 of 1,500 jobs with a key were begun while another one of their key was worked on. In the first version of the option it was a single one, because the keys took turns and the workers hardly ever wanted the same key. Ten jobs of a key come in a row now |
| 2026-12-25 | Build sandbox | W5.3: `--keys 50` with each kind of handler, 5,000 jobs and 4 kills | `effect` clean; `effect_plain` red because of its double effects, as always; `effect_idempotent` red at first, with 433 jobs side by side, and that was the script's mistake: it took the time of an effect that a killed worker had left for the time at which the job was done again. It only looks at effects of the attempt that succeeded now, and this one is clean too. Without the protection it's still red (1,172 and 1,198 of 1,500) |
| 2026-12-25 | Build sandbox | W5.4: a worker's process stopped with `SIGSTOP` for 1.7 s, with a lease of 1 s, 50 times. Its handler asks `isLeaseLost()` as soon as it goes on | before: 15 of the 50 handlers were told that all is well, for up to 11 ms, although the lease was over. After: none of 50 |
| 2026-12-25 | Build sandbox | W5.4: `./mvnw verify` in a clean folder with an empty Maven cache | 567 tests green (438 in the core, 129 in the app) in 4 min 44 s |
| 2026-12-25 | Build sandbox | W5.4: 14 mutants of the deadline and of what the history says about it | 14 of 14 caught |
| 2026-12-25 | Build sandbox | W5.4: the worker's tests and `ChaosTest` with six busy loops on the two cores, twice | green |
| 2026-12-25 | Build sandbox | W5.5: what the API ignored or took for a bug of its own, over real HTTP | `POST /v1/jobs?priority=5` answered 201 for a job with priority 0, and three more endpoints ignored parameters too. `limit=5&limit=6` counted as 5, and `after_id=` without a value as 0. `queue=%00`, `queue=%ff` and `?=5` ended with 500. A pause with the body `{"seconds": 60}` paused for good. All of them are 400 now, and say what's wrong |
| 2026-12-25 | Build sandbox | W5.5: `./mvnw verify` in a clean folder with an empty Maven cache | 577 tests green (438 in the core, 139 in the app) in 4 min 41 s |
| 2026-12-25 | Build sandbox | W5.5: 20 mutants of the check in front of the endpoints | 20 of 20 caught |
| 2026-12-25 | Build sandbox | W5.5: `scripts/chaos.sh` once more, with everything from week 5 in the image and three busy loops on the two cores: 10,000 jobs and 6 kills, without and with `--keys 50` | clean, both |
| 2026-12-25 | Build sandbox | W5.5: `scripts/chaos.sh --keys 50` with everything else as it is by default, which is what the nightly run does now: 100,000 jobs, 20 kills, 5 poison pills | clean. The kills hit 68 running jobs, 38 of them with a key. 100,000 effects for 100,000 jobs, no two jobs of a key side by side, 404 s |
| 2026-12-25 | Build sandbox | W5.5: the README's commands against Compose, with pause, resume and `PUT` | as described. After a killed worker all 21 jobs were done, and `verify.sql` found nothing |
| 2026-12-25 | GitHub Actions | CI runs #24 to #28 (W5.1 to W5.5) | green, 5 min 1 s, 4 min 35 s, 5 min 22 s, 5 min 7 s and 5 min 3 s |
| 2026-12-25 | GitHub Actions | nightly-chaos #2, the first one that the schedule has started | green, 4 min 21 s, still without keys |
| 2026-12-25 | GitHub Actions | nightly-chaos #3, started by hand after W5.5 | green, 5 min 7 s, the first one with `--keys 50` |
| 2026-12-25 | GitHub | W5.1 to W5.5 pushed; each commit compared with its snapshot | identical |
| 2026-12-25 | Build sandbox | Before W6.1: what is there already for cron, looked up in the code | The tables `schedules` and `schedule_runs`, four statements with their tests (`schedule_due`, `schedule_run_record`, `schedule_run_link`, `schedule_advance`), the query `v_schedule_runs_linked` and the pool's fourth extra connection. Missing: everything in Java, the cron arithmetic, and statements to create, change and delete a schedule. The plan's three steps are replaced by those in the table above |
| 2026-12-25 | Build sandbox | W6.1: a plain `./mvnw verify`, and the two commands of `ci.yml`, each in a clean folder with an empty Maven cache | 577 tests (438 in the core, 139 in the app) = 542 in `test` + 35 in `chaos-and-mutants`. The names of the tests, compared one by one: none is in both jobs, none is missing. 5 min 7 s for all of them together, 3 min 18 s and 2 min 28 s for the two |
| 2026-12-25 | Build sandbox | W6.1: a tag that no class has, as if somebody had mistyped the line in `ci.yml` | `test` runs the slow tests as well, so none is lost |
| 2026-12-25 | Build sandbox | W6.1: the image built from the Maven files that `test` has downloaded | nothing downloaded again. Both jobs leave the same 556 files in `~/.m2`, so it doesn't matter which of them fills the cache |
| 2026-12-25 | Build sandbox | W6.2: the plan's rule for a week without a scheduler, computed: a schedule that fires every second, at most 10,000 due times per tick, the policy for each tick | 61 ticks. `SKIP_TO_LATEST` starts 61 jobs instead of 1, `CATCH_UP` with a limit of 10 starts 671. The policy counts once for the whole outage now |
| 2026-12-25 | Build sandbox | W6.2: 604,800 skipped due times (that week), three ways to write them down | One `INSERT` each: 20,000 took 3.5 s, so all of them about 105 s. All in one `INSERT`: 4.3 s and 58 MB, and a statement may take 5 s. One row for the gap needs two new columns, so there is a V5 |
| 2026-12-25 | Build sandbox | W6.2: one step of the scheduler with Spring's cron, 7 days and 1,000 years behind, with each policy | 0.16 to 0.28 s, nearly all of it for counting what is skipped (a million at most). The first one in a new JVM took 0.8 s. 1, 10 and 60 jobs, and one row for the gap |
| 2026-12-25 | Build sandbox | W6.2: 10,000 schedules due at the same moment | 43 to 51 s for one scheduler at first. `ORDER BY next_run_at, id` made PostgreSQL sort all that were due, for each of them. By time alone it's 2 ms each, some 20 s |
| 2026-12-25 | Build sandbox | W6.2: `./mvnw verify` in a clean folder with an empty Maven cache | 639 tests green (490 in the core, 149 in the app) in 5 min 30 s |
| 2026-12-25 | Build sandbox | W6.2: 69 mutants (which due times run, the scheduler, its four statements, V5 and the new query) | 69 of 69 caught. At first a due time exactly as old as the grace could get lost under `IGNORE` without a test noticing, a lost database could be blamed on the last schedule, which would have made the scheduler run in circles without a rest, and nobody tested that the time zone gets as far as the cron parser. Two more mutants never came to an end, and that doesn't count as caught: their tests have a limit of their own now |

## This step

Done:      Every process runs a scheduler. Due times become jobs, each once, and after an outage the policy decides once for all of it.
Next:      W6.3: schedules over HTTP. Until then they can only be written with SQL.
Blocked:   Nothing.
Not run yet: CI with two jobs, on GitHub.
Cut/deferred (and why): The Stretch tier is out of scope for v1.0 (`LISTEN/NOTIFY`, batch enqueue, weighted queues,
           concurrency limits per type, LedgerCore's webhooks on TaskRelay).
