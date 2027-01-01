# TaskRelay design

This document covers the Core and Then tiers (v1.0). It was settled before implementation started (step P1 of the
plan). When a later step changed something, this file was updated in the same commit, with the reason. The trade-offs in
short, each with its evidence, are in [DECISIONS.md](../DECISIONS.md).

## 1. The problem

A service often has work that shouldn't happen inside the request that asks for it: sending an email, retrying a
payment, building a report. The usual answer is a queue with workers, and it's easy to write one that works until a
worker dies. A process killed halfway through a job either loses the job or leaves it marked "running" for ever. A
worker that only froze for a minute comes back and finishes a job somebody else has already redone. TaskRelay is a
job queue and cron scheduler that keeps its state in PostgreSQL and treats both as ordinary events: every running job
is held under a lease that expires, every claim gets a new token that later writes must present, and a job whose
handler writes to the same database commits its effect and its completion together. The evidence is a run in which
worker processes are killed at random with `SIGKILL`, followed by queries that would show any lost, stuck or doubled
job, and deliberately broken copies of the SQL that the tests have to catch.

## 2. Non-goals

- **Exactly-once delivery.** It's impossible between two machines. What is offered is exactly-once *effects*, and only
  where the effect and the completion commit in one transaction (section 7).
- Workflows, DAGs, jobs that wait for other jobs.
- A message broker: no fan-out to several consumers, no replay of a log.
- Workers in other languages, and databases other than PostgreSQL.
- Users and tenants. The API is infrastructure behind one static token.
- A user interface. Grafana shows the state; the API changes it.
- Rate limits per job type, fairness between tenants, more than one database. [SCALING.md](../SCALING.md) says what would
  change.
- The Stretch tier of the plan: `LISTEN/NOTIFY` wake-up, a batch enqueue endpoint, weighted queues, concurrency limits
  per type, and running LedgerCore's webhook deliveries on TaskRelay.

## 3. Entities and tables

| Entity | Table | What it holds | Rules that matter |
|---|---|---|---|
| Queue | `queues` | Name, `max_attempts`, `lease_seconds`, `paused` | The only place the lease length is configured. The claim reads it from here, so there is no copy to go stale. What a change means for jobs that are there already is in section 6 |
| Job | `jobs` | Type, JSON payload, status, priority, `run_at`, attempts, the current lease, the three keys | One row for the job's whole life. The row decides who owns it, never a worker's memory |
| Attempt | `job_attempts` | One row per claim: who, which token, when, how it ended | Numbered 1, 2, 3, … per job. Tells "the worker died" from "the worker was slow and came back" |
| Worker | `workers` | Process id, queues, last sign of life | For dashboards only. Leases decide ownership, not this table |
| Schedule | `schedules` | Cron expression, time zone, what to enqueue, missed-run policy, `next_run_at` | |
| Slot | `schedule_runs` | One row per schedule and due time, with the job it created. Due times that were skipped after an outage are one row together | Primary key `(schedule_id, scheduled_for)`: a due time fires at most once |

**One row, one status.** A job is `queued`, `running`, `succeeded`, `dead` or `cancelled`. A trigger allows only the
moves in this picture, whatever the application does:

```
queued ──claim──► running ──complete──────────────────────► succeeded   (final)
  │  ▲              ├── fail or lease expired, attempts left ► queued   (run_at = now + backoff)
  │  │              ├── fail or lease expired, none left ────► dead
  │  └──release─────┘   (shutdown or unknown type: the attempt is given back)
  └──cancel──► cancelled  (final)
dead ──replay──► queued   (a fresh budget of attempts, history kept)
```

There is no dead-letter table: the dead-letter queue is `WHERE status = 'dead'`, and replay is a status change.

**An attempt is counted when it's claimed, not when it fails.** A job that kills its worker never gets to report a
failure. Counted at claim, it still runs out of attempts and ends `dead`.

**`run_at` means "not before".** It carries delayed jobs and retry backoff alike, so there is one mechanism to test.
A worker never sleeps through a backoff.

**The three keys do different things.**

| | `dedupe_key` | `enqueue_key` | `serialization_key` |
|---|---|---|---|
| Question it answers | Is this work already waiting or running? | Did this request already create a job? | May this run right now? |
| Scope, always within one queue | While a job with the key is `queued` or `running` | For as long as the job exists | One `running` job per key |
| Typical use | "Rebuild the report for customer 7", however many triggers arrive | A producer that timed out and retries | Jobs on one account shouldn't get in each other's way. Section 6 says how far that goes |
| Enforced by | Partial unique index | Unique index | Partial unique index |

**Migrations.**

- `V1__core.sql` in `taskrelay-core` (P3): all six tables, their indexes and constraints, `retry_delay()` and the
  status trigger. It's the plan's checked schema with four changes, each made after reproducing the problem in the
  build sandbox:
  - An index on `schedule_runs (job_id)`. Without it, deleting a job makes PostgreSQL scan the whole slot table to
    clear the slot's link to that job: purging 2,000 jobs with 100,000 slots recorded took 8.9 s, and 13 ms with the
    index.
  - An index on dead jobs. Listing 50 of them among a million finished jobs read the whole table (14,781 buffers,
    70 ms); with the index, 2 buffers and 0.05 ms.
  - `retry_delay()` caps the exponent, not only the result. 2^1024 overflows, and the error fails the whole statement,
    so one job with that many attempts would have stopped the reaper for every other job.
  - The lease CHECK refuses a partial lease on a job that isn't running. The plan's version accepted, say, a queued job
    with a token but no expiry.
- `V2__demo.sql` in `taskrelay-app`: the `default` queue and the tables the three demo handlers write to. The core stays
  free of demo tables.
- `V3__replay_budget.sql` in the core (W3.3): `jobs.attempts_before`, the number of attempts a job had used up when it
  was last replayed. See "Replay" in section 7.
- `V4__effects_of_every_demo_handler.sql` in the app (W3.4): the view `effects` shows the work of all three kinds of
  demo handler. V2's view showed only the transactional one's, and `v_effect_exactly_once` would have reported every
  healthy job of the other two.
- `V5__skipped_due_times.sql` in the core (W6.2): `schedule_runs.skipped_to` and `skipped_count`. An outage of a week
  can mean 604,800 due times that are skipped, and with these two columns they are one row. The numbers are in section
  7.
- `V6__purge.sql` in the core (W7.2): the table `purged_jobs`, in which the purge writes down how far it has come, and
  the function `jobs_in_use`, which knows the jobs that other tables need. Why both are needed is under "Purge" in
  section 7.
- `V7__when_the_effects_happened.sql` in the app (W7.2): the view `effects` shows `applied_at` too, for the same reason.
- `V8__vacuum_by_dead_rows.sql` in the core (W8.4): `jobs` is vacuumed after 20,000 dead rows, however large it is, and
  always with its indexes. The numbers are in section 7, "The front of the claim's index".
- A migration that has been committed is never edited. Changes go into a new file.

**Two modules.** `taskrelay-core` is the queue: plain JDBC and SLF4J, no Spring, so any Java program can embed it. The
build fails if a Spring dependency gets in. `taskrelay-app` is a Spring Boot application around it: the REST API,
configuration, metrics and the demo handlers. One image plays both roles, API or worker, depending on its settings.

## 4. Invariants

Each one is enforced by the database where possible and checked by a test. `docs/invariants.md` (P5) names the test for
every row. The thirteen queries in `scripts/verify.sql` return rows only when something is wrong. They can be run
against any database at any time, and after every chaos run they are. Each has been seen failing: a check that never
finds anything looks just like a healthy database.

| ID | Invariant | Enforced by | Tested by |
|---|---|---|---|
| T-INV-1 | Only the status moves in section 3 happen. `succeeded` and `cancelled` are final; `dead` is left only by a replay. | CHECK on `status`; trigger `jobs_status_transitions` | Schema tests: every allowed move works, every other move is refused |
| T-INV-2 | A job is `running` exactly when it has a lease: token, expiry and worker. | CHECK `jobs_running_has_lease` | Schema tests; `v_stale_leases` |
| T-INV-3 | After a claim, only the holder of the current token can change the job. At most one attempt per job ends `succeeded`. | `WHERE lease_token = :lease_token` on every write; a new token on every claim | Zombie tests; `v_one_winning_attempt`; mutants M1 to M4 |
| T-INV-4 | `attempts` equals the number of attempt rows and the highest attempt number, and never passes `max_attempts`. A running job has exactly one open attempt, with the current token; any other job has none. | The claim writes both in one statement; `UNIQUE (job_id, attempt_no)`; CHECK `jobs_attempts_bounded` | `v_attempts_consistent`, `v_open_attempts`; mutants M6, M7 |
| T-INV-5 | No job is lost or stuck. Once producers stop and the workers have had time to drain, every job is `succeeded`, `dead` or `cancelled`. | Leases and the reaper. This is a promise about time, so no constraint can hold it | Chaos test; `v_nothing_left_behind`, `v_stale_leases` |
| T-INV-6 | At most one `queued` or `running` job per `(queue, dedupe_key)`. At most one job per `(queue, enqueue_key)`. | Unique indexes | Dedupe tests, one call at a time and 16 threads at once; `v_dedupe_unique`, `v_enqueue_key_unique` |
| T-INV-7 | At most one `running` job per `(queue, serialization_key)`. This is about rows. A handler that has lost its lease can still be there when the next one of its key begins | Partial unique index | Five keys, twelve workers, handlers timed from the inside; chaos runs with keys; a staged frozen worker; `v_one_running_per_key` |
| T-INV-8 | With a transactional handler, every `succeeded` job has exactly one effect and no other job has any. | The effect and the fenced `complete` commit together | `v_effect_exactly_once`, `v_effect_without_success` after chaos. The plain handler must fail the first one, which shows the check works |
| T-INV-9 | After failed attempt `a`, the job waits between 2^(a-1) and 2^a seconds, never more than 4,096. A replay starts this count again. | `retry_delay()` in SQL | 2,000 draws at several values of `a` |
| T-INV-10 | A dead job says why and when. A replay keeps the history and grants as many attempts as the job was enqueued with. | CHECKs; the `replay_dead` statement | `v_dead_have_reason`; replay tests |
| T-INV-11 | A schedule's due time fires at most once, and a slot marked `ENQUEUED` has its job. | Primary key of `schedule_runs`; one transaction per schedule and tick | Three competing schedulers; `v_schedule_runs_linked` |
| T-INV-12 | Giving a job back (shutdown, unknown type) doesn't use up an attempt. Without a delay the job keeps its place in the queue; with one it isn't claimed early. | The `release_lease` statement | Statement tests; shutdown tests |
| T-INV-13 | As long as a scheduler is running, an enabled schedule is dealt with within seconds of its due time. | The scheduler in every process. Like T-INV-5 a promise about time, so no constraint can hold it | Scheduler tests; `v_overdue_schedules` |

**What it does not promise**

- **Exactly-once effects outside the database.** No token can unsend an email. The handler has to send an idempotency
  key such as `job-<id>` and the receiver has to honour it.
- **That two workers never run the same job at the same moment.** A frozen worker doesn't know it has been replaced.
  The promise is that only one of them can record a result.
- **Order.** Jobs are claimed by priority, then `run_at`, then id, but they finish in any order, and a retry goes behind
  newer work. What a priority does promise is in section 6. Within a `serialization_key` it's the same: they don't run
  in sequence.
- **That two handlers of one `serialization_key` are never at work at the same time.** Only one of their jobs is
  `running`. But a worker that froze past its lease and wakes up goes on with a job that isn't running any more, and by
  then the next job of the key may be. Section 6 says what is left of the promise.
- **That a trigger absorbed by `dedupe_key` is seen.** If the job with that key is already running, it may have read the
  old data before the trigger arrived. Work that must see every change shouldn't use `dedupe_key`.
- **An `enqueue_key` for ever.** It's remembered until the job is purged, by default 7 days after it finishes. A request
  that is repeated later than that creates a second job.
- **That nothing starts once a queue is paused.** A claim that was already on its way when the pause came may still take
  its jobs. Section 6 has the details.

## 5. Failure list

`docs/failure-modes.md` (P5) adds the test for every row, or the reason a row has none. T-F-1 to T-F-28 come from the
plan; the rest came up while writing this document.

| ID | What goes wrong | What the system does | How it is noticed |
|---|---|---|---|
| T-F-1 | Worker killed in the middle of a job | The lease stops being renewed. When it expires, any node's reaper puts the job back with backoff, or marks it `dead` if no attempts are left. The attempt ends `lease_expired` | `taskrelay_leases_expired_total` |
| T-F-2 | Worker freezes past its lease, then wakes up (a zombie) | Its next write matches no row. A transactional effect rolls back; the attempt becomes `fenced`. A plain effect may have happened twice | `taskrelay_fenced_total` |
| T-F-3 | Handler throws | Back to `queued` with backoff; `dead` after `max_attempts` | `taskrelay_attempts_total{outcome="failed"}`, `taskrelay_dead_total` |
| T-F-4 | Handler hangs while heartbeats go on | With a limit (`max_runtime`): the handler is interrupted and its lease isn't renewed any more. If it stops, its job fails at once and is tried again. If it doesn't, the reaper takes the job back when the lease ends. Either way the job says that it was the limit. Without a limit it hangs until its worker ends | `taskrelay_oldest_running_age_seconds` without a limit, `taskrelay_over_limit_total` with one; `last_error` |
| T-F-5 | Database unreachable for less than a lease | The next heartbeat succeeds; nothing is lost | `taskrelay_heartbeat_failures_total` |
| T-F-6 | Database unreachable for longer than a lease | The worker stops starting work and interrupts its handlers at its own deadline (self-fencing). Afterwards its writes match, or return 0 rows | `taskrelay_heartbeat_failures_total` first, then `taskrelay_leases_expired_total`; the numbers that come from the database are `NaN` |
| T-F-7 | PostgreSQL restarts during a claim | The claim is one statement: it happened or it didn't. If the worker never hears of it, the lease expires | The poller's error in the worker's log. A claim nobody has heard of ends as `taskrelay_leases_expired_total` |
| T-F-8 | The completion commits but the worker loses the connection before it knows | Its follow-up write returns 0 rows, because the job is no longer `running`. It must not redo the effect | `taskrelay_fenced_total{op="fail"}` after a connection drop |
| T-F-9 | Clocks disagree between workers and the database | No effect. Leases are computed and compared by the database; workers only measure elapsed time | – |
| T-F-10 | A dependency goes down and thousands of jobs fail together | Backoff with jitter spreads the retries; an operator can pause the queue. During the pause the backoffs run out, so after it everything that is due can start at once | `taskrelay_attempts_total{outcome="failed"}`: its rate |
| T-F-11 | Low-priority jobs starve behind high-priority ones | They wait, for ever if more urgent ones never stop coming. Documented; use few levels, or a queue of their own | `taskrelay_oldest_ready_age_seconds` |
| T-F-12 | A job that kills the JVM every time | Every attempt was counted at claim; it ends `dead` with "lease expired" | `taskrelay_dead_total` |
| T-F-13 | A job that throws the same error every time | Retried to `max_attempts` (about 7.7 h at the defaults, computed). A bad request should throw `PermanentFailure` and go straight to `dead` | `taskrelay_dead_total`, `last_error` |
| T-F-14 | Huge payload | `413 PAYLOAD_TOO_LARGE` above 64 KiB | – |
| T-F-15 | Dead row versions pile up and slow the claim | The purge, a vacuum after every 20,000 dead rows and always with the indexes (V8), `fillfactor` | `taskrelay_claim_duration_seconds`, `taskrelay_table_dead_rows` |
| T-F-16 | A forgotten open transaction stops vacuum from cleaning anything | `idle_in_transaction_session_timeout` ends it | `taskrelay_oldest_transaction_age_seconds` |
| T-F-17 | Connection pool too small: heartbeats wait and healthy jobs are reaped | Pool size = handler threads + 6 | `hikaricp_connections_pending`; `taskrelay_leases_expired_total` without crashes |
| T-F-18 | PgBouncer in transaction mode | Works by design: no session locks, no `LISTEN`. Not tested | – |
| T-F-19 | A cron time that daylight saving skips or repeats | It runs whenever the clock on the wall shows that time: not at all on the day it's missing, and twice on the day it comes twice (section 6) | The schedule's `runs` |
| T-F-20 | Two schedulers reach the same due time | Row locks and the slot's primary key: one fires | `taskrelay_schedule_runs_total` twice as fast as it should be; the schedule's `runs` |
| T-F-21 | Replaying thousands of dead jobs floods what killed them | Bulk replay spreads `run_at` over `spread_seconds` | `taskrelay_jobs_claimed_total`: its rate |
| T-F-22 | No scheduler ran for hours, or for a week | The schedule's missed-run policy decides, once for the whole outage: catch up, only the latest, or only what's still fresh. The work doesn't grow with the outage | `taskrelay_schedules_behind` during the outage, `taskrelay_schedule_runs_total{outcome="skipped"}` after it |
| T-F-23 | A producer retries and enqueues twice | The existing job comes back, marked `deduplicated` | – |
| T-F-24 | No node is running, so nothing reaps | Expired leases wait. The first node back catches up, 500 per pass | No number at all: `absent()`. If only the workers are gone: `taskrelay_workers_alive` |
| T-F-25 | A handler ignores the interrupt at shutdown | Its job is not released, because its effect may still happen. A transactional handler loses its connection after 2 s, so its effect can't. The lease expires | `taskrelay_leases_expired_total` during deploys |
| T-F-26 | A worker claims a job type it doesn't know (rolling deploy) | Given back for 30 s; never `dead` | `taskrelay_unknown_type_total` |
| T-F-27 | Claiming more jobs than there are free slots | Doesn't happen: the batch size is the number of free slots | `taskrelay_leases_expired_total` far above crashes |
| T-F-28 | One hot `serialization_key` with a deep backlog | The keyed claim walks past the blocked jobs. A known limit | `taskrelay_oldest_ready_age_seconds`, which counts jobs that wait for their key; `taskrelay_claim_duration_seconds` |
| T-F-29 | A heartbeat goes out while the same job's completion is committing | It finds the row locked, or finds nothing, which looks like a lost lease. The runner takes the job off the heartbeat list first, and a heartbeat never waits for a lock | A healthy job that says in `last_error` that it was taken away |
| T-F-30 | An interrupt meant for one job arrives when the thread has moved on to the next | Interrupting and finishing a job are mutually exclusive, and the interrupt flag is cleared between jobs | A job that fails with an `InterruptedException` though nobody had a reason to interrupt it |
| T-F-31 | An `Idempotency-Key` comes back with a different job | `422 IDEMPOTENCY_KEY_REUSED`; nothing is enqueued | – |
| T-F-32 | The machine is suspended (laptop lid, VM pause) | On Linux the monotonic clock stops too, so the worker's own deadline doesn't notice. The token does: its next write returns 0 rows | `taskrelay_fenced_total` |
| T-F-33 | Purging jobs that cron slots still point to | The slot stays, its link becomes NULL. Fast only because of the index in section 3. `v_schedule_runs_linked` knows how far the purge has come, and doesn't report it | – |
| T-F-34 | A dead job is replayed, but a newer job has taken its `dedupe_key` | The unique index refuses it (`23505`) and the job stays dead. The caller learns which job has the key; over HTTP that's `409 DEDUPE_KEY_TAKEN`. A bulk replay skips such jobs instead of failing as a whole | – |
| T-F-35 | One odd job makes a statement that handles many jobs fail | The reaper would stop for every job. The one known way to do it, a backoff that overflows after 1,024 attempts, is closed in `retry_delay()` | `taskrelay_expired_running_jobs` |
| T-F-36 | Two producers hold transactions open and enqueue the same keys in opposite orders | A deadlock. PostgreSQL ends one of them with `40P01`; its transaction rolls back, job and business data together, and the producer retries it | Errors at the producer |
| T-F-37 | One of the queue's own statements waits too long: behind a lock on the whole table, or for an answer that got lost | After 5 s PostgreSQL is asked to cancel it; if the network is silent too, the driver gives the connection up. A handler's own SQL has no limit | Errors in the worker's log |
| T-F-38 | A transactional handler commits by itself, or asks for a stricter isolation level | Refused. A commit of its own would survive a rejected completion; in REPEATABLE READ the completion fails once a heartbeat has changed the job's row | The job fails with `UnsupportedOperationException` |
| T-F-39 | A worker freezes with its handler's transaction open, and that transaction has a foreign key to its job | The reaper and the claim take `FOR NO KEY UPDATE`, which goes together with a foreign key's lock. `FOR UPDATE` would step over the job for as long as the frozen worker stays connected | `taskrelay_expired_running_jobs` |
| T-F-40 | A worker that is shutting down is killed before it has given its jobs back | As after any crash: the leases end, and the attempts count. Avoided by giving it more time than it needs | `taskrelay_leases_expired_total` during deploys |
| T-F-41 | A queue is paused while a worker is claiming from it | That claim has seen the queue as it was and may still take its jobs, just after the pause has returned. Every claim that begins later takes nothing | `depth.running` in the answer to the pause, and again a moment later |
| T-F-42 | A type of job with a high priority is down, and all its jobs wait for their next attempt in front of the others | The claim visits one priority after the other and reads only ready jobs, so the backlog doesn't slow it down (section 7) | `taskrelay_claim_duration_seconds` |
| T-F-43 | A worker freezes with a keyed job past its lease, and wakes up while the next job of the key is at work | Two handlers of one key, although only one job is `running`. In a transactional handler the late one's work is rolled back, and the next one waits at the rows it has locked. Other work can mix (section 6) | `taskrelay_fenced_total` |
| T-F-44 | One schedule can't be dealt with: a cron expression or a time zone that somebody has mistyped in SQL | Its transaction fails, and no other. It stays due, is stepped over, and is tried again every second until it's repaired | The log, once; `problem` in the API; `taskrelay_schedules_behind`; `v_overdue_schedules` |
| T-F-45 | The last run is still going when the next one is due, or the queue is paused for a day | The next job is enqueued all the same. Jobs can overlap, and after a pause all of them start (section 7) | `taskrelay_queue_depth` |
| T-F-46 | Somebody changes, triggers or deletes a schedule while a scheduler is at it | They wait for the row, a few milliseconds, and then see what the scheduler has left behind. A scheduler never waits, it steps over a locked row | – |
| T-F-47 | A schedule is switched on again after a month, or gets another expression or time zone | It begins anew: the next run is the first one from now on, and no policy asks about the time in between | – |
| T-F-48 | A schedule is triggered by hand in the second of a due time, or twice in one second | One run and one job. Whoever triggers second hears `"deduplicated": true` and which job it is | – |
| T-F-49 | A scheduler dies in the middle of a step, or never hears that its commit has gone through | One transaction: either all of the step has happened or nothing. The next scheduler that looks does it, or finds it done | – |
| T-F-50 | A scheduler freezes in the middle of a step and wakes up later | Its schedule stands still, and no other. Once PostgreSQL has ended the transaction (`idle_in_transaction_session_timeout`, 60 s in Compose), another scheduler does the step, and the policy decides if the schedule is behind by more than its grace by then. The frozen one finds its transaction gone. Until then, whoever changes, triggers or deletes this schedule over HTTP gets `503 TRY_AGAIN` after five seconds. **PostgreSQL's own default for that timeout is never**, so set it | `taskrelay_schedules_behind`, `taskrelay_oldest_transaction_age_seconds`; `v_overdue_schedules` |
| T-F-51 | A handler ignores the interrupt at its limit, or after a lost lease | Nobody can end it. Java can't stop a thread, so its slot is lost until the handler ends by itself or the process does. The job isn't: another worker does it once the lease is over. If all slots are lost, the worker's health is `DOWN` | `taskrelay_slots_stuck`; `/actuator/health`, once all slots are lost; the log, with the place where the handler is |
| T-F-52 | A transactional handler hangs inside a SQL statement, at its limit or at a shutdown | The JDBC driver doesn't notice an interrupt. 2 s after it the worker closes the connection, and the handler gets an exception | `taskrelay_over_limit_total`; the log |
| T-F-53 | A worker is killed, or closes a handler's connection, while PostgreSQL is working on a statement of it | PostgreSQL doesn't look whether anybody is still there. The session goes on until the statement is over and keeps its row locks, and the same job waits for them at its next attempt. With `client_connection_check_interval` it looks: every 5 s in Compose. **PostgreSQL's own default is never**, so set it | Sessions in `pg_stat_activity` without a client; `log_lock_waits` |
| T-F-54 | A finished job can't be deleted, because a table of the application refers to it, or for a reason nobody has thought of | It's left out, or the batch gets smaller until it's alone and is stepped over. All others are deleted. The next round tries again | `taskrelay_purge_kept_jobs`; the log, once for each reason, with the table |
| T-F-55 | A client repeats a request after its job was purged | It creates a second job. The retention is how long an `Idempotency-Key` is good for, counted from the end of the job | Can't be noticed afterwards: the key is gone |
| T-F-56 | An old run of a schedule is purged, and its due time comes again | Doesn't happen by itself: rows from `next_run_at` on stay, and so do those of the current second. If somebody sets `next_run_at` back by hand, further than the rows go, those due times run again | – |
| T-F-57 | The code that counts what happens throws an exception, or the table `workers` is locked | No job notices. What a counter throws is caught and logged once, and a worker's sign of life has a thread and a connection of its own | The log; `taskrelay_workers_alive` |
| T-F-58 | Every process reports the depth of the queues, or the database is down and the last numbers stay | Only a process without a worker reports what the database says, and without a database it says `NaN` (section 7) | – |
| T-F-59 | A client makes up a new type for every job, and every type becomes a time series | Labels have a limit: types that have a handler, a hundred queues, and `other` | `taskrelay_unknown_type_total` |

## 6. API

Base path `/v1`. JSON bodies with snake_case field names. Errors use `application/problem+json` (RFC 9457) with an extra
`code` field. Every `/v1` request needs `Authorization: Bearer <token>`, one static token from the environment variable
`TASKRELAY_API_TOKEN`; with none configured, every request is refused. Compose sets one for local use,
`local-dev-token`, and publishes its ports on this machine only. The paths under `/v1` exist only in a process
without a worker, because requests there would share the connection pool with the heartbeats (T-F-17).

| Method and path | Purpose | Success | Step |
|---|---|---|---|
| `POST /v1/jobs` | Enqueue `{type, queue?, payload?, priority?, run_at? or delay_seconds?, max_attempts?, dedupe_key?, serialization_key?}`. The header `Idempotency-Key` becomes `enqueue_key` | `201`, or `200` with `"deduplicated": true` | W4.3 |
| `GET /v1/jobs/{id}` | The job and its attempts | `200` | W4.3 |
| `GET /v1/jobs?queue=&status=&type=&limit=&after_id=` | List by id, 50 per page, up to 200 on request. `next_after_id` is the `after_id` of the next page | `200` | W4.3 |
| `POST /v1/jobs/{id}/cancel` | Cancel a `queued` job | `200` | W4.3 |
| `POST /v1/jobs/{id}/replay` | Replay a `dead` job | `200` | W4.3 |
| `POST /v1/queues/{name}/replay-dead?limit=&spread_seconds=` | Replay many, oldest first, spread over time: 100 over 60 s unless told otherwise, 1,000 over a day at most. Says how many were `replayed` and how many `skipped` | `202` | W4.3 |
| `GET /v1/queues`, `GET /v1/queues/{name}` | Settings and depth by status | `200` | W5.1 |
| `PUT /v1/queues/{name}` | Create a queue or change its settings: `{max_attempts?, lease_seconds?, paused?}` | `201` or `200` | W5.1 |
| `POST /v1/queues/{name}/pause`, `/resume` | Stop and restart claiming | `200` | W5.1 |
| `POST /v1/schedules` | Create a cron schedule: `{name, cron_expr, job_type, timezone?, queue?, payload?, missed_run_policy?, catch_up_limit?, grace_seconds?, enabled?}` | `201` | W6.3 |
| `GET /v1/schedules`, `GET /v1/schedules/{id}` | All of them; or one, with its payload and its 20 newest runs | `200` | W6.3 |
| `PATCH /v1/schedules/{id}` | Change what the body says and nothing else | `200` | W6.3 |
| `DELETE /v1/schedules/{id}` | Delete it with the record of its runs. Its jobs stay | `204` | W6.3 |
| `POST /v1/schedules/{id}/trigger` | Run it now, at most once per second | `202`, or `200` with `"deduplicated": true` | W6.3 |
| `GET /actuator/health`, `/actuator/prometheus` | Operations, no token | `200` | P2, W7.3 |

The plan also had a `GET /v1/stats`, with the depth, the age of the oldest ready job and the workers alive. It isn't
built. `GET /v1/queues` has the depth since week 5, and the rest is among the metrics, so it would have been a second
place for the same numbers.

**Limits.** Payload 64 KiB of JSON; store a reference to anything bigger. Priority from -10 to 10, higher first, default
0. `max_attempts` from 1 to 100, default from the queue. Keys and type names up to 200 characters. A request body can
have up to 512 KiB, because a payload may be written with more spaces than PostgreSQL keeps.

**Nothing is ignored.** An unknown field or parameter, one that appears twice, a parameter without a value, a number
where a string belongs, a body that no one would read: all are `INVALID_REQUEST`, with the name of the culprit. A client
that writes `delay` instead of `delay_seconds` should hear about it, and not wonder why its job runs at once. Somebody
who pauses a queue with the body `{"seconds": 60}` should hear that there's no such thing. For the fields of a body
that's `JsonBody`. For everything else it's one place in front of all endpoints, `NothingIsIgnored`, which reads from
each endpoint's method what it has. Until W5.5 each endpoint had to ask by itself, and four of them didn't:
`POST /v1/jobs?priority=5` answered `201` for a job with priority 0.

One kind of answer isn't ours: if the path itself is broken, such as `/v1/queues/%00`, Tomcat refuses it before the app
sees it, with `400` and a page of HTML instead of `application/problem+json`.

**Priority.** Its promise is about who comes next, and it's smaller than it sounds:

- When a slot is free, it gets the most urgent job of the queue that is ready and that nobody else is claiming at that
  moment. With a single slot in the whole system the order is exact: priority, then `run_at`, then id. With more, a job
  can start before a more urgent one, but only before those that the other slots have in hand and are about to start.
  That's one each at most.
- **It doesn't count between jobs with and without a `serialization_key`.** Those are two lines, and the workers serve
  them in turns. A job with a key and priority -10 doesn't wait for jobs without one and priority 10, and the other way
  round. The reason is in section 7, under "Poller".
- It doesn't count between queues either. A worker with several serves them in turns.
- A job that is running is never interrupted for a more urgent one.
- A job that isn't urgent can wait for ever (T-F-11).

**Serialization key.** Of the jobs of a queue that have the same key, one at most is `running`. The database enforces
that, and it's all that it can enforce. What it means for the handlers:

- *As long as no worker loses a lease,* it means that at most one handler of the key is at work, and the next one begins
  after it has ended.
- *A worker that freezes for longer than its lease* breaks that. For the database its job isn't running any more, so the
  key is free, and the next job begins. Then the first worker wakes up, and its handler goes on where it was. Now
  there are two. A handler that ignores the interrupt when its worker is closed can cause the same.
- *With a transactional handler nothing of that counts.* The late one can't complete its job, so its transaction is
  rolled back. What is committed for one key was done one job after the other, each after the one before had committed.
  If the frozen transaction has locked rows that the next job needs, the next job waits for it, until the frozen worker
  wakes up or PostgreSQL ends its transaction (`idle_in_transaction_session_timeout`, 60 s in Compose).
- *Work outside the job's transaction* can mix with the next job's: a file, another service, a commit of its own. A
  handler can ask `throwIfLeaseLost()` right before it does something that can't be undone. That makes the gap
  small. It doesn't close it, because a process can also freeze between the question and the deed. Only the
  other side can close it, by refusing whoever comes too late.

There is no order within a key: a job that failed waits for its backoff, and the others go first. And if a worker dies,
its key is blocked until the lease has ended and a reaper has come by, 35 s at most with the default settings. All other
keys go on.

**Queue settings.** What a `PUT` leaves out, or sends as `null`, stays as it is. A new queue gets the defaults: 20
attempts, a lease of 30 s, not paused. By the book a `PUT` replaces everything. Here that would mean: somebody makes the
lease longer in the middle of an outage, doesn't mention `paused`, and lets all the workers loose on a queue that a
colleague has just stopped. Leaving out the attempts would set them back to 20 without a word. A `PUT` can still be sent
twice with the same result, and two changes at the same moment both count, because the database fills in what is
missing and not the caller.

| What is changed | Jobs that are waiting | Jobs that are running | New ones |
|---|---|---|---|
| `max_attempts`, 1 to 100 | Keep the number they were enqueued with, also after a replay | The same | Those that are enqueued without a number of their own get the new one |
| `lease_seconds`, 1 to 3,600 | Get the new lease when they are claimed | Keep the one they were claimed with. Heartbeats renew that one | Like the waiting ones |
| `paused` | Wait | Go on to their end | Wait |

A new queue's name has letters, digits, `.`, `_` and `-`, because it will be part of URLs and of the comma-separated
list of a worker's queues. A `PUT` with a typo in the name creates a queue, and only the `201` tells. `pause` and
`resume` don't: they answer `404 QUEUE_NOT_FOUND`. All four return the queue. `depth` counts the jobs that aren't over;
counting the others would mean reading them all.

```
POST /v1/queues/default/pause

200 OK
{"name": "default", "max_attempts": 20, "lease_seconds": 30, "paused": true, "created_at": "2027-01-12T08:59:00Z",
 "depth": {"queued": 1204, "running": 7, "dead": 3}}
```

**What a pause guarantees.** A claim that begins after the pause has returned takes nothing from the queue. That is all
the database gives. A claim is one statement, and it sees the queue as it was when the statement began. If it began
before the pause was committed, it goes on, commits after it, and its jobs start when the caller already has the answer.
It's a matter of milliseconds, and it can be as many jobs as there were free slots. Whoever has to be sure that nothing
is running looks at `depth.running` until it's 0, and not only once and at once. To close the gap, every claim would
have to lock the queue's row, so that a pause could wait for it. That would be a write to one shared row for each claim,
all day long, for something that happens a few times a year.

What goes on during a pause:

- Jobs that are running, with their heartbeats. If their worker dies they are taken back as always.
- A job that fails goes back to the queue with its backoff, or is dead after its last attempt.
- Jobs can be enqueued, cancelled and replayed. New ones wait, and a `dedupe_key` stays taken while its job does.
- Time. Delays and backoffs run out, so when the queue is resumed, everything that is due can start at once, as fast as
  there are slots. The spread of a bulk replay runs out too: replay after the pause and not during it.

A worker that has been idle notices the end of the pause within about a second.

**Schedules.** What a new one gets if the request doesn't say, and what it means. How the scheduler works is in section
7.

| Field | Default | |
|---|---|---|
| `name` | has to be there | Up to 200 characters, and no other schedule may have it |
| `cron_expr` | has to be there | Six fields, seconds first: `0 30 9 * * MON-FRI`. Also `@hourly`, `@daily` and so on. It's what Spring's `CronExpression` reads, so a crontab line needs a `0` in front |
| `timezone` | `UTC` | Whose clocks the expression means: `Asia/Kolkata`, `Europe/Berlin`. Where they change for summer, read about the two days below |
| `job_type` | has to be there | A handler has to have that name, as for a job |
| `queue`, `payload` | `default`, `{}` | The same for every job |
| `missed_run_policy` | `SKIP_TO_LATEST` | What runs after an outage. The other two are `CATCH_UP` and `IGNORE` |
| `catch_up_limit` | 10 | For `CATCH_UP`: how many jobs at most, 1 to 1,000 |
| `grace_seconds` | 60 | How far it may be behind before that counts as an outage. Less than 5 counts as 5 |
| `enabled` | `true` | Switched off, it's never due |

An expression that is never due, such as `0 0 0 30 2 *` for the 30th of February, is refused with `INVALID_CRON`.

*What a `PATCH` does to the next run.* With another `cron_expr` or `timezone`, and when it's switched on again, the
schedule begins anew: the next run is the first one from now on. A schedule that was off for a month doesn't run the
month. Every other change leaves `next_run_at` alone, and so does an expression that is what it was already. If the
schedule is behind at that moment, it stays behind, and the new policy decides about it. The `PATCH` locks the row, so
if a scheduler is just at it, the `PATCH` waits these few milliseconds and then changes what the scheduler leaves
behind. A scheduler never waits, it steps over the row. That makes switching off exact, unlike the pause of a queue:
once the answer is there, no due time creates a job any more.

*The two days on which the clocks change.* An expression means what the clock on the wall shows, on those days too. In
Berlin in 2027:

| `timezone` `Europe/Berlin` | 28 March, 2:00 to 3:00 is missing | 31 October, 2:00 to 3:00 comes twice |
|---|---|---|
| `0 30 2 * * *`, daily at half past two | **Doesn't run at all** | **Runs twice**, an hour apart |
| `0 0 3 * * *`, daily at three | Once | Once |
| `0 */30 * * * *`, every half hour | 46 times, always 30 minutes apart | 50 times, always 30 minutes apart |

**So for a daily job that has to run once every day, take `UTC`, or an hour that is there once.** In most time zones
with summer time that's any hour but one and two at night. `Asia/Kolkata` has no summer time, and neither does UTC.

This is what Spring's `CronExpression` does, and TaskRelay leaves it at that. The plan had suggested another rule: a
time that doesn't exist runs at the next one that does, and one that's there twice runs once. For the job at half past
two that would be right. For the one every half hour it would be wrong: an hour of October without a run, though an hour
has passed. To tell the two apart, one has to know whether the hour in the expression is a number or a star, and what to
do with `0 0 1-4 * * *` or `0 30 */2 * * *`. The library doesn't tell, and a rule that's right for most expressions is
worse to live with than one that can be said in a sentence. If the second run in October hurts, let the scheduled job be
a small one that enqueues the real one with the date in its `enqueue_key`. That doesn't bring back the missing one in
March.

*A trigger* runs the schedule by hand, whether it's switched on or not, and even if its expression makes no sense. Its
due times stay as they are. The job is recorded for the second it's in, like a due time, and a schedule has one run per
second at most. So these three are the same run, and get the same job:

- Two triggers in one second. The second one is answered with `200`, `"deduplicated": true` and the job of the first.
- A trigger in the second of a due time that has already been dealt with. Again `200`, with the job of the due time.
- A due time in the second of a trigger. The trigger has been answered with `202`, and the scheduler finds the second
  taken and goes on to the next one. If somebody triggers the job of two o'clock at two o'clock, it runs once and not
  twice. The same goes for the first due time of an outage: it has run, and what is skipped begins with the next one. A
  trigger later in an outage is a run of its own, and the gap's `skipped_count` still counts its second.

This isn't an `Idempotency-Key`. A client that repeats a trigger two seconds later gets a second job.

*A schedule with a problem* can only come from SQL, because the API refuses it. `GET` shows what's wrong with it in
`problem`, which is `null` otherwise. It can always be switched off. Every other change has to leave a schedule that
makes sense.

```
POST /v1/schedules
{"name": "morning-report", "cron_expr": "0 0 9 * * MON-FRI", "timezone": "Asia/Kolkata", "job_type": "effect"}

201 Created
{"id": 3, "name": "morning-report", "cron_expr": "0 0 9 * * MON-FRI", "timezone": "Asia/Kolkata", "queue": "default",
 "job_type": "effect", "missed_run_policy": "SKIP_TO_LATEST", "catch_up_limit": 10, "grace_seconds": 60, "enabled": true,
 "next_run_at": "2027-01-13T03:30:00Z", "problem": null, "created_at": "2027-01-12T09:00:00Z", "payload": {}}

POST /v1/schedules/3/trigger

202 Accepted
{"job_id": 8813, "scheduled_for": "2027-01-12T09:04:11Z", "deduplicated": false}
```

`GET /v1/schedules/3` adds `runs`, the newest first. Each is a due time with its job, or a gap of due times that were
skipped after an outage:

```
{"scheduled_for": "2027-01-04T03:30:00Z", "outcome": "SKIPPED_MISSED", "job_id": null,
 "skipped_to": "2027-01-11T03:30:00Z", "skipped_count": 6}
```

**The same `Idempotency-Key` twice.** Same type and payload: the first job comes back with `200`, whatever state it's
in. A different type or payload: `422 IDEMPOTENCY_KEY_REUSED`, as in LedgerCore. (The plan's error list doesn't have
this case. Returning the old job would tell the caller its new job exists when it doesn't.) A `dedupe_key` is not
compared: it means "something for this key is already pending", and that's the answer.

**A key lives as long as its job.** A job is deleted 7 days after it has finished (`taskrelay.retention.keep-jobs`), and
its `Idempotency-Key` with it. Then the same request creates a new job, and `GET /v1/jobs/{id}` says `404` for the old
one. So a client may repeat a request for as long as the retention is, counted from the end of the job, and no longer. A
dead job is never deleted, and keeps its key.

| HTTP | `code` | Meaning |
|---|---|---|
| 400 | `INVALID_REQUEST`, `INVALID_PRIORITY`, `INVALID_CRON`, `INVALID_TIMEZONE` | Bad input |
| 401 | `UNAUTHENTICATED` | Missing or wrong token |
| 404 | `JOB_NOT_FOUND`, `QUEUE_NOT_FOUND`, `SCHEDULE_NOT_FOUND` | |
| 409 | `JOB_NOT_CANCELLABLE`, `JOB_NOT_DEAD`, `DEDUPE_KEY_TAKEN`, `SCHEDULE_NAME_TAKEN` | The job is in another state, a newer one has its key, or another schedule has the name |
| 413 | `PAYLOAD_TOO_LARGE` | |
| 422 | `IDEMPOTENCY_KEY_REUSED`, `UNKNOWN_JOB_TYPE` | The key belongs to another job; no handler has that name |
| 500 | `INTERNAL` | A bug |
| 503 | `TRY_AGAIN` | The database is unavailable or too busy; the same request can be sent again |

Four codes come with more than words: `JOB_NOT_CANCELLABLE` and `JOB_NOT_DEAD` with `status_of_job`, and
`DEDUPE_KEY_TAKEN` and `IDEMPOTENCY_KEY_REUSED` with `other_job_id`, the job in the way. What Spring refuses by itself,
such as a path that doesn't exist or a method it doesn't support, is a problem with a `code` too: the name of its HTTP
status, `NOT_FOUND` or `METHOD_NOT_ALLOWED`. `TRY_AGAIN` also covers a statement that waited for more than 5 s, for
example for another producer that holds the same key in an open transaction.

`UNKNOWN_JOB_TYPE` exists because a misspelt type would otherwise be claimed, given back and claimed again every 30
seconds without end. The API can check: it runs the same image as the workers.

```
POST /v1/jobs
Authorization: Bearer ...
Idempotency-Key: 1b4e28ba-2fa1-11d2-883f-0016d3cca427
{"type": "effect", "payload": {"n": 42}, "priority": 5, "serialization_key": "acct-9"}

201 Created
{"id": 8812, "queue": "default", "type": "effect", "status": "queued", "run_at": "2027-01-12T09:00:00Z",
 "max_attempts": 20, "deduplicated": false}
```

**From Java.** `JobClient.enqueue(connection, spec)` runs on the caller's own connection, so the job exists if and only
if the caller's transaction commits. This is the main reason to keep a queue in the database. `QueueAdmin` does what the
endpoints for queues do, and `ScheduleAdmin` what those for schedules do; they only translate.

## 7. Concurrency plan

**One job, start to finish**

```
enqueue    INSERT ... ON CONFLICT DO NOTHING RETURNING id           the caller's transaction, or one of its own
claim      one statement, one short transaction:
             pick up to <free slots> ready jobs, FOR NO KEY UPDATE SKIP LOCKED
             status = running, attempts + 1, new lease_token, lease_until = now() + the queue's lease
             insert the attempt row
run        the handler, on a slot thread. No transaction is held for the claim
heartbeat  every lease/3: lease_until = now() + lease WHERE lease_token = mine          0 rows: lease lost
complete   transactional handler: BEGIN; the handler's SQL; complete (fenced); close the attempt; COMMIT
             0 rows from complete: ROLLBACK, and the effect goes with it
           plain handler: the effect has happened; then complete (fenced) and close the attempt, in one transaction
fail       fail (fenced) and close the attempt, in one transaction: back to queued with backoff, or dead
reap       every 5 s on every node: running jobs with lease_until < now(), FOR NO KEY UPDATE SKIP LOCKED
             close the attempt as lease_expired; back to queued with backoff, or dead
```

**Rules**

1. **The database decides.** A job's status and token are the truth. A worker's memory is a guess that every write
   checks.
2. **The claim is one statement and a few milliseconds.** No transaction stays open for the length of a job. The one
   exception is a transactional handler's own transaction, which should do its slow work before its first SQL
   statement: the driver opens the transaction only then.
3. **Every write after the claim carries the token.** Zero rows means "not mine any more": stop, discard, commit
   nothing.
4. **`complete` is the last statement before COMMIT.** From then on this transaction holds the job's row lock, so the
   reaper can't take the job in between.
5. **A job's status and its attempt row change in one transaction.** Otherwise a crash between the two leaves an open
   attempt on a job that isn't running.
6. **Time belongs to the database.** Leases are computed and compared in SQL. A worker uses its own clock only to
   measure how long ago it last heard from the database, and only to decide when to stop.
7. **`now()` is when a transaction started.** `complete` runs at the end of the handler's transaction, so its
   `finished_at` uses `clock_timestamp()`; otherwise a job would seem to finish before its handler ran. (The plan's
   statement used `now()`.)
8. **Claim only for free slots.** A claimed job waiting in a local queue uses up its lease while nothing happens.
9. **Retries are scheduled, never slept.** A worker holds no slot and no lease during a backoff.
10. **No leader.** Every node reaps and every node runs the scheduler. `SKIP LOCKED` and primary keys make overlap
    harmless, and there's no election to go wrong.
11. **READ COMMITTED everywhere, and no session state.** No session-level advisory locks and no `LISTEN`, so a
    transaction-pooling proxy such as PgBouncer can sit in between.

**What the token protects, and what it doesn't.** On `heartbeat` it's how a zombie finds out. On `fail` it stops a
zombie from requeuing or killing a job someone else is running. On `complete` it makes the late write lose instead of
win. It protects the queue's own rows and, through the shared transaction, a transactional handler's effect. It protects
nothing outside the database.

**The three kinds of handler**

| Handler | What it gets | Why |
|---|---|---|
| Transactional | Exactly-once effect | Its SQL and the fenced `complete` commit or roll back together |
| Plain | At-least-once | A crash or a stall between the effect and `complete` runs it again |
| Plain and idempotent | Effectively once | The effect can happen twice and count once: `ON CONFLICT DO NOTHING`, or a key the receiver honours |

The runner spells out the transactional case in `JobRunner.runTransactional`: begin, the handler, off the heartbeat
list, `complete`, close the attempt, commit; or roll everything back. The connection the handler gets can do everything
except end the transaction or change its isolation level (T-F-38). For a transactional handler the runner holds one
connection from beginning to end. For a plain one it holds none while the handler runs.

**The worker process**

- **Failures:** the error goes into `last_error` and the attempt, cut to 500 characters; the stack trace goes to the
  log. If the commit of a completion fails, nobody can tell whether it arrived. The runner then records a failure as
  usual. If the job was completed, that statement matches nothing, because a completed job has no token; if it wasn't,
  the job is retried. If the database can't be reached for that either, the job waits until its lease ends.
- **Loops:** the poller and everything else that repeats is a `Loop`: one step, run over and over on a thread of its
  own. Nothing a step throws ends it. A poller that died of one bad moment would leave a process that looks healthy and
  does nothing.
- **Slots:** a fixed pool of handler threads (5 by default), without a waiting line. Any exception from a handler means
  retry; `PermanentFailure` means `dead`; an unknown type is given back for 30 s.
- **Poller:** one thread. It claims for the free slots, then polls again at once if it filled them all, otherwise after
  250 ms ± 20%, growing to 1 s while idle. Jobs with and without a serialization key are claimed by separate statements,
  because each has its own index; the two kinds take turns to go first, so neither can starve the other. Priority
  therefore holds within each kind, not across the two. A worker with several queues starts with another one each time,
  for the same reason, and changes the kind once per round of its queues: if both changed every time, two queues would
  fall into step with the two kinds, and one queue's keyed jobs would never come first. If the database fails after some
  jobs of a round were claimed, those are run: dropping them would leave them stuck until their leases end.
- **Heartbeater:** one thread, separate from the handlers so that a busy pool can't starve it. A heartbeat that fails is
  tried again after a tenth of the lease. A job leaves its list before `complete` runs (T-F-29). Because one thread
  serves all jobs, no heartbeat waits for a row lock: the statement takes the lock with `NOWAIT` and is tried again
  soon. (The plan had a `lock_timeout` of 200 ms, which is a session setting or a transaction around every heartbeat.)
- **Self-fencing:** for each job the worker keeps a deadline: the monotonic time just before it sent the last claim or
  heartbeat that succeeded, plus the lease. Past it, the reaper may have acted, so the handler is interrupted. This
  saves wasted work; correctness rests on the token (T-F-32). A second thread watches the deadlines and never touches
  the database. The plan had one thread for both, but if the network goes silent that thread is stuck in a heartbeat at
  the very moment it should notice.
- **A handler that asks gets its answer from the clock.** `isLeaseLost()` first only said what that second thread had
  noticed. When a process wakes up from a freeze, any of its threads may be the first to run. A worker that was stopped
  for 1.7 s with a lease of 1 s, 50 times in the build sandbox, told its handler 15 times that all was well, for up to
  11 ms. And that is when a handler asks, before it does something that can't be undone. Since W5.4 `isLeaseLost()`
  compares the deadline itself, and it was right 50 times out of 50. If the whole machine was suspended, its clock stood
  still and this doesn't help (T-F-32).
- **Limits on the queue's own statements** (T-F-37): 5 s, then PostgreSQL is asked to cancel; if the network is silent
  as well, the driver gives up the connection after 10 to 15 s. Both are needed. If the worker only stopped listening, a
  claim held up by a lock would go through later and take jobs for nobody. If it only asked for the cancellation, one
  lost answer could block the poller for good. With the default lease of 30 s, a heartbeat still gets through in time
  after a connection that died. A handler's own SQL has no limit.
- **Shutdown (SIGTERM):** stop claiming, give the running handlers 20 s (`taskrelay.worker.shutdown-grace`), counted
  from the first moment, and interrupt the rest. A handler that ends with an exception then hasn't failed: its job goes
  back to its old place in the queue, with its attempt. One that returns has done its work, and `PermanentFailure` still
  means `dead`. A handler that is still running 5 s after the interrupt is left behind. Its effect may still happen, so
  its job isn't released: it keeps its lease, which nobody renews any more, until that ends (T-F-25). A handler in the
  middle of a long SQL statement used to belong here too, because the JDBC driver doesn't react to interrupts. Since
  W7.1 its connection is closed after 2 s, and its job is given back like the others.
- **A shutdown is not a lost lease.** Both interrupt the handler, but at a shutdown the job is still this worker's, so
  `isLeaseLost()` stays false, heartbeats go on until the handler has ended, and nothing is written to `last_error`. If
  the lease was lost before, that remains the reason.
- **Time to stop:** a worker needs 25 s at most, so whoever stops it has to wait longer. Compose has
  `stop_grace_period: 30s`; with Docker's default of 10 s it would be killed halfway (T-F-40).
- **A time limit for a handler** (`max_runtime`) is set where the handler is registered, per job type:
  `Worker.on(...).handler("resize_image", Duration.ofMinutes(2), job -> ...)`. The schema has no column for it, because
  it describes the code, not the job. Without one there is no limit. How it works is under "A handler that hangs" below.
- **Reaper:** one thread, every 5 s, up to 500 jobs per pass, and at once again after a full pass. A worker brings its
  own. A process without a worker, such as the API, runs one too. It works on all queues, not only on its worker's.
- **Scheduler:** one thread, once a second, on all schedules. The app starts one in every process, with a worker or
  without. A program that embeds the queue and wants cron starts one beside its worker: `Scheduler.start(dataSource,
  cronParser)`. More under "Cron schedules" below.
- **Purge:** one thread, every 10 minutes, and without a rest as long as there is something to delete. The app starts
  one in every process. More under "Purge" below.
- **Sign of life:** one thread, every 10 s, writes into `workers` that this worker is there. For the metrics only.
- **Connections:** handler threads + 6 (poller, heartbeater, reaper, sign of life, scheduler, purge). The runner never
  holds two at once. The app refuses to start a worker whose pool is smaller.
- **Roles:** `taskrelay.worker.enabled` decides whether a process of the app runs jobs. In Compose the API doesn't, and
  two worker containers do.

**A handler that hangs** (T-F-4). Heartbeats go on as long as the process lives, so a handler that waits for something
that never comes would keep its job for ever. With a limit it doesn't. The time counts from the moment the handler
begins, by the worker's clock, and the thread that watches the leases looks ten times a second. When the time is up:

- *The handler is interrupted, and the log says where it was,* with the stack of its thread. That's usually the answer
  to why it hangs.
- *Its lease isn't renewed any more.* So whatever the handler does, the job is free again after one lease at most.
- *If it ends with an exception,* the job has failed, like after any other exception: the attempt counts, and there's a
  backoff. That happens at once. The plan left the job to the reaper, which would have meant up to a whole lease of
  waiting, and a `last_error` that says the worker is dead. Now it says
  `it ran for longer than its limit of 5 s; the handler ended with java.lang.InterruptedException`.
- *If it returns,* its work is done and counts, as after the interrupt at a shutdown. Throwing it away would only mean
  to do it again.
- *If it does neither,* the job waits until the lease is over and is then taken back. The worker is alive, though, so
  "presumed dead" would be a wrong trail. Right after the interrupt the worker writes the reason into the attempt
  (`note_attempt`), and the reaper repeats it in `last_error`. If the database can't be reached at that moment and for
  the rest of the lease, only the log knows.

*What the handler hears.* `isLeaseLost()` stays false, because the lease isn't lost: what the handler finishes now still
counts. It turns true when the lease ends. A handler that never blocks notices the limit by
`Thread.currentThread().isInterrupted()`, which is true after every interrupt, whatever it was for.

*Three reasons for one interrupt.* The lease is lost, the worker is closing, or the time is up. Two of them can come
together, and they mean different things for the job: a failure, or no failure at all. The first one counts. A handler
that was over its limit before the shutdown has failed. One that reaches its limit while it's being stopped is given
back with its attempt. And once the handler has ended, none of them can come any more: the completion can take as long
as it wants.

*A handler that waits for PostgreSQL* doesn't notice an interrupt, because the driver doesn't. But a transactional
handler's connection is the worker's. If the handler is still there 2 s after an interrupt, for whatever reason it was
interrupted, `Connection.abort` closes the connection under it, and the handler gets an exception within milliseconds.
In the build sandbox that worked in the middle of `pg_sleep`, of a long count, and while waiting for a row lock. A plain
handler that hangs in SQL has a connection of its own that the worker doesn't know, so it needs a `statement_timeout` or
the driver's `socketTimeout`. The same goes for HTTP clients.

*The other end of that connection.* Closing it ended the handler, but not the statement: PostgreSQL went on with it, for
as long as anybody watched, and kept the row locks of the transaction. The same is true when a worker is killed. Then
the job's next attempt waits for the locks of the one before. PostgreSQL can look whether its client is still there
while a statement runs, but it does so only if `client_connection_check_interval` is set (T-F-53). Compose sets it to 5
s.

*A handler that ignores all of that* keeps its slot (T-F-51). Java has no way to end a thread: `Thread.stop` throws
`UnsupportedOperationException` since Java 20, because it used to leave locks open and objects half changed. What can be
ended is the process. So the worker counts: five seconds after its interrupt such a handler is called stuck, the log
says so once, and `Worker.stuckHandlers()` knows how many there are. When every slot is lost, the worker would look
healthy and claim nothing for ever. Then `/actuator/health` says `DOWN`, and whoever watches it can replace the process.
As long as one slot works, it stays `UP`, because a restart would also interrupt the jobs that are fine.

**Enqueue conflicts.** No row back from `enqueue` means one of the two keys is taken. The existing job is looked up,
`enqueue_key` first. The look-up can find nothing: a `dedupe_key` is freed the moment its job finishes, which may be
between the two statements. Then the insert is tried again, five times at most.

Three consequences for producers:

- If another transaction has used the same key and hasn't committed, `enqueue` waits to see what becomes of it. That's
  the unique index at work: the answer depends on whether the other one commits. Transactions that enqueue several keys
  should do it in the same order everywhere, or two of them can deadlock (T-F-36).
- Under REPEATABLE READ or SERIALIZABLE, a key taken after the caller's transaction began raises `40001`, and the caller
  retries its transaction.
- A request with both keys that is absorbed by a `dedupe_key` leaves no trace of its `enqueue_key`. If the client
  retries after that job has finished, a new job is created. That's harmless for work worth a `dedupe_key`, which can be
  done again.

**Replay.** `JobClient.replay(id)` puts a dead job back into the queue, ready at once. `attempts` goes on counting,
because attempt numbers are unique per job and the history has to stay. So `max_attempts` moves up instead, and
`attempts_before` marks where the new budget begins. The plan had no such mark, and two things went wrong without it:

- It granted the *queue's* number of attempts. A job that was enqueued with one attempt, say because a payment must not
  be repeated by itself, got twenty from a single replay. Now a job gets the number it was enqueued with, every time.
- The backoff looked at all attempts since the job was created. After twenty of them the first hiccup of a replayed job
  meant a wait of 34 to 68 minutes. Now the first failure after a replay is a first failure again: one to two seconds.

A dead job doesn't hold its `dedupe_key`, so a newer job may have taken it. Then the unique index refuses the replay,
and the caller gets a `DedupeKeyTakenException` with the id of that job. If it has ended by the time the client looks
for it, the replay is simply tried again, five times at most, like an enqueue. Two replays of one job at the same moment
are one replay: the second waits for the first and then finds a job that isn't dead.

**Bulk replay.** `JobClient.replayDead(queue, limit, spread)` does the same for many, oldest first. The first is ready
at once and the others follow at equal distances, because whatever killed them may not survive all of them together.
(The plan drew each time at random, which leaves clumps and gaps.)

- Jobs whose `dedupe_key` is taken are skipped and stay dead. They don't count towards the limit; otherwise a hundred of
  them at the front would hide every job behind them.
- Each job is a transaction of its own. With one for all, a producer that holds one of the keys in an open transaction
  would hold up the whole call, and with two of them it could deadlock. If a call fails halfway, what has been replayed
  stays replayed, and the next call goes on with the rest.

**Cancel.** `JobClient.cancel(id)` ends a job that is waiting: ready, delayed or between two attempts. It's one
conditional `UPDATE`, as everything is: `WHERE status = 'queued'`. If a claim gets the row first, the cancellation waits
for its few milliseconds and then matches nothing, and the caller hears that the job is `running`. If the cancellation
is first, the claim steps over the row. A running job can't be cancelled: its worker wouldn't know, and would do the
work anyway. (The plan put cancel into week 5 and had no statement for it.)

**The client's own limit.** On a connection of its own, `JobClient` waits 5 s for a statement, like the worker (T-F-37).
Otherwise one producer that holds a key and never commits would hold up every other request with that key, one
connection each, until the pool is empty. On the caller's connection the caller sets the limits.

**Looking at jobs.** `find_job` reads a job and its attempts in one statement, so the two always fit together. The lease
token is in neither: whoever has it can end the job. A list is ordered by id and goes on after the last one, so a page
costs the same wherever it is. It leaves the payloads out, which can be 64 KiB each. Filtering by `dead` uses its index.
Filtering by `queued` may not: with a million finished jobs, finding 50 queued ones read the whole table, 70 to 80 ms in
the build sandbox. An index for it would cost every claim a little, for a request that people make by hand, so there is
none.

**The SQL lives in one file**, `statements.sql` in the core, each statement under a name and with named parameters.
`SqlFile` reads it, `Query` runs one of them. The file is based on the plan's checked statements. Besides `finished_at`
(rule 7) it changes thirteen things: both claims visit one priority after the other (below); a claim reads the lease
length from the queue's row instead of being told; `enqueue` takes the caller's `max_attempts`; a delay is added to the
database's clock instead of the caller's; `claim_keyed` respects a paused queue (the plan's version kept handing out
keyed jobs); `metrics_queues` does the work of two of the plan's statements and reads neither the whole table nor each
finished job (see "Metrics" below); two nodes can purge at once without waiting for each other's jobs, and one job that
can't be deleted doesn't stop the others (see "Purge" above); the reaper repeats what a living worker has noted about
its attempt instead of presuming it dead; `heartbeat` fails at once on a locked row instead of waiting; the claims, the
heartbeat and the reaper lock rows with `FOR NO KEY UPDATE` instead of `FOR UPDATE` (T-F-39); a job that is released at
once keeps its `run_at`, and with it its place in the queue. The plan set it to now, so every deploy would have sent the
jobs it interrupted, which are the long ones, to the end of the line. And a replay counts from the job's own budget (see
"Replay" above).

**What `SKIP LOCKED` doesn't skip.** A claim of jobs without a key never waits for another claim. But a completion
sometimes waits for a stranger's claim, for a millisecond or so. PostgreSQL's statements see the database as it was when
they began. So a claim can still see a job as waiting that somebody else has just taken. It follows the row to its
newest version and locks that one, and only then looks at the status again, finds `running`, and leaves the job out of
its batch. The lock stays until the claim commits, and if the job is done by then, its completion has to wait. It's
harmless: a claim is one statement and never waits for anything itself. The benchmark's look at what sessions wait for
showed it, in the build sandbox 0.4 of about 8 active sessions on average, and `pg_blocking_pids` said whom they waited
for.

Without `SKIP LOCKED` it isn't harmless any more. Then a claim that holds such a lock waits for rows itself, behind
other claims that wait too. With sixteen of them, a completion can be stuck behind the lot until it's cancelled after
its 5 s. The job's work is rolled back and done again a little later. The benchmark's second image does that now and
then. In the build sandbox, with sixteen claimers and every commit slowed down by 2 ms to be like a laptop's, one
completion and 63 claims ended at that limit within 110 s.

**A job is found by its id.** Obvious, but PostgreSQL did something else (W8.3). `complete`, `fail`, `heartbeat` and
`release_lease` say `id = ? AND lease_token = ? AND status = 'running'`, and there is an index of all running jobs, for
the reaper. When the table was analyzed, hardly any job was running, so reading that whole index looked exactly as cheap
as the primary key, and PostgreSQL took it and kept the plan. With twenty jobs running that costs little. With a
transaction held open, the entries of all jobs that have ever run since stay in there, and each completion read 1,349
pages on average, 1.4 ms instead of 0.5. `replay_dead` did the same with the index of the dead jobs. Now they ask for
`status || '' = 'running'`. It means the same, but no index fits it, and what is left is the primary key: 16 pages,
whatever else is going on. `JobByIdTest` looks at the plans.

**One priority after the other.** The claim index is ordered by queue, priority, `run_at` and id. The plan's claim read
it from the top until it had enough ready jobs, and that has a trap. When a type of job with a high priority fails, all
its jobs wait for their next attempt, and they do so in front of everybody else's. Each claim walked past all of them.
So the outage of one type slowed down the types that had nothing to do with it, and the more jobs had failed, the more.

Now the claim finds the highest priority that any waiting job has, takes the ready jobs there, and goes on with the next
lower one if it needs more. Within a priority the ready jobs come first in the index, so it never reads past the first
delayed one. Each priority costs two steps down the index, and there are 21 at most, or as many as somebody has put in
with SQL. It needs no new index and no new column, so enqueuing costs what it did.

Measured in the build sandbox, on two cores: the old and the new build took turns, claim by claim, on one database with
100,000 ready jobs. Average times, without the slowest hundredth:

| | Nothing in front | 100,000 delayed jobs in front | 1,000,000 in front |
|---|---|---|---|
| `claim_batch`, 5 jobs | 0.83 → 0.67 ms | 4.4 → 0.65 ms | 46 → 0.87 ms |
| `claim_keyed` | 0.49 → 0.53 ms | 3.5 → 0.55 ms | 49 → 0.77 ms |
| Either of them, nothing ready | 0.15 → 0.16 ms | 3.5 → 0.27 ms | |
| Twelve clients, jobs without a key | 2,500 to 2,700 → 2,500 to 2,900 jobs/s | 800 to 1,200 → 2,600 to 3,200 jobs/s | |
| Twelve clients, jobs with a key | 1,500 to 1,700 → 1,600 to 1,700 jobs/s | 310 to 370 → 1,400 to 1,600 jobs/s | |

The longer statement alone made each claim about 0.05 to 0.1 ms slower. Half of that was planning. PostgreSQL keeps the
plan of a prepared statement if it's no worse than one that knows the parameters, but `LIMIT :batch` left it in the
dark, so it planned `claim_batch` again every time, in the old version too. `Statements` writes the number into the text
now (`SqlStatement.with`). Then there is one text for each number of free slots, each is planned a few times and then
never again, and that saves more than the levels cost. `claim_keyed` has no such parameter, so it had nothing to save,
and it is 0.04 ms slower than it was. A worker always looks for both kinds, and together they are faster.

Rejected: an index that begins with `run_at` (it would have to sort all ready jobs by priority for each claim); a status
or a flag for delayed jobs, which somebody has to clear when their time comes (one more write per retry, and one more
thing that can be late); and reading the priorities from 10 to -10 without looking which exist (a job outside that range
would never run, and nobody would know).

**The front of the claim's index.** Claimed jobs leave the index in their order, and that's the order in which claims
read it. So what every claim meets first are the entries of the jobs that were claimed since the last vacuum. PostgreSQL
marks them as dead, and the next claims don't look at their rows any more, but the pages are still there and have to be
walked past, about 200 entries on each. Only vacuum takes them out.

By default autovacuum looks once a minute and does something when a fifth of the table is dead rows. For a table that
keeps its finished jobs for a week that's far too late. In the build sandbox, with 2 million finished jobs and four
workers that do nothing else for 150 s:

| | Jobs/s | PostgreSQL's CPU time per job |
|---|---|---|
| The defaults | 1,820, and still sinking: a claim read 3,162 pages in the end | 0.82 ms |
| It looks every 10 s | 2,061 | 0.73 ms |
| It comes after 50,000 dead rows | 2,212 | 0.61 ms |
| Both | 2,466 | 0.55 ms |
| Both, and after 20,000 dead rows | 2,635 | 0.50 ms |

So V8 sets 20,000 for the table, and `docker-compose.yml` has `autovacuum_naptime=10s`, which PostgreSQL only knows for
the whole server. The price is that each vacuum reads all indexes of the table. It takes its time over that, on purpose,
and with six million finished jobs it was still worth it.

*One more default was in the way.* When fewer than 2 % of a table's pages have dead rows, vacuum leaves the indexes
alone. With six million finished jobs, every second vacuum did that, and the claims went on getting slower, up to 1,292
pages. `vacuum_index_cleanup = on` ends that: 548 at most.

**A plan that was made while the table was small.** PostgreSQL keeps the plan of a statement until the table is analyzed
again, and for a table with a handful of rows the best plan is to read all of it. The case that hurts: a queue with 60
jobs, workers that have been polling it, and then 200,000 jobs at once. It wasn't `claim_batch` that suffered but the
look for keyed jobs, which every worker makes although there are none: 10 to 14 ms each instead of 0.03, and less than
half of the rate for 40 s, until autovacuum came by. With a look every 10 s it's over within 10 s. A program that
notices by itself that its plans are old would be a second autovacuum, so there is none. Whoever runs the queue on a
PostgreSQL of their own should set `autovacuum_naptime` there, or run `ANALYZE jobs` after a big load.

*Compiled plans.* With large tables PostgreSQL may compile a plan before it runs it, which takes longer than most of
these statements. All 49 statements were looked at with 4 million jobs, analyzed and not: only `metrics_queues` and
`list_queues` get there, and both have run without it since week 7.

**A transaction that stays open** (T-F-16). The most dangerous thing for a queue in PostgreSQL is a session that
somebody has forgotten, with a transaction open. It's enough if it has written one row in any table, or read one in
REPEATABLE READ. (In READ COMMITTED, one that has only read and does nothing now is harmless.) Vacuum may not remove any
row that this transaction could still want to see, so from then on the entries of all claimed jobs stay at the front of
the claim's index. Each claim begins there and looks at every one of them, twice, before it finds a job. So the rate
doesn't drop once, it goes on sinking: twice as many jobs done since then, twice as long a claim. In the build sandbox
it went from 1,350 to 360 jobs/s within 95 s, and a claim from 2 to 26 ms. Seconds after the transaction had ended it
was back.

Two things about that curve would be puzzling without an explanation:

- *It can rise while the transaction is still open.* What died before the transaction began can be removed. So the first
  vacuum after it clears away what the time before has left, and the claims get faster once. The second one finds
  nothing.
- *The limit works after a minute.* `docker-compose.yml` sets `idle_in_transaction_session_timeout` to 60 s, and then
  PostgreSQL ends the session. The benchmark shows all three: nobody holds a transaction, somebody does and has switched
  the limit off for the session, and somebody does and runs into it.

**PostgreSQL's memory.** `docker-compose.yml` gave its container 512 MB, and that was too little once (W8.5): four
workers with 11 connections each, a table of six million jobs, and the kernel killed one of PostgreSQL's processes.
PostgreSQL then ends all sessions and starts again. The queue survives that, as it survives everything, but nobody
should have to rely on it. It's 1 GB now. Docker's 64 MB of shared memory were too few as well: a `VACUUM jobs` by hand
cleans several large indexes at once and ended with "could not resize shared memory segment". It's 256 MB now.
Autovacuum never does that, and `verify.sql` got by, also with four million jobs.

**Keyed claims.** `claim_keyed` takes one job whose key has nothing running. Two workers can still pick two jobs of one
key at the same moment; the unique index refuses the second with SQLSTATE `23505`, and that worker tries again, three
times at most before it leaves the keyed jobs to the others until its next poll. That happens all the
time: twelve workers that shared 300 jobs of five keys lost 38 to 72 such races in the build sandbox, where two
claims at the same moment always wanted the same key, and 3 to 13 where they usually didn't. A lost race costs one short
statement.

**Cron schedules.** Every process runs a `Scheduler`, whatever its role: a loop that looks once a second. Each step
takes one schedule, the one that has been due for the longest time, in one transaction:

```
schedule_due         lock its row, FOR UPDATE SKIP LOCKED. The database's now() is the only clock
                     which due times have passed since next_run_at? The policy says which of them run
schedule_run_record  one row for the due times that are skipped, however many; one for each that runs
enqueue, _link       if that row was new: the job, and its id in the row
schedule_advance     next_run_at = the next due time
```

Then the next step at once, and after the last one a second's rest. A scheduler that dies halfway leaves nothing behind,
and the next one that looks does the whole step. Cron arithmetic is Spring's `CronExpression`. The core has no Spring,
so it sees only two small interfaces, `CronParser` and `CronTimes`, which the app implements in `SpringCron`.

*Why there is no leader.* Two schedulers can't have the same schedule at the same time, because of the row lock. If they
could, the primary key of `schedule_runs` would let only one of them write down a due time, and only that one enqueues
the job. Both are there for free. A leader would have to be elected, and somebody would have to notice when it falls
silent.

*One schedule per transaction.* The plan had up to 50 in one. Then a single row that can't be dealt with, say one whose
cron expression begins with second 61, written with SQL, rolls back the other 49, a second later again, and so on for
ever. Now it fails alone, is stepped over until all others had their turn, and is tried again a second later. It stays
enabled, and stays overdue. The scheduler doesn't switch it off: during a deploy an old process may not understand what
a new one has written, and one process shouldn't decide for all. It's easy to find: the log says once what's wrong with
it, the API shows it as the schedule's `problem`, and `v_overdue_schedules` in `scripts/verify.sql` lists it. In the
build sandbox a schedule takes about 2 ms, so one process can start some 400 a second. With 10,000 daily ones at
midnight, the last job comes some 20 seconds late.

*What "missed" means.* Schedulers look once a second, so every due time is found a little late, and that isn't an
outage. The plan called a due time missed if it was older than `grace_seconds`, one by one, and design.md had yet
another rule. Now there is one question: **is the schedule more than `grace_seconds` behind?** That is the age of its
oldest due time that hasn't been dealt with.

- *No:* everything that's due runs, whatever the policy. With the default of 60 s, a schedule that fires every second
  doesn't lose a due time because of a late look, a slow database or a deploy.
- *Yes:* it was an outage, and the policy decides about all that has become due until now:

| Policy | What runs after an outage | For |
|---|---|---|
| `SKIP_TO_LATEST` (default) | Only the newest due time, however old it is | Work that is about the present: a clean-up, a digest |
| `CATCH_UP` | The newest `catch_up_limit` due times, a job each, oldest first | Work that belongs to its hour: hourly sums |
| `IGNORE` | Only what is at most `grace_seconds` old, and that may be nothing | Work that is worse late than never: "the shop opens in five minutes" |

As an example, every second, with a `grace_seconds` of 60 and a `catch_up_limit` of 10. A scheduler looks half a second
after a due time, and the oldest one that nobody has dealt with was so long before that:

| | `SKIP_TO_LATEST` | `CATCH_UP` | `IGNORE` |
|---|---|---|---|
| 1 s | 2 run | 2 run | 2 run |
| 59 s | 60 run | 60 run | 60 run |
| 2 minutes | 1 runs, 120 skipped | 10 run, 111 skipped | 60 run, 61 skipped |
| A week | 1 runs, 604,800 skipped | 10 run, 604,791 skipped | 60 run, 604,741 skipped |

So for a schedule that fires often, the grace is also how many jobs can come at once. If that's too many, make it
smaller. Less than 5 s counts as 5 s, because a scheduler can't be more punctual than its own beat. Without that,
`IGNORE` with a grace of 0, which the table allows, would never run anything.

*The policy holds for the whole outage.* The plan looked at 10,000 due times per tick at most and applied the policy to
each such piece. After a week, a schedule that fires every second would have got 61 jobs from `SKIP_TO_LATEST`. Now the
newest due times are looked for from the end: the last minute, the last two, the last four, until there are enough. That
takes the same few steps after an hour and after a thousand years. No step enqueues more than 100 jobs, so that no
transaction gets long. If there are more, the rest is still due, and the next step goes on with it.

*What is skipped is one row,* from `scheduled_for` to `skipped_to`, with the number of due times in it (V5). A week of a
schedule that fires every second, measured in the build sandbox:

| How the 604,800 skipped due times are written down | Time | Space |
|---|---|---|
| One `INSERT` each, as in the plan | about 105 s, in one transaction (computed from 20,000) | 58 MB |
| All in one `INSERT` | 4.3 s, with a limit of 5 s per statement | 58 MB |
| One row for the gap | the whole step takes 0.2 s, nearly all of it for counting | 1 row |

Counting stops at a million, which is 11 days. Beyond that `skipped_count` is NULL, "too many to count".

*What a schedule doesn't look at.* It enqueues, and that's all.

- *If the last run is still going,* the next job is enqueued all the same, and with a free slot it runs beside the first
  one. If that must not be, let the scheduled job be a small one that enqueues the real one with a `dedupe_key` or a
  `serialization_key`.
- *If the queue is paused,* the due times go on becoming jobs. Nothing is missed, so no policy applies, and when the
  queue is resumed they all start: 24 after a day of an hourly schedule, 86,400 after a day of one that fires every
  second. For a long pause, switch the schedule off as well.

*If `next_run_at` is moved back by hand,* what has run doesn't run again, because the rows are still there. If it's set
to a time that isn't a due time of the expression, the next one that is counts.

**Purge.** Finished jobs are deleted after 7 days, with their attempts. So are the runs of schedules, and the rows of
workers that nobody has heard of for a day. Every process does it, and none is the leader: two that look at the same
moment step over each other's rows. It can be switched off (`taskrelay.retention.enabled`). Dead jobs are never purged.
They wait for somebody who looks at them.

*It keeps up.* The plan deleted 5,000 jobs every ten minutes. That's 8 per second, and in its last chaos run the queue
did 240 per second. Here a round goes on at once after each full batch, until nothing is left. Each batch is one short
transaction.

*The first round on an old database* begins as soon as the process has started, and deletes everything that's too old by
then. In the build sandbox that was a million jobs in 25 s, on two cores, while four clients went on enqueuing, claiming
and completing. In the minute in which it happened they did 965 jobs per second instead of 1,200 to 1,300, and of their
claims the slowest hundredth took 5 ms instead of 3. Whoever wants to keep the old jobs has to switch the purge off
before the update.

*A job that can't be deleted.* If a table of the application refers to `jobs` and says nothing about deletion,
PostgreSQL refuses to delete a job that is in it, and because a batch is one statement, it refuses the whole batch. The
plan's purge would then have failed at the same batch for ever, and nobody would have noticed before the disk was full.
This is no odd case: with `payments.job_id REFERENCES jobs`, it's every job that was ever paid for. So:

- *What other tables need is known before.* The function `jobs_in_use` asks PostgreSQL's catalog for foreign keys of
  this kind and looks into those tables. Such jobs are left out. Without such a table it takes a millisecond per batch.
- *Whatever else goes wrong* makes the batch smaller: half of it, a quarter, until the job that is to blame is alone.
  Then it's stepped over, and the batches grow again. That covers a trigger that refuses, a row that somebody has
  locked, and a batch that takes longer than the 5 s of a statement.
- *A round deals with each job once.* The next batch begins after the last job of the one before, whether that was
  deleted or not. A thousand refusals end the round, because each costs a statement that fails.
- *Somebody can see it.* The log says how many jobs are kept and why, once for each reason.

A foreign key with `ON DELETE CASCADE` or `SET NULL` needs an index on its column. Without one PostgreSQL reads the
whole table for each job it deletes.

*Dead jobs are in the way, but only once.* The index for the purge, `jobs_finished_idx`, also has the dead jobs. With
300,000 old ones a look at the index takes 34 to 48 ms, because it reads them all before it finds a job to delete. Once
per round that's nothing. Once per batch it would have been a third of the work, and because each batch begins after the
one before, it isn't. An index without the dead jobs would save those milliseconds every ten minutes, and building it
would hold up every enqueue and every claim meanwhile. It isn't worth a migration.

*Runs of schedules.* The row is what keeps a due time from firing twice, so an old one may only go if its due time can't
come again: it has to be before `next_run_at`, and before the current second, in which somebody may just have triggered
the schedule by hand. Each schedule keeps its newest hundred rows, whatever their age, or a monthly one would have no
history. A gap counts from its last due time. No index is needed. Within a schedule the primary key is in the order of
time, so the purge goes from schedule to schedule: 14 ms for 5,000 rows, and 58 ms for a thousand schedules with nothing
to delete. One thing changes for somebody who sets `next_run_at` back by hand. What has run doesn't run again, but only
as far back as the rows go.

*The queries have to know about it.* A job that was purged and one that got lost look the same: they aren't there. Until
W7.2 `v_effect_without_success` would have reported every purged job, and `v_schedule_runs_linked` looked at the last
day only, and believed that no job is purged sooner. So the purge writes into `purged_jobs`, in the same statement that
deletes the jobs, when the newest of them had finished. Nothing that finished later was purged. If the job of a later
effect is missing, or that of a later slot, it's reported. That's stricter than before: a slot of three days ago that
has lost its job is noticed now, and if nothing was ever purged, every missing job is. What the queries can't see is a
job that got lost and would have been purged by now anyway.

**Metrics** (W7.3). [metrics.md](metrics.md) lists them and says what each is good for. This is how they come about.

*The core has an interface, `QueueEvents`, and no Micrometer.* It says what has happened: a claim, the end of an
attempt, a lease that expired, a write that was refused. The app's `QueueMetrics` turns that into counters. Everything
is told after the commit. A counter that is ahead of the database because of a rollback would never come back. One that
is behind, because the process was killed in between, is rare and harmless (metrics.md has the list).

*Whatever is behind the interface, no job suffers.* It's called on the threads that renew the leases and complete the
jobs. What it throws is caught and logged once. It must not block, and nothing can protect the queue from that, so the
interface says it.

*What the whole database knows comes from one process.* The depth of a queue is the same whoever asks. If every worker
reported it, `sum()` would multiply it. So `DatabaseGauges` runs only in a process without a worker. It asks every 5 s
in a loop of its own, and a scrape reads what it has found. So ten people who look at the dashboard cost the database
nothing, and a scrape needs no connection. If the database is down or a look hangs, the numbers become `NaN` after 15 s
at most.

*What "ready" means.* A paused queue has no ready jobs: somebody has decided that they wait, and an alarm would tell
them what they know. That it's paused is a number of its own. A job whose serialization key is busy is ready. The claim
would skip it, but nobody has decided that, and a hot key with a deep backlog is just what one wants to hear about
(T-F-28).

*The statement.* The plan had one for the depth and one for the oldest ready job. The second read the whole table, to
find out that nothing was waiting: 53 to 90 ms with 1.3 million jobs in the build sandbox. `metrics_queues` answers both
at once, with a row for every queue, also for an empty one. For the oldest it goes from one priority to the next, like
the claim, and reads one job in each, which takes about 2 ms with 22 queues. Counting is what costs: with 200,000 jobs
waiting and 300,000 dead ones the whole statement took 83 ms, every five seconds, in one process. If that's too much,
ask less often (`taskrelay.metrics.every`).

*It was slow at first, and only under load.* A comparison with the code before week 7 showed that PostgreSQL used 9 %
more CPU time. Each look took 0.5 to 1 s, and nearly all of that was spent compiling the plan to machine code.
PostgreSQL does that for plans that look expensive, and this one did: nobody ever analyzes a table as small as `queues`,
so it guessed a thousand queues, and counted jobs for each. `without_jit` switches that off for this one transaction,
and then the difference was gone. The numbers are in STATUS.md. `list_queues`, which is behind `GET /v1/queues` since
week 5, had the same problem, and nobody had noticed (W7.5). With 100,000 jobs waiting it took 0.11 to 0.15 s, and now
it's 0.03 s.

*Counting had a price too,* and only young workers paid it. The first version put each counter together again for every
job, and passed each call through a `java.lang.reflect.Proxy`. Once the JVM has compiled that it costs nothing. Before,
the first 2,500 jobs of a worker cost 4.2 s of CPU time instead of 3.7 s. `chaos.sh` noticed, because 39 workers start
there within six minutes and none gets old. The counters are kept in a map now, `Guarded` is written by hand, and it's
3.5 s. What is left is the start: 9.1 s of CPU time until a worker is ready, and 8.6 s before week 7, because the library
for Prometheus has many classes to load. (Build sandbox, five workers each.)

*A worker's sign of life* has a thread and a connection of its own. The plan had it beside the heartbeats. Then a lock
on the table `workers`, which is only there for the dashboard, could have cost jobs their leases. It also says goodbye
there: a worker that closes waits one second for it at most. One that is killed says nothing and counts for up to half a
minute more.

*Labels have a limit.* Types and names of schedules are made up by callers, and each value is a time series in this
process and in Prometheus, for ever. So `type` is one of those that have a handler, `queue` has 100 values at most, and
the rest are `other`. The worst one would have been the counter of unknown types, which hears of every typing mistake.
It has only the queue, and the log has the type.

*No token.* Prometheus should need none, and there is nothing from a single job in it. It's on the same port as the
health check, which Compose publishes on this machine only.

**The dashboard** (W7.4) is Prometheus and Grafana in Compose, behind the profile `metrics`, so that a plain `docker
compose up` stays as it is. The plan's versions, Prometheus 2.55.0 and Grafana 11.2.0, are old by now, so it's 3.17.0
and 13.4.1, each with its full number, because a tag like `latest` would be something else next month. Both ports are
open on this machine only.

- *All of it comes from files:* the data source, the dashboard, and whom Prometheus asks. Nobody can log in, and there's
  no admin with a well-known password.
- *The names fit a window of 1280 pixels with Grafana's menu open* (W8.6). That's what is left of a laptop's screen when
  Windows makes everything larger. A small tile has 45 pixels for its title then, so there the name stands in the tile
  itself, where it scales with the number.
- *Workers are found by DNS.* Compose's DNS has an address for each container of a service. Prometheus asks it every 5
  s, so a killed worker is forgotten and a new one is found.
- *What each process counts is added up, first the rate and then the sum.* `rate` knows what a new beginning at zero is,
  but only for one process. *What the database says is never added up,* but the highest is taken. A test reads each
  query of the dashboard and checks both (`ScrapeTest.theDashboardAddsUpOnlyWhatEachProcessCountsForItself`).
- *A number that is missing is red.* In the first version "no answer" was green, because no value counted as less than
  the first threshold.
- *What gets lost with a worker:* what it has counted since the last scrape, 5 s at most, and what the new one counts
  before its first, up to 10 s. In a chaos run in the build sandbox, 27 workers died within four minutes, and Prometheus
  had seen 87 % of the 45,000 successes and 76 % of the 117 expired leases. With workers that live for hours nothing of
  that can be noticed. So the dashboard is for seeing that something happens, and roughly how much, and `verify.sql` is
  for whether all is right.
- *To watch it while workers die:* `scripts/chaos.sh --dashboard`.

**Deleting a schedule** deletes the record of its runs with it (a foreign key refuses it otherwise). The jobs it created
stay. A schedule that fires every second has 86,400 runs a day, and after some months they can't be deleted within the 5
s that a statement has. So they go in pieces of 100,000, the oldest first, each in a transaction of its own, and the
last piece together with the schedule. If that fails halfway, a part of the history is gone, and the schedule is still
there and goes on as before.

## 8. Test plan

Fast to slow. Everything except the `SIGKILL` run and the benchmarks runs on CI at every push.

On CI that's two jobs side by side. `chaos-and-mutants` runs the test classes with one of the JUnit tags `chaos` and
`mutants`, and `test` runs everything that has neither, and builds the image. Both read the tags from one line in
`ci.yml`, so a test can't fall between them: if the line or a tag is wrong, `test` runs that class as well. On a laptop
`./mvnw verify` runs everything.

**Conventions.** Tests run against a real PostgreSQL 16 started by Testcontainers, never H2: this project is about how
PostgreSQL locks rows, so passing on another database would prove nothing. One container serves the whole run. Each test
class gets a database of its own, because the invariant queries look at whole tables; within it, each test uses its own
queue. No test sleeps through a real backoff: it sets `run_at = now()`. Leases are 1 s where a test needs one to expire
and long everywhere else, so a slow machine can't expire one by accident.

1. **Unit tests, no Docker.** The SQL file reader and its named parameters; missed-run policies as a table, up to an
   outage of a thousand years; cron times including both daylight-saving days; the self-fencing deadline with a fake
   clock; slot accounting; payload limits.
2. **Schema tests (P4).** Every status move, allowed and refused; each CHECK; each unique index; the cascade and the
   `SET NULL` on purge; the windows of `retry_delay`.
3. **Statement tests (P4).** At least one per named statement, and a check that no statement goes unexecuted. They
   include the deterministic zombie: a 1 s lease expires, the reaper acts, a second worker claims, and everything the
   first worker then tries returns no row and changes nothing. They were written together with the statements, not
   before them: `main` stays green at every commit, so each test was seen failing by breaking the SQL instead.
   `ClaimCostTest` (W5.2) puts 20,000 delayed jobs in front of the ready ones and counts what the claims read, in pages
   and not in milliseconds, because pages are the same on every machine.
4. **Worker tests.** Real threads: success, retry, permanent failure, a job that outlives three leases by heartbeat, a
   zombie whose effect rolls back (a whole worker, cut off from the database until another one has its job), a lost
   lease that interrupts, shutdown, a handler that ignores the interrupt, an unknown type, slot discipline,
   `max_runtime`.
5. **Concurrency tests.** 20,000 jobs and 16 workers, each job claimed once (W1.3); the order in which one slot and
   twelve workers start jobs of 21 priorities (W5.1); a claim held up in the middle while its queue is paused (W5.1);
   five keys, 300 jobs and 12 workers, with the handlers' own times and the lost races counted (W5.3); a worker that
   freezes with a keyed job and wakes up while the next one is at work (W5.3); 16 threads enqueuing one key. And three
   schedulers that look again and again without a rest, so that all of them want every due time in the moment it comes
   (`CompetingSchedulersTest`, W6.4). Ten schedules fire every second and are two minutes behind, once with each policy.
   Afterwards every second from the first to the last is accounted for, once. The same race with a protection taken away
   shows what each is worth. Without the row lock and without the primary key, one at a time, not one job was too many.
   Without both, in the build sandbox, some 120 due times got 70 to 232 jobs too many, up to two for each. And a
   scheduler whose connection is ended before each of the ten things it tells the database in a step: nothing of the
   step is left, and the next one does it.
6. **Chaos.** In the build (W4.1): 12 real workers, 3,000 jobs, a 1 s lease; per run of a handler about 2% vanish
   holding the claim, 2% stall past the lease, 5% fail. Once with each kind of handler, then all the queries. The
   transactional and the idempotent handler must be clean; the plain one must be flagged. Five things make the result
   mean something:

   - *A worker dies or freezes as a whole.* Each has one slot and reaches the database through a cable of its own. Cut,
     no heartbeat gets through either, as in a process that hangs. Closed, PostgreSQL sees what it sees after a
     `SIGKILL`: connections that end in the middle of a transaction. Since W7.1 a worker closes the connection of a
     handler that goes on for 2 s after its lease was lost. A frozen process can't, so a frozen worker in the tests doesn't
     either (`Hooks.withoutAbortWhile`). Otherwise the zombie fails before it comes to its completion, and nobody tries the
     token there: on a slow machine, `MutantsTest` missed M1 because of that.
   - *The plan is known.* What happens to a run of a handler follows from the seed, the job and the attempt. So the
     history can be compared with the plan: every planned crash has to end as `lease_expired` and every stall as
     `fenced`, and there have to be some of each. The seed is printed, and `-Dchaos.seed=...` repeats the plan.
   - *The jobs are counted.* No query can see a job that was deleted, so the ids in the table are compared with the ids
     that were enqueued.
   - *Producers and workers overlap.* A retried job goes to the end of the line. If all jobs were there from the start,
     that would be the end of the run, and a zombie would hardly ever meet the worker that took its place.
   - *A third of the jobs have a serialization key,* one of 25 (W5.3). Four jobs of one key come in a row, so that the
     workers really reach for the same key at the same moment. At the end no job is running, so a query can't say any
     more whether two of one key ever were. The handlers write down when they begin and end. Two of one key may only
     be there together if the first one's worker has lost its lease, and in every run some are, or there would be
     nothing to check. The transactional handler also counts the jobs of its key by reading a number, adding one and
     writing it back. If two of them had ever committed side by side, a number would be too low.
   - *One reaper never freezes*, like the one in the API's process. A frozen worker in this test sleeps until its job
     has been taken away. Now and then all twelve were frozen at once, and nobody was left to do that: about one run
     in 25 hung for two minutes. In production it's the same: if every process with a reaper is silent, nothing is
     taken back.

   Every night, and on demand (W4.4): `scripts/chaos.sh` against Compose, with 100,000 jobs, four worker containers of
   five threads, 20 `SIGKILL`s and five poison pills. In the build, workers die where the test wants them to, inside a
   handler; here they are killed from outside, wherever they happen to be. Again it takes some care for the result to
   mean something. Most of it wasn't in the plan's sketch:

   - *Kills follow the work, not the clock.* The sketch killed a random worker every 20 to 60 seconds. A fast machine
     is done with short jobs long before the last of those kills, and they hit workers with nothing to do. Here each
     kill waits until a certain number of jobs are done, a random one, and picks a worker that has jobs running.
   - *The hits are counted*, right after each kill and again at the end: how many attempts of the killed workers never
     came to an end of their own. If it's none, the run fails, because it has proved nothing.
   - *A kill lands between the work and its completion.* The handlers go on for 20 ms after their `INSERT`. So a
     killed worker has usually done the work and not said so, and its transaction has to take the work back.
   - *Poison pills come in the middle, with a higher priority.* A job that is tried again goes to the end of the line.
     Without the priority, a pill's second and third attempts would come after everything else, and kill workers that
     are idle.
   - *A dead worker is replaced by a new container*, not started again. The container's id is part of the worker's
     name, so a new one isn't taken for its predecessor when the hits are counted. The first version left the starting
     to Compose, which now and then brought a dead container back to life. When that one was killed later, the jobs it
     had lost to a poison pill were counted as hits of the kill.
   - *It counts as well as asks.* Every job has to be there, all pills have to be dead after three attempts, and
     nothing else may be. Then `verify.sql`: a row is a failure, and so is an error. Both halves are needed. Against a
     reaper that gives up on a job after its first lost worker, all queries were content, since a dead job with
     a reason is a valid end; only the count was wrong.
   - *It has a database of its own*, in a Compose project of its own. The sketch put its jobs into whatever database
     `docker compose up` was using. After a run that wasn't clean the database is kept, and the next run doesn't start
     until it's told to delete it.

   With `--keys 50`, as every night since W5.3, every second job has one of 50 serialization keys, ten jobs of one key
   in a row. Then the script checks two more things. A kill must have hit a job with a key. And for each key, the work
   that counted must have been done one job after the other: it takes the time at which the effect's transaction
   began, and the time at which its job was completed, both from the database's clock. A killed worker can't wake up,
   so this holds for every kind of handler here. Without the option the run is the same as before, so older numbers
   can be repeated. The ten in a row matter. In the first version the keys took turns, and with the index and the
   condition in the claim taken away, one single job in 1,500 overlapped with another of its key. With luck
   such a run is clean. With ten in a row it was 1,101 of 1,500.

   With `--schedule`, as every night since W6.4, a cron schedule fires every second beside the jobs. The API runs a
   scheduler as well, and nobody kills it, so with this option it's stopped. Every scheduler there is then sits in a
   worker that can be killed at any moment. The schedule's jobs work for 0.9 s, so that one of the workers nearly always
   has one, and the other jobs get a lower priority, or the schedule's would all wait until the end. When the others are
   done the schedule is switched off. Then every second from its first run to its last has to have one run and one job,
   and `next_run_at` has to be one second after the last.

   It has been seen going red. Without the schedule's row lock and without the primary key of `schedule_runs`, 12 of 164
   seconds had two jobs. Schedulers that look once a second don't meet often. Without only one of the two it stayed
   clean. With `--handler effect_plain` it has to, because that handler's work isn't protected. `--sabotage` runs any
   SQL just before the checks, such as deleting one job in 100,000.
7. **Invariant queries** (W3.4). `scripts/verify.sql` is the plan's checked file with four changes. Every row begins
   with the name of its check, so the bare output says what is wrong. A database error ends psql with an error code,
   because otherwise "couldn't look" would read like "found nothing". `v_attempts_consistent` looks at every attempt
   number and not only at the highest: the plan's version accepted attempts numbered 0 and 2. And there is a twelfth
   query, `v_enqueue_key_unique`, for the half of T-INV-6 that had none. A thirteenth, `v_overdue_schedules`, came with
   the scheduler (W6.2). The tests run the same file as psql. Each test
   damages a database of its own and expects one query to notice and the others not to. Since W7.2 the healthy database
   that they start from has a purged job in it, with its effect and its slot.
8. **Mutants**, in `src/test` only (W4.2). Eleven broken copies of statements.sql, each with one mistake. `MutantsTest`
   runs the real tests against each copy, unchanged, and checks this table cell by cell: which layer notices, by which
   test and with which complaint, and which layer doesn't.

   | Mutant | Statement tests | Chaos | Others |
   |---|---|---|---|
   | M1 `complete` ignores the token | caught by the staged zombie | not seen, except by luck | `ZombieWorkerTest` catches it in one of its three tests: when the zombie wakes up while another worker has the job. Once the job is over, its status alone turns the zombie away |
   | M2 `fail` ignores the token | caught by the staged zombie | not seen, except by luck | `ZombieWorkerTest` doesn't: its zombie doesn't fail, it finishes |
   | M3 `heartbeat` ignores the token | caught by the staged zombie | not seen. A frozen worker gives its job up at its own deadline, and one renewal too many does no harm that lasts | `ZombieWorkerTest` doesn't |
   | M4 closing the attempt ignores the token | caught by the staged zombie | not seen | `ZombieWorkerTest` doesn't |
   | M5 the reaper forgives the crash: a job never runs out of attempts | caught | not seen: with 20 attempts nobody comes near the limit | the poison pill catches it |
   | M6 the reaper leaves the attempt open | caught | caught by `v_open_attempts` | – |
   | M7 the claim writes no attempt row | caught | caught by `v_attempts_consistent` | – |
   | M8 a release uses up the attempt | caught | not seen: nobody is shut down in the middle of a job | – |
   | M9 the claim ignores `run_at` | caught | not seen: too early is not wrong | – |
   | M10 the claim ignores a paused queue | caught | not seen: nothing is paused | – |
   | M11 the claim waits for locked rows (no `SKIP LOCKED`) | caught by a test that holds one job's row lock and gives the claim 1 s to take the next job | not seen: the results are right, only slower. `scripts/bench.sh` shows by how much | – |

   No layer is enough alone. The statement tests catch all eleven, because they stage the moment that matters. But they
   call the SQL themselves, so they say nothing about the Java that calls it in earnest. The chaos run does, and of
   these eleven it sees two.

   **Two cells were wrong before the mutants ran**, and both say something about the design:

   - *M4.* The plan expected `v_one_winning_attempt` to notice. It doesn't, because two other things keep a completion
     from closing somebody else's attempt: the statement touches only attempts that are still open, and the reaper closes
     the lost one in the same statement that takes the job back. So there is never more than one open attempt to close.
     The plan's statement had no such condition, and with it the chaos run does notice.
   - *M1.* The plan said that chaos can't see it, because `status = 'running'` lets one completion through and no more.
     True, but it may be the wrong one. If the zombie wakes up while its successor is at work, it ends the job, and then
     has no open attempt to mark as the winner, while the successor's stays open. `v_one_winning_attempt` and
     `v_open_attempts` both report that. In the chaos run it takes luck, as for M2: of eight runs of `ChaosTest` against
     each (in the build sandbox), two noticed M2 and none noticed M1. A catch that takes luck doesn't count, so the run
     used here has none: the plan is always the same, and a stalled worker wakes up only once its job is over.

9. **Metrics** (W7.3). `QueueEventsTest` lets jobs end in every way there is and compares what the core has told with
   the database, for a worker, a reaper, a zombie, a scheduler and the purge. It also looks into the database at the
   moment of each call, and what is told has to be committed. `ScrapeTest` starts an API process and a worker and reads
   what Prometheus would: the sums have to be the database's, every metric that a document or the dashboard names has to
   be there, and nothing from a job may be. The chaos run counts too (`ChaosTest`). Its workers die, but here the
   counters survive them. So the successes and failures of 3,000 jobs have to be counted exactly. Expired leases and
   claims may be a little behind, because a reaper or a claim can be cut off after its commit.

10. **Benchmark** (W8.1). `scripts/bench.sh` runs on a laptop, not on CI, where the numbers would mean nothing. What CI
    checks is that its report can add up, that the methods it traces exist, and that the second image is mutant M11 and
    nothing else (`BenchmarkToolsTest`, `BenchmarkImageTest`). A number is easy to get and hard to trust, so this is
    what it does about that:

    - *A result that is wrong isn't a result.* After every run: are all jobs still there, did each have its effect once,
      does `verify.sql` find anything? The answers stand in every row, added up and not as a median, and one that isn't zero
      ends the script with exit code 1. `--sabotage` runs any SQL before these checks, to see them fail. A job whose
      attempt has failed and that waits for the next one is not lost, though the first version said so (W8.7). Such
      attempts are counted by themselves, and their errors are kept.
    - *Variants take turns.* A round has one run of everything, and three rounds go forwards, backwards and from the middle.
      The same code swings by 20 % within an hour on the build sandbox, and one variant after the other would turn that into
      a result. A cell is the median with the lowest and the highest.
    - *How long a claim takes is exact.* The histogram in `/actuator/prometheus` begins at 1 ms, so it can't say what the
      99th percentile of 0.6 ms is. The JVM's Flight Recorder writes down each call of `claimBatch`, `claimKeyed` and
      `heartbeat` (JEP 520, new in Java 25). It needs no code in the product. In the build sandbox it had 34,503 calls where
      the counter had 34,501, two of them from after the scrape, and the run was no slower with it.
    - *Where it stops, and why.* Next to each rate stands how many CPUs PostgreSQL, the workers and the whole machine used,
      and how much of the time PostgreSQL waited for the disk to confirm a write of its log. Four times a second it also
      asks what PostgreSQL's sessions wait for. Without that, a table of rates explains nothing.
    - *A process has one thread that claims.* Four processes of five threads are four claimers and not twenty, so for `SKIP
      LOCKED` against waiting there are sixteen processes as well. The waiting claim is a second image in which one line of
      `statements.sql` differs, checked with `diff` when it's built. The product has no switch for it.
    - *"0 ms" isn't nothing.* The handler still inserts a row and commits. That's the smallest job that has an effect to
      lose.
    - *End to end needs arrivals.* With a backlog, the time from the enqueue to the end only says how long the backlog is.
      So there jobs arrive one by one at random moments, fewer than the workers could do (`pgbench --rate`).
    - *Bloat takes time, so it's shown over time* (W8.2). With a transaction held open the rate never settles, and an
      average would only say how long the run was. So these runs last 100 s and are reported in steps of 10 s, with the
      claims, the dead rows and the vacuums beside the rate. "A million jobs", as the plan had it, would have been another
      amount of time for each variant.
    - *The first minutes are a case of their own* (W8.2). A table that was analyzed when it had 60 jobs, workers that have
      been polling it, and then many jobs at once: PostgreSQL still has the plans that were best for 60.
    - *The tables are analyzed before a run, and the purge is off.* What the look for the metrics costs, which counts the
      waiting jobs every 5 s, stands in the table with a million of them.
    - *It can be stopped.* A run that is done stays, one that is cut off leaves nothing, and the same command goes on. A run
      in which the clock jumped, because the laptop slept, or whose jobs ran out doesn't count and is repeated. An error
      ends its run and not the others.

## 9. Open questions

- **How often to heartbeat.** A third of the lease allows two failures in a row. Every heartbeat is a write to an
  indexed column. On my laptop one costs 0.3 ms of CPU time in PostgreSQL and less than 400 bytes of WAL
  ([benchmarks](benchmarks/README.md)). With the default lease of 30 s, a thousand running jobs send a hundred a
  second. One statement for all jobs of a worker would be cheaper, and isn't needed at that number.
- **Polling or `LISTEN/NOTIFY`.** Polling is always correct and adds up to a second when idle. A wake-up on top of it is
  Stretch. On my laptop a job waited 53 ms at the median until a worker looked, at 100 jobs a second.
