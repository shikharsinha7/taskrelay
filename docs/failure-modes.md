# Failure modes

What can go wrong, what TaskRelay does about it, how you'd notice in production, and which test exercises it. The design
behind it is in [design.md](design.md), section 5.

Rules for this file are the same as for [invariants.md](invariants.md): a test is listed under **Test** only once it
exists and passes (CI runs all of them on every push); otherwise the row says which step adds it. A row that will have
no test says why.

The metrics under **How it's noticed** arrive in week 7. Until then a name there is a plan.

| ID | What goes wrong | What the system does | How it's noticed | Test |
|---|---|---|---|---|
| T-F-1 | A worker is killed in the middle of a job | The lease stops being renewed. Once it has expired, any node's reaper puts the job back with backoff, or marks it `dead` if no attempts are left. The attempt ends `lease_expired` | `taskrelay_leases_expired_total` | The reaper's side: `ReapStatementTest.aJobWhoseLeaseRanOutGoesBackToTheQueueWithABackoff`. W4.1: chaos in the build. W4.4: real `SIGKILL`s |
| T-F-2 | A worker freezes past its lease, then wakes up (a zombie) | Its next write matches no row, so it stops. A transactional effect rolls back; the attempt becomes `fenced`. A plain effect may have happened twice | `taskrelay_fenced_total` | `FencingStatementTest`: `aZombieCannotTouchTheJobItLost`, `aZombieMarksItsOwnAttemptAndNoOther`. W3.1: with a real worker and a real effect |
| T-F-3 | The handler throws | Back to `queued` with backoff; `dead` after `max_attempts` | `taskrelay_jobs_finished_total{outcome="failed"}` | `RetryStatementTest`: `aFailedJobGoesBackToTheQueueForLater`, `theLastAttemptEndsDead`. W2.4: through the worker |
| T-F-4 | The handler hangs while heartbeats go on | `max_runtime`: past it, renewal stops and the handler is interrupted; the reaper requeues the job | Age of the oldest running job | W7.2 |
| T-F-5 | The database is unreachable for less than a lease | The next heartbeat succeeds; nothing is lost | `taskrelay_heartbeat_failures_total` | W2.2 |
| T-F-6 | The database is unreachable for longer than a lease | The worker stops starting work and interrupts its handlers at its own deadline. Afterwards its writes match, or return no row | Same, plus connection errors | W2.2. What its late writes do: `FencingStatementTest.aWorkerThatIsLateButNotYetReapedStillOwnsItsJob` (nobody took the job), `aZombieCannotTouchTheJobItLost` (somebody did) |
| T-F-7 | PostgreSQL restarts during a claim | The claim is one statement: it happened or it didn't. If the worker never hears of it, the lease expires | Connection errors | **No test.** The variant that kills PostgreSQL is Stretch. One statement being all or nothing is PostgreSQL's own guarantee, and a claim nobody knows of is T-F-1 |
| T-F-8 | The completion commits, but the worker loses the connection before it hears | Its follow-up write returns no row, because the job is no longer `running`. The effect is not redone | Fenced count after a connection drop | The follow-up write: `FencingStatementTest.completingEndsTheJobAndItsAttemptOnce`. W2.3: a connection dropped right after COMMIT |
| T-F-9 | Clocks disagree between workers and the database | No effect: leases are computed and compared by the database | – | `ClaimStatementTest.theClaimCountsTheAttemptAndGivesTheJobALeaseByTheDatabasesClock`. No statement takes a time from the worker except the caller's `run_at` and a cron slot |
| T-F-10 | A dependency goes down and thousands of jobs fail together | Backoff with jitter spreads the retries; an operator can pause the queue | Failure rate | The spread: `RetryDelayTest.theDelayIsRandomWithinItsWindow`. The pause: `ClaimStatementTest.aPausedQueueGivesNothing`, `KeyedClaimStatementTest.priorityDelayAndPauseCountHereTooAndJobsWithoutAKeyDoNot` |
| T-F-11 | Low-priority jobs starve behind high-priority ones | They wait. Use few levels, or a queue of their own | `taskrelay_oldest_ready_age_seconds` | **No test**: it's what priorities mean, not a fault. The order itself: `ClaimStatementTest.jobsComeByPriorityThenTimeThenId` |
| T-F-12 | A job kills the JVM every time | Every attempt was counted at the claim, so it ends `dead` with "lease expired" | `taskrelay_dead_total` | `ReapStatementTest.aJobThatKillsEveryWorkerRunsOutOfAttemptsAndDies`. W4.4: poison pills that really halt the JVM |
| T-F-13 | A job throws the same error every time | Retried up to `max_attempts` (about 7.7 hours at the defaults, computed). A handler that knows retrying is pointless throws `PermanentFailure` and the job is `dead` at once | `taskrelay_dead_total`, `last_error` | `RetryStatementTest`: `theLastAttemptEndsDead`, `aFailureThatCannotBeFixedByRetryingGoesDeadAtOnce`. W2.4: `PermanentFailure` |
| T-F-14 | Huge payload | `413 PAYLOAD_TOO_LARGE` above 64 KiB | – | W1.1 and W4.3 |
| T-F-15 | Dead row versions pile up and slow the claim | Purge, per-table autovacuum settings, `fillfactor` | `taskrelay_claim_duration_seconds` | W8.2: the bloat experiment |
| T-F-16 | A forgotten open transaction stops vacuum from cleaning anything | `idle_in_transaction_session_timeout` ends it after 60 s | Age of the oldest transaction | W8.2 |
| T-F-17 | The connection pool is too small: heartbeats wait and healthy jobs are reaped | Pool size = handler threads + 4 | `hikaricp_connections_pending`; expired leases without crashes | W2.2 |
| T-F-18 | PgBouncer in transaction mode sits in between | Should work: no session locks, no `LISTEN` | – | **No test.** PgBouncer isn't part of this project |
| T-F-19 | A cron time that daylight saving skips or repeats | A documented rule, from observed behaviour | – | W6.3 |
| T-F-20 | Two schedulers reach the same due time | Row locks keep them apart; the slot's primary key lets only one fire | `taskrelay_schedule_runs_total` | `ScheduleStatementTest`: `aScheduleAnotherNodeIsWorkingOnIsSkippedNotWaitedFor`, `aDueScheduleIsRecordedOnceEnqueuedLinkedAndMovedOn`. W6.2: three schedulers at once |
| T-F-21 | Replaying thousands of dead jobs floods what killed them | Bulk replay spreads `run_at` over `spread_seconds` | Claim rate | W4.3 |
| T-F-22 | No scheduler ran for hours | The schedule's missed-run policy decides | `taskrelay_schedule_runs_total{outcome="SKIPPED_MISSED"}` | W6.1 |
| T-F-23 | A producer retries and enqueues twice | The existing job comes back, marked `deduplicated` | – | No second job: `EnqueueStatementTest`: `anEnqueueKeyAllowsOneJobEverWhileItExists`, `aDedupeKeyAllowsOneJobAtATime`. W1.1: the existing job is found and returned |
| T-F-24 | No node is running, so nothing reaps | Expired leases wait. The first node back takes them, oldest first, 500 per pass | `taskrelay_expired_running_jobs` | `ReapStatementTest.theOldestLeasesComeFirstAndAPassIsLimited` |
| T-F-25 | A handler ignores the interrupt at shutdown | Its job is not released, because its effect may still happen. The lease expires | Expired leases during deploys | W3.2 |
| T-F-26 | A worker claims a job type it doesn't know (rolling deploy) | Given back for 30 s; never `dead` | `taskrelay_unknown_type_total` | `RetryStatementTest.aReleaseWithADelayKeepsTheSameWorkerFromClaimingItAtOnce`. W3.2: through the worker |
| T-F-27 | A worker claims more jobs than it has free slots | Doesn't happen: the batch size is the number of free slots | Expired leases far above crashes | `ClaimStatementTest.itTakesNoMoreThanAskedFor`. W2.1: the poller never asks for more |
| T-F-28 | One hot `serialization_key` has a deep backlog | The keyed claim walks past the blocked jobs. A known limit | `taskrelay_claim_duration_seconds` | W8.1 measures it |
| T-F-29 | A heartbeat goes out while the same job's completion is committing | It would wait for the row lock and then match nothing, like a lost lease. The runner takes the job off the heartbeat list first, and a heartbeat waits 200 ms at most | A healthy job interrupted | W2.3. The same moment for the reaper: `ReapStatementTest.aJobThatIsBeingCompletedRightNowIsSkipped` |
| T-F-30 | An interrupt meant for one job arrives when its thread has moved on to the next | Interrupting and finishing a job are mutually exclusive, and the interrupt flag is cleared between jobs | The wrong job fails | W2.2 |
| T-F-31 | An `Idempotency-Key` comes back with a different job | `422 IDEMPOTENCY_KEY_REUSED`; nothing is enqueued | – | W1.1 and W4.3 |
| T-F-32 | The machine is suspended (laptop lid, VM pause) | On Linux the monotonic clock stops too, so the worker's own deadline doesn't notice. The token does | `taskrelay_fenced_total` | **No test** that suspends a machine. For the database it's a frozen worker: T-F-2 |
| T-F-33 | Jobs that cron slots still point to are purged | The slot stays and loses its link | Purge duration | `DeletingRowsTest.deletingAJobDeletesItsAttemptsAndLeavesItsSlotWithoutALink`. The index that keeps it fast: `MigrationTest.everyIndexExistsWithItsColumnsAndCondition` |
| T-F-34 | A dead job is replayed, but a newer job has taken its `dedupe_key` | Refused with `409 DEDUPE_KEY_TAKEN`; the job stays dead. A bulk replay skips it | – | `RetryStatementTest.aDeadJobWhoseDedupeKeyHasBeenTakenCannotBeReplayed`. W4.3: the answer over HTTP, and the bulk replay |
| T-F-35 | One odd job makes a statement that handles many jobs fail | The reaper would stop for every job. The one known way to do it, a backoff that overflows after 1,024 attempts, is closed in `retry_delay()` | `taskrelay_expired_running_jobs` | `ReapStatementTest.aJobWithAnAbsurdNumberOfAttemptsDoesNotStopTheReaper` |
