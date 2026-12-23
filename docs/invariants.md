# Invariants

What TaskRelay guarantees, what enforces each guarantee, and which test checks it. The design behind them is in
[design.md](design.md), section 4.

Rules for this file:

- A test is listed under **Tested by** only once it exists and passes; CI runs all of them on every push. Class and
  method names are exact, so each row can be checked against `src/test`.
- A test that doesn't exist yet is listed under **Still to add**, with the step that adds it (plan section 3.17).
- Every rule in the schema and every condition in the SQL was also broken on purpose, to see a test go red. The
  mutants and their results are in [STATUS.md](STATUS.md), step P4.

Test classes are in `taskrelay-core/src/test/java/io/github/shikharsinha7/taskrelay/`: `schema/` for the database's own
rules, `statements/` for each SQL statement, and the Java around them next to those.

| ID | Invariant | Enforced by | Tested by | Still to add |
|---|---|---|---|---|
| T-INV-1 | A job's status changes only along the six moves in design.md. `succeeded` and `cancelled` are final, and `dead` is left only by a replay. | CHECK `jobs_status_check`; trigger `jobs_status_transitions` | `StatusTransitionsTest.onlyTheMovesInTheDesignAreAllowed`: all twenty possible changes, six allowed and fourteen refused by the trigger. `ConstraintsTest.aBadJobIsRefused` (a status that doesn't exist). `RetryStatementTest.onlyADeadJobCanBeReplayed` | – |
| T-INV-2 | A job has a lease (token, expiry and worker, all three) exactly when it is `running`. | CHECK `jobs_running_has_lease` | `ConstraintsTest.aBadJobIsRefused`: running without any one of the three, not running with any one of them. `ClaimStatementTest.theClaimCountsTheAttemptAndGivesTheJobALeaseByTheDatabasesClock` | W3.4: `v_stale_leases`, no running job keeps an expired lease for long |
| T-INV-3 | After a claim, only the holder of the current token can change the job. At most one attempt per job ends `succeeded`. | `WHERE lease_token = :lease_token` in every statement that follows a claim; a new token on every claim | `FencingStatementTest`: `withoutTheTokenNothingWorks`, `aZombieCannotTouchTheJobItLost`, `completingEndsTheJobAndItsAttemptOnce`, `aWorkerThatIsLateButNotYetReapedStillOwnsItsJob`. `ClaimStatementTest.everyClaimHasItsOwnTokenAndStartedAtStaysAtTheFirst`. With a handler: `JobRunnerTest.aResultThatComesTooLateIsThrownAwayTogetherWithTheEffect` | W3.1: a real worker as the zombie. W3.4: `v_one_winning_attempt`. W4.1: chaos. W4.2: mutants M1 to M4 kept in the repo |
| T-INV-4 | `attempts` equals the number of attempt rows and the highest attempt number, and never passes `max_attempts`. A running job has one open attempt, with the current token; no other job has any. | The claim writes the job and the attempt in one statement; `UNIQUE (job_id, attempt_no)`; CHECK `jobs_attempts_bounded` | `ClaimStatementTest.theClaimCountsTheAttemptAndGivesTheJobALeaseByTheDatabasesClock`, `KeyedClaimStatementTest.itDoesTheSameBookkeepingAsAPlainClaim`. `JobRunnerTest.theJobAndItsAttemptEndTogetherOrNotAtAll`. `ReapStatementTest.onlyTheAttemptThatLostItsLeaseIsClosedAsExpired`. `UniqueKeysTest.anAttemptNumberIsUsedOncePerJob`. `ConstraintsTest.aBadJobIsRefused` (too many attempts, fewer than none). Under contention: `ExclusiveClaimTest.everyJobIsClaimedOnceAndTheAttemptRowsMatch` (16 workers empty a queue of 20,000 jobs: each job goes to one worker, with one attempt row that carries the same worker and token) | W3.4: `v_attempts_consistent`, `v_open_attempts` |
| T-INV-5 | No job is lost or stuck. Once producers stop and the workers have had time to drain, every job is `succeeded`, `dead` or `cancelled`. | Leases and the reaper. It's a promise about time, so no constraint can hold it | One job at a time: `ReapStatementTest`: `aJobWhoseLeaseRanOutGoesBackToTheQueueWithABackoff`, `aJobThatKillsEveryWorkerRunsOutOfAttemptsAndDies`, `aJobWithAnAbsurdNumberOfAttemptsDoesNotStopTheReaper` | W4.1: chaos in the build. W4.4: chaos with real `SIGKILL`s. Both end with `v_nothing_left_behind` and `v_stale_leases` |
| T-INV-6 | At most one `queued` or `running` job per `(queue, dedupe_key)`, and at most one job per `(queue, enqueue_key)`. | Unique indexes `jobs_dedupe_uq` and `jobs_enqueue_key_uq` | `UniqueKeysTest`: `aDedupeKeyIsTakenWhileItsJobIsWaitingOrRunning`, `aDedupeKeyIsFreeAgainOnceItsJobIsOver`, `anEnqueueKeyIsTakenAsLongAsItsJobExists`, `theSameKeyInAnotherQueueIsAnotherKey`. `EnqueueStatementTest`: `aDedupeKeyAllowsOneJobAtATime`, `anEnqueueKeyAllowsOneJobEverWhileItExists`. Sixteen producers with one key at the same moment, 100 rounds each: `EnqueueRaceTest`: `sixteenProducersWithOneDedupeKeyCreateOneJob`, `sixteenCopiesOfOneRequestCreateOneJob` | W3.4: `v_dedupe_unique` |
| T-INV-7 | At most one `running` job per `(queue, serialization_key)`. | Partial unique index `jobs_one_running_per_key_uq` | `UniqueKeysTest.onlyOneJobOfASerializationKeyRunsButAnyNumberCanWait`. `KeyedClaimStatementTest`: `eachClaimTakesAKeyThatHasNothingRunning`, `whenTwoWorkersRaceForOneKeyTheIndexRefusesTheSecond`. From Java: `ClaimerTest`: `itNeverTakesTwoJobsOfOneKey`, `afterLosingARaceForAKeyItLooksAgain` | W3.4: `v_one_running_per_key`. W5.3: five keys, twelve workers, no overlap |
| T-INV-8 | With a transactional handler, every `succeeded` job has exactly one effect and no other job has any. | The effect and the fenced `complete` commit in one transaction | `JobRunnerTest`: `aTransactionalHandlersWorkCommitsTogetherWithTheCompletion`, `whatATransactionalHandlerDidBeforeItFailedIsRolledBack`, `aSqlErrorTheHandlerSwallowedIsAFailureToo`, `aResultThatComesTooLateIsThrownAwayTogetherWithTheEffect`, `ifTheAnswerToTheCommitIsLostTheJobStaysDone`. The three demo handlers: `DemoHandlersTest.eachHandlerDoesItsWorkOncePerJob` | W3.1: a whole worker as the zombie. W4.1: chaos with three kinds of handler, where the plain one must be flagged |
| T-INV-9 | After failed attempt `a`, a job waits between 2^(a-1) and 2^a seconds, chosen at random; from `a` = 12 on, between 2,048 and 4,096. | `retry_delay()` in the database | `RetryDelayTest.theDelayIsRandomWithinItsWindow`: 2,000 draws each at eight values of `a`, up to 5,000. `RetryStatementTest`: `aFailedJobGoesBackToTheQueueForLater`, `theWaitGrowsWithTheAttempt`. With a handler: `JobRunnerTest.aJobThatKeepsFailingIsTriedAgainLaterAndLaterAndThenItIsDead` | – |
| T-INV-10 | A dead job says why and when. A replay keeps the history and grants the queue's `max_attempts` more attempts. | CHECKs `jobs_dead_has_error` and `jobs_terminal_finished`; the `replay_dead` statement | `ConstraintsTest.aBadJobIsRefused` (dead without an error, without a finish time). `RetryStatementTest`: `theLastAttemptEndsDead`, `replayingADeadJobGivesItANewBudgetAndKeepsItsHistory` | W3.4: `v_dead_have_reason` |
| T-INV-11 | A schedule's due time fires at most once, and a slot marked `ENQUEUED` has its job. | Primary key of `schedule_runs`; one transaction per tick | `UniqueKeysTest.aDueTimeIsRecordedOncePerSchedule`. `ScheduleStatementTest`: `aDueScheduleIsRecordedOnceEnqueuedLinkedAndMovedOn`, `aScheduleAnotherNodeIsWorkingOnIsSkippedNotWaitedFor` | W3.4: `v_schedule_runs_linked`. W6.2: three competing schedulers |
| T-INV-12 | Giving a job back doesn't use up an attempt, and a delayed release isn't claimed early. | The `release_lease` statement | `RetryStatementTest`: `aReleasedJobGetsItsAttemptBack`, `aReleaseRemovesOnlyTheAttemptItGivesBack`, `aReleaseWithADelayKeepsTheSameWorkerFromClaimingItAtOnce`. A job of an unknown type: `JobRunnerTest.aJobOfAnUnknownTypeIsGivenBackForAWhileAndCostsNoAttempt` | W3.2: a worker that is shut down |

## What TaskRelay does not guarantee

- **Exactly-once effects outside the database.** The token protects the queue's rows and, through the shared
  transaction, a transactional handler's effect. It can't unsend an email. Handlers that call other systems have to send
  an idempotency key, such as `job-<id>`.
- **That two workers never run the same job at the same moment.** A frozen worker doesn't know it has been replaced.
  Only one of them can record a result.
- **Order.** Jobs are claimed by priority, then `run_at`, then id. They finish in any order, a retry goes behind newer
  work, and a `serialization_key` means "never at once", not "in sequence".
- **That a trigger absorbed by `dedupe_key` is seen.** If the job is already running, it may have read its data before
  the trigger came.
- **An `enqueue_key` for ever.** It's remembered until its job is purged.
