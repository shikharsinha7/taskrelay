# Decisions

The trade-offs behind TaskRelay, each with the evidence for it. T-D-1 to T-D-16 were questions of the plan, the others
came up while building. I wrote them down on 31 Dec 2026, when the numbers from my laptop were there; the date in
brackets is that of the commit that settled the question. The reasoning in full, with its corner cases, is in
[docs/design.md](docs/design.md).

Where a number comes from is always said. "Laptop" is the benchmark or the chaos run of 31 Dec 2026 at commit `373b55b`
([docs/benchmarks](docs/benchmarks/README.md)). "Sandbox" is the machine the code was built on, with two slow CPUs; its
numbers compare two versions of the code and mean nothing else. "The plan's experiment" was a script in Python with the
same SQL, before there was any Java, also in a sandbox.

## T-D-1  The queue lives in PostgreSQL  (2026-12-22)

- **Options:** A. PostgreSQL. B. Redis. C. A broker, such as SQS or Kafka.
- **Chosen:** A.
- **Why:** a job usually belongs to a row in the application's database, an order for example. With A both can be
  written in one transaction. With B or C these are two writes to two systems, and a crash in between leaves an order
  without its job, or a job without its order. The known cure is an outbox table, which is a queue in the database
  again. The second reason is T-D-14: a job's effect and its completion can only commit together if they are in the same
  database. The third is that there's nothing more to run.
- **The price:** one primary does all the writing, its rows need vacuum, and workers have to ask for jobs instead of
  being told.
- **Evidence:** `JobClientTest.theJobAndTheCallersOwnDataCommitTogetherOrNotAtAll`. Laptop: about 1,330 of the smallest
  jobs a second with 2 CPUs for PostgreSQL.
- **Revisit if:** a kind of work needs more than one primary can do, or several consumers want to read the same events.
  Then that kind goes to a broker, and the rest stays ([SCALING.md](SCALING.md)).

## T-D-2  A lease and a token own a running job  (2026-12-22)

- **Options:** A. The job's row says until when it's taken, and under which token. B. The worker keeps its row locked in
  an open transaction for as long as the job runs. C. A session-level advisory lock.
- **Chosen:** A.
- **Why:** B is the shortest code, and PostgreSQL notices a dead worker by itself. But then every running job needs a
  connection, the attempt is rolled back together with the crash, so a job that kills its worker is never counted, and
  vacuum can't clean up behind the longest job. C needs a connection per job too, and a pooler may give it to somebody
  else in between. And a worker whose connection has broken doesn't know that its lock is gone, so nothing refuses its
  late write. With A each claim gives the job a new token, and every write after it asks for that token.
- **The price:** heartbeats, a reaper, and a dead worker's jobs wait until their leases end.
- **Evidence:** two whole workers, of which the first freezes and wakes up at the worst moments (`ZombieWorkerTest`).
  Four of the eleven broken copies leave the token out of one statement each, and the tests catch all four. Laptop: with
  a transaction held open the queue fell from 774 to 250 jobs a second within 100 s; a killed worker's jobs were done 33
  s later with the default lease of 30 s.

## T-D-3  An attempt counts from its claim  (2026-12-22)

- **Options:** A. `attempts + 1` when the job is claimed. B. When its failure is reported.
- **Chosen:** A.
- **Why:** a job that kills its worker never reports anything. With B it goes round for ever and takes a worker with it
  each time. The other side of A is that a job which was given back without having been tried has to get its attempt
  back. `release_lease` does that.
- **Evidence:** `PoisonPillTest`, with processes that really halt. Laptop: five such jobs among 100,000, all dead after
  three attempts each. The mutant that forgives a crash is caught by the same test.

## T-D-4  Claim only for free threads  (2026-12-22)

- **Options:** A. As many jobs as there are free threads. B. A larger batch into a queue of the worker's own.
- **Chosen:** A.
- **Why:** B saves claims. But a job that waits inside a worker uses up its lease while nothing happens, and it isn't
  there for a worker that has time.
- **Evidence:** the plan's experiment, 3,000 jobs with a lease of 1 s. When each worker claimed 10 at a time, 2,113
  leases ran out instead of 115, and it took 167 s instead of 63 s. The results were right both times.
  `PollerTest.itClaimsOnlyWhatItCanStart`, `SlotPoolTest.aJobWithoutAFreeSlotIsRefusedAndNotKeptWaiting`.
- **Revisit if:** jobs take far less than a claim does. On the laptop a claim takes about 4 ms and fetches two jobs on
  average at full speed.

## T-D-5  Backoff with equal jitter  (2026-12-22)

- **Options:** A. Fixed, 1, 2, 4 s. B. Full jitter, anything from 0 to 2, 4, 8 s. C. Equal jitter, 1 to 2, 2 to 4, 4 to
  8 s.
- **Chosen:** C, up to 4,096 s.
- **Why:** when a dependency goes down, thousands of jobs fail at the same moment. With A they all come back at the same
  moment. B spreads them best, but some come back at once, to something that has just failed. C keeps half of the wait
  and spreads the other half: of a thousand jobs that failed together, about a hundred come back in any tenth of a
  second after the first failure, and six after the fifth.
- **Evidence:** `RetryDelayTest.theDelayIsRandomWithinItsWindow`, 2,000 draws each at eight attempts. The hundred and
  the six are computed from the windows. The delay is computed in SQL, so it can't depend on a worker's clock.

## T-D-6  Nobody is the leader  (2026-12-23, cron 2026-12-26)

- **Options:** A. Every process has a reaper, a scheduler and a purge. B. One process is elected.
- **Chosen:** A.
- **Why:** a leader has to be elected, somebody has to notice when it falls silent, and a leader that only froze is a
  second one when it wakes up. Here two that do the same are harmless. A reaper steps over rows that another one has
  locked. A scheduler locks its schedule, and even without the lock the primary key of `schedule_runs` lets a due time
  be written down once.
- **Evidence:** `ReaperTest.fourReapersAtOnceTakeEveryJobBackOnce`. `CompetingSchedulersTest`: with the lock or the key
  taken away, not one job too many. With both away, in the sandbox, 70 to 232 too many for some 120 due times.
- **The price:** every process looks, once a second for schedules and every 5 s for leases. Both looks are an index
  lookup of well under a millisecond.

## T-D-7  "Dead" is a status and no table  (2026-12-22)

- **Options:** A. `status = 'dead'`. B. A table for dead letters.
- **Chosen:** A.
- **Why:** with B every death and every replay moves a row, its attempts and its keys between tables, and each move is
  one more thing that can happen halfway. With A a replay is an `UPDATE`, and the history stays where it is. An index on
  the dead jobs keeps finding them cheap.
- **Evidence:** `ReplayTest.aReplayedJobIsReadyAtOnceAndKeepsItsHistory`. The unique index of the `dedupe_key` covers
  waiting and running jobs only, so a dead job blocks nobody (`UniqueKeysTest.aDedupeKeyIsFreeAgainOnceItsJobIsOver`).

## T-D-8  A replay raises the limit and doesn't reset the count  (2026-12-23)

- **Options:** A. `attempts = 0`. B. `max_attempts` goes up by what the job was enqueued with.
- **Chosen:** B.
- **Why:** attempts are numbered, and the number is unique per job. With A the first attempt after a replay would be
  number 1 again and collide with the old one, or the history would have to go. B as the plan had it gave every job the
  queue's 20 attempts, also one that was enqueued with a single one because it must not repeat itself. And its backoff
  went on where it had stopped, so the first hiccup after a replay meant a wait of half an hour or more. Now
  `attempts_before` remembers where the new budget begins.
- **Evidence:** `RetryStatementTest`: `aReplayGrantsAsManyAttemptsAsTheJobWasEnqueuedWith`,
  `afterAReplayTheWaitsStartFromTheBeginning`.

## T-D-9  Two keys against duplicates  (2026-12-22)

- **Options:** A. One key that does everything. B. `dedupe_key` and `enqueue_key`.
- **Chosen:** B.
- **Why:** there are two questions, and one key answers one of them wrongly. "Has this request been sent before?" has to
  be yes even when the job is long done: that's a client that repeats itself, and it's the `Idempotency-Key`. "Is this
  work already waiting?" has to be no as soon as it's done: that's "rebuild the index of shop 7", which may come again
  tomorrow.
- **Evidence:** `EnqueueStatementTest`: `anEnqueueKeyAllowsOneJobEverWhileItExists`, `aDedupeKeyAllowsOneJobAtATime`.
  Sixteen producers at once with either key: `EnqueueRaceTest`.

## T-D-10  One job per key: a unique index and a second try  (2026-12-22)

- **Options:** A. A unique index on `(queue, serialization_key)` of the running jobs, and whoever is refused looks
  again. B. An advisory lock per key. C. A queue per key.
- **Chosen:** A.
- **Why:** the index can't be forgotten. No bug in the claim and no second version of the code can start two jobs of one
  key. B has the problems of T-D-2. C needs as many queues as there are accounts.
- **The price:** two workers sometimes pick the same key, and one of them has worked for nothing. And the claim finds a
  free key by walking past the jobs of the keys that aren't.
- **Evidence:** `SerializationKeyTest`, five keys and twelve workers: 38 to 72 refused claims for 300 jobs in the
  sandbox, no two handlers of a key at the same time. Laptop: 1,028 jobs a second with 1,000 keys, and 6 with 100,000
  jobs of a single one.
- **Revisit if:** single keys get long backlogs. Then whoever has finished a job goes on with the next one of its key,
  and a table with the next job of each key takes the walk away.

## T-D-11  The reaper has an index on `lease_until`  (2026-12-22)

- **Options:** A. An index on `lease_until` of the running jobs. B. An index that only says which jobs are running.
- **Chosen:** A.
- **Why:** with A the reaper reads the leases that have ended and no others. But every heartbeat changes an indexed
  column, so PostgreSQL has to touch the indexes each time (no "HOT" update). B saves a third of that, and the reaper
  reads all running jobs every 5 s, in every process.
- **Evidence:** the plan's experiment with 10,000 running jobs. The reaper takes 0.35 ms with A and 2.7 ms with B; 0 %
  and 33 % of the heartbeats are HOT updates. Laptop: a heartbeat costs PostgreSQL about 0.3 ms of CPU time and less
  than 400 bytes of log.

## T-D-12  Workers ask, and nobody tells them  (2026-12-22)

- **Options:** A. Polling. B. `LISTEN/NOTIFY` with polling as a fallback.
- **Chosen:** A for v1.0.
- **Why:** a notification can get lost with its connection, so B needs the polling too. A alone is always right. It also
  needs no session, so a pooler can sit in between. A worker that has filled all its threads asks again at once. An idle
  one waits 250 ms, and up to 1 s if nothing comes.
- **The price** is the wait. Laptop: at 100 jobs a second the median job was claimed after 53 ms and the slowest
  hundredth after 223 ms. At 500 a second it was 103 and 233 ms.
- **Evidence:** `PollerTest`: `whileThereMayBeMoreItAsksAgainAtOnce`, `theEmptierTheQueueTheLongerItWaits`,
  `theWaitsAreSpreadOut`.
- **Revisit if:** somebody waits for the result of a job. That's the first thing I'd add.

## T-D-13  After an outage, a schedule runs once  (2026-12-26)

- **Options for the default:** A. `SKIP_TO_LATEST`, the newest missed time runs. B. `CATCH_UP`, a job for each. C.
  `IGNORE`, none.
- **Chosen:** A.
- **Why:** most cron jobs are about the present, a clean-up or a digest, and running them once more is enough. B as a
  default turns a long outage into a flood at the moment when everything has just come back. C silently leaves out a run
  that somebody counts on. All three exist, because hourly sums do need B.
- **Evidence:** `SchedulerTest.aWeekWithoutAScheduler`. The table in design.md, section 7, has all three from 1 s to a
  week.

## T-D-14  A handler can work in the job's transaction  (2026-12-23)

- **Options:** A. Handlers get the job and nothing else. B. There's a second kind that also gets the connection on which
  the job is completed.
- **Chosen:** B.
- **Why:** between an effect and the message that it's done there's always a moment in which a worker can die. The only
  way around it is that there is no such moment, because both are one commit. The handler can't commit by itself and
  can't change the isolation level, or it would take the guarantee away without noticing.
- **The price:** the transaction is open from the handler's first statement to its end, so slow work comes first and SQL
  last. And it only works for effects in this database.
- **Evidence:** the same chaos test with each kind of handler. On the laptop on 24 Dec (`4af0147`), 3,000 jobs left
  3,000 effects with the transactional one and 3,161 with the plain one. A plain one that inserts with `ON CONFLICT DO
  NOTHING` left 3,000 too. Laptop, 31 Dec: 100,000 effects for 100,000 jobs with 20 `SIGKILL`s.
  `JobRunnerTest.aHandlerCannotEndItsTransactionOrChangeItsIsolation`.

## T-D-15  Old jobs are deleted in batches  (2026-12-28)

- **Options:** A. `DELETE`, a few thousand at a time. B. Partitions by day, dropped as a whole.
- **Chosen:** A.
- **Why:** dropping a partition is nearly free, and a `DELETE` leaves dead rows. But on a partitioned table a unique
  index has to contain the partition's column. The three keys and "one running job per key" rest on unique indexes, and
  with the day in them they'd only hold within a day.
- **Evidence:** sandbox, a million old jobs in 25 s while four clients went on working at three quarters of their speed.
  The plan's 5,000 jobs every ten minutes would have fallen behind at more than 8 jobs a second, so here a round goes on
  until nothing is left. `PurgeTest.afterAFullBatchItGoesOnAtOnceUntilNothingIsLeft`.
- **Revisit if:** deleting becomes a good part of the load. Then finished jobs could move into a partitioned table.
  Their `enqueue_key`s would need one of their own, because they have to stay unique.

## T-D-16  A heartbeat every third of the lease  (2026-12-23)

- **Options:** A. `lease / 3`. B. `lease / 2`.
- **Chosen:** A, with a second try after a tenth of the lease if one fails.
- **Why:** an outage that begins just before a heartbeat may last for nearly two thirds of the lease with A, and for
  half of it with B. B writes a third less.
- **Evidence:** `HeartbeaterTest`: `anOutageShorterThanTheLeaseIsHarmless`, `aJobThatTakesThreeLeasesKeepsItsLease`. In
  the chaos test every lease that ends has to be one that the test has planned, and none was too many. At 30 s a
  thousand running jobs send 100 heartbeats a second. On the laptop that many cost PostgreSQL 0.03 of a CPU.

## T-D-17  `FOR NO KEY UPDATE SKIP LOCKED`  (2026-12-22)

- **Options:** A. `FOR UPDATE`. B. `FOR UPDATE SKIP LOCKED`. C. `FOR NO KEY UPDATE SKIP LOCKED`.
- **Chosen:** C.
- **Why skip:** with A all workers want the first job in the line. One gets it, and the others wait for its transaction
  to end, only to find that the job is gone. Why no key: a handler that inserts a row with a foreign key to its job
  holds a weak lock on the job's row, which only forbids deleting it. `FOR UPDATE` collides with that. If such a worker
  froze, the reaper would step over its job for as long as the connection lives.
- **Evidence:** laptop, in the same round 1.8 to 2.4 times as many jobs with 4 claimers and 2.5 to 2.6 times with 16.
  Claims that wait hold up completions as well: in the sandbox one was cancelled after 5 s, and its job had to be done
  again. `ReapStatementTest.aFrozenHandlersForeignKeyDoesNotHideItsJob`.
- **When it isn't worth anything:** with one claimer, or when claims are rare. Nobody meets anybody then.

## T-D-18  The claim visits one priority after the other  (2026-12-25)

- **Options:** A. Read the index in its order until there are enough ready jobs. B. Find the highest priority that has
  jobs, take its ready ones, and go on with the next.
- **Chosen:** B. The plan had A.
- **Why:** when a type of job with a high priority fails, all its jobs wait for their next attempt in front of everybody
  else's. With A every claim walks past all of them, so one type's outage slows all others down. With B it reads one
  delayed job per priority at most.
- **Evidence:** sandbox, 1,000,000 delayed jobs in front: 46 ms per claim with A, 0.87 ms with B. With none in front
  0.83 and 0.67 ms. `ClaimCostTest.delayedJobsOfAHigherPriorityCostNextToNothing` counts pages, so it means the same on
  every machine.

## T-D-19  `jobs` is vacuumed by dead rows, not by its size  (2026-12-30)

- **Options:** A. PostgreSQL's defaults: when a fifth of the table is dead, and it looks once a minute. B. After 20,000
  dead rows, always with the indexes, and it looks every 10 s.
- **Chosen:** B, in migration V8 and `docker-compose.yml`.
- **Why:** a claimed job leaves the front of the claim's index as a dead entry, and that's where every claim begins. A
  table that keeps a week of finished jobs has to collect hundreds of thousands of dead rows before A does anything.
- **Evidence:** sandbox, beside 2 million finished jobs: 1,820 jobs a second with A and still sinking, 2,635 with B.
  Laptop: a claim read 156 pages at full speed, and the rate was the same for 100 s.
- **The price:** each vacuum reads all indexes of the table, also when it's large.

## T-D-20  Completions are kept away from the wrong index  (2026-12-30)

- **Options:** A. `id = ? AND lease_token = ? AND status = 'running'`. B. The same with `status || '' = 'running'`.
- **Chosen:** B, though it looks odd.
- **Why:** when the table was analyzed hardly any job was running. So PostgreSQL thought the index of running jobs was
  as cheap as the primary key, chose it, and kept the plan. With a transaction held open that index fills up with dead
  entries, and every completion reads all of them. No index fits an expression, so only the primary key is left.
- **Evidence:** sandbox, with a transaction held open for 100 s: 1,349 pages and 1.39 ms per completion before, 16 pages
  and 0.56 ms after. `JobByIdTest` looks at the plans of all five statements.

## T-D-21  Plain JDBC, and no Spring in the core  (2026-12-22)

- **Options:** A. JPA. B. Plain SQL, in one file.
- **Chosen:** B.
- **Why:** the locks, the order of the statements and what one of them returns are the whole point. JPA would decide
  about the first two. All 49 statements are in `statements.sql`, so whoever wants to know what the queue does to the
  database reads one file. The tests that break the queue on purpose need only another copy of it. Without Spring any
  Java program can use the core; the build fails if a Spring dependency gets in.
- **Revisit if:** never for the queue's own tables.

## T-D-22  The queue's statements get 5 s, a handler's don't  (2026-12-23)

- **Options:** A. Wait for as long as it takes. B. Stop waiting after 5 s. C. Ask PostgreSQL to cancel after 5 s, and
  give the connection up if nobody answers for 10 to 15 s.
- **Chosen:** C.
- **Why:** with A one lock on the table, from a migration for example, stops the thread that claims for good. With B the
  claim is still waiting inside PostgreSQL. It goes through when the lock is gone, and takes jobs for a worker that
  isn't listening any more. If the network is silent, nobody answers the cancellation either, so the driver has to give
  up too.
- **Evidence:** `QueueDatabaseTest`: `aStatementThatTakesTooLongIsCancelledAndTakesNoJobLater`,
  `ifTheNetworkIsSilentItStopsWaitingForAnAnswer`.

## T-D-23  A gap in a schedule is one row, and a schedule is one transaction  (2026-12-26)

- **Options:** A. A row for every due time that was skipped, and up to 50 schedules in a transaction, as the plan had
  it. B. One row for the whole gap, and one schedule at a time.
- **Chosen:** B.
- **Why:** after a week without a scheduler, a schedule that fires every second has skipped 604,800 times. And with 50
  in one transaction, a single schedule with a mistyped expression rolls the other 49 back, again and again.
- **Evidence:** sandbox, that week: about 105 s and 58 MB with a row each, 0.2 s and one row with B.
  `SchedulerTest.aScheduleThatCannotBeDealtWithStopsNobodyElse`.

## T-D-24  The slow claim is a second image and no setting  (2026-12-29)

- **Options:** A. A setting that switches `SKIP LOCKED` off, for the benchmark. B. A second image that is built for the
  benchmark only, with that line changed.
- **Chosen:** B.
- **Why:** a setting that nobody should ever use still has to be read, tested and explained, and one day somebody uses
  it. The image is made from the same Dockerfile, and the build fails unless exactly that one line differs. It's the
  same change as in the eleventh broken copy of the tests.
- **Evidence:** `BenchmarkImageTest`; [for-update.diff](docs/benchmarks/2026-12-31_373b55b/for-update.diff) is what the
  laptop's image differed in.
