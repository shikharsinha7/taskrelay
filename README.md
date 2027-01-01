# TaskRelay

A durable job queue and cron scheduler on PostgreSQL. Kill its workers with `kill -9` at random and every job still ends
finished or explained, with nothing lost or stuck. A job whose handler writes to the same database gets its effect
applied exactly once.

[![ci](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml)
[![nightly chaos](https://github.com/shikharsinha7/taskrelay/actions/workflows/nightly.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/nightly.yml)

- **Workers may die or freeze at any moment.** A running job is held under a lease that its worker keeps renewing. When
  that stops, another worker takes the job over, and a token on every write turns the first one away if it comes back.
- **Exactly-once effects for transactional handlers:** what the handler writes and the job's completion commit together,
  or neither does. A handler that works outside the database gets at-least-once, like everywhere else.
- **What a queue needs in practice:** retries with backoff, a place for dead jobs and their replay, priorities, one job
  at a time per key, pause and resume, time limits, and cron schedules with time zones and a rule for missed runs. No
  process is the leader.
- **Tested by trying to break it:** worker containers are killed with `SIGKILL` while they work, then thirteen queries
  look for any lost, stuck or doubled job. Eleven deliberately broken copies of the SQL have to be caught by the tests.
- **Watched and measured:** Prometheus metrics, a Grafana dashboard, and a benchmark that also says where it stops and
  why.

On my laptop, 20 `SIGKILL`s among four workers and 100,000 jobs left no job lost and no effect applied twice ([the
run](#kill-it-at-random)). Left alone, four workers do about 1,330 jobs a second ([Benchmarks](#benchmarks)). Java 25
and plain JDBC, with Spring Boot 4 only around it. `docker compose up --build` starts all of it. Where it is now:
[docs/STATUS.md](docs/STATUS.md).

## Why this exists

Work that shouldn't happen inside a request, such as an email, a payment retry or a report, goes into a queue. It's easy
to write one that works until a worker dies. A process killed halfway through a job either loses it or leaves it marked
"running" for ever. One that only froze for a minute comes back and finishes a job that somebody else has already done
again.

TaskRelay treats both as ordinary events, and shows with tests that nothing is lost or doubled by them. It lives in
PostgreSQL because the application's data does too. So a job can be enqueued in the same transaction as the order it
belongs to, and there's never one without the other.

## How a job runs

```mermaid
flowchart LR
    http(["any client"]) -- "POST /v1/jobs" --> api
    api["<b>API process</b><br/>REST"] -- "enqueue" --> pg
    java(["a Java program"]) -- "enqueue, in its<br/>own transaction" --> pg
    pg[("<b>PostgreSQL</b><br/>jobs and attempts,<br/>queues, schedules")]
    pg <-- "claim<br/>heartbeat<br/>complete" --> workers
    workers["<b>Worker processes</b><br/>as many as you like,<br/>5 threads each"]
```

Every process, whatever its role, also takes back the jobs of dead workers, turns cron schedules into jobs and deletes
old ones. None of them is the leader. Prometheus reads the metrics of all.

1. **Enqueue.** One `INSERT`, over HTTP or in the caller's own transaction.
2. **Claim.** A worker takes as many jobs as it has free threads, in one statement. `FOR NO KEY UPDATE SKIP LOCKED` lets
   it step over what others are taking at that moment. The claim counts the attempt, writes down a new token and a lease
   of 30 s, and commits.
3. **Run.** The queue holds no transaction open meanwhile. Every ten seconds a heartbeat renews the lease.
4. **Complete.** For a transactional handler this is one transaction: its own SQL, then "succeeded, if the token is
   still mine". If it isn't, everything is rolled back.
5. **When it goes wrong.** A handler that throws gets another attempt after 1 to 2 s, then after 2 to 4 s, and so on.
   After the last one, the 20th unless told otherwise, the job is `dead` and waits for somebody to look at it and replay
   it. A killed worker doesn't renew its leases any more, and once they end, some other process gives its jobs back to
   the queue.

The whole design is in [docs/design.md](docs/design.md), and why it's like this in [DECISIONS.md](DECISIONS.md).

## What it guarantees

Each of the thirteen guarantees, with what enforces it and the test that checks it, is in
[docs/invariants.md](docs/invariants.md). In short:

- No job is lost or stuck: once the workers have caught up, each one has succeeded, is dead with a reason, or was
  cancelled.
- Only the current holder of a job can change it, and at most one attempt of a job succeeds.
- With a transactional handler, a job that has succeeded has had its effect exactly once, and no other job has had any.
- An attempt counts from the moment it's claimed. So a job that kills its worker every time ends up dead and doesn't go
  round for ever.
- Of the jobs with the same `serialization_key`, one at most is `running`.
- A due time of a cron schedule fires at most once, however many schedulers there are.

And what it doesn't:

- **Exactly once outside the database.** Nobody can unsend an email. Such a handler has to send a key that the receiver
  recognises.
- **That two workers are never at the same job at the same moment.** A frozen worker doesn't know that it has been
  replaced. Only one of them can record a result.
- **Order.** Jobs start by priority and then by age, but they end in any order, and a retry goes behind newer work.

## Run it

Needs Docker. This starts PostgreSQL, the API and two workers:

```
docker compose up --build -d --wait
```

Compose sets a token for local use only. Enqueue a job, and look at it with the `id` from the answer:

```
AUTH='Authorization: Bearer local-dev-token'
curl -H "$AUTH" -H 'Content-Type: application/json' -H 'Idempotency-Key: order-42' \
  -d '{"type": "effect", "payload": {"n": 42}}' localhost:8080/v1/jobs
curl -H "$AUTH" localhost:8080/v1/jobs/1
```

Send the first request again, and the answer is the same job, with `"deduplicated": true`.

Now 20 jobs of five seconds each. Kill a worker while it's busy with some of them:

```
for i in $(seq 20); do
  curl -s -H "$AUTH" -H 'Content-Type: application/json' -d '{"type": "effect_slow"}' localhost:8080/v1/jobs; echo
done
docker kill -s SIGKILL taskrelay-worker-1
curl -H "$AUTH" 'localhost:8080/v1/jobs?status=running'
```

Its jobs stay `running` until their leases end, 30 seconds at most. Then they go back to the queue, and the other worker
does them. `GET /v1/jobs/{id}` shows such a job with both attempts, the first one as `lease_expired`.

[docs/usage.md](docs/usage.md) goes on from here: pausing a queue, priorities and keys, cron, a handler that hangs,
stopping a worker, and what is deleted after a week.

### From Java

`taskrelay-core` has no Spring in it, so any Java program can use it:

```java
JobClient jobs = new JobClient(dataSource);
try (Connection transaction = dataSource.getConnection()) {
    transaction.setAutoCommit(false);
    saveOrder(transaction, order);
    jobs.enqueue(transaction, JobSpec.of("send_receipt").payload("{\"order\": 42}").build());
    transaction.commit();   // the order and its job, or neither
}

Worker worker = Worker.on(dataSource)
        // Its work and "done" are one commit: exactly once
        .transactionalHandler("add_points", (job, transaction) -> addPoints(transaction, job.payload()))
        // A mail can't be rolled back: at least once, and a minute at most
        .handler("send_receipt", Duration.ofMinutes(1), job -> sendMail(job.jobId(), job.payload()))
        .start();
```

On a PostgreSQL of your own, set what [docker-compose.yml](docker-compose.yml) sets and explains there:
`autovacuum_naptime`, `idle_in_transaction_session_timeout` and `client_connection_check_interval`.

### Is everything as it should be?

[scripts/verify.sql](scripts/verify.sql) asks thirteen questions, one for each thing that must never happen, such as an
effect that was applied twice or a job that got stuck. Once the jobs are done, this prints nothing:

```
docker compose exec -T postgres psql -U relay_owner -d taskrelay -At < scripts/verify.sql
```

### Metrics and a dashboard

```
docker compose --profile metrics up --build -d --wait
```

This starts Prometheus and Grafana too, about 640 MB to download the first time. The dashboard is at
[localhost:3000](http://localhost:3000), with nothing to log in to and nothing to set up. To stop all of it, say the
profile again: `docker compose --profile metrics down`.

Every process has its metrics at `/actuator/prometheus`, without a token, so don't let a proxy pass on `/actuator` to
the outside. If you alert on one thing, take `taskrelay_oldest_ready_age_seconds`. [docs/metrics.md](docs/metrics.md)
has all of them and says why this one.

### Run the tests

Needs JDK 25 and a running Docker daemon: the tests start a real PostgreSQL 16 with Testcontainers.

```
./mvnw verify
```

That's 834 tests in about six minutes on my laptop. A chaos test is one of them: twelve workers and 3,000 jobs, some
workers die and others freeze in the middle of their work, and in the end the thirteen queries may find nothing.

## Kill it at random

`scripts/chaos.sh` starts four workers of its own and gives them 100,000 jobs. At 20 random moments it kills one of them
with `SIGKILL`, always one that is busy. Five more jobs are poison pills, which end the JVM that runs them. When all is
over, it counts the jobs, runs the thirteen queries, and ends with exit code 1 if anything is wrong. It runs every night
on GitHub too.

On my laptop, on 31 Dec 2026 at commit `373b55b` (i7-1260P, WSL2, Docker Desktop with 6 CPUs and 7.8 GiB of memory; four
workers of five threads, a lease of 10 s, and each job goes on for 20 ms after its `INSERT`):

| | |
|---|---|
| Kills | 20, which hit 78 running jobs |
| Jobs | all 100,000 succeeded, the 5 poison pills are dead after three attempts each, none is missing |
| Attempts | 142 ended with their worker, because of a kill or a pill |
| Effects | 100,000, one for each job |
| The thirteen queries | no violation |
| Time | 281 s |

The effects are exactly one each because this handler's work and its completion commit together. A handler that writes
on its own can't have that. In the build's chaos test the plain one left 3,161 effects for 3,000 jobs (same laptop, 24
Dec 2026, `4af0147`), and the query for it said so.

Don't read a speed out of the time. Every eight seconds one of the four workers dies, and a new one needs a while to
start and to get fast. The [benchmark](#benchmarks) has the same jobs without that: 695 a second.

```
./scripts/chaos.sh
./scripts/chaos.sh --jobs 5000 --kills 4     # a small one
./scripts/chaos.sh --handler effect_plain    # has to fail: this handler isn't protected
./scripts/chaos.sh --keys 50                 # every second job has one of 50 serialization keys
./scripts/chaos.sh --schedule                # a cron schedule fires every second beside the jobs
./scripts/chaos.sh --dashboard               # to watch it happen at localhost:3000
```

It doesn't touch the database that `docker compose up` uses.

## Failure modes

All 59, with what the system does and how each is noticed in production, are in
[docs/failure-modes.md](docs/failure-modes.md). These are the ones interviewers ask about. Every row is a test, and the
document names the methods:

| What goes wrong | What happens | The test |
|---|---|---|
| A worker is killed with `SIGKILL` in the middle of a job | Its lease ends, and the job goes back to the queue. What a transactional handler had written is rolled back | `ChaosTest`; whole containers in `scripts/chaos.sh` |
| A worker freezes, its job is done by another one, and it wakes up | Its completion no longer has the right token, so it's refused and its effect is rolled back | `ZombieWorkerTest` |
| The completion commits, but the worker never hears of it | The job stays done. Nothing is done again | `JobRunnerTest` |
| A job kills its worker every time | It runs out of attempts and is dead, because an attempt counts from the claim | `PoisonPillTest` |
| A dependency is down, and thousands of jobs fail together | They come back spread over time, and the queue can be paused | `RetryDelayTest`, `ChangedQueueTest` |
| A producer doesn't hear the answer and enqueues again | With an `Idempotency-Key` it gets the job that's there already | `EnqueueRaceTest` |
| Two workers want two jobs of the same key | One gets its job, and the other looks for another one | `SerializationKeyTest` |
| Three schedulers see the same cron time come | One job | `CompetingSchedulersTest` |
| Nothing ran for a week, and a schedule was due every second | Its policy decides once for the whole gap: one job, a few, or none | `SchedulerTest` |
| A handler hangs | With a time limit it's interrupted, and its job is tried again | `MaxRuntimeTest` |

## Benchmarks

Measured on my laptop on 31 Dec 2026, at commit `373b55b`: Intel i7-1260P, plugged in, Windows with WSL2, 6 CPUs and 7.8
GiB for Docker. PostgreSQL 16 has 2 of these CPUs and 1.5 GiB, and it waits for the disk at every commit (`fsync` and
`synchronous_commit` are on). The workers and the load generator are on the same machine. Every run begins with an empty
queue, gets its jobs, has its tables analyzed, warms up for at least 12 s and is measured for 20 s. The numbers are the
medians of the runs.

**How many jobs a second?** There are always more jobs than the workers can do. A job inserts one row, works for so
long, and commits. So the ones with 0 ms have an effect that could be lost, too.

| Works for | Workers x threads | Jobs/s | lowest ‑ highest | They could do | Database CPUs, of 2 | Claim p50 ms | p99 ms | Lost / twice / violations | Runs |
|---|---|---|---|---|---|---|---|---|---|
| 0 ms | 1 x 5 | 883 | 720‑956 |  | 0.94 | 1.8 | 4.5 | 0 / 0 / 0 | 3 |
| 0 ms | 2 x 5 | 1,212 | 1,021‑1,476 |  | 1.67 | 2.8 | 6.7 | 0 / 0 / 0 | 3 |
| 0 ms | 4 x 5 | 1,331 | 1,154‑1,918 |  | 1.95 | 3.9 | 29 | 0 / 0 / 0 | 3 |
| 20 ms | 1 x 5 | 182 | 175‑182 | 250 | 0.31 | 2.1 | 4.9 | 0 / 0 / 0 | 3 |
| 20 ms | 4 x 5 | 695 | 630‑777 | 1,000 | 1.39 | 2.8 | 9.1 | 0 / 0 / 0 | 3 |
| 20 ms | 8 x 5 | 958 | 879‑1,187 | 2,000 | 1.90 | 5.1 | 35 | 0 / 0 / 0 | 3 |
| 200 ms | 4 x 5 | 95 | the same | 100 | 0.18 | 2.7 | 9.1 | 0 / 0 / 0 | 2 |

**What is `SKIP LOCKED` worth?** The same smallest jobs, and a second image in which one line of the SQL differs: its
claims wait for locked rows. A process has one thread that claims, so 16 x 1 has sixteen of them and 4 x 5 has four.

| Claimers | Workers x threads | The claim | Jobs/s | lowest ‑ highest | Claim p50 ms | p99 ms | Lost / twice / violations | Runs |
|---|---|---|---|---|---|---|---|---|
| 4 | 4 x 5 | skips | 1,331 | 1,154‑1,918 | 3.9 | 29 | 0 / 0 / 0 | 3 |
| 4 | 4 x 5 | waits | 725 | 634‑816 | 4.5 | 100 | 0 / 0 / 0 | 2 |
| 16 | 16 x 1 | skips | 733 | 635‑831 | 6.7 | 35 | 0 / 0 / 0 | 2 |
| 16 | 16 x 1 | waits | 285 | 253‑317 | 6.1 | 414 | 0 / 0 / 0 ¹ | 2 |

¹ The script reported one lost job and one violation here, and it was wrong. The job was in the queue, waiting for its
second attempt. [docs/benchmarks](docs/benchmarks/README.md) shows it, and the script is fixed.

**The other questions:**

| Question | Answer |
|---|---|
| How long does a job take from the enqueue to its end, when nothing piles up? | At 100 jobs a second the median is 57 ms and the 99th percentile 226 ms, at 500 a second 108 and 237 ms. Nearly all of it is waiting for a worker to look again, every 250 ms |
| A worker is killed. When are its jobs done after all? | After 33 s (32.6-34.3) with the default lease of 30 s, after 13.3 s (13.2-14.6) with one of 10 s |
| Is a long queue slower? | A little. A million waiting jobs did 4 to 6 % less than ten thousand in the same round. Counting them for the metrics takes 0.44 s, every 5 s |
| What if all jobs have the same serialization key? | 6 jobs a second with 100,000 of them waiting. With a thousand keys it's 1,028 |
| What does a transaction do that somebody has forgotten? | It took the rate from 774 to 250 jobs a second within 100 s, and it was still falling. The limit of 60 s that `docker-compose.yml` sets ends it, and the rate was back at 1,354 at once |

What it shows:

- **The database is the limit, and not the number of workers.** With four workers PostgreSQL used 1.95 of its 2 CPUs. A
  job costs it 1.5 ms of CPU time, so there's no more to get. At the same time its log is busy about 90 % of the time,
  one `fsync` after another, and three jobs share each of them.
- **With slower jobs the workers are the limit,** and then more of them help, until PostgreSQL's CPUs are used up again:
  that's where 8 x 5 is with 20 ms.
- **`SKIP LOCKED` is worth more, the more claimers there are.** In the same round it was 1.8 to 2.4 times as fast with
  four of them, and 2.5 to 2.6 times with sixteen. Without it, seven and twelve sessions on average did nothing but wait
  for a row.
- **Nothing came out wrong.** In all 61 runs together: 2,150,901 jobs, none lost and none done twice.

All tables, every number of every run and how to read them: [docs/benchmarks](docs/benchmarks/README.md).

**Caveats:** one laptop, one afternoon. The second of three rounds took about twice as long for the same statements as
the first. That's why the lowest and the highest are so far apart, and why the runs take turns. Everything shares six
CPUs, so the numbers are conservative and only compare with each other. The time was up before the last five runs, so
some rows have two.

**Run it again:**

```
./scripts/bench.sh            # three rounds, less than 90 minutes
./scripts/bench.sh --quick    # one round with short runs, to see whether it works here
```

It can be stopped whenever you want, and the same command goes on. What it does to make a number worth something is in
[docs/design.md](docs/design.md), section 8.

## Design decisions and scaling

The ones that shape everything else, from [DECISIONS.md](DECISIONS.md), each with the evidence behind it:

- **The queue lives in PostgreSQL** (T-D-1), so a job can be enqueued together with the data it's about. The price is
  the limit in the table above.
- **A lease and a token own a job, and no open transaction** (T-D-2). A row that stays locked for as long as the job
  runs would be simpler. It would also keep PostgreSQL from cleaning up, and the table above shows what that costs.
- **An attempt counts from the claim** (T-D-3), because a job that kills its worker never reports a failure.
- **Nobody is the leader** (T-D-6). Every process has a reaper and a scheduler, and row locks and primary keys make it
  harmless if two do the same.
- **A handler may do its work in the job's transaction** (T-D-14). Then its effect and the completion are one commit.
  The plain handler shows what happens without that.

What breaks first at ten times and at a hundred times the load, and what I'd change: [SCALING.md](SCALING.md).

## API

Everything under `/v1` needs the header `Authorization: Bearer <token>`, with the token from `TASKRELAY_API_TOKEN`.
Errors are `application/problem+json` with a `code`, such as `UNKNOWN_JOB_TYPE` or `IDEMPOTENCY_KEY_REUSED`. The full
contract is in [docs/design.md](docs/design.md), section 6.

| Request | What it does |
|---|---|
| `POST /v1/jobs` | enqueues a job: `type`, and if needed `queue`, `payload`, `priority`, `run_at` or `delay_seconds`, `max_attempts`, `dedupe_key`, `serialization_key`. The header `Idempotency-Key` makes it safe to repeat |
| `GET /v1/jobs/{id}` | the job with all its attempts |
| `GET /v1/jobs` | the jobs of a queue, a status or a type, page by page |
| `POST /v1/jobs/{id}/cancel` | ends a job that is still waiting |
| `POST /v1/jobs/{id}/replay` | gives a dead job another chance |
| `POST /v1/queues/{name}/replay-dead?limit=100&spread_seconds=60` | the same for many, spread over time |
| `GET /v1/queues`, `GET /v1/queues/{name}` | the settings of all queues or of one, and how many jobs are queued, running and dead |
| `PUT /v1/queues/{name}` | creates a queue or changes it: `{"max_attempts": 20, "lease_seconds": 30, "paused": false}`. What is left out stays as it is |
| `POST /v1/queues/{name}/pause`, `/resume` | stops and restarts it. What is running goes on to its end |
| `POST /v1/schedules` | creates a cron schedule |
| `GET /v1/schedules`, `GET /v1/schedules/{id}` | all of them, or one with its last runs |
| `PATCH` or `DELETE /v1/schedules/{id}` | changes one, deletes one |
| `POST /v1/schedules/{id}/trigger` | runs it now |

## Repo layout

```
taskrelay-core/   the queue. Plain JDBC and no Spring
  src/main/java/.../taskrelay/
    (top)         what a program calls: JobClient, JobSpec, the two kinds of handlers, reading jobs, queue settings
    worker/       a worker: poller, claimer, handler threads, heartbeats, and JobRunner, which ends every job
    background/   the reaper and the purge, and the loop that everything that repeats runs in
    schedule/     cron: the scheduler, which due times to run, changing schedules
    sql/          runs the statements, with their time limit
    metrics/      what the core tells whoever counts
  src/main/resources/.../sql/statements.sql   every statement of the queue, in one file
  src/main/resources/db/migration/            the schema
  src/test/java/.../taskrelay/
    schema/, statements/    what the database refuses, and each statement by itself
    worker/, schedule/      threads, freezes, crashes, shutdowns, and schedulers that compete
    chaos/, mutants/        the chaos test, and the eleven broken copies that the tests have to catch
    invariants/             the queries of verify.sql, and thirty-six kinds of damage that they have to notice
    benchmark/              whether the benchmark can add up
taskrelay-app/    Spring Boot around it: the REST API, configuration, metrics, demo handlers
docs/             design, invariants, failure modes, metrics, usage, status; benchmarks/ for the results
ops/              Prometheus and the Grafana dashboard
scripts/          chaos.sh, bench.sh and verify.sql
```

## Limitations and what's next

- One PostgreSQL, so one machine for all writes: [SCALING.md](SCALING.md) says where the limit is and what would replace
  it.
- A single serialization key with a long backlog is slow, 6 jobs a second with 100,000 waiting. The workers start one of
  them each time they look, and a look while it runs walks past all the others. A worker that goes on with the next job
  of its key by itself would help, and it isn't built.
- Workers poll. In an idle queue a new job waits for up to a second. `LISTEN/NOTIFY` as a wake-up on top is the clear
  next step.
- Handlers are Java, and the queue is PostgreSQL only. There's no user interface besides Grafana, no jobs that wait for
  other jobs, and no fairness between tenants.
- The API has one token for everybody. It's infrastructure for services that trust each other, and not something for the
  open internet.
- Not tested: PostgreSQL itself killed in the middle of the load, and PgBouncer in between
  ([docs/failure-modes.md](docs/failure-modes.md), T-F-7 and T-F-18).

## Stack

Java 25, plain JDBC, Spring Boot 4 (the app only), Flyway, PostgreSQL 16, JUnit and Testcontainers. Prometheus and
Grafana for whoever wants to look. No Redis, no Kafka and no scheduler library: the point is how far PostgreSQL alone
goes.

## How this was built

The code in this repository was written with Claude (Anthropic's AI assistant). I review and commit each step, and CI
runs the test suite on every push.

## License

MIT
