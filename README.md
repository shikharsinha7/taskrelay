# TaskRelay

A durable job queue and cron scheduler on PostgreSQL. Kill its workers with `kill -9` at random and every job still
ends finished or explained, with nothing lost or stuck. A job whose handler writes to the same database gets its
effect applied exactly once.

[![ci](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml)
[![nightly chaos](https://github.com/shikharsinha7/taskrelay/actions/workflows/nightly.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/nightly.yml)

**Status: after `v0.1-core`, on the way to `v1.0`.** The queue works, and so does cron, and there's a dashboard. There's
a benchmark too, but its numbers from my laptop are still to come. On my laptop, `scripts/chaos.sh` killed a busy worker
container with `SIGKILL` 20 times while four of them worked through 100,000 jobs. Afterwards no job was missing or
stuck, and no effect was applied twice ([the numbers](#kill-it-at-random)).

Workers claim jobs, run them, keep their leases alive, retry failures, take over the jobs of a worker that died, and
hand unfinished jobs back when they are shut down. Jobs can be enqueued, looked at, cancelled and replayed over HTTP,
and queues can be set up, paused and resumed. Cron schedules turn into jobs, each due time once, though every process
runs a scheduler and none of them is the leader. On every push, a chaos test lets some workers die and others freeze in
the middle of their jobs, and eleven broken copies of the SQL have to be caught by the tests.

[docs/STATUS.md](docs/STATUS.md) says where the project is, and [docs/design.md](docs/design.md) is the design it
follows. [docs/invariants.md](docs/invariants.md) lists what it guarantees, with the test behind each guarantee, and
[docs/failure-modes.md](docs/failure-modes.md) what can go wrong and what happens then.
[docs/metrics.md](docs/metrics.md) has every metric, and the one to be woken up by.

## Run it

Needs Docker. This starts PostgreSQL, the API and two workers:

```
docker compose up --build -d --wait
```

Every request under `/v1` needs a token. Compose sets one for local use only, `local-dev-token`; put your own into
`TASKRELAY_API_TOKEN`. Enqueue a job, and look at it with the `id` from the answer:

```
AUTH='Authorization: Bearer local-dev-token'
curl -H "$AUTH" -H 'Content-Type: application/json' -H 'Idempotency-Key: order-42' \
  -d '{"type": "effect", "payload": {"n": 42}}' localhost:8080/v1/jobs
curl -H "$AUTH" localhost:8080/v1/jobs/1
```

Send the first request again, and the answer is the same job, with `"deduplicated": true`. The key is remembered as long
as the job is there, and that is until seven days after it has finished (see [below](#what-is-deleted)).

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

Something the jobs depend on is down? Pause the queue. New jobs are still accepted, those that are running go on to
their end, and nothing else starts until the queue is resumed:

```
curl -X POST -H "$AUTH" localhost:8080/v1/queues/default/pause
curl -X POST -H "$AUTH" localhost:8080/v1/queues/default/resume
```

A claim that is on its way at that very moment may still take its jobs. What exactly a pause guarantees, and why not
more, is in [docs/design.md](docs/design.md), section 6, together with all errors. Those are `application/problem+json`
with a `code`. The other requests:

| Request | What it does |
|---|---|
| `GET /v1/queues`, `GET /v1/queues/{name}` | the settings of all queues or of one, and how many jobs are queued, running and dead |
| `PUT /v1/queues/{name}` | creates a queue or changes it: `{"max_attempts": 20, "lease_seconds": 30, "paused": false}`. What is left out stays as it is |
| `POST /v1/jobs/{id}/cancel` | ends a job that is still waiting |
| `POST /v1/jobs/{id}/replay` | gives a dead job another chance |
| `POST /v1/queues/{name}/replay-dead?limit=100&spread_seconds=60` | the same for many, spread over time |
| `GET /v1/schedules`, `PATCH` or `DELETE /v1/schedules/{id}` | lists all cron schedules, changes one, deletes one. See below |

A job can have a `priority` from -10 to 10. Higher ones go first, but only within their queue, and only among jobs that
all have a `serialization_key` or all have none. Those two kinds take turns, whatever their priorities.

Of the jobs with the same `serialization_key`, for example an account number, only one is `running` at a time. A worker
that freezes for longer than its lease can still be at its job when the next one of the key begins. If the handler does
its work in the job's transaction, nothing of the late one counts. For other work, read
[docs/design.md](docs/design.md), section 6, before you rely on a key.

A cron schedule enqueues a job whenever it's due. The expression has six fields, with the seconds first, and means the
clocks of its time zone. This one is due every ten seconds; `0 0 9 * * MON-FRI` would be nine o'clock on weekdays:

```
curl -H "$AUTH" -H 'Content-Type: application/json' localhost:8080/v1/schedules \
  -d '{"name": "often", "cron_expr": "*/10 * * * * *", "timezone": "Asia/Kolkata", "job_type": "effect"}'
curl -H "$AUTH" localhost:8080/v1/schedules/1
curl -X POST -H "$AUTH" localhost:8080/v1/schedules/1/trigger
curl -X PATCH -H "$AUTH" -H 'Content-Type: application/json' -d '{"enabled": false}' localhost:8080/v1/schedules/1
```

On the two days on which clocks change for summer, a time can be missing or come twice, and then so does the run. A
daily job that has to run once is best in `UTC` or at another hour than one or two at night.

The second request shows when it runs next and what its last runs were, the third runs it at once, and the fourth
switches it off. If everything was down when a schedule was due, its `missed_run_policy` decides: only the newest of the
missed times runs (`SKIP_TO_LATEST`, the default), up to `catch_up_limit` of them do (`CATCH_UP`), or none that is older
than `grace_seconds` (`IGNORE`). After a week without a scheduler that's still one decision and not one per second. The
details are in [docs/design.md](docs/design.md), sections 6 and 7.

A handler that hangs is ended if it was registered with a time limit. `effect_hangs` has one of five seconds, and hangs
at its first attempt:

```
curl -H "$AUTH" -H 'Content-Type: application/json' -d '{"type": "effect_hangs"}' localhost:8080/v1/jobs
```

Seconds later the job has succeeded at its second attempt, and the first one says that it ran for longer than its limit.
With `"payload": {"how": "sql"}` it hangs inside PostgreSQL, and that ends too. With `{"how": "stubborn"}` it ignores
every interrupt. Java can't end a thread, so that costs the worker one of its five slots until it's restarted, and the
job is done by somebody else.

A worker that is stopped properly loses no time. `docker stop taskrelay-worker-2` gives its jobs 20 seconds to finish,
and puts those that don't back into the queue at once, without counting the attempt.

### What is deleted

Finished jobs are deleted after seven days, and so are the runs of cron schedules, except the newest hundred of each.
Dead jobs stay. Every process looks every ten minutes, and begins right after it has started. Two things follow from
that:

- **An `Idempotency-Key` is forgotten together with its job.** A client that repeats its request later than seven days
  after the job has finished gets a second job. If your clients can be that late, keep the jobs for longer.
- On an old database, the first process with this feature deletes everything that is too old. Switch it off before
  the update if you want to keep it.

`TASKRELAY_RETENTION_KEEP_JOBS=30d`, `TASKRELAY_RETENTION_KEEP_RUNS` and `TASKRELAY_RETENTION_ENABLED=false` change it.
If a table of yours refers to `jobs` with a foreign key, its jobs are kept, unless you say `ON DELETE CASCADE` or `SET
NULL`, and the log says so.

### Is everything as it should be?

[scripts/verify.sql](scripts/verify.sql) asks thirteen questions, one for each thing that
must never happen, such as an effect that was applied twice or a job that got stuck. Once the jobs are done, this prints
nothing:

```
docker compose exec -T postgres psql -U relay_owner -d taskrelay -At < scripts/verify.sql
```

### Metrics and a dashboard

```
docker compose --profile metrics up --build -d --wait
```

This starts Prometheus and Grafana too, and the dashboard is at [localhost:3000](http://localhost:3000). There's nothing
to log in to and nothing to set up. The first time it downloads about 640 MB. Without the profile everything stays as it
was. To stop all of it, say the profile again: `docker compose --profile metrics down`.

Every process has its metrics at `/actuator/prometheus`, the API at `localhost:8080/actuator/prometheus`. A worker
counts what it does: claims, attempts and how they end, how long jobs wait and run, expired leases, writes that were
refused. The API's process also reports what only the database knows, such as how many jobs a queue has and how long the
oldest has been waiting. No token is needed, so don't let a proxy pass on `/actuator` to the outside.

If you alert on one thing, take `taskrelay_oldest_ready_age_seconds`. [docs/metrics.md](docs/metrics.md) says why.

## Kill it at random

`scripts/chaos.sh` starts four workers of its own and gives them 100,000 jobs. At 20 random moments it kills one of
them with `SIGKILL`, always one that is busy. Five more jobs are poison pills, which end the JVM that runs them. When
all is over, it counts the jobs, runs the thirteen queries, and ends with exit code 1 if anything is wrong:

```
./scripts/chaos.sh
./scripts/chaos.sh --jobs 5000 --kills 4                          # a small one
./scripts/chaos.sh --jobs 5000 --kills 4 --handler effect_plain   # has to fail: this handler isn't protected
./scripts/chaos.sh --keys 50                                      # every second job has one of 50 serialization keys
./scripts/chaos.sh --schedule                                     # a cron schedule fires every second beside the jobs
./scripts/chaos.sh --dashboard                                    # with the dashboard, to watch it happen: localhost:3000
```

It doesn't touch the database that `docker compose up` uses.

On my laptop, on 24 Dec 2026 at commit `4af0147` (i7-1260P, WSL2, Docker Desktop with 6 CPUs and 7.8 GiB of memory):

| | |
|---|---|
| Kills | 20, which hit 80 running jobs |
| Jobs | all 100,000 succeeded, the 5 poison pills are dead after three attempts each, none is missing |
| Attempts | 142 ended with their worker, because of a kill or a pill |
| Effects | 100,000, one for each job |
| The queries (twelve at that commit) | no violation |
| Time | 243 s |

The effects are exactly one each because this handler's work and its completion commit together. A handler that writes
on its own can't have that: in the build's chaos test on the same laptop, the plain one left 3,161 effects for 3,000
jobs, and the query for it said so.

Don't read a speed out of the time. Each job sleeps for 20 ms, so that a kill finds it at work, and the workers keep
dying. For that there's a benchmark:

```
./scripts/bench.sh            # three rounds, less than 90 minutes. Stop it whenever you want, and the same command goes on
./scripts/bench.sh --quick    # one round with short runs, to see whether it works here
```

It measures how the rate grows with the workers and what stops it, what `SKIP LOCKED` is worth, what a backlog, a hot
serialization key and heartbeats cost, how long a job takes from the enqueue to its end, how long until a killed
worker's jobs are done, and what one forgotten open transaction does to all of it.
[docs/design.md](docs/design.md), section 8, says how, and why the numbers can be trusted.

## Run the tests

Needs JDK 25 and a running Docker daemon: the tests start a real PostgreSQL 16 with Testcontainers.

```
./mvnw verify
```

## Modules

- `taskrelay-core`: the queue. Plain JDBC, no Spring, so any Java program can embed it. On a PostgreSQL of your own, set
  what [docker-compose.yml](docker-compose.yml) sets and explains there: `autovacuum_naptime`,
  `idle_in_transaction_session_timeout` and `client_connection_check_interval`.
- `taskrelay-app`: Spring Boot around the core, with the REST API, configuration, metrics and demo handlers.

## Stack

Java 25, plain JDBC, Spring Boot 4 (the app only), Flyway, PostgreSQL 16, JUnit and Testcontainers. Prometheus and
Grafana for whoever wants to look. No Redis, no Kafka and no scheduler library: the point is how far PostgreSQL alone
goes.

## How this was built

The code in this repository was written with Claude (Anthropic's AI assistant). I review and commit each step, and
CI runs the test suite on every push.

## License

MIT
