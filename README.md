# TaskRelay

A durable job queue and cron scheduler on PostgreSQL. Kill its workers with `kill -9` at random and every job still
ends finished or explained, with nothing lost or stuck. A job whose handler writes to the same database gets its
effect applied exactly once.

[![ci](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml)

**Status: under construction.** The first paragraph is the goal, not yet a result. Today workers claim jobs, run them,
keep their leases alive, retry failures, take over the jobs of a worker that died, and hand unfinished jobs back when
they are shut down. A job that ran out of attempts can be replayed. On every push, a chaos test lets some workers die
and others freeze in the middle of their jobs, and eleven broken copies of the SQL have to be caught by the tests. The
big run that kills whole processes at random, the REST API, cron and the metrics are still to come. The queue is added
one step at a time; [docs/STATUS.md](docs/STATUS.md) says where it is, and [docs/design.md](docs/design.md) is the
design it follows. [docs/invariants.md](docs/invariants.md) lists what it guarantees, with the test behind each
guarantee, and [docs/failure-modes.md](docs/failure-modes.md) what can go wrong and what happens then.

## Run it

Needs Docker. This starts PostgreSQL, the API and two workers:

```
docker compose up --build -d --wait
```

There is no HTTP endpoint for jobs yet, so they go in through SQL. Here are 20 jobs of five seconds each. Kill a worker
while it's busy with some of them:

```
docker compose exec postgres psql -U relay_owner -d taskrelay -c \
  "INSERT INTO jobs (queue, type) SELECT 'default', 'effect_slow' FROM generate_series(1, 20)"
docker kill -s SIGKILL taskrelay-worker-1
```

Its jobs stay `running` until their leases end, 30 seconds at most. Then they go back to the queue, and the other worker
does them. The history shows both attempts:

```
docker compose exec postgres psql -U relay_owner -d taskrelay -c \
  "SELECT job_id, attempt_no, worker_id, outcome FROM job_attempts ORDER BY job_id, attempt_no"
```

A worker that is stopped properly loses no time. `docker stop taskrelay-worker-2` gives its jobs 20 seconds to finish,
and puts those that don't back into the queue at once, without counting the attempt.

Is everything as it should be? [scripts/verify.sql](scripts/verify.sql) asks twelve questions, one for each thing that
must never happen, such as an effect that was applied twice or a job that got stuck. Once the jobs are done, this prints
nothing:

```
docker compose exec -T postgres psql -U relay_owner -d taskrelay -At < scripts/verify.sql
```

## Run the tests

Needs JDK 25 and a running Docker daemon: the tests start a real PostgreSQL 16 with Testcontainers.

```
./mvnw verify
```

## Modules

- `taskrelay-core`: the queue. Plain JDBC, no Spring, so any Java program can embed it.
- `taskrelay-app`: Spring Boot around the core, with the REST API, configuration, metrics and demo handlers.

## Stack

Java 25, plain JDBC, Spring Boot 4 (the app only), Flyway, PostgreSQL 16, JUnit and Testcontainers. No Redis, no Kafka
and no scheduler library: the point is how far PostgreSQL alone goes.

## How this was built

The code in this repository was written with Claude (Anthropic's AI assistant). I review and commit each step, and
CI runs the test suite on every push.

## License

MIT
