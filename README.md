# TaskRelay

A durable job queue and cron scheduler on PostgreSQL. Kill its workers with `kill -9` at random and every job still
ends finished or explained, with nothing lost or stuck. A job whose handler writes to the same database gets its
effect applied exactly once.

[![ci](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/shikharsinha7/taskrelay/actions/workflows/ci.yml)

**Status: under construction.** The first paragraph is the goal, not yet a result: today the database schema and the SQL
of the queue are there, Java code can enqueue jobs, and an embedded worker claims and runs them. A failed job is retried
with a growing delay, or ends dead. A job that loses its worker isn't picked up again yet. The queue is added one step
at a time; [docs/STATUS.md](docs/STATUS.md) says where it is, and [docs/design.md](docs/design.md) is the design it
follows. [docs/invariants.md](docs/invariants.md) lists what it guarantees, with the test behind each guarantee, and
[docs/failure-modes.md](docs/failure-modes.md) what can go wrong and what happens then.

## Run it

Needs Docker.

```
docker compose up --build
```

Then `http://localhost:8080/actuator/health` should answer with `"status":"UP"`.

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
