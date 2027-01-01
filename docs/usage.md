# Using TaskRelay

What the [README](../README.md) shows in one example each, in more detail. The examples need the stack from `docker
compose up --build -d --wait` and the token that Compose sets for local use:

```
AUTH='Authorization: Bearer local-dev-token'
```

What every request accepts and answers is in [design.md](design.md), section 6.

## The same request twice

With an `Idempotency-Key`, a client that didn't hear the answer can send its request again. The answer is the same job,
with `"deduplicated": true`:

```
curl -H "$AUTH" -H 'Content-Type: application/json' -H 'Idempotency-Key: order-42' \
  -d '{"type": "effect", "payload": {"n": 42}}' localhost:8080/v1/jobs
```

The key is remembered as long as the job is there, and that is until seven days after it has finished (see
[below](#what-is-deleted)).

## Pausing a queue

Something the jobs depend on is down? Pause the queue. New jobs are still accepted, those that are running go on to
their end, and nothing else starts until the queue is resumed:

```
curl -X POST -H "$AUTH" localhost:8080/v1/queues/default/pause
curl -X POST -H "$AUTH" localhost:8080/v1/queues/default/resume
```

A claim that is on its way at that very moment may still take its jobs. What exactly a pause guarantees, and why not
more, is in [design.md](design.md), section 6.

## Priorities and serialization keys

A job can have a `priority` from -10 to 10. Higher ones go first, but only within their queue, and only among jobs that
all have a `serialization_key` or all have none. Those two kinds take turns, whatever their priorities.

Of the jobs with the same `serialization_key`, for example an account number, only one is `running` at a time. A worker
that freezes for longer than its lease can still be at its job when the next one of the key begins. If the handler does
its work in the job's transaction, nothing of the late one counts. For other work, read [design.md](design.md), section
6, before you rely on a key.

## Cron

A cron schedule enqueues a job whenever it's due. The expression has six fields, with the seconds first, and means the
clocks of its time zone. This one is due every ten seconds; `0 0 9 * * MON-FRI` would be nine o'clock on weekdays:

```
curl -H "$AUTH" -H 'Content-Type: application/json' localhost:8080/v1/schedules \
  -d '{"name": "often", "cron_expr": "*/10 * * * * *", "timezone": "Asia/Kolkata", "job_type": "effect"}'
curl -H "$AUTH" localhost:8080/v1/schedules/1
curl -X POST -H "$AUTH" localhost:8080/v1/schedules/1/trigger
curl -X PATCH -H "$AUTH" -H 'Content-Type: application/json' -d '{"enabled": false}' localhost:8080/v1/schedules/1
```

The second request shows when it runs next and what its last runs were, the third runs it at once, and the fourth
switches it off. If everything was down when a schedule was due, its `missed_run_policy` decides: only the newest of the
missed times runs (`SKIP_TO_LATEST`, the default), up to `catch_up_limit` of them do (`CATCH_UP`), or none that is older
than `grace_seconds` (`IGNORE`). After a week without a scheduler that's still one decision and not one per second. The
details are in [design.md](design.md), sections 6 and 7.

On the two days on which clocks change for summer, a time can be missing or come twice, and then so does the run. A
daily job that has to run once is best in `UTC` or at another hour than one or two at night.

## A handler that hangs

A handler that hangs is ended if it was registered with a time limit. `effect_hangs` has one of five seconds, and hangs
at its first attempt:

```
curl -H "$AUTH" -H 'Content-Type: application/json' -d '{"type": "effect_hangs"}' localhost:8080/v1/jobs
```

Seconds later the job has succeeded at its second attempt, and the first one says that it ran for longer than its limit.
With `"payload": {"how": "sql"}` it hangs inside PostgreSQL, and that ends too. With `{"how": "stubborn"}` it ignores
every interrupt. Java can't end a thread, so that costs the worker one of its five slots until it's restarted, and the
job is done by somebody else.

## Stopping a worker

A worker that is stopped properly loses no time. `docker stop taskrelay-worker-2` gives its jobs 20 seconds to finish,
and puts those that don't back into the queue at once, without counting the attempt.

## What is deleted

Finished jobs are deleted after seven days, and so are the runs of cron schedules, except the newest hundred of each.
Dead jobs stay. Every process looks every ten minutes, and begins right after it has started. Two things follow from
that:

- **An `Idempotency-Key` is forgotten together with its job.** A client that repeats its request later than seven days
  after the job has finished gets a second job. If your clients can be that late, keep the jobs for longer.
- On an old database, the first process with this feature deletes everything that is too old. Switch it off before the
  update if you want to keep it.

`TASKRELAY_RETENTION_KEEP_JOBS=30d`, `TASKRELAY_RETENTION_KEEP_RUNS` and `TASKRELAY_RETENTION_ENABLED=false` change it.
If a table of yours refers to `jobs` with a foreign key, its jobs are kept, unless you say `ON DELETE CASCADE` or `SET
NULL`, and the log says so.
