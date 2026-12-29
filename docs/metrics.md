# Metrics

What Prometheus finds at `/actuator/prometheus`, what each number is good for, and which ones to be woken up by. A test
reads a real scrape and checks that every metric named here, in [failure-modes.md](failure-modes.md), in
[design.md](design.md) and on the dashboard is in it, and that none is missing here
(`ScrapeTest.everyMetricThatIsNamedSomewhereIsThereAndEveryOneHasItsLineInTheDocs`).

## The dashboard

```
docker compose --profile metrics up --build -d --wait
```

Then it's at [localhost:3000](http://localhost:3000), and Prometheus is at [localhost:9090](http://localhost:9090), both
on this machine only. Everybody may look, and nobody can change anything: the dashboard is a file,
`ops/grafana/dashboards/taskrelay.json`. Change the file, and Grafana has it ten seconds later.
`ops/prometheus/prometheus.yml` says whom Prometheus asks. It finds the workers by the name of their service, so new
ones are there by themselves: `docker compose up -d --scale worker=4`. To stop all of it, say the profile again, or
these two stay: `docker compose --profile metrics down`.

To see it move, let workers die. `./scripts/chaos.sh --jobs 20000 --kills 8 --dashboard` does it with a database of its
own. A killed worker doesn't come back, so it can't write too late. For that one has to be frozen for longer than its
lease, while it has a job:

```
docker pause taskrelay-worker-1; sleep 45; docker unpause taskrelay-worker-1
```

What to expect: a gap where the database couldn't be asked, or the API's process was down. "No answer" in red instead of
an old number. And nothing at all in the panels about times when nobody has claimed or finished a job: there is no half
of nothing.

## If you only alert on one thing

**`taskrelay_oldest_ready_age_seconds`: how long the oldest job that could run has been waiting.** Whatever goes wrong,
sooner or later jobs wait: no worker is left, all slots are stuck, the workers are too slow, the database is, or
somebody has enqueued a million jobs. It says what the people behind the jobs notice, in seconds, so you know what a
good limit is without knowing the system. The depth doesn't say that: 10,000 jobs are nothing if they're gone in a
minute, and one is a problem if it has waited for an hour.

It's 0 for a paused queue, because somebody has decided that its jobs wait. So a second alert should ask whether a queue
has been paused for too long. And it isn't there at all if the database can't be asked or the API's process is down, so
a third one should ask for that:

```
max by (queue) (taskrelay_oldest_ready_age_seconds) > 300        for 1m
min_over_time(taskrelay_queue_paused[1h]) == 1
absent(taskrelay_oldest_ready_age_seconds >= 0)                  for 2m
```

These come next. They say why, and some say it earlier:

| Alert | What it means |
|---|---|
| `max(taskrelay_expired_running_jobs) > 0` for longer than two leases | Nobody takes lost jobs back: no reaper is running, or something is in its way |
| `max by (queue) (taskrelay_oldest_running_age_seconds)` higher than any job should take | A handler hangs that has no time limit |
| `taskrelay_slots_stuck > 0` | A handler has a limit and ignores it. That slot comes back only when the process is restarted |
| `increase(taskrelay_dead_total[1h]) > 0` | Somebody has to look at a job |
| `max(taskrelay_schedules_behind) > 0` for a minute | A cron schedule doesn't run |
| `max(taskrelay_purge_kept_jobs) > 0`, and growing | Old jobs can't be deleted. The log says which table needs them |

## What happens in a process

Every process counts for itself and begins at zero, so look at rates, and add them up: `sum(rate(...[1m]))`. First the
rate, then the sum. The other way round, a worker that is restarted looks like a fall of the sum, and `rate` takes that
for a new beginning of all of them.

| Metric | Labels | What it says |
|---|---|---|
| `taskrelay_jobs_claimed_total` | `queue` | Jobs that a worker has taken |
| `taskrelay_attempts_total` | `queue`, `type`, `outcome` | How they ended in that worker: `succeeded`, `failed` (tried again, or dead), or `released` (given back because the worker was closing or didn't know the type; the attempt doesn't count) |
| `taskrelay_dead_total` | `queue`, `type` | Jobs that are dead now, whoever found out: the worker, or a reaper after the last attempt was lost |
| `taskrelay_job_duration_seconds` | `queue`, `type` | How long the handler took. A histogram |
| `taskrelay_job_wait_seconds` | `queue` | How long the job had been ready when it was claimed, by the database's clock. A backoff doesn't count, a pause and a busy serialization key do. A histogram |
| `taskrelay_claim_duration_seconds` | | How long the database took for one look for jobs, whether there were any or not. When the table is bloated or a plan is bad, it shows here first. A histogram |
| `taskrelay_leases_expired_total` | | Jobs that a reaper took back. Its worker was killed, frozen or cut off, or the handler didn't stop at its limit. Without any of these it should stand still |
| `taskrelay_fenced_total` | `op` | Writes that the database refused, because the job wasn't this worker's any more: `heartbeat`, `complete`, `fail`, `release`. Each is a worker that was too late and did no harm. One such worker can count twice, first with its heartbeat and then with its result |
| `taskrelay_heartbeat_failures_total` | | Leases that couldn't be renewed at the first try. A few are nothing. Many mean that the database is slow or away, and expired leases come next |
| `taskrelay_over_limit_total` | `queue`, `type` | Handlers that were interrupted because they ran for longer than they may |
| `taskrelay_unknown_type_total` | `queue` | Jobs that were given back because the worker has no handler for them: an old worker during a deploy, or a type that nobody knows. The log says which |
| `taskrelay_schedule_runs_total` | `outcome` | Runs of cron schedules that got their job (`enqueued`), and gaps that were left out after an outage (`skipped`, one for each gap) |
| `taskrelay_purged_rows_total` | `table` | Old rows that were deleted from `jobs`, `schedule_runs` and `workers` |
| `taskrelay_slots`, `taskrelay_slots_busy`, `taskrelay_slots_stuck` | | How many jobs a worker can run at once, how many it does, and how many slots are lost to handlers that don't stop. Only workers have them |
| `hikaricp_connections_pending` | `pool` | Threads that wait for a connection. In a worker it should always be 0 |

The histograms also have a `_max`, the highest value of the last minutes, which Micrometer adds.

## What only the database knows

The API's process asks the database every five seconds (`taskrelay.metrics.every`), and a scrape reads what it has
found. The workers don't report these numbers. They are about the whole database, so each worker would say the same, and
`sum()` would multiply it. With more than one API process that happens too, so **use `max`, never `sum`**. The dashboard
does.

| Metric | Labels | What it says |
|---|---|---|
| `taskrelay_queue_depth` | `queue`, `status` | Jobs that are `queued` (ready, delayed, or between two attempts), `running` or `dead` |
| `taskrelay_oldest_ready_age_seconds` | `queue` | See above. A job whose serialization key is busy counts: nobody has decided that it waits, it's just late |
| `taskrelay_oldest_running_age_seconds` | `queue` | How long the job that has been running for the longest time has been, since its claim |
| `taskrelay_expired_running_jobs` | `queue` | Jobs whose lease is over and that no reaper has taken back yet. For a moment, after a crash, that's normal |
| `taskrelay_queue_paused` | `queue` | 1 if it is |
| `taskrelay_workers_alive` | | Workers that take jobs. Each says every ten seconds that it's there, and says goodbye when it's stopped. One that was killed can't, and counts for up to half a minute more |
| `taskrelay_schedules_behind` | | Schedules that have been due for more than half a minute |
| `taskrelay_purge_kept_jobs` | `reason` | Old jobs that can't be deleted: another table needs them (`in_use`), or the database refuses for another reason (`refused`) |
| `taskrelay_oldest_transaction_age_seconds` | | How long the oldest open transaction has been open. As long as it is, vacuum can't clean up, and every claim gets slower. Transactions of other database users count only if the queue's user may see them (`pg_read_all_stats`) |
| `taskrelay_table_size_bytes`, `taskrelay_table_dead_rows` | `table` | `jobs`, `job_attempts` and `schedule_runs` with their indexes, and how many old versions of rows are in them (an estimate of PostgreSQL's) |

**If the database can't be asked** for three intervals, 15 s, they are `NaN`, which Grafana draws as a gap. The last
number may be wrong by then, and a flat line would look as if all were well. A queue that is empty says 0 and doesn't
keep its last number.

## Labels that can't grow without a limit

Each value of a label is a time series of its own, in this process and in Prometheus. Types of jobs and names of
schedules are up to whoever enqueues, and a client with a bug could make up a new one for every job. So:

- `type` is one of the types that have a handler. Everything else is `other`.
- `queue` has a hundred values at most. The rest are `other`, together.
- An unknown type and the name of a schedule aren't labels at all. They are where one looks next: in the log, and in
  `GET /v1/schedules`.
- There's no label for the worker. Prometheus adds `instance` by itself.

## Counters and the database

After a run in which nobody was killed, the counters of all processes together are exactly what the database says, for
every outcome (`ScrapeTest.theCountersAgreeWithTheDatabase`). They are counted after the commit, so a counter is never
ahead of the database because of a rollback. With kills it can be behind:

| | Database | Counters |
|---|---|---|
| A killed worker | has all of its results | It takes what it has counted since the last scrape with it |
| A new worker | has all of its results | What it counts before its first scrape is missing in `rate` and `increase`, up to ten seconds of it. Prometheus sees a counter that is at 300, and can't know that it began at zero. From then on all is right |
| A worker that was frozen and comes back | has refused its writes | While it's frozen, Prometheus can't ask it. `increase` over a time that is shorter than the freeze sees nothing, so the dashboard looks back five minutes for these |
| Killed between a commit and the count, or the answer to the commit was lost | One result | None |
| A claim whose answer was lost | The jobs are running, until their leases end | Not claimed, and later one expired lease each |
| `lease_expired` that becomes `fenced` | One row that changes | Two different counters: the reaper has counted an expired lease, and the worker that came back a refused write. So `taskrelay_leases_expired_total` is `lease_expired` and `fenced` in the table together |
| A replayed job | Not dead any more | `taskrelay_dead_total` has counted it, and counts it again if it dies again |
| Purged jobs | Gone, with their attempts | Still counted |

So counters are for rates and alarms. For "is everything right?" there is [scripts/verify.sql](../scripts/verify.sql),
which asks the database.

## Who can read this

`/actuator/prometheus` has no token, like the health check, because Prometheus and an orchestrator should need none. It
shows names of queues and types and how many jobs there are, and also what Spring Boot reports about the process. It has
nothing from any single job: no payload, no key, no error message and no id. The other endpoints of the actuator are
switched off.

It's on the same port as the API. In Compose that port is published on this machine only, and the workers' ports aren't
published at all: Prometheus reaches them inside Compose's network. Anywhere else, don't let your proxy pass on
`/actuator`, or give it a port of its own with `MANAGEMENT_SERVER_PORT`.
