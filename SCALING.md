# Scaling notes

What TaskRelay handles today, what would break first with ten and a hundred times the load, and what I'd change. What
was measured says where and when. Everything else is reasoning: where I'd expect the limit to be, and what I'd measure
to find out.

## Handles today

**Measured** on my laptop, 31 Dec 2026, commit `373b55b` (i7-1260P, WSL2; PostgreSQL limited to 2 CPUs; the workers and
the load generator on the same machine; the tables are in the README and in
[docs/benchmarks](docs/benchmarks/README.md)):

- About 1,330 jobs a second with four workers, each job one inserted row and a commit. PostgreSQL uses 1.95 of its 2
  CPUs then. A job costs it 1.5 ms of CPU time and about 1.6 KB of log.
- 958 a second with eight workers and jobs that take 20 ms, and PostgreSQL is at 1.90 CPUs. 95 of 100 possible with jobs
  that take 200 ms, and it's at 0.18.
- At 500 jobs a second that come one by one, the median job is done 108 ms after its enqueue and the slowest hundredth
  after 237 ms.
- A million waiting jobs cost 4 to 6 % of the rate, compared with ten thousand.
- 100 heartbeats a second cost 0.03 of a CPU.
- In 61 runs, 2,150,901 jobs, no job was lost and none had its effect twice.

**Measured** in the build sandbox (the size of rows doesn't depend on the machine): a finished job takes about 550 bytes
with its attempt and all indexes, if its payload is small. So a week that is kept, at ten million jobs a week, is 5.5
GB.

## At 10x: what breaks first, and what I'd change

That would be some 13,000 of the smallest jobs a second.

1. **PostgreSQL's CPUs, and right behind them its log.** At 1.5 ms per job, 13,000 jobs a second are 20 CPUs, if nothing
   else got in the way. Something would: there's one log, and in the benchmark it was busy about 90 % of the time as
   well, one `fsync` after another with three jobs in each. A larger machine helps with both, and it's the first thing
   to do, because it costs no code. *Change after that:* fewer statements and fewer commits per job. Today a job is half
   a claim, a completion, the end of its attempt, and a commit of its own. The jobs of plain handlers could be completed
   together, ten or a hundred in one statement every few milliseconds. The price is that a crash in those milliseconds
   repeats all of them. Transactional handlers can't share a commit that easily: one that fails would take the others
   with it.

2. **Vacuum.** Every job leaves dead rows and dead index entries, and each vacuum reads all indexes of a table that
   keeps a week of finished jobs. At this rate the 20,000 dead rows are there within a second or two, so vacuum never
   stops. *Change:* `jobs` keeps only what is waiting or running. A finished job moves into a table with a partition for
   each day, and old days are dropped instead of deleted. The `enqueue_key`s need a table of their own then, because
   they have to stay unique across the days (T-D-15).

3. **A transaction that somebody has forgotten.** The benchmark's fell to a third of its rate within 100 s because of
   one, and the more jobs are done meanwhile, the faster it goes. The limit of 60 s would let in ten times as much.
   *Change:* a shorter limit, a few seconds for whoever shares the database with the queue. Or a PostgreSQL of its own
   for the queue, which gives up the enqueue in the same transaction.

4. **Heartbeats.** One statement and one commit for each running job every ten seconds. If 100,000 jobs run at the same
   time, that's 10,000 a second, and at 0.3 ms each they cost PostgreSQL three CPUs. *Change:* one statement per worker
   for all its jobs. They'd succeed or fail together, except that a job that was taken away simply doesn't come back in
   the answer.

5. **Connections.** A worker has 11 for its 5 threads. Nineteen workers already have more than the 200 that
   `docker-compose.yml` allows. *Change:* PgBouncer in transaction mode. The queue needs nothing from a session (no
   `LISTEN`, no session locks), so it should work, but the driver's prepared statements need the pooler's support, and
   it isn't tested. Or fewer and larger workers.

6. **A hot serialization key.** One key does 6 jobs a second with 100,000 waiting, and ten times the hardware doesn't
   change that. The workers start one job of it whenever they look, and a look while that one runs walks past all the
   others and takes 35 ms. *Change:* whoever has finished a job with a key goes on with the next one of the same key at
   once. And a small table with the next job of each key takes the walk away.

7. **Counting the queue.** The metrics count all waiting jobs every 5 s. That's 0.44 s for a million, so probably about
   4 s for ten. *Change:* count up to a limit and say "more than", or look less often. The age of the oldest waiting
   job, which is what an alert needs, isn't found by counting.

8. **Polling** isn't on this list for its load. A look that finds nothing costs well under a millisecond, and a hundred
   idle workers look a few hundred times a second. It's here for the wait: a quarter of a second with work around, up to
   one without. *Change:* `LISTEN/NOTIFY` to wake a worker up, with polling behind it.

What I'd measure first: the benchmark with 4 and 8 CPUs for PostgreSQL. If the rate follows the CPUs, the log isn't the
limit yet. If it doesn't, completing jobs in batches comes first.

## At 100x: what breaks first, and what I'd change

1. **One primary.** 130,000 jobs a second are several commits per job on one machine's log, whatever the machine.
   *Change:* several databases. The natural cut is where the application's data is cut, by customer for example, because
   a job should stay in the database of the data it's about. Then the enqueue in the same transaction and the
   exactly-once effects still work, inside each shard. A worker takes jobs from several shards in turns, as it does with
   several queues today. What gets lost: the keys are unique per shard only, so whoever uses one has to choose the shard
   by it, and "all dead jobs" becomes a question to many databases.

2. **Not everything belongs in this queue any more.** Clicks, logs and other streams with many small events, where one
   more or less doesn't matter and several consumers want the same ones, go to Kafka. Work that has nothing to do with a
   transaction and may wait goes to SQS or something like it. PostgreSQL keeps what has to be enqueued together with a
   business change, what has to have its effect exactly once, and what is planned for later. Orders are of that kind,
   and there are far fewer of them than clicks.

3. **Fairness.** One customer with a million jobs stands in front of everybody else in the same queue. That can be a
   problem long before 100x. Queues and priorities help with a handful of kinds of work, and not with ten thousand
   customers. *Change:* a limit of running jobs per customer, which needs a counter that all workers share, or taking
   turns between customers in the claim, which needs another index.

4. **Cron and shards.** A schedule and its job are one transaction today. If the job belongs into another shard they
   can't be. *Change:* the scheduler enqueues with an `enqueue_key` made of the schedule and its due time. Then it can
   try again as often as it likes, and there's still one job.

5. **Looking at it.** Lists of jobs, dashboards and `verify.sql` go to a replica. It's a moment behind, and for these
   that's fine. A claim can never go there.

## Not built, on purpose

Workflows and jobs that wait for other jobs. Limits per type of job and fairness between customers. More than one
region. A user interface. Exactly-once effects in other systems, because nobody can promise those. And `LISTEN/NOTIFY`,
a request that enqueues many jobs, and queues with weights: they were in the plan as extras, and v1.0 does without them.
