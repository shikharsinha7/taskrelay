-- Every SQL statement the queue runs. SqlFile reads this file: a line "-- name: x" starts statement x, and :word is a
-- parameter. Schema and design: V1__core.sql and docs/design.md, section 7.

-- name: enqueue
-- No row back: a job with this enqueue_key, or a queued or running one with this dedupe_key, already exists.
-- A delay is added to the database's clock, so the caller's clock doesn't matter. :run_at is an absolute time instead.
-- max_attempts is the caller's, or else the queue's. An unknown queue is refused either way: by NOT NULL (23502) when
-- the value would have come from the queue, by the foreign key (23503) when the caller gave one.
INSERT INTO jobs (queue, type, payload, priority, run_at, max_attempts, dedupe_key, enqueue_key, serialization_key)
VALUES (:queue, :type, :payload::jsonb, :priority, COALESCE(:run_at::timestamptz, now() + make_interval(secs => :delay_seconds)),
        COALESCE(:max_attempts::int, (SELECT max_attempts FROM queues WHERE name = :queue)),
        :dedupe_key, :enqueue_key, :serialization_key)
ON CONFLICT DO NOTHING
RETURNING id;

-- name: find_by_enqueue_key
-- same_work: is it the job this caller wants? jsonb compares by meaning, so key order and spaces don't matter.
SELECT id, type = :type AND payload = :payload::jsonb AS same_work
FROM jobs WHERE queue = :queue AND enqueue_key = :enqueue_key;

-- name: find_by_dedupe_key
-- Can find nothing although enqueue just met the key: the job may have ended in between.
SELECT id FROM jobs WHERE queue = :queue AND dedupe_key = :dedupe_key AND status IN ('queued', 'running');

-- name: claim_batch
-- Claim up to :batch ready jobs that have NO serialization key. One statement, one short transaction. The workers send
-- :batch as part of the text, so that PostgreSQL can keep the plan (SqlStatement.with).
-- SKIP LOCKED: workers claiming at the same moment take different rows instead of waiting for each other.
-- NO KEY: see "reap".
-- The lease length comes from the queue's row, so there is one place to change it and no copy to go stale. A paused
-- queue has no settings here, so there are no levels and nothing to claim.
-- levels: the priorities that waiting jobs have, highest first, each found with one step into the index. Within a level the
-- index is ordered by run_at, so the ready jobs come first and the look ends at the first one that isn't. A single
-- ORDER BY priority DESC, run_at reads the same, but it walks past every delayed job of a higher priority: with 100,000
-- of them, 780 pages for each claim. It begins above the highest SMALLINT.
-- The levels come out of the recursion one at a time and only as long as jobs are missing, and "ready" is run once for
-- each of them, so their order is the order of the jobs, and no job is locked that isn't claimed.
WITH RECURSIVE settings AS (
  SELECT lease_seconds FROM queues WHERE name = :queue AND NOT paused
), levels AS (
  SELECT 32768 AS priority FROM settings
  UNION ALL
  SELECT (SELECT j.priority FROM jobs j
          WHERE j.queue = :queue AND j.status = 'queued' AND j.serialization_key IS NULL AND j.priority < l.priority
          ORDER BY j.priority DESC LIMIT 1)
  FROM levels l WHERE l.priority IS NOT NULL
), picked AS (
  SELECT ready.id FROM levels l CROSS JOIN LATERAL (
    SELECT j.id FROM jobs j
    WHERE j.queue = :queue AND j.status = 'queued' AND j.serialization_key IS NULL
      AND j.priority = l.priority AND j.run_at <= now()
    ORDER BY j.run_at, j.id
    LIMIT :batch
    FOR NO KEY UPDATE SKIP LOCKED) ready
  WHERE l.priority < 32768
  LIMIT :batch
), claimed AS (
  UPDATE jobs j
     SET status = 'running', attempts = j.attempts + 1, lease_token = gen_random_uuid(),
         lease_until = now() + make_interval(secs => (SELECT lease_seconds FROM settings)), worker_id = :worker_id,
         started_at = COALESCE(j.started_at, now()), updated_at = now()
   WHERE j.id = ANY (ARRAY(SELECT id FROM picked))
  RETURNING j.id, j.type, j.payload, j.attempts, j.max_attempts, j.lease_token, j.priority, j.run_at
), logged AS (
  INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)
  SELECT id, attempts, :worker_id, lease_token FROM claimed
)
SELECT id, type, payload, attempts, max_attempts, lease_token, (SELECT lease_seconds FROM settings) AS lease_seconds,
       EXTRACT(EPOCH FROM now() - run_at) AS waited_seconds
FROM claimed ORDER BY priority DESC, run_at, id;

-- name: claim_keyed
-- Jobs WITH a serialization key, one at a time: the first ready job whose key has nothing running. One priority after the
-- other, see "claim_batch".
-- Two workers can still pick two jobs of one key at the same moment. The unique index jobs_one_running_per_key_uq
-- refuses the second with SQLSTATE 23505, and that worker tries again.
WITH RECURSIVE settings AS (
  SELECT lease_seconds FROM queues WHERE name = :queue AND NOT paused
), levels AS (
  SELECT 32768 AS priority FROM settings
  UNION ALL
  SELECT (SELECT j.priority FROM jobs j
          WHERE j.queue = :queue AND j.status = 'queued' AND j.serialization_key IS NOT NULL AND j.priority < l.priority
          ORDER BY j.priority DESC LIMIT 1)
  FROM levels l WHERE l.priority IS NOT NULL
), picked AS (
  SELECT ready.id FROM levels l CROSS JOIN LATERAL (
    SELECT j.id FROM jobs j
    WHERE j.queue = :queue AND j.status = 'queued' AND j.serialization_key IS NOT NULL
      AND j.priority = l.priority AND j.run_at <= now()
      AND NOT EXISTS (SELECT 1 FROM jobs r WHERE r.queue = j.queue
                        AND r.serialization_key = j.serialization_key AND r.status = 'running')
    ORDER BY j.run_at, j.id
    LIMIT 1
    FOR NO KEY UPDATE OF j SKIP LOCKED) ready
  WHERE l.priority < 32768
  LIMIT 1
), claimed AS (
  UPDATE jobs j
     SET status = 'running', attempts = j.attempts + 1, lease_token = gen_random_uuid(),
         lease_until = now() + make_interval(secs => (SELECT lease_seconds FROM settings)), worker_id = :worker_id,
         started_at = COALESCE(j.started_at, now()), updated_at = now()
   WHERE j.id = (SELECT id FROM picked)
  RETURNING j.id, j.type, j.payload, j.attempts, j.max_attempts, j.lease_token, j.run_at
), logged AS (
  INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)
  SELECT id, attempts, :worker_id, lease_token FROM claimed
)
SELECT id, type, payload, attempts, max_attempts, lease_token, (SELECT lease_seconds FROM settings) AS lease_seconds,
       EXTRACT(EPOCH FROM now() - run_at) AS waited_seconds
FROM claimed;

-- name: heartbeat
-- Extend the lease. No row back: the lease is lost, so stop the handler and don't commit its effects.
-- NOWAIT: if somebody has the row locked, this fails at once (55P03) and is tried again soon. One thread sends the
-- heartbeats of all jobs, so it must not wait for one of them. NO KEY: see "reap". The odd way to ask for the status: see "complete".
UPDATE jobs SET lease_until = now() + make_interval(secs => :lease_seconds), updated_at = now()
WHERE id = (SELECT id FROM jobs WHERE id = :id AND lease_token = :lease_token AND status || '' = 'running'
            FOR NO KEY UPDATE NOWAIT)
RETURNING lease_until;

-- name: complete
-- No row back: this worker is a zombie and must roll back. For a transactional handler this is the last statement
-- before COMMIT, so finished_at uses clock_timestamp(): now() would be when the handler's transaction began.
-- status || '' keeps PostgreSQL from finding the job in the index of all running ones. When hardly any job was running at the last ANALYZE, that looks as
-- cheap as the primary key, and the plan is kept: then each completion reads all jobs that are running, and what is left of those that were.
UPDATE jobs SET status = 'succeeded', finished_at = clock_timestamp(),
       lease_token = NULL, lease_until = NULL, worker_id = NULL, updated_at = clock_timestamp()
WHERE id = :id AND lease_token = :lease_token AND status || '' = 'running'
RETURNING id;

-- name: complete_attempt
-- Close this worker's own attempt. Runs in the same transaction as the complete or fail it belongs to.
UPDATE job_attempts SET finished_at = clock_timestamp(), outcome = :outcome, error = left(:error, 500)
WHERE job_id = :id AND lease_token = :lease_token AND outcome IS NULL;

-- name: fail
-- Retry with backoff, or go dead when the attempts are used up or the handler said not to retry (:force_dead).
-- The backoff counts from the last replay. status || '': see "complete".
UPDATE jobs SET
   status      = CASE WHEN :force_dead OR attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
   run_at      = CASE WHEN :force_dead OR attempts >= max_attempts THEN run_at ELSE now() + retry_delay(attempts - attempts_before) END,
   finished_at = CASE WHEN :force_dead OR attempts >= max_attempts THEN now() END,
   last_error  = left(:error, 500),
   lease_token = NULL, lease_until = NULL, worker_id = NULL, updated_at = now()
WHERE id = :id AND lease_token = :lease_token AND status || '' = 'running'
RETURNING status;

-- name: note_attempt
-- The handler has run for longer than it may, and it was interrupted. Its worker is alive, but it doesn't renew the lease any more. If
-- the handler ends, "complete_attempt" replaces this. If it doesn't, "reap" finds it here and repeats it in the job's last_error.
-- NOWAIT for the same reason as in "heartbeat".
UPDATE job_attempts SET error = left(:error, 500)
WHERE id = (SELECT id FROM job_attempts WHERE job_id = :id AND lease_token = :lease_token AND outcome IS NULL
            FOR NO KEY UPDATE NOWAIT);

-- name: reap
-- Take back jobs whose lease ran out: requeue them, or mark them dead. The lost attempt was counted at the claim, so a
-- job that kills its worker every time runs out of attempts like any other.
-- SKIP LOCKED leaves alone a job whose own transaction is completing it at this moment.
-- FOR NO KEY UPDATE is the lock an UPDATE like this takes anyway. The usual FOR UPDATE also collides with foreign keys: if a
-- handler has inserted a row that references its job, and its worker froze with that transaction open, the job would look
-- locked and be stepped over for as long as the frozen worker stays connected.
-- The attempt keeps what its worker has noted about it (see "note_attempt"). Without a note, the worker is presumed dead.
WITH expired AS (
  SELECT id, lease_token FROM jobs
  WHERE status = 'running' AND lease_until < now()
  ORDER BY lease_until LIMIT :limit
  FOR NO KEY UPDATE SKIP LOCKED
), closed AS (
  UPDATE job_attempts a SET finished_at = now(), outcome = 'lease_expired'
  FROM expired e WHERE a.job_id = e.id AND a.lease_token = e.lease_token
  RETURNING a.job_id, a.error
), reaped AS (
  UPDATE jobs j SET
     status      = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'queued' END,
     run_at      = CASE WHEN j.attempts >= j.max_attempts THEN j.run_at ELSE now() + retry_delay(j.attempts - j.attempts_before) END,
     finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
     last_error  = COALESCE((SELECT c.error FROM closed c WHERE c.job_id = j.id), 'lease expired (worker ' || j.worker_id || ' presumed dead)'),
     lease_token = NULL, lease_until = NULL, worker_id = NULL, updated_at = now()
  FROM expired e WHERE j.id = e.id
  RETURNING j.id, j.queue, j.type, j.status
)
SELECT id, queue, type, status FROM reaped;

-- name: mark_fenced
-- A worker that found its lease gone says so in the history: "lease_expired" means the worker died, "fenced" that it
-- was only slow and came back.
UPDATE job_attempts SET outcome = 'fenced', error = left(:error, 500)
WHERE job_id = :id AND lease_token = :lease_token AND outcome = 'lease_expired';

-- name: release_lease
-- Hand an unfinished job back WITHOUT using up an attempt. The attempt row goes too, so numbers stay 1, 2, 3, ...
-- At shutdown :delay_seconds is 0, and the job keeps its old run_at and with it its place in the queue. For a job type this
-- worker doesn't know it is 30, so that the same worker doesn't claim the job again at once, over and over. status || '': see "complete".
WITH released AS (
  UPDATE jobs SET status = 'queued', attempts = attempts - 1,
         run_at = CASE WHEN :delay_seconds > 0 THEN now() + make_interval(secs => :delay_seconds) ELSE run_at END,
         lease_token = NULL, lease_until = NULL, worker_id = NULL, updated_at = now()
  WHERE id = :id AND lease_token = :lease_token AND status || '' = 'running'
  RETURNING id
)
DELETE FROM job_attempts a USING released r WHERE a.job_id = r.id AND a.lease_token = :lease_token
RETURNING a.job_id;

-- name: cancel
-- Only a job that is waiting: ready, delayed, or between two attempts. A running one is its worker's.
-- The row lock decides between a cancellation and a claim at the same moment. If the claim has the row, this waits for it
-- and then finds a running job, so nothing. If this has the row, the claim steps over it.
UPDATE jobs SET status = 'cancelled', finished_at = now(), updated_at = now()
WHERE id = :id AND status = 'queued'
RETURNING id;

-- name: replay_dead
-- A dead job starts over: ready after the delay, with as many attempts as it was enqueued with. attempts keeps counting, because
-- attempt numbers are unique per job. max_attempts moves up instead, and attempts_before marks where the new budget begins.
-- What made it dead stays in the history. Fails with 23505 if a newer job has taken this job's dedupe_key.
-- status || '': see "complete". Here it's the index of the dead jobs.
UPDATE jobs SET status = 'queued', run_at = now() + make_interval(secs => :delay_seconds), finished_at = NULL, last_error = NULL, updated_at = now(),
       max_attempts = attempts + (max_attempts - attempts_before), attempts_before = attempts
WHERE id = :id AND status || '' = 'dead'
RETURNING id;

-- name: find_status
SELECT status FROM jobs WHERE id = :id;

-- name: find_dedupe_key_holder
-- What stands in the way of a replay: the queued or running job that has the dead job's dedupe_key now. Can find nothing,
-- because that one may have ended in between.
SELECT holder.id FROM jobs dead
JOIN jobs holder ON holder.queue = dead.queue AND holder.dedupe_key = dead.dedupe_key
                AND holder.status IN ('queued', 'running')
WHERE dead.id = :id;

-- name: find_dead
-- For a bulk replay: a queue's next dead jobs, oldest first, and whether another job has taken their dedupe_key.
SELECT dead.id, EXISTS (SELECT 1 FROM jobs holder WHERE holder.queue = dead.queue AND holder.dedupe_key = dead.dedupe_key
                          AND holder.status IN ('queued', 'running')) AS key_taken
FROM jobs dead
WHERE dead.queue = :queue AND dead.status = 'dead' AND dead.id > :after_id
ORDER BY dead.id LIMIT :limit;

-- name: find_queue
SELECT name FROM queues WHERE name = :queue;

-- name: list_queues
-- NULL means every queue. One statement, so the settings and the counts are from the same moment. Jobs that are over aren't
-- counted: that would mean reading them all, while each of these counts is the size of a partial index. It runs "without_jit", for the reason given there.
SELECT q.name, q.max_attempts, q.lease_seconds, q.paused, q.created_at,
       (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'queued' AND j.serialization_key IS NULL)
     + (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'queued' AND j.serialization_key IS NOT NULL) AS queued,
       (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'running') AS running,
       (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'dead') AS dead
FROM queues q
WHERE :queue::text IS NULL OR q.name = :queue
ORDER BY q.name;

-- name: create_queue
-- With the defaults of the table. No row back: there is a queue with this name already.
INSERT INTO queues (name) VALUES (:queue) ON CONFLICT DO NOTHING RETURNING name;

-- name: change_queue
-- NULL leaves a setting as it is, and it's the database that knows how it is. If the caller read the row and wrote it back,
-- changing the lease could wake a queue that somebody else has paused in the meantime.
-- A pause counts for every claim that begins after this has committed. It waits for nobody: claims read the queue's row
-- without a lock, and the lock that a producer's foreign key takes on it goes together with this one.
UPDATE queues SET max_attempts = COALESCE(:max_attempts::int, max_attempts),
       lease_seconds = COALESCE(:lease_seconds::int, lease_seconds), paused = COALESCE(:paused::boolean, paused)
WHERE name = :queue
RETURNING name;

-- name: find_job
-- One row per attempt, or one row with NULLs if there is none. One statement, so the job and its attempts are from the same
-- moment. No token: whoever knows it can end the job.
SELECT j.id, j.queue, j.type, j.status, j.priority, j.run_at, j.attempts, j.max_attempts, j.dedupe_key, j.enqueue_key,
       j.serialization_key, j.worker_id, j.lease_until, j.last_error, j.created_at, j.started_at, j.finished_at, j.payload,
       a.attempt_no, a.worker_id AS attempt_worker_id, a.started_at AS attempt_started_at,
       a.finished_at AS attempt_finished_at, a.outcome AS attempt_outcome, a.error AS attempt_error
FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
WHERE j.id = :id
ORDER BY a.attempt_no;

-- name: list_jobs
-- NULL means any. The next page begins after the last id of this one, so it costs the same however far down it is. No payloads:
-- a page of 200 could have 13 MB of them.
SELECT id, queue, type, status, priority, run_at, attempts, max_attempts, dedupe_key, enqueue_key, serialization_key,
       worker_id, lease_until, last_error, created_at, started_at, finished_at, NULL AS payload
FROM jobs
WHERE id > :after_id AND (:queue::text IS NULL OR queue = :queue)
  AND (:status::text IS NULL OR status = :status) AND (:type::text IS NULL OR type = :type)
ORDER BY id LIMIT :limit;

-- name: find_finished
-- The purge, part 1: the next old jobs, the oldest first. Never dead ones. It begins after the last one of the batch before, so that jobs which
-- can't be deleted, and old dead ones, are read once in a round and not once in a batch.
SELECT id, finished_at FROM jobs
WHERE status IN ('succeeded', 'cancelled') AND finished_at < now() - make_interval(secs => :keep_seconds)
  AND (finished_at, id) > (COALESCE(:after::timestamptz, '-infinity'), :after_id)
ORDER BY finished_at, id
LIMIT :limit;

-- name: purge_finished
-- Part 2: delete them. Attempts go with them; a cron slot stays and loses its link. What another table needs is left out (V6), because one such job
-- would make the whole statement fail. SKIP LOCKED lets two nodes purge at once without one waiting for the other.
-- purged_jobs is written in the same statement, so there is never a job missing that it doesn't know of.
WITH used AS (
  SELECT job_id, used_by FROM jobs_in_use(:ids)
), old AS (
  SELECT id FROM jobs
  WHERE id = ANY (:ids) AND status IN ('succeeded', 'cancelled') AND finished_at < now() - make_interval(secs => :keep_seconds)
    AND id NOT IN (SELECT job_id FROM used)
  FOR UPDATE SKIP LOCKED
), gone AS (
  DELETE FROM jobs j USING old o WHERE j.id = o.id RETURNING j.finished_at
), written AS (
  INSERT INTO purged_jobs AS p (day, jobs, newest_finished_at)
  SELECT (now() AT TIME ZONE 'UTC')::date, count(*), max(finished_at) FROM gone HAVING count(*) > 0
  ON CONFLICT (day) DO UPDATE SET jobs = p.jobs + EXCLUDED.jobs,
                                  newest_finished_at = GREATEST(p.newest_finished_at, EXCLUDED.newest_finished_at)
)
SELECT (SELECT count(*) FROM gone) AS deleted, (SELECT count(DISTINCT job_id) FROM used) AS in_use,
       (SELECT string_agg(DISTINCT used_by, ', ') FROM used) AS used_by;

-- name: purge_runs
-- Old rows of schedule_runs, schedule by schedule, the oldest first. A row is what keeps a due time from being dealt with twice, so it stays
-- as long as that can happen: if it isn't before next_run_at, or if it's from the second we're in, which somebody may have triggered by hand.
-- Each schedule keeps its :newest rows whatever their age. A gap is as old as its last due time.
-- There is no index by age, and it needs none: within a schedule the primary key is in the order of time.
WITH old AS (
  SELECT old_runs.schedule_id, old_runs.scheduled_for
  FROM schedules s CROSS JOIN LATERAL (
    SELECT r.schedule_id, r.scheduled_for
    FROM schedule_runs r, LEAST(now() - make_interval(secs => :keep_seconds), s.next_run_at, date_trunc('second', now())) AS ends
    WHERE r.schedule_id = s.id AND r.scheduled_for < ends AND COALESCE(r.skipped_to, r.scheduled_for) < ends
      AND r.scheduled_for < (SELECT n.scheduled_for FROM schedule_runs n WHERE n.schedule_id = s.id
                             ORDER BY n.scheduled_for DESC OFFSET :newest - 1 LIMIT 1)
    ORDER BY r.scheduled_for
    LIMIT :limit
    FOR UPDATE OF r SKIP LOCKED) old_runs
  LIMIT :limit
)
DELETE FROM schedule_runs r USING old o WHERE r.schedule_id = o.schedule_id AND r.scheduled_for = o.scheduled_for;

-- name: purge_workers
-- "workers" is for dashboards only. A worker that comes back after all writes a new row.
DELETE FROM workers WHERE last_heartbeat_at < now() - make_interval(secs => :keep_seconds);

-- name: without_jit
-- For the rest of the transaction. PostgreSQL compiles a plan that looks expensive to machine code first. "metrics_queues" looks like that: "queues" is so small
-- that autovacuum never analyzes it, so PostgreSQL guesses that it has a thousand rows, and the plan counts jobs for each. Compiling it took 0.9 s,
-- every time, and running it 0.04 s.
SET LOCAL jit = off;

-- name: metrics_queues
-- One row for every queue, also if there is nothing in it, so that its numbers go back to zero. No job that is over is read: each count is the size of
-- a partial index, and dead jobs have one too.
-- oldest_ready: the job that has been ready for the longest time. min(run_at) would read the whole table (80 ms for a million finished jobs), because no
-- index begins with run_at. The claim's indexes have it, once for each priority. So this looks at the first job of every priority that waiting
-- jobs have, for both kinds of jobs, as "claim_batch" does.
-- Ready is what could be claimed if a slot were free. Jobs of a paused queue aren't: somebody has decided that they wait. A job whose
-- serialization key is busy counts, because nobody has decided that.
WITH RECURSIVE levels AS (
  SELECT q.name AS queue, kinds.keyed, 32768 AS priority FROM queues q CROSS JOIN (VALUES (FALSE), (TRUE)) AS kinds (keyed) WHERE NOT q.paused
  UNION ALL
  SELECT l.queue, l.keyed, CASE WHEN l.keyed
    THEN (SELECT j.priority FROM jobs j
          WHERE j.queue = l.queue AND j.status = 'queued' AND j.serialization_key IS NOT NULL AND j.priority < l.priority
          ORDER BY j.priority DESC LIMIT 1)
    ELSE (SELECT j.priority FROM jobs j
          WHERE j.queue = l.queue AND j.status = 'queued' AND j.serialization_key IS NULL AND j.priority < l.priority
          ORDER BY j.priority DESC LIMIT 1) END
  FROM levels l WHERE l.priority IS NOT NULL
), firsts AS (
  SELECT l.queue, CASE WHEN l.keyed
    THEN (SELECT j.run_at FROM jobs j
          WHERE j.queue = l.queue AND j.status = 'queued' AND j.serialization_key IS NOT NULL AND j.priority = l.priority
          ORDER BY j.run_at LIMIT 1)
    ELSE (SELECT j.run_at FROM jobs j
          WHERE j.queue = l.queue AND j.status = 'queued' AND j.serialization_key IS NULL AND j.priority = l.priority
          ORDER BY j.run_at LIMIT 1) END AS run_at
  FROM levels l WHERE l.priority < 32768
), working AS (
  SELECT j.queue, count(*) AS n, count(*) FILTER (WHERE j.lease_until < now()) AS expired, min(a.started_at) AS oldest
  FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id AND a.attempt_no = j.attempts
  WHERE j.status = 'running' GROUP BY j.queue
)
SELECT q.name AS queue, q.paused,
       (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'queued' AND j.serialization_key IS NULL)
     + (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'queued' AND j.serialization_key IS NOT NULL) AS queued,
       COALESCE(w.n, 0) AS running, COALESCE(w.expired, 0) AS expired,
       (SELECT count(*) FROM jobs j WHERE j.queue = q.name AND j.status = 'dead') AS dead,
       GREATEST(EXTRACT(EPOCH FROM now() - (SELECT min(f.run_at) FROM firsts f WHERE f.queue = q.name)), 0) AS oldest_ready_seconds,
       GREATEST(EXTRACT(EPOCH FROM now() - w.oldest), 0) AS oldest_running_seconds
FROM queues q LEFT JOIN working w ON w.queue = q.name
ORDER BY q.name;

-- name: metrics_schedules_behind
-- The same question as v_overdue_schedules in scripts/verify.sql.
SELECT count(*) AS behind FROM schedules WHERE enabled AND next_run_at < now() - make_interval(secs => :grace_seconds);

-- name: metrics_oldest_transaction
-- Of any client in this database. The transactions of other users can't be seen without the right to (pg_read_all_stats), and don't count then.
-- Our own counts, with an age of 0, because now() is its beginning.
SELECT COALESCE(max(EXTRACT(EPOCH FROM now() - xact_start)), 0) AS seconds
FROM pg_stat_activity
WHERE datname = current_database() AND backend_type = 'client backend';

-- name: metrics_tables
-- The tables that grow and shrink. n_dead_tup is an estimate.
SELECT c.relname AS name, pg_total_relation_size(c.oid) AS bytes, COALESCE(s.n_dead_tup, 0) AS dead_rows
FROM pg_class c LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE c.oid IN ('jobs'::regclass, 'job_attempts'::regclass, 'schedule_runs'::regclass)
ORDER BY c.relname;

-- name: metrics_workers_alive
SELECT count(*) AS alive FROM workers
WHERE stopped_at IS NULL AND last_heartbeat_at > now() - make_interval(secs => :stale_seconds);

-- name: worker_beat
-- For dashboards only: leases, not this table, decide who owns a job.
INSERT INTO workers (id, queues) VALUES (:worker_id, :queues)
ON CONFLICT (id) DO UPDATE SET queues = EXCLUDED.queues, last_heartbeat_at = now(), stopped_at = NULL;

-- name: worker_stop
UPDATE workers SET stopped_at = now() WHERE id = :worker_id;

-- name: schedule_due
-- A cron tick, part 1 of 4: the schedule that has been due for the longest time. All four parts run in one transaction, so the row
-- lock taken here lasts until it commits, and two schedulers never work on the same schedule. db_now is the only clock the tick uses.
-- One schedule at a time, because a transaction with several would fail as a whole if one of them can't be dealt with. :step_over are
-- the ids of those that have just failed. They are still due, and would be the first ones again. The order is by time alone: at
-- midnight thousands can be due at the same moment, and with the id in it, each look would sort them all.
SELECT id, name, cron_expr, timezone, queue, job_type, payload, missed_run_policy, catch_up_limit, grace_seconds,
       next_run_at, now() AS db_now
FROM schedules
WHERE enabled AND next_run_at <= now() AND id <> ALL (:step_over)
ORDER BY next_run_at
LIMIT 1
FOR UPDATE SKIP LOCKED;

-- name: schedule_run_record
-- Part 2: record a due time that runs, or a whole gap of due times that don't: from :scheduled_for to :skipped_to. No row back: that
-- due time was already recorded, so don't enqueue.
INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome, skipped_to, skipped_count)
VALUES (:schedule_id, :scheduled_for, :outcome, :skipped_to, :skipped_count)
ON CONFLICT DO NOTHING
RETURNING scheduled_for;

-- name: schedule_run_link
-- Part 3: after enqueueing the job, link it to its slot.
UPDATE schedule_runs SET job_id = :job_id WHERE schedule_id = :schedule_id AND scheduled_for = :scheduled_for;

-- name: schedule_advance
-- Part 4: move next_run_at past everything this tick handled.
UPDATE schedules SET next_run_at = :next_run_at WHERE id = :id;

-- name: clock
-- The database's time, for whoever may have waited for a lock. now() would be the time at which the transaction began.
SELECT clock_timestamp() AS now;

-- name: list_schedules
-- NULL means every schedule.
SELECT id, name, cron_expr, timezone, queue, job_type, payload, missed_run_policy, catch_up_limit, grace_seconds, enabled, next_run_at,
       created_at
FROM schedules
WHERE :id::bigint IS NULL OR id = :id
ORDER BY name;

-- name: lock_schedule
-- For whoever wants to change, trigger or delete it. Waits for a scheduler that is working on it, and until the transaction ends all
-- schedulers step over it. If somebody else has changed it in the meantime, this is what it has become.
SELECT id, name, cron_expr, timezone, queue, job_type, payload, missed_run_policy, catch_up_limit, grace_seconds, enabled, next_run_at,
       created_at
FROM schedules
WHERE id = :id
FOR UPDATE;

-- name: create_schedule
-- 23505: the name is taken. 23503: there is no such queue.
INSERT INTO schedules (name, cron_expr, timezone, queue, job_type, payload, missed_run_policy, catch_up_limit, grace_seconds, enabled,
                       next_run_at)
VALUES (:name, :cron_expr, :timezone, :queue, :job_type, :payload::jsonb, :missed_run_policy, :catch_up_limit, :grace_seconds, :enabled,
        :next_run_at)
RETURNING id;

-- name: change_schedule
-- All of it, because the caller has locked the row and knows what was there. The same errors as create_schedule.
UPDATE schedules
SET name = :name, cron_expr = :cron_expr, timezone = :timezone, queue = :queue, job_type = :job_type, payload = :payload::jsonb,
    missed_run_policy = :missed_run_policy, catch_up_limit = :catch_up_limit, grace_seconds = :grace_seconds, enabled = :enabled,
    next_run_at = :next_run_at
WHERE id = :id;

-- name: list_schedule_runs
-- The newest due times of a schedule, and what became of them.
SELECT scheduled_for, outcome, job_id, skipped_to, skipped_count
FROM schedule_runs
WHERE schedule_id = :id
ORDER BY scheduled_for DESC
LIMIT :limit;

-- name: find_scheduled_job
-- The job of a due time. No row: it hasn't been recorded. NULL: it has no job, or none any more.
SELECT job_id FROM schedule_runs WHERE schedule_id = :schedule_id AND scheduled_for = :scheduled_for;

-- name: delete_schedule_runs
-- The oldest :limit of them. There can be millions, and in one piece that would take longer than a statement may.
DELETE FROM schedule_runs
WHERE schedule_id = :id
  AND scheduled_for <= (SELECT max(scheduled_for) FROM (SELECT scheduled_for FROM schedule_runs WHERE schedule_id = :id
                                                        ORDER BY scheduled_for LIMIT :limit) AS oldest);

-- name: delete_schedule
-- Its runs have to be gone. The foreign key of schedule_runs refuses it otherwise.
DELETE FROM schedules WHERE id = :id;
