-- TaskRelay's invariants as queries: docs/invariants.md says which is which. Each returns rows only when something is wrong,
-- and every row begins with the name of the check it comes from. So no output means that everything is in order:
--
--   docker compose exec -T postgres psql -U relay_owner -d taskrelay -At < scripts/verify.sql
--
-- psql ends with exit code 0 whether there are rows or not, so a script has to look at the output. An error ends it with
-- code 3. :grace_seconds is how long after its end a lease may still be there before the reaper counts as asleep, and how long a
-- schedule may be overdue before the schedulers do.
--
-- Most checks hold at any moment. The ones marked "at rest" make sense only when nobody enqueues any more and the workers
-- have had time to finish. The tests run this file too, and InvariantChecksTest shows for each check that it can fail.

\set ON_ERROR_STOP on
\if :{?grace_seconds}
\else
  \set grace_seconds 30
\endif

-- name: v_attempts_consistent
-- T-INV-4: a job with n attempts has the attempt rows 1, 2, ... n and no others, and n is within its budget.
SELECT 'v_attempts_consistent' AS violated, j.id, j.attempts, j.max_attempts,
       string_agg(a.attempt_no::text, ' ' ORDER BY a.attempt_no) AS attempt_rows
FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
GROUP BY j.id
HAVING count(a.id) <> j.attempts
    OR count(a.id) FILTER (WHERE a.attempt_no BETWEEN 1 AND j.attempts) <> j.attempts
    OR j.attempts > j.max_attempts;

-- name: v_one_winning_attempt
-- T-INV-3: a succeeded job has exactly one attempt that ended "succeeded", and no other job has any.
SELECT 'v_one_winning_attempt' AS violated, j.id, j.status, count(a.id) FILTER (WHERE a.outcome = 'succeeded') AS winners
FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
GROUP BY j.id
HAVING count(a.id) FILTER (WHERE a.outcome = 'succeeded') <> CASE WHEN j.status = 'succeeded' THEN 1 ELSE 0 END;

-- name: v_open_attempts
-- T-INV-4: a running job has exactly one open attempt, with the job's own token. No other job has an open attempt.
SELECT 'v_open_attempts' AS violated, j.id, j.status, count(a.id) FILTER (WHERE a.outcome IS NULL) AS open_attempts
FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
GROUP BY j.id
HAVING count(a.id) FILTER (WHERE a.outcome IS NULL) <> CASE WHEN j.status = 'running' THEN 1 ELSE 0 END
    OR (j.status = 'running' AND NOT bool_or(a.outcome IS NULL AND a.lease_token = j.lease_token));

-- name: v_nothing_left_behind
-- T-INV-5, at rest: every job has come to an end. One that is still waiting or running was lost, or is stuck.
SELECT 'v_nothing_left_behind' AS violated, id, status, attempts, run_at, lease_until
FROM jobs WHERE status IN ('queued', 'running');

-- name: v_stale_leases
-- T-INV-5: a lease that has ended is noticed soon. If this returns rows, no reaper is running, or it can't keep up.
SELECT 'v_stale_leases' AS violated, id, worker_id, lease_until
FROM jobs WHERE status = 'running' AND lease_until < now() - make_interval(secs => :grace_seconds);

-- name: v_effect_exactly_once
-- T-INV-8: every succeeded job has had its effect, and had it once. "effects" has one row for each time a demo handler did
-- its work. A plain handler that was hit by a crash or a stall shows up here, and has to: it promises "at least once".
SELECT 'v_effect_exactly_once' AS violated, j.id, j.type, count(e.job_id) AS effects
FROM jobs j LEFT JOIN effects e ON e.job_id = j.id
WHERE j.status = 'succeeded'
GROUP BY j.id
HAVING count(e.job_id) <> 1;

-- name: v_effect_without_success
-- T-INV-8: no effect without a job that succeeded. For transactional handlers this holds at any moment, for the others at
-- rest. An effect stays when its job is purged. But the purge writes down how far it has come: no job that finished after newest_finished_at
-- was purged, and an effect is older than the end of its job. So if the effect is newer than that, its job wasn't purged, it's missing.
SELECT 'v_effect_without_success' AS violated, e.job_id, j.type, j.status
FROM effects e LEFT JOIN jobs j ON j.id = e.job_id
WHERE j.status <> 'succeeded'
   OR (j.id IS NULL AND e.applied_at > (SELECT COALESCE(max(newest_finished_at), '-infinity') FROM purged_jobs));

-- name: v_dead_have_reason
-- T-INV-10: a dead job says why it died, and when.
SELECT 'v_dead_have_reason' AS violated, id, last_error, finished_at
FROM jobs WHERE status = 'dead' AND (last_error IS NULL OR finished_at IS NULL);

-- name: v_dedupe_unique
-- T-INV-6: at most one waiting or running job for each dedupe_key of a queue.
SELECT 'v_dedupe_unique' AS violated, queue, dedupe_key, string_agg(id::text, ' ' ORDER BY id) AS jobs
FROM jobs WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running')
GROUP BY queue, dedupe_key HAVING count(*) > 1;

-- name: v_enqueue_key_unique
-- T-INV-6: at most one job, whatever its status, for each enqueue_key of a queue.
SELECT 'v_enqueue_key_unique' AS violated, queue, enqueue_key, string_agg(id::text, ' ' ORDER BY id) AS jobs
FROM jobs WHERE enqueue_key IS NOT NULL
GROUP BY queue, enqueue_key HAVING count(*) > 1;

-- name: v_one_running_per_key
-- T-INV-7: at most one running job for each serialization_key of a queue.
SELECT 'v_one_running_per_key' AS violated, queue, serialization_key, string_agg(id::text, ' ' ORDER BY id) AS jobs
FROM jobs WHERE serialization_key IS NOT NULL AND status = 'running'
GROUP BY queue, serialization_key HAVING count(*) > 1;

-- name: v_schedule_runs_linked
-- T-INV-11: a slot that says ENQUEUED has its job. Purging the job removes the link, and then the slot is older than the newest job that was
-- purged, as above. A job that somebody has deleted by hand shows up here and in v_effect_without_success, and it should.
SELECT 'v_schedule_runs_linked' AS violated, schedule_id, scheduled_for
FROM schedule_runs
WHERE outcome = 'ENQUEUED' AND job_id IS NULL AND created_at > (SELECT COALESCE(max(newest_finished_at), '-infinity') FROM purged_jobs);

-- name: v_overdue_schedules
-- T-INV-13: a schedule that is due is dealt with soon. If this returns rows, no scheduler is running, or it can't keep up, or something is
-- wrong with the schedule, such as a cron expression that somebody has mistyped in SQL. Then the schedulers' log says what.
SELECT 'v_overdue_schedules' AS violated, id, name, cron_expr, timezone, next_run_at
FROM schedules WHERE enabled AND next_run_at < now() - make_interval(secs => :grace_seconds);
