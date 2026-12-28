-- TaskRelay V6: what the purge has to remember, and which jobs it can't delete.

-- A job that was purged and one that got lost look the same: they aren't there. What tells them apart is this table. The purge writes into it
-- in the same statement that deletes the jobs, one row per day. No job that finished after newest_finished_at has been purged, so if such a job is
-- missing, or a cron slot has lost its link to one, something is wrong. That's how scripts/verify.sql uses it.
CREATE TABLE purged_jobs (
  day                DATE PRIMARY KEY,             -- in UTC, when they were purged
  jobs               BIGINT NOT NULL,
  newest_finished_at TIMESTAMPTZ NOT NULL          -- of the jobs that were purged that day
);

-- Which of these jobs a table of somebody else refers to, with a foreign key that forbids deleting them (without ON DELETE, or ON DELETE RESTRICT).
-- PostgreSQL refuses to delete such a job, and with it the whole batch it's in. So the purge has to know them before. There may be any number of
-- them: if payments.job_id refers to jobs, that's every job that was ever paid for. The queue's own tables have no such foreign keys.
-- Asking the catalog costs about a millisecond per batch if there is no such table.
CREATE FUNCTION jobs_in_use(ids BIGINT[]) RETURNS TABLE (job_id BIGINT, used_by TEXT) LANGUAGE plpgsql STABLE AS $$
DECLARE
  reference RECORD;
BEGIN
  FOR reference IN
    SELECT c.conrelid::regclass::text AS table_name, a.attname AS column_name
    FROM pg_constraint c JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
    WHERE c.contype = 'f' AND c.confrelid = 'jobs'::regclass AND c.confdeltype IN ('a', 'r')
      AND c.conparentid = 0 -- a partitioned table once, and not each of its partitions
  LOOP
    RETURN QUERY EXECUTE format('SELECT DISTINCT %1$I::bigint, %2$L::text FROM %2$s WHERE %1$I = ANY ($1)',
                                reference.column_name, reference.table_name) USING ids;
  END LOOP;
END $$;
