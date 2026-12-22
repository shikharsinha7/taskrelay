-- TaskRelay V1: the queue. PostgreSQL 16.
-- Table names carry no schema, so a program that embeds the queue can keep it in a schema of its own (search_path).

CREATE TABLE queues (
  name          TEXT PRIMARY KEY,
  max_attempts  INT  NOT NULL DEFAULT 20  CHECK (max_attempts BETWEEN 1 AND 100),
  lease_seconds INT  NOT NULL DEFAULT 30  CHECK (lease_seconds BETWEEN 1 AND 3600),
  paused        BOOLEAN NOT NULL DEFAULT FALSE,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue             TEXT  NOT NULL REFERENCES queues(name),
  type              TEXT  NOT NULL,                       -- handler name, e.g. 'send_email'
  payload           JSONB NOT NULL DEFAULT '{}',
  status            TEXT  NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued','running','succeeded','dead','cancelled')),
  priority          SMALLINT NOT NULL DEFAULT 0,          -- higher runs first
  run_at            TIMESTAMPTZ NOT NULL DEFAULT now(),   -- not before this instant (delayed jobs, backoff)
  attempts          INT NOT NULL DEFAULT 0,               -- incremented when the job is CLAIMED, not when it fails
  max_attempts      INT NOT NULL DEFAULT 20 CHECK (max_attempts >= 1),
  lease_token       UUID,                                 -- fencing token: a new value on every claim
  lease_until       TIMESTAMPTZ,
  worker_id         TEXT,
  dedupe_key        TEXT,                                 -- at most one queued/running job per (queue, dedupe_key)
  enqueue_key       TEXT,                                 -- idempotent enqueue: unique per queue while the job exists
  serialization_key TEXT,                                 -- at most one RUNNING job per (queue, serialization_key)
  last_error        TEXT,                                 -- the statements cut it to 500 characters
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at        TIMESTAMPTZ,                          -- first claim
  finished_at       TIMESTAMPTZ,
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- If claim or reaper code ever forgets the budget, the claim fails loudly instead of looping for ever.
  CONSTRAINT jobs_attempts_bounded   CHECK (attempts BETWEEN 0 AND max_attempts),
  -- All three lease columns on a running job, none of them on any other.
  CONSTRAINT jobs_running_has_lease  CHECK (CASE WHEN status = 'running'
        THEN lease_token IS NOT NULL AND lease_until IS NOT NULL AND worker_id IS NOT NULL
        ELSE lease_token IS NULL AND lease_until IS NULL AND worker_id IS NULL END),
  CONSTRAINT jobs_terminal_finished  CHECK ((status IN ('succeeded','dead','cancelled')) = (finished_at IS NOT NULL)),
  CONSTRAINT jobs_dead_has_error     CHECK (status <> 'dead' OR last_error IS NOT NULL)
) WITH (fillfactor = 90);                                 -- leaves room on each page for new row versions

-- The claim: only queued rows, in the order they are claimed. Two separate partial indexes, for jobs without a
-- serialization key (claim_batch) and with one (claim_keyed). A queued row is in exactly one of them, so two cost no
-- more writes than one would, and neither claim has to walk past the other's jobs.
CREATE INDEX jobs_claim_plain_idx ON jobs (queue, priority DESC, run_at, id)
  WHERE status = 'queued' AND serialization_key IS NULL;
CREATE INDEX jobs_claim_keyed_idx ON jobs (queue, priority DESC, run_at, id)
  WHERE status = 'queued' AND serialization_key IS NOT NULL;
-- The reaper: only running rows, by when their lease ends.
CREATE INDEX jobs_lease_idx ON jobs (lease_until) WHERE status = 'running';
-- The three keys. The database decides whether one is taken, not the application.
CREATE UNIQUE INDEX jobs_dedupe_uq ON jobs (queue, dedupe_key)
  WHERE dedupe_key IS NOT NULL AND status IN ('queued','running');
CREATE UNIQUE INDEX jobs_enqueue_key_uq ON jobs (queue, enqueue_key) WHERE enqueue_key IS NOT NULL;
CREATE UNIQUE INDEX jobs_one_running_per_key_uq ON jobs (queue, serialization_key)
  WHERE serialization_key IS NOT NULL AND status = 'running';
-- The dead-letter list and its count. Without this, finding a few dead jobs means reading every finished one.
CREATE INDEX jobs_dead_idx ON jobs (queue, id) WHERE status = 'dead';
-- The purge.
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE finished_at IS NOT NULL;

CREATE TABLE job_attempts (
  id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id      BIGINT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  attempt_no  INT    NOT NULL,
  worker_id   TEXT   NOT NULL,
  lease_token UUID   NOT NULL,
  started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ,
  outcome     TEXT CHECK (outcome IN ('succeeded','failed','lease_expired','fenced')),   -- NULL: still open
  error       TEXT,
  UNIQUE (job_id, attempt_no)
);

-- For dashboards only: "who is alive". Leases decide who owns a job, never this table.
CREATE TABLE workers (
  id                TEXT PRIMARY KEY,                     -- host:pid:random
  queues            TEXT[] NOT NULL,
  started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  stopped_at        TIMESTAMPTZ
);

CREATE TABLE schedules (
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name              TEXT NOT NULL UNIQUE,
  cron_expr         TEXT NOT NULL,                        -- six fields, seconds first, e.g. '0 0 2 * * *'
  timezone          TEXT NOT NULL DEFAULT 'UTC',
  queue             TEXT NOT NULL REFERENCES queues(name),
  job_type          TEXT NOT NULL,
  payload           JSONB NOT NULL DEFAULT '{}',
  missed_run_policy TEXT NOT NULL DEFAULT 'SKIP_TO_LATEST'
                    CHECK (missed_run_policy IN ('CATCH_UP','SKIP_TO_LATEST','IGNORE')),
  catch_up_limit    INT NOT NULL DEFAULT 10 CHECK (catch_up_limit BETWEEN 1 AND 1000),
  grace_seconds     INT NOT NULL DEFAULT 60 CHECK (grace_seconds >= 0),
  next_run_at       TIMESTAMPTZ NOT NULL,
  enabled           BOOLEAN NOT NULL DEFAULT TRUE,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX schedules_due_idx ON schedules (next_run_at) WHERE enabled;

-- One row per due time of a schedule.
CREATE TABLE schedule_runs (
  schedule_id   BIGINT NOT NULL REFERENCES schedules(id),
  scheduled_for TIMESTAMPTZ NOT NULL,
  job_id        BIGINT REFERENCES jobs(id) ON DELETE SET NULL,   -- purging the job keeps the slot
  outcome       TEXT NOT NULL CHECK (outcome IN ('ENQUEUED','SKIPPED_MISSED')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (schedule_id, scheduled_for)               -- a due time fires at most once
);
-- PostgreSQL doesn't index the referencing side of a foreign key. Without this, deleting a job reads the whole table
-- to find the slots that point at it, once per deleted job.
CREATE INDEX schedule_runs_job_idx ON schedule_runs (job_id) WHERE job_id IS NOT NULL;

-- How long a job waits after failed attempt number `attempts`: exponential with equal jitter. Half of the delay is
-- fixed and half is random: 1-2 s, 2-4 s, 4-8 s, up to 2048-4096 s.
-- The exponent is capped, not only the result: 2^1024 is too big for a double, and the error would fail the whole
-- statement, so a single job with that many attempts would stop the reaper for every other job.
CREATE FUNCTION retry_delay(attempts INT) RETURNS INTERVAL LANGUAGE sql VOLATILE AS $$
  SELECT make_interval(secs => power(2::float8, LEAST(attempts, 12)) / 2 * (1 + random()))
$$;

-- Only these status moves are allowed, whatever the application code does:
--   queued -> running | cancelled      running -> succeeded | queued | dead      dead -> queued (replay)
-- succeeded and cancelled are final.
CREATE FUNCTION jobs_enforce_transitions() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.status = OLD.status THEN RETURN NEW; END IF;
  IF (OLD.status, NEW.status) IN (('queued','running'), ('queued','cancelled'),
                                  ('running','succeeded'), ('running','queued'), ('running','dead'),
                                  ('dead','queued')) THEN
    RETURN NEW;
  END IF;
  RAISE EXCEPTION 'illegal job status transition % -> % (job %)', OLD.status, NEW.status, OLD.id
    USING ERRCODE = 'check_violation';
END $$;

CREATE TRIGGER jobs_status_transitions BEFORE UPDATE OF status ON jobs
  FOR EACH ROW EXECUTE FUNCTION jobs_enforce_transitions();
