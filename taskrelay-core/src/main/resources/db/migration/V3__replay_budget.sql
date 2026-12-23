-- TaskRelay V3: where a job's current budget of attempts begins.
-- A replayed job goes on counting its attempts, because attempt numbers are unique per job. So the job has to remember how
-- many were used up before. Counted from there, the first failure after a replay is a first failure again, with a wait of
-- one to two seconds, and the next replay knows how many attempts the job was given in the first place.
ALTER TABLE jobs
  ADD COLUMN attempts_before INT NOT NULL DEFAULT 0,      -- attempts used up before the last replay
  ADD CONSTRAINT jobs_budget_begins CHECK (attempts_before BETWEEN 0 AND attempts);
