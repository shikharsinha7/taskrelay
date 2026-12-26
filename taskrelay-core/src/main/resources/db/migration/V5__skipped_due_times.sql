-- TaskRelay V5: due times that were missed and skipped are one row, however many there are.
-- After a week without a scheduler, a schedule that fires every second has missed 604,800 of them. As one row each that's 58 MB
-- and more than four seconds for a single schedule, for something nobody reads row by row. So a row that says SKIPPED_MISSED
-- begins at scheduled_for and goes on to skipped_to. One for each due time would also need no new column, but an outage must not
-- cost more the longer it lasts.
ALTER TABLE schedule_runs
  ADD COLUMN skipped_to    TIMESTAMPTZ,     -- the last due time that was skipped. The first one is scheduled_for
  ADD COLUMN skipped_count BIGINT;          -- how many there were. NULL: too many to count

UPDATE schedule_runs SET skipped_to = scheduled_for, skipped_count = 1 WHERE outcome = 'SKIPPED_MISSED';

ALTER TABLE schedule_runs
  ADD CONSTRAINT schedule_runs_skipped_to CHECK ((outcome = 'SKIPPED_MISSED') = (skipped_to IS NOT NULL) AND skipped_to >= scheduled_for),
  ADD CONSTRAINT schedule_runs_skipped_count CHECK (skipped_count IS NULL OR (outcome = 'SKIPPED_MISSED' AND skipped_count > 0));
