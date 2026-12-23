-- TaskRelay V2: what the demo needs. It belongs to the app; the core's own tables are in V1__core.sql.

-- The queue that is used when nobody names one.
INSERT INTO queues (name) VALUES ('default') ON CONFLICT (name) DO NOTHING;

-- One row for each time a demo handler did its work, one table per kind of handler. The first two have no unique
-- constraint on purpose: work that was done twice has to show, not to be refused.
CREATE TABLE effects_txn   (job_id BIGINT NOT NULL,    applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE effects_plain (job_id BIGINT NOT NULL,    applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE effects_idem  (job_id BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());

-- The invariant queries (scripts/verify.sql) read "effects". A run with another kind of handler points it at that table.
CREATE VIEW effects AS SELECT job_id FROM effects_txn;
