-- TaskRelay V4: "effects" is what every demo handler did, and not only the transactional one.
-- scripts/verify.sql asks whether every job that succeeded has exactly one row here. With V2's view it reported each healthy
-- job of the other two kinds, because their rows are in tables of their own.
CREATE OR REPLACE VIEW effects AS
  SELECT job_id FROM effects_txn UNION ALL SELECT job_id FROM effects_plain UNION ALL SELECT job_id FROM effects_idem;
