-- TaskRelay V7: "effects" says when each effect happened.
-- scripts/verify.sql needs that to tell an effect whose job was purged from one whose job got lost (V6__purge.sql, in the core).
CREATE OR REPLACE VIEW effects AS
  SELECT job_id, applied_at FROM effects_txn
  UNION ALL SELECT job_id, applied_at FROM effects_plain
  UNION ALL SELECT job_id, applied_at FROM effects_idem;
