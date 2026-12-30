-- TaskRelay V8: vacuum "jobs" by how many rows have died, not by how large the table is.

-- Each claim begins at the front of its index, and there it walks past the entries of all jobs that were claimed since the last vacuum. By default
-- autovacuum comes when a fifth of the table is dead rows. A table that keeps a week of finished jobs is large, so that's hundreds of thousands of
-- claimed jobs, and each claim reads thousands of pages before it finds one. A job leaves two dead rows, so now it comes after 10,000 jobs.
--
-- vacuum_index_cleanup: if fewer than 2 % of a table's pages have dead rows, vacuum leaves the indexes alone. In a large table that's the usual case,
-- and the index is the one thing that has to be cleaned here.
--
-- The price: every vacuum reads all the indexes of the table. docs/design.md, section 7, has the measurements. A vacuum can't remove what a
-- transaction that is still open might want to see, however often it comes.
ALTER TABLE jobs SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 20000, vacuum_index_cleanup = on);
