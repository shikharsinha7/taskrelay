# Benchmark results

What `scripts/bench.sh` has measured on my laptop, as it came out. The README has the summary, and
[design.md](../design.md), section 8, says how it's done.

- `results.md` has all tables, `results.csv` every number of every run.
- `environment.txt` has the machine, the versions and the settings.
- `for-update.diff` is the one line in which the image that waits for locked rows differs from the other.

## 2026-12-31_373b55b

An i7-1260P with WSL2, 6 CPUs and 7.8 GiB for Docker, of which PostgreSQL gets 2 CPUs. 61 of the 66 runs were done when
the time was up, after 88 minutes. So five rows have two runs instead of three, and the tables say which. Of 2,150,901
jobs none was lost, though the table says one, and none had its effect twice.

**The job that wasn't lost.** `waiting-16x1`, the second of its two runs, has "1 lost" and "1 violation".
`waiting-16x1.2.violations` shows the job: it's there, `queued`, with one attempt behind it. The script took every job
that had been tried and hadn't succeeded for a lost one. This one's first attempt had failed, and it was waiting for its
second when the run was over. The error wasn't kept, but the same happens in the build sandbox. This image's claims wait
for locked rows. With sixteen of them waiting for each other, the completion of a job can be stuck behind them until
it's cancelled after 5 s, and then its work is rolled back and done again. So it's the price of waiting and no loss. The
script knows the difference since the commit after `373b55b` and keeps the errors. In all other runs, no job was in that
state.

**Compare within a round.** The laptop was fastest in the first round and slowest in the second. The same statements
read the same pages and took about twice as long, 0.41 ms and then 0.79 ms for a completion. That's why some rows go
from 1,154 to 1,918 jobs/s. It's also why each round runs everything once: whatever slows the machine down hits all
variants.

| Jobs/s | Round 1 | Round 2 | Round 3 |
|---|---|---|---|
| 4 claimers, `SKIP LOCKED` | 1,918 | 1,154 | 1,331 |
| 4 claimers that wait | 816 | 634 | |
| 16 claimers, `SKIP LOCKED` | 831 | 635 | |
| 16 claimers that wait | 317 | 253 | |
| 10,000 jobs waiting | 1,383 | 1,127 | |
| 1,000,000 jobs waiting | 1,322 | 1,062 | 994 |

The last two lines show what a median hides. A million waiting jobs cost 4 to 6 % in the same round. The medians in
`results.md` are 15 % apart, because one of them has a third, slow round in it.

**What PostgreSQL counted is 3 to 7 % too high** wherever it's given per job or per second: the calls of a statement,
the bytes and the fsyncs of the WAL. The statistics began a moment before the 20 s of a run and were read a moment after
them, so `complete` seems to run 1.05 times per job. "WAL fsync busy 95 %" is 91 % really. Jobs/s, CPUs and the times of
claims have a clock of their own and are right. This is fixed in the same commit.

**What "WAL fsync busy" means.** Near 100 % the log can't be written more often. More jobs can still share one write,
and they do: 1.1 per fsync with one worker, 3 with four. So it isn't the end by itself, as `results.md` says. With four
workers and no sleep PostgreSQL was also at 1.95 of its 2 CPUs.
