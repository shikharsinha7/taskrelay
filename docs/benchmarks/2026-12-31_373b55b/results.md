# Benchmark

From `scripts/bench.sh`. A cell is the median of the runs, with the lowest and the highest in brackets. Lost jobs, effects that
happened twice and violations of `scripts/verify.sql` are the sums of all runs.

```
date: 2026-12-31 12:26:44 UTC
commit: 373b55b6a1b745f4ce3038a48ad058f9fd237008
settings: WARM=12 WINDOW=20 BLOAT=100 seconds, 3 rounds
cpu: 12th Gen Intel(R) Core(TM) i7-1260P, 6 CPUs visible here
memory: 7.8 GiB
kernel: Linux 6.18.33.1-microsoft-standard-WSL2
WSL version: 2.7.8.0
power: plugged in
docker: 29.6.2, Docker Desktop, 6 CPUs, 8327913472 bytes of memory, cgroup v2
limits: PostgreSQL 2000000000 billionths of a CPU and 1610612736 bytes. A worker has no limit of CPUs, 320 MB, and a heap of 192 MB
postgres: autovacuum_naptime=10s, fsync=on, idle_in_transaction_session_timeout=1min, jit=on, max_connections=200, max_wal_size=1GB, server_version=16.16 (Debian 16.16-1.pgdg13+1), shared_buffers=256MB, shared_preload_libraries=pg_stat_statements, synchronous_commit=on, track_wal_io_timing=on
jobs table: fillfactor=90, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=20000, vacuum_index_cleanup=on
jvm: OpenJDK Runtime Environment Temurin-25.0.5.1+2 (build 25.0.5.1+2-LTS)
off: the purge. on: the look at the queue for the metrics, every 5 s, by the API's process
load generator: on the same machine
```

## More workers

Each job inserts one row, then sleeps for so long in the same transaction, and commits. At 0 ms it still inserts and commits. A process has one thread that claims. CPUs: how many were busy on average; PostgreSQL may use 2. WAL fsync: how much of the time PostgreSQL was waiting for the disk to confirm a write of its log. There is one log, so 100 % is the end.

| Sleep | Processes x threads | Could do at most | Jobs/s | PostgreSQL CPUs | Workers' CPUs | The machine's CPUs | WAL fsync busy | Claim p50 ms | Claim p99 ms | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 ms | 1 x 5 |  | 883 (720-956) | 0.94 (0.89-1.01) | 0.45 (0.42-0.47) | 1.81 (1.70-1.95) | 83 (82-85) % | 1.80 (1.63-2.16) | 4.48 (4.44-5.61) | 0 | 0 | 0 | 3 |
| 0 ms | 2 x 5 |  | 1,212 (1,021-1,476) | 1.67 (1.59-1.74) | 0.85 (0.75-0.91) | 2.91 (2.70-3.07) | 92 (90-92) % | 2.78 (2.37-3.28) | 6.75 (6.05-8.13) | 0 | 0 | 0 | 3 |
| 0 ms | 4 x 5 |  | 1,331 (1,154-1,918) | 1.95 (1.94-1.96) | 1.21 (1.00-1.39) | 3.44 (3.22-3.65) | 95 (95-97) % | 3.91 (2.93-4.59) | 29.10 (23.31-31.15) | 0 | 0 | 0 | 3 |
| 20 ms | 1 x 5 | 250/s | 182 (175-182) | 0.31 (0.30-0.32) | 0.23 (0.21-0.25) | 0.82 (0.82-0.86) | 34 (31-35) % | 2.13 (2.04-2.38) | 4.94 (4.88-5.11) | 0 | 0 | 0 | 3 |
| 20 ms | 4 x 5 | 1,000/s | 695 (630-777) | 1.39 (1.09-1.58) | 1.16 (0.84-1.42) | 2.99 (2.38-3.44) | 95 (94-97) % | 2.76 (1.97-3.65) | 9.12 (5.82-11.76) | 0 | 0 | 0 | 3 |
| 20 ms | 8 x 5 | 2,000/s | 958 (879-1,187) | 1.90 (1.87-1.93) | 1.82 (1.76-1.92) | 4.13 (3.90-4.24) | 97 (96-97) % | 5.13 (3.45-5.93) | 34.65 (20.41-34.76) | 0 | 0 | 0 | 3 |
| 200 ms | 4 x 5 | 100/s | 95 | 0.18 (0.17-0.19) | 0.28 (0.25-0.30) | 0.68 (0.63-0.73) | 15 (14-16) % | 2.73 (2.63-2.83) | 9.08 (7.56-10.60) | 0 | 0 | 0 | 2 |

## `SKIP LOCKED` or waiting

The same jobs at 0 ms. The second image differs from the first one in one line: its claim waits for locked rows (`for-update.diff`). As many claimers as processes.

| Claimers | Processes x threads | Claim | Jobs/s | Claim p50 ms | Claim p99 ms | PostgreSQL CPUs | Sessions that wait for a row | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 | 4 x 5 | SKIP LOCKED | 1,331 (1,154-1,918) | 3.91 (2.93-4.59) | 29.10 (23.31-31.15) | 1.95 (1.94-1.96) | 0.38 (0.33-0.51) | 0 | 0 | 0 | 3 |
| 4 | 4 x 5 | waits | 725 (634-816) | 4.49 (3.96-5.03) | 100.40 (90.35-110.46) | 1.29 (1.24-1.34) | 6.78 (6.29-7.26) | 0 | 0 | 0 | 2 |
| 16 | 16 x 1 | SKIP LOCKED | 733 (635-831) | 6.71 (5.81-7.61) | 35.20 (30.72-39.69) | 1.70 (1.69-1.70) | 0.82 (0.74-0.90) | 0 | 0 | 0 | 2 |
| 16 | 16 x 1 | waits | 285 (253-317) | 6.13 (5.57-6.69) | 413.83 (340.03-487.63) | 1.09 | 12.09 (12.03-12.14) | 1 | 0 | 1 | 2 |

## How many jobs wait

4 x 5 at 0 ms, and as many new jobs come as are done. The API's process counts the waiting jobs every 5 s, for the metrics.

| Waiting | Jobs/s | Claim p50 ms | Claim p99 ms | Pages per claim | PostgreSQL CPUs | One look for the metrics, ms | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|
| 9,711 (9,660-9,761) | 1,255 (1,127-1,383) | 4.04 (3.69-4.40) | 36.91 (34.39-39.44) | 143 (141-144) | 1.96 (1.95-1.96) | 9 (7-12) | 0 | 0 | 0 | 2 |
| 999,450 (999,435-999,666) | 1,062 (994-1,322) | 4.49 (3.86-4.66) | 38.60 (36.21-42.20) | 161 (158-179) | 1.96 (1.73-1.98) | 438 (409-568) | 0 | 0 | 0 | 3 |

## From the enqueue to the end

4 x 5 at 0 ms. Jobs arrive one by one at random moments, fewer than the workers could do, so nothing piles up.

| Arrive | Until it's claimed, p50 ms | p99 ms | Until it's done, p50 ms | p99 ms | Claim p99 ms | PostgreSQL CPUs | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|
| 102 (97-104)/s | 53 (49-66) | 223 (195-226) | 57 (55-71) | 226 (199-232) | 9.26 (6.83-10.03) | 0.22 (0.19-0.25) | 0 | 0 | 0 | 3 |
| 496 (491-509)/s | 103 (69-110) | 233 (232-239) | 108 (75-114) | 237 (236-243) | 10.65 (9.85-19.88) | 0.79 (0.79-1.08) | 0 | 0 | 0 | 3 |

## One hot key

4 x 5 at 0 ms, 100,000 jobs that share so many serialization keys. Jobs of one key run one after the other.

| Keys | Jobs/s | Claim of a keyed job, p50 ms | p99 ms | PostgreSQL CPUs | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|
| 1 | 6 | 35.47 (35.30-40.97) | 60.04 (56.03-76.25) | 0.62 (0.59-0.66) | 0 | 0 | 0 | 3 |
| 1,000 | 1,028 (914-1,100) | 3.17 (3.00-3.50) | 12.20 (10.26-14.82) | 1.91 (1.91-1.92) | 0 | 0 | 0 | 3 |

## Heartbeats

100 jobs that run for the whole time. First with a lease of 600 s, so that no heartbeat is due, then with one of 3 s, so that each job sends one a second.

| Heartbeats/s | Heartbeat p50 ms | p99 ms | PostgreSQL CPUs without | with | CPU ms per heartbeat | WAL bytes per heartbeat | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|
| 94 (94-95) | 1.54 (1.36-1.84) | 5.77 (5.18-6.77) | 0.028 (0.028-0.029) | 0.057 (0.056-0.058) | 0.31 (0.29-0.32) | 386 (363-398) | 0 | 0 | 0 | 3 |

## A worker is killed

4 x 5, eight jobs of one second arrive per second. One worker gets `SIGKILL`. How long until the jobs it had are done after all, in seconds from the kill? The four waits follow one another, and each number is that of the job that waited longest there.

| Lease | Jobs hit | Lease ends | Reaper | Backoff | Next claim | All done after | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|---|---|
| 30 s | 3 (2-5) | 29.8 | 1.1 (0.4-2.6) | 1.7 (1.4-1.8) | 0.1 (0.1-0.2) | 33.0 (32.6-34.3) | 0 | 0 | 0 | 3 |
| 10 s | 4 (3-5) | 9.4 (9.2-9.6) | 1.5 (1.1-2.6) | 1.7 (1.5-1.8) | 0.2 (0.1-0.5) | 13.3 (13.2-14.6) | 0 | 0 | 0 | 3 |

## The first minutes

A table that was analyzed when it had 60 jobs, then many at once, and nobody runs `ANALYZE` by hand. 4 x 5 at 0 ms. The seconds count from the moment they are there.


Jobs/s, from this second on:

|  | 0 s | 5 s | 10 s | 15 s | 20 s | 25 s | 30 s | 35 s |
|---|---|---|---|---|---|---|---|---|
|  | 561 (281-618) | 1,435 (1,180-1,469) | 1,366 (1,213-1,419) | 1,480 (1,249-1,545) | 1,441 (1,197-1,482) | 1,376 (1,300-1,393) | 1,378 (1,044-1,440) | 1,396 (1,267-1,525) |

Autovacuum has come since the beginning, times, from this second on:

|  | 0 s | 5 s | 10 s | 15 s | 20 s | 25 s | 30 s | 35 s |
|---|---|---|---|---|---|---|---|---|
|  | 0 | 1 (0-1) | 1 | 2 | 2 | 3 | 3 | 4 (3-4) |

## A transaction that stays open

4 x 5 at 0 ms. It's opened at 0 s, reads one row and does nothing else. "Limit": PostgreSQL ends it after 60 s, as docker-compose.yml says. "Held": the session has switched that off for itself. "Nobody": there is none.

| Transaction | Jobs in all | Jobs/s | Claim p99 ms | PostgreSQL CPUs | Lost | Twice | Violations | Runs |
|---|---|---|---|---|---|---|---|---|
| nobody | 141,715 (129,362-146,124) | 1,396 (1,275-1,433) | 31.19 (30.87-33.08) | 1.96 (1.96-1.97) | 0 | 0 | 0 | 3 |
| held | 40,090 (38,949-40,430) | 392 (383-399) | 77.32 (76.58-77.65) | 1.98 (1.98-1.99) | 0 | 0 | 0 | 3 |
| limit | 85,812 (84,295-89,786) | 846 (831-885) | 63.08 (63.01-63.64) | 1.98 (1.93-1.98) | 0 | 0 | 0 | 3 |

Jobs/s, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 1,334 (1,172-1,381) | 1,356 (1,191-1,433) | 1,384 (1,275-1,439) | 1,433 (1,266-1,495) | 1,393 (1,297-1,487) | 1,411 (1,313-1,472) | 1,417 (1,344-1,459) | 1,395 (1,278-1,414) | 1,409 (1,322-1,476) | 1,412 (1,314-1,423) |
| held | 774 (750-810) | 540 (513-550) | 456 (454-463) | 405 (392-406) | 351 (340-366) | 323 (322-335) | 297 (295-307) | 281 (274-281) | 269 (269-275) | 250 (242-251) |
| limit | 761 (644-775) | 527 (506-545) | 448 (448-459) | 397 (395-436) | 345 (339-376) | 436 (434-466) | 1,354 (1,334-1,502) | 1,387 (1,337-1,465) | 1,354 (1,351-1,484) | 1,403 (1,348-1,481) |

Claim p50, ms, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 4.1 (3.9-4.7) | 3.9 (3.6-4.3) | 3.7 (3.5-4.1) | 3.6 (3.5-4.0) | 3.7 (3.5-4.0) | 3.7 (3.5-3.9) | 3.7 (3.5-3.9) | 3.7 (3.6-3.9) | 3.7 (3.5-3.9) | 3.6 (3.6-3.8) |
| held | 6.7 (6.6-6.9) | 9.8 (9.8-9.9) | 11.5 (11.1-11.6) | 12.7 (12.6-13.8) | 14.7 (14.4-15.2) | 16.6 (16.0-16.9) | 17.7 (17.1-18.1) | 19.2 (19.0-19.5) | 20.5 (19.5-20.8) | 22.8 (21.1-22.9) |
| limit | 6.7 (6.0-6.9) | 9.6 (9.6-10.2) | 11.6 (11.2-11.7) | 13.1 (11.8-13.2) | 14.9 (13.8-15.5) | 11.5 (10.6-12.0) | 3.9 (3.5-3.9) | 3.6 (3.5-3.9) | 3.8 (3.6-3.8) | 3.7 (3.4-3.8) |

Claim p99, ms, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 26.6 (26.4-26.9) | 31.9 (30.9-32.2) | 31.3 (30.1-32.2) | 32.5 (31.0-34.9) | 31.2 (30.1-32.8) | 32.3 (30.7-33.6) | 32.2 (29.8-32.9) | 32.3 (31.6-35.3) | 30.1 (29.4-31.6) | 33.1 (31.7-35.0) |
| held | 48.2 (48.2-49.3) | 61.1 (59.3-62.0) | 65.6 (65.3-65.8) | 70.3 (69.6-70.4) | 72.4 (72.0-74.6) | 76.0 (75.5-76.9) | 78.9 (78.8-79.1) | 82.6 (81.7-85.4) | 81.8 (80.1-82.0) | 85.7 (82.9-86.3) |
| limit | 49.9 (48.7-121.7) | 59.9 (57.8-60.2) | 66.9 (66.5-67.6) | 68.3 (67.4-69.8) | 72.7 (71.3-73.6) | 72.4 (69.2-72.6) | 32.5 (30.4-33.7) | 31.7 (29.4-32.0) | 31.3 (30.5-32.9) | 31.6 (30.8-31.6) |

Dead rows in `jobs`, as PostgreSQL estimates them, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 23,613 (19,198-24,151) | 24,293 (4,190-25,027) | 23,913 (2,260-24,778) | 25,473 (4,573-25,883) | 25,692 (3,000-26,558) | 25,226 (4,160-26,992) | 25,961 (4,007-27,593) | 25,852 (4,562-26,634) | 25,243 (3,104-26,682) | 25,917 (5,163-27,231) |
| held | 22,490 (20,583-23,341) | 17,473 (15,874-17,506) | 27,467 (26,633-28,290) | 37,213 (35,316-37,389) | 45,610 (43,702-45,667) | 52,793 (50,752-53,556) | 59,711 (56,939-59,793) | 65,457 (62,897-65,811) | 71,327 (68,285-71,570) | 76,960 (74,025-76,968) |
| limit | 21,835 (814-22,269) | 15,746 (14,067-16,705) | 27,359 (24,054-27,887) | 35,598 (33,253-36,378) | 44,353 (42,232-44,943) | 51,305 (50,034-51,891) | 58,341 (396-59,027) | 13,388 (1,007-15,450) | 15,915 (814-16,303) | 13,789 (1,196-15,688) |

Autovacuum has come since the beginning, times, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 |
| held | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 |
| limit | 0 | 1 (0-1) | 2 (1-2) | 3 (2-3) | 4 (3-4) | 5 (4-5) | 6 (5-6) | 7 (6-7) | 8 (7-8) | 9 (8-9) |

The table, MB, from this second on:

|  | 0 s | 10 s | 20 s | 30 s | 40 s | 50 s | 60 s | 70 s | 80 s | 90 s |
|---|---|---|---|---|---|---|---|---|---|---|
| nobody | 69 | 70 (69-70) | 70 | 70 | 71 (70-71) | 71 (70-71) | 71 | 71 | 72 (71-72) | 72 |
| held | 69 | 70 (70-71) | 72 | 74 (73-74) | 75 | 76 (76-77) | 78 (77-78) | 79 (78-79) | 80 (79-80) | 81 (80-81) |
| limit | 69 | 70 | 72 (71-72) | 74 (73-74) | 75 | 76 | 77 (77-78) | 78 (77-79) | 78 (77-79) | 78 (77-79) |

## Where the time goes

At 4 x 5 and 0 ms. What PostgreSQL's sessions were doing, as an average number of them, and which statements took how long. "running" is a session that waits for nothing but a CPU.

| Doing | Sessions |
|---|---|
| LWLock:WALWrite | 6.49 (6.15-7.34) |
| running | 1.57 (1.40-1.59) |
| IO:WALSync | 0.90 (0.88-0.91) |
| Lock:transactionid | 0.38 (0.33-0.51) |
| Client:ClientRead | 0.25 (0.17-0.33) |
| LWLock:BufferContent | 0.14 (0.05-0.15) |

| Statement | Per job | ms each | ms per job | Pages each |
|---|---|---|---|---|
| `complete` | 1.05 (1.04-1.06) | 0.688 (0.405-0.790) | 0.721 (0.422-0.838) | 16 |
| `claim_batch` | 0.50 (0.50-0.51) | 0.970 (0.653-1.102) | 0.489 (0.323-0.565) | 156 (138-187) |
| `complete_attempt` | 1.05 (1.04-1.06) | 0.076 (0.050-0.084) | 0.080 (0.052-0.089) | 6 (6-7) |
| `claim_keyed` | 0.25 (0.25-0.26) | 0.057 (0.037-0.070) | 0.014 (0.009-0.018) | 3 (3-4) |
| `metrics_queues` | 0.00 | 82.547 (55.964-90.312) | 0.013 (0.006-0.016) | 5,714 (4,734-5,929) |
| `metrics_tables` | 0.00 | 0.819 (0.534-1.151) | 0.000 | 34 (34-41) |

Per job: 1.46 (1.02-1.68) ms of CPU time in PostgreSQL, 0.91 (0.52-1.20) ms in the workers, 1,645 (1,612-1,676) bytes of WAL. One fsync of the WAL took 2.15 (1.62-2.36) ms and served 3.0 (2.9-3.3) jobs.

In all: 61 runs, 2,150,901 jobs, 1 lost, 0 effects twice, 1 violations.
