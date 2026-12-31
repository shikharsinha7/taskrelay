#!/usr/bin/env bash
# The whole benchmark on this machine, in one command:
#
#   ./scripts/bench.sh                 three rounds in less than 90 minutes. What doesn't fit is left for the next time
#   ./scripts/bench.sh --quick         one round with short runs, to see whether it works here. Its numbers are worth nothing
#   ./scripts/bench.sh --only bloat    only the runs whose name has this in it
#
# Stop it whenever you want (Ctrl+C). The runs that are done stay, and the same command goes on where it stopped.
#
# A round has one run of everything, and the next round does it in another order. So variants take turns, and if the machine is slower for a while,
# it's slower for all of them. What each run does is written at its function below. All of them begin with an empty queue, and all end with the same
# questions: is every job still there, did each have its effect exactly once, and does scripts/verify.sql find anything.
#
# It has containers and a database of its own (Compose project "taskrelay-bench"). The database of "docker compose up" isn't touched.
# The results go to ~/taskrelay-bench/<commit>, outside the repository, and in the end into one file beside it: ~/taskrelay-bench/<commit>.tar.gz
#
# Needs bash, git and Docker with Compose 2.24 or later, 6 GiB of memory for Docker, and a machine that has nothing else to do. On Windows, run it
# inside WSL2.
# Exit code: 0 all runs done and all results right, 1 a result was wrong, 2 it couldn't run or not all of it, 3 the time was up before the last run.
set -euo pipefail
cd "$(dirname "$0")/.."

ROUNDS=3 MINUTES=88 ONLY='' FRESH=no BUILD=yes SABOTAGE=''
WARM=12 WINDOW=20 BLOAT=100 # seconds
readonly PROJECT=taskrelay-bench ROOT=${TASKRELAY_BENCH_DIR:-$HOME/taskrelay-bench}

cannot_run() { echo "bench.sh: $*" >&2; exit 2; }

while [[ $# -gt 0 ]]; do
  option=$1; shift
  case $option in
    --quick) ROUNDS=1 WARM=6 WINDOW=6 BLOAT=30; continue ;;
    --fresh) FRESH=yes; continue ;;     # throw away what an earlier run with this commit has found
    --skip-build) BUILD=no; continue ;; # the three images are there already
    -h | --help) sed -n '2,/^set -/{/^set -/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
  esac
  [[ $# -gt 0 ]] || cannot_run "unknown option, or one without a value: $option"
  value=$1; shift
  case $option in
    --only) ONLY=$value; continue ;;
    --sabotage) SABOTAGE=$value; continue ;; # SQL that is run just before the checks of every run, to see that they notice it
  esac
  [[ $value =~ ^[1-9][0-9]{0,3}$ ]] || cannot_run "$option needs a number, not \"$value\""
  case $option in
    --rounds) ROUNDS=$value ;;
    --minutes) MINUTES=$value ;; # begin no run that wouldn't be over by then
    *) cannot_run "unknown option: $option" ;;
  esac
done

compose() { docker compose -p "$PROJECT" -f docker-compose.yml -f scripts/bench/compose.yml "$@"; }
sql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$POSTGRES" psql -U relay_owner -d taskrelay -XqAt -F ' ' -v ON_ERROR_STOP=1 -c "$1"; }
workers() { docker ps -q --filter "label=com.docker.compose.project=$PROJECT" --filter label=com.docker.compose.service=worker "$@"; }
say() { echo "$(date +%T)  $*"; }
calc() { awk "BEGIN { printf \"%.${2:-3}f\", $1 }"; }
tools() { docker run --rm --user "$(id -u):$(id -g)" -v "$DIR:/results" taskrelay-bench:tools "$@"; }

# ================================================================ the runs

# Name, how many seconds it takes (roughly, for "how long still"), and what to call. "4x5" is four worker processes of five threads. A process has
# one thread that claims, so that's 4 claimers. The report explains the names (scripts/bench/Report.java).
runs() {
  local t=$((WARM + WINDOW + 25)) # with starting the workers, loading the jobs and checking the result
  cat <<RUNS
work0-1x5 $t throughput skip-locked 1 5 0
work0-2x5 $t throughput skip-locked 2 5 0
work0-4x5 $t throughput skip-locked 4 5 0
work20-1x5 $t throughput skip-locked 1 5 20
work20-4x5 $t throughput skip-locked 4 5 20
work20-8x5 $((t + 10)) throughput skip-locked 8 5 20
work200-4x5 $t throughput skip-locked 4 5 200
waiting-4x5 $t throughput for-update 4 5 0
skipping-16x1 $((t + 25)) throughput skip-locked 16 1 0
waiting-16x1 $((t + 25)) throughput for-update 16 1 0
depth-10000 $t depth 10000
depth-1000000 $((t + 45)) depth 1000000
steady-100 $t steady 100
steady-500 $t steady 500
key-one $t keys 1
key-thousand $t keys 1000
heartbeats $((2 * (WINDOW + 15) + 25)) heartbeats
recovery 115 recovery
first-minutes $((WARM + 100)) first_minutes
bloat-nobody $((t - WINDOW + BLOAT + 10)) bloat nobody
bloat-held $((t - WINDOW + BLOAT + 10)) bloat held
bloat-limit $((t - WINDOW + BLOAT + 10)) bloat limit
RUNS
}

# Jobs that are all there before the workers begin, more than they can do. How many end in each second of the window?
# The handler inserts one row and then sleeps for so many milliseconds, in the same transaction. With 0 it's still an INSERT and a COMMIT.
throughput() { # <image> <processes> <threads of each> <ms>
  local WORK_MS=$4
  local for=$((WARM + $2 + WINDOW + 10)) backlog
  backlog=$((FASTEST * for))
  (($4 == 0)) || backlog=$(smaller "$backlog" $(($2 * $3 * 1000 * for / $4)))
  load "$backlog"
  start_workers "$1" "$2" "$3"
  go; sleep $((WARM + $2)) # every process has its own code to compile, and they share the CPUs
  measure "$WINDOW"
  finish
  ((left > 0)) || ran_out
}

# As above with four processes of five threads and no sleep, but as many new jobs come as are done, so it's as many the whole time.
depth() { # <jobs that wait>
  load "$1"
  sql "CREATE TABLE bench_feed AS SELECT clock_timestamp() AS upto"
  start_workers skip-locked 4 5
  go
  # Twice a second, as many as have ended since the last time. A tenth of a second late, because a completion is seen a moment after its time.
  feed "WITH before AS (SELECT upto FROM bench_feed), here AS (UPDATE bench_feed SET upto = now() - interval '0.1 s' RETURNING upto)
        INSERT INTO jobs (queue, type) SELECT 'default', 'effect' FROM jobs j, before, here WHERE j.finished_at >= before.upto AND j.finished_at < here.upto" 0.5
  sleep "$WARM"
  measure "$WINDOW"
  put waiting "$(sql "SELECT count(*) FROM jobs WHERE status = 'queued'")"
  end_feed
  finish
}

# Jobs that come one by one at random moments, so many per second, and fewer than the workers could do. How long from the enqueue to the end?
# With a backlog that would only say how long the backlog is.
steady() { # <jobs per second>
  start_workers skip-locked 4 5
  go
  arrivals "$1" "$((WARM + WINDOW + 5))" 0
  sleep "$WARM"
  measure "$WINDOW"
  all_arrived
  until (($(sql "SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')") == 0)); do sleep 1; done
  sql "SELECT 'arrived_per_s|' || round(count(*) / $seconds, 1),
              'pickup_p50_ms|' || round(1000 * percentile_disc(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at)), 1),
              'pickup_p99_ms|' || round(1000 * percentile_disc(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at)), 1),
              'end_to_end_p50_ms|' || round(1000 * percentile_disc(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at)), 1),
              'end_to_end_p99_ms|' || round(1000 * percentile_disc(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at)), 1),
              'end_to_end_max_ms|' || round(1000 * max(extract(epoch FROM finished_at - created_at)), 1)
       FROM jobs WHERE created_at >= to_timestamp($from) AND created_at < to_timestamp($to)" | tr ' ' '\n' >>"$RESULT"
  finish
  ((left == 0)) || void "some jobs weren't done"
}

# 100,000 jobs that share so many serialization keys. Of the jobs of one key only one runs at a time.
keys() { # <keys>
  load 100000 "'key-' || n % $1"
  start_workers skip-locked 4 5
  go; sleep "$WARM"
  measure "$WINDOW"
  finish
  ((left > 0)) || ran_out
}

# 100 jobs that run for longer than the window and don't touch the database meanwhile. First with a lease so long that no heartbeat is due, then
# with one of 3 s, so that each sends one a second. The difference is what heartbeats cost.
heartbeats() {
  local long=$((WINDOW + 10)) lease
  start_workers skip-locked 4 25
  go
  for lease in 600 3; do
    sql "UPDATE queues SET lease_seconds = $lease"
    sql "INSERT INTO jobs (queue, type, payload) SELECT 'default', 'effect_idempotent', '{\"work_ms\": $((long * 1000))}' FROM generate_series(1, 100)"
    until (($(sql "SELECT count(*) FROM jobs WHERE status = 'running'") == 100)); do sleep 0.5; done
    sleep 2
    PREFIX="lease${lease}_" measure "$WINDOW"
    until (($(sql "SELECT count(*) FROM jobs WHERE status = 'running'") == 0)); do sleep 0.5; done
  done
  finish
}

# Eight jobs of one second arrive per second, so some are always running. Then a worker is killed with SIGKILL, once with a lease of 30 s, which is
# the default, and once with 10 s. When are the jobs it had done after all? Nobody replaces it before that.
recovery() {
  local lease victim killed jobs ids
  start_workers skip-locked 4 5
  go
  arrivals 8 80 1000
  sleep 8
  for lease in 30 10; do
    sql "UPDATE queues SET lease_seconds = $lease"
    sleep 5 # longer than any job, so all that are running have the new lease
    while :; do # until it hits one that is busy
      victim=$(sql "SELECT split_part(worker_id, ':', 1) FROM jobs WHERE status = 'running' GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
      [[ -n $victim ]] && break
      sleep 0.1
    done
    killed=$(sql "SELECT extract(epoch FROM clock_timestamp())")
    docker kill -s SIGKILL "$victim" >/dev/null
    ids=$(sql "SELECT string_agg(id || ',' || extract(epoch FROM lease_until), ' ') FROM jobs WHERE status = 'running' AND split_part(worker_id, ':', 1) = '$victim'")
    docker rm "$victim" >/dev/null
    [[ -n $ids ]] || { void "the kill hit no job"; break; }
    jobs=$(tr ' ' '\n' <<<"$ids" | cut -d, -f1 | paste -sd,)
    until (($(sql "SELECT count(*) FROM jobs WHERE id IN ($jobs) AND status <> 'succeeded'") == 0)); do sleep 0.5; done
    # The four waits of each job, one after the other: for the lease to end, for a reaper to look, for the backoff, for the next claim.
    sql "WITH hit AS (SELECT split_part(h, ',', 1)::bigint AS id, split_part(h, ',', 2)::float8 AS lease_until FROM unnest(string_to_array('$ids', ' ')) AS h),
              steps AS (SELECT h.lease_until - $killed AS lease, extract(epoch FROM lost.finished_at) - h.lease_until AS reaper,
                               extract(epoch FROM j.run_at - lost.finished_at) AS backoff, extract(epoch FROM next.started_at - j.run_at) AS claim,
                               extract(epoch FROM j.finished_at) - $killed AS done, extract(epoch FROM next.started_at) - $killed AS again
                        FROM hit h JOIN jobs j ON j.id = h.id JOIN job_attempts lost ON lost.job_id = h.id AND lost.outcome = 'lease_expired'
                          JOIN job_attempts next ON next.job_id = h.id AND next.attempt_no = lost.attempt_no + 1)
         SELECT 'lease${lease}_jobs_hit|' || count(*), 'lease${lease}_wait_lease_s|' || round(max(lease)::numeric, 1), 'lease${lease}_wait_reaper_s|' || round(max(reaper)::numeric, 1),
                'lease${lease}_wait_backoff_s|' || round(max(backoff)::numeric, 1), 'lease${lease}_wait_claim_s|' || round(max(claim)::numeric, 1),
                'lease${lease}_again_s|' || round(max(again)::numeric, 1), 'lease${lease}_all_done_s|' || round(max(done)::numeric, 1) FROM steps" | tr ' ' '\n' >>"$RESULT"
    compose up -d --no-deps --no-build --no-recreate --scale worker=4 worker >/dev/null 2>&1
    until_workers 4
  done
  all_arrived
  finish
}

# A table with 60 jobs, analyzed when it had no more, and workers that have been polling it for a while. Then many jobs come at once. PostgreSQL still
# has the plans that were best for 60. How long until it goes as fast as later? Nobody runs ANALYZE by hand here.
first_minutes() {
  local analyzed=0 burst=$((FASTEST * 45))
  load $((FASTEST * WARM)) # only to get the workers' JVMs warm
  start_workers skip-locked 4 5
  go; sleep "$WARM"
  sql "UPDATE queues SET paused = TRUE"
  until (($(sql "SELECT count(*) FROM jobs WHERE status = 'running'") == 0)); do sleep 0.5; done
  empty_tables
  sql "INSERT INTO jobs (queue, type) SELECT 'default', 'effect' FROM generate_series(1, 60)"
  sql "CREATE TABLE bench_feed AS SELECT clock_timestamp() AS upto; UPDATE queues SET paused = FALSE"
  until ((analyzed == 1)); do
    sleep 1
    analyzed=$(sql "SELECT count(*) FROM pg_stat_user_tables, bench_feed WHERE last_autoanalyze > upto AND relname = 'jobs'")
  done
  sleep 3
  sql "INSERT INTO jobs (queue, type) SELECT 'default', 'effect' FROM generate_series(1, $burst)"
  STEP=5 measure 40
  finish
  ((left > 0)) || ran_out
}

# As "work0-4x5", but for longer, and in two of three variants somebody opens a transaction, reads one row, and never ends it.
#   nobody  nobody does
#   held    it stays open for as long as the run. Its session has switched off idle_in_transaction_session_timeout for itself
#   limit   it would, but docker-compose.yml sets that limit to 60 s, and PostgreSQL ends the session
bloat() { # <variant>
  local held=''
  load $((FASTEST * (WARM + BLOAT + 15)))
  start_workers skip-locked 4 5
  go; sleep "$WARM"
  if [[ $1 != nobody ]]; then
    { [[ $1 == limit ]] || echo "SET idle_in_transaction_session_timeout = 0;"
      echo "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM queues;"
      sleep $((BLOAT + 5)); } | docker exec -i -e PGAPPNAME=bench-held "$POSTGRES" psql -U relay_owner -d taskrelay -XqAt >/dev/null 2>&1 &
    held=$!
    until (($(sql "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'bench-held' AND state = 'idle in transaction'") == 1)); do sleep 0.2; done
  fi
  STEP=10 measure "$BLOAT"
  put held_in_the_end "$(sql "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'bench-held'")"
  [[ -z $held ]] || wait $held || true
  finish
  ((left > 0)) || ran_out
}

# ================================================================ what they are made of

smaller() { echo $(($1 < $2 ? $1 : $2)); }
put() { echo "${PREFIX:-}$1|$2" >>"$RESULT"; }
void() { echo "$1" >"$SCRATCH/void"; } # this run doesn't count, for this reason
ran_out() {
  void "the jobs ran out before the end. From now on there are half as many more"
  echo $((FASTEST * 3 / 2)) >"$DIR/fastest"
}

empty_tables() {
  sql "TRUNCATE jobs, job_attempts, effects_txn, effects_plain, effects_idem, schedule_runs, purged_jobs RESTART IDENTITY; DROP TABLE IF EXISTS bench_feed"
}

# VACUUM ANALYZE, because PostgreSQL knows nothing yet about a table that was filled a second ago. Without it, the first minute is another
# experiment, and there is one for it: first_minutes. The checkpoint is there so that none of it is written to disk during the run.
load() { # <jobs> [serialization key, as SQL]
  sql "INSERT INTO jobs (queue, type, payload, serialization_key) SELECT 'default', 'effect', jsonb_build_object('work_ms', ${WORK_MS:-0}), ${2:-NULL}
       FROM generate_series(1, $1) AS n"
  sql "VACUUM (ANALYZE, PARALLEL 0) jobs, job_attempts, effects_txn"
  sql "CHECKPOINT"
}

# They find the queue paused, so they all begin at the same moment: go().
start_workers() { # <image> <processes> <threads of each>
  export BENCH_IMAGE=taskrelay-bench:$1 BENCH_SLOTS=$3 BENCH_POOL=$(($3 + 6)) BENCH_IDLE
  BENCH_IDLE=$(smaller $BENCH_POOL 11)
  sql "UPDATE queues SET paused = TRUE; TRUNCATE workers"
  compose up -d --no-deps --no-build --scale "worker=$2" worker >/dev/null 2>&1 || cannot_run "the workers didn't start"
  until_workers "$2"
  put processes "$2"; put threads "$3"
}

until_workers() { # <how many>
  local end=$((SECONDS + 180))
  until (($(sql "SELECT count(*) FROM workers WHERE stopped_at IS NULL AND last_heartbeat_at > now() - interval '15 s'") >= $1)); do
    ((SECONDS < end)) || { compose logs --tail 30 worker; cannot_run "the workers didn't start within three minutes"; }
    sleep 0.5
  done
}

go() { sql "UPDATE queues SET paused = FALSE"; }

# psql's \watch, so there is one session and no process per look
again_and_again() { # <statement> <what \watch wants to know>
  docker exec -i "$POSTGRES" psql -U relay_owner -d taskrelay -XqAt <<<"$1 \watch $2" 2>>"$SCRATCH/errors"
}

feed() { # <statement> <seconds between two of them>
  again_and_again "$1" "i=$2" >/dev/null & FEED=$!
}
end_feed() {
  sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'WITH before AS%' AND pid <> pg_backend_pid()" >/dev/null
  wait "$FEED" 2>/dev/null || true
}

# pgbench, in a container of its own, so that PostgreSQL's two CPUs stay PostgreSQL's. With --rate the arrivals are a Poisson process.
arrivals() { # <per second> <seconds> <ms of work>
  docker run -d --name "$PROJECT-arrivals" --network "${PROJECT}_default" -e PGPASSWORD=relay_owner_pw --entrypoint sh postgres:16.16 -c \
    "echo \"INSERT INTO jobs (queue, type, payload) VALUES ('default', 'effect', '{\\\"work_ms\\\": $3}');\" >/tmp/enqueue.sql
     exec pgbench -h postgres -U relay_owner -n -M prepared -c 4 -j 1 -R $1 -T $2 -f /tmp/enqueue.sql taskrelay" >/dev/null
}

# It isn't stopped halfway, because then nobody would know whether its last job was enqueued
all_arrived() {
  docker wait "$PROJECT-arrivals" >/dev/null
  docker rm "$PROJECT-arrivals" >/dev/null
}

# For so many seconds: how many jobs end, how long claims take, how much CPU time each container uses, and what PostgreSQL's sessions wait for.
# With STEP, all that matters over time as well, step by step. With PREFIX, that's in front of each name.
measure() { # <seconds>
  local before="$SCRATCH/before" after="$SCRATCH/after" stop
  # Four looks a second at what the sessions that aren't idle wait for
  stop=$(($1 * 4))
  again_and_again "SELECT coalesce(wait_event_type || ':' || wait_event, 'running'), count(*) FROM pg_stat_activity
      WHERE state = 'active' AND backend_type = 'client backend' AND pid <> pg_backend_pid() GROUP BY 1" "i=0.25 c=$stop" >"$SCRATCH/waits" &
  local looks=$! table=''
  if [[ -n ${STEP:-} ]]; then
    again_and_again "SELECT 'at', extract(epoch FROM now()), n_dead_tup, pg_table_size('jobs'),
        autovacuum_count FROM pg_stat_user_tables WHERE relname = 'jobs'" "i=$STEP c=$(($1 / STEP))" >"$SCRATCH/table" &
    table=$!
  fi
  use_of_cpu "$before"
  # PostgreSQL's statistics begin and end together with the window, or everything "per job" would be too high
  from=$(sql "SELECT pg_stat_statements_reset(), pg_stat_reset_shared('wal'), extract(epoch FROM clock_timestamp())"); from=${from##* }
  sleep "$1"
  use_of_cpu "$after"
  sql "SELECT 'to|' || extract(epoch FROM clock_timestamp());
       SELECT 'db:' || name || ':calls|' || calls, 'db:' || name || ':ms|' || round((ms / calls)::numeric, 3), 'db:' || name || ':total_ms|' || round(ms::numeric), 'db:' || name || ':pages|' || pages / calls
       FROM (SELECT substring(query FROM '/\* (\w+) \*/') AS name, sum(calls) AS calls, sum(total_exec_time) AS ms, sum(shared_blks_hit + shared_blks_read)::bigint AS pages
             FROM pg_stat_statements GROUP BY 1) AS s WHERE name IS NOT NULL AND ms >= 1;
       SELECT 'wal_bytes|' || wal_bytes, 'wal_syncs|' || wal_sync, 'wal_sync_ms|' || round(wal_sync_time::numeric) FROM pg_stat_wal" | tr ' ' '\n' >"$SCRATCH/statistics"
  to=$(sed -n 's/^to|//p' "$SCRATCH/statistics")
  seconds=$(calc "$to - $from")
  wait $looks $table || true
  # A laptop that went to sleep, or a machine so busy that nothing can be measured on it
  awk "BEGIN { exit !($seconds > $1 + 6) }" && void "the clock says that $1 s took $seconds s"

  put seconds "$seconds"
  put jobs "$(sql "SELECT count(*) FROM jobs WHERE finished_at >= to_timestamp($from) AND finished_at < to_timestamp($to) AND status = 'succeeded'")"
  put jobs_per_s "$(calc "$(sed -n "s/^${PREFIX:-}jobs|//p" "$RESULT") / $seconds" 1)"
  # In cores: 2.00 means that two CPUs were busy all the time. "machine" is everything that this kernel runs, the containers included.
  paste -d' ' "$before" "$after" | awk -v s="$seconds" -v p="${PREFIX:-}" '{
      used[$1] += ($5 - $2) / 1e6; held[$1] += ($6 - $3) / 1e6 }
    END { for (name in used) printf "%scpu_%s|%.4f\n", p, name, used[name] / s; printf "%sthrottled_postgres|%.2f\n", p, held["postgres"] / s }' >>"$RESULT"
  # Each look is an average over the whole time, also over the looks that saw nobody
  awk -F'|' -v n="$stop" -v p="${PREFIX:-}" 'NF == 2 { s[$1] += $2 } END { for (w in s) if (s[w] / n >= 0.005) printf "%swait:%s|%.2f\n", p, w, s[w] / n }' "$SCRATCH/waits" >>"$RESULT"
  sed "/^to|/d;s/^/${PREFIX:-}/" "$SCRATCH/statistics" >>"$RESULT"
  WINDOWS+=("${PREFIX:-}|$from|$to|${STEP:-}|$(calc "$from + $1" 6)")
  if [[ -n ${STEP:-} ]]; then
    sql "SELECT s || '|jobs_per_s|' || round((count(j.id) / $STEP.0), 1) FROM generate_series(0, $1 - 1, $STEP) AS s
           LEFT JOIN jobs j ON j.finished_at >= to_timestamp($from + s) AND j.finished_at < to_timestamp($from + s + $STEP) GROUP BY s ORDER BY s" >>"$SERIES"
    awk -F'|' -v f="$from" -v step="$STEP" '$1 == "at" { if (!seen++) vacuums = $5; s = int(($2 - f) / step + 0.5) * step
      printf "%d|dead_rows|%s\n%d|table_mb|%.1f\n%d|vacuums|%s\n", s, $3, s, $4 / 1048576, s, $5 - vacuums }' "$SCRATCH/table" >>"$SERIES"
  fi
}

# "<service> <microseconds of CPU time so far> <microseconds in which it had to wait because of its limit>", one line for each container and one for the machine
use_of_cpu() { # <file>
  local id service readers=()
  rm -rf "$SCRATCH/cpu"; mkdir "$SCRATCH/cpu"
  while read -r id service; do
    # control groups version 2, and version 1
    docker exec "$id" sh -c 'cd /sys/fs/cgroup; if grep -q usage_usec cpu.stat 2>/dev/null; then cat cpu.stat; else sed "s/^/usage_nsec /" cpuacct/cpuacct.usage; cat cpu/cpu.stat; fi' 2>/dev/null |
      awk -v name="$service" '/^usage_usec/ { u = $2 } /^usage_nsec/ { u = $2 / 1000 } /^throttled_usec/ { t = $2 } /^throttled_time/ { t = $2 / 1000 }
        END { printf "%s %.0f %.0f\n", name, u, t }' >"$SCRATCH/cpu/$service-$id" &
    readers+=($!)
  done < <(docker ps --filter "label=com.docker.compose.project=$PROJECT" --format '{{.ID}} {{.Label "com.docker.compose.service"}}')
  wait "${readers[@]}"
  # Ticks of a hundredth of a second. The fields are user, nice, system, idle, iowait, irq, softirq, steal
  { cat "$SCRATCH"/cpu/*; awk '/^cpu / { printf "machine %.0f 0\n", ($2 + $3 + $4 + $7 + $8) * 10000 }' /proc/stat; } >"$1"
}

# Nobody claims any more, and what is running may end. Then the questions that make a number worth something.
finish() {
  local found started ended succeeded failed effects different violations recordings
  sql "UPDATE queues SET paused = TRUE"
  local end=$((SECONDS + 60))
  until (($(sql "SELECT count(*) FROM jobs WHERE status = 'running'") == 0)); do
    ((SECONDS < end)) || break
    sleep 0.3
  done
  workers | xargs -r docker stop -t 30 >/dev/null
  recordings="$SCRATCH/recordings"; rm -rf "$recordings"; mkdir "$recordings"
  while read -r id; do docker cp -q "$id:/tmp/calls.jfr" "$recordings/$id.jfr" 2>/dev/null || true; done < <(workers -a)
  workers -a | xargs -r docker rm -f >/dev/null

  [[ -z $SABOTAGE ]] || sql "$SABOTAGE" >/dev/null
  # Ids are given out one by one here, so the highest one is how many jobs there have ever been. A job whose attempt has failed waits for the next one,
  # behind all the others. So a job that is queued isn't lost, whether it was tried before or not. One that is gone is, or ended in another way than
  # with success, or is running although nobody is there any more.
  read -r enqueued found left started ended succeeded failed < <(sql "SELECT (SELECT last_value FROM jobs_id_seq), count(*), count(*) FILTER (WHERE status = 'queued' AND attempts = 0),
      count(*) FILTER (WHERE attempts > 0), count(*) FILTER (WHERE status <> 'queued'), count(*) FILTER (WHERE status = 'succeeded'),
      (SELECT count(*) FROM job_attempts WHERE outcome = 'failed') FROM jobs")
  sql "SELECT count(*) || ' x ' || left(regexp_replace(error, '\s+', ' ', 'g'), 300) FROM job_attempts WHERE outcome = 'failed' GROUP BY error ORDER BY count(*) DESC LIMIT 50" >"$SCRATCH/failures"
  read -r effects different < <(sql "SELECT count(*), count(DISTINCT job_id) FROM effects")
  violations=$(docker exec -i "$POSTGRES" psql -U relay_owner -d taskrelay -XAt <scripts/verify.sql 2>"$SCRATCH/verify") || cannot_run "verify.sql: $(head -n 1 "$SCRATCH/verify")"
  grep -vE '^(v_nothing_left_behind\|[0-9]+\|queued\|.*)?$' <<<"$violations" | head -n 50 >"$SCRATCH/violations" || true
  violations=$(grep -vcE '^(v_nothing_left_behind\|[0-9]+\|queued\|.*)?$' <<<"$violations" || true)
  put lost $((enqueued - found + ended - succeeded))
  put failed_attempts "$failed"
  put duplicate_effects $((effects - different))
  put violations "$violations"
  put jobs_checked "$started"

  local window prefix from to step end_of_steps
  for window in "${WINDOWS[@]}"; do
    IFS='|' read -r prefix from to step end_of_steps <<<"$window"
    docker run --rm -v "$recordings:/recordings:ro" taskrelay-bench:tools Claims /recordings "$from" "$to" | sed "s/^\(\w*\)|/$prefix\1:/" >>"$RESULT"
    [[ -z $step ]] || docker run --rm -v "$recordings:/recordings:ro" taskrelay-bench:tools Claims /recordings "$from" "$end_of_steps" "$step" |
      sed -n 's/^claimBatch|\([0-9]*\)|\(p[0-9]*_ms\)|/\1|claim_\2|/p' >>"$SERIES"
  done
}

# ================================================================ one after the other

docker info >/dev/null 2>&1 || cannot_run "Docker isn't running"
VERSION=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
[[ -z $(git status --porcelain 2>/dev/null) ]] || VERSION+=-changed
SETTINGS="WARM=$WARM WINDOW=$WINDOW BLOAT=$BLOAT"
((WINDOW >= 20)) || VERSION+=-quick
DIR=$ROOT/$VERSION
[[ $FRESH == no ]] || rm -rf "$DIR"
mkdir -p "$DIR/runs"

SCRATCH=$(mktemp -d)
POSTGRES=''
clean_up() {
  local code=$?
  trap - EXIT INT TERM
  # shellcheck disable=SC2046
  kill $(jobs -p) 2>/dev/null || true
  docker rm -f "$PROJECT-arrivals" >/dev/null 2>&1 || true
  compose down -v --remove-orphans -t 2 >/dev/null 2>&1 || true
  rm -rf "$SCRATCH"
  ((code != 130)) || echo "Stopped. $(find "$DIR/runs" -name '*.csv' | wc -l) runs are done and stay in $DIR. The same command goes on from here."
  exit "$code"
}
trap clean_up EXIT
trap 'exit 130' INT TERM

if [[ $BUILD == yes ]]; then
  say "building the images"
  docker build --quiet -t taskrelay-bench:skip-locked . >/dev/null || cannot_run "the image didn't build"
fi
docker build --quiet -t taskrelay-bench:for-update -f scripts/bench/Dockerfile.for-update scripts/bench >/dev/null || cannot_run "the image of the waiting claim didn't build"
docker build --quiet -t taskrelay-bench:tools -f scripts/bench/Dockerfile.tools scripts/bench >/dev/null || cannot_run "the image with the tools didn't build"
docker run --rm --entrypoint cat taskrelay-bench:for-update /app/difference.txt >"$DIR/for-update.diff"

BENCH_TRACE="-XX:StartFlightRecording:settings=none,filename=/tmp/calls.jfr,dumponexit=true,+jdk.MethodTrace#enabled=true,+jdk.MethodTrace#threshold=0ms,+jdk.MethodTrace#stackTrace=false"
BENCH_TRACE+=",+jdk.MethodTrace#filter="
for method in claimBatch claimKeyed heartbeat; do BENCH_TRACE+="io.github.shikharsinha7.taskrelay.sql.Statements::$method;"; done
export BENCH_TRACE=${BENCH_TRACE%;}

say "starting PostgreSQL and the API"
docker rm -f "$PROJECT-arrivals" >/dev/null 2>&1 || true
compose down -v --remove-orphans >/dev/null 2>&1 || cannot_run "docker compose doesn't work here. It has to be 2.24 or later"
compose up -d --wait --no-build postgres api >/dev/null 2>&1 || { compose logs --tail 50; exit 2; }
POSTGRES=$(compose ps -q postgres)
# What PostgreSQL has to know to answer the questions above. It costs a little, and every run pays it.
sql "ALTER SYSTEM SET shared_preload_libraries = 'pg_stat_statements'"
sql "ALTER SYSTEM SET track_wal_io_timing = on"
compose stop -t 30 api >/dev/null 2>&1; docker restart "$POSTGRES" >/dev/null
compose up -d --wait --no-build postgres api >/dev/null 2>&1 || { compose logs --tail 50; exit 2; }
sql "CREATE EXTENSION pg_stat_statements"

environment() {
  echo "date: $(date '+%F %T %Z')"
  echo "commit: $(git rev-parse HEAD 2>/dev/null || echo unknown)$([[ $VERSION != *-changed* ]] || echo ', with local changes')"
  echo "settings: $SETTINGS seconds, $ROUNDS rounds"
  echo "cpu: $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo 2>/dev/null | head -n 1), $(nproc) CPUs visible here"
  echo "memory: $(awk '/^MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
  echo "kernel: $(uname -sr)"
  ! command -v wsl.exe >/dev/null || wsl.exe --version 2>/dev/null | tr -d '\r\0' | head -n 1 || true
  cat /sys/class/power_supply/A*/online 2>/dev/null | sed 's/^1$/power: plugged in/;s/^0$/power: ON BATTERY/' | head -n 1 || true
  docker info -f 'docker: {{.ServerVersion}}, {{.OperatingSystem}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory, cgroup v{{.CgroupVersion}}'
  echo "limits: $(docker inspect -f 'PostgreSQL {{.HostConfig.NanoCpus}} billionths of a CPU and {{.HostConfig.Memory}} bytes' "$POSTGRES"). A worker has no limit of CPUs, 320 MB, and a heap of 192 MB"
  echo "postgres: $(sql "SELECT string_agg(name || '=' || current_setting(name), ', ' ORDER BY name) FROM pg_settings WHERE name IN ('server_version', 'shared_buffers', 'max_connections',
      'fsync', 'synchronous_commit', 'autovacuum_naptime', 'idle_in_transaction_session_timeout', 'shared_preload_libraries', 'track_wal_io_timing', 'max_wal_size', 'jit')")"
  echo "jobs table: $(sql "SELECT array_to_string(reloptions, ', ') FROM pg_class WHERE relname = 'jobs'")"
  echo "jvm: $(docker run --rm --entrypoint java taskrelay-bench:skip-locked -version 2>&1 | sed -n 2p)"
  echo "off: the purge. on: the look at the queue for the metrics, every 5 s, by the API's process"
  echo "load generator: on the same machine"
}
if [[ -f $DIR/settings ]]; then
  [[ $(<"$DIR/settings") == "$SETTINGS" ]] || cannot_run "$DIR has results with other settings ($(<"$DIR/settings")). Use --fresh to throw them away"
  echo "went on: $(date '+%F %T %Z')" >>"$DIR/environment.txt"
else
  environment >"$DIR/environment.txt"
  echo "$SETTINGS" >"$DIR/settings"
fi

# One run, from an empty queue to its answers in $RESULT and $SERIES. In a process of its own, so that an error ends this run and not all of them. In
# the background, so that Ctrl+C doesn't have to wait for its end. The reason why it doesn't count is in $SCRATCH/void, if there is one.
RESULT=$SCRATCH/result SERIES=$SCRATCH/series
one_run() { # <function and its arguments>
  local pid
  rm -f "$SCRATCH"/{void,errors,violations,failures}
  : >"$RESULT"; : >"$SERIES"
  (
    set -E
    trap 'echo "bench.sh: line $LINENO: $BASH_COMMAND" >>"$SCRATCH/errors"' ERR
    WINDOWS=() FASTEST=$(<"$DIR/fastest")
    # Left over from a run that ended with an error, or PostgreSQL is just starting again
    docker rm -f "$PROJECT-arrivals" >/dev/null 2>&1 || true
    workers -a | xargs -r docker rm -f >/dev/null
    docker start "$POSTGRES" >/dev/null
    until sql "SELECT 1" >/dev/null 2>&1; do sleep 1; done
    empty_tables
    sql "UPDATE queues SET paused = FALSE, lease_seconds = 30"
    "$@"
  ) &
  pid=$!
  wait $pid || { [[ -s $SCRATCH/void ]] || void "it ended with an error: $(tail -n 2 "$SCRATCH/errors" 2>/dev/null | paste -sd' ')"; }
}

# The first run is thrown away. It says how many jobs a second to reckon with, so that no run runs out of them.
if [[ ! -f $DIR/fastest ]]; then
  say "a first run, which doesn't count, to see how fast this machine is"
  echo 8000 >"$DIR/fastest"
  one_run throughput skip-locked 4 5 0
  first=$(sed -n 's/^jobs_per_s|\([0-9]*\).*/\1/p' "$RESULT")
  [[ -n $first ]] || { rm "$DIR/fastest"; cannot_run "$(<"$SCRATCH/void")"; }
  echo $(((first * 3 / 2 / 500 + 1) * 500)) >"$DIR/fastest"
fi

# Forwards, backwards, and from the middle
order() { # <round>
  local n
  case $(($1 % 3)) in
    1) runs ;;
    2) runs | tac ;;
    0) n=$(runs | wc -l); runs | tail -n +$((n / 2 + 1)); runs | head -n $((n / 2)) ;;
  esac
}
todo=()
for ((round = 1; round <= ROUNDS; round++)); do
  while read -r name takes what; do
    [[ $name == *"$ONLY"* ]] || continue
    todo+=("$round $name $takes $what")
  done < <(order "$round")
done
still_to_go() { # <runs>, in minutes
  local sum=0 round name takes
  while read -r round name takes _; do
    [[ -f $DIR/runs/$name.$round.csv ]] || sum=$((sum + takes))
  done < <(printf '%s\n' "$@")
  echo $(((sum + 59) / 60))
}

late=no failed=0
for ((i = 0; i < ${#todo[@]}; i++)); do
  read -r round name takes what <<<"${todo[i]}"
  file=$DIR/runs/$name.$round
  [[ ! -f $file.csv ]] || continue
  if ((SECONDS + takes > MINUTES * 60)); then late=yes; continue; fi
  for _ in first second; do
    say "$((i + 1)) of ${#todo[@]}: $name, round $round. About $(still_to_go "${todo[@]:i}") minutes left"
    began=$SECONDS
    # shellcheck disable=SC2086
    one_run $what
    [[ -s $SCRATCH/void ]] || break
    say "    that doesn't count: $(<"$SCRATCH/void")"
  done
  if [[ -s $SCRATCH/void ]]; then
    cp "$SCRATCH/void" "$file.void"
    failed=$((failed + 1))
    continue
  fi
  echo "took_s|$((SECONDS - began))" >>"$RESULT"
  # Moved in one step, so a run that was stopped halfway leaves nothing that looks like a result
  sort -o "$file.series.tmp" "$SERIES" -t'|' -k1,1n -k2,2; mv "$file.series.tmp" "$file.series"
  [[ ! -s $SCRATCH/violations ]] || cp "$SCRATCH/violations" "$file.violations"
  [[ ! -s $SCRATCH/failures ]] || cp "$SCRATCH/failures" "$file.failures"
  cp "$RESULT" "$file.tmp"; mv "$file.tmp" "$file.csv"; rm -f "$file.void"
  say "    $(tools Report line "/results/runs/$name.$round.csv")"
done

say "writing the report"
code=0
tools Report all /results || code=$?
tar -C "$ROOT" -czf "$DIR.tar.gz" "$VERSION"
echo
sed -n '/^## /,$p' "$DIR/results.md"
echo
echo "All of it:         $DIR"
echo "In one file:       $DIR.tar.gz"
! command -v wslpath >/dev/null || echo "Seen from Windows: $(wslpath -w "$DIR.tar.gz")"
((code == 0)) || { echo "A RESULT IS WRONG. See the columns \"Lost\", \"Twice\" and \"Violations\""; exit 1; }
((failed == 0)) || { echo "$failed runs gave no result, and $DIR/runs/*.void say why. The same command tries them again."; exit 2; }
[[ $late == no ]] || { echo "The time was up before the last run. The same command goes on with the rest."; exit 3; }
