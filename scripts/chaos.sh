#!/usr/bin/env bash
# Kills worker containers with SIGKILL, at random and only while they are busy, until many jobs are done. Then it asks the
# database whether every job ended the way it should have.
#
#   ./scripts/chaos.sh                                  100,000 jobs, 4 workers of 5 threads, 20 kills, 5 poison pills
#   ./scripts/chaos.sh --jobs 5000 --kills 4            a small one, to see whether it works here
#   ./scripts/chaos.sh --jobs 5000 --kills 4 --handler effect_plain
#                                                       has to end red: this handler's work isn't protected, and it shows
#   ./scripts/chaos.sh --jobs 5000 --kills 4 --sabotage "DELETE FROM jobs WHERE id = 77"
#                                                       has to end red too: runs that SQL just before the checks
#   ./scripts/chaos.sh --keys 50                        every second job has one of 50 serialization keys. Then it also checks
#                                                       that no two jobs of one key were worked on at the same time
#   ./scripts/chaos.sh --schedule                       beside the jobs, a cron schedule fires every second. Only the workers run
#                                                       schedulers then, and they get killed. It checks that no second is
#                                                       missing and none has two jobs
#   ./scripts/chaos.sh --dashboard                      with Prometheus and Grafana, to look at while the workers die:
#                                                       http://localhost:3000. They stay until you delete them
#
# It has containers and a database of its own (Compose project "taskrelay-chaos"). The database of "docker compose up" isn't
# touched. After a clean run its own is deleted. After any other it is kept, so that you can look into it, and the next
# run refuses to start until you say --fresh.
#
# Needs bash, git and Docker with Compose 2.24 or later. On Windows, run it inside WSL2.
# Exit code: 0 clean, 1 not clean, 2 it couldn't run.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=100000 WORKERS=4 KILLS=20 POISON=5 WORK_MS=20 HANDLER=effect LEASE=10 PATIENCE=180 KEYS=0 SCHEDULE=no DASHBOARD=no
SEED=$((RANDOM * 32768 + RANDOM)) SABOTAGE='' FRESH=no BUILD=yes KEEP=no
readonly PROJECT=taskrelay-chaos SLOTS=5 # SLOTS is the app's default (taskrelay.worker.slots)

cannot_run() { echo "chaos.sh: $*" >&2; exit 2; }

while [[ $# -gt 0 ]]; do
  option=$1; shift
  case $option in
    --fresh) FRESH=yes; continue ;;       # delete the database that an earlier run has left behind
    --keep) KEEP=yes; continue ;;         # keep this run's database even if it's clean
    --skip-build) BUILD=no; continue ;;   # the image taskrelay:local is there already
    --schedule) SCHEDULE=yes; continue ;; # a cron schedule fires every second while the workers are killed
    --dashboard) DASHBOARD=yes; continue ;;
    -h | --help) sed -n '2,/^set -/{/^set -/d;s/^# \{0,1\}//;p}' "$0"; exit 0 ;;
  esac
  [[ $# -gt 0 ]] || cannot_run "unknown option, or one without a value: $option"
  value=$1; shift
  case $option in
    --handler) HANDLER=$value; continue ;;    # effect, effect_plain or effect_idempotent
    --sabotage) SABOTAGE=$value; continue ;;
  esac
  [[ $value =~ ^[0-9]{1,9}$ ]] || cannot_run "$option needs a number, not \"$value\""
  value=$((10#$value))
  case $option in
    --jobs) JOBS=$value ;;
    --workers) WORKERS=$value ;;
    --kills) KILLS=$value ;;
    --poison) POISON=$value ;;
    --work-ms) WORK_MS=$value ;;   # how long a handler goes on after its INSERT, so that a kill lands there
    --lease) LEASE=$value ;;       # seconds
    --patience) PATIENCE=$value ;; # give up after so many seconds in which no job ended
    --keys) KEYS=$value ;;         # 0: no job has a serialization key
    --seed) SEED=$value ;;         # the same moments and pills again. What each kill hits is still up to the machine
    *) cannot_run "unknown option: $option" ;;
  esac
done
((JOBS > 0 && WORKERS > 0 && KILLS > 0)) || cannot_run "--jobs, --workers and --kills must be at least 1"
((PATIENCE >= 2 * LEASE + 30)) || cannot_run "--patience must be longer than it takes to take a job back, $((2 * LEASE + 30)) s with this lease"
((JOBS >= 10 * (KILLS + POISON))) || cannot_run "too few jobs for $KILLS kills and $POISON poison pills"
((JOBS >= 20 * KEYS)) || cannot_run "too few jobs for $KEYS keys. Every key needs 20"
[[ $DASHBOARD == no || $SCHEDULE == no ]] || cannot_run "--dashboard shows what the API's process knows about the queue, and --schedule stops that process"
case $HANDLER in # and the table with one row for each time it did its work
  effect) EFFECTS=effects_txn ;;
  effect_plain) EFFECTS=effects_plain ;;
  effect_idempotent) EFFECTS=effects_idem ;;
  *) cannot_run "unknown handler: $HANDLER" ;;
esac
RANDOM=$((SEED % 32768))

compose() { docker compose -p "$PROJECT" -f docker-compose.yml -f scripts/chaos.compose.yml "$@"; }
# One statement, as bare values. Fails if the statement does.
sql() { docker exec "$POSTGRES" psql -U relay_owner -d taskrelay -XAt -F ' ' -v ON_ERROR_STOP=1 -c "$1"; }
workers() { docker ps -q --filter "label=com.docker.compose.project=$PROJECT" --filter label=com.docker.compose.service=worker "$@"; }
say() { echo "$(date +%T)  $*"; }

# ---------------------------------------------------------------- 1. a database of its own, the image, the jobs, the workers

docker info >/dev/null 2>&1 || cannot_run "Docker isn't running"
if [[ -n $(docker volume ls -q --filter "name=^${PROJECT}_pgdata$") ]]; then
  [[ $FRESH == yes ]] || cannot_run "an earlier run has left its database behind (volume ${PROJECT}_pgdata)." \
    "If you don't need it any more, run this again with --fresh, and it will be deleted"
  say "deleting the database of an earlier run (volume ${PROJECT}_pgdata), as --fresh says"
fi
compose --profile metrics down -v --remove-orphans >/dev/null 2>&1 || cannot_run "docker compose doesn't work here. It has to be 2.24 or later"

if [[ $BUILD == yes ]]; then
  say "building the image"
  compose build --quiet api || cannot_run "the image didn't build"
fi

FINISHED=no
on_exit() {
  local code=$?
  [[ $FINISHED == no ]] || exit "$code"
  echo
  say "stopping the containers. The database is kept (volume ${PROJECT}_pgdata)"
  compose --profile metrics stop -t 5 >/dev/null 2>&1 || true
  echo "To look into it:  docker compose -p $PROJECT start postgres"
  echo "                  docker compose -p $PROJECT exec postgres psql -U relay_owner -d taskrelay"
  [[ $DASHBOARD == no ]] || echo "                  docker compose -p $PROJECT --profile metrics start prometheus grafana"
  echo "To delete it:     docker compose -p $PROJECT --profile metrics down -v"
  exit "$code"
}
trap on_exit EXIT
trap 'exit 130' INT TERM

say "starting PostgreSQL and the API"
compose up -d --wait --no-build postgres api >/dev/null 2>&1 || { compose logs --tail 50; exit 2; }
POSTGRES=$(compose ps -q postgres)
if [[ $DASHBOARD == yes ]]; then
  say "starting Prometheus and Grafana"
  compose --profile metrics up -d --wait --no-build prometheus grafana >/dev/null 2>&1 || {
    FINISHED=yes # there's nothing in the database yet that somebody would want to keep
    compose --profile metrics down -v >/dev/null 2>&1
    cannot_run "Prometheus and Grafana didn't start. Is something else at port 3000, such as the dashboard of \"docker compose up\"?"
  }
  say "the dashboard is at http://localhost:3000"
fi

say "enqueueing $JOBS jobs of type $HANDLER"
key_of_job=NULL
# Ten jobs of one key in a row, so that the workers really reach for the same key at the same time. With the keys taking turns
# they hardly ever would, and the run would be clean without any protection.
((KEYS == 0)) || key_of_job="CASE WHEN n % 2 = 0 THEN 'key-' || n / 20 % $KEYS END"
sql "UPDATE queues SET lease_seconds = $LEASE WHERE name = 'default'" >/dev/null
# The jobs of the schedule come last in the line, and would all run at the very end. So the others get a lower priority.
priority=0
[[ $SCHEDULE == no ]] || priority=-1
sql "INSERT INTO jobs (queue, type, payload, max_attempts, serialization_key, priority)
     SELECT 'default', '$HANDLER', jsonb_build_object('n', n, 'work_ms', $WORK_MS), 20, $key_of_job, $priority
     FROM generate_series(1, $JOBS) AS n" >/dev/null

# The API runs a scheduler too, and nobody kills it. So it has to go: then every scheduler there is can die at any moment. The
# jobs work for most of a second, so that at any time one of the workers has one. And an hour of grace, because every second has to
# have its job here, even if all workers are gone for a while.
if [[ $SCHEDULE == yes ]]; then
  compose stop -t 5 api >/dev/null 2>&1
  sql "INSERT INTO schedules (name, cron_expr, queue, job_type, payload, grace_seconds, next_run_at)
       VALUES ('chaos', '* * * * * *', 'default', '$HANDLER', '{\"scheduled\": true, \"work_ms\": 900}', 3600, now())" >/dev/null
fi

# ---------------------------------------------------------------- 2. kill, replace, repeat, until every job is over

# A dead container is replaced and not started again. A new one has a new id, which is the first part of its workers' names, so
# nobody mistakes the jobs its predecessor has left behind for its own. That's also why Compose may only create containers here: left
# to start them, it would start one again that has died since we looked.
fill_up() {
  local dead
  dead=$(workers -a --filter status=exited --filter status=dead)
  if [[ -n $dead ]]; then
    deaths=$((deaths + $(wc -w <<<"$dead")))
    xargs docker rm -f <<<"$dead" >/dev/null
  fi
  if (($(workers | wc -l) < WORKERS)); then
    if compose up --no-start --no-deps --no-build --no-recreate --scale "worker=$WORKERS" worker >/dev/null 2>&1; then
      workers -a --filter status=created | xargs -r docker start >/dev/null || say "a worker didn't start, trying again"
    else
      say "a worker couldn't be created, trying again"
    fi
  fi
}

# The moments for the kills and the poison pills: number k comes when a certain number of jobs are done, a random one within the
# k-th part of them. By the clock, a fast machine would be finished before most of the kills, and those would hit workers with
# nothing to do.
moments() { # <how many>, into the array MOMENTS
  local k
  MOMENTS=()
  for ((k = 0; k < $1; k++)); do
    MOMENTS+=($((JOBS * 95 * (k * 1000 + RANDOM % 1000) / ($1 * 100000))))
  done
}
moments "$KILLS"; kill_at=("${MOMENTS[@]}")
moments "$POISON"; plant_at=("${MOMENTS[@]}")

# A higher priority, because an attempt that comes at the very end finds only idle workers to kill. All other jobs have been
# waiting for longer than a pill that is tried again, so without it that's where the second and third attempts would be.
plant_a_poison_pill() {
  sql "INSERT INTO jobs (queue, type, priority, max_attempts) VALUES ('default', 'poison', 1, 3)" >/dev/null
  planted=$((planted + 1))
}

# Kills one of the workers that have jobs running, and counts how many it had. Nobody else can end those jobs before their
# leases do, so there is time to count.
kill_a_busy_one() {
  local busy victim hit
  busy=$(grep -Fxf <(workers) <(sql "SELECT DISTINCT split_part(worker_id, ':', 1) FROM jobs WHERE status = 'running'") || true)
  [[ -n $busy ]] || return 0 # all of them have just died, or are still starting
  mapfile -t busy <<<"$busy"
  victim=${busy[RANDOM % ${#busy[@]}]}
  docker kill -s SIGKILL "$victim" >/dev/null 2>&1 || return 0 # a poison pill was faster
  docker rm "$victim" >/dev/null
  hit=$(sql "SELECT count(*) FROM jobs WHERE status = 'running' AND split_part(worker_id, ':', 1) = '$victim'")
  kills=$((kills + 1)) seen=$((seen + hit)) victims+=", '$victim'"
  say "kill $kills of $KILLS: worker $victim, with $hit jobs running. $finished jobs are done"
}

# Which jobs count in the loop: those of the schedule don't as long as it goes on, or there would always be one left.
scheduling=$SCHEDULE
others="WHERE NOT payload ? 'scheduled'"
[[ $SCHEDULE == yes ]] || others=''

kills=0 seen=0 planted=0 deaths=0 victims='' finished=0 left=$JOBS
say "starting $WORKERS workers. Seed $SEED"
SECONDS=0 last_word=0 last_end=0
while ((left > 0 || planted < POISON)) || [[ $scheduling == yes ]]; do
  before=$finished
  fill_up
  read -r finished left < <(sql "SELECT count(*) FILTER (WHERE status NOT IN ('queued', 'running')),
                                        count(*) FILTER (WHERE status IN ('queued', 'running')) FROM jobs $others")
  ((finished == before)) || last_end=$SECONDS
  if ((SECONDS - last_end >= PATIENCE)); then
    say "no job has ended for $PATIENCE s, and $left are still there. Giving up"
    break
  fi
  if [[ $scheduling == yes ]] && ((left == 0 && planted == POISON)); then
    say "all other jobs are done. Switching the schedule off, and waiting for its last ones"
    sql "UPDATE schedules SET enabled = FALSE" >/dev/null # waits for a scheduler that is at it. After that no job of it comes any more
    scheduling=no others=''
    left=1
    continue
  fi
  if ((planted < POISON && finished >= plant_at[planted])); then
    plant_a_poison_pill
  fi
  if ((kills < KILLS && finished >= kill_at[kills])); then
    kill_a_busy_one
  else
    sleep 0.5
  fi
  if ((SECONDS >= last_word + 15)); then
    last_word=$SECONDS
    say "$finished jobs are done, $left are waiting or running"
  fi
done

# ---------------------------------------------------------------- 3. was it right?

if [[ -n $SABOTAGE ]]; then
  say "sabotage: $SABOTAGE"
  sql "$SABOTAGE" >/dev/null || cannot_run "that SQL didn't work, so there is nothing to see"
fi

RUNS=0 # of the schedule
[[ $SCHEDULE == no ]] || RUNS=$(sql "SELECT count(*) FROM schedule_runs")
TOTAL=$((JOBS + POISON + RUNS))
problems=()
expect() { # <what it's about> <what it should be> <what it is>
  [[ $2 == "$3" ]] || problems+=("$1: expected $2, got $3")
}
expect "kills" "$KILLS" "$kills"
expect "jobs that aren't over" 0 "$left"
expect "jobs in the table" "$TOTAL" "$(sql "SELECT count(*) FROM jobs")"
expect "$HANDLER jobs that succeeded" "$((JOBS + RUNS))" "$(sql "SELECT count(*) FROM jobs WHERE type = '$HANDLER' AND status = 'succeeded'")"
expect "poison pills that are dead after 3 attempts" "$POISON" \
  "$(sql "SELECT count(*) FROM jobs WHERE type = 'poison' AND status = 'dead' AND attempts = 3")"
expect "dead jobs that aren't poison pills" 0 "$(sql "SELECT count(*) FROM jobs WHERE type <> 'poison' AND status = 'dead'")"
hit=$(sql "SELECT count(*) FROM job_attempts
           WHERE split_part(worker_id, ':', 1) IN (''$victims) AND (outcome IS NULL OR outcome = 'lease_expired')")
((hit > 0)) || problems+=("no kill hit a running job, so this run proves nothing")

# Whether two jobs of one key ever ran at the same time can't be seen in the end, when nothing is running. But each effect has the
# time at which its transaction began, and each job the time at which it was completed. In between somebody was working on it. A
# killed worker's attempts aren't in here. They ended with it, and the next job of the key had to wait for the lease. So an effect
# only counts if it's from the attempt that succeeded: effect_idempotent may have found the one that a killed worker had left.
if ((KEYS > 0)); then
  hit_with_key=$(sql "SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
                      WHERE split_part(a.worker_id, ':', 1) IN (''$victims) AND (a.outcome IS NULL OR a.outcome = 'lease_expired')
                        AND j.serialization_key IS NOT NULL")
  ((hit_with_key > 0)) || problems+=("no kill hit a job with a key, so this run proves nothing about keys")
  side_by_side=$(sql "SELECT count(*) FROM (
      SELECT began, max(ended) OVER (PARTITION BY key ORDER BY began ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_end
      FROM (SELECT j.serialization_key AS key, max(e.applied_at) AS began, j.finished_at AS ended
            FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.outcome = 'succeeded'
              JOIN $EFFECTS e ON e.job_id = j.id AND e.applied_at >= a.started_at
            WHERE j.serialization_key IS NOT NULL GROUP BY j.id) AS work) AS in_order
      WHERE began < last_end")
  expect "jobs that were begun while another one of their key was worked on" 0 "$side_by_side"
fi

# Every second from the first to the last has one row in schedule_runs and one job, so all these numbers are the same. Each kill has
# ended a scheduler. If one of them had left something half done, a second would be missing or there would be a job without one.
if [[ $SCHEDULE == yes ]]; then
  read -r seconds_covered with_a_job different_seconds jobs_of_it ahead < <(sql "
      SELECT extract(epoch FROM max(scheduled_for) - min(scheduled_for))::bigint + 1,
             count(DISTINCT job_id) FILTER (WHERE outcome = 'ENQUEUED'), count(DISTINCT scheduled_for),
             (SELECT count(*) FROM jobs WHERE payload ? 'scheduled'),
             (SELECT extract(epoch FROM next_run_at) FROM schedules)::bigint - extract(epoch FROM max(scheduled_for))::bigint
      FROM schedule_runs")
  expect "seconds from the first run of the schedule to the last" "$RUNS" "$seconds_covered"
  expect "seconds in which the schedule has run" "$RUNS" "$different_seconds"
  expect "runs of the schedule that have a job of their own" "$RUNS" "$with_a_job"
  expect "jobs of the schedule" "$RUNS" "$jobs_of_it"
  expect "seconds from the last run to the next one" 1 "$ahead"
  hit_scheduled=$(sql "SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
                       WHERE split_part(a.worker_id, ':', 1) IN (''$victims) AND (a.outcome IS NULL OR a.outcome = 'lease_expired')
                         AND j.payload ? 'scheduled'")
fi

# Two ways to fail: a row is a broken promise, and an error means that nobody looked.
if violations=$(docker exec -i "$POSTGRES" psql -U relay_owner -d taskrelay -XAt <scripts/verify.sql 2>&1); then
  verdict="$(grep -c '^-- name: ' scripts/verify.sql) queries, no violation"
  if [[ -n $violations ]]; then
    verdict="violations: $(cut -d'|' -f1 <<<"$violations" | sort | uniq -c | xargs)"
    problems+=("verify.sql: $verdict")
  fi
else
  verdict="could not run: $(head -n 1 <<<"$violations")"
  problems+=("verify.sql $verdict")
fi

read -r seconds rate < <(sql "SELECT round(extract(epoch FROM t)), round($TOTAL / extract(epoch FROM t))
                              FROM (SELECT max(finished_at) - min(started_at) AS t FROM jobs) AS whole_run")
version=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
[[ -z $(git status --porcelain 2>/dev/null) ]] || version+=" with local changes"

{
  echo
  echo "=============== TaskRelay chaos run ==============="
  echo "When, what:   $(date '+%F %T %Z'), commit $version, seed $SEED"
  echo "Machine:      $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo 2>/dev/null | head -n 1), $(docker info -f '{{.NCPU}} CPUs, {{.OperatingSystem}}, Docker {{.ServerVersion}}'), $(awk '/^MemTotal/ {printf "%.1f", $2 / 1048576}' /proc/meminfo) GiB of memory"
  echo "Set-up:       $WORKERS workers of $SLOTS threads, lease $LEASE s, $HANDLER jobs that go on for $WORK_MS ms after their INSERT"
  echo "Jobs:         $(sql "SELECT string_agg(n || ' ' || type || ' ' || status, ', ' ORDER BY n DESC)
                             FROM (SELECT type, status, count(*) AS n FROM jobs GROUP BY 1, 2) AS t"); enqueued $JOBS + $POISON$([[ $SCHEDULE == no ]] || echo " + $RUNS by the schedule")"
  echo "Kills:        $kills SIGKILLs hit $hit running jobs; $deaths more workers died by themselves, of which the poison pills explain up to $((3 * POISON))"
  [[ $hit == "$seen" ]] || echo "              (right after the kills it was $seen; if that's far off, something is wrong with this script)"
  ((KEYS == 0)) || echo "Keys:         every second job has one of $KEYS serialization keys. $hit_with_key of the jobs hit had one. $side_by_side jobs were begun while another one of their key was worked on"
  [[ $SCHEDULE == no ]] || echo "Schedule:     every second for $seconds_covered s, $jobs_of_it jobs for $different_seconds different seconds. Each kill ended a scheduler, and $hit_scheduled of the jobs hit were its own"
  echo "Attempts:     $(sql "SELECT string_agg(n || ' ' || outcome, ', ' ORDER BY n DESC)
                             FROM (SELECT coalesce(outcome, 'open') AS outcome, count(*) AS n FROM job_attempts GROUP BY 1) AS t")"
  echo "Effects:      $(sql "SELECT count(*) || ' for ' || count(DISTINCT job_id) || ' different jobs' FROM effects")"
  echo "Invariants:   $verdict"
  echo "Time:         $seconds s from the first claim to the last job, $rate jobs/s with workers dying"
  [[ -z $SABOTAGE ]] || echo "Sabotage:     $SABOTAGE"
  if ((${#problems[@]} == 0)); then
    echo "Result:       CLEAN"
  else
    echo "Result:       NOT CLEAN"
    printf '              - %s\n' "${problems[@]}"
  fi
  echo "==================================================="
} | tee "${CHAOS_SUMMARY:-/dev/null}"

if ((${#problems[@]} > 0)); then
  [[ -z $violations ]] || { echo; head -n 20 <<<"$violations"; }
  exit 1 # and on_exit keeps the database
fi
if [[ $KEEP == yes ]]; then
  exit 0
fi
FINISHED=yes
if [[ $DASHBOARD == yes ]]; then
  say "the dashboard stays at http://localhost:3000, with everything behind it. To delete all of it:"
  echo "                  docker compose -p $PROJECT --profile metrics down -v"
  exit 0
fi
say "deleting this run's own containers and database"
compose down -v >/dev/null 2>&1
