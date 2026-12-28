package io.github.shikharsinha7.taskrelay.sql;

import io.github.shikharsinha7.taskrelay.Job;
import io.github.shikharsinha7.taskrelay.Job.Attempt;
import io.github.shikharsinha7.taskrelay.JobQueue;
import io.github.shikharsinha7.taskrelay.JobReader.Filter;
import io.github.shikharsinha7.taskrelay.JobReader.JobWithAttempts;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.QueueSettings;
import io.github.shikharsinha7.taskrelay.metrics.QueueStats.QueueNumbers;
import io.github.shikharsinha7.taskrelay.metrics.QueueStats.TableNumbers;
import io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy;
import io.github.shikharsinha7.taskrelay.schedule.Schedule;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleRun;
import io.github.shikharsinha7.taskrelay.worker.ClaimedJob;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * statements.sql as Java methods, one per statement: the parameters and the result of each, and nothing else. What to do
 * with an answer is the caller's business. Every method runs on the connection it is given, in its transaction.
 */
public final class Statements {

    private final SqlFile sql;
    private final Duration limit; // zero: none
    private final Map<Integer, SqlStatement> claimsBySize = new ConcurrentHashMap<>();

    public Statements() {
        this(SqlFile.load("statements.sql"));
    }

    /** For tests that run the queue on SQL that was broken on purpose. */
    public Statements(SqlFile sql) {
        this(sql, Duration.ZERO);
    }

    private Statements(SqlFile sql, Duration limit) {
        this.sql = sql;
        this.limit = limit;
    }

    /** The same statements, but PostgreSQL is asked to cancel one that takes longer than this (SQLSTATE 57014). */
    Statements withLimit(Duration limit) {
        return new Statements(sql, limit);
    }

    private Query query(String statement, Connection connection) {
        return sql.get(statement).on(connection).limit(limit);
    }

    /** The new job's id, or empty if a job with one of its keys exists already. */
    public Optional<Long> enqueue(Connection connection, JobSpec spec) throws SQLException {
        return query("enqueue", connection)
                .set("queue", spec.queue())
                .set("type", spec.type())
                .set("payload", spec.payload())
                .set("priority", spec.priority())
                .set("run_at", spec.runAt())
                .set("delay_seconds", seconds(spec.delay()))
                .set("max_attempts", spec.maxAttempts())
                .set("dedupe_key", spec.dedupeKey())
                .set("enqueue_key", spec.enqueueKey())
                .set("serialization_key", spec.serializationKey())
                .first(row -> row.getLong("id"));
    }

    /** The job this enqueue key belongs to, in any status, and whether it is the same work as the spec's. */
    public Optional<ExistingJob> findByEnqueueKey(Connection connection, JobSpec spec) throws SQLException {
        return query("find_by_enqueue_key", connection)
                .set("queue", spec.queue())
                .set("enqueue_key", spec.enqueueKey())
                .set("type", spec.type())
                .set("payload", spec.payload())
                .first(row -> new ExistingJob(row.getLong("id"), row.getBoolean("same_work")));
    }

    /** The waiting or running job that holds this dedupe key. */
    public Optional<Long> findByDedupeKey(Connection connection, JobSpec spec) throws SQLException {
        return query("find_by_dedupe_key", connection)
                .set("queue", spec.queue())
                .set("dedupe_key", spec.dedupeKey())
                .first(row -> row.getLong("id"));
    }

    public record ExistingJob(long id, boolean sameWork) {
    }

    /** Up to {@code batch} ready jobs without a serialization key, now this worker's, in the order they were due. */
    public List<ClaimedJob> claimBatch(Connection connection, String queue, String workerId, int batch)
            throws SQLException {
        SqlStatement claim = claimsBySize.computeIfAbsent(batch, size -> sql.get("claim_batch").with("batch", size));
        long sentAt = System.nanoTime();
        return claim.on(connection).limit(limit)
                .set("queue", queue)
                .set("worker_id", workerId)
                .list(row -> claimedJob(queue, sentAt, row));
    }

    /**
     * One ready job whose serialization key has nothing running, now this worker's. Fails with SQLSTATE 23505 if
     * another worker claims a job of the same key at the same moment: try again.
     */
    public Optional<ClaimedJob> claimKeyed(Connection connection, String queue, String workerId) throws SQLException {
        long sentAt = System.nanoTime();
        return query("claim_keyed", connection)
                .set("queue", queue)
                .set("worker_id", workerId)
                .first(row -> claimedJob(queue, sentAt, row));
    }

    private static ClaimedJob claimedJob(String queue, long sentAt, ResultSet row) throws SQLException {
        return new ClaimedJob(row.getLong("id"), queue, row.getString("type"), row.getString("payload"),
                row.getInt("attempts"), row.getInt("max_attempts"), row.getObject("lease_token", UUID.class),
                Duration.ofSeconds(row.getLong("lease_seconds")), sentAt, duration(row, "waited_seconds"));
    }

    /**
     * Extends the job's lease by its full length from now. False means it isn't ours any more. Fails at once with SQLSTATE
     * 55P03 if somebody has the job's row locked: that says nothing about the lease, so try again.
     */
    public boolean heartbeat(Connection connection, ClaimedJob job) throws SQLException {
        return owned("heartbeat", connection, job).set("lease_seconds", job.lease().toSeconds())
                .first(row -> true).isPresent();
    }

    /** Ends the job as succeeded. False means it isn't this worker's any more: then nothing of its result may be kept. */
    public boolean complete(Connection connection, ClaimedJob job) throws SQLException {
        return owned("complete", connection, job).first(row -> true).isPresent();
    }

    /**
     * Ends this attempt as failed. The job goes back to the queue with a backoff, or is dead if this was its last attempt or
     * {@code forceDead} is set. Returns its new status, or empty if it isn't this worker's any more.
     */
    public Optional<String> fail(Connection connection, ClaimedJob job, String error, boolean forceDead)
            throws SQLException {
        return owned("fail", connection, job).set("error", error).set("force_dead", forceDead)
                .first(row -> row.getString("status"));
    }

    /** Closes this worker's attempt. Belongs in the transaction of the statement that ended the job. */
    public void completeAttempt(Connection connection, ClaimedJob job, String outcome, String error) throws SQLException {
        owned("complete_attempt", connection, job).set("outcome", outcome).set("error", error).update();
    }

    /**
     * Writes into this worker's attempt, which is still open, what is wrong with it. If the attempt ends, that is replaced. If the reaper has to end
     * it, this is what the job's last error says. Fails at once with SQLSTATE 55P03 if somebody has the attempt's row locked.
     */
    public void noteAttempt(Connection connection, ClaimedJob job, String error) throws SQLException {
        owned("note_attempt", connection, job).set("error", error).update();
    }

    /** Changes "lease_expired" to "fenced" in the history of this worker's attempt, if the reaper has closed it. */
    public boolean markFenced(Connection connection, ClaimedJob job, String error) throws SQLException {
        return owned("mark_fenced", connection, job).set("error", error).update() == 1;
    }

    /**
     * Puts the job back without using up the attempt. Nobody claims it before the delay is over; without a delay it keeps its
     * place in the queue. False means it isn't this worker's any more.
     */
    public boolean releaseLease(Connection connection, ClaimedJob job, Duration delay) throws SQLException {
        return owned("release_lease", connection, job).set("delay_seconds", delay.toSeconds())
                .first(row -> true).isPresent();
    }

    /** Takes back up to {@code limit} jobs whose lease has run out, whoever had them, the longest expired first. */
    public List<ReapedJob> reap(Connection connection, int limit) throws SQLException {
        return query("reap", connection).set("limit", limit)
                .list(row -> new ReapedJob(row.getLong("id"), row.getString("queue"), row.getString("type"), row.getString("status")));
    }

    /** @param status "queued" or "dead" */
    public record ReapedJob(long id, String queue, String type, String status) {
    }

    /**
     * Up to {@code limit} jobs that succeeded or were cancelled longer ago than this, the oldest first.
     *
     * @param after the last one of the batch before, or null to begin with the oldest
     */
    public List<FinishedJob> findFinished(Connection connection, Duration keep, FinishedJob after, int limit) throws SQLException {
        return query("find_finished", connection).set("keep_seconds", keep.toSeconds())
                .set("after", after == null ? null : after.finishedAt()).set("after_id", after == null ? 0 : after.id()).set("limit", limit)
                .list(row -> new FinishedJob(row.getLong("id"), instant(row, "finished_at")));
    }

    public record FinishedJob(long id, Instant finishedAt) {
    }

    /** Deletes these jobs, except those that another table needs, and those that somebody has locked. Fails if one of them can't be deleted. */
    public PurgedBatch purgeFinished(Connection connection, List<FinishedJob> jobs, Duration keep) throws SQLException {
        return query("purge_finished", connection).set("ids", jobs.stream().map(FinishedJob::id).toArray(Long[]::new))
                .set("keep_seconds", keep.toSeconds())
                .first(row -> new PurgedBatch(row.getInt("deleted"), row.getInt("in_use"), row.getString("used_by"))).orElseThrow();
    }

    /** @param usedBy the tables that refer to those that are in use, or null */
    public record PurgedBatch(int deleted, int inUse, String usedBy) {
    }

    /**
     * Deletes up to {@code limit} runs of schedules that were due longer ago than this, but none that could be due again, and none of the newest of each
     * schedule. Returns how many.
     */
    public int purgeRuns(Connection connection, Duration keep, int newest, int limit) throws SQLException {
        return query("purge_runs", connection).set("keep_seconds", keep.toSeconds()).set("newest", newest).set("limit", limit).update();
    }

    /** Deletes the rows of workers that haven't been heard of for longer than this. Returns how many. */
    public int purgeWorkers(Connection connection, Duration keep) throws SQLException {
        return query("purge_workers", connection).set("keep_seconds", keep.toSeconds()).update();
    }

    /** For statements that count something for each queue. Holds until the end of the transaction, so there has to be one. */
    public void withoutJit(Connection connection) throws SQLException {
        query("without_jit", connection).update();
    }

    /** Every queue with its numbers, by name. */
    public List<QueueNumbers> queueNumbers(Connection connection) throws SQLException {
        return query("metrics_queues", connection).list(row -> new QueueNumbers(row.getString("queue"), row.getBoolean("paused"), row.getLong("queued"),
                row.getLong("running"), row.getLong("dead"), duration(row, "oldest_ready_seconds"), row.getLong("expired"),
                duration(row, "oldest_running_seconds")));
    }

    /** Workers that have been heard of within this time and haven't stopped. */
    public int workersAlive(Connection connection, Duration silentAfter) throws SQLException {
        return query("metrics_workers_alive", connection).set("stale_seconds", silentAfter.toSeconds()).first(row -> row.getInt("alive")).orElseThrow();
    }

    /** Schedules that have been due for longer than this. */
    public int schedulesBehind(Connection connection, Duration grace) throws SQLException {
        return query("metrics_schedules_behind", connection).set("grace_seconds", grace.toSeconds()).first(row -> row.getInt("behind")).orElseThrow();
    }

    /** How long the oldest open transaction of anybody else in this database has been open. Zero if there is none. */
    public Duration oldestTransaction(Connection connection) throws SQLException {
        return query("metrics_oldest_transaction", connection).first(row -> duration(row, "seconds")).orElseThrow();
    }

    public List<TableNumbers> tableNumbers(Connection connection) throws SQLException {
        return query("metrics_tables", connection).list(row -> new TableNumbers(row.getString("name"), row.getLong("bytes"), row.getLong("dead_rows")));
    }

    /** Says that this worker is there. */
    public void workerBeat(Connection connection, String workerId, List<String> queues) throws SQLException {
        query("worker_beat", connection).set("worker_id", workerId).set("queues", queues.toArray(String[]::new)).update();
    }

    /** Says that this worker takes no more jobs. */
    public void workerStop(Connection connection, String workerId) throws SQLException {
        query("worker_stop", connection).set("worker_id", workerId).update();
    }

    /** Ends a job that is waiting. False if there is no waiting job with this id. */
    public boolean cancel(Connection connection, long jobId) throws SQLException {
        return query("cancel", connection).set("id", jobId).first(row -> true).isPresent();
    }

    /**
     * Puts a dead job back into the queue with a new budget of attempts. False if there is no dead job with this id. Fails with
     * SQLSTATE 23505 if another job has its dedupe key.
     */
    public boolean replayDead(Connection connection, long jobId, Duration delay) throws SQLException {
        return query("replay_dead", connection).set("id", jobId).set("delay_seconds", seconds(delay))
                .first(row -> true).isPresent();
    }

    /** Up to {@code limit} dead jobs of a queue whose id is greater than this, oldest first. */
    public List<DeadJob> findDead(Connection connection, String queue, long afterId, int limit) throws SQLException {
        return query("find_dead", connection).set("queue", queue).set("after_id", afterId).set("limit", limit)
                .list(row -> new DeadJob(row.getLong("id"), row.getBoolean("key_taken")));
    }

    /** @param keyTaken whether a waiting or running job has its dedupe key, so that it can't be replayed now */
    public record DeadJob(long id, boolean keyTaken) {
    }

    public boolean queueExists(Connection connection, String queue) throws SQLException {
        return query("find_queue", connection).set("queue", queue).first(row -> true).isPresent();
    }

    /** By name. With a name only that queue, if it's there; with null all of them. */
    public List<JobQueue> listQueues(Connection connection, String queue) throws SQLException {
        return query("list_queues", connection).set("queue", queue).list(row -> new JobQueue(row.getString("name"),
                row.getInt("max_attempts"), Duration.ofSeconds(row.getLong("lease_seconds")), row.getBoolean("paused"),
                instant(row, "created_at"), row.getLong("queued"), row.getLong("running"), row.getLong("dead")));
    }

    /** With the default settings. False if there is a queue with this name already. */
    public boolean createQueue(Connection connection, String queue) throws SQLException {
        return query("create_queue", connection).set("queue", queue).first(row -> true).isPresent();
    }

    /** Changes the settings that aren't null. False if there is no such queue. */
    public boolean changeQueue(Connection connection, String queue, QueueSettings settings) throws SQLException {
        return query("change_queue", connection).set("queue", queue).set("max_attempts", settings.maxAttempts())
                .set("lease_seconds", settings.lease() == null ? null : settings.lease().toSeconds())
                .set("paused", settings.paused()).first(row -> true).isPresent();
    }

    /**
     * The enabled schedule that has been due for the longest time, except for these and for those that somebody else has locked. Its row
     * stays locked until the transaction ends.
     */
    public Optional<DueSchedule> scheduleDue(Connection connection, Collection<Long> stepOver) throws SQLException {
        return query("schedule_due", connection).set("step_over", stepOver.toArray(Long[]::new)).first(row -> new DueSchedule(
                row.getLong("id"), row.getString("name"), row.getString("cron_expr"), row.getString("timezone"), row.getString("queue"),
                row.getString("job_type"), row.getString("payload"), MissedRunPolicy.valueOf(row.getString("missed_run_policy")),
                row.getInt("catch_up_limit"), row.getInt("grace_seconds"), instant(row, "next_run_at"), instant(row, "db_now")));
    }

    /** @param now the database's time. The JVM's doesn't count */
    public record DueSchedule(long id, String name, String cronExpr, String timezone, String queue, String jobType, String payload,
            MissedRunPolicy policy, int catchUpLimit, int graceSeconds, Instant nextRunAt, Instant now) {
    }

    /** Writes down that a due time runs. False if that has been done before: then it has its job, and must not get another one. */
    public boolean recordRun(Connection connection, long scheduleId, Instant dueTime) throws SQLException {
        return record(connection, scheduleId, dueTime, "ENQUEUED", null, null);
    }

    /** Writes down that these due times, and all between them, don't run. {@code count} may be null: too many to count. */
    public boolean recordSkipped(Connection connection, long scheduleId, Instant first, Instant last, Long count) throws SQLException {
        return record(connection, scheduleId, first, "SKIPPED_MISSED", last, count);
    }

    private boolean record(Connection connection, long scheduleId, Instant dueTime, String outcome, Instant skippedTo, Long count)
            throws SQLException {
        return query("schedule_run_record", connection).set("schedule_id", scheduleId).set("scheduled_for", dueTime)
                .set("outcome", outcome).set("skipped_to", skippedTo).set("skipped_count", count).first(row -> true).isPresent();
    }

    /** Says which job a due time has. Belongs in the transaction that has recorded the one and enqueued the other. */
    public void linkRun(Connection connection, long scheduleId, Instant dueTime, long jobId) throws SQLException {
        query("schedule_run_link", connection).set("schedule_id", scheduleId).set("scheduled_for", dueTime).set("job_id", jobId).update();
    }

    /** The job of a due time that is recorded. Empty if it isn't recorded, or if its job is gone. */
    public Optional<Long> findScheduledJob(Connection connection, long scheduleId, Instant dueTime) throws SQLException {
        return query("find_scheduled_job", connection).set("schedule_id", scheduleId).set("scheduled_for", dueTime)
                .list(row -> row.getObject("job_id", Long.class)).stream().filter(Objects::nonNull).findFirst();
    }

    public void advanceSchedule(Connection connection, long scheduleId, Instant nextRunAt) throws SQLException {
        query("schedule_advance", connection).set("id", scheduleId).set("next_run_at", nextRunAt).update();
    }

    /** The database's time at this moment, and not when the transaction began. */
    public Instant clock(Connection connection) throws SQLException {
        return query("clock", connection).first(row -> instant(row, "now")).orElseThrow();
    }

    /** By name. With an id only that schedule, if it's there; with null all of them. */
    public List<Schedule> listSchedules(Connection connection, Long id) throws SQLException {
        return query("list_schedules", connection).set("id", id).list(Statements::schedule);
    }

    /** The schedule, and nobody else can change it until the transaction ends. Waits for whoever is at it. */
    public Optional<Schedule> lockSchedule(Connection connection, long id) throws SQLException {
        return query("lock_schedule", connection).set("id", id).first(Statements::schedule);
    }

    private static Schedule schedule(ResultSet row) throws SQLException {
        return new Schedule(row.getLong("id"), row.getString("name"), row.getString("cron_expr"), row.getString("timezone"),
                row.getString("queue"), row.getString("job_type"), row.getString("payload"),
                MissedRunPolicy.valueOf(row.getString("missed_run_policy")), row.getInt("catch_up_limit"), row.getInt("grace_seconds"),
                row.getBoolean("enabled"), instant(row, "next_run_at"), instant(row, "created_at"), null);
    }

    /** The new schedule's id. Fails with SQLSTATE 23505 if the name is taken, and with 23503 if there is no such queue. */
    public long createSchedule(Connection connection, Schedule schedule, Instant nextRunAt) throws SQLException {
        return settings("create_schedule", connection, schedule, nextRunAt).first(row -> row.getLong("id")).orElseThrow();
    }

    /** Fails like {@link #createSchedule}. */
    public void changeSchedule(Connection connection, Schedule schedule, Instant nextRunAt) throws SQLException {
        settings("change_schedule", connection, schedule, nextRunAt).set("id", schedule.id()).update();
    }

    private Query settings(String statement, Connection connection, Schedule schedule, Instant nextRunAt) {
        return query(statement, connection).set("name", schedule.name()).set("cron_expr", schedule.cronExpr())
                .set("timezone", schedule.timezone()).set("queue", schedule.queue()).set("job_type", schedule.jobType())
                .set("payload", schedule.payload()).set("missed_run_policy", schedule.missedRunPolicy().name())
                .set("catch_up_limit", schedule.catchUpLimit()).set("grace_seconds", schedule.graceSeconds())
                .set("enabled", schedule.enabled()).set("next_run_at", nextRunAt);
    }

    /** The newest due times, the newest first. */
    public List<ScheduleRun> listScheduleRuns(Connection connection, long scheduleId, int limit) throws SQLException {
        return query("list_schedule_runs", connection).set("id", scheduleId).set("limit", limit).list(row -> new ScheduleRun(
                instant(row, "scheduled_for"), row.getString("outcome"), row.getObject("job_id", Long.class), instant(row, "skipped_to"),
                row.getObject("skipped_count", Long.class)));
    }

    /** Deletes up to {@code limit} of them, the oldest first. Returns how many. */
    public int deleteScheduleRuns(Connection connection, long scheduleId, int limit) throws SQLException {
        return query("delete_schedule_runs", connection).set("id", scheduleId).set("limit", limit).update();
    }

    public void deleteSchedule(Connection connection, long scheduleId) throws SQLException {
        query("delete_schedule", connection).set("id", scheduleId).update();
    }

    /** The job and its attempts, first to last, from the same moment. Empty if there is no such job. */
    public Optional<JobWithAttempts> findJob(Connection connection, long jobId) throws SQLException {
        record Line(Job job, Attempt attempt) {
        }
        List<Line> lines = query("find_job", connection).set("id", jobId).list(row -> new Line(job(row), attempt(row)));
        return lines.isEmpty() ? Optional.empty() : Optional.of(new JobWithAttempts(lines.getFirst().job(),
                lines.stream().map(Line::attempt).filter(Objects::nonNull).toList()));
    }

    /** One page of jobs, oldest first, without their payloads. */
    public List<Job> listJobs(Connection connection, Filter filter) throws SQLException {
        return query("list_jobs", connection).set("queue", filter.queue()).set("status", filter.status())
                .set("type", filter.type()).set("after_id", filter.afterId()).set("limit", filter.limit())
                .list(Statements::job);
    }

    private static Job job(ResultSet row) throws SQLException {
        return new Job(row.getLong("id"), row.getString("queue"), row.getString("type"), row.getString("status"),
                row.getInt("priority"), instant(row, "run_at"), row.getInt("attempts"), row.getInt("max_attempts"),
                row.getString("dedupe_key"), row.getString("enqueue_key"), row.getString("serialization_key"),
                row.getString("worker_id"), instant(row, "lease_until"), row.getString("last_error"),
                instant(row, "created_at"), instant(row, "started_at"), instant(row, "finished_at"), row.getString("payload"));
    }

    /** Null for a job that nobody has claimed yet. */
    private static Attempt attempt(ResultSet row) throws SQLException {
        int number = row.getInt("attempt_no");
        return row.wasNull() ? null : new Attempt(number, row.getString("attempt_worker_id"),
                instant(row, "attempt_started_at"), instant(row, "attempt_finished_at"), row.getString("attempt_outcome"),
                row.getString("attempt_error"));
    }

    private static Instant instant(ResultSet row, String column) throws SQLException {
        OffsetDateTime time = row.getObject(column, OffsetDateTime.class);
        return time == null ? null : time.toInstant();
    }

    private static Duration duration(ResultSet row, String seconds) throws SQLException {
        return Duration.ofNanos(Math.round(row.getDouble(seconds) * 1e9));
    }

    private static double seconds(Duration duration) {
        return duration.toSeconds() + duration.toNanosPart() / 1e9;
    }

    /** Empty if there is no such job. */
    public Optional<String> findStatus(Connection connection, long jobId) throws SQLException {
        return query("find_status", connection).set("id", jobId).first(row -> row.getString("status"));
    }

    /** The waiting or running job that has this dead job's dedupe key. */
    public Optional<Long> findDedupeKeyHolder(Connection connection, long jobId) throws SQLException {
        return query("find_dedupe_key_holder", connection).set("id", jobId).first(row -> row.getLong("id"));
    }

    /** Every statement after the claim starts like this: the job, and the token that proves whose it is. */
    private Query owned(String statement, Connection connection, ClaimedJob job) {
        return query(statement, connection).set("id", job.id()).set("lease_token", job.leaseToken());
    }
}
