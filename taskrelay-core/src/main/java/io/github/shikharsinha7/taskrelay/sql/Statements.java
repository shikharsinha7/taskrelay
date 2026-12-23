package io.github.shikharsinha7.taskrelay.sql;

import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.worker.ClaimedJob;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * statements.sql as Java methods, one per statement: the parameters and the result of each, and nothing else. What to do
 * with an answer is the caller's business. Every method runs on the connection it is given, in its transaction.
 */
public final class Statements {

    private final SqlFile sql;
    private final Duration limit; // zero: none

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
                .set("delay_seconds", spec.delay().toMillis() / 1000.0)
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
        long sentAt = System.nanoTime();
        return query("claim_batch", connection)
                .set("queue", queue)
                .set("worker_id", workerId)
                .set("batch", batch)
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
                Duration.ofSeconds(row.getLong("lease_seconds")), sentAt);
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
                .list(row -> new ReapedJob(row.getLong("id"), row.getString("status")));
    }

    /** @param status "queued" or "dead" */
    public record ReapedJob(long id, String status) {
    }

    /** Puts a dead job back into the queue with a new budget of attempts. False if there is no dead job with this id. */
    public boolean replayDead(Connection connection, long jobId) throws SQLException {
        return query("replay_dead", connection).set("id", jobId).first(row -> true).isPresent();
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
