package io.github.shikharsinha7.taskrelay;

import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.sql.Statements.ExistingJob;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import javax.sql.DataSource;

/** Puts jobs into a queue, and dead ones back into it. One instance can be shared by all threads. */
public final class JobClient {

    /** Losing a race for a key once is rare. Five times in a row means something else. */
    private static final int MAX_TRIES = 5;

    private final DataSource dataSource;
    private final Statements statements = new Statements();

    public JobClient(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Enqueues in a transaction of its own. */
    public Enqueued enqueue(JobSpec spec) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true); // a pool may hand out connections that would wait for a commit
            return enqueue(connection, spec);
        }
    }

    /**
     * Enqueues on the caller's connection, in whatever transaction it is in: the job exists if and only if that
     * transaction commits. This is the reason to keep a queue in the database.
     *
     * <p>Two things to know when the spec has a dedupe key or an enqueue key. If another transaction has just used the
     * same key and hasn't committed, this call waits for it, so transactions that enqueue several keys should do it in
     * the same order everywhere, or two of them can deadlock (40P01). And under REPEATABLE READ or SERIALIZABLE, a key taken
     * after the caller's transaction began is an error with SQLSTATE 40001, and the caller has to retry its transaction.
     *
     * <p>After any exception from this method the caller's transaction can only be rolled back, as after any failed
     * statement in PostgreSQL. {@link EnqueueKeyReusedException} is different: no statement failed.
     *
     * @throws QueueNotFoundException    if there is no such queue
     * @throws EnqueueKeyReusedException if the enqueue key belongs to a job of another type or with another payload
     * @throws IllegalArgumentException  if the payload isn't valid JSON
     */
    public Enqueued enqueue(Connection connection, JobSpec spec) throws SQLException {
        for (int tries = 0; tries < MAX_TRIES; tries++) {
            Optional<Long> created = insert(connection, spec);
            if (created.isPresent()) {
                return new Enqueued(created.get(), false);
            }
            Optional<Long> existing = existingJob(connection, spec);
            if (existing.isPresent()) {
                return new Enqueued(existing.get(), true);
            }
            // The job in the way ended between the two statements and freed its dedupe key, so there is room now.
        }
        throw new IllegalStateException("the keys of this job were taken and freed " + MAX_TRIES + " times in a row");
    }

    private Optional<Long> insert(Connection connection, JobSpec spec) throws SQLException {
        try {
            return statements.enqueue(connection, spec);
        } catch (SQLException e) {
            String state = String.valueOf(e.getSQLState());
            // An unknown queue has no max_attempts to copy (23502), or no row for the foreign key to find (23503).
            if (state.equals("23502") || state.equals("23503")) {
                throw new QueueNotFoundException(spec.queue(), e);
            }
            // Not JSON at all, or JSON with an escaped NUL character, which PostgreSQL can't store in jsonb.
            if (state.equals("22P02") || state.equals("22P05")) {
                throw new IllegalArgumentException("payload is not JSON that PostgreSQL can store", e);
            }
            throw e;
        }
    }

    /** The enqueue key comes first: it says this very request was here before, whatever became of its job. */
    private Optional<Long> existingJob(Connection connection, JobSpec spec) throws SQLException {
        if (spec.enqueueKey() != null) {
            Optional<ExistingJob> job = statements.findByEnqueueKey(connection, spec);
            if (job.isPresent()) {
                if (!job.get().sameWork()) {
                    throw new EnqueueKeyReusedException(spec.enqueueKey(), job.get().id());
                }
                return Optional.of(job.get().id());
            }
        }
        return spec.dedupeKey() == null ? Optional.empty() : statements.findByDedupeKey(connection, spec);
    }

    /**
     * Gives a dead job another chance: it's ready at once, with as many attempts as it was enqueued with. Its history stays,
     * and the numbers of its attempts go on from there. Whatever killed it should be fixed first.
     *
     * @throws JobNotFoundException    if there is no such job
     * @throws JobNotDeadException     if it isn't dead, for example because somebody else has just replayed it
     * @throws DedupeKeyTakenException if a newer job with its dedupe key is waiting or running. The dead job stays as it is
     */
    public void replay(long jobId) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            for (int tries = 0; tries < MAX_TRIES; tries++) {
                if (tryToReplay(connection, jobId)) {
                    return;
                }
            }
        }
        throw new IllegalStateException("job " + jobId + " could not be replayed " + MAX_TRIES + " times in a row");
    }

    /** False if what was in the way is gone by the time it's looked for. Then it's worth another try. */
    private boolean tryToReplay(Connection connection, long jobId) throws SQLException {
        try {
            if (statements.replayDead(connection, jobId)) {
                return true;
            }
        } catch (SQLException e) {
            if (!"23505".equals(e.getSQLState())) {
                throw e;
            }
            Optional<Long> holder = statements.findDedupeKeyHolder(connection, jobId);
            if (holder.isPresent()) {
                throw new DedupeKeyTakenException(jobId, holder.get());
            }
            return false; // it has ended just now, and its key is free
        }
        String status = statements.findStatus(connection, jobId).orElseThrow(() -> new JobNotFoundException(jobId));
        if (!status.equals("dead")) {
            throw new JobNotDeadException(jobId, status);
        }
        return false; // it has died just now
    }
}
