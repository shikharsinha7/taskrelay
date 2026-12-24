package io.github.shikharsinha7.taskrelay;

import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.sql.Statements.DeadJob;
import io.github.shikharsinha7.taskrelay.sql.Statements.ExistingJob;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Puts jobs into a queue, takes them out again, and brings dead ones back. One instance can be shared by all threads. To look at
 * jobs, there is {@link JobReader}.
 */
public final class JobClient {

    /** Losing a race for a key once is rare. Five times in a row means something else. */
    private static final int MAX_TRIES = 5;

    private static final String UNIQUE_VIOLATION = "23505";

    /** For {@link #replayDead}. */
    public static final int MAX_BULK = 1000;
    public static final Duration MAX_SPREAD = Duration.ofDays(1);

    private final QueueDatabase database;
    private final Statements statements = new Statements(); // for the caller's connection, where the caller sets the limits

    public JobClient(DataSource dataSource) {
        this(new QueueDatabase(dataSource));
    }

    /** For tests that need a database access of their own. */
    JobClient(QueueDatabase database) {
        this.database = database;
    }

    /**
     * Enqueues in a transaction of its own.
     *
     * @throws SQLException with SQLSTATE 57014 if it had to wait for more than five seconds, for example for another transaction
     *                      that has enqueued a job with the same key and doesn't commit. Then nothing was enqueued
     * @see #enqueue(Connection, JobSpec) for the other exceptions
     */
    public Enqueued enqueue(JobSpec spec) throws SQLException {
        return database.run((sql, connection) -> enqueue(sql, connection, spec));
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
     * @throws IllegalArgumentException  if the payload isn't valid JSON, or something in the spec can't be stored
     */
    public Enqueued enqueue(Connection connection, JobSpec spec) throws SQLException {
        return enqueue(statements, connection, spec);
    }

    private static Enqueued enqueue(Statements statements, Connection connection, JobSpec spec) throws SQLException {
        for (int tries = 0; tries < MAX_TRIES; tries++) {
            Optional<Long> created = insert(statements, connection, spec);
            if (created.isPresent()) {
                return new Enqueued(created.get(), false);
            }
            Optional<Long> existing = existingJob(statements, connection, spec);
            if (existing.isPresent()) {
                return new Enqueued(existing.get(), true);
            }
            // The job in the way ended between the two statements and freed its dedupe key, so there is room now.
        }
        throw new IllegalStateException("the keys of this job were taken and freed " + MAX_TRIES + " times in a row");
    }

    private static Optional<Long> insert(Statements statements, Connection connection, JobSpec spec) throws SQLException {
        try {
            return statements.enqueue(connection, spec);
        } catch (SQLException e) {
            String state = String.valueOf(e.getSQLState());
            // An unknown queue has no max_attempts to copy (23502), or no row for the foreign key to find (23503).
            if (state.equals("23502") || state.equals("23503")) {
                throw new QueueNotFoundException(spec.queue());
            }
            // Not JSON at all, or JSON with an escaped NUL character, which PostgreSQL can't store in jsonb.
            if (state.equals("22P02") || state.equals("22P05")) {
                throw new IllegalArgumentException("payload is not JSON that PostgreSQL can store", e);
            }
            // The rest of class 22 is bad data too: a number with too many digits, a time after the end of the calendar.
            if (state.startsWith("22")) {
                throw new IllegalArgumentException("PostgreSQL can't store this job: " + e.getMessage().lines().findFirst().orElse(state), e);
            }
            throw e;
        }
    }

    /** The enqueue key comes first: it says this very request was here before, whatever became of its job. */
    private static Optional<Long> existingJob(Statements statements, Connection connection, JobSpec spec)
            throws SQLException {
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
     * Ends a job that is waiting: ready, delayed, or between two attempts. It never runs again, and its dedupe key is free.
     *
     * @throws JobNotFoundException       if there is no such job
     * @throws JobNotCancellableException if it isn't waiting. A running job can't be cancelled, because its worker wouldn't know
     */
    public void cancel(long jobId) throws SQLException {
        database.run((sql, connection) -> {
            for (int tries = 0; tries < MAX_TRIES; tries++) {
                if (sql.cancel(connection, jobId)) {
                    return null;
                }
                String status = sql.findStatus(connection, jobId).orElseThrow(() -> new JobNotFoundException(jobId));
                if (!status.equals("queued")) {
                    throw new JobNotCancellableException(jobId, status);
                }
                // It was running a moment ago, and now it's waiting again.
            }
            throw new IllegalStateException("job " + jobId + " could not be cancelled " + MAX_TRIES + " times in a row");
        });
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
        database.run((sql, connection) -> {
            for (int tries = 0; tries < MAX_TRIES; tries++) {
                if (tryToReplay(sql, connection, jobId)) {
                    return null;
                }
            }
            throw new IllegalStateException("job " + jobId + " could not be replayed " + MAX_TRIES + " times in a row");
        });
    }

    /** False if what was in the way is gone by the time it's looked for. Then it's worth another try. */
    private static boolean tryToReplay(Statements sql, Connection connection, long jobId) throws SQLException {
        try {
            if (sql.replayDead(connection, jobId, Duration.ZERO)) {
                return true;
            }
        } catch (SQLException e) {
            if (!UNIQUE_VIOLATION.equals(e.getSQLState())) {
                throw e;
            }
            Optional<Long> holder = sql.findDedupeKeyHolder(connection, jobId);
            if (holder.isPresent()) {
                throw new DedupeKeyTakenException(jobId, holder.get());
            }
            return false; // it has ended just now, and its key is free
        }
        String status = sql.findStatus(connection, jobId).orElseThrow(() -> new JobNotFoundException(jobId));
        if (!status.equals("dead")) {
            throw new JobNotDeadException(jobId, status);
        }
        return false; // it has died just now
    }

    /**
     * Replays the dead jobs of a queue, oldest first, each as {@link #replay} would. They don't come back all at once, because
     * that could kill again whatever killed them: the first is ready now, and the others follow at equal distances.
     *
     * <p>A job whose dedupe key is taken stays dead. That can also be the doing of an older job of the same call.
     *
     * <p>Each job is a transaction of its own. In a single one, a producer that holds one of the keys in an open transaction would
     * block all of them, and could deadlock with this. So if this fails halfway, the jobs replayed so far stay replayed, and the
     * next call goes on with the rest.
     *
     * @param limit  how many to replay, 1 to {@link #MAX_BULK}
     * @param spread the last one is ready before this time is over, {@link #MAX_SPREAD} at most
     * @throws QueueNotFoundException if there is no such queue
     */
    public BulkReplay replayDead(String queue, int limit, Duration spread) throws SQLException {
        if (limit < 1 || limit > MAX_BULK) {
            throw new IllegalArgumentException("limit must be from 1 to " + MAX_BULK + ", not " + limit);
        }
        if (spread.isNegative() || spread.compareTo(MAX_SPREAD) > 0) {
            throw new IllegalArgumentException("the spread must be from 0 to " + MAX_SPREAD.toSeconds() + " seconds");
        }
        return database.run((sql, connection) -> {
            if (!sql.queueExists(connection, queue)) {
                throw new QueueNotFoundException(queue);
            }
            List<Long> jobs = new ArrayList<>();
            int skipped = 0;
            long afterId = 0;
            List<DeadJob> page;
            do {
                page = sql.findDead(connection, queue, afterId, limit);
                for (DeadJob job : page) {
                    if (jobs.size() == limit) {
                        break;
                    }
                    if (job.keyTaken()) {
                        skipped++;
                    } else {
                        jobs.add(job.id());
                    }
                    afterId = job.id();
                }
            } while (page.size() == limit && jobs.size() < limit); // those that were skipped must not hide the ones behind them

            int replayed = 0;
            for (int i = 0; i < jobs.size(); i++) {
                try {
                    if (sql.replayDead(connection, jobs.get(i), spread.multipliedBy(i).dividedBy(jobs.size()))) {
                        replayed++;
                    }
                } catch (SQLException e) {
                    if (!UNIQUE_VIOLATION.equals(e.getSQLState())) {
                        throw e;
                    }
                    skipped++; // the key was taken in the meantime
                }
            }
            return new BulkReplay(replayed, skipped);
        });
    }
}
