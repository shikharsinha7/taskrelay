package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.PermanentFailure;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents.Outcome;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents.Write;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs one claimed job on a slot's thread: its handler, and then the record of how it ended.
 *
 * <p>The record is a statement with the job's token. If it finds nothing, the job isn't this worker's any more, and the
 * result is thrown away. The runner never decides by the clock or by what the heartbeater said: a worker that is late, but
 * whose job nobody has taken, still finishes it.
 *
 * <p>It never holds two connections at once. If it did, all the slots together could use up the pool and wait for each other.
 */
final class JobRunner {

    private static final Logger log = LoggerFactory.getLogger(JobRunner.class);

    /** Long enough for a rolling deploy to bring a worker that knows the type, or for somebody to see the log. */
    private static final Duration UNKNOWN_TYPE_DELAY = Duration.ofSeconds(30);

    private final QueueDatabase database;
    private final Heartbeater heartbeater;
    private final Map<String, JobHandler> plain;
    private final Map<String, TransactionalJobHandler> transactional;
    private final Map<String, Duration> maxRuntimes;
    private final QueueEvents events;

    private boolean stopping; // guarded by this

    /** @param maxRuntimes by type of job. A type that isn't in here has no limit */
    JobRunner(QueueDatabase database, Heartbeater heartbeater, Map<String, JobHandler> plain,
            Map<String, TransactionalJobHandler> transactional, Map<String, Duration> maxRuntimes, QueueEvents events) {
        this.database = database;
        this.heartbeater = heartbeater;
        this.plain = Map.copyOf(plain);
        this.transactional = Map.copyOf(transactional);
        this.maxRuntimes = Map.copyOf(maxRuntimes);
        this.events = events;
    }

    void run(ClaimedJob claim) {
        if (!plain.containsKey(claim.type()) && !transactional.containsKey(claim.type())) {
            log.warn("no handler for {}; giving it back for {} s", claim, UNKNOWN_TYPE_DELAY.toSeconds());
            events.unknownType(claim.queue(), claim.type());
            giveBack(claim, UNKNOWN_TYPE_DELAY, Duration.ZERO);
            return;
        }
        RunningJob job = new RunningJob(claim, maxRuntimes.get(claim.type()), heartbeater.clock());
        if (!mayStart(job)) {
            log.info("{} was claimed just before this worker had to stop; giving it back", job);
            giveBack(claim, Duration.ZERO, Duration.ZERO);
            return;
        }
        try {
            boolean completed = plain.containsKey(claim.type())
                    ? runPlain(plain.get(claim.type()), job)
                    : runTransactional(transactional.get(claim.type()), job);
            if (completed) {
                events.attemptEnded(claim.queue(), claim.type(), Outcome.SUCCEEDED, job.ran());
                log.debug("{} succeeded", job);
            } else {
                events.fenced(Write.COMPLETE);
                log.warn("{} was not this worker's any more when it was done; its result is thrown away", job);
                noteThatWeCameBack(job);
            }
        } catch (Throwable e) { // whatever a handler throws, an Error too, is a failure of its job and not of this worker
            handlerEnded(job); // again, for a handler that never began, because there was no connection for it
            if (job.wasStopped() && !(e instanceof PermanentFailure)) {
                log.info("{} was stopped because this worker is closing; giving it back ({})", job, e.toString());
                giveBack(claim, Duration.ZERO, job.ran());
            } else {
                failed(job, e);
            }
        }
        if (job.wasStuck()) {
            log.warn("the handler of {} has ended after all, and its slot is free again", job);
        }
    }

    /**
     * For a worker that is closing: interrupts the handlers and starts no more. A handler that ends with an exception now
     * hasn't failed. Its job goes back to the queue with its attempt. One that returns has done its work after all, and one
     * that ignores the interrupt goes on: its work may still happen, so its job must not run anywhere else yet.
     */
    synchronized void stopHandlers() {
        stopping = true;
        heartbeater.stopHandlers();
    }

    /** In one step with the above, so that no handler can start unseen while the others are being interrupted. */
    private synchronized boolean mayStart(RunningJob job) {
        if (!stopping) {
            heartbeater.add(job);
        }
        return !stopping;
    }

    private boolean runPlain(JobHandler handler, RunningJob job) throws Exception {
        job.handlerStarts(null);
        try {
            handler.handle(job);
        } finally {
            handlerEnded(job);
        }
        return database.inTransaction((sql, connection) -> complete(sql, connection, job));
    }

    /**
     * The heart of the exactly-once effect. The handler's SQL and the completion are one transaction. If the completion
     * finds that the job isn't ours any more, the rollback takes the handler's work back too.
     *
     * <p>The completion comes last. Once it has run, this transaction holds the lock on the job's row, and the reaper steps
     * over locked rows. So nobody can take the job between the completion and the commit.
     */
    private boolean runTransactional(TransactionalJobHandler handler, RunningJob job) throws Exception {
        try (Connection transaction = database.begin()) {
            try {
                job.handlerStarts(transaction);
                try {
                    handler.handle(job, HandlerTransaction.of(transaction));
                } finally {
                    handlerEnded(job); // before the connection goes back to the pool, so that nobody closes it any more
                }
                return database.limited(transaction, (sql, connection) -> {
                    boolean stillOurs = complete(sql, connection, job);
                    if (stillOurs) {
                        connection.commit();
                    } else {
                        connection.rollback();
                    }
                    return stillOurs;
                });
            } catch (Throwable e) {
                QueueDatabase.rollback(transaction, e);
                throw e;
            }
        }
    }

    /**
     * From here on nobody interrupts this thread, and no heartbeat goes out for the job. Both have to be over before the
     * job is completed. With a leftover interrupt the thread gets an error if it has to wait for a connection, and a heartbeat
     * that finds the job completed would report it as lost.
     */
    private void handlerEnded(RunningJob job) {
        heartbeater.remove(job);
        job.handlerEnded();
    }

    /** The job and its attempt, or neither. */
    private static boolean complete(Statements sql, Connection connection, RunningJob job) throws SQLException {
        if (!sql.complete(connection, job.claim())) {
            return false;
        }
        sql.completeAttempt(connection, job.claim(), "succeeded", null);
        return true;
    }

    /**
     * The backoff is a time in the database, "not before", and not a wait in this worker.
     *
     * <p>The failure may also be that of the commit. Then it's open whether the job was completed. This write settles it: a
     * completed job isn't running any more and has no token, so nothing matches, and a job that was not completed is retried.
     */
    private void failed(RunningJob job, Throwable reason) {
        String error = describe(job, reason);
        Optional<String> status;
        try {
            status = database.inTransaction((sql, connection) -> {
                Optional<String> newStatus = sql.fail(connection, job.claim(), error, reason instanceof PermanentFailure);
                if (newStatus.isPresent()) {
                    sql.completeAttempt(connection, job.claim(), "failed", error);
                }
                return newStatus;
            });
        } catch (SQLException e) {
            reason.addSuppressed(e);
            log.warn("{} failed, and so did writing that down; it stays here until its lease ends", job, reason);
            return;
        }
        if (status.isEmpty()) {
            events.fenced(Write.FAIL);
            log.warn("{} failed, but it was not this worker's any more, or it had been completed already", job, reason);
            noteThatWeCameBack(job);
            return;
        }
        events.attemptEnded(job.claim().queue(), job.type(), Outcome.FAILED, job.ran());
        if (status.get().equals("dead")) {
            events.died(job.claim().queue(), job.type());
            log.error("{} failed and is dead", job, reason);
        } else {
            log.warn("{} failed and will be tried again", job, reason);
        }
    }

    /**
     * For {@code last_error} and the history; the log has the stack trace. PostgreSQL can't store the character NUL.
     *
     * <p>The lease is mentioned only if the handler was interrupted or told because of it. Its deadline may also have passed since then, as
     * nobody renews it any more, and that would have nothing to do with the failure. The same goes for the limit.
     */
    private static String describe(RunningJob job, Throwable reason) {
        String interrupted = job.failsBecause();
        String error = interrupted == null ? reason.toString() : interrupted + "; the handler ended with " + reason;
        return error.replace('\0', '?');
    }

    /** The reaper has closed the attempt as if this worker had died. It hasn't, it was only slow, and the history says so. */
    private void noteThatWeCameBack(RunningJob job) {
        String error = (job.isOverLimit() ? job.failsBecause() + ", and " : "") + "came back after losing its lease";
        noteThatWeCameBack(job.claim(), error);
    }

    private void noteThatWeCameBack(ClaimedJob job, String error) {
        try {
            database.run((sql, connection) -> sql.markFenced(connection, job, error));
        } catch (SQLException e) {
            log.warn("could not note in the history of {} that its worker came back: {}", job, e.toString());
        }
    }

    /**
     * Not a failure, so it costs no attempt: the worker is closing, or it is an old one that has met a job which only the new
     * ones know. If the job isn't ours any more, this changes nothing, like any other write.
     *
     * @param ran how long the handler was at it
     */
    private void giveBack(ClaimedJob claim, Duration delay, Duration ran) {
        try {
            if (database.run((sql, connection) -> sql.releaseLease(connection, claim, delay))) {
                events.attemptEnded(claim.queue(), claim.type(), Outcome.RELEASED, ran);
            } else {
                events.fenced(Write.RELEASE);
                log.warn("{} was not this worker's any more when it was to be given back", claim);
                noteThatWeCameBack(claim, "came back after losing its lease");
            }
        } catch (SQLException e) {
            log.warn("could not give {} back; it stays here until its lease ends: {}", claim, e.toString());
        }
    }
}
