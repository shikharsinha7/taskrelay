package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the leases of the running jobs alive, and stops a handler whose lease is gone or whose time is up.
 *
 * <p>It has two threads. One sends the heartbeats. The other only looks at the clock. It gives a job up when no heartbeat
 * has got through for a whole lease, and it interrupts a handler that has run for longer than it may. They are separate because the first one
 * can be stuck: if the network goes silent, a thread that waits for an answer can't notice that it has waited too long.
 *
 * <p>Neither is what makes the queue correct. The token does that, in every write. This saves work that would be thrown away.
 */
final class Heartbeater implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Heartbeater.class);

    /** How often both threads look at the list. The shortest lease is 1 s, with a heartbeat due after 333 ms. */
    private static final Duration TICK = Duration.ofMillis(100);

    private final QueueDatabase database;
    private final LongSupplier clock;
    private final QueueEvents events;
    private final Set<RunningJob> jobs = ConcurrentHashMap.newKeySet();
    private List<Loop> loops = List.of();

    /** @param clock System::nanoTime, except in tests */
    Heartbeater(QueueDatabase database, LongSupplier clock, QueueEvents events) {
        this.database = database;
        this.clock = clock;
        this.events = events;
    }

    /** For the jobs, so that they and the heartbeater never disagree about the time. */
    LongSupplier clock() {
        return clock;
    }

    void start() {
        loops = List.of(Loop.start("heartbeater", this::beat), Loop.start("lease-watch", this::watch));
    }

    @Override
    public void close() {
        loops.forEach(Loop::close);
    }

    void add(RunningJob job) {
        jobs.add(job);
    }

    /** Before the job is completed: the completion ends the lease, and a heartbeat would take that for a lost one. */
    void remove(RunningJob job) {
        jobs.remove(job);
    }

    /** Interrupts all handlers that are running now, because the worker is closing. Their leases are renewed until they end. */
    void stopHandlers() {
        jobs.forEach(RunningJob::stop);
    }

    /** How many handlers were interrupted at least five seconds ago and are still running. Each of them has a slot that nobody can take back. */
    int stuckHandlers() {
        return (int) jobs.stream().filter(RunningJob::isStuck).count();
    }

    /** Renews every lease that is due. */
    Duration beat() {
        long now = clock.getAsLong();
        List<RunningJob> due = jobs.stream().filter(job -> job.isBeatDue(now)).toList();
        if (!due.isEmpty()) {
            due.forEach(job -> job.beatStarted(now));
            Deque<RunningJob> left = new ArrayDeque<>(due);
            try {
                database.run((sql, connection) -> {
                    while (!left.isEmpty()) {
                        renew(sql, connection, left.element());
                        left.remove();
                    }
                    return null;
                });
            } catch (SQLException e) {
                left.forEach(job -> events.heartbeatFailed());
                log.warn("no heartbeat for {}: {}", due, e.toString());
            }
        }
        return TICK;
    }

    private void renew(Statements sql, Connection connection, RunningJob job) throws SQLException {
        try {
            if (job.isOverLimit()) {
                // Its lease is left to end. Then the reaper takes the job back, and without this it would write that the worker had died.
                sql.noteAttempt(connection, job.claim(), job.failsBecause() + " and didn't end when it was interrupted");
                job.overLimitIsNoted();
                return;
            }
            long sentAt = clock.getAsLong();
            if (sql.heartbeat(connection, job.claim())) {
                job.renewed(sentAt);
            } else if (jobs.contains(job)) { // if it isn't, it was completed while the heartbeat was on its way
                events.fenced(QueueEvents.Write.HEARTBEAT);
                log.warn("{} was taken away from this worker", job);
                job.loseLease("the job was taken away from this worker");
            }
        } catch (SQLException e) {
            if (connection.isClosed()) {
                throw e;
            }
            if (!jobs.contains(job)) {
                return; // its handler has ended in the meantime, and whoever writes down the result has the row locked
            }
            // Most likely somebody has locked the row. The other jobs' heartbeats must not suffer from it.
            events.heartbeatFailed();
            log.warn("no heartbeat for {}: {}", job, e.toString());
        }
    }

    /**
     * Gives up the jobs whose lease may have run out, and tells the handlers to stop that are over their limit. Then it looks after those
     * that were told to stop and haven't. No database here, see above.
     */
    Duration watch() {
        for (RunningJob job : jobs) {
            if (job.giveUpIfOverdue()) {
                log.warn("gave up {}: {}", job, job.lostBecause());
            }
            job.stopIfOverLimit().ifPresent(place -> {
                events.overLimit(job.claim().queue(), job.type());
                log.warn("interrupted {}: {}", job, job.failsBecause(), place);
            });
            try {
                if (job.disconnectIfItGoesOn()) {
                    log.warn("{} goes on after its interrupt; its database connection was closed, in case it's waiting for an answer", job);
                }
            } catch (SQLException e) {
                log.warn("could not close the database connection of {}", job, e);
            }
            job.noticeIfStuck().ifPresent(place -> log.error("{} doesn't stop. Java can't end a thread, so its slot is lost until the handler ends"
                    + " by itself or this process does. Slots lost this way: {}", job, stuckHandlers(), place));
        }
        return TICK;
    }
}
