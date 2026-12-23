package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the leases of the running jobs alive, and stops a handler whose lease is gone.
 *
 * <p>It has two threads. One sends the heartbeats. The other only looks at the clock, and gives a job up when no heartbeat
 * has got through for a whole lease. They are separate because the first one can be stuck: if the network goes silent, a
 * thread that waits for an answer can't notice that it has waited too long.
 *
 * <p>Neither is what makes the queue correct. The token does that, in every write. This saves work that would be thrown away.
 */
final class Heartbeater implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Heartbeater.class);

    /** How often both threads look at the list. The shortest lease is 1 s, with a heartbeat due after 333 ms. */
    private static final Duration TICK = Duration.ofMillis(100);

    private final QueueDatabase database;
    private final LongSupplier clock;
    private final Set<RunningJob> jobs = ConcurrentHashMap.newKeySet();
    private List<Loop> loops = List.of();

    /** @param clock System::nanoTime, except in tests */
    Heartbeater(QueueDatabase database, LongSupplier clock) {
        this.database = database;
        this.clock = clock;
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

    /** Renews every lease that is due. */
    Duration beat() {
        long now = clock.getAsLong();
        List<RunningJob> due = jobs.stream().filter(job -> job.isBeatDue(now)).toList();
        if (!due.isEmpty()) {
            due.forEach(job -> job.beatStarted(now));
            try {
                database.run((sql, connection) -> {
                    for (RunningJob job : due) {
                        renew(sql, connection, job);
                    }
                    return null;
                });
            } catch (SQLException e) {
                log.warn("no heartbeat for {}: {}", due, e.toString());
            }
        }
        return TICK;
    }

    private void renew(Statements sql, Connection connection, RunningJob job) throws SQLException {
        try {
            long sentAt = clock.getAsLong();
            if (sql.heartbeat(connection, job.claim())) {
                job.renewed(sentAt);
            } else if (jobs.contains(job)) { // if it isn't, it was completed while the heartbeat was on its way
                log.warn("{} was taken away from this worker", job);
                job.loseLease("the job was taken away from this worker");
            }
        } catch (SQLException e) {
            if (connection.isClosed()) {
                throw e;
            }
            // Most likely somebody has locked the row. The other jobs' heartbeats must not suffer from it.
            log.warn("no heartbeat for {}: {}", job, e.toString());
        }
    }

    /** Gives up the jobs whose lease may have run out. No database here, see above. */
    Duration watch() {
        for (RunningJob job : jobs) {
            if (job.isOverdue(clock.getAsLong())) {
                log.warn("no heartbeat for {} got through for {} s, giving it up", job, job.claim().lease().toSeconds());
                job.loseLease("no heartbeat got through for " + job.claim().lease().toSeconds() + " s");
            }
        }
        return TICK;
    }
}
