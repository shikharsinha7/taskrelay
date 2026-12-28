package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Says every ten seconds that this worker is there, for dashboards. Nothing depends on it: leases decide who owns a job.
 *
 * <p>It has a thread and a connection of its own, and shares neither with the {@link Heartbeater}. Whatever happens to the table {@code workers}, no job
 * loses its lease because of it.
 */
final class Presence implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Presence.class);

    /** A third of the time after which a silent worker counts as gone. */
    private static final Duration INTERVAL = Duration.ofSeconds(10);

    private final QueueDatabase database;
    private final String workerId;
    private final List<String> queues;
    private final Loop loop;

    Presence(QueueDatabase database, String workerId, List<String> queues) {
        this.database = database;
        this.workerId = workerId;
        this.queues = queues;
        this.loop = Loop.start("presence", this::beat);
    }

    private Duration beat() throws SQLException {
        database.run((sql, connection) -> {
            sql.workerBeat(connection, workerId, queues);
            return null;
        });
        return INTERVAL;
    }

    /** Says that this worker takes no more jobs. One that is killed can't, and then it counts as alive for another half a minute. */
    @Override
    public void close() {
        loop.close();
        try {
            database.run((sql, connection) -> {
                sql.workerStop(connection, workerId);
                return null;
            });
        } catch (SQLException e) {
            log.info("could not say goodbye; worker {} will count as alive for half a minute more: {}", workerId, e.toString());
        }
    }
}
