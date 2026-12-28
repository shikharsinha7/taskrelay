package io.github.shikharsinha7.taskrelay.metrics;

import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;

/**
 * What the database says about the whole queue at one moment. It's the same whoever asks, so one process is enough, and whoever adds up the
 * answers of several gets a wrong number.
 *
 * @param queues           every queue there is, by name
 * @param workersAlive     workers that take jobs. One that was killed counts for up to {@link #SILENT_AFTER}, because it can't say that it has stopped
 * @param schedulesBehind  switched on, and due for more than half a minute. No scheduler is running, or something is wrong with the schedule
 * @param oldestTransaction how long the oldest open transaction in this database has been open. As long as it is, vacuum can't clean up
 */
public record QueueStats(List<QueueNumbers> queues, int workersAlive, int schedulesBehind, Duration oldestTransaction, List<TableNumbers> tables) {

    public static final Duration SILENT_AFTER = Duration.ofSeconds(30);

    /**
     * @param queued        waiting: ready, delayed, or between two attempts
     * @param oldestReady   how long the job that has been ready for the longest time has been waiting. Zero if none is ready. Jobs of a paused queue
     *                      aren't ready: somebody has decided that they wait. A job whose serialization key is busy is ready. Nobody has decided that,
     *                      it's late
     * @param expired       running, but the lease is over. The reaper looks every few seconds, so it should be zero again soon
     * @param oldestRunning how long the job that has been running for the longest time has been, counted from its claim. Zero if none is running
     */
    public record QueueNumbers(String queue, boolean paused, long queued, long running, long dead, Duration oldestReady, long expired,
            Duration oldestRunning) {
    }

    /** @param deadRows an estimate of PostgreSQL's: old versions of rows that vacuum hasn't cleaned up yet */
    public record TableNumbers(String table, long bytes, long deadRows) {
    }

    /** Needs one connection of the pool for some milliseconds. */
    public static QueueStats read(DataSource dataSource) throws SQLException {
        return new QueueDatabase(dataSource).inTransaction(QueueStats::read);
    }

    private static QueueStats read(Statements sql, Connection connection) throws SQLException {
        sql.withoutJit(connection);
        return new QueueStats(sql.queueNumbers(connection), sql.workersAlive(connection, SILENT_AFTER), sql.schedulesBehind(connection, SILENT_AFTER),
                sql.oldestTransaction(connection), sql.tableNumbers(connection));
    }
}
