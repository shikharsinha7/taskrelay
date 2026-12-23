package io.github.shikharsinha7.taskrelay.sql;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;

/**
 * The database as the worker's own threads use it: a connection for a moment, the queue's statements, and a limit on how
 * long both may take. A handler's own SQL is never limited here. How long that takes is the handler's business.
 *
 * <p>There are two limits because there are two ways to wait too long. If PostgreSQL is slow, or blocked by a lock, it is
 * asked to cancel the statement, so that a claim nobody waits for any more doesn't take jobs after all. If the network is
 * silent, no request gets through, so the driver also stops waiting by itself, 10 to 15 s after it asked. Without
 * the second limit one lost answer could stop the only thread that claims, or the only one that sends heartbeats, for good.
 */
public final class QueueDatabase {

    public static final Duration DEFAULT_LIMIT = Duration.ofSeconds(5);

    private final DataSource dataSource;
    private final Statements statements;
    private final int patienceMillis;

    public QueueDatabase(DataSource dataSource) {
        this(dataSource, new Statements(), DEFAULT_LIMIT);
    }

    /** @param limit for one statement, in whole seconds */
    public QueueDatabase(DataSource dataSource, Statements statements, Duration limit) {
        this.dataSource = dataSource;
        this.statements = statements.withLimit(limit);
        this.patienceMillis = Math.toIntExact(limit.multipliedBy(2).toMillis());
    }

    /** Runs the work on a connection from the pool. Each statement is a transaction of its own. */
    public <T> T run(Work<T> work) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true); // a pool may hand out connections that would wait for a commit
            return limited(connection, work);
        }
    }

    /** Runs the work in one transaction and commits it. Anything thrown rolls it back. */
    public <T> T inTransaction(Work<T> work) throws SQLException {
        try (Connection connection = begin()) {
            try {
                return limited(connection, (sql, same) -> {
                    T result = work.run(sql, same);
                    same.commit();
                    return result;
                });
            } catch (Throwable e) {
                rollback(connection, e);
                throw e;
            }
        }
    }

    /** A new transaction without limits, for a handler. The caller ends it and closes the connection. */
    public Connection begin() throws SQLException {
        Connection connection = dataSource.getConnection();
        try {
            connection.setAutoCommit(false);
            return connection;
        } catch (Throwable e) {
            connection.close();
            throw e;
        }
    }

    /** If this fails as well, the connection is broken, and PostgreSQL rolls back when it notices. */
    public static void rollback(Connection connection, Throwable reason) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            reason.addSuppressed(e);
        }
    }

    /**
     * Runs the queue's statements on a connection the caller already has, within the limits.
     *
     * <p>Not every pool resets the network timeout, so it is put back here. The next user may be a handler.
     */
    public <T> T limited(Connection connection, Work<T> work) throws SQLException {
        int before = connection.getNetworkTimeout();
        connection.setNetworkTimeout(Runnable::run, patienceMillis);
        try {
            return work.run(statements, connection);
        } finally {
            if (!connection.isClosed()) {
                connection.setNetworkTimeout(Runnable::run, before);
            }
        }
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Statements sql, Connection connection) throws SQLException;
    }
}
