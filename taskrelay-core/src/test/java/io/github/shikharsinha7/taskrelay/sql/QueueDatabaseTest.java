package io.github.shikharsinha7.taskrelay.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.support.Cable;
import io.github.shikharsinha7.taskrelay.support.SqlStates;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

@Timeout(60)
class QueueDatabaseTest {

    private static final Duration ONE_SECOND = Duration.ofSeconds(1);

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    /** A pool that hands out connections with autocommit off would otherwise take every heartbeat back. */
    @Test
    void everyStatementIsCommittedWhateverThePoolsSettings() throws SQLException {
        queue.enqueue();
        DataSource autocommitOff = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = database.connect();
                connection.setAutoCommit(false);
                return connection;
            }
        };

        assertThat(claim(new QueueDatabase(autocommitOff))).isEqualTo(1);

        assertThat(queue.row("SELECT status FROM jobs WHERE queue = ?", queue.name()).text("status")).isEqualTo("running");
    }

    /**
     * Something holds up the whole table, as a migration might. The claim is cancelled in PostgreSQL. If the worker only
     * stopped listening, the claim would go through later and take a job for nobody.
     */
    @Test
    void aStatementThatTakesTooLongIsCancelledAndTakesNoJobLater() throws Exception {
        long id = queue.enqueue();
        try (Connection migration = queue.connect()) {
            migration.setAutoCommit(false);
            TestQueue.execute(migration, "LOCK TABLE jobs");

            SqlStates.assertRefused("57014", () -> claim(new QueueDatabase(database.dataSource(), new Statements(), ONE_SECOND)));

            migration.rollback();
        }
        Thread.sleep(300);
        assertThat(queue.status(id)).isEqualTo("queued");
    }

    @Test
    void ifTheNetworkIsSilentItStopsWaitingForAnAnswer() throws Exception {
        try (Cable cable = Cable.to(database); Connection far = cable.database().connect();
                ScheduledExecutorService later = Executors.newSingleThreadScheduledExecutor()) {
            QueueDatabase queueDatabase = new QueueDatabase(database.dataSource(far), new Statements(), ONE_SECOND);
            cable.cut();
            later.schedule(cable::mend, 8, TimeUnit.SECONDS); // so that this test can fail instead of hanging
            long start = System.nanoTime();

            assertThatExceptionOfType(SQLException.class).isThrownBy(() -> claim(queueDatabase));

            assertThat(Duration.ofNanos(System.nanoTime() - start)).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(6));
            assertThat(far.isClosed()).as("a connection that may still deliver an old answer is of no use").isTrue();
        }
    }

    /** The next one to get this connection may be a handler, and its SQL may take as long as it likes. */
    @Test
    void theConnectionGoesBackToThePoolWithoutALimit() throws SQLException {
        try (Connection pooled = new StaysOpen(database.connect()).asConnection()) {
            pooled.setNetworkTimeout(Runnable::run, 77_000);
            int during = new QueueDatabase(database.dataSource(pooled))
                    .run((sql, connection) -> connection.getNetworkTimeout());

            assertThat(during).isEqualTo(10_000);
            assertThat(pooled.getNetworkTimeout()).isEqualTo(77_000);
        }
    }

    private int claim(QueueDatabase queueDatabase) throws SQLException {
        List<?> jobs = queueDatabase.run((sql, connection) -> sql.claimBatch(connection, queue.name(), "worker-1", 1));
        return jobs.size();
    }

    /** As in a pool: close() doesn't close. */
    private record StaysOpen(Connection real) {

        Connection asConnection() {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (proxy, method, arguments) -> method.getName().equals("close") ? null : method.invoke(real, arguments));
        }
    }
}
