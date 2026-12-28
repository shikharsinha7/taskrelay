package io.github.shikharsinha7.taskrelay.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import io.github.shikharsinha7.taskrelay.metrics.QueueStats.QueueNumbers;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** One look at the whole database. What each number means is tested with its statement, in MetricsStatementTest. */
class QueueStatsTest {

    /** The pool gives the connection to a handler next, and its queries may be worth compiling. */
    @Test
    void theQueuesAreCountedWithoutCompilingAndTheConnectionIsAsItWas() throws SQLException {
        TestDatabase database = TestDatabase.createMigrated();
        try (TestQueue queue = TestQueue.create(database); Connection real = database.connect()) {
            queue.enqueue();
            List<String> jit = new ArrayList<>();
            Connection watched = Hooks.withoutClose(Hooks.before("metrics_queues", real, () -> jit.add(jit(real))));

            QueueStats stats = QueueStats.read(new PGSimpleDataSource() {
                @Override
                public Connection getConnection() {
                    return watched;
                }
            });

            assertThat(jit).containsExactly("off");
            assertThat(jit(real)).isEqualTo("on");
            assertThat(stats.queues()).extracting(QueueNumbers::queue, QueueNumbers::queued).containsExactly(tuple(queue.name(), 1L));
        }
    }

    private static String jit(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet row = statement.executeQuery("SHOW jit")) {
            row.next();
            return row.getString(1);
        }
    }
}
