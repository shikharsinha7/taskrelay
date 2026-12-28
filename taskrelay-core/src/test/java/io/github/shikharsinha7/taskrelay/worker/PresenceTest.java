package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A worker says that it's there. It's for dashboards, so whatever goes wrong with it, no job may notice. */
@Timeout(60)
class PresenceTest {

    private TestDatabase database;
    private HikariDataSource pool;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(5);
        pool = new HikariDataSource(config);
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    @Test
    void aWorkerSaysThatItIsThereAndWhenItStops() throws SQLException {
        String id;
        try (Worker worker = Worker.on(pool).queues(queue.name(), "default").handler("test", job -> { }).start()) {
            id = worker.id();
            await().untilAsserted(() -> assertThat(queue.rows("SELECT id FROM workers")).hasSize(1));
            Row row = queue.row("SELECT id, queues::text AS queues, stopped_at FROM workers");
            assertThat(row.text("id")).isEqualTo(id);
            assertThat(row.text("queues")).isEqualTo("{" + queue.name() + ",default}");
            assertThat(row.get("stopped_at")).isNull();
        }

        assertThat(queue.row("SELECT * FROM workers WHERE id = ?", id).get("stopped_at")).isNotNull();
    }

    /**
     * Somebody has locked the table for three leases, as a migration might. The worker's row has to wait, and its job doesn't. The pool has just the
     * connections that a worker needs.
     */
    @Test
    void aLockOnTheTableOfWorkersCostsNoJobItsLease() throws Exception {
        queue.setLeaseSeconds(1);
        long id = queue.enqueue();
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "LOCK TABLE workers IN ACCESS EXCLUSIVE MODE");
            Worker worker = Worker.on(pool).queues(queue.name()).slots(1).reapEvery(Duration.ofMillis(50))
                    .transactionalHandler("test", (job, transaction) -> {
                        TestQueue.execute(transaction, "SELECT 1");
                        Thread.sleep(3000);
                    }).start();
            queue.waitUntilSomebodyIsBlocked();

            await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
            assertThat(queue.job(id).number("attempts")).isEqualTo(1);

            Instant start = Instant.now();
            worker.close();
            assertThat(Duration.between(start, Instant.now())).as("it doesn't wait to say goodbye").isLessThan(Duration.ofSeconds(4));
            other.rollback();
        }
    }
}
