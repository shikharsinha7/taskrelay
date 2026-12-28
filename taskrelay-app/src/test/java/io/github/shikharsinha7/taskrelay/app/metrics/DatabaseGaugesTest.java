package io.github.shikharsinha7.taskrelay.app.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.background.Purge.Kept;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Numbers that only the database knows: right after a look, zero again when it's over, and gone when nobody can look. */
@Timeout(60)
class DatabaseGaugesTest {

    private static final Duration OFTEN = Duration.ofMillis(100);

    private final TestDatabase database = TestDatabase.createMigrated();
    private final JdbcClient jdbc = JdbcClient.create(database.dataSource());
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    void theyFollowTheDatabaseAndGoBackToZero() {
        jdbc.sql("INSERT INTO queues (name) VALUES ('mail')").update();
        jdbc.sql("INSERT INTO jobs (queue, type, run_at) SELECT 'mail', 't', now() - interval '100 seconds' FROM generate_series(1, 3)").update();
        jdbc.sql("""
                INSERT INTO jobs (queue, type, status, attempts, lease_token, worker_id, lease_until)
                VALUES ('mail', 't', 'running', 1, gen_random_uuid(), 'w', now() - interval '1 second')""").update();
        jdbc.sql("INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token, started_at)"
                + " SELECT id, 1, 'w', lease_token, now() - interval '200 seconds' FROM jobs WHERE status = 'running'").update();
        jdbc.sql("INSERT INTO workers (id, queues) VALUES ('w', '{mail}'), ('gone', '{mail}')").update();
        jdbc.sql("UPDATE workers SET last_heartbeat_at = now() - interval '31 seconds' WHERE id = 'gone'").update();
        jdbc.sql("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES ('s', 'x', 'mail', 't', now() - interval '1 hour')").update();
        try (DatabaseGauges _ = gauges(database.dataSource()::getConnection)) {
            await().untilAsserted(() -> assertThat(depth("mail", "queued")).isEqualTo(3));
            assertThat(depth("mail", "running")).isEqualTo(1);
            assertThat(depth("mail", "dead")).isZero();
            assertThat(depth("default", "queued")).isZero();
            assertThat(value("taskrelay.oldest.ready.age", "mail")).isBetween(100.0, 190.0);
            assertThat(value("taskrelay.oldest.running.age", "mail")).isBetween(200.0, 290.0);
            assertThat(value("taskrelay.expired.running.jobs", "mail")).isEqualTo(1);
            assertThat(value("taskrelay.queue.paused", "mail")).isZero();
            assertThat(registry.get("taskrelay.workers.alive").gauge().value()).isEqualTo(1);
            assertThat(registry.get("taskrelay.schedules.behind").gauge().value()).isEqualTo(1);
            assertThat(registry.get("taskrelay.table.size").tag("table", "jobs").gauge().value()).isPositive();
            assertThat(registry.get("taskrelay.purge.kept.jobs").tag("reason", "in_use").gauge().value()).isEqualTo(4);
            assertThat(registry.get("taskrelay.purge.kept.jobs").tag("reason", "refused").gauge().value()).isEqualTo(2);

            jdbc.sql("DELETE FROM jobs").update();
            jdbc.sql("UPDATE queues SET paused = TRUE WHERE name = 'mail'").update();
            await().untilAsserted(() -> assertThat(value("taskrelay.queue.paused", "mail")).isEqualTo(1));
            assertThat(depth("mail", "queued")).as("no job, and so no row in the table that would say zero").isZero();
            assertThat(value("taskrelay.oldest.ready.age", "mail")).isZero();
            assertThat(value("taskrelay.oldest.running.age", "mail")).isZero();

            jdbc.sql("DELETE FROM schedules").update();
            jdbc.sql("DELETE FROM queues WHERE name = 'mail'").update();
            await().untilAsserted(() -> assertThat(registry.find("taskrelay.queue.depth").tag("queue", "mail").gauges()).as("the queue is gone").isEmpty());
        }
    }

    /** The last numbers may be wrong by now, and a flat line looks as if all were well. */
    @Test
    void withoutADatabaseThereAreNoNumbers() {
        jdbc.sql("INSERT INTO jobs (queue, type) VALUES ('default', 't')").update();
        boolean[] down = new boolean[1];
        try (DatabaseGauges _ = gauges(() -> {
            if (down[0]) {
                throw new SQLException("planted: the database is not there");
            }
            return database.connect();
        })) {
            await().untilAsserted(() -> assertThat(depth("default", "queued")).isEqualTo(1));

            down[0] = true;
            await().untilAsserted(() -> assertThat(depth("default", "queued")).isNaN());
            assertThat(value("taskrelay.oldest.ready.age", "default")).isNaN();
            assertThat(registry.get("taskrelay.workers.alive").gauge().value()).isNaN();
            assertThat(registry.get("taskrelay.table.size").tag("table", "jobs").gauge().value()).isNaN();

            down[0] = false;
            await().untilAsserted(() -> assertThat(depth("default", "queued")).isEqualTo(1));
        }
    }

    /** It neither answers nor fails. A look can hang like that for a quarter of a minute before the driver gives up. */
    @Test
    void ifALookHangsTheOldNumbersDoNotStay() {
        CountDownLatch hang = new CountDownLatch(1);
        boolean[] silent = new boolean[1];
        try (DatabaseGauges _ = gauges(() -> {
            if (silent[0]) {
                try {
                    hang.await();
                } catch (InterruptedException e) {
                    throw new SQLException(e);
                }
            }
            return database.connect();
        })) {
            await().untilAsserted(() -> assertThat(depth("default", "queued")).isZero());

            silent[0] = true;

            await().untilAsserted(() -> assertThat(depth("default", "queued")).isNaN());
            hang.countDown();
        }
    }

    @Test
    void ofTooManyQueuesTheLastOnesAreCountedTogether() {
        jdbc.sql("INSERT INTO queues (name) SELECT 'q' || lpad(n::text, 3, '0') FROM generate_series(1, 120) AS n").update();
        jdbc.sql("INSERT INTO jobs (queue, type, run_at) SELECT name, 't', now() - interval '100 seconds' FROM queues").update();
        try (DatabaseGauges _ = gauges(database.dataSource()::getConnection)) {
            await().untilAsserted(() -> assertThat(depth("other", "queued")).isEqualTo(21));

            assertThat(registry.find("taskrelay.oldest.ready.age").gauges()).hasSize(QueueMetrics.MOST_QUEUES + 1);
            assertThat(depth("q099", "queued")).isEqualTo(1);
            assertThat(registry.find("taskrelay.queue.depth").tag("queue", "q100").gauges()).isEmpty();
            assertThat(value("taskrelay.oldest.ready.age", "other")).as("the oldest of them").isBetween(100.0, 190.0);
        }
    }

    // ---- helpers

    private DatabaseGauges gauges(Connections connections) {
        return new DatabaseGauges(registry, new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return connections.get();
            }
        }, OFTEN, () -> new Kept(4, 2, "x"));
    }

    private double depth(String queue, String status) {
        Gauge gauge = registry.find("taskrelay.queue.depth").tag("queue", queue).tag("status", status).gauge();
        return gauge == null ? -1 : gauge.value();
    }

    private double value(String name, String queue) {
        return registry.get(name).tag("queue", queue).gauge().value();
    }

    private interface Connections {
        Connection get() throws SQLException;
    }
}
