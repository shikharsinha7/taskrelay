package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The statements behind the dashboard: depth, waiting time and who is alive. */
class MetricsStatementTest {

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

    // ---- metrics_queues: one row for each queue

    /** Without a row, a gauge would keep the last number it was told. */
    @Test
    void aQueueWithNothingInItHasARowOfZeros() throws SQLException {
        assertThat(numbers()).isEqualTo("queued 0, running 0, dead 0, expired 0");
        assertThat(age("oldest_ready_seconds")).isZero();
        assertThat(age("oldest_running_seconds")).isZero();
    }

    @Test
    void waitingRunningAndDeadJobsAreCountedButNotFinishedOnes() throws SQLException {
        for (int i = 0; i < 6; i++) {
            queue.enqueue();
        }
        queue.enqueue(Map.of("serialization_key", "a"));
        queue.enqueue(Map.of("serialization_key", "b", "delay_seconds", 60));
        var claims = queue.claim("w", 4);
        queue.complete(claims.get(0));
        queue.fail(claims.get(1), "x", true);
        queue.expireLease(claims.get(2).id());

        // six plain and two keyed: one succeeded, one dead, two running, and four waiting, two of them with a key and one of those delayed
        assertThat(numbers()).isEqualTo("queued 4, running 2, dead 1, expired 1");
    }

    /** The oldest one may have a low priority, and a delayed one of a higher priority may come first in the index. */
    @Test
    void theJobThatHasBeenReadyForTheLongestTimeSetsTheAgeWhateverItsPriorityAndKind() throws SQLException {
        queue.enqueue(Map.of("run_at", Instant.now().plusSeconds(3600), "priority", 9));
        assertThat(age("oldest_ready_seconds")).as("nothing is ready yet").isZero();

        queue.enqueue(Map.of("run_at", Instant.now().minusSeconds(100), "priority", 5));
        queue.enqueue(Map.of("run_at", Instant.now().minusSeconds(200), "priority", -3, "serialization_key", "a"));
        assertThat(age("oldest_ready_seconds")).isBetween(200.0, 290.0);

        queue.enqueue(Map.of("run_at", Instant.now().minusSeconds(300), "priority", -10));
        queue.enqueue(Map.of("run_at", Instant.now().minusSeconds(250), "priority", -10));
        assertThat(age("oldest_ready_seconds")).isBetween(300.0, 390.0);
    }

    /** Somebody has decided that these jobs wait. That's not a reason to wake anybody. */
    @Test
    void theJobsOfAPausedQueueAreNotReadyButTheyCount() throws SQLException {
        queue.enqueue(Map.of("run_at", Instant.now().minusSeconds(100)));
        assertThat(row().get("paused")).isEqualTo(false);

        queue.execute("UPDATE queues SET paused = TRUE WHERE name = ?", queue.name());

        assertThat(row().get("paused")).isEqualTo(true);
        assertThat(age("oldest_ready_seconds")).isZero();
        assertThat(row().number("queued")).isEqualTo(1);
    }

    /** It can't be claimed right now, but nobody has decided that it waits. */
    @Test
    void aJobWhoseKeyIsBusyIsReady() throws SQLException {
        queue.enqueue(Map.of("serialization_key", "a"));
        assertThat(queue.claimKeyed("w")).isPresent();
        queue.enqueue(Map.of("serialization_key", "a", "run_at", Instant.now().minusSeconds(100)));

        assertThat(queue.claimKeyed("w")).isEmpty();
        assertThat(age("oldest_ready_seconds")).isBetween(100.0, 190.0);
    }

    /** Counted from the claim of this attempt, and not from the first one. */
    @Test
    void theJobThatHasBeenRunningForTheLongestTimeSetsTheOtherAge() throws SQLException {
        long retried = queue.enqueue(Map.of("max_attempts", 5));
        queue.fail(queue.claimOne("w"), "x", false);
        queue.execute("UPDATE job_attempts SET started_at = now() - interval '1 hour' WHERE job_id = ?", retried);
        queue.makeReady(retried);
        queue.claimOne("w");
        queue.enqueue();
        queue.claimOne("w");
        queue.execute("UPDATE job_attempts SET started_at = now() - interval '100 seconds' WHERE job_id = ? AND attempt_no = 2", retried);

        assertThat(age("oldest_running_seconds")).isBetween(100.0, 190.0);
    }

    /** In pages and not in milliseconds, as in ClaimCostTest. Reading the whole table would be a thousand of them. */
    @Test
    void finishedJobsCostNothing() throws SQLException {
        queue.enqueue(Map.of("priority", 3));
        queue.enqueue(Map.of("serialization_key", "a"));
        queue.execute("INSERT INTO jobs (queue, type, status, finished_at) SELECT ?, 'x', 'succeeded', now() FROM generate_series(1, 50000)", queue.name());
        queue.execute("VACUUM ANALYZE jobs");
        String explained = BrokenSql.changing("metrics_queues", "WITH RECURSIVE levels", "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) WITH RECURSIVE levels");
        String plan = SqlFile.parse(explained).get("metrics_queues").on(queue.connect()).first(row -> row.getString(1)).orElseThrow();
        Matcher pages = Pattern.compile("\"Shared (?:Hit|Read) Blocks\": (\\d+)").matcher(plan);

        assertThat(pages.results().limit(2).mapToInt(page -> Integer.parseInt(page.group(1))).sum()).isBetween(1, 150);
    }

    /**
     * PostgreSQL thinks that this statement is expensive, because nobody has ever analyzed the tiny table of queues. Then it compiles the plan, and that takes twenty
     * times as long as running it.
     */
    @Test
    void itIsNotCompiledToMachineCodeEveryTime() throws SQLException {
        SqlFile explained = SqlFile.parse(BrokenSql.changing("metrics_queues", "WITH RECURSIVE levels", "EXPLAIN (FORMAT JSON) WITH RECURSIVE levels"));
        try (TestQueue alone = TestQueue.create(TestDatabase.createMigrated()); Connection connection = alone.connect()) {
            alone.execute("INSERT INTO jobs (queue, type) SELECT ?, 'x' FROM generate_series(1, 20000)", alone.name());
            alone.execute("ANALYZE jobs");
            assertThat(explained.get("metrics_queues").on(connection).first(row -> row.getString(1)).orElseThrow()).as("the reason for without_jit").contains("\"JIT\"");
            connection.setAutoCommit(false);
            queue.sql(connection, "without_jit").update();

            assertThat(explained.get("metrics_queues").on(connection).first(row -> row.getString(1)).orElseThrow()).doesNotContain("\"JIT\"");

            connection.rollback();
            assertThat(jit(connection)).as("for everybody else").isEqualTo("on");
        }
    }

    // ---- the others

    @Test
    void aScheduleIsBehindWhenItHasBeenDueForLongerThanTheGrace() throws SQLException {
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at, enabled) SELECT 's' || s, 'x', ?, 't',"
                + " now() - s * interval '1 second', s <> 99 FROM unnest(ARRAY[-60, 20, 40, 50, 99]) AS s", queue.name());

        assertThat(queue.sql("metrics_schedules_behind").set("grace_seconds", 30).first(row -> row.getInt("behind"))).contains(2);
    }

    @Test
    void theOldestTransactionIsAnybodysInThisDatabaseAndOurOwnHasNoAge() throws SQLException {
        try (Connection elsewhere = TestDatabase.createEmpty().connect(); Connection other = queue.connect(); Connection ours = queue.connect()) {
            elsewhere.setAutoCommit(false);
            TestQueue.execute(elsewhere, "SELECT 1");
            ours.setAutoCommit(false);
            TestQueue.execute(ours, "SELECT 1");
            queue.sleep(1);
            assertThat(queue.sql(ours, "metrics_oldest_transaction").first(row -> row.getDouble("seconds"))).contains(0.0);

            other.setAutoCommit(false);
            TestQueue.execute(other, "SELECT 1");
            queue.sleep(1);
            assertThat(queue.sql("metrics_oldest_transaction").first(row -> row.getDouble("seconds")).orElseThrow()).as("ours").isBetween(2.0, 10.0);
            ours.rollback();
            assertThat(queue.sql("metrics_oldest_transaction").first(row -> row.getDouble("seconds")).orElseThrow()).as("the other's, and not the one in the other"
                    + " database").isBetween(1.0, 1.9);
        }
    }

    @Test
    void theThreeTablesThatGrowSayHowLargeTheyAre() throws SQLException {
        List<Row> tables = queue.sql("metrics_tables").list(Row::of);

        assertThat(tables).extracting(table -> table.text("name")).containsExactly("job_attempts", "jobs", "schedule_runs");
        assertThat(tables).allSatisfy(table -> {
            assertThat(table.number("bytes")).isPositive();
            assertThat(table.number("dead_rows")).isNotNegative();
        });
    }

    @Test
    void aWorkerIsAliveWhileItBeatsAndHasNotStopped() throws SQLException {
        beat("host:1:abc", "default,mail");
        beat("host:2:def", "default");
        assertThat(alive()).isEqualTo(2);
        assertThat(queuesOf("host:1:abc")).isEqualTo("default mail");

        queue.sql("worker_stop").set("worker_id", "host:1:abc").update();
        assertThat(alive()).as("one said goodbye").isEqualTo(1);

        queue.execute("UPDATE workers SET last_heartbeat_at = now() - interval '5 minutes' WHERE id = 'host:2:def'");
        assertThat(alive()).as("the other went silent").isZero();

        beat("host:1:abc", "default");
        beat("host:2:def", "default");
        assertThat(alive()).as("both came back").isEqualTo(2);
        assertThat(queuesOf("host:1:abc")).as("with the queues it has now").isEqualTo("default");
    }

    private Row row() throws SQLException {
        return queue.sql("metrics_queues").list(Row::of).stream().filter(row -> row.text("queue").equals(queue.name())).findFirst().orElseThrow();
    }

    private String numbers() throws SQLException {
        Row row = row();
        return "queued " + row.number("queued") + ", running " + row.number("running") + ", dead " + row.number("dead") + ", expired " + row.number("expired");
    }

    private double age(String column) throws SQLException {
        return ((Number) row().get(column)).doubleValue();
    }

    private String queuesOf(String worker) throws SQLException {
        return queue.row("SELECT array_to_string(queues, ' ') AS q FROM workers WHERE id = ?", worker).text("q");
    }

    private static String jit(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet row = statement.executeQuery("SHOW jit")) {
            row.next();
            return row.getString(1);
        }
    }

    private void beat(String worker, String queues) throws SQLException {
        queue.sql("worker_beat").set("worker_id", worker).set("queues", queues.split(",")).update();
    }

    private long alive() throws SQLException {
        return queue.sql("metrics_workers_alive").set("stale_seconds", 30).first(row -> row.getLong("alive")).orElseThrow();
    }
}
