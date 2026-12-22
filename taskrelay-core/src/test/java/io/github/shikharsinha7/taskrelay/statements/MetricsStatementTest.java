package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    @Test
    void depthCountsWaitingRunningAndDeadJobsButNotFinishedOnes() throws SQLException {
        for (int i = 0; i < 6; i++) {
            queue.enqueue();
        }
        queue.enqueue(Map.of("serialization_key", "a"));
        queue.enqueue(Map.of("serialization_key", "b"));
        var claims = queue.claim("w", 4);
        queue.complete(claims.get(0));
        queue.fail(claims.get(1), "x", true);

        List<String> depth = queue.sql("metrics_depth")
                .list(row -> row.getString("queue") + " " + row.getString("status") + " " + row.getLong("n"));

        // six plain and two keyed: one succeeded, one dead, two running, and four waiting, two of them with a key
        assertThat(depth).filteredOn(line -> line.startsWith(queue.name() + " ")).containsExactlyInAnyOrder(
                queue.name() + " queued 4", queue.name() + " running 2", queue.name() + " dead 1");
    }

    @Test
    void theOldestReadyJobSetsTheAgeAndDelayedJobsDoNotCount() throws SQLException {
        assertThat(oldestReadyAge()).as("an empty queue").isEmpty();
        queue.enqueue(Map.of("run_at", Instant.now().plusSeconds(3600)));
        assertThat(oldestReadyAge()).as("nothing ready yet").isEmpty();

        long waiting = queue.enqueue();
        queue.enqueue();
        queue.execute("UPDATE jobs SET run_at = now() - interval '90 seconds' WHERE id = ?", waiting);

        assertThat(oldestReadyAge().orElseThrow()).isBetween(90.0, 150.0);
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

    private String queuesOf(String worker) throws SQLException {
        return queue.row("SELECT array_to_string(queues, ' ') AS q FROM workers WHERE id = ?", worker).text("q");
    }

    private void beat(String worker, String queues) throws SQLException {
        queue.sql("worker_beat").set("worker_id", worker).set("queues", queues).update();
    }

    private long alive() throws SQLException {
        return queue.sql("metrics_workers_alive").set("stale_seconds", 30).first(row -> row.getLong("alive")).orElseThrow();
    }

    private Optional<Double> oldestReadyAge() throws SQLException {
        return queue.sql("metrics_oldest_ready").list(row ->
                        Map.entry(row.getString("queue"), row.getDouble("oldest_ready_age_seconds"))).stream()
                .filter(entry -> entry.getKey().equals(queue.name())).map(Map.Entry::getValue).findFirst();
    }
}
