package io.github.shikharsinha7.taskrelay.schema;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.CHECK_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * All twenty ways to change one status into another: the six in the design work, the other fourteen are refused by the
 * trigger, whatever the application does (T-INV-1). Each update sets the lease, the finish time and the error the new
 * status needs, so that no CHECK objects and only the trigger can refuse.
 */
class StatusTransitionsTest {

    private static final List<String> STATUSES = List.of("queued", "running", "succeeded", "dead", "cancelled");

    private static final Set<String> ALLOWED = Set.of(
            "queued -> running", "queued -> cancelled",
            "running -> succeeded", "running -> queued", "running -> dead",
            "dead -> queued");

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

    static Stream<Arguments> everyChange() {
        return STATUSES.stream().flatMap(from ->
                STATUSES.stream().filter(to -> !to.equals(from)).map(to -> Arguments.of(from, to)));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("everyChange")
    void onlyTheMovesInTheDesignAreAllowed(String from, String to) throws SQLException {
        long job = jobThatIs(from);

        if (ALLOWED.contains(from + " -> " + to)) {
            move(job, to);
            assertThat(queue.status(job)).isEqualTo(to);
        } else {
            assertRefused(CHECK_VIOLATION, () -> move(job, to))
                    .contains("illegal job status transition " + from + " -> " + to);
            assertThat(queue.status(job)).isEqualTo(from);
        }
    }

    private long jobThatIs(String status) throws SQLException {
        long job = queue.enqueue();
        if (status.equals("succeeded") || status.equals("dead")) {
            move(job, "running");
        }
        if (!status.equals("queued")) {
            move(job, status);
        }
        return job;
    }

    private void move(long job, String to) throws SQLException {
        queue.execute("""
                UPDATE jobs SET status = s.new,
                  lease_token = CASE WHEN s.new = 'running' THEN gen_random_uuid() END,
                  lease_until = CASE WHEN s.new = 'running' THEN now() + interval '30 seconds' END,
                  worker_id   = CASE WHEN s.new = 'running' THEN 'w' END,
                  finished_at = CASE WHEN s.new IN ('succeeded', 'dead', 'cancelled') THEN now() END,
                  last_error  = CASE WHEN s.new = 'dead' THEN 'it broke' END
                FROM (SELECT ?::text AS new) s WHERE id = ?
                """, to, job);
    }
}
