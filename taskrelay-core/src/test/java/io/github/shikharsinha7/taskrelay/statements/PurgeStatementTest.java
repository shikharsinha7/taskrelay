package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** purge_finished: old finished jobs go, everything else stays. It works on the whole table. */
class PurgeStatementTest {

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
    void onlyOldSucceededAndCancelledJobsAreDeleted() throws SQLException {
        long oldSuccess = finished("succeeded", 8);
        long oldCancelled = finished("cancelled", 8);
        long recent = finished("succeeded", 6);
        long oldDead = finished("dead", 400);
        long waiting = queue.enqueue();

        assertThat(purge(7, 100)).isEqualTo(2);

        assertThat(jobs()).containsExactly(recent, oldDead, waiting).doesNotContain(oldSuccess, oldCancelled);
    }

    @Test
    void aPassIsLimitedAndTakesTheOldestFirst() throws SQLException {
        long newer = finished("succeeded", 10);
        finished("succeeded", 30);
        finished("succeeded", 20);

        assertThat(purge(7, 2)).isEqualTo(2);
        assertThat(jobs()).containsExactly(newer);
        assertThat(purge(7, 2)).isEqualTo(1);
    }

    @Test
    void twoNodesPurgingAtOnceDoNotWaitForEachOther() throws SQLException {
        finished("succeeded", 30);
        long second = finished("succeeded", 20);
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            assertThat(queue.sql(other, "purge_finished").set("days", 7).set("limit", 1).update()).isEqualTo(1);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(purge(7, 100)).isEqualTo(1);
            assertThat(jobs()).doesNotContain(second);
            other.commit();
        }
        assertThat(jobs()).isEmpty();
    }

    private int purge(int days, int limit) throws SQLException {
        return queue.sql("purge_finished").set("days", days).set("limit", limit).update();
    }

    private long finished(String status, int daysAgo) throws SQLException {
        return queue.row("INSERT INTO jobs (queue, type, status, finished_at, last_error)"
                + " VALUES (?, 't', ?, now() - make_interval(days => ?), 'x') RETURNING id",
                queue.name(), status, daysAgo).number("id");
    }

    private List<Long> jobs() throws SQLException {
        return queue.rows("SELECT id FROM jobs WHERE queue = ? ORDER BY id", queue.name()).stream()
                .map(row -> row.number("id")).toList();
    }
}
