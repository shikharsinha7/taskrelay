package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** create_queue, change_queue and list_queues. */
class QueueStatementTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database, 7, 90);
    }

    @Test
    void aNewQueueHasTheDefaultsOfTheTableAndAnOldOneIsLeftAlone() throws SQLException {
        assertThat(create("fresh")).contains("fresh");
        assertThat(settingsOf("fresh")).isEqualTo("20 30 false");

        assertThat(create(queue.name())).isEmpty();
        assertThat(settingsOf(queue.name())).isEqualTo("7 90 false");
    }

    @Test
    void nullLeavesASettingAsItIs() throws SQLException {
        assertThat(change(queue.name(), null, null, true)).contains(queue.name());
        assertThat(settingsOf(queue.name())).isEqualTo("7 90 true");
        change(queue.name(), 8, null, null);
        assertThat(settingsOf(queue.name())).isEqualTo("8 90 true");
        change(queue.name(), null, 10, null);
        assertThat(settingsOf(queue.name())).isEqualTo("8 10 true");

        assertThat(change("no such queue", 1, 1, true)).isEmpty();
    }

    @Test
    void eachQueueIsListedWithItsJobsThatAreNotOver() throws SQLException {
        queue.enqueue(Map.of("delay_seconds", 3600));
        queue.enqueue(Map.of("serialization_key", "a"));
        for (int i = 0; i < 4; i++) {
            queue.enqueue();
        }
        List<Claim> claims = queue.claim("w", 4);
        queue.fail(claims.get(0), "never again", true);
        queue.complete(claims.get(1));
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue();

            assertThat(list(queue.name())).singleElement().satisfies(found -> assertThat(depthOf(found)).isEqualTo("2 2 1"));
            assertThat(list(null)).extracting(found -> found.text("name")).isSorted().contains(queue.name(), other.name());
            assertThat(list(null)).filteredOn(found -> found.text("name").equals(other.name())).singleElement()
                    .satisfies(found -> assertThat(depthOf(found)).isEqualTo("1 0 0"));
        }
        assertThat(list("no such queue")).isEmpty();
    }

    private Optional<String> create(String name) throws SQLException {
        return queue.sql("create_queue").set("queue", name).first(row -> row.getString("name"));
    }

    private Optional<String> change(String name, Integer maxAttempts, Integer leaseSeconds, Boolean paused) throws SQLException {
        return queue.sql("change_queue").set("queue", name).set("max_attempts", maxAttempts).set("lease_seconds", leaseSeconds)
                .set("paused", paused).first(row -> row.getString("name"));
    }

    private List<Row> list(String name) throws SQLException {
        return queue.sql("list_queues").set("queue", name).list(Row::of);
    }

    private String settingsOf(String name) throws SQLException {
        Row found = list(name).getFirst();
        return found.get("max_attempts") + " " + found.get("lease_seconds") + " " + found.get("paused");
    }

    private static String depthOf(Row found) {
        return found.get("queued") + " " + found.get("running") + " " + found.get("dead");
    }
}
