package io.github.shikharsinha7.taskrelay.statements;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.FOREIGN_KEY_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.NOT_NULL_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The enqueue statement: what a new job looks like, and when there is no new job. */
class EnqueueStatementTest {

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
    void aPlainJobIsReadyAtOnceWithTheQueuesBudget() throws SQLException {
        queue.execute("UPDATE queues SET max_attempts = 7 WHERE name = ?", queue.name());

        Row job = queue.job(queue.enqueue(Map.of("type", "send_email", "payload", "{\"to\": \"a@b.c\"}")));

        assertThat(job.text("status")).isEqualTo("queued");
        assertThat(job.text("type")).isEqualTo("send_email");
        assertThat(job.text("payload")).isEqualTo("{\"to\": \"a@b.c\"}");
        assertThat(job.number("attempts")).isZero();
        assertThat(job.number("max_attempts")).isEqualTo(7);
        assertThat(job.number("priority")).isZero();
        assertThat(job.time("run_at")).isEqualTo(job.time("created_at"));
    }

    @Test
    void theCallerCanSetTheTimeThePriorityAndTheBudget() throws SQLException {
        Instant later = Instant.parse("2030-01-01T00:00:00Z");

        Row job = queue.job(queue.enqueue(Map.of("run_at", later, "priority", 5, "max_attempts", 3)));

        assertThat(job.time("run_at")).isEqualTo(later);
        assertThat(job.number("priority")).isEqualTo(5);
        assertThat(job.number("max_attempts")).isEqualTo(3);
    }

    @Test
    void aDelayCountsFromTheDatabasesClock() throws SQLException {
        Row job = queue.job(queue.enqueue(Map.of("delay_seconds", 90.5)));

        assertThat(Duration.between(job.time("created_at"), job.time("run_at"))).isEqualTo(Duration.ofMillis(90_500));
    }

    @Test
    void changingTheQueuesBudgetLaterDoesNotChangeJobsAlreadyWaiting() throws SQLException {
        long job = queue.enqueue();

        queue.execute("UPDATE queues SET max_attempts = 1 WHERE name = ?", queue.name());

        assertThat(queue.job(job).number("max_attempts")).isEqualTo(20);
    }

    @Test
    void aDedupeKeyAllowsOneJobAtATime() throws SQLException {
        Map<String, Object> report = Map.of("dedupe_key", "report-7");
        queue.enqueue(report);
        assertThat(queue.tryEnqueue(report)).as("while the first is queued").isEmpty();

        var claim = queue.claimOne("w");
        assertThat(queue.tryEnqueue(report)).as("while it runs").isEmpty();

        queue.complete(claim);
        assertThat(queue.tryEnqueue(report)).as("after it finished").isPresent();
    }

    @Test
    void anEnqueueKeyAllowsOneJobEverWhileItExists() throws SQLException {
        Map<String, Object> request = Map.of("enqueue_key", "request-1");
        long first = queue.enqueue(request);
        assertThat(queue.tryEnqueue(request)).as("while the first is queued").isEmpty();

        queue.complete(queue.claimOne("w"));
        assertThat(queue.tryEnqueue(request)).as("after it finished").isEmpty();

        queue.execute("DELETE FROM jobs WHERE id = ?", first);
        assertThat(queue.tryEnqueue(request)).as("after it was purged").isPresent();
    }

    @Test
    void anEnqueueKeyFindsItsJobInAnyStatusAndSaysWhetherItIsTheSameWork() throws SQLException {
        long id = queue.enqueue(Map.of("enqueue_key", "e", "payload", "{\"a\": 1, \"b\": 2}"));
        queue.complete(queue.claimOne("w"));

        assertThat(findByEnqueueKey("e", "test", "{\"b\":2,\"a\":1}")).contains(id + " same");
        assertThat(findByEnqueueKey("e", "test", "{\"a\": 1}")).contains(id + " different");
        assertThat(findByEnqueueKey("e", "other", "{\"a\": 1, \"b\": 2}")).contains(id + " different");
        assertThat(findByEnqueueKey("unused", "test", "{}")).isEmpty();
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue(Map.of("enqueue_key", "only-there"));
            assertThat(findByEnqueueKey("only-there", "test", "{}")).as("another queue's key").isEmpty();
        }
    }

    @Test
    void aDedupeKeyFindsOnlyAWaitingOrRunningJob() throws SQLException {
        long id = queue.enqueue(Map.of("dedupe_key", "d"));
        assertThat(findByDedupeKey("d")).as("waiting").contains(id);
        var claim = queue.claimOne("w");
        assertThat(findByDedupeKey("d")).as("running").contains(id);
        queue.complete(claim);
        assertThat(findByDedupeKey("d")).as("finished").isEmpty();
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue(Map.of("dedupe_key", "d"));
            assertThat(findByDedupeKey("d")).as("another queue's key").isEmpty();
        }
    }

    private Optional<String> findByEnqueueKey(String key, String type, String payload) throws SQLException {
        return queue.sql("find_by_enqueue_key").set("queue", queue.name()).set("enqueue_key", key).set("type", type)
                .set("payload", payload)
                .first(row -> row.getLong("id") + (row.getBoolean("same_work") ? " same" : " different"));
    }

    private Optional<Long> findByDedupeKey(String key) throws SQLException {
        return queue.sql("find_by_dedupe_key").set("queue", queue.name()).set("dedupe_key", key)
                .first(row -> row.getLong("id"));
    }

    @Test
    void theJobExistsOnlyIfTheCallersTransactionCommits() throws SQLException {
        try (Connection caller = queue.connect()) {
            caller.setAutoCommit(false);
            long job = queue.tryEnqueue(caller, Map.of()).orElseThrow();
            assertThat(queue.rows("SELECT 1 FROM jobs WHERE id = ?", job)).as("before the commit").isEmpty();
            caller.rollback();
            assertThat(queue.rows("SELECT 1 FROM jobs WHERE id = ?", job)).as("after a rollback").isEmpty();

            long second = queue.tryEnqueue(caller, Map.of()).orElseThrow();
            caller.commit();
            assertThat(queue.status(second)).isEqualTo("queued");
        }
    }

    @Test
    void aQueueThatDoesNotExistIsRefusedWithOrWithoutABudget() {
        assertRefused(NOT_NULL_VIOLATION, () -> queue.enqueue(Map.of("queue", "nowhere"))).contains("max_attempts");
        assertRefused(FOREIGN_KEY_VIOLATION, () -> queue.enqueue(Map.of("queue", "nowhere", "max_attempts", 3)))
                .contains("jobs_queue_fkey");
    }
}
