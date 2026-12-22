package io.github.shikharsinha7.taskrelay.schema;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.UNIQUE_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What may exist only once, enforced by unique indexes: the three job keys, attempt numbers and cron slots. */
class UniqueKeysTest {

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

    @ParameterizedTest
    @ValueSource(strings = {"queued", "running"})
    void aDedupeKeyIsTakenWhileItsJobIsWaitingOrRunning(String status) throws SQLException {
        insert(status, "dedupe_key");

        assertRefused(UNIQUE_VIOLATION, () -> insert("queued", "dedupe_key")).contains("jobs_dedupe_uq");
    }

    @ParameterizedTest
    @ValueSource(strings = {"succeeded", "dead", "cancelled"})
    void aDedupeKeyIsFreeAgainOnceItsJobIsOver(String status) throws SQLException {
        insert(status, "dedupe_key");

        assertThatCode(() -> insert("queued", "dedupe_key")).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"queued", "running", "succeeded", "dead", "cancelled"})
    void anEnqueueKeyIsTakenAsLongAsItsJobExists(String status) throws SQLException {
        insert(status, "enqueue_key");

        assertRefused(UNIQUE_VIOLATION, () -> insert("queued", "enqueue_key")).contains("jobs_enqueue_key_uq");
    }

    @Test
    void onlyOneJobOfASerializationKeyRunsButAnyNumberCanWait() throws SQLException {
        insert("queued", "serialization_key");
        insert("queued", "serialization_key");
        insert("running", "serialization_key");

        assertRefused(UNIQUE_VIOLATION, () -> insert("running", "serialization_key"))
                .contains("jobs_one_running_per_key_uq");
    }

    @ParameterizedTest
    @ValueSource(strings = {"dedupe_key", "enqueue_key", "serialization_key"})
    void theSameKeyInAnotherQueueIsAnotherKey(String key) throws SQLException {
        insert("running", key);

        try (TestQueue other = TestQueue.create(database)) {
            assertThatCode(() -> insert(other, "running", key)).doesNotThrowAnyException();
        }
    }

    @Test
    void anAttemptNumberIsUsedOncePerJob() throws SQLException {
        long job = queue.enqueue();
        String attempt = "INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)"
                + " VALUES (?, 1, 'w', gen_random_uuid())";
        queue.execute(attempt, job);

        assertRefused(UNIQUE_VIOLATION, () -> queue.execute(attempt, job)).contains("job_attempts_job_id_attempt_no_key");
    }

    @Test
    void aDueTimeIsRecordedOncePerSchedule() throws SQLException {
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at)"
                + " VALUES (?, '0 0 2 * * *', ?, 't', now())", queue.name(), queue.name());
        String slot = "INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome)"
                + " SELECT id, '2027-01-01T02:00:00Z', 'ENQUEUED' FROM schedules WHERE name = ?";
        queue.execute(slot, queue.name());

        assertRefused(UNIQUE_VIOLATION, () -> queue.execute(slot, queue.name())).contains("schedule_runs_pkey");
        assertRefused(UNIQUE_VIOLATION, () -> queue.execute("INSERT INTO schedules"
                + " (name, cron_expr, queue, job_type, next_run_at) VALUES (?, '0 0 3 * * *', ?, 't', now())",
                queue.name(), queue.name())).contains("schedules_name_key");
    }

    private void insert(String status, String key) throws SQLException {
        insert(queue, status, key);
    }

    /** A job with this status whose {@code key} column holds 'k', and whatever else the status needs. */
    private static void insert(TestQueue queue, String status, String key) throws SQLException {
        String lease = status.equals("running") ? "gen_random_uuid(), now(), 'w'" : "NULL, NULL, NULL";
        String finish = status.equals("queued") || status.equals("running") ? "NULL" : "now()";
        queue.execute("INSERT INTO jobs"
                + " (queue, type, status, lease_token, lease_until, worker_id, finished_at, last_error, " + key + ")"
                + " VALUES (?, 't', ?, " + lease + ", " + finish + ", 'x', 'k')", queue.name(), status);
    }
}
