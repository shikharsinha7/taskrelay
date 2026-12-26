package io.github.shikharsinha7.taskrelay.schema;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.CHECK_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.FOREIGN_KEY_VIOLATION;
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
import org.junit.jupiter.params.provider.CsvSource;

/** Every CHECK, one bad row at a time. The message names the constraint, so each row is refused for its own reason. */
class ConstraintsTest {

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

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            running without a token               | jobs_running_has_lease | status, lease_until, worker_id           | 'running', now(), 'w'
            running without an expiry             | jobs_running_has_lease | status, lease_token, worker_id           | 'running', gen_random_uuid(), 'w'
            running without a worker              | jobs_running_has_lease | status, lease_token, lease_until         | 'running', gen_random_uuid(), now()
            queued with only a token              | jobs_running_has_lease | lease_token                              | gen_random_uuid()
            queued with only an expiry            | jobs_running_has_lease | lease_until                              | now()
            queued with only a worker             | jobs_running_has_lease | worker_id                                | 'w'
            queued with a whole lease             | jobs_running_has_lease | lease_token, lease_until, worker_id      | gen_random_uuid(), now(), 'w'
            more attempts than allowed            | jobs_attempts_bounded  | attempts, max_attempts                   | 4, 3
            a negative number of attempts         | jobs_attempts_bounded  | attempts                                 | -1
            a budget of no attempts               | jobs_max_attempts_check | max_attempts                            | 0
            more attempts before than in all      | jobs_budget_begins     | attempts, attempts_before                | 2, 3
            a negative number of attempts before  | jobs_budget_begins     | attempts_before                          | -1
            succeeded without a finish time       | jobs_terminal_finished | status                                   | 'succeeded'
            dead without a finish time            | jobs_terminal_finished | status, last_error                       | 'dead', 'x'
            cancelled without a finish time       | jobs_terminal_finished | status                                   | 'cancelled'
            queued with a finish time             | jobs_terminal_finished | finished_at                              | now()
            dead without an error                 | jobs_dead_has_error    | status, finished_at                      | 'dead', now()
            a status that does not exist          | jobs_status_check      | status                                   | 'paused'
            """)
    void aBadJobIsRefused(String what, String constraint, String columns, String values) {
        assertRefused(CHECK_VIOLATION, () -> queue.execute(
                "INSERT INTO jobs (queue, type, " + columns + ") VALUES ('" + queue.name() + "', 't', " + values + ")"))
                .contains('"' + constraint + '"');
    }

    @ParameterizedTest(name = "{0} = {1}")
    @CsvSource({"max_attempts, 0", "max_attempts, 101", "lease_seconds, 0", "lease_seconds, 3601"})
    void aQueueSettingOutsideItsRangeIsRefused(String column, int value) {
        assertRefused(CHECK_VIOLATION,
                () -> queue.execute("UPDATE queues SET " + column + " = ? WHERE name = ?", value, queue.name()))
                .contains("queues_" + column + "_check");
    }

    @ParameterizedTest(name = "{0} = {1}")
    @CsvSource({"missed_run_policy, 'SOMETIMES'", "catch_up_limit, 0", "catch_up_limit, 1001", "grace_seconds, -1"})
    void aBadScheduleIsRefused(String column, String value) {
        String literal = column.equals("missed_run_policy") ? "'" + value + "'" : value;
        assertRefused(CHECK_VIOLATION, () -> queue.execute("INSERT INTO schedules"
                + " (name, cron_expr, queue, job_type, next_run_at, " + column + ")"
                + " VALUES ('bad', '0 0 2 * * *', ?, 't', now(), " + literal + ")", queue.name()))
                .contains("schedules_" + column + "_check");
    }

    @Test
    void anAttemptOrASlotWithAnOutcomeThatDoesNotExistIsRefused() throws SQLException {
        long job = queue.enqueue();
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at)"
                + " VALUES (?, '0 0 2 * * *', ?, 't', now())", queue.name(), queue.name());

        assertRefused(CHECK_VIOLATION, () -> queue.execute("INSERT INTO job_attempts"
                + " (job_id, attempt_no, worker_id, lease_token, outcome) VALUES (?, 1, 'w', gen_random_uuid(), 'maybe')",
                job)).contains("job_attempts_outcome_check");
        assertRefused(CHECK_VIOLATION, () -> queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome)"
                + " SELECT id, now(), 'MAYBE' FROM schedules WHERE name = ?", queue.name()))
                .contains("schedule_runs_outcome_check");
    }

    /** The slot is at noon. A gap says where it ends, and nothing else does. */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            a gap that doesn't say where it ends     | skipped_to    | SKIPPED_MISSED | NULL                   | NULL
            a gap that ends before it begins         | skipped_to    | SKIPPED_MISSED | 2027-01-12 11:59:59+00 | NULL
            a gap of nothing                         | skipped_count | SKIPPED_MISSED | 2027-01-12 12:00:00+00 | 0
            a due time that runs and is a gap        | skipped_to    | ENQUEUED       | 2027-01-12 12:00:00+00 | NULL
            a due time that runs and says how many   | skipped_count | ENQUEUED       | NULL                   | 1
            """, nullValues = "NULL")
    void aBadGapIsRefused(String what, String constraint, String outcome, String skippedTo, Integer count) throws SQLException {
        long schedule = queue.schedule("every PT1H", "now()");
        assertRefused(CHECK_VIOLATION, () -> queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome, skipped_to, skipped_count)"
                + " VALUES (?, '2027-01-12 12:00:00+00', ?, ?::timestamptz, ?)", schedule, outcome, skippedTo, count))
                .contains("schedule_runs_" + constraint);
    }

    @Test
    void aJobOrAScheduleForAQueueThatDoesNotExistIsRefused() {
        assertRefused(FOREIGN_KEY_VIOLATION,
                () -> queue.execute("INSERT INTO jobs (queue, type) VALUES ('nowhere', 't')"))
                .contains("jobs_queue_fkey");
        assertRefused(FOREIGN_KEY_VIOLATION, () -> queue.execute("INSERT INTO schedules"
                + " (name, cron_expr, queue, job_type, next_run_at) VALUES ('s', '0 0 2 * * *', 'nowhere', 't', now())"))
                .contains("schedules_queue_fkey");
    }

    @Test
    void theValuesRightAtTheLimitsAreAccepted() {
        assertThatCode(() -> {
            queue.execute("UPDATE queues SET max_attempts = 1, lease_seconds = 1 WHERE name = ?", queue.name());
            queue.execute("UPDATE queues SET max_attempts = 100, lease_seconds = 3600 WHERE name = ?", queue.name());
            queue.execute("INSERT INTO jobs (queue, type, attempts, max_attempts) VALUES (?, 't', 3, 3)", queue.name());
            queue.execute("INSERT INTO jobs (queue, type, attempts, attempts_before, max_attempts) VALUES (?, 't', 3, 3, 4)",
                    queue.name());
            queue.execute("INSERT INTO jobs (queue, type, status, lease_token, lease_until, worker_id)"
                    + " VALUES (?, 't', 'running', gen_random_uuid(), now(), 'w')", queue.name());
            queue.execute("INSERT INTO jobs (queue, type, status, finished_at, last_error)"
                    + " VALUES (?, 't', 'dead', now(), 'it broke')", queue.name());
        }).doesNotThrowAnyException();
    }
}
