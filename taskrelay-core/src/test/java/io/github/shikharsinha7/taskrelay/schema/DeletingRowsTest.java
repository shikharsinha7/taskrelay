package io.github.shikharsinha7.taskrelay.schema;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.FOREIGN_KEY_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the foreign keys do when a row others point at is deleted. */
class DeletingRowsTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    private long job;
    private long schedule;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void aJobThatRanFromASchedule() throws SQLException {
        queue = TestQueue.create(database);
        job = queue.enqueue();
        queue.claimOne("w");
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at)"
                + " VALUES (?, '0 0 2 * * *', ?, 't', now())", queue.name(), queue.name());
        schedule = queue.row("SELECT id FROM schedules WHERE name = ?", queue.name()).number("id");
        queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, job_id, outcome)"
                + " VALUES (?, now(), ?, 'ENQUEUED')", schedule, job);
    }

    @Test
    void deletingAJobDeletesItsAttemptsAndLeavesItsSlotWithoutALink() throws SQLException {
        assertThat(queue.attempts(job)).hasSize(1);

        queue.execute("DELETE FROM jobs WHERE id = ?", job);

        assertThat(queue.attempts(job)).isEmpty();
        Row slot = queue.row("SELECT * FROM schedule_runs WHERE schedule_id = ?", schedule);
        assertThat(slot.get("job_id")).isNull();
        assertThat(slot.text("outcome")).isEqualTo("ENQUEUED");
    }

    @Test
    void aScheduleThatHasRunAndAQueueWithJobsCannotBeDeletedByAccident() {
        assertRefused(FOREIGN_KEY_VIOLATION, () -> queue.execute("DELETE FROM schedules WHERE id = ?", schedule))
                .contains("schedule_runs_schedule_id_fkey");
        assertRefused(FOREIGN_KEY_VIOLATION, () -> queue.execute("DELETE FROM queues WHERE name = ?", queue.name()));
    }
}
