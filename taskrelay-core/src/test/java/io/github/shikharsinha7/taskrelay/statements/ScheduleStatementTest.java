package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The four statements of a cron tick. Which due times to fire is Java's job and comes in week 6. */
class ScheduleStatementTest {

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
    void aDueScheduleIsRecordedOnceEnqueuedLinkedAndMovedOn() throws SQLException {
        long schedule = scheduleDue("5 seconds ago");
        Row due = dueSchedules().getFirst();
        assertThat(due.number("id")).isEqualTo(schedule);
        assertThat(due.time("db_now")).as("the database's clock").isAfter(due.time("next_run_at"));

        Instant slot = due.time("next_run_at");
        assertThat(record(schedule, slot)).as("the first to record the slot").isTrue();
        assertThat(record(schedule, slot)).as("the same slot again").isFalse();

        long job = queue.enqueue();
        queue.sql("schedule_run_link").set("job_id", job).set("schedule_id", schedule).set("scheduled_for", slot).update();
        queue.sql("schedule_advance").set("id", schedule).set("next_run_at", slot.plusSeconds(86_400)).update();

        Row run = queue.row("SELECT * FROM schedule_runs WHERE schedule_id = ?", schedule);
        assertThat(run.number("job_id")).isEqualTo(job);
        assertThat(run.text("outcome")).isEqualTo("ENQUEUED");
        assertThat(dueSchedules()).as("nothing is due any more").isEmpty();
    }

    @Test
    void futureAndDisabledSchedulesAreNotDue() throws SQLException {
        scheduleDue("in 1 hour");
        long disabled = scheduleDue("5 seconds ago");
        queue.execute("UPDATE schedules SET enabled = FALSE WHERE id = ?", disabled);

        assertThat(dueSchedules()).isEmpty();
    }

    @Test
    void aScheduleAnotherNodeIsWorkingOnIsSkippedNotWaitedFor() throws SQLException {
        long schedule = scheduleDue("5 seconds ago");
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            assertThat(queue.sql(other, "schedule_due").set("limit", 10).list(row -> row.getLong("id")))
                    .containsExactly(schedule);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(dueSchedules()).isEmpty();
            other.rollback();
        }
        assertThat(dueSchedules()).as("still due, since the other node gave up").hasSize(1);
    }

    /** Only this test's schedules: the statement itself looks at every queue. */
    private List<Row> dueSchedules() throws SQLException {
        return queue.sql("schedule_due").set("limit", 100).list(Row::of).stream()
                .filter(row -> row.text("queue").equals(queue.name())).toList();
    }

    private boolean record(long schedule, Instant slot) throws SQLException {
        return queue.sql("schedule_run_record").set("schedule_id", schedule).set("scheduled_for", slot)
                .set("outcome", "ENQUEUED").first(Row::of).isPresent();
    }

    private long scheduleDue(String when) throws SQLException {
        String next = when.startsWith("in ") ? "now() + interval '" + when.substring(3) + "'"
                : "now() - interval '" + when.replace(" ago", "") + "'";
        return queue.row("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at)"
                + " VALUES (gen_random_uuid()::text, '0 0 2 * * *', ?, 'report', " + next + ") RETURNING id",
                queue.name()).number("id");
    }
}
