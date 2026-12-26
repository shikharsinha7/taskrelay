package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The four statements of a cron tick. Which due times run is Java's job, see DueTimesTest and SchedulerTest. */
class ScheduleStatementTest {

    /** One for each test, because schedule_due looks at every queue. */
    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newQueue() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
    }

    @Test
    void aDueScheduleIsRecordedOnceEnqueuedLinkedAndMovedOn() throws SQLException {
        long schedule = queue.schedule("every PT24H", "now() - interval '5 seconds'");
        Row due = due().orElseThrow();
        assertThat(due.number("id")).isEqualTo(schedule);
        assertThat(due.time("db_now")).as("the database's clock").isAfter(due.time("next_run_at"));

        Instant slot = due.time("next_run_at");
        assertThat(record(schedule, slot)).as("the first to record the slot").isTrue();
        assertThat(record(schedule, slot)).as("the same slot again").isFalse();

        long job = queue.enqueue();
        queue.sql("schedule_run_link").set("job_id", job).set("schedule_id", schedule).set("scheduled_for", slot).update();
        queue.sql("schedule_advance").set("id", schedule).set("next_run_at", slot.plusSeconds(86_400)).update();

        Row run = queue.slots(schedule).getFirst();
        assertThat(run.number("job_id")).isEqualTo(job);
        assertThat(run.text("outcome")).isEqualTo("ENQUEUED");
        assertThat(due()).as("nothing is due any more").isEmpty();
        assertThat(queue.row("SELECT * FROM schedules WHERE id = ?", schedule).time("next_run_at")).isEqualTo(slot.plusSeconds(86_400));
    }

    /** Neither the link nor the new time may end up at another schedule, or at another due time of the same one. */
    @Test
    void theOthersAreLeftAlone() throws SQLException {
        long schedule = queue.schedule("every PT1H", "now()");
        long other = queue.schedule("every PT1H", "now()");
        Instant slot = Instant.parse("2027-01-12T12:00:00Z");
        record(schedule, slot);
        record(schedule, slot.plusSeconds(3600));
        record(other, slot);

        queue.sql("schedule_run_link").set("job_id", queue.enqueue()).set("schedule_id", schedule).set("scheduled_for", slot).update();
        queue.sql("schedule_advance").set("id", schedule).set("next_run_at", slot.plusSeconds(7200)).update();

        assertThat(queue.rows("SELECT * FROM schedule_runs WHERE job_id IS NOT NULL")).hasSize(1);
        assertThat(queue.rows("SELECT * FROM schedules WHERE next_run_at = ?::timestamptz", slot.plusSeconds(7200).toString())).hasSize(1);
    }

    /** A gap is one row, however long it is. */
    @Test
    void dueTimesThatWereSkippedAreOneRow() throws SQLException {
        long schedule = queue.schedule("every PT1S", "now()");
        Instant first = Instant.parse("2027-01-12T12:00:00Z");
        Instant last = first.plusSeconds(604_799);

        assertThat(recordSkipped(schedule, first, last, 604_800L)).isTrue();
        assertThat(recordSkipped(schedule, first, last, 604_800L)).as("again").isFalse();
        assertThat(recordSkipped(schedule, last.plusSeconds(2), last.plusSeconds(3), null)).as("too many to count").isTrue();

        Row gap = queue.slots(schedule).getFirst();
        assertThat(gap.text("outcome")).isEqualTo("SKIPPED_MISSED");
        assertThat(gap.time("skipped_to")).isEqualTo(last);
        assertThat(gap.number("skipped_count")).isEqualTo(604_800);
        assertThat(gap.get("job_id")).isNull();
    }

    @Test
    void theOneThatHasBeenDueForTheLongestTimeComesFirstAndThoseThatFailedAreSteppedOver() throws SQLException {
        long second = queue.schedule("every PT1H", "now() - interval '2 seconds'");
        long first = queue.schedule("every PT1H", "now() - interval '3 seconds'");
        long third = queue.schedule("every PT1H", "now() - interval '1 second'");

        assertThat(due().orElseThrow().number("id")).isEqualTo(first);
        assertThat(due(first).orElseThrow().number("id")).isEqualTo(second);
        assertThat(due(second, first).orElseThrow().number("id")).isEqualTo(third);
        assertThat(due(first, second, third)).isEmpty();
    }

    /** At midnight, all the daily ones. Looking for the next one must not mean reading all of them. */
    @Test
    void theNextOneIsFoundWithoutReadingAllThatAreDueAtTheSameMoment() throws SQLException {
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) SELECT n::text, 'every PT24H', ?, 'report', now()"
                + " FROM generate_series(1, 3000) AS n", queue.name());
        queue.execute("ANALYZE schedules");
        SqlFile explained = SqlFile.parse(BrokenSql.changing("schedule_due", "SELECT id", "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT id"));

        try (Connection connection = queue.connect()) {
            List<String> plan = explained.get("schedule_due").on(connection).set("step_over", new Long[0]).list(row -> row.getString(1));
            assertThat(plan).anyMatch(line -> line.contains("Index Scan using schedules_due_idx") && line.contains("rows=1 "));
        }
    }

    @Test
    void futureAndDisabledSchedulesAreNotDue() throws SQLException {
        queue.schedule("every PT1H", "now() + interval '1 hour'");
        queue.schedule("every PT1H", "now() - interval '5 seconds'", Map.of("enabled", false));

        assertThat(due()).isEmpty();
    }

    @Test
    void aScheduleAnotherNodeIsWorkingOnIsSkippedNotWaitedFor() throws SQLException {
        long schedule = queue.schedule("every PT1H", "now() - interval '5 seconds'");
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            assertThat(queue.sql(other, "schedule_due").set("step_over", new Long[0]).list(row -> row.getLong("id"))).containsExactly(schedule);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(due()).isEmpty();
            other.rollback();
        }
        assertThat(due()).as("still due, since the other node gave up").isPresent();
    }

    private Optional<Row> due(Long... stepOver) throws SQLException {
        return queue.sql("schedule_due").set("step_over", stepOver).first(Row::of);
    }

    private boolean record(long schedule, Instant slot) throws SQLException {
        return queue.sql("schedule_run_record").set("schedule_id", schedule).set("scheduled_for", slot).set("outcome", "ENQUEUED")
                .set("skipped_to", null).set("skipped_count", null).first(Row::of).isPresent();
    }

    private boolean recordSkipped(long schedule, Instant first, Instant last, Long count) throws SQLException {
        return queue.sql("schedule_run_record").set("schedule_id", schedule).set("scheduled_for", first).set("outcome", "SKIPPED_MISSED")
                .set("skipped_to", last).set("skipped_count", count).first(Row::of).isPresent();
    }
}
