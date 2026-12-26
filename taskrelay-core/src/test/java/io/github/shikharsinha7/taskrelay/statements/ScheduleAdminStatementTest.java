package io.github.shikharsinha7.taskrelay.statements;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.FOREIGN_KEY_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.UNIQUE_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.Query;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The statements behind ScheduleAdmin, one at a time. */
class ScheduleAdminStatementTest {

    private static final Instant NOON = Instant.parse("2027-01-12T12:00:00Z");

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(TestDatabase.createMigrated());
    }

    @Test
    void theClockGoesOnWithinATransaction() throws SQLException {
        try (Connection connection = queue.connect()) {
            connection.setAutoCommit(false);
            Instant first = clock(connection);
            TestQueue.execute(connection, "SELECT pg_sleep(0.1)");

            assertThat(Duration.between(first, clock(connection))).isGreaterThanOrEqualTo(Duration.ofMillis(100));
        }
    }

    private Instant clock(Connection connection) throws SQLException {
        return queue.sql(connection, "clock").first(Row::of).orElseThrow().time("now");
    }

    @Test
    void aScheduleIsCreatedAndChangedWithEveryColumnAndTheOthersStay() throws SQLException {
        long other = create("other");
        Row before = schedule(other);

        long id = create("nightly");
        Row created = schedule(id);
        assertThat(withoutIdAndAge(created)).containsExactly("nightly", "0 0 2 * * *", "UTC", queue.name(), "report", "{\"a\": 1}", "CATCH_UP", 5, 7,
                false, NOON);

        queue.execute("INSERT INTO queues (name) VALUES ('elsewhere')");
        values(queue.sql("change_schedule"), "weekly", "0 0 3 * * SUN", "Asia/Kolkata", "elsewhere", "digest", "[]", "IGNORE", 6, 8, true,
                NOON.plusSeconds(60)).set("id", id).update();

        Row changed = schedule(id);
        assertThat(withoutIdAndAge(changed)).containsExactly("weekly", "0 0 3 * * SUN", "Asia/Kolkata", "elsewhere", "digest", "[]", "IGNORE", 6, 8,
                true, NOON.plusSeconds(60));
        assertThat(changed.time("created_at")).isEqualTo(created.time("created_at"));
        assertThat(schedule(other)).isEqualTo(before);
        assertThat(queue.sql("list_schedules").set("id", null).list(Row::of)).extracting(row -> row.text("name")).containsExactly("other", "weekly");
        assertThat(queue.sql("list_schedules").set("id", -1L).list(Row::of)).isEmpty();
    }

    @Test
    void aNameThatIsTakenAndAQueueThatIsNotThereAreRefused() throws SQLException {
        create("nightly");
        long other = create("other");

        assertRefused(UNIQUE_VIOLATION, () -> create("nightly"));
        assertRefused(UNIQUE_VIOLATION, () -> values(queue.sql("change_schedule"), "nightly", "x", "UTC", queue.name(), "t", "{}", "IGNORE", 1, 0,
                true, NOON).set("id", other).update());
        assertRefused(FOREIGN_KEY_VIOLATION, () -> values(queue.sql("change_schedule"), "other", "x", "UTC", "nowhere", "t", "{}", "IGNORE", 1, 0,
                true, NOON).set("id", other).update());
    }

    /** Whoever has it locked keeps the schedulers away, and everybody else who wants to change it. */
    @Test
    void aLockedScheduleIsNotDueForAnybody() throws SQLException {
        long id = queue.schedule("every PT1H", "now() - interval '5 seconds'");
        try (Connection mine = queue.connect()) {
            mine.setAutoCommit(false);
            assertThat(queue.sql(mine, "lock_schedule").set("id", id).first(Row::of).orElseThrow().number("id")).isEqualTo(id);
            assertThat(queue.sql(mine, "lock_schedule").set("id", -1L).first(Row::of)).isEmpty();

            queue.execute("SET lock_timeout = '1s'");
            assertThat(queue.sql("schedule_due").set("step_over", new Long[0]).first(Row::of)).isEmpty();
            assertRefused("55P03", () -> queue.sql("lock_schedule").set("id", id).first(Row::of));
        }
    }

    @Test
    void theRunsOfAScheduleAreListedFoundAndDeletedOldestFirst() throws SQLException {
        long id = create("nightly");
        long other = create("other");
        List<Long> jobs = new ArrayList<>();
        for (int day = 0; day < 5; day++) {
            jobs.add(queue.enqueue());
            for (long schedule : List.of(id, other)) {
                queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome, job_id) VALUES (?, ?::timestamptz, 'ENQUEUED', ?)",
                        schedule, NOON.plusSeconds(86_400L * day).toString(), schedule == id ? jobs.get(day) : null);
            }
        }

        assertThat(runs(id, 3)).containsExactly(jobs.get(4), jobs.get(3), jobs.get(2));
        assertThat(jobOf(id, NOON.plusSeconds(86_400))).containsExactly(jobs.get(1));
        assertThat(jobOf(id, NOON.plusSeconds(1))).as("no such due time").isEmpty();
        assertThat(jobOf(other, NOON)).as("a run without a job").containsExactly((Long) null);

        assertThat(delete(id, 2)).isEqualTo(2);
        assertThat(runs(id, 10)).containsExactly(jobs.get(4), jobs.get(3), jobs.get(2));
        assertThat(delete(id, 10)).isEqualTo(3);
        assertThat(delete(id, 10)).isZero();
        assertThat(runs(other, 10)).hasSize(5);
    }

    @Test
    void onlyAScheduleWithoutRunsCanBeDeletedAndOnlyThatOne() throws SQLException {
        long id = create("nightly");
        create("other");
        queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome) VALUES (?, now(), 'ENQUEUED')", id);

        assertRefused(FOREIGN_KEY_VIOLATION, () -> queue.sql("delete_schedule").set("id", id).update());
        delete(id, 10);
        assertThat(queue.sql("delete_schedule").set("id", id).update()).isEqualTo(1);

        assertThat(queue.rows("SELECT name FROM schedules")).extracting(row -> row.text("name")).containsExactly("other");
    }

    private long create(String name) throws SQLException {
        return values(queue.sql("create_schedule"), name, "0 0 2 * * *", "UTC", queue.name(), "report", "{\"a\":1}", "CATCH_UP", 5, 7, false, NOON)
                .first(row -> row.getLong("id")).orElseThrow();
    }

    private static Query values(Query query, String name, String cronExpr, String timezone, String queueName, String type, String payload,
            String policy, int limit, int grace, boolean enabled, Instant next) {
        return query.set("name", name).set("cron_expr", cronExpr).set("timezone", timezone).set("queue", queueName).set("job_type", type)
                .set("payload", payload).set("missed_run_policy", policy).set("catch_up_limit", limit).set("grace_seconds", grace)
                .set("enabled", enabled).set("next_run_at", next);
    }

    private Row schedule(long id) throws SQLException {
        return queue.sql("list_schedules").set("id", id).list(Row::of).getFirst();
    }

    private static List<Object> withoutIdAndAge(Row schedule) {
        return List.of("name", "cron_expr", "timezone", "queue", "job_type", "payload", "missed_run_policy", "catch_up_limit", "grace_seconds",
                "enabled", "next_run_at").stream().map(column -> column.equals("payload") ? schedule.text(column) : schedule.get(column)).toList();
    }

    private List<Long> runs(long schedule, int limit) throws SQLException {
        return queue.sql("list_schedule_runs").set("id", schedule).set("limit", limit).list(row -> row.getObject("job_id", Long.class));
    }

    private List<Long> jobOf(long schedule, Instant dueTime) throws SQLException {
        return queue.sql("find_scheduled_job").set("schedule_id", schedule).set("scheduled_for", dueTime)
                .list(row -> row.getObject("job_id", Long.class));
    }

    private int delete(long schedule, int limit) throws SQLException {
        return queue.sql("delete_schedule_runs").set("id", schedule).set("limit", limit).update();
    }
}
