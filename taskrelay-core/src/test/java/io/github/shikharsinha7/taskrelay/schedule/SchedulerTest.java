package io.github.shikharsinha7.taskrelay.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.InvariantChecks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestCron;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.postgresql.ds.PGSimpleDataSource;

/** One scheduler, one step after the other, and what it leaves in the database. Which due times run is in DueTimesTest. */
@Timeout(60)
class SchedulerTest {

    /** One for each test, because a scheduler works on every schedule there is. */
    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    private Scheduler scheduler;

    @BeforeEach
    void newScheduler() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        scheduler = new Scheduler(new QueueDatabase(database.dataSource()), new TestCron(), QueueEvents.NONE);
    }

    @Test
    void aDueTimeBecomesAJobWithEverythingTheScheduleSays() throws SQLException {
        queue.execute("UPDATE queues SET max_attempts = 7 WHERE name = ?", queue.name());
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')", Map.of("payload", "{\"to\": \"all\"}"));

        round();

        Row slot = queue.slots(schedule).getFirst();
        Row job = queue.job(slot.number("job_id"));
        assertThat(List.of(job.text("queue"), job.text("type"), job.text("payload"), job.text("status"), job.number("max_attempts")))
                .isEqualTo(List.of(queue.name(), "report", "{\"to\": \"all\"}", "queued", 7L));
        assertThat(slot.text("outcome")).isEqualTo("ENQUEUED");
        assertThat(nextRunAt(schedule)).isEqualTo(slot.time("scheduled_for").plus(Duration.ofDays(1)));

        round();
        assertThat(jobs()).as("and only once").isEqualTo(1);
    }

    @Test
    void theHoursAreThoseOfTheTimeZone() throws SQLException {
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'Asia/Kolkata')", Map.of("timezone", "Asia/Kolkata"));

        round();

        Instant midnight = queue.slots(schedule).getFirst().time("scheduled_for");
        assertThat(midnight.toString()).as("in Kolkata").endsWith("T18:30:00Z");
        assertThat(nextRunAt(schedule)).isEqualTo(midnight.plus(Duration.ofDays(1)));
    }

    /** All of it in a single step, whatever the policy, and the gap is one row. */
    @ParameterizedTest
    @CsvSource({"SKIP_TO_LATEST, 1", "CATCH_UP, 10", "IGNORE, 60"})
    void aWeekWithoutAScheduler(String policy, int jobs) throws SQLException {
        long schedule = queue.schedule("every PT1S", "date_trunc('second', now()) - interval '7 days'",
                Map.of("missed_run_policy", policy, "catch_up_limit", 10, "grace_seconds", 60));
        Instant first = nextRunAt(schedule);

        assertThat(scheduler.step()).isEqualTo(Duration.ZERO);

        List<Row> slots = queue.slots(schedule);
        Row gap = slots.getFirst();
        Instant now = gap.time("created_at"); // the time of the whole step
        assertThat(gap.time("scheduled_for")).isEqualTo(first);
        assertThat(slots.size()).isEqualTo(1 + jobs());
        // Within the grace, or none of it: the number depends on where in its second the step began.
        assertThat(jobs()).isBetween((long) jobs, policy.equals("IGNORE") ? jobs + 1L : jobs);
        assertThat(gap.number("skipped_count") + jobs()).as("nothing is forgotten").isEqualTo(Duration.between(first, now).toSeconds() + 1);
        assertThat(gap.time("skipped_to").plusSeconds(1)).as("no gap after the gap").isEqualTo(slots.get(1).time("scheduled_for"));
        assertThat(nextRunAt(schedule)).isEqualTo(Instant.ofEpochSecond(now.getEpochSecond() + 1));
    }

    /**
     * Written with SQL, past every check. Each of them is the first in the line, because it has been due for longer than the healthy one.
     * Each stays as it is, so that it can be repaired, and so that it can be found.
     */
    @Test
    void aScheduleThatCannotBeDealtWithStopsNobodyElse() throws SQLException {
        String longDue = "now() - interval '1 hour'";
        Map<String, Long> broken = new LinkedHashMap<>();
        broken.put("no cron expression", queue.schedule("61 * * * * *", longDue));
        broken.put("no time zone", queue.schedule("every PT1M", longDue, Map.of("timezone", "Mars/Base")));
        broken.put("the 30th of February", queue.schedule("never", longDue));
        broken.put("a type that no job can have", queue.schedule("every PT1M", longDue, Map.of("job_type", " ")));
        broken.put("a payload that is too large", queue.schedule("every PT1M", longDue, Map.of("payload", "\"" + "x".repeat(70_000) + "\"")));
        broken.put("a time before the calendar", queue.schedule("every PT1M", "'-infinity'"));
        long healthy = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");

        round();

        assertThat(queue.slots(healthy)).hasSize(1);
        assertThat(jobs()).isEqualTo(1);
        queue.execute("CREATE TABLE effects (job_id BIGINT, applied_at TIMESTAMPTZ)"); // verify.sql looks at it
        broken.forEach((why, schedule) -> assertThat(slotsOf(schedule)).as(why).isEmpty());
        try (Connection connection = database.connect()) {
            assertThat(InvariantChecks.violations(connection).get("v_overdue_schedules")).extracting(row -> row.number("id"))
                    .containsExactlyInAnyOrderElementsOf(broken.values());
        }

        queue.execute("UPDATE schedules SET timezone = 'UTC' WHERE id = ?", broken.get("no time zone"));
        round();
        assertThat(slotsOf(broken.get("no time zone"))).as("repaired. It was behind for an hour").extracting(row -> row.text("outcome"))
                .containsExactly("SKIPPED_MISSED", "ENQUEUED");
    }

    /** Something other than the schedule: a statement that fails for one of them. It's stepped over in the same way. */
    @Test
    void anErrorOfTheDatabaseStopsOnlyTheScheduleThatHasIt() throws SQLException {
        long unlucky = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')", Map.of("job_type", "unlucky"));
        long healthy = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        queue.execute("ALTER TABLE jobs ADD CONSTRAINT planted CHECK (type <> 'unlucky')");

        round();
        assertThat(slotsOf(unlucky)).as("its slot is rolled back with everything else").isEmpty();
        assertThat(slotsOf(healthy)).hasSize(1);

        queue.execute("ALTER TABLE jobs DROP CONSTRAINT planted");
        round();
        assertThat(slotsOf(unlucky)).hasSize(1);
    }

    /** Then it's nobody's fault, and not that of the schedule it dealt with last. The error goes to the loop, which waits a second. */
    @Test
    void withoutADatabaseNoScheduleIsBlamed() throws SQLException {
        AtomicBoolean gone = new AtomicBoolean();
        Scheduler unlucky = new Scheduler(new QueueDatabase(new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                if (gone.get()) {
                    throw new SQLException("planted", "08001");
                }
                return database.connect();
            }
        }), new TestCron(), QueueEvents.NONE);
        queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        assertThat(unlucky.step()).isEqualTo(Duration.ZERO);

        gone.set(true);

        assertThatThrownBy(unlucky::step).hasMessage("planted");
    }

    /** Somebody has moved next_run_at back, or a manual run has taken the slot. What has run doesn't run again. */
    @Test
    void aDueTimeThatIsRecordedAlreadyIsNotRunAgain() throws SQLException {
        long schedule = queue.schedule("every PT1M", "date_trunc('minute', now())", Map.of("grace_seconds", 600));
        round();
        long before = jobs();

        queue.execute("UPDATE schedules SET next_run_at = date_trunc('minute', now()) - interval '2 minutes' WHERE id = ?", schedule);
        round();

        List<Row> slots = queue.slots(schedule);
        assertThat(slots.size()).as("two more, or three if a minute has just begun").isBetween(3, 4);
        assertThat(jobs()).isEqualTo(slots.size()).isGreaterThan(before);
        assertThat(slots).extracting(row -> row.number("job_id")).doesNotHaveDuplicates();
    }

    /** The schedule has done its part: the jobs are there, and wait. Nothing is missed, so no policy applies. */
    @Test
    void aPausedQueueAndALastRunThatIsStillGoingChangeNothing() throws SQLException {
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC') - interval '1 day'", Map.of("grace_seconds", 1_000_000));
        queue.execute("UPDATE queues SET paused = TRUE WHERE name = ?", queue.name());

        round();

        assertThat(queue.slots(schedule)).extracting(row -> row.text("outcome")).containsExactly("ENQUEUED", "ENQUEUED");
        assertThat(jobs()).isEqualTo(2);
    }

    /** With a database that says it's tomorrow. The JVM's clock hasn't moved. */
    @Test
    void theTimeIsTheDatabases() throws SQLException {
        String tomorrow = BrokenSql.changing("schedule_due", "now() AS db_now", "now() + interval '1 day' AS db_now");
        Scheduler inTheFuture = new Scheduler(new QueueDatabase(database.dataSource(), new Statements(SqlFile.parse(tomorrow)),
                QueueDatabase.DEFAULT_LIMIT), new TestCron(), QueueEvents.NONE);
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')", Map.of("grace_seconds", 1_000_000));

        assertThat(inTheFuture.step()).isEqualTo(Duration.ZERO);

        assertThat(queue.slots(schedule)).as("today and tomorrow").hasSize(2);
    }

    @Test
    void onceStartedItGoesOnUntilItIsClosed() throws Exception {
        long schedule = queue.schedule("every PT1S", "date_trunc('second', now())");
        try (Scheduler _ = Scheduler.start(database.dataSource(), new TestCron())) {
            await().untilAsserted(() -> assertThat(queue.slots(schedule)).hasSizeGreaterThanOrEqualTo(3));
        }

        List<Row> slots = queue.slots(schedule);
        Instant first = slots.getFirst().time("scheduled_for");
        for (int i = 0; i < slots.size(); i++) {
            assertThat(slots.get(i).time("scheduled_for")).as("every second, and none twice").isEqualTo(first.plusSeconds(i));
        }
        assertThat(jobs()).isEqualTo(slots.size());
        Thread.sleep(1500);
        assertThat(queue.slots(schedule)).as("after it was closed").hasSameSizeAs(slots);
    }

    /** Steps until nothing is due any more. */
    private void round() throws SQLException {
        int steps = 0;
        while (scheduler.step().isZero()) {
            assertThat(++steps).as("steps").isLessThan(50);
        }
    }

    private long jobs() throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs").number("n");
    }

    private Instant nextRunAt(long schedule) throws SQLException {
        return queue.row("SELECT next_run_at FROM schedules WHERE id = ?", schedule).time("next_run_at");
    }

    private List<Row> slotsOf(long schedule) {
        try {
            return queue.slots(schedule);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
