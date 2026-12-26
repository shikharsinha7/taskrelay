package io.github.shikharsinha7.taskrelay.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.schedule.CronTimes;
import io.github.shikharsinha7.taskrelay.schedule.Scheduler;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * What happens on the two days of the year on which the clocks change. This isn't a rule of TaskRelay's own. It's what Spring's CronExpression does,
 * written down, so that nobody has to find out at night: an expression means what the clock on the wall shows.
 *
 * <p>In Berlin in 2027, 2:00 to 3:00 is missing on 28 March, and comes twice on 31 October.
 */
class DaylightSavingTest {

    private static final String BERLIN = "Europe/Berlin";
    private static final DateTimeFormatter ON_THE_WALL = DateTimeFormatter.ofPattern("d MMM HH:mm xxx");

    /** The day before, the day itself and the day after. */
    @Test
    void aDailyJobInTheHourThatChangesIsSkippedInMarchAndRunsTwiceInOctober() {
        assertThat(onTheWall("0 30 2 * * *", BERLIN, "2027-03-27", 3)).containsExactly(
                "27 Mar 02:30 +01:00",
                // 28 March has no 2:30
                "29 Mar 02:30 +02:00");
        assertThat(onTheWall("0 30 2 * * *", BERLIN, "2027-10-30", 3)).containsExactly(
                "30 Oct 02:30 +02:00",
                "31 Oct 02:30 +02:00",
                "31 Oct 02:30 +01:00", // an hour later
                "1 Nov 02:30 +01:00");
    }

    /** The clock never shows 2:00 on that day in March. It goes from 1:59:59 to 3:00. */
    @Test
    void theHourBeginsAtTwoAndEndsJustBeforeThree() {
        assertThat(onTheWall("0 0 2 * * *", BERLIN, "2027-03-28", 1)).isEmpty();
        assertThat(onTheWall("59 59 1 * * *", BERLIN, "2027-03-28", 1)).containsExactly("28 Mar 01:59 +01:00");
        assertThat(onTheWall("0 0 3 * * *", BERLIN, "2027-03-28", 1)).containsExactly("28 Mar 03:00 +02:00");
        assertThat(onTheWall("0 0 2 * * *", BERLIN, "2027-10-31", 1)).hasSize(2);
        assertThat(onTheWall("0 0 3 * * *", BERLIN, "2027-10-31", 1)).containsExactly("31 Oct 03:00 +01:00");
    }

    /**
     * For this one it's just what one would want: the day has an hour less or an hour more, and there are always thirty minutes from one run to the
     * next. A rule that makes up for the missing 2:30, or that leaves out the second one, would be wrong here.
     */
    @Test
    void aJobEveryHalfHourGoesOnEveryHalfHour() {
        assertThat(onTheWall("0 */30 * * * *", BERLIN, "2027-03-28", 1)).hasSize(46)
                .containsSequence("28 Mar 01:30 +01:00", "28 Mar 03:00 +02:00");
        assertThat(onTheWall("0 */30 * * * *", BERLIN, "2027-10-31", 1)).hasSize(50)
                .containsSequence("31 Oct 02:30 +02:00", "31 Oct 02:00 +01:00", "31 Oct 02:30 +01:00", "31 Oct 03:00 +01:00");

        List<Instant> allYear = dueTimes("0 */30 * * * *", BERLIN, "2027-01-01", 365);
        assertThat(allYear).hasSize(365 * 48);
        for (int i = 1; i < allYear.size(); i++) {
            assertThat(Duration.between(allYear.get(i - 1), allYear.get(i))).isEqualTo(Duration.ofMinutes(30));
        }
    }

    /** What to do about it: a time zone without summer time, or an hour that is there once every day. */
    @ParameterizedTest
    @CsvSource({"0 30 2 * * *, UTC", "0 30 2 * * *, Asia/Kolkata", "0 30 4 * * *, Europe/Berlin", "0 30 0 * * *, Europe/Berlin"})
    void aDailyJobThatRunsOnceEveryDay(String expression, String timezone) {
        List<Instant> allYear = dueTimes(expression, timezone, "2027-01-01", 365);

        assertThat(allYear.stream().map(time -> time.atZone(ZoneId.of(timezone)).toLocalDate()).distinct()).hasSize(365);
        assertThat(allYear).hasSize(365);
    }

    @ParameterizedTest
    @CsvSource({"UTC, 2027-03-28", "UTC, 2027-10-31", "Asia/Kolkata, 2027-03-28", "Asia/Kolkata, 2027-10-31"})
    void withoutSummerTimeADayHas48HalfHours(String timezone, String day) {
        assertThat(onTheWall("0 */30 * * * *", timezone, day, 1)).hasSize(48).doesNotHaveDuplicates();
    }

    /**
     * The same with everything there is: the scheduler, next_run_at in the database, and the runs it writes down. On days that have been, because
     * the database's clock can't be set: in 2026 the clocks changed on 29 March and on 25 October. PostgreSQL says which day it was in Berlin, with time
     * zone rules of its own.
     */
    @Test
    void theSchedulerDoesTheSame() {
        TestDatabase database = TestDatabase.createMigrated();
        JdbcClient jdbc = JdbcClient.create(database.dataSource());
        jdbc.sql("INSERT INTO queues (name) VALUES ('q')").update();
        jdbc.sql("""
                INSERT INTO schedules (name, cron_expr, timezone, queue, job_type, grace_seconds, next_run_at)
                VALUES ('daily', '0 30 2 * * *', 'Europe/Berlin', 'q', 't', 2000000000, '2026-03-28 00:00+00')""").update(); // it's never too late

        try (Scheduler _ = Scheduler.start(database.dataSource(), new SpringCron())) {
            await().until(() -> jdbc.sql("SELECT count(*) FROM schedule_runs WHERE scheduled_for > '2026-11-01'").query(Long.class).single() > 0);
        }

        assertThat(jdbc.sql("""
                SELECT day::date || ': ' || count(r.job_id) || coalesce(' at ' || string_agg(to_char(scheduled_for AT TIME ZONE 'UTC', 'HH24:MI'), ' and '
                       ORDER BY scheduled_for), '')
                FROM generate_series('2026-03-28'::timestamp, '2026-10-31', '1 day') AS day
                LEFT JOIN schedule_runs r ON (r.scheduled_for AT TIME ZONE 'Europe/Berlin')::date = day::date
                GROUP BY day HAVING count(r.job_id) <> 1 ORDER BY day""").query(String.class).list())
                .as("every day once, except for these").containsExactly("2026-03-29: 0", "2026-10-25: 2 at 00:30 and 01:30");
    }

    private static List<String> onTheWall(String expression, String timezone, String day, int days) {
        return dueTimes(expression, timezone, day, days).stream().map(time -> ON_THE_WALL.format(time.atZone(ZoneId.of(timezone)))).toList();
    }

    /**
     * All of them from midnight on, as the scheduler finds them: it keeps a moment, without a time zone, and asks for the first due time that
     * isn't before it.
     */
    private static List<Instant> dueTimes(String expression, String timezone, String day, int days) {
        ZoneId zone = ZoneId.of(timezone);
        CronTimes times = new SpringCron().parse(expression, zone);
        ZonedDateTime midnight = LocalDate.parse(day).atStartOfDay(zone);
        Instant end = midnight.plusDays(days).toInstant();
        List<Instant> found = new ArrayList<>();
        for (Instant time = times.next(midnight.toInstant().minusNanos(1)); time.isBefore(end); time = times.next(time)) {
            assertThat(times.next(time.minusNanos(1))).as("asked again, it's the same").isEqualTo(time);
            found.add(time);
        }
        return found;
    }
}
