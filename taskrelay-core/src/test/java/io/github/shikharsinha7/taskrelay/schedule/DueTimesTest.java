package io.github.shikharsinha7.taskrelay.schedule;

import static io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy.CATCH_UP;
import static io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy.IGNORE;
import static io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy.SKIP_TO_LATEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.schedule.DueTimes.Skipped;
import io.github.shikharsinha7.taskrelay.support.TestCron;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** The three policies as a table. It's always half a second after noon, and the schedule was last looked after some time before. */
class DueTimesTest {

    private static final Instant NOON = Instant.parse("2027-01-12T12:00:00Z");
    private static final Instant NOW = NOON.plusMillis(500);

    private static final CronTimes EVERY_SECOND = TestCron.every(Duration.ofSeconds(1));
    private static final CronTimes EVERY_HOUR = TestCron.every(Duration.ofHours(1));

    /**
     * "behind" is the age of the oldest due time at noon, in seconds, and so is every other time in here. Of a schedule that fires every
     * second, the due times are behind, behind-1, ..., 1, 0. NOW is half a second later, so a due time that is 60 at noon is 60.5 old.
     */
    @ParameterizedTest(name = "{0}, limit {1}, grace {2}, {3} s behind: {5} run from {4} on, {6} skipped")
    @CsvSource({
            // policy, limit, grace, behind, | oldest that runs, how many run, how many are skipped
            // Just late: everything runs, whatever the policy.
            "SKIP_TO_LATEST, 10, 60,      0,      0,   1,       0",
            "SKIP_TO_LATEST, 10, 60,      1,      1,   2,       0",
            "SKIP_TO_LATEST, 10, 60,     59,     59,  60,       0",
            "CATCH_UP,        1, 60,     59,     59,  60,       0",
            "IGNORE,         10, 60,     59,     59,  60,       0",
            // One second more, and it was an outage. The policy is for all of it, the last minute too.
            "SKIP_TO_LATEST, 10, 60,     60,      0,   1,      60",
            "CATCH_UP,       10, 60,     60,      9,  10,      51",
            "IGNORE,         10, 60,     60,     59,  60,       1",
            // An hour, a week. The number of jobs doesn't grow with the outage.
            "SKIP_TO_LATEST, 10, 60,   3600,      0,   1,    3600",
            "SKIP_TO_LATEST, 10, 60, 604800,      0,   1,  604800",
            "CATCH_UP,       10, 60, 604800,      9,  10,  604791",
            "IGNORE,         10, 60, 604800,     59,  60,  604741",
            // More room than there are due times.
            "CATCH_UP,       90, 60,     70,     70,  71,       0",
            // A grace below 5 is 5. With 0 and IGNORE nothing would ever run.
            "IGNORE,         10,  0,      0,      0,   1,       0",
            "IGNORE,         10,  0,      4,      4,   5,       0",
            "IGNORE,         10,  0,      5,      4,   5,       1",
            "SKIP_TO_LATEST, 10,  0,      4,      4,   5,       0",
            "SKIP_TO_LATEST, 10,  4,      5,      0,   1,       5",
            "SKIP_TO_LATEST, 10,  6,      5,      5,   6,       0"})
    void everySecond(MissedRunPolicy policy, int limit, int grace, long behind, long oldest, int run, long skipped) {
        DueTimes due = DueTimes.of(EVERY_SECOND, policy, limit, grace, before(behind), NOW);

        assertThat(due.toRun()).isEqualTo(LongStream.range(0, run).mapToObj(i -> before(oldest - i)).toList());
        assertThat(due.toRun().getLast()).as("the newest one is always among them").isEqualTo(NOON);
        assertThat(due.skipped()).isEqualTo(skipped == 0 ? null : new Skipped(before(behind), before(oldest + 1), skipped));
        assertThat(due.next()).isEqualTo(NOON.plusSeconds(1));
    }

    /** At noon nothing is late yet. At a quarter past twelve the noon run is late, and three hours of an outage are three due times and that one. */
    @Test
    void everyHour() {
        Instant quarterPast = NOON.plusSeconds(900);
        Instant nine = NOON.minus(Duration.ofHours(3));
        Skipped untilEleven = new Skipped(nine, NOON.minus(Duration.ofHours(1)), 3L);
        Instant one = NOON.plus(Duration.ofHours(1));

        assertThat(DueTimes.of(EVERY_HOUR, SKIP_TO_LATEST, 10, 60, NOON, NOW)).isEqualTo(new DueTimes(List.of(NOON), null, one));
        assertThat(DueTimes.of(EVERY_HOUR, SKIP_TO_LATEST, 10, 60, nine, quarterPast)).isEqualTo(new DueTimes(List.of(NOON), untilEleven, one));
        assertThat(DueTimes.of(EVERY_HOUR, CATCH_UP, 10, 60, nine, quarterPast)).isEqualTo(new DueTimes(
                List.of(nine, NOON.minus(Duration.ofHours(2)), NOON.minus(Duration.ofHours(1)), NOON), null, one));
        assertThat(DueTimes.of(EVERY_HOUR, IGNORE, 10, 1000, nine, quarterPast)).isEqualTo(new DueTimes(List.of(NOON), untilEleven, one));
        assertThat(DueTimes.of(EVERY_HOUR, IGNORE, 10, 60, nine, quarterPast)).as("the noon run is too old as well")
                .isEqualTo(new DueTimes(List.of(), new Skipped(nine, NOON, 4L), one));
    }

    /** Exactly as old as the grace is still in time. */
    @ParameterizedTest
    @EnumSource
    void theGraceIncludesItsLastMoment(MissedRunPolicy policy) {
        Instant due = before(60);

        assertThat(DueTimes.of(EVERY_SECOND, policy, 1, 60, due, NOON).toRun()).hasSize(61);
        assertThat(DueTimes.of(EVERY_SECOND, policy, 1, 60, due, NOON.plusNanos(1_000)).skipped()).isNotNull();
        assertThat(DueTimes.of(EVERY_SECOND, IGNORE, 1, 60, before(61), NOON).toRun()).as("in an outage too").hasSize(61);
    }

    /** Then the rest is still due, and the next step takes it. The policy holds for all of them together. */
    @Test
    void aHundredAtOnceAtMostAndTheRestIsStillDue() {
        assertThat(inSteps(SKIP_TO_LATEST, 10, 500, 300)).as("late").isEqualTo("100 100 100 1, skipped 0");
        assertThat(inSteps(CATCH_UP, 250, 60, 5000)).isEqualTo("100 100 50, skipped 4751");
        assertThat(inSteps(CATCH_UP, 1000, 5, 604_800)).isEqualTo("100 100 100 100 100 100 100 100 100 100, skipped 603801");
        assertThat(inSteps(IGNORE, 10, 250, 5000)).isEqualTo("100 100 50, skipped 4751");
        assertThat(inSteps(SKIP_TO_LATEST, 10, 60, 5000)).isEqualTo("1, skipped 5000");
    }

    private static String inSteps(MissedRunPolicy policy, int limit, int grace, long behind) {
        StringBuilder steps = new StringBuilder();
        long skipped = 0;
        Instant next = before(behind);
        while (!next.isAfter(NOW)) {
            DueTimes due = DueTimes.of(EVERY_SECOND, policy, limit, grace, next, NOW);
            steps.append(due.toRun().size()).append(' ');
            skipped += due.skipped() == null ? 0 : due.skipped().count();
            next = due.next();
        }
        return steps.toString().strip() + ", skipped " + skipped;
    }

    @Test
    void nothingIsDueYet() {
        assertThat(DueTimes.of(EVERY_HOUR, CATCH_UP, 10, 60, NOON.plusSeconds(3600), NOW))
                .isEqualTo(new DueTimes(List.of(), null, NOON.plusSeconds(3600)));
    }

    /** Somebody has changed next_run_at, or the expression, with SQL. Only what the expression says is a due time. */
    @Test
    void aTimeThatIsNoDueTimeIsNotRun() {
        assertThat(DueTimes.of(EVERY_HOUR, SKIP_TO_LATEST, 10, 60, NOON.minusSeconds(100), NOW))
                .isEqualTo(new DueTimes(List.of(NOON), null, NOON.plusSeconds(3600)));
        assertThat(DueTimes.of(EVERY_HOUR, SKIP_TO_LATEST, 10, 60, NOON.plusMillis(1), NOW))
                .isEqualTo(new DueTimes(List.of(), null, NOON.plusSeconds(3600)));
    }

    @Test
    void anExpressionWithoutANextTimeIsAnError() {
        assertThatIllegalArgumentException().isThrownBy(() -> DueTimes.of(after -> null, SKIP_TO_LATEST, 10, 60, NOON, NOW))
                .withMessageContaining("no due time after");
    }

    /**
     * A thousand years behind, for example because somebody has typed one digit wrong. Finding what runs takes a few steps, and
     * counting ends at a million.
     */
    @Test
    void theWorkDoesNotGrowWithTheOutage() {
        AtomicLong steps = new AtomicLong();
        CronTimes counting = after -> {
            if (steps.incrementAndGet() > DueTimes.MOST_COUNTED + 10_000) {
                throw new AssertionError("too many steps, and it would go on for hours");
            }
            return EVERY_SECOND.next(after);
        };
        Instant longAgo = Instant.parse("1027-01-12T12:00:00Z");

        DueTimes due = DueTimes.of(counting, CATCH_UP, 1000, 60, longAgo, NOW);

        assertThat(due.toRun()).hasSize(100).startsWith(before(999));
        assertThat(due.skipped()).as("too many to count").isEqualTo(new Skipped(longAgo, before(1000), null));
    }

    /** Sixty of them in one minute of the day and then none until tomorrow: what cron makes of "* 0 0 * * *". */
    @Test
    void theNewestOnesAreFoundThoughTheyAreUnevenlySpread() {
        CronTimes oneMinuteADay = after -> {
            Instant next = after.plusNanos(1_000_000_000 - after.getNano());
            long second = Math.floorMod(next.getEpochSecond(), 86_400);
            return second < 60 ? next : next.plusSeconds(86_400 - second);
        };
        Instant midnight = Instant.parse("2027-01-12T00:00:00Z");

        DueTimes due = DueTimes.of(oneMinuteADay, CATCH_UP, 70, 60, midnight.minus(Duration.ofDays(30)), NOW);

        assertThat(due.toRun()).hasSize(70).startsWith(midnight.minus(Duration.ofDays(1)).plusSeconds(50)).endsWith(midnight.plusSeconds(59));
        assertThat(due.skipped().count()).isEqualTo(31 * 60 - 70);
        assertThat(due.next()).isEqualTo(midnight.plus(Duration.ofDays(1)));
    }

    private static Instant before(long secondsBeforeNoon) {
        return NOON.minusSeconds(secondsBeforeNoon);
    }
}
