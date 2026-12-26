package io.github.shikharsinha7.taskrelay.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.schedule.CronTimes;
import java.time.Instant;
import java.time.ZoneId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What the core expects of cron, from the one it gets here. Daylight saving has a test of its own. */
class SpringCronTest {

    private static final Instant NOON = Instant.parse("2027-01-12T12:00:00Z");

    @Test
    void theHoursAreThoseOfTheTimeZone() {
        assertThat(times("0 30 9 * * *", "Asia/Kolkata").next(NOON)).isEqualTo("2027-01-13T04:00:00Z");
        assertThat(times("0 30 9 * * *", "UTC").next(NOON)).isEqualTo("2027-01-13T09:30:00Z");
        assertThat(times("@daily", "UTC").next(NOON)).isEqualTo("2027-01-13T00:00:00Z");
    }

    /** After a due time comes the next one and not the same again, and the scheduler asks with a nanosecond less to get the same. */
    @Test
    void aDueTimeIsNotAfterItself() {
        CronTimes everySecond = times("* * * * * *", "UTC");

        assertThat(everySecond.next(NOON)).isEqualTo(NOON.plusSeconds(1));
        assertThat(everySecond.next(NOON.minusNanos(1))).isEqualTo(NOON);
        assertThat(everySecond.next(NOON.plusMillis(300))).isEqualTo(NOON.plusSeconds(1));
    }

    @Test
    void aDayThatDoesNotExistHasNoDueTime() {
        assertThat(times("0 0 0 30 2 *", "UTC").next(NOON)).isNull();
    }

    /** The second one has five fields, as in crontab. */
    @ParameterizedTest
    @ValueSource(strings = {"", "0 2 * * *", "61 * * * * *", "* * * * * MOON", "every day"})
    void whatIsNoCronExpression(String expression) {
        assertThatIllegalArgumentException().isThrownBy(() -> times(expression, "UTC"));
    }

    private static CronTimes times(String expression, String zone) {
        return new SpringCron().parse(expression, ZoneId.of(zone));
    }
}
