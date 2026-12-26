package io.github.shikharsinha7.taskrelay.support;

import io.github.shikharsinha7.taskrelay.schedule.CronParser;
import io.github.shikharsinha7.taskrelay.schedule.CronTimes;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

/**
 * Stands in for real cron, which the core doesn't have. "every PT1H" is due at each full hour of the clocks in the time zone, "never" at no time,
 * and nothing else is an expression. What real cron does is tested in taskrelay-app.
 */
public final class TestCron implements CronParser {

    @Override
    public CronTimes parse(String expression, ZoneId zone) {
        if (expression.equals("never")) {
            return after -> null;
        }
        if (!expression.startsWith("every ")) {
            throw new IllegalArgumentException("not a cron expression: " + expression);
        }
        CronTimes inUtc = every(Duration.parse(expression.substring("every ".length())));
        Duration ahead = Duration.ofSeconds(zone.getRules().getOffset(Instant.EPOCH).getTotalSeconds());
        return after -> inUtc.next(after.plus(ahead)).minus(ahead);
    }

    /** At the multiples of this many seconds since 1970. */
    public static CronTimes every(Duration interval) {
        long step = interval.toSeconds();
        return after -> Instant.ofEpochSecond((Math.floorDiv(after.getEpochSecond(), step) + 1) * step);
    }
}
