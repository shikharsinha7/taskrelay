package io.github.shikharsinha7.taskrelay.app;

import io.github.shikharsinha7.taskrelay.schedule.CronParser;
import io.github.shikharsinha7.taskrelay.schedule.CronTimes;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import org.springframework.scheduling.support.CronExpression;

/**
 * Lends the core Spring's cron arithmetic: six fields, seconds first, or a macro such as {@code @daily}.
 *
 * <p>An expression means what the clock on the wall shows. In a time zone with summer time, a daily job at half past two doesn't run on the
 * day in spring that has no such time, and runs twice on the day in autumn that has two. DaylightSavingTest has all the cases.
 */
final class SpringCron implements CronParser {

    @Override
    public CronTimes parse(String expression, ZoneId zone) {
        CronExpression cron = CronExpression.parse(expression);
        return after -> {
            ZonedDateTime next = cron.next(after.atZone(zone));
            return next == null ? null : next.toInstant();
        };
    }
}
