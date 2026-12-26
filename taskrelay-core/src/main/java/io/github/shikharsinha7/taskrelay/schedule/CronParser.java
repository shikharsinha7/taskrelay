package io.github.shikharsinha7.taskrelay.schedule;

import java.time.ZoneId;

/**
 * Reads cron expressions. The core has no cron arithmetic of its own, because that would mean a library, and it has none. The program
 * that embeds it brings one: in taskrelay-app it's Spring's.
 */
@FunctionalInterface
public interface CronParser {

    /**
     * @param zone the expression's hours and days are those of the clocks there
     * @throws IllegalArgumentException if this isn't a cron expression. The message says why, and goes to whoever has written it
     */
    CronTimes parse(String expression, ZoneId zone);
}
