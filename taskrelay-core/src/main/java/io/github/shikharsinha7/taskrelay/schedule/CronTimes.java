package io.github.shikharsinha7.taskrelay.schedule;

import java.time.Instant;

/** The due times of one cron expression in one time zone. */
@FunctionalInterface
public interface CronTimes {

    /** The first due time after this moment, never the moment itself. Null if there is none, as for the 30th of February. */
    Instant next(Instant after);
}
