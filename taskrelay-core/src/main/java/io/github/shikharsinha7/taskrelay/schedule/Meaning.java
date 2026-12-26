package io.github.shikharsinha7.taskrelay.schedule;

import io.github.shikharsinha7.taskrelay.JobSpec;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;

/**
 * What the words in a schedule's row mean: its due times and its job. The scheduler and {@link ScheduleAdmin} both read them here, so what
 * the one accepts, the other can deal with.
 */
record Meaning(CronTimes times, JobSpec job) {

    /**
     * @throws InvalidCronException     if the expression isn't one, or is never due
     * @throws InvalidTimezoneException if there is no such time zone
     * @throws IllegalArgumentException if no job can have this type, queue or payload
     */
    static Meaning of(CronParser cron, String cronExpr, String timezone, String queue, String jobType, String payload) {
        return new Meaning(times(cron, cronExpr, timezone), job(queue, jobType, payload));
    }

    static JobSpec job(String queue, String jobType, String payload) {
        return JobSpec.of(jobType).queue(queue).payload(payload).build();
    }

    private static CronTimes times(CronParser cron, String cronExpr, String timezone) {
        ZoneId zone;
        try {
            zone = ZoneId.of(timezone);
        } catch (DateTimeException e) {
            throw new InvalidTimezoneException(timezone);
        }
        CronTimes times;
        try {
            times = cron.parse(cronExpr, zone);
        } catch (IllegalArgumentException e) {
            throw new InvalidCronException(e.getMessage());
        }
        return after -> next(times, cronExpr, after);
    }

    /** The database has no room for "never", and nobody means it. */
    private static Instant next(CronTimes times, String cronExpr, Instant after) {
        Instant next = times.next(after);
        if (next == null) {
            throw new InvalidCronException("\"" + cronExpr + "\" is never due. Is there such a day?");
        }
        return next;
    }
}
