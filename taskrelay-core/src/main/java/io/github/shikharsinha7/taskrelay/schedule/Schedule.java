package io.github.shikharsinha7.taskrelay.schedule;

import java.time.Instant;

/**
 * A schedule as it is in the database at one moment.
 *
 * @param nextRunAt the next due time. If it's in the past, the schedulers haven't come to it yet, or it has a problem. It means nothing while
 *                  the schedule is switched off
 * @param problem   null if all is well. Otherwise the schedulers can't deal with this one, and this says why. {@link ScheduleAdmin} lets
 *                  nobody create such a schedule, but SQL does
 */
public record Schedule(long id, String name, String cronExpr, String timezone, String queue, String jobType, String payload,
        MissedRunPolicy missedRunPolicy, int catchUpLimit, int graceSeconds, boolean enabled, Instant nextRunAt, Instant createdAt,
        String problem) {

    Schedule withProblem(String problem) {
        return new Schedule(id, name, cronExpr, timezone, queue, jobType, payload, missedRunPolicy, catchUpLimit, graceSeconds, enabled,
                nextRunAt, createdAt, problem);
    }
}
