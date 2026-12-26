package io.github.shikharsinha7.taskrelay.app.api;

import com.fasterxml.jackson.annotation.JsonRawValue;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy;
import io.github.shikharsinha7.taskrelay.schedule.Schedule;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleRun;
import io.github.shikharsinha7.taskrelay.schedule.Triggered;
import java.time.Instant;
import java.util.List;

/** Schedules as the API shows them. In JSON the names have underscores: cronExpr is cron_expr. */
final class ScheduleViews {

    private ScheduleViews() {
    }

    /**
     * A schedule without its payload.
     *
     * @param nextRunAt null while it's switched off
     * @param problem   null if all is well. Otherwise it will never run, and this says why
     */
    record Summary(long id, String name, String cronExpr, String timezone, String queue, String jobType, MissedRunPolicy missedRunPolicy,
            int catchUpLimit, int graceSeconds, boolean enabled, Instant nextRunAt, String problem, Instant createdAt) {
    }

    /** @param payload as PostgreSQL stores it, so spaces and the order of keys may differ from what was sent */
    record Detail(@JsonUnwrapped Summary schedule, @JsonRawValue String payload) {
    }

    /** @param runs the newest ones, the newest first */
    record WithRuns(@JsonUnwrapped Detail schedule, List<Run> runs) {
    }

    /** One due time, or a gap of them that were missed: from {@code scheduledFor} to {@code skippedTo}. */
    record Run(Instant scheduledFor, String outcome, Long jobId, Instant skippedTo, Long skippedCount) {
    }

    record All(List<Summary> schedules) {
    }

    /** The answer to a trigger. */
    record Receipt(long jobId, Instant scheduledFor, boolean deduplicated) {
    }

    private static Summary summary(Schedule schedule) {
        return new Summary(schedule.id(), schedule.name(), schedule.cronExpr(), schedule.timezone(), schedule.queue(), schedule.jobType(),
                schedule.missedRunPolicy(), schedule.catchUpLimit(), schedule.graceSeconds(), schedule.enabled(),
                schedule.enabled() ? schedule.nextRunAt() : null, schedule.problem(), schedule.createdAt());
    }

    static Detail detail(Schedule schedule) {
        return new Detail(summary(schedule), schedule.payload());
    }

    static WithRuns withRuns(Schedule schedule, List<ScheduleRun> runs) {
        return new WithRuns(detail(schedule), runs.stream().map(run ->
                new Run(run.dueTime(), run.outcome(), run.jobId(), run.skippedTo(), run.skippedCount())).toList());
    }

    static All all(List<Schedule> schedules) {
        return new All(schedules.stream().map(ScheduleViews::summary).toList());
    }

    static Receipt receipt(Triggered triggered) {
        return new Receipt(triggered.jobId(), triggered.dueTime(), triggered.deduplicated());
    }
}
