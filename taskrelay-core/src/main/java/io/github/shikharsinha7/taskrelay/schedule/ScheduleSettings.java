package io.github.shikharsinha7.taskrelay.schedule;

import io.github.shikharsinha7.taskrelay.JobSpec;

/**
 * What a schedule should be like. To change one, whatever is null stays as it is. A new one gets the default for it, except for the
 * name, the expression and the type, which it has to have.
 *
 * @param name            1 to 200 characters. No two schedules have the same
 * @param cronExpr        in the words of the {@link CronParser}. In taskrelay-app: six fields, seconds first, such as {@code 0 30 9 * * MON-FRI}
 * @param timezone        whose clocks the expression means, UTC by default. Where they change for summer, an hour is missing on one day and
 *                        comes twice on another. What becomes of a job at that hour is up to the {@link CronParser}. In taskrelay-app it
 *                        doesn't run on the one day and runs twice on the other. For a daily job that has to run once, take UTC or another hour
 * @param queue           "default" by default
 * @param jobType         names the handler that will run the jobs
 * @param payload         JSON for the handler, the same for every job. {@code {}} by default
 * @param missedRunPolicy {@link MissedRunPolicy#SKIP_TO_LATEST} by default
 * @param catchUpLimit    for {@link MissedRunPolicy#CATCH_UP}: how many jobs at most after an outage, 1 to 1,000, 10 by default
 * @param graceSeconds    how far the schedule may be behind before the policy counts, 60 by default. {@link MissedRunPolicy} says more
 * @param enabled         true by default. Switched off, it's never due, but it can still be triggered by hand
 */
public record ScheduleSettings(String name, String cronExpr, String timezone, String queue, String jobType, String payload,
        MissedRunPolicy missedRunPolicy, Integer catchUpLimit, Integer graceSeconds, Boolean enabled) {

    public static final int MAX_CATCH_UP = 1000;

    public ScheduleSettings {
        check(name == null || (!name.isBlank() && name.length() <= JobSpec.MAX_NAME_LENGTH),
                "name must be 1 to " + JobSpec.MAX_NAME_LENGTH + " characters and not blank");
        check(catchUpLimit == null || (catchUpLimit >= 1 && catchUpLimit <= MAX_CATCH_UP),
                "the catch-up limit must be from 1 to " + MAX_CATCH_UP + ", not " + catchUpLimit);
        check(graceSeconds == null || graceSeconds >= 0, "the grace must not be negative");
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The schedule with these changes. */
    Schedule appliedTo(Schedule old) {
        return new Schedule(old.id(), or(name, old.name()), or(cronExpr, old.cronExpr()), or(timezone, old.timezone()), or(queue, old.queue()),
                or(jobType, old.jobType()), or(payload, old.payload()), or(missedRunPolicy, old.missedRunPolicy()),
                or(catchUpLimit, old.catchUpLimit()), or(graceSeconds, old.graceSeconds()), or(enabled, old.enabled()), old.nextRunAt(),
                old.createdAt(), null);
    }

    private static <T> T or(T value, T other) {
        return value == null ? other : value;
    }

    public static final class Builder {

        private String name;
        private String cronExpr;
        private String timezone;
        private String queue;
        private String jobType;
        private String payload;
        private MissedRunPolicy missedRunPolicy;
        private Integer catchUpLimit;
        private Integer graceSeconds;
        private Boolean enabled;

        private Builder() {
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder cronExpr(String expression) {
            this.cronExpr = expression;
            return this;
        }

        public Builder timezone(String timezone) {
            this.timezone = timezone;
            return this;
        }

        public Builder queue(String queue) {
            this.queue = queue;
            return this;
        }

        public Builder jobType(String type) {
            this.jobType = type;
            return this;
        }

        public Builder payload(String json) {
            this.payload = json;
            return this;
        }

        public Builder missedRunPolicy(MissedRunPolicy policy) {
            this.missedRunPolicy = policy;
            return this;
        }

        public Builder catchUpLimit(Integer jobs) {
            this.catchUpLimit = jobs;
            return this;
        }

        public Builder graceSeconds(Integer seconds) {
            this.graceSeconds = seconds;
            return this;
        }

        public Builder enabled(Boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public ScheduleSettings build() {
            return new ScheduleSettings(name, cronExpr, timezone, queue, jobType, payload, missedRunPolicy, catchUpLimit, graceSeconds, enabled);
        }
    }
}
