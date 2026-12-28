package io.github.shikharsinha7.taskrelay.schedule;

import io.github.shikharsinha7.taskrelay.QueueNotFoundException;
import io.github.shikharsinha7.taskrelay.metrics.Guarded;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.BadData;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Creates, changes and deletes schedules, looks at them, and runs one by hand. One instance can be shared by all threads. The jobs are
 * started by a {@link Scheduler}, in this process or in another one.
 *
 * <p>Whoever changes, triggers or deletes a schedule locks its row first. A scheduler steps over a locked one, and if it was faster, this
 * waits the few milliseconds until it's done. So nobody ever sees half a change.
 */
public final class ScheduleAdmin {

    /** For {@link #runs}. */
    public static final int MAX_RUNS = 1000;

    /** A schedule that fires every second has 86,400 rows a day, and they are deleted in pieces, each in well under a second. */
    private static final int RUNS_DELETED_AT_ONCE = 100_000;

    private static final ScheduleSettings DEFAULTS = ScheduleSettings.builder().timezone("UTC").queue("default").payload("{}")
            .missedRunPolicy(MissedRunPolicy.SKIP_TO_LATEST).catchUpLimit(10).graceSeconds(60).enabled(true).build();

    private final QueueDatabase database;
    private final CronParser cron;
    private final int runsDeletedAtOnce;
    private final QueueEvents events;

    public ScheduleAdmin(DataSource dataSource, CronParser cron) {
        this(dataSource, cron, QueueEvents.NONE);
    }

    /** @param events hears of every schedule that is triggered */
    public ScheduleAdmin(DataSource dataSource, CronParser cron, QueueEvents events) {
        this(new QueueDatabase(dataSource), cron, RUNS_DELETED_AT_ONCE, Guarded.of(events));
    }

    /** For tests. */
    ScheduleAdmin(QueueDatabase database, CronParser cron, int runsDeletedAtOnce, QueueEvents events) {
        this.database = database;
        this.cron = cron;
        this.runsDeletedAtOnce = runsDeletedAtOnce;
        this.events = events;
    }

    /**
     * A new schedule. It's due for the first time at the first time from now on that its expression says.
     *
     * @throws InvalidCronException       if the expression isn't one, or is never due, such as the 30th of February
     * @throws InvalidTimezoneException   if there is no such time zone
     * @throws ScheduleNameTakenException if another one has this name
     * @throws QueueNotFoundException     if there is no such queue
     * @throws IllegalArgumentException   if the name, the expression or the type is missing, or something in it can't be stored
     */
    public Schedule create(ScheduleSettings settings) throws SQLException {
        check(settings.name() != null, "name is missing");
        check(settings.cronExpr() != null, "the cron expression is missing");
        check(settings.jobType() != null, "the type of the jobs is missing");
        Schedule wanted = settings.appliedTo(DEFAULTS.appliedTo(NOTHING));
        CronTimes times = meaningOf(wanted).times();
        return database.inTransaction((sql, connection) -> {
            Instant first = times.next(sql.clock(connection));
            long id = translated(wanted, () -> sql.createSchedule(connection, wanted, first));
            return checked(stored(sql, connection, id));
        });
    }

    private static final Schedule NOTHING = new Schedule(0, null, null, null, null, null, null, null, 0, 0, false, null, null, null);

    /** Every schedule, by name. */
    public List<Schedule> list() throws SQLException {
        return database.run((sql, connection) -> sql.listSchedules(connection, null)).stream().map(this::withItsProblem).toList();
    }

    public Optional<Schedule> find(long id) throws SQLException {
        return database.run((sql, connection) -> sql.listSchedules(connection, id)).stream().map(this::withItsProblem).findFirst();
    }

    /** What became of the newest due times of a schedule, the newest first. Empty if there is no such schedule. */
    public List<ScheduleRun> runs(long id, int limit) throws SQLException {
        check(limit >= 1 && limit <= MAX_RUNS, "limit must be from 1 to " + MAX_RUNS + ", not " + limit);
        return database.run((sql, connection) -> sql.listScheduleRuns(connection, id, limit));
    }

    /**
     * Changes what the settings say, and nothing else.
     *
     * <p>With another expression or time zone, and when it's switched on again, the schedule begins anew: the next due time is the first one
     * from now on. What would have been due in the meantime doesn't run, and no policy asks about it. Every other change leaves the next due
     * time alone, so a schedule that's behind stays behind, and the new settings already count for that.
     *
     * <p>A schedule with a problem can always be switched off. Every other change has to leave one that makes sense.
     *
     * @throws ScheduleNotFoundException if there is no such schedule
     * @see #create for the other exceptions
     */
    public Schedule change(long id, ScheduleSettings changes) throws SQLException {
        return database.inTransaction((sql, connection) -> {
            Schedule old = locked(sql, connection, id);
            Schedule wanted = changes.appliedTo(old);
            boolean onlySwitchedOff = changes.equals(ScheduleSettings.builder().enabled(false).build());
            if (onlySwitchedOff) {
                sql.changeSchedule(connection, wanted, old.nextRunAt());
                return withItsProblem(stored(sql, connection, id));
            }
            CronTimes times = meaningOf(wanted).times();
            boolean anew = !wanted.cronExpr().equals(old.cronExpr()) || !wanted.timezone().equals(old.timezone())
                    || (wanted.enabled() && !old.enabled());
            Instant next = anew ? times.next(sql.clock(connection)) : old.nextRunAt();
            translated(wanted, () -> {
                sql.changeSchedule(connection, wanted, next);
                return null;
            });
            return checked(stored(sql, connection, id));
        });
    }

    /**
     * Runs a schedule now, once, whether it's switched on or not. Its due times don't change.
     *
     * <p>This counts as the run of the second it's in, and a schedule runs once per second at most. If it has run in this second already, at
     * a due time or because somebody else has triggered it, no job is created and the answer is that one's job. If it's the other way
     * round, and a due time comes later in the same second, this was its run.
     *
     * @throws ScheduleNotFoundException if there is no such schedule
     */
    public Triggered trigger(long id) throws SQLException {
        Triggered triggered = database.inTransaction((sql, connection) -> {
            Schedule schedule = locked(sql, connection, id);
            Instant second = sql.clock(connection).truncatedTo(ChronoUnit.SECONDS);
            if (sql.recordRun(connection, id, second)) {
                long job = sql.enqueue(connection, Meaning.job(schedule.queue(), schedule.jobType(), schedule.payload())).orElseThrow();
                sql.linkRun(connection, id, second, job);
                return new Triggered(job, second, false);
            }
            long job = sql.findScheduledJob(connection, id, second)
                    .orElseThrow(() -> new IllegalStateException("schedule " + id + " has run at " + second + ", and the job is gone"));
            return new Triggered(job, second, true);
        });
        if (!triggered.deduplicated()) {
            events.scheduleRan();
        }
        return triggered;
    }

    /**
     * Deletes a schedule and what is written down about its due times. The jobs it has created stay, and those that wait will run.
     *
     * <p>If this fails halfway, a part of the history is gone, and the schedule is still there and goes on as before.
     *
     * @throws ScheduleNotFoundException if there is no such schedule
     */
    public void delete(long id) throws SQLException {
        int deleted;
        do {
            deleted = database.run((sql, connection) -> sql.deleteScheduleRuns(connection, id, runsDeletedAtOnce));
        } while (deleted == runsDeletedAtOnce);
        database.inTransaction((sql, connection) -> {
            locked(sql, connection, id);
            sql.deleteScheduleRuns(connection, id, runsDeletedAtOnce); // those that have come since
            sql.deleteSchedule(connection, id);
            return null;
        });
    }

    private static Schedule locked(Statements sql, Connection connection, long id) throws SQLException {
        return sql.lockSchedule(connection, id).orElseThrow(() -> new ScheduleNotFoundException(id));
    }

    private static Schedule stored(Statements sql, Connection connection, long id) throws SQLException {
        return sql.listSchedules(connection, id).getFirst();
    }

    /**
     * A schedule as PostgreSQL has stored it, which writes JSON with a few more spaces. If that has made the payload too large for a job, this
     * throws, and the transaction is rolled back.
     */
    private Schedule checked(Schedule stored) {
        meaningOf(stored);
        return stored;
    }

    private Meaning meaningOf(Schedule schedule) {
        return Meaning.of(cron, schedule.cronExpr(), schedule.timezone(), schedule.queue(), schedule.jobType(), schedule.payload());
    }

    private Schedule withItsProblem(Schedule schedule) {
        try {
            meaningOf(schedule).times().next(schedule.nextRunAt());
            return schedule;
        } catch (RuntimeException e) {
            return schedule.withProblem(Objects.toString(e.getMessage(), e.toString()));
        }
    }

    private static <T> T translated(Schedule wanted, Change<T> change) throws SQLException {
        try {
            return change.run();
        } catch (SQLException e) {
            if ("23505".equals(e.getSQLState())) {
                throw new ScheduleNameTakenException(wanted.name());
            }
            if ("23503".equals(e.getSQLState())) {
                throw new QueueNotFoundException(wanted.queue());
            }
            if (BadData.isIn(e)) {
                throw BadData.exception(e, "schedule");
            }
            throw e;
        }
    }

    private interface Change<T> {
        T run() throws SQLException;
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }
}
