package io.github.shikharsinha7.taskrelay.schedule;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.metrics.Guarded;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements.DueSchedule;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns due times into jobs. Every process can run one, and none of them is the leader. A row lock keeps them off the same schedule,
 * and should two of them get to the same due time after all, the primary key of {@code schedule_runs} lets only one of them create the
 * job. So there is nobody to elect, and nobody whose silence has to be noticed.
 *
 * <p>Each schedule is dealt with in a transaction of its own: write down which due times run and which are skipped, enqueue the jobs,
 * and move {@code next_run_at} on. Either all of that has happened or nothing, and then the next one who looks does it.
 *
 * <p><b>A schedule that can't be dealt with</b>, say because somebody has written {@code '61 * * * * *'} into the table, stops nobody
 * else. It stays as it is, enabled and overdue, and is tried again every second. It isn't switched off, because that isn't up to
 * one process: during a deploy an old version may not understand what a new one has written. To see such a schedule: the log says
 * once what's wrong with it, {@link Schedule#problem} says it too, and {@code v_overdue_schedules} in scripts/verify.sql finds it.
 *
 * <p>The time is always the database's, so it doesn't matter whose clock is wrong.
 */
public final class Scheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Scheduler.class);

    /** Cron counts in seconds, so looking more often wouldn't help, and looking less often would be late. */
    private static final Duration INTERVAL = Duration.ofSeconds(1);

    private final QueueDatabase database;
    private final CronParser cron;
    private final QueueEvents events;
    private Loop loop;

    private DueSchedule current;
    /** What this step has written down, to be told once it's committed. */
    private int ran;
    private int gaps;
    /** The schedules that have failed in this round, and why. They are stepped over until all others had their turn. */
    private Map<Long, String> failed = new HashMap<>();
    private Map<Long, String> failedInTheLastRound = Map.of();

    /** Needs one connection of the pool. Runs until it's closed. */
    public static Scheduler start(DataSource dataSource, CronParser cron) {
        return start(dataSource, cron, QueueEvents.NONE);
    }

    /** @param events hears of every due time that got its job, and of every gap */
    public static Scheduler start(DataSource dataSource, CronParser cron, QueueEvents events) {
        Scheduler scheduler = new Scheduler(new QueueDatabase(dataSource), cron, Guarded.of(events));
        scheduler.loop = Loop.start("scheduler", scheduler::step);
        return scheduler;
    }

    /** Doesn't start. For tests, which take the steps themselves. */
    Scheduler(QueueDatabase database, CronParser cron, QueueEvents events) {
        this.database = database;
        this.cron = cron;
        this.events = events;
    }

    /** Deals with the schedule that has been due for the longest time. Returns how long to wait before the next step. */
    Duration step() throws SQLException {
        current = null;
        ran = 0;
        gaps = 0;
        try {
            DueTimes due = database.inTransaction(this::dealWithTheOldest);
            if (due != null) {
                for (int i = 0; i < ran; i++) {
                    events.scheduleRan();
                }
                for (int i = 0; i < gaps; i++) {
                    events.scheduleSkipped();
                }
                tellWhatWasSkipped(due);
                return Duration.ZERO; // and the next one at once
            }
        } catch (Throwable e) {
            if (current == null) {
                throw e; // no schedule is to blame. The loop waits a moment and goes on
            }
            giveUpForNow(e);
            return Duration.ZERO;
        }
        failedInTheLastRound = failed;
        failed = new HashMap<>();
        return INTERVAL;
    }

    /** Null if none is due. */
    private DueTimes dealWithTheOldest(Statements sql, Connection connection) throws SQLException {
        current = sql.scheduleDue(connection, failed.keySet()).orElse(null);
        if (current == null) {
            return null;
        }
        Meaning meaning = Meaning.of(cron, current.cronExpr(), current.timezone(), current.queue(), current.jobType(), current.payload());
        DueTimes due = DueTimes.of(meaning.times(), current.policy(), current.catchUpLimit(), current.graceSeconds(), current.nextRunAt(),
                current.now());

        if (due.skipped() != null) {
            recordGap(sql, connection, due.skipped(), meaning.times());
        }
        for (Instant time : due.toRun()) {
            if (sql.recordRun(connection, current.id(), time)) { // false: it has run already
                long id = sql.enqueue(connection, meaning.job()).orElseThrow(); // the job has no key that could be taken
                sql.linkRun(connection, current.id(), time, id);
                ran++;
            }
        }
        sql.advanceSchedule(connection, current.id(), due.next());
        return due;
    }

    /** If somebody has triggered the schedule in the second of the first due time, that one has run, and the gap begins with the next. */
    private void recordGap(Statements sql, Connection connection, DueTimes.Skipped gap, CronTimes times) throws SQLException {
        if (sql.recordSkipped(connection, current.id(), gap.first(), gap.last(), gap.count())) {
            gaps++;
            return;
        }
        Instant second = times.next(gap.first());
        if (!second.isAfter(gap.last())
                && sql.recordSkipped(connection, current.id(), second, gap.last(), gap.count() == null ? null : gap.count() - 1)) {
            gaps++;
        }
    }

    private void tellWhatWasSkipped(DueTimes due) {
        if (due.skipped() != null) {
            log.warn("schedule {} \"{}\" was behind. Policy {}: {} due time(s) skipped, from {} to {}", current.id(), current.name(),
                    current.policy(), due.skipped().count() == null ? "more than " + DueTimes.MOST_COUNTED : due.skipped().count(),
                    due.skipped().first(), due.skipped().last());
        }
    }

    /** Written to the log once, and not every second. */
    private void giveUpForNow(Throwable e) {
        String reason = e.toString();
        failed.put(current.id(), reason);
        if (!reason.equals(failedInTheLastRound.get(current.id()))) {
            log.warn("schedule {} \"{}\" can't be dealt with. It stays due, and is tried again every second", current.id(), current.name(), e);
        }
    }

    /** Lets the schedule it's at finish. */
    @Override
    public void close() {
        loop.close();
    }
}
