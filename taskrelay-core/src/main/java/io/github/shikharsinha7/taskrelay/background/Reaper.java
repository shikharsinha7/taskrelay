package io.github.shikharsinha7.taskrelay.background;

import io.github.shikharsinha7.taskrelay.metrics.Guarded;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements.ReapedJob;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Takes back the jobs of workers that went silent: every few seconds it looks for running jobs whose lease has run out, and
 * puts them back into the queue or, if they have no attempts left, marks them dead.
 *
 * <p>Every process that has to do with the queue runs one, and there is no leader. Two that look at the same moment step
 * over each other's rows. It works for the whole table, whichever queues its own process serves.
 */
public final class Reaper implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    public static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(5);

    /** After a long outage many leases have run out at once. A pass is limited, so that no transaction gets large. */
    private static final int JOBS_PER_PASS = 500;

    private final QueueDatabase database;
    private final Duration interval;
    private final int jobsPerPass;
    private final QueueEvents events;
    private Loop loop;

    /** A {@link io.github.shikharsinha7.taskrelay.worker.Worker} brings its own. This is for a process without a worker. */
    public static Reaper start(DataSource dataSource, Duration interval) {
        return start(dataSource, interval, QueueEvents.NONE);
    }

    /** @param events hears of every job that is taken back */
    public static Reaper start(DataSource dataSource, Duration interval, QueueEvents events) {
        return start(new QueueDatabase(dataSource), interval, Guarded.of(events));
    }

    /** For a worker. */
    public static Reaper start(QueueDatabase database, Duration interval, QueueEvents events) {
        Reaper reaper = new Reaper(database, interval, JOBS_PER_PASS, events);
        reaper.loop = Loop.start("reaper", reaper::reap);
        return reaper;
    }

    Reaper(QueueDatabase database, Duration interval, int jobsPerPass, QueueEvents events) {
        this.database = database;
        this.interval = interval;
        this.jobsPerPass = jobsPerPass;
        this.events = events;
    }

    /** One pass. Returns how long to wait before the next. */
    Duration reap() throws SQLException {
        List<ReapedJob> jobs = database.run((sql, connection) -> sql.reap(connection, jobsPerPass));
        for (ReapedJob job : jobs) {
            events.leaseExpired(job.queue(), job.type());
            if (job.status().equals("dead")) {
                events.died(job.queue(), job.type());
            }
        }
        if (!jobs.isEmpty()) {
            List<Long> dead = jobs.stream().filter(job -> job.status().equals("dead")).map(ReapedJob::id).toList();
            log.warn("took back {} job(s) from workers that went silent; dead now: {}", jobs.size(), dead);
        }
        return jobs.size() == jobsPerPass ? Duration.ZERO : interval; // a full pass means there may be more
    }

    @Override
    public void close() {
        loop.close();
    }
}
