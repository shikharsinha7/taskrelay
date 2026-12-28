package io.github.shikharsinha7.taskrelay.background;

import io.github.shikharsinha7.taskrelay.metrics.Guarded;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.sql.Statements.FinishedJob;
import io.github.shikharsinha7.taskrelay.sql.Statements.PurgedBatch;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deletes what nobody needs any more: jobs that succeeded or were cancelled long ago, old runs of cron schedules, and the rows of workers
 * that are long gone. Dead jobs stay until somebody replays or deletes them.
 *
 * <p>Every process can run one, and none of them is the leader. Two that look at the same moment step over each other's rows. A round
 * begins every ten minutes, and works in batches until nothing is left, each batch in a transaction of its own. So it never falls
 * behind, however many jobs there are, and it never holds many locks.
 *
 * <p><b>With a job its enqueue key is forgotten.</b> So {@code keepJobs} is also how long a repeated request is recognised after its job has
 * finished.
 *
 * <p><b>A job that can't be deleted</b> stops nobody else. If another table refers to it with a foreign key that forbids it, it's kept. If the
 * database refuses for another reason, the batch gets smaller and smaller until the job is alone, and then it's stepped over. What was
 * kept, and why, is in the log and in {@link #kept()}.
 */
public final class Purge implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Purge.class);

    public static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(10);

    /** A shorter time could delete a job while somebody still has to hear about it, or a run of a schedule in the second it's in. */
    public static final Duration SHORTEST_TIME_TO_KEEP = Duration.ofMinutes(1);

    /** Each schedule keeps this many of its runs, however old they are, or a monthly one would have no history. */
    static final int RUNS_KEPT = 100;

    private static final Duration KEEP_WORKERS = Duration.ofDays(1);

    /** Takes about a tenth of a second. */
    private static final int ROWS_PER_BATCH = 5000;

    /** Each of them costs a statement that fails. With so many, something else is wrong, and the next round tries again. */
    private static final int MOST_REFUSED = 1000;

    private final QueueDatabase database;
    private final Duration keepJobs;
    private final Duration keepRuns;
    private final Duration interval;
    private final int rowsPerBatch;
    private final QueueEvents events;
    private Loop loop;

    /** What is left to do in this round. */
    private final Deque<Chore> left = new ArrayDeque<>();
    /** The last job that was dealt with in this round, deleted or not. Null at its beginning. */
    private FinishedJob after;
    private int batchSize;
    private Kept keptSoFar;
    private volatile Kept kept = Kept.NOTHING;

    /**
     * Needs one connection of the pool. Runs until it's closed, and begins with the first round at once.
     *
     * @param keepJobs how long a job stays after it has succeeded or was cancelled
     * @param keepRuns how long the run of a schedule stays after it was due
     */
    public static Purge start(DataSource dataSource, Duration keepJobs, Duration keepRuns, Duration interval) {
        return start(dataSource, keepJobs, keepRuns, interval, QueueEvents.NONE);
    }

    /** @param events hears of what was deleted */
    public static Purge start(DataSource dataSource, Duration keepJobs, Duration keepRuns, Duration interval, QueueEvents events) {
        for (Duration time : List.of(keepJobs, keepRuns)) {
            if (time.compareTo(SHORTEST_TIME_TO_KEEP) < 0) {
                throw new IllegalArgumentException("finished jobs and old runs have to be kept for a minute at least, not for " + time);
            }
        }
        Purge purge = new Purge(new QueueDatabase(dataSource), keepJobs, keepRuns, interval, ROWS_PER_BATCH, Guarded.of(events));
        log.info("finished jobs are deleted after {}, runs of schedules after {}", keepJobs, keepRuns);
        purge.loop = Loop.start("purge", purge::step);
        return purge;
    }

    /** Doesn't start. For tests, which take the steps themselves. */
    Purge(QueueDatabase database, Duration keepJobs, Duration keepRuns, Duration interval, int rowsPerBatch, QueueEvents events) {
        this.database = database;
        this.keepJobs = keepJobs;
        this.keepRuns = keepRuns;
        this.interval = interval;
        this.rowsPerBatch = rowsPerBatch;
        this.events = events;
    }

    /** Old jobs that the last whole round couldn't delete. */
    public Kept kept() {
        return kept;
    }

    /**
     * @param inUse   another table refers to them
     * @param refused the database refused for another reason
     * @param because the tables, or the first of the other reasons. Null if there is nothing
     */
    public record Kept(long inUse, long refused, String because) {

        static final Kept NOTHING = new Kept(0, 0, null);

        public long jobs() {
            return inUse + refused;
        }

        private Kept plus(PurgedBatch batch) {
            return batch.inUse() == 0 ? this : new Kept(inUse + batch.inUse(), refused, because == null ? "used by " + batch.usedBy() : because);
        }

        private Kept plusRefused(FinishedJob job, SQLException e) {
            return new Kept(inUse, refused + 1, because == null || refused == 0 ? "job " + job.id() + ": " + e.getMessage() : because);
        }
    }

    /** One batch of one kind of row. Returns how long to wait before the next step: not at all, until the round is over. */
    Duration step() {
        if (left.isEmpty()) {
            left.addAll(List.of(this::jobs, this::runs, this::workers));
            after = null;
            batchSize = rowsPerBatch;
            keptSoFar = Kept.NOTHING;
        }
        Chore chore = left.remove();
        try {
            if (database.run(chore::batch)) {
                left.addFirst(chore);
            }
        } catch (SQLException e) { // its turn is over. The others have theirs, and in the next round it's tried again
            log.warn("the purge has failed and goes on in {}: {}", interval, e.toString());
        }
        return left.isEmpty() ? interval : Duration.ZERO;
    }

    /** The oldest first. Returns whether there may be more. */
    private boolean jobs(Statements sql, Connection connection) throws SQLException {
        int size = batchSize;
        List<FinishedJob> jobs = sql.findFinished(connection, keepJobs, after, size);
        if (!jobs.isEmpty()) {
            try {
                PurgedBatch batch = sql.purgeFinished(connection, jobs, keepJobs);
                events.purged(batch.deleted(), 0, 0);
                keptSoFar = keptSoFar.plus(batch);
                batchSize = Math.min(2 * size, rowsPerBatch);
            } catch (SQLException e) {
                if (!isAboutTheJobs(e)) {
                    throw e;
                }
                if (jobs.size() > 1) {
                    batchSize = jobs.size() / 2;
                    return true; // the same jobs again, but fewer
                }
                keptSoFar = keptSoFar.plusRefused(jobs.getFirst(), e);
            }
            after = jobs.getLast();
        }
        if (jobs.size() == size && keptSoFar.refused() < MOST_REFUSED) {
            return true;
        }
        tellWhatWasKept();
        return false;
    }

    /** Once, and again when the reason is another one. The number changes all the time. */
    private void tellWhatWasKept() {
        if (keptSoFar.because() != null && !keptSoFar.because().equals(kept.because())) {
            log.warn("{} old job(s) can't be deleted and are kept, {}", keptSoFar.jobs(), keptSoFar.because());
        }
        kept = keptSoFar;
    }

    private boolean runs(Statements sql, Connection connection) throws SQLException {
        int deleted = sql.purgeRuns(connection, keepRuns, RUNS_KEPT, rowsPerBatch);
        events.purged(0, deleted, 0);
        return deleted == rowsPerBatch;
    }

    private boolean workers(Statements sql, Connection connection) throws SQLException {
        events.purged(0, 0, sql.purgeWorkers(connection, KEEP_WORKERS));
        return false;
    }

    /**
     * Whether a smaller batch without the job that is to blame could work: a foreign key or a trigger refuses it, it's locked, or the batch takes
     * too long. After any other error, say because the database is gone, the next batch would fail as well.
     */
    private static boolean isAboutTheJobs(SQLException e) {
        String state = String.valueOf(e.getSQLState());
        return state.startsWith("23") || state.startsWith("P0") || state.startsWith("40") || state.equals("55P03") || state.equals("57014");
    }

    /** Lets the batch it's at finish. */
    @Override
    public void close() {
        loop.close();
    }

    private interface Chore {
        boolean batch(Statements sql, Connection connection) throws SQLException;
    }
}
