package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Claims jobs for one worker: as many as it has free slots, never more, because a claimed job uses up its lease whether
 * or not anyone is working on it.
 *
 * <p>Jobs with and without a serialization key are claimed by different statements. The queues take turns to
 * go first, and so do the two kinds, so that no queue and no kind can starve another. Within a kind, a queue's own order
 * holds: priority, then time.
 *
 * <p>Not thread-safe. A worker has one thread that claims.
 */
public final class Claimer {

    private static final Logger log = LoggerFactory.getLogger(Claimer.class);

    private static final String UNIQUE_VIOLATION = "23505";

    /** After losing this many races for keys in one call, leave the keyed jobs to the winners until the next call. */
    private static final int MAX_LOST_RACES = 3;

    private final QueueDatabase database;
    private final String workerId;
    private final List<String> queues;
    private final QueueEvents events;

    private int nextQueue;
    private boolean keyedFirst;

    public Claimer(QueueDatabase database, String workerId, List<String> queues) {
        this(database, workerId, queues, QueueEvents.NONE);
    }

    Claimer(QueueDatabase database, String workerId, List<String> queues, QueueEvents events) {
        this.database = database;
        this.workerId = workerId;
        this.queues = List.copyOf(queues);
        this.events = events;
    }

    /**
     * Claims up to {@code freeSlots} jobs. Each claim is a transaction of its own and lasts milliseconds.
     *
     * @throws SQLException if the database failed before anything was claimed. Later than that, the jobs claimed so far
     *                      are returned: they are ours, and dropping them would leave them stuck until their leases end
     */
    public List<ClaimedJob> claim(int freeSlots) throws SQLException {
        List<ClaimedJob> claimed = new ArrayList<>();
        if (freeSlots <= 0) {
            return claimed;
        }
        try {
            database.run((sql, connection) -> {
                for (int i = 0; i < queues.size() && claimed.size() < freeSlots; i++) {
                    String queue = queues.get((nextQueue + i) % queues.size());
                    if (keyedFirst) {
                        claimKeyed(sql, connection, queue, freeSlots, claimed);
                        claimPlain(sql, connection, queue, freeSlots, claimed);
                    } else {
                        claimPlain(sql, connection, queue, freeSlots, claimed);
                        claimKeyed(sql, connection, queue, freeSlots, claimed);
                    }
                }
                return null;
            });
        } catch (SQLException e) {
            if (claimed.isEmpty()) {
                throw e;
            }
            log.warn("the database failed after {} job(s) had been claimed; running those", claimed.size(), e);
        } finally {
            nextQueue = (nextQueue + 1) % queues.size();
            if (nextQueue == 0) {
                keyedFirst = !keyedFirst; // once per round: on every call, two queues would fall into step with it
            }
        }
        claimed.forEach(job -> events.claimed(job.queue(), job.waited()));
        return claimed;
    }

    private void claimPlain(Statements sql, Connection connection, String queue, int freeSlots, List<ClaimedJob> claimed)
            throws SQLException {
        int batch = freeSlots - claimed.size();
        if (batch > 0) {
            long start = System.nanoTime();
            claimed.addAll(sql.claimBatch(connection, queue, workerId, batch));
            events.claimTook(Duration.ofNanos(System.nanoTime() - start));
        }
    }

    private void claimKeyed(Statements sql, Connection connection, String queue, int freeSlots, List<ClaimedJob> claimed)
            throws SQLException {
        int lostRaces = 0;
        while (claimed.size() < freeSlots && lostRaces < MAX_LOST_RACES) {
            try {
                long start = System.nanoTime();
                Optional<ClaimedJob> job = sql.claimKeyed(connection, queue, workerId);
                events.claimTook(Duration.ofNanos(System.nanoTime() - start));
                if (job.isEmpty()) {
                    return;
                }
                claimed.add(job.get());
            } catch (SQLException e) {
                if (!UNIQUE_VIOLATION.equals(e.getSQLState())) {
                    throw e;
                }
                lostRaces++; // another worker claimed a job of this key at the same moment, and the index let it win
            }
        }
    }
}
