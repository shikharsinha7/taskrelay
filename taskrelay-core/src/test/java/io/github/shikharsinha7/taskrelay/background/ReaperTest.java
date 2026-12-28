package io.github.shikharsinha7.taskrelay.background;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The loop around the reaper's statement; what the statement does to a job is in ReapStatementTest. */
@Timeout(60)
class ReaperTest {

    private static final Duration INTERVAL = Duration.ofSeconds(5);

    /** One for each test, because a reaper works on the whole table. */
    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newQueue() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
    }

    @Test
    void aFullPassIsFollowedByAnotherAtOnce() throws SQLException {
        expired(5);
        Reaper reaper = new Reaper(new QueueDatabase(database.dataSource()), INTERVAL, 2, QueueEvents.NONE);

        assertThat(reaper.reap()).as("two of five").isEqualTo(Duration.ZERO);
        assertThat(reaper.reap()).as("two of three").isEqualTo(Duration.ZERO);
        assertThat(reaper.reap()).as("the last one").isEqualTo(INTERVAL);

        assertThat(jobs("queued")).isEqualTo(5);
    }

    /** Every process runs one. The jobs are taken back once each, whoever is faster. */
    @Test
    void fourReapersAtOnceTakeEveryJobBackOnce() throws Exception {
        expired(400);
        CyclicBarrier together = new CyclicBarrier(4);
        List<Future<?>> done = new ArrayList<>();
        try (ExecutorService threads = Executors.newFixedThreadPool(4)) {
            for (int i = 0; i < 4; i++) {
                done.add(threads.submit(() -> {
                    Reaper reaper = new Reaper(new QueueDatabase(database.dataSource()), INTERVAL, 50, QueueEvents.NONE);
                    together.await();
                    for (int pass = 0; pass < 20; pass++) {
                        reaper.reap();
                    }
                    return null;
                }));
            }
            for (Future<?> one : done) {
                one.get();
            }
        }

        assertThat(jobs("queued")).isEqualTo(400);
        assertThat(queue.row("SELECT count(*) AS n FROM job_attempts WHERE outcome = 'lease_expired'").number("n"))
                .isEqualTo(400);
    }

    @Test
    void onceStartedItLooksAgainAndAgainUntilItIsClosed() throws Exception {
        try (Reaper _ = Reaper.start(database.dataSource(), Duration.ofMillis(50))) {
            for (int i = 0; i < 3; i++) {
                expired(1);
                await().untilAsserted(() -> assertThat(jobs("running")).isZero());
            }
        }

        expired(1);
        Thread.sleep(300);
        assertThat(jobs("running")).as("after it was closed").isEqualTo(1);
    }

    /** Jobs that a worker claimed and will never finish. */
    private void expired(int count) throws SQLException {
        for (int i = 0; i < count; i++) {
            queue.enqueue();
        }
        queue.claim("silent", count);
        queue.execute("UPDATE jobs SET lease_until = now() - interval '1 second' WHERE status = 'running'");
    }

    private long jobs(String status) throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs WHERE status = ?", status).number("n");
    }
}
