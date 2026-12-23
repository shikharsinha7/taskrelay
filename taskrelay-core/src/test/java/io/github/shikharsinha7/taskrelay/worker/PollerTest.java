package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

/** When the poller claims, how much, and how long it waits. The jobs here do nothing but wait to be let go. */
@Timeout(60)
class PollerTest {

    private static final int SLOTS = 3;

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;
    private SlotPool slots;

    private final Semaphore mayEnd = new Semaphore(0);
    private final AtomicInteger started = new AtomicInteger();

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        slots = new SlotPool(SLOTS);
    }

    @AfterEach
    void letEveryJobEnd() {
        mayEnd.release(1000);
        slots.close();
    }

    /** The rule of this step. Seven jobs are left in the queue, where another worker can take them. */
    @Test
    void itClaimsOnlyWhatItCanStart() throws Exception {
        enqueue(10);
        try (Loop _ = Loop.start("test poller", poller(database.dataSource())::poll)) {
            await().untilAsserted(() -> assertThat(started).hasValue(SLOTS));
            Thread.sleep(500);
            assertThat(claimed()).isEqualTo(SLOTS);

            for (int ended = 1; ended <= 7; ended++) {
                mayEnd.release();
                int expected = SLOTS + ended;
                await().untilAsserted(() -> assertThat(started).hasValue(expected));
                assertThat(claimed()).isEqualTo(expected);
            }
        }
    }

    @Test
    void whileThereMayBeMoreItAsksAgainAtOnce() throws Exception {
        enqueue(SLOTS + 1);
        Poller poller = poller(database.dataSource());

        assertThat(poller.poll()).as("all slots filled").isEqualTo(Duration.ZERO);
        mayEnd.release();
        assertThat(poller.poll()).as("the freed slot filled").isEqualTo(Duration.ZERO);
        mayEnd.release();
        assertThat(poller.poll()).as("nothing left").isPositive();
    }

    @Test
    void theEmptierTheQueueTheLongerItWaits() throws Exception {
        Poller poller = poller(database.dataSource());

        assertWaits(poller, 250);
        assertWaits(poller, 500);
        assertWaits(poller, 1000);
        assertWaits(poller, 1000);
        enqueue(1);
        assertWaits(poller, 250);
        assertWaits(poller, 500);
    }

    @Test
    void theWaitsAreSpreadOut() throws Exception {
        Poller poller = poller(database.dataSource());
        poller.poll();
        poller.poll();

        List<Duration> waits = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            waits.add(poller.poll());
        }

        assertThat(waits).allSatisfy(wait -> assertThat(wait).isBetween(Duration.ofMillis(800), Duration.ofMillis(1200)));
        assertThat(waits).anySatisfy(wait -> assertThat(wait).isLessThan(Duration.ofMillis(950)));
        assertThat(waits).anySatisfy(wait -> assertThat(wait).isGreaterThan(Duration.ofMillis(1050)));
    }

    @Test
    void afterADatabaseFailureItGoesOn() throws SQLException {
        enqueue(1);
        AtomicInteger calls = new AtomicInteger();
        DataSource failsAtFirst = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                if (calls.incrementAndGet() == 1) {
                    throw new SQLException("planted: the database is not there");
                }
                return database.connect();
            }
        };

        try (Loop _ = Loop.start("test poller", poller(failsAtFirst)::poll)) {
            await().untilAsserted(() -> assertThat(started).hasValue(1));
        }
    }

    private Poller poller(DataSource dataSource) {
        Claimer claimer = new Claimer(new QueueDatabase(dataSource), "worker-1", List.of(queue.name()));
        return new Poller(claimer, slots, job -> {
            started.incrementAndGet();
            mayEnd.acquireUninterruptibly();
        });
    }

    private static void assertWaits(Poller poller, long millis) throws Exception {
        assertThat(poller.poll()).isBetween(Duration.ofMillis(millis * 8 / 10), Duration.ofMillis(millis * 12 / 10));
    }

    private void enqueue(int jobs) throws SQLException {
        for (int i = 0; i < jobs; i++) {
            queue.enqueue();
        }
    }

    private long claimed() throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs WHERE queue = ? AND status = 'running'", queue.name()).number("n");
    }
}
