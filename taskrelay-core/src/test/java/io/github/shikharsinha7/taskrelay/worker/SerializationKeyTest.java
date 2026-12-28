package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.support.Cable;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.InvariantChecks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What a serialization key is worth, seen from inside the handlers: when does one begin, and when does it end? The database can't tell. It
 * knows which job is running, and for a handler that has lost its job without noticing, that isn't the same.
 */
@Timeout(60)
class SerializationKeyTest {

    private static final int KEYS = 5;
    private static final int JOBS_PER_KEY = 60;
    private static final int WORKERS = 12;

    private final TestDatabase database = TestDatabase.createMigrated();

    @AutoClose
    private TestQueue queue;

    private record HandlerRun(String key, long began, long ended) {
    }

    @BeforeEach
    void aShortLease() throws SQLException {
        queue = TestQueue.create(database, 20, 1);
    }

    /**
     * Healthy workers. The claims get in each other's way all the time: a worker sees that a key is free, picks its next job, and finds that
     * another has just done the same with the job after it. The unique index decides, and the loser looks again. The test counts how often
     * that happened, and that different keys were at work side by side. Without the two, one worker would have been enough.
     */
    @Test
    void fiveKeysOnTwelveWorkersAndNeverTwoHandlersOfOneKey() throws Exception {
        for (int i = 0; i < KEYS * JOBS_PER_KEY; i++) {
            String key = "key-" + i / JOBS_PER_KEY; // one key after the other, so that two claims at the same moment want the same one
            queue.enqueue(Map.of("serialization_key", key, "payload", "\"" + key + "\""));
        }
        Queue<HandlerRun> runs = new ConcurrentLinkedQueue<>();
        AtomicInteger lostRaces = new AtomicInteger();
        AtomicInteger atWork = new AtomicInteger();
        AtomicInteger mostAtWork = new AtomicInteger();
        List<Worker> workers = new ArrayList<>();
        try (HikariDataSource pool = pool(database, 5 * WORKERS)) {
            DataSource counting = Hooks.countingFailures("claim_keyed", "23505", pool, lostRaces);
            try {
                for (int i = 0; i < WORKERS; i++) {
                    workers.add(Worker.on(counting).queues(queue.name()).slots(1).handler("test", job -> {
                        long began = System.nanoTime();
                        mostAtWork.accumulateAndGet(atWork.incrementAndGet(), Math::max);
                        Thread.sleep(1 + job.jobId() % 4);
                        atWork.decrementAndGet();
                        runs.add(new HandlerRun(job.payload(), began, System.nanoTime()));
                    }).start());
                }
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(queue.row("SELECT count(*) AS n FROM jobs WHERE status = 'succeeded'").number("n")).isEqualTo(KEYS * JOBS_PER_KEY));
            } finally {
                workers.forEach(Worker::close);
            }
        }

        Map<String, List<HandlerRun>> byKey = runs.stream().sorted(Comparator.comparingLong(HandlerRun::began))
                .collect(Collectors.groupingBy(HandlerRun::key));
        assertThat(byKey).hasSize(KEYS).allSatisfy((key, inOrder) -> {
            assertThat(inOrder).hasSize(JOBS_PER_KEY);
            for (int i = 1; i < inOrder.size(); i++) {
                assertThat(inOrder.get(i).began() - inOrder.get(i - 1).ended()).as("nanoseconds between two handlers of %s", key).isPositive();
            }
        });
        assertThat(lostRaces.get()).as("claims that the unique index refused").isPositive();
        assertThat(mostAtWork.get()).as("handlers of different keys at the same time").isGreaterThan(1);
    }

    /**
     * The case that a key doesn't cover. A worker freezes in the middle of a job. Its lease ends, so for the database the job isn't running
     * any more and its key is free. Another worker takes the next job of the key. Then the first one wakes up and goes on where it
     * was, while the other is at work. At every moment only one of the two jobs was "running". The handlers were two.
     */
    @Test
    void aHandlerThatWakesUpTooLateMeetsTheNextOneOfItsKey() throws Exception {
        long first = queue.enqueue(Map.of("serialization_key", "account-7"));
        long second = queue.enqueue(Map.of("serialization_key", "account-7"));
        Queue<String> diary = new ConcurrentLinkedQueue<>();
        CountDownLatch firstHasBegun = new CountDownLatch(1);
        CountDownLatch wakeUp = new CountDownLatch(1);
        CountDownLatch secondHasBegun = new CountDownLatch(1);
        CountDownLatch firstHasGoneOn = new CountDownLatch(1);

        try (Cable cable = Cable.to(database); HikariDataSource itsPool = pool(cable.database(), 5); HikariDataSource healthyPool = pool(database, 5);
                Worker _ = Worker.on(itsPool).id("frozen").queues(queue.name()).slots(1).handler("test", job -> {
                    if (job.attempt() > 1) {
                        return; // the first job once more, and it doesn't matter who does it
                    }
                    diary.add("the first begins");
                    firstHasBegun.countDown();
                    awaitWhateverHappens(wakeUp);
                    diary.add("the first goes on");
                    firstHasGoneOn.countDown();
                }).start()) {
            assertThat(firstHasBegun.await(10, TimeUnit.SECONDS)).isTrue();
            cable.cut();
            try (Worker _ = Worker.on(healthyPool).id("healthy").queues(queue.name()).slots(1).reapEvery(Duration.ofMillis(100))
                    .handler("test", job -> {
                        if (job.jobId() == second) {
                            diary.add("the second begins");
                            secondHasBegun.countDown();
                            firstHasGoneOn.await(15, TimeUnit.SECONDS);
                            diary.add("the second ends");
                        }
                    }).start()) {
                assertThat(secondHasBegun.await(15, TimeUnit.SECONDS)).as("the key is free once the first lease has ended").isTrue();

                assertThat(queue.rows("SELECT id FROM jobs WHERE status = 'running'")).extracting(row -> row.number("id")).containsExactly(second);
                assertThat(violations()).doesNotContainKey("v_one_running_per_key");
                cable.mend();
                wakeUp.countDown();

                await().untilAsserted(() -> assertThat(List.of(queue.status(first), queue.status(second))).containsOnly("succeeded"));
                await().untilAsserted(() -> assertThat(outcomes(first)).as("one result counts").containsExactly("fenced", "succeeded"));
            }
        }
        assertThat(diary).containsExactly("the first begins", "the second begins", "the first goes on", "the second ends");
    }

    /**
     * The same, but the work is SQL in the job's transaction, and as careless as it gets: read the balance, add to it, write it back. The
     * frozen worker has written and not committed. The next job of the key begins, reads the old balance, and has to wait at the row that the
     * frozen transaction still holds. When that one wakes up it can't complete its job, so its transaction is rolled back. What counts in the
     * end was done one after the other, although the handlers were there at the same time.
     */
    @Test
    void whatCountsIsStillDoneOneAfterTheOtherIfTheWorkIsInTheJobsTransaction() throws Exception {
        queue.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL)");
        queue.execute("INSERT INTO accounts VALUES (7, 0)");
        long first = queue.enqueue(Map.of("serialization_key", "account-7", "payload", "1"));
        long second = queue.enqueue(Map.of("serialization_key", "account-7", "payload", "10"));
        CountDownLatch firstHasWritten = new CountDownLatch(1);
        CountDownLatch wakeUp = new CountDownLatch(1);

        try (Cable cable = Cable.to(database); HikariDataSource itsPool = pool(Hooks.withoutAbortWhile(() -> true, cable.database().dataSource()), 5);
                HikariDataSource healthyPool = pool(database, 5);
                Worker _ = Worker.on(itsPool).id("frozen").queues(queue.name()).slots(1).transactionalHandler("test", (job, transaction) -> {
                    addToTheBalance(transaction, job);
                    firstHasWritten.countDown();
                    awaitWhateverHappens(wakeUp);
                }).start()) {
            assertThat(firstHasWritten.await(10, TimeUnit.SECONDS)).isTrue();
            cable.cut();
            try (Worker _ = Worker.on(healthyPool).id("healthy").queues(queue.name()).slots(1).reapEvery(Duration.ofMillis(100))
                    .transactionalHandler("test", (job, transaction) -> addToTheBalance(transaction, job)).start()) {
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(waitingAtTheAccount()).isEqualTo(1));
                Instant lease = queue.job(second).time("lease_until");
                await().untilAsserted(() -> assertThat(queue.job(second).time("lease_until")).as("it waits longer than a lease, and keeps its job")
                        .isAfter(lease.plusSeconds(1)));
                assertThat(waitingAtTheAccount()).isEqualTo(1);

                cable.mend();
                wakeUp.countDown();

                await().untilAsserted(() -> assertThat(List.of(queue.status(first), queue.status(second))).containsOnly("succeeded"));
            }
            await().untilAsserted(() -> assertThat(outcomes(first)).containsExactly("fenced", "succeeded"));
        }
        assertThat(outcomes(second)).containsExactly("succeeded");
        assertThat(queue.row("SELECT balance FROM accounts").number("balance")).isEqualTo(11);
    }

    // ---- helpers

    private static void addToTheBalance(Connection transaction, JobContext job) throws SQLException {
        try (PreparedStatement read = transaction.prepareStatement("SELECT balance FROM accounts WHERE id = 7"); ResultSet row = read.executeQuery()) {
            row.next();
            TestQueue.execute(transaction, "UPDATE accounts SET balance = ? WHERE id = 7", row.getInt("balance") + Integer.parseInt(job.payload()));
        }
    }

    private long waitingAtTheAccount() throws SQLException {
        return queue.row("SELECT count(*) AS n FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
                + " AND query LIKE 'UPDATE accounts%'").number("n");
    }

    private Map<String, List<Row>> violations() throws SQLException {
        queue.execute("CREATE TABLE effects (job_id BIGINT, applied_at TIMESTAMPTZ)"); // two of the queries look for it
        try (Connection connection = database.connect()) {
            return InvariantChecks.violations(connection);
        }
    }

    private List<String> outcomes(long id) throws SQLException {
        return queue.attempts(id).stream().map(attempt -> attempt.text("outcome")).toList();
    }

    /** A frozen thread doesn't notice an interrupt either. Not for ever, so that a test which fails halfway can still close its workers. */
    private static void awaitWhateverHappens(CountDownLatch latch) {
        Instant end = Instant.now().plusSeconds(20);
        while (latch.getCount() > 0 && Instant.now().isBefore(end)) {
            try {
                latch.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // see above
            }
        }
    }

    private static HikariDataSource pool(TestDatabase database, int connections) {
        return pool(database.dataSource(), connections);
    }

    private static HikariDataSource pool(DataSource database, int connections) {
        HikariConfig config = new HikariConfig();
        config.setDataSource(database);
        config.setMaximumPoolSize(connections);
        config.setConnectionTimeout(1000);
        return new HikariDataSource(config);
    }
}
