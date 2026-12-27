package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Handlers that hang, in a whole worker: in Java, in SQL, and in a way that nobody can end. */
@Timeout(60)
class MaxRuntimeTest {

    private static final Duration LIMIT = Duration.ofMillis(300);

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;
    private HikariDataSource pool;

    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        try (var connection = database.connect()) {
            TestQueue.execute(connection, "CREATE TABLE effects (job_id BIGINT PRIMARY KEY)");
        }
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(10);
        pool = new HikariDataSource(config);
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    /** The lease is 30 s, so nobody has waited for it. */
    @Test
    void aHandlerThatHangsIsEndedAndItsJobRunsAgain() throws SQLException {
        long id = queue.enqueue();
        try (Worker _ = builder().slots(1).handler("test", LIMIT, job -> {
            if (job.attempt() == 1) {
                Thread.sleep(60_000);
            }
        }).start()) {
            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("failed"));
            queue.makeReady(id);

            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("failed", "succeeded"));
        }

        assertThat(queue.attempts(id).getFirst().text("error"))
                .isEqualTo("it ran for longer than its limit of 0.3 s; the handler ended with java.lang.InterruptedException: sleep interrupted");
    }

    /**
     * The driver doesn't notice an interrupt, but it does notice that its connection is closed. PostgreSQL notices as well, or the row that
     * the first attempt has inserted would keep the second one waiting until its statement is over, which is in a minute.
     */
    @Test
    void aHandlerThatHangsInSqlIsEndedTooAndDoesNotStandInItsOwnWay() throws SQLException {
        long id = queue.enqueue();
        try (Worker _ = builder().slots(1).transactionalHandler("test", LIMIT, hangsInSqlAtFirst()).start()) {
            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("failed"));
            queue.makeReady(id);

            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("failed", "succeeded"));
        }

        assertThat(queue.attempts(id).getFirst().text("error"))
                .startsWith("it ran for longer than its limit of 0.3 s; the handler ended with org.postgresql.util.PSQLException");
        assertThat(queue.rows("SELECT 1 FROM effects WHERE job_id = ?", id)).hasSize(1);
    }

    /** Up to now such a job waited for its lease, and the attempt counted. */
    @Test
    void aHandlerThatHangsInSqlAtAShutdownGivesItsJobBack() throws Exception {
        long id = queue.enqueue();
        CountDownLatch started = new CountDownLatch(1);
        TransactionalJobHandler hangs = hangsInSqlAtFirst();
        Worker worker = builder().slots(1).transactionalHandler("test", (job, transaction) -> {
            started.countDown();
            hangs.handle(job, transaction);
        }).start();
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        long start = System.nanoTime();
        worker.close();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(queue.job(id).number("attempts")).isZero();
        assertThat(outcomes(id)).isEmpty();
    }

    /**
     * Both slots of the first worker have handlers that nothing can end. It's alive and does nothing any more, and it says so. Its jobs are done by
     * another worker once their leases are over, and what the history says about them is the truth.
     */
    @Test
    void handlersThatIgnoreEverythingCostTheirSlotsAndTheWorkerSaysSo() throws SQLException {
        queue.setLeaseSeconds(1);
        List<Long> ids = List.of(queue.enqueue(), queue.enqueue());
        CountDownLatch end = new CountDownLatch(1);
        try (Worker stuck = builder().slots(2).handler("test", LIMIT, job -> ignoreEverythingUntil(end)).start()) {
            await().untilAsserted(() -> assertThat(outcomes(ids.get(0), ids.get(1))).containsExactly("lease_expired", "lease_expired"));
            assertThat(stuck.stuckHandlers()).as("not yet: they may still react").isZero();
            for (long id : ids) {
                assertThat(queue.job(id).text("last_error")).isEqualTo("it ran for longer than its limit of 0.3 s and didn't end when it was interrupted");
                queue.makeReady(id);
            }
            await().untilAsserted(() -> assertThat(stuck.stuckHandlers()).isEqualTo(2));
            assertThat(stuck.slots()).isEqualTo(2);
            assertThat(queue.status(ids.get(0))).as("nobody has claimed it").isEqualTo("queued");

            try (Worker _ = builder().slots(2).handler("test", LIMIT, job -> { }).start()) {
                await().untilAsserted(() -> assertThat(List.of(queue.status(ids.get(0)), queue.status(ids.get(1)))).containsOnly("succeeded"));
            }

            end.countDown();
            await().untilAsserted(() -> assertThat(stuck.stuckHandlers()).isZero());
            await().untilAsserted(() -> assertThat(outcomes(ids.get(0), ids.get(1))).containsExactly("fenced", "succeeded", "fenced", "succeeded"));
            long next = queue.enqueue();
            await().untilAsserted(() -> assertThat(queue.status(next)).as("its slots are back").isEqualTo("succeeded"));
        } finally {
            end.countDown();
        }
    }

    @Test
    void aLimitThatMakesNoSenseIsRefused() {
        for (Duration limit : List.of(Duration.ZERO, Duration.ofSeconds(-1), Duration.ofNanos(1), Duration.ofDays(366), Duration.ofSeconds(Long.MAX_VALUE))) {
            assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> builder().handler("test", limit, job -> { }))
                    .withMessageContaining("jobs of type test must be from 1 ms to 365 days");
            assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> builder().transactionalHandler("test", limit, (job, t) -> { }));
        }
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> builder().handler("test", job -> { }).handler("test", LIMIT, job -> { })).withMessageContaining("two handlers");
    }

    private Worker.Builder builder() {
        return Worker.on(pool).queues(queue.name()).reapEvery(Duration.ofMillis(100)).shutdownGrace(Duration.ZERO);
    }

    private static TransactionalJobHandler hangsInSqlAtFirst() {
        return (job, transaction) -> {
            TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId());
            if (job.attempt() == 1) {
                TestQueue.execute(transaction, "SELECT pg_sleep(60)");
            }
        };
    }

    private static void ignoreEverythingUntil(CountDownLatch end) {
        Instant giveUp = Instant.now().plusSeconds(40); // so that a failed test ends
        while (end.getCount() > 0 && Instant.now().isBefore(giveUp)) {
            try {
                end.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // that's what makes it stubborn
            }
        }
    }

    private List<String> outcomes(long... ids) throws SQLException {
        return queue.rows("SELECT outcome FROM job_attempts WHERE job_id = ANY (?) ORDER BY job_id, attempt_no", (Object) ids).stream()
                .map(attempt -> attempt.text("outcome")).toList();
    }
}
