package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The whole worker: poller, slots, heartbeater and runner together, on a real pool. */
@Timeout(60)
class WorkerTest {

    private static final int SLOTS = 3;

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;
    private HikariDataSource pool;

    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        try (Connection connection = database.connect()) {
            TestQueue.execute(connection, "CREATE TABLE effects (job_id BIGINT NOT NULL)");
        }
    }

    /** Exactly what it needs so far: a connection for each slot, the poller, the heartbeater and the reaper. */
    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(SLOTS + 3);
        config.setConnectionTimeout(1000);
        pool = new HikariDataSource(config);
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    @Test
    void itWorksThroughTheQueueWithBothKindsOfHandler() throws SQLException {
        AtomicInteger plain = new AtomicInteger();
        for (int i = 0; i < 20; i++) {
            queue.enqueue(Map.of("type", "plain"));
            queue.enqueue(Map.of("type", "sql"));
        }

        try (Worker worker = builder().handler("plain", job -> plain.incrementAndGet())
                .transactionalHandler("sql", (job, transaction) ->
                        TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId()))
                .start()) {
            await().untilAsserted(() -> assertThat(jobs("succeeded")).isEqualTo(40));
            assertThat(queue.row("SELECT count(DISTINCT a.worker_id) AS workers, min(a.worker_id) AS id FROM job_attempts a "
                    + "JOIN jobs j ON j.id = a.job_id WHERE j.queue = ?", queue.name()))
                    .returns(1L, row -> row.number("workers")).returns(worker.id(), row -> row.text("id"));
        }

        assertThat(plain).hasValue(20);
        assertThat(queue.row("SELECT count(*) AS n, count(DISTINCT job_id) AS different FROM effects "
                + "WHERE job_id IN (SELECT id FROM jobs WHERE queue = ?)", queue.name()))
                .returns(20L, row -> row.number("n")).returns(20L, row -> row.number("different"));
    }

    /** The backoff is skipped here by setting run_at. */
    @Test
    void aJobThatFailsTwiceSucceedsAtTheThirdAttempt() throws SQLException {
        long id = queue.enqueue();

        try (Worker _ = builder().transactionalHandler("test", (job, transaction) -> {
            TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId());
            if (job.attempt() < 3) {
                throw new IllegalStateException("planted, attempt " + job.attempt());
            }
        }).start()) {
            await().untilAsserted(() -> {
                queue.execute("UPDATE jobs SET run_at = now() WHERE id = ? AND status = 'queued'", id);
                assertThat(queue.status(id)).isEqualTo("succeeded");
            });
        }

        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("failed", "failed", "succeeded");
        assertThat(queue.row("SELECT count(*) AS n FROM effects WHERE job_id = ?", id).number("n")).isEqualTo(1);
    }

    /**
     * Every slot is inside a transaction that holds a connection for three leases. The heartbeater needs one connection of
     * its own to keep the leases alive, and the pool has it. The worker's own reaper is looking for a lease to end.
     */
    @Test
    void busyHandlersDoNotStarveTheHeartbeats() throws Exception {
        queue.setLeaseSeconds(1);
        for (int i = 0; i < SLOTS; i++) {
            queue.enqueue();
        }
        CountDownLatch started = new CountDownLatch(SLOTS);
        AtomicBoolean interrupted = new AtomicBoolean();

        try (Worker _ = builder().reapEvery(Duration.ofMillis(50)).transactionalHandler("test", (job, transaction) -> {
            TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId());
            started.countDown();
            try {
                Thread.sleep(3500);
            } catch (InterruptedException e) {
                interrupted.set(true);
            }
        }).start()) {
            started.await();
        }

        assertThat(jobs("succeeded")).isEqualTo(SLOTS);
        assertThat(queue.row("SELECT max(attempts) AS n FROM jobs WHERE queue = ?", queue.name()).number("n")).isEqualTo(1);
        assertThat(interrupted).isFalse();
    }

    /**
     * As after a kill -9: a worker has claimed two jobs and is never heard of again. This one takes them over. For the
     * second job it was the last attempt, and it counted.
     */
    @Test
    void theJobsOfAWorkerThatVanishedAreTakenOver() throws SQLException {
        queue.setLeaseSeconds(1);
        long id = queue.enqueue();
        long lastAttempt = queue.enqueue(Map.of("max_attempts", 1));
        assertThat(queue.claim("vanished", 2)).hasSize(2);

        try (Worker _ = builder().reapEvery(Duration.ofMillis(100)).transactionalHandler("test", (job, transaction) ->
                TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId())).start()) {
            await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded")); // a lease and a backoff later
        }

        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("lease_expired", "succeeded");
        assertThat(queue.attempts(id).getFirst().text("worker_id")).isEqualTo("vanished");
        assertThat(queue.status(lastAttempt)).isEqualTo("dead");
        assertThat(queue.job(lastAttempt).text("last_error")).isEqualTo("lease expired (worker vanished presumed dead)");
        assertThat(queue.row("SELECT count(*) AS n FROM effects WHERE job_id IN (?, ?)", id, lastAttempt).number("n"))
                .isEqualTo(1);
    }

    @Test
    void aHandlerWhoseJobWasTakenAwayIsInterruptedAndTheSlotGoesOnToTheNextJob() throws Exception {
        queue.setLeaseSeconds(1);
        long taken = queue.enqueue(Map.of("type", "slow"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);

        try (Worker _ = builder().slots(1).handler("test", job -> { }).handler("slow", job -> {
            started.countDown();
            try {
                Thread.sleep(20_000);
            } catch (InterruptedException e) {
                assertThat(job.isLeaseLost()).isTrue();
                interrupted.countDown();
                throw e;
            }
        }).start()) {
            started.await();
            queue.execute("UPDATE jobs SET status = 'queued', run_at = now() + interval '1 hour', lease_token = NULL, "
                    + "lease_until = NULL, worker_id = NULL WHERE id = ?", taken);
            interrupted.await();

            long next = queue.enqueue();
            await().untilAsserted(() -> assertThat(queue.status(next)).isEqualTo("succeeded"));
            assertThat(queue.status(taken)).isEqualTo("queued");
        }
    }

    /** The job outlives two leases while the worker is closing, so its heartbeats have to go on until the end. */
    @Test
    void closingWaitsForTheRunningJobKeepsItsLeaseAndClaimsNoOther() throws Exception {
        queue.setLeaseSeconds(1);
        long first = queue.enqueue();
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean hadItsLeaseAtTheEnd = new AtomicBoolean();
        Worker worker = builder().slots(1).handler("test", job -> {
            started.countDown();
            Thread.sleep(2500);
            hadItsLeaseAtTheEnd.set(queue.job(first).time("lease_until").isAfter(Instant.now()));
        }).start();
        started.await();
        long second = queue.enqueue();

        worker.close();

        assertThat(hadItsLeaseAtTheEnd).isTrue();

        assertThat(queue.status(first)).isEqualTo("succeeded");
        assertThat(queue.status(second)).isEqualTo("queued");
    }

    @Test
    void aWorkerThatCouldNotWorkIsRefused() {
        assertThatIllegalArgumentException().isThrownBy(() ->
                builder().handler("test", job -> { }).transactionalHandler("test", (job, transaction) -> { }));
        assertThatIllegalStateException().isThrownBy(() -> builder().start());
        assertThatIllegalStateException().isThrownBy(() -> builder().handler("test", job -> { }).slots(0).start());
        assertThatIllegalStateException().isThrownBy(() -> builder().handler("test", job -> { }).queues().start());
    }

    private Worker.Builder builder() {
        return Worker.on(pool).queues(queue.name()).slots(SLOTS);
    }

    private long jobs(String status) throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs WHERE queue = ? AND status = ?", queue.name(), status).number("n");
    }
}
