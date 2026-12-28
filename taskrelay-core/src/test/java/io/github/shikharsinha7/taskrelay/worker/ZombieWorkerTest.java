package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.support.Cable;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The zombie, with two whole workers. The first one is healthy until its network goes silent in the middle of a job. It has
 * done its work by then, in a transaction that is still open. No heartbeat gets through any more, so its lease ends, the
 * second worker's reaper takes the job back, and the second worker does it again. Then the network comes back, the first
 * worker's handler returns as if nothing had happened, and its worker tries to complete the job.
 *
 * <p>The handler ignores the interrupt that comes when the lease is lost. A thread in a frozen process doesn't hear it either.
 */
@Timeout(60)
class ZombieWorkerTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;
    @AutoClose
    private Cable cable;
    private HikariDataSource zombiesPool;
    private HikariDataSource healthyPool;

    /** One row for each time the work was done, with the attempt that did it. */
    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        try (Connection connection = database.connect()) {
            TestQueue.execute(connection, "CREATE TABLE effects (job_id BIGINT NOT NULL REFERENCES jobs (id), attempt INT)");
        }
    }

    @BeforeEach
    void twoPools() throws Exception {
        queue = TestQueue.create(database, 20, 1); // a lease of one second
        cable = Cable.to(database);
        zombiesPool = pool(Hooks.withoutAbortWhile(() -> true, cable.database().dataSource()));
        healthyPool = pool(database.dataSource());
    }

    @AfterEach
    void closePools() {
        zombiesPool.close();
        healthyPool.close();
    }

    @Test
    void aZombieThatWakesUpAfterItsJobWasDoneByAnotherChangesNothing() throws Exception {
        long id = queue.enqueue();
        CountDownLatch wakeUp = new CountDownLatch(1);

        try (Worker _ = startTheZombieAndCutItOff(id, wakeUp);
                Worker _ = healthy((job, transaction) -> insertEffect(transaction, job))) {
            await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
            assertThat(outcomes(id)).as("so far the first worker counts as dead").containsExactly("lease_expired", "succeeded");
            Row done = queue.job(id);

            cable.mend();
            wakeUp.countDown();
            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("fenced", "succeeded"));

            assertThat(queue.job(id)).as("the finished job").isEqualTo(done);
        }

        assertThatTheSecondAttemptDidIt(id);
    }

    /**
     * The more dangerous moment: the job is running, so its status alone wouldn't stop the zombie. Only the token does. The
     * second worker finishes after the zombie has come and gone.
     */
    @Test
    void aZombieThatWakesUpWhileAnotherIsAtWorkDoesNotTakeTheJobBack() throws Exception {
        long id = queue.enqueue();
        CountDownLatch wakeUp = new CountDownLatch(1);
        CountDownLatch takenOver = new CountDownLatch(1);
        CountDownLatch zombieIsGone = new CountDownLatch(1);

        try (Worker _ = startTheZombieAndCutItOff(id, wakeUp);
                Worker _ = healthy((job, transaction) -> {
                    insertEffect(transaction, job);
                    takenOver.countDown();
                    zombieIsGone.await(15, TimeUnit.SECONDS);
                })) {
            assertThat(takenOver.await(10, TimeUnit.SECONDS)).as("the second worker has the job").isTrue();

            cable.mend();
            wakeUp.countDown();
            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("fenced", null));

            assertThat(queue.status(id)).isEqualTo("running");
            assertThat(queue.job(id).text("worker_id")).isEqualTo("healthy");
            zombieIsGone.countDown();
            await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
        }

        assertThatTheSecondAttemptDidIt(id);
    }

    /** It has lost one job and nothing else. */
    @Test
    void aZombieGoesBackToWork() throws Exception {
        long lost = queue.enqueue();
        CountDownLatch wakeUp = new CountDownLatch(1);

        try (Worker _ = startTheZombieAndCutItOff(lost, wakeUp)) {
            try (Worker _ = healthy((job, transaction) -> insertEffect(transaction, job))) {
                await().untilAsserted(() -> assertThat(queue.status(lost)).isEqualTo("succeeded"));
            }
            cable.mend();
            wakeUp.countDown();
            long next = queue.enqueue();

            await().untilAsserted(() -> assertThat(queue.status(next)).isEqualTo("succeeded"));

            assertThat(queue.attempts(next).getFirst().text("worker_id")).isEqualTo("zombie");
        }
    }

    // ---- helpers

    /** Returns when the first worker has done its work, has renewed its lease at least once, and can't reach anybody any more. */
    private Worker startTheZombieAndCutItOff(long id, CountDownLatch wakeUp) throws Exception {
        CountDownLatch hasWorked = new CountDownLatch(1);
        Worker zombie = Worker.on(zombiesPool).id("zombie").queues(queue.name()).slots(1)
                .transactionalHandler("test", (job, transaction) -> {
                    insertEffect(transaction, job);
                    hasWorked.countDown();
                    awaitWhateverHappens(wakeUp);
                }).start();
        assertThat(hasWorked.await(10, TimeUnit.SECONDS)).isTrue();
        Instant lease = queue.job(id).time("lease_until");
        await().untilAsserted(() -> assertThat(queue.job(id).time("lease_until")).as("a heartbeat").isAfter(lease));
        cable.cut();
        return zombie;
    }

    private Worker healthy(TransactionalJobHandler handler) {
        return Worker.on(healthyPool).id("healthy").queues(queue.name()).slots(1).reapEvery(Duration.ofMillis(100))
                .transactionalHandler("test", handler).start();
    }

    private void assertThatTheSecondAttemptDidIt(long id) throws SQLException {
        assertThat(queue.rows("SELECT attempt FROM effects WHERE job_id = ?", id)).as("effects")
                .extracting(effect -> effect.number("attempt")).containsExactly(2L);
        assertThat(outcomes(id)).containsExactly("fenced", "succeeded");
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("worker_id")).containsExactly("zombie", "healthy");
        assertThat(queue.job(id).number("attempts")).isEqualTo(2);
    }

    /** Not for ever, so that a test which fails halfway can still close its workers. */
    private static void awaitWhateverHappens(CountDownLatch latch) {
        Instant end = Instant.now().plusSeconds(15);
        while (latch.getCount() > 0 && Instant.now().isBefore(end)) {
            try {
                latch.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // a frozen thread wouldn't have noticed
            }
        }
    }

    private static void insertEffect(Connection transaction, JobContext job) throws SQLException {
        TestQueue.execute(transaction, "INSERT INTO effects VALUES (?, ?)", job.jobId(), job.attempt());
    }

    private List<String> outcomes(long id) throws SQLException {
        return queue.attempts(id).stream().map(attempt -> attempt.text("outcome")).toList();
    }

    /** A connection each for the slot, the poller, the heartbeater, the reaper and the presence. */
    private static HikariDataSource pool(DataSource database) {
        HikariConfig config = new HikariConfig();
        config.setDataSource(database);
        config.setMaximumPoolSize(5);
        config.setConnectionTimeout(1000);
        return new HikariDataSource(config);
    }
}
