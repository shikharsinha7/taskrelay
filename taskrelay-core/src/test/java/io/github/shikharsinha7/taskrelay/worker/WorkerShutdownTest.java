package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.PermanentFailure;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

/** What becomes of the running jobs when a worker is closed, as in every deploy. */
@Timeout(60)
class WorkerShutdownTest {

    private static final int SLOTS = 2;

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;
    private HikariDataSource pool;

    private final CountDownLatch started = new CountDownLatch(SLOTS);

    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        try (Connection connection = database.connect()) {
            TestQueue.execute(connection, "CREATE TABLE effects (job_id BIGINT NOT NULL)");
        }
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(2 * (SLOTS + 4)); // some tests have two workers
        pool = new HikariDataSource(config);
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    /** The job outlives two leases while the worker is closing, so its heartbeats have to go on until the end. */
    @Test
    void aJobThatFinishesInTimeKeepsItsLeaseUntilThenAndNoOtherIsClaimed() throws Exception {
        queue.setLeaseSeconds(1);
        long first = queue.enqueue();
        AtomicBoolean hadItsLeaseAtTheEnd = new AtomicBoolean();
        Worker worker = builder().slots(1).handler("test", job -> {
            started.countDown();
            Thread.sleep(2500);
            hadItsLeaseAtTheEnd.set(queue.job(first).time("lease_until").isAfter(Instant.now()));
        }).start();
        awaitStarted(1);
        long second = queue.enqueue();

        worker.close();

        assertThat(hadItsLeaseAtTheEnd).isTrue();
        assertThat(queue.status(first)).isEqualTo("succeeded");
        assertThat(queue.status(second)).isEqualTo("queued");
    }

    /** With an earlier attempt that did fail, which has to stay in the history. */
    @Test
    void aHandlerThatTakesTooLongIsInterruptedAndItsJobGoesBackWithItsAttempt() throws Exception {
        long plain = queue.enqueue(Map.of("type", "plain"));
        queue.fail(queue.claimOne("earlier"), "planted", false);
        queue.makeReady(plain);
        long sql = queue.enqueue(Map.of("type", "sql"));
        Collection<Boolean> leaseLost = new ConcurrentLinkedQueue<>();
        Worker worker = builder().shutdownGrace(Duration.ofMillis(300))
                .handler("plain", job -> workForAMinute(job, leaseLost))
                .transactionalHandler("sql", (job, transaction) -> {
                    insertEffect(transaction, job);
                    workForAMinute(job, leaseLost);
                }).start();
        awaitStarted(SLOTS);
        Row before = queue.job(sql);

        Duration took = timeToClose(worker);

        assertThat(took).as("the grace, and not much more").isBetween(Duration.ofMillis(300), Duration.ofSeconds(4));
        assertThat(leaseLost).as("isLeaseLost(), asked by the interrupted handlers").containsExactly(false, false);
        assertThat(queue.job(plain).number("attempts")).isEqualTo(1);
        assertThat(outcomes(plain)).containsExactly("failed");
        Row after = queue.job(sql);
        assertThat(after.text("status")).isEqualTo("queued");
        assertThat(after.number("attempts")).isZero();
        assertThat(after.get("last_error")).isNull();
        assertThat(after.time("run_at")).as("its place in the queue").isEqualTo(before.time("run_at"));
        assertThat(outcomes(sql)).isEmpty();
        assertThat(effects(sql)).isZero();

        try (Worker _ = builder().handler("plain", job -> { })
                .transactionalHandler("sql", (job, transaction) -> insertEffect(transaction, job)).start()) {
            await().untilAsserted(() -> assertThat(List.of(queue.status(plain), queue.status(sql))).containsOnly("succeeded"));
        }
        assertThat(outcomes(plain)).containsExactly("failed", "succeeded");
        assertThat(outcomes(sql)).containsExactly("succeeded");
        assertThat(effects(sql)).isEqualTo(1);
    }

    /** Many handlers wrap the InterruptedException, or fail because something they called was interrupted. */
    @Test
    void whatAnInterruptedHandlerThrowsIsNoFailureUnlessItSaysThatItIsPermanent() throws Exception {
        long wrapped = queue.enqueue(Map.of("type", "wraps"));
        long permanent = queue.enqueue(Map.of("type", "gives_up"));
        Worker worker = builder().shutdownGrace(Duration.ZERO)
                .handler("wraps", job -> {
                    try {
                        workForAMinute(job, new ConcurrentLinkedQueue<>());
                    } catch (InterruptedException e) {
                        throw new IllegalStateException("could not finish", e);
                    }
                })
                .handler("gives_up", job -> {
                    try {
                        workForAMinute(job, new ConcurrentLinkedQueue<>());
                    } catch (InterruptedException e) {
                        throw new PermanentFailure("there is no customer 7");
                    }
                }).start();
        awaitStarted(SLOTS);

        worker.close();

        assertThat(queue.status(wrapped)).isEqualTo("queued");
        assertThat(outcomes(wrapped)).isEmpty();
        assertThat(queue.status(permanent)).isEqualTo("dead");
        assertThat(outcomes(permanent)).containsExactly("failed");
    }

    /** Its work may still happen. If the job were given back, another worker could do the work a second time meanwhile. */
    @Test
    void aHandlerThatIgnoresTheInterruptKeepsItsJobAndMayStillFinishIt() throws Exception {
        long id = queue.enqueue();
        CountDownLatch end = new CountDownLatch(1);
        Worker worker = stubborn(end);
        awaitStarted(1);
        Row before = queue.job(id);

        assertThat(timeToClose(worker)).as("it doesn't wait for the handler").isLessThan(Duration.ofSeconds(4));

        assertThat(queue.job(id)).as("the same lease").isEqualTo(before);
        assertThat(outcomes(id)).containsOnlyNulls();
        assertThat(queue.claim("another", 1)).isEmpty();

        end.countDown();
        await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
        assertThat(effects(id)).isEqualTo(1);
    }

    /** Nobody renews its lease any more. When it comes to an end after all, it's a zombie. */
    @Test
    void aJobLeftBehindIsTakenOverWhenItsLeaseEnds() throws Exception {
        queue.setLeaseSeconds(1);
        long id = queue.enqueue();
        CountDownLatch end = new CountDownLatch(1);
        Worker worker = stubborn(end);
        awaitStarted(1);

        worker.close();

        try (Worker _ = builder().reapEvery(Duration.ofMillis(100))
                .transactionalHandler("test", (job, transaction) -> insertEffect(transaction, job)).start()) {
            await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("lease_expired", "succeeded"));
        }
        end.countDown();
        await().untilAsserted(() -> assertThat(outcomes(id)).containsExactly("fenced", "succeeded"));
        assertThat(effects(id)).isEqualTo(1);
    }

    /**
     * Whoever sends SIGTERM also decides when SIGKILL follows, so the time a worker needs has to have a limit. Here the poller
     * is in the middle of a slow claim, and closing has to wait for that too. The two waits must not add up.
     */
    @Test
    void theGraceIsCountedFromTheMomentItIsAskedToClose() throws Exception {
        CountDownLatch claiming = new CountDownLatch(1);
        AtomicBoolean slow = new AtomicBoolean();
        DataSource slowClaims = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return Hooks.before("claim_batch", database.connect(), () -> {
                    if (slow.get()) {
                        claiming.countDown();
                        queue.sleep(3);
                    }
                    return null;
                });
            }
        };
        queue.enqueue();
        Worker worker = Worker.on(slowClaims).queues(queue.name()).slots(2).shutdownGrace(Duration.ofSeconds(3))
                .handler("test", job -> workForAMinute(job, new ConcurrentLinkedQueue<>())).start();
        awaitStarted(1);
        slow.set(true);
        assertThat(claiming.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(timeToClose(worker)).isBetween(Duration.ofMillis(2900), Duration.ofMillis(5500));
    }

    /** For a program that goes on after closing its worker. The poller, two threads for the leases, the reaper, the presence, a slot. */
    @Test
    void closingAWorkerWithNothingToDoTakesNoTimeAndLeavesNoThreadBehind() throws Exception {
        Set<Thread> before = threads();
        Worker worker = Worker.on(pool).queues(queue.name()).handler("test", job -> { }).start();
        long id = queue.enqueue();
        await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
        assertThat(threads()).hasSizeGreaterThanOrEqualTo(before.size() + 6);

        assertThat(timeToClose(worker)).isLessThan(Duration.ofSeconds(4)); // the grace is 20 s

        await().untilAsserted(() -> assertThat(before).containsAll(threads()));
    }

    // ---- helpers

    private Worker.Builder builder() {
        return Worker.on(pool).queues(queue.name()).slots(SLOTS);
    }

    /** One job of type "test", and a handler that goes on whatever it's told, until the latch opens. */
    private Worker stubborn(CountDownLatch end) {
        return builder().slots(1).shutdownGrace(Duration.ofMillis(100)).timeToStop(Duration.ofMillis(300))
                .transactionalHandler("test", (job, transaction) -> {
                    insertEffect(transaction, job);
                    started.countDown();
                    Instant giveUp = Instant.now().plusSeconds(20); // so that a failed test ends
                    while (end.getCount() > 0 && Instant.now().isBefore(giveUp)) {
                        try {
                            end.await(1, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            // that's what makes it stubborn
                        }
                    }
                }).start();
    }

    private void workForAMinute(JobContext job, Collection<Boolean> leaseLost) throws InterruptedException {
        started.countDown();
        try {
            Thread.sleep(60_000);
        } catch (InterruptedException e) {
            leaseLost.add(job.isLeaseLost());
            throw e;
        }
    }

    private void awaitStarted(int handlers) {
        await().untilAsserted(() -> assertThat(started.getCount()).isEqualTo(SLOTS - handlers));
    }

    private static Set<Thread> threads() {
        return Thread.getAllStackTraces().keySet().stream().filter(thread -> thread.getName().startsWith("taskrelay-"))
                .collect(Collectors.toSet());
    }

    private static Duration timeToClose(Worker worker) {
        long start = System.nanoTime();
        worker.close();
        return Duration.ofNanos(System.nanoTime() - start);
    }

    private static void insertEffect(Connection transaction, JobContext job) throws SQLException {
        TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", job.jobId());
    }

    private long effects(long id) throws SQLException {
        return queue.row("SELECT count(*) AS n FROM effects WHERE job_id = ?", id).number("n");
    }

    private List<String> outcomes(long id) throws SQLException {
        return queue.attempts(id).stream().map(attempt -> attempt.text("outcome")).toList();
    }
}
