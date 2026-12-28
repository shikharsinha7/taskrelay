package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Cable;
import io.github.shikharsinha7.taskrelay.support.Counts;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

/** Renewing leases, and noticing that one is gone. In these tests the test's own thread is the handler's. */
@Timeout(60)
class HeartbeaterTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    /** Added to the real clock, for the tests that move time by hand. */
    private final AtomicLong skipped = new AtomicLong();

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @AfterEach
    void clearTheInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    void itRenewsALeaseWhenAThirdOfItIsOver() throws SQLException {
        Heartbeater heartbeater = heartbeater(database.dataSource());
        RunningJob job = claim();
        heartbeater.add(job);
        Instant lease = leaseUntil(job);

        skip(9);
        heartbeater.beat();
        assertThat(leaseUntil(job)).as("too early").isEqualTo(lease);

        skip(1);
        heartbeater.beat();
        assertThat(leaseUntil(job)).as("renewed").isAfter(lease);

        Instant renewed = leaseUntil(job);
        heartbeater.beat();
        assertThat(leaseUntil(job)).as("not due again yet").isEqualTo(renewed);
    }

    /** The reaper took the job back and somebody else has it. The new owner's lease must stay as it is. */
    @Test
    void whenTheJobIsSomebodyElsesTheHandlerIsInterrupted() throws SQLException {
        Counts counts = new Counts();
        Heartbeater heartbeater = new Heartbeater(new QueueDatabase(database.dataSource()), this::now, counts);
        RunningJob job = claim();
        heartbeater.add(job);
        queue.expireLease(job.jobId());
        queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"));
        queue.makeReady(job.jobId());
        queue.claimOne("worker-2");
        Instant theirs = leaseUntil(job);

        skip(10);
        heartbeater.beat();

        assertThat(job.isLeaseLost()).isTrue();
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(leaseUntil(job)).isEqualTo(theirs);
        skip(10);
        heartbeater.beat();
        assertThat(counts.all()).as("once, however long the handler goes on").isEqualTo(Map.of("fenced heartbeat", 1L));
    }

    /** The heartbeat and the completion are on their way together, and the completion wins. */
    @Test
    void aJobThatWasCompletedInTheMeantimeIsNotALostOne() throws SQLException {
        RunningJob job = claim();
        Counts counts = new Counts();
        Heartbeater[] heartbeater = new Heartbeater[1];
        heartbeater[0] = new Heartbeater(new QueueDatabase(before("heartbeat", () -> {
            heartbeater[0].remove(job);
            return queue.sql("complete").set("id", job.jobId()).set("lease_token", job.claim().leaseToken())
                    .first(row -> true).orElseThrow();
        })), this::now, counts);
        heartbeater[0].add(job);

        skip(10);
        heartbeater[0].beat();

        assertThat(queue.status(job.jobId())).isEqualTo("succeeded");
        assertThat(job.isLeaseLost()).isFalse();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(counts.all()).isEmpty();
    }

    /** The same moment a little earlier: the completion has the row locked and isn't through yet. The heartbeat fails, and nobody has to worry. */
    @Test
    void aHeartbeatThatMeetsTheCompletionIsNoFailure() throws SQLException {
        RunningJob job = claim();
        Counts counts = new Counts();
        try (Connection completion = queue.connect()) {
            completion.setAutoCommit(false);
            Heartbeater[] heartbeater = new Heartbeater[1];
            heartbeater[0] = new Heartbeater(new QueueDatabase(before("heartbeat", () -> {
                heartbeater[0].remove(job);
                return TestQueue.execute(completion, "UPDATE jobs SET updated_at = now() WHERE id = ?", job.jobId());
            })), this::now, counts);
            heartbeater[0].add(job);

            skip(10);
            heartbeater[0].beat();

            completion.rollback();
        }
        assertThat(counts.all()).isEmpty();
        assertThat(job.isLeaseLost()).isFalse();
    }

    @Test
    void aJobWhoseRowIsLockedDoesNotHoldUpTheOthersAndIsTriedAgain() throws SQLException {
        Heartbeater heartbeater = heartbeater(database.dataSource());
        List<RunningJob> jobs = List.of(claim(), claim(), claim());
        jobs.forEach(heartbeater::add);
        List<Instant> leases = List.of(leaseUntil(jobs.get(0)), leaseUntil(jobs.get(1)), leaseUntil(jobs.get(2)));
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "UPDATE jobs SET updated_at = now() WHERE id = ?", jobs.get(1).jobId());

            skip(10);
            long start = System.nanoTime();
            heartbeater.beat();

            assertThat(Duration.ofNanos(System.nanoTime() - start)).as("no waiting").isLessThan(Duration.ofSeconds(1));
            assertThat(leaseUntil(jobs.get(0))).isAfter(leases.get(0));
            assertThat(leaseUntil(jobs.get(1))).as("locked").isEqualTo(leases.get(1));
            assertThat(leaseUntil(jobs.get(2))).isAfter(leases.get(2));
            assertThat(jobs).noneMatch(RunningJob::isLeaseLost);
            other.rollback();
        }

        skip(3);
        heartbeater.beat();

        assertThat(leaseUntil(jobs.get(1))).as("a tenth of a lease later").isAfter(leases.get(1));
    }

    /** A handler that writes a receipt for its job, say. Its open transaction locks the job's row against deletion only. */
    @Test
    void aHandlersForeignKeyToItsJobIsNotInTheWay() throws SQLException {
        Heartbeater heartbeater = heartbeater(database.dataSource());
        RunningJob job = claim();
        heartbeater.add(job);
        Instant lease = leaseUntil(job);
        queue.execute("CREATE TABLE receipts (job_id BIGINT REFERENCES jobs (id))");
        try (Connection handler = queue.connect()) {
            handler.setAutoCommit(false);
            TestQueue.execute(handler, "INSERT INTO receipts VALUES (?)", job.jobId());

            skip(10);
            heartbeater.beat();

            assertThat(leaseUntil(job)).isAfter(lease);
            handler.rollback();
        }
        queue.execute("DROP TABLE receipts");
    }

    @Test
    void withoutAConnectionTheJobIsKeptUntilItsDeadlineAndThenGivenUp() throws SQLException {
        Heartbeater heartbeater = heartbeater(new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                throw new SQLException("planted: the database is not there");
            }
        });
        RunningJob job = claim();
        heartbeater.add(job);

        skip(29);
        heartbeater.beat();
        heartbeater.watch();
        assertThat(job.isLeaseLost()).isFalse();

        skip(1);
        heartbeater.watch();
        assertThat(Thread.currentThread().isInterrupted()).as("interrupted, without having asked").isTrue();
        assertThat(job.lostBecause()).isEqualTo("no heartbeat got through for 30 s");
    }

    /** Real threads and a real wait from here on. The reaper looks every 50 ms and never finds the job. */
    @Test
    void aJobThatTakesThreeLeasesKeepsItsLease() throws Exception {
        queue.setLeaseSeconds(1);
        try (Heartbeater heartbeater = heartbeater(database.dataSource())) {
            heartbeater.start();
            RunningJob job = claim();
            heartbeater.add(job);

            Instant end = Instant.now().plusMillis(3500);
            while (Instant.now().isBefore(end)) {
                assertThat(queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"))).isEmpty();
                Thread.sleep(50);
            }

            assertThat(job.isLeaseLost()).isFalse();
        }
    }

    /**
     * The network goes silent for longer than the lease. The thread that sends the heartbeats is stuck in the middle of one,
     * so it can't be the one to notice.
     */
    @Test
    void whenTheDatabaseGoesSilentTheHandlerIsStoppedInTime() throws Exception {
        queue.setLeaseSeconds(2);
        try (Cable cable = Cable.to(database); Heartbeater heartbeater = heartbeater(cable.database().dataSource())) {
            heartbeater.start();
            RunningJob job = claim();
            heartbeater.add(job);
            cable.cut();

            assertThatExceptionOfType(InterruptedException.class).isThrownBy(() -> Thread.sleep(20_000));

            assertThat(job.isLeaseLost()).isTrue();
            Duration afterTheClaim = Duration.ofNanos(System.nanoTime() - job.claim().sentAt());
            assertThat(afterTheClaim).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(4));
            cable.mend();
        }
    }

    @Test
    void anOutageShorterThanTheLeaseIsHarmless() throws Exception {
        queue.setLeaseSeconds(3);
        try (Cable cable = Cable.to(database); Heartbeater heartbeater = heartbeater(cable.database().dataSource())) {
            heartbeater.start();
            RunningJob job = claim();
            heartbeater.add(job);
            Instant lease = leaseUntil(job);

            cable.cut();
            Thread.sleep(1500);
            cable.mend();
            Thread.sleep(2000);

            assertThat(job.isLeaseLost()).isFalse();
            assertThat(leaseUntil(job)).isAfter(lease.plusSeconds(1));
        }
    }

    /** One job's heartbeat always fails, and its connection survives. */
    @Test
    void anErrorInOneHeartbeatDoesNotStopTheOthers() throws SQLException {
        RunningJob odd = claim();
        RunningJob normal = claim();
        Statements failsForTheOddOne = BrokenSql.replacing("heartbeat", """
                UPDATE jobs SET lease_until = now() + make_interval(secs => :lease_seconds / (:id - %d))
                WHERE id = :id AND lease_token = :lease_token RETURNING lease_until;""".formatted(odd.jobId()));
        Heartbeater heartbeater = new Heartbeater(
                new QueueDatabase(database.dataSource(), failsForTheOddOne, QueueDatabase.DEFAULT_LIMIT), this::now, QueueEvents.NONE);
        heartbeater.add(odd);
        heartbeater.add(normal);
        Instant lease = leaseUntil(normal);

        skip(10);
        heartbeater.beat();

        assertThat(leaseUntil(normal)).isNotEqualTo(lease);
        assertThat(odd.isLeaseLost()).isFalse();
    }

    /** Once for each job whose lease wasn't renewed, whether its row was locked or the connection broke halfway through the list. */
    @Test
    void whoeverCountsHearsOfEachHeartbeatThatFails() throws SQLException {
        Counts counts = new Counts();
        List<RunningJob> jobs = List.of(claim(), claim(), claim());
        AtomicLong beats = new AtomicLong();
        DataSource breaksAtTheSecond = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = database.connect();
                return Hooks.before("heartbeat", real, () -> {
                    if (beats.incrementAndGet() == 2) {
                        real.close();
                    }
                    return null;
                });
            }
        };
        Heartbeater heartbeater = new Heartbeater(new QueueDatabase(breaksAtTheSecond), this::now, counts);
        jobs.forEach(heartbeater::add);

        skip(10);
        heartbeater.beat();
        assertThat(counts.all()).isEqualTo(Map.of("heartbeat failed", 2L));

        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            for (RunningJob job : jobs) {
                TestQueue.execute(other, "UPDATE jobs SET updated_at = now() WHERE id = ?", job.jobId());
            }
            skip(10);
            heartbeater.beat();
            assertThat(counts.all()).as("all three are locked").isEqualTo(Map.of("heartbeat failed", 5L));
            other.rollback();
        }
        skip(10);
        heartbeater.beat();
        assertThat(counts.all()).as("and now they're fine").isEqualTo(Map.of("heartbeat failed", 5L));
        assertThat(jobs).noneMatch(RunningJob::isLeaseLost);
    }

    private Heartbeater heartbeater(DataSource dataSource) {
        return new Heartbeater(new QueueDatabase(dataSource), this::now, QueueEvents.NONE);
    }

    private long now() {
        return System.nanoTime() + skipped.get();
    }

    private void skip(long seconds) {
        skipped.addAndGet(Duration.ofSeconds(seconds).toNanos());
    }

    private RunningJob claim() throws SQLException {
        queue.enqueue();
        return new RunningJob(new Claimer(new QueueDatabase(database.dataSource()), "worker-1", List.of(queue.name()))
                .claim(1).getFirst(), null, this::now);
    }

    private Instant leaseUntil(RunningJob job) throws SQLException {
        return queue.job(job.jobId()).time("lease_until");
    }

    private static DataSource before(String statement, Callable<?> action) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return Hooks.before(statement, database.connect(), action);
            }
        };
    }
}
