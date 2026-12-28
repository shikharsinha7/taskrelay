package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.PermanentFailure;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * One job at a time, on the test's own thread: what a handler gets, and what is left in the database however it ends. The
 * table {@code effects} stands for the handler's work, with one row for each time it was done.
 */
@Timeout(60)
class JobRunnerTest {

    private static TestDatabase database;
    private static HikariDataSource pool;

    @AutoClose
    private TestQueue queue;
    private Heartbeater heartbeater;

    /** Added to the real clock, to make a heartbeat due. */
    private final AtomicLong skipped = new AtomicLong();

    /** One connection and no more. A runner that asked for a second one while it holds the first would get an error. */
    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        try (Connection connection = database.connect()) {
            TestQueue.execute(connection, "CREATE TABLE effects (job_id BIGINT NOT NULL)");
        }
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(1);
        config.setConnectionTimeout(1000);
        pool = new HikariDataSource(config);
    }

    @AfterAll
    static void closePool() {
        pool.close();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        heartbeater = new Heartbeater(new QueueDatabase(database.dataSource()), () -> System.nanoTime() + skipped.get(), QueueEvents.NONE);
    }

    // ---- how a job ends when all goes well

    @Test
    void aPlainHandlerGetsTheJobAndCompletesItByReturning() throws SQLException {
        long id = queue.enqueue(Map.of("payload", "{\"n\": 42}", "max_attempts", 3));
        List<String> seen = new ArrayList<>();

        runPlain(pool, job -> seen.add(job.jobId() + " " + job.type() + " " + job.payload() + " " + job.attempt() + "/"
                + job.maxAttempts() + " " + job.isLeaseLost()));

        assertThat(seen).containsExactly(id + " test {\"n\": 42} 1/3 false");
        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(outcomes(id)).containsExactly("succeeded");
    }

    @Test
    void aTransactionalHandlersWorkCommitsTogetherWithTheCompletion() throws SQLException {
        long id = queue.enqueue();
        List<String> before = new ArrayList<>();
        DataSource looksJustBeforeTheCommit = connections(real -> Hooks.before("complete_attempt", real, () ->
                before.add(queue.status(id) + ", effects: " + effects(id))));

        runTransactional(looksJustBeforeTheCommit, (job, transaction) -> insertEffect(transaction, id));

        assertThat(before).as("what others see until the commit").containsExactly("running, effects: 0");
        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
        assertThat(outcomes(id)).containsExactly("succeeded");
    }

    // ---- when the handler fails

    @Test
    void whatATransactionalHandlerDidBeforeItFailedIsRolledBack() throws SQLException {
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            throw new IllegalStateException("planted");
        });

        assertThat(effects(id)).isZero();
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(outcomes(id)).containsExactly("failed");
    }

    /** The handler caught the exception, but PostgreSQL has given the transaction up. It can't be completed any more. */
    @Test
    void aSqlErrorTheHandlerSwallowedIsAFailureToo() throws SQLException {
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            assertThatExceptionOfType(SQLException.class).isThrownBy(() -> TestQueue.execute(transaction, "SELECT 1 / 0"));
        });

        assertThat(effects(id)).isZero();
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(outcomes(id)).containsExactly("failed");
    }

    /** 1 to 2 s after the first failure, 2 to 4 s after the second, and nothing after the third, which was the last. */
    @Test
    void aJobThatKeepsFailingIsTriedAgainLaterAndLaterAndThenItIsDead() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 3));
        for (int attempt = 1; attempt <= 3; attempt++) {
            String message = "planted, number " + attempt;
            runPlain(pool, job -> {
                throw new IllegalStateException(message);
            });

            Row job = queue.job(id);
            assertThat(job.text("last_error")).isEqualTo("java.lang.IllegalStateException: " + message);
            if (attempt < 3) {
                assertThat(job.text("status")).isEqualTo("queued");
                Duration wait = Duration.between(job.time("updated_at"), job.time("run_at"));
                assertThat(wait).isBetween(Duration.ofSeconds(1L << (attempt - 1)), Duration.ofSeconds(1L << attempt));
                assertThat(queue.claim("worker-1", 1)).as("not before its time").isEmpty();
                queue.makeReady(id);
            }
        }

        assertThat(queue.status(id)).isEqualTo("dead");
        assertThat(outcomes(id)).containsExactly("failed", "failed", "failed");
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("error"))
                .containsExactly("java.lang.IllegalStateException: planted, number 1",
                        "java.lang.IllegalStateException: planted, number 2",
                        "java.lang.IllegalStateException: planted, number 3");
    }

    @Test
    void aFailureTheHandlerCallsPermanentIsNotTriedAgain() throws SQLException {
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            throw new PermanentFailure("there is no customer 7");
        });

        assertThat(queue.status(id)).isEqualTo("dead");
        assertThat(queue.job(id).text("last_error")).endsWith("PermanentFailure: there is no customer 7");
        assertThat(outcomes(id)).containsExactly("failed");
        assertThat(effects(id)).isZero();
    }

    /** An Error too, and a message PostgreSQL can't store as it is. A failure must never fail to be written down. */
    @Test
    void whateverAHandlerThrowsIsWrittenDown() throws SQLException {
        for (Throwable thrown : List.of(new StackOverflowError("planted"), new Exception("a NUL: \0, and it goes on"),
                new Exception("x".repeat(100_000)), new Exception("half a character: \ud83d"), new Exception())) {
            long id = queue.enqueue();

            runPlain(pool, job -> {
                switch (thrown) {
                    case Error error -> throw error;
                    case Exception exception -> throw exception;
                    default -> throw new AssertionError(thrown);
                }
            });

            assertThat(queue.status(id)).isEqualTo("queued");
            assertThat(queue.job(id).text("last_error")).startsWith(thrown.getClass().getName()).hasSizeLessThanOrEqualTo(500);
            assertThat(outcomes(id)).containsExactly("failed");
        }
    }

    // ---- when the job isn't ours any more

    /**
     * The zombie. While the handler works, the lease runs out, the reaper takes the job back and another worker claims it.
     * The handler notices nothing and returns as if all were well.
     */
    @Test
    void aResultThatComesTooLateIsThrownAwayTogetherWithTheEffect() throws SQLException {
        long id = queue.enqueue();
        Row[] theirs = new Row[1];

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            theirs[0] = somebodyElseTakes(id);
        });

        assertThat(effects(id)).isZero();
        assertThat(queue.job(id)).as("the other worker's job, untouched").isEqualTo(theirs[0]);
        assertThat(outcomes(id)).containsExactly("fenced", null);
    }

    /** The same without a transaction: the effect has happened and stays. This is what "at least once" means. */
    @Test
    void aPlainHandlersEffectOutlivesItsRejectedCompletion() throws SQLException {
        long id = queue.enqueue();
        Row[] theirs = new Row[1];

        runPlain(pool, job -> {
            queue.execute("INSERT INTO effects VALUES (?)", id);
            theirs[0] = somebodyElseTakes(id);
        });

        assertThat(effects(id)).isEqualTo(1);
        assertThat(queue.job(id)).isEqualTo(theirs[0]);
        assertThat(outcomes(id)).containsExactly("fenced", null);
    }

    /** A zombie that fails must not send the job back to the queue or bury it while the other worker is busy with it. */
    @Test
    void aFailureThatComesTooLateChangesNothing() throws SQLException {
        long id = queue.enqueue();
        Row[] theirs = new Row[1];

        runPlain(pool, job -> {
            theirs[0] = somebodyElseTakes(id);
            throw new PermanentFailure("planted");
        });

        assertThat(queue.job(id)).isEqualTo(theirs[0]);
        assertThat(outcomes(id)).containsExactly("fenced", null);
    }

    /** No heartbeat got through for a whole lease, so the handler was stopped, but the job is still ours. It's retried. */
    @Test
    void aJobTheWorkerGaveUpByItselfIsTriedAgainAndSaysWhy() throws SQLException {
        long id = queue.enqueue();

        runPlain(pool, job -> {
            skipped.addAndGet(Duration.ofSeconds(30).toNanos());
            heartbeater.watch();
            Thread.sleep(10_000);
        });

        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(queue.job(id).text("last_error"))
                .startsWith("no heartbeat got through for 30 s; the handler ended with java.lang.InterruptedException");
    }

    /** As after a freeze: nobody has interrupted it yet, but it asks before it goes on, and that's soon enough. */
    @Test
    void aHandlerThatAsksInTimeStopsBeforeItDoesHarm() throws SQLException {
        long id = queue.enqueue();
        AtomicBoolean wentOn = new AtomicBoolean();

        runPlain(pool, job -> {
            skipped.addAndGet(Duration.ofSeconds(30).toNanos());
            job.throwIfLeaseLost();
            wentOn.set(true);
        });

        assertThat(wentOn).isFalse();
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(queue.job(id).text("last_error"))
                .startsWith("no heartbeat got through for 30 s; the handler ended with io.github.shikharsinha7.taskrelay.LeaseLostException");
    }

    /** The lease has ended, but nobody told the handler. So that isn't why it failed, and the history must not say so. */
    @Test
    void aFailureIsNotBlamedOnALeaseThatHadNothingToDoWithIt() throws SQLException {
        long id = queue.enqueue();

        runPlain(pool, job -> {
            skipped.addAndGet(Duration.ofSeconds(30).toNanos());
            throw new IllegalStateException("planted");
        });

        assertThat(queue.job(id).text("last_error")).isEqualTo("java.lang.IllegalStateException: planted");
    }

    /** Late, but nobody has taken the job yet. The work is done, so it counts: the token decides, not the clock. */
    @Test
    void aLateResultCountsAsLongAsNobodyHasTakenTheJob() throws SQLException {
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            queue.expireLease(id);
        });

        assertThat(effects(id)).isEqualTo(1);
        assertThat(queue.status(id)).isEqualTo("succeeded");
    }

    // ---- when the handler has run for longer than it may, which is five minutes here. The lease is an hour

    /** It stops when it's interrupted, so its lease is still good. The failure is written down at once, and nobody waits for the reaper. */
    @Test
    void aHandlerThatStopsAtItsLimitHasFailedAndTheJobSaysWhy() throws SQLException {
        queue.setLeaseSeconds(3600);
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            passTheLimit();
            Thread.sleep(3000);
        });

        Row job = queue.job(id);
        assertThat(job.text("status")).isEqualTo("queued");
        assertThat(job.number("attempts")).as("it counts, or it would hang for ever").isEqualTo(1);
        assertThat(job.text("last_error"))
                .startsWith("it ran for longer than its limit of 300 s; the handler ended with java.lang.InterruptedException");
        assertThat(outcomes(id)).containsExactly("failed");
        assertThat(effects(id)).isZero();
    }

    /** Whoever returns says that the work is done, as after an interrupt for a shutdown. Doing it again would help nobody. */
    @Test
    void aHandlerThatReturnsAfterItsLimitHasDoneItsJob() throws SQLException {
        queue.setLeaseSeconds(3600);
        long id = queue.enqueue();

        runTransactional(pool, (job, transaction) -> {
            passTheLimit();
            heartbeater.beat(); // notes it in the history
            assertThat(queue.attempts(id).getFirst().text("error")).contains("limit of 300 s");
            insertEffect(transaction, id);
        });

        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
        assertThat(outcomes(id)).containsExactly("succeeded");
        assertThat(queue.attempts(id).getFirst().get("error")).as("the note is gone").isNull();
    }

    /** It doesn't stop. The lease ends, because nobody renews it, and the reaper takes the job back with the real reason. */
    @Test
    void ifTheHandlerDoesNotStopTheJobIsTakenBackAndStillSaysWhy() throws SQLException {
        queue.setLeaseSeconds(3600);
        long id = queue.enqueue();
        List<String> seen = new ArrayList<>();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            Instant lease = queue.job(id).time("lease_until");
            passTheLimit();
            heartbeater.beat();
            skipped.addAndGet(Duration.ofMinutes(30).toNanos());
            heartbeater.beat();
            assertThat(queue.job(id).time("lease_until")).as("not renewed any more").isEqualTo(lease);
            queue.expireLease(id);
            queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"));
            seen.add(queue.job(id).text("last_error"));
        });

        assertThat(seen).containsExactly("it ran for longer than its limit of 300 s and didn't end when it was interrupted");
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(effects(id)).isZero();
        assertThat(outcomes(id)).containsExactly("fenced");
        assertThat(queue.attempts(id).getFirst().text("error"))
                .isEqualTo("it ran for longer than its limit of 300 s, and came back after losing its lease");
    }

    /** The limit passes between the end of the handler and its completion, and the thread that looks for that looks just then. */
    @Test
    void theLimitDoesNotCountForTheCompletion() throws SQLException {
        queue.setLeaseSeconds(3600);
        for (String kind : List.of("plain", "transactional")) {
            long id = queue.enqueue();
            AtomicBoolean interrupted = new AtomicBoolean();
            DataSource slow = connections(real -> Hooks.before("complete", real, () -> {
                passTheLimit();
                interrupted.set(Thread.currentThread().isInterrupted());
                return null;
            }));

            if (kind.equals("plain")) {
                runPlain(slow, job -> { });
            } else {
                runTransactional(slow, (job, transaction) -> insertEffect(transaction, id));
            }

            assertThat(interrupted).isFalse();
            assertThat(queue.status(id)).isEqualTo("succeeded");
            assertThat(outcomes(id)).containsExactly("succeeded");
        }
    }

    /** A moment later the connection is back in the pool, and somebody else's. */
    @Test
    void onceTheHandlerHasEndedNobodyClosesItsConnection() throws SQLException {
        queue.setLeaseSeconds(3600);
        long id = queue.enqueue();
        AtomicInteger looks = new AtomicInteger();
        AtomicBoolean closed = new AtomicBoolean();
        DataSource watched = connections(real ->
                Hooks.beforeMethod("rollback", Hooks.beforeMethod("abort", real, () -> closed.getAndSet(true)), () -> {
                    skipped.addAndGet(Duration.ofSeconds(3).toNanos());
                    heartbeater.watch();
                    return looks.incrementAndGet();
                }));

        runTransactional(watched, (job, transaction) -> {
            passTheLimit();
            Thread.sleep(3000);
        });

        assertThat(looks).hasPositiveValue();
        assertThat(closed).isFalse();
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(outcomes(id)).containsExactly("failed");
    }

    /** Five minutes and then some, and the thread that watches the time looks. */
    private void passTheLimit() {
        skipped.addAndGet(Duration.ofMinutes(5).toNanos());
        heartbeater.watch();
    }

    // ---- when the worker is closing. A handler here interrupts itself through the runner, which is as good as another thread

    @Test
    void aJobClaimedAtTheLastMomentIsGivenBackAndNotStarted() throws SQLException {
        long id = queue.enqueue();
        AtomicBoolean ran = new AtomicBoolean();
        JobRunner runner = runner(new QueueDatabase(pool), Map.of("test", job -> ran.set(true)), Map.of());
        ClaimedJob claim = claim();
        runner.stopHandlers();

        runner.run(claim);

        assertThat(ran).isFalse();
        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(queue.job(id).number("attempts")).isZero();
        assertThat(outcomes(id)).isEmpty();
    }

    /** It was told to stop, but it had finished already, or it finished instead. Either way the work is done. */
    @Test
    void aHandlerThatReturnsAfterItWasToldToStopHasDoneItsJob() throws SQLException {
        long id = queue.enqueue();
        JobRunner[] runner = new JobRunner[1];
        runner[0] = runner(new QueueDatabase(pool), Map.of(), Map.of("test", (job, transaction) -> {
            insertEffect(transaction, id);
            runner[0].stopHandlers();
        }));

        runner[0].run(claim());

        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
    }

    /** While the handler had its time, the lease ran out and somebody else got the job. Giving it back would take it from them. */
    @Test
    void aJobThatIsSomebodyElsesIsNotGivenBack() throws SQLException {
        long id = queue.enqueue();
        Row[] theirs = new Row[1];
        JobRunner[] runner = new JobRunner[1];
        runner[0] = runner(new QueueDatabase(pool), Map.of("test", job -> {
            theirs[0] = somebodyElseTakes(id);
            runner[0].stopHandlers();
            Thread.sleep(10_000);
        }), Map.of());

        runner[0].run(claim());

        assertThat(queue.job(id)).isEqualTo(theirs[0]);
        assertThat(outcomes(id)).containsExactly("fenced", null);
    }

    /** The worker had given the job up before it was asked to close. Its last error should say so. */
    @Test
    void aJobThatWasLostBeforeIsAFailureAndNotAShutdown() throws SQLException {
        long id = queue.enqueue();
        JobRunner[] runner = new JobRunner[1];
        runner[0] = runner(new QueueDatabase(pool), Map.of("test", job -> {
            skipped.addAndGet(Duration.ofSeconds(30).toNanos());
            heartbeater.watch();
            runner[0].stopHandlers();
            Thread.sleep(10_000);
        }), Map.of());

        runner[0].run(claim());

        assertThat(queue.job(id).text("last_error")).startsWith("no heartbeat got through for 30 s");
        assertThat(outcomes(id)).containsExactly("failed");
    }

    @Test
    void ifAJobCannotBeGivenBackItsLeaseTakesCareOfIt() throws SQLException {
        long id = queue.enqueue();
        ClaimedJob claim = claim();
        JobRunner[] runner = new JobRunner[1];
        DataSource gone = connections(real -> {
            throw new SQLException("planted: the database is not there");
        });
        runner[0] = runner(new QueueDatabase(gone), Map.of("test", job -> {
            runner[0].stopHandlers();
            Thread.sleep(10_000);
        }), Map.of());

        runner[0].run(claim);

        assertThat(queue.status(id)).isEqualTo("running");
        assertThat(outcomes(id)).containsOnlyNulls();
    }

    // ---- when the database misbehaves at the worst moment

    /**
     * The commit goes through, and the connection breaks before the answer arrives. The worker sees an error and can't know
     * better. Whatever it does next must leave the finished job alone.
     */
    @Test
    void ifTheAnswerToTheCommitIsLostTheJobStaysDone() throws SQLException {
        long id = queue.enqueue();
        AtomicInteger commits = new AtomicInteger();
        DataSource losesTheFirstAnswer = connections(real -> Hooks.afterCommit(real, () -> {
            if (commits.incrementAndGet() == 1) {
                throw new SQLException("planted: connection reset", "08006");
            }
            return null;
        }));

        runTransactional(losesTheFirstAnswer, (job, transaction) -> insertEffect(transaction, id));

        assertThat(commits).as("the completion, and the attempt to write down a failure").hasValue(2);
        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
        assertThat(outcomes(id)).containsExactly("succeeded");
    }

    /** The other possibility, and to the worker it looks the same: the connection broke before the commit arrived. */
    @Test
    void ifTheCommitNeverArrivesTheJobIsTriedAgain() throws SQLException {
        long id = queue.enqueue();
        AtomicBoolean broken = new AtomicBoolean();
        DataSource breaksOnce = connections(real -> Hooks.before("complete_attempt", real, () -> {
            if (broken.compareAndSet(false, true)) {
                real.abort(Runnable::run); // the statement after this one, and the commit, find no connection
            }
            return null;
        }));

        runTransactional(breaksOnce, (job, transaction) -> insertEffect(transaction, id));

        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(effects(id)).isZero();
        assertThat(outcomes(id)).containsExactly("failed");
    }

    /** The database is gone when the failure is to be written down. The job waits for its lease to end, and nothing escapes. */
    @Test
    void ifEvenTheFailureCannotBeWrittenDownTheLeaseTakesCareOfTheJob() throws SQLException {
        long id = queue.enqueue();
        ClaimedJob claim = claim();
        DataSource gone = connections(real -> {
            throw new SQLException("planted: the database is not there");
        });

        runner(new QueueDatabase(gone), Map.of("test", job -> { }), Map.of()).run(claim);

        assertThat(queue.status(id)).isEqualTo("running");
        assertThat(outcomes(id)).containsOnlyNulls();
    }

    /** The queue's own statements have a limit, also inside the handler's transaction. The handler's SQL has none. */
    @Test
    void theLimitIsForTheCompletionAndNotForTheHandlersSql() throws SQLException {
        long slow = queue.enqueue();
        QueueDatabase impatient = new QueueDatabase(pool, new Statements(), Duration.ofSeconds(1));
        runner(impatient, Map.of(), Map.of("test", (job, transaction) -> TestQueue.execute(transaction, "SELECT pg_sleep(3)")))
                .run(claim());
        assertThat(queue.status(slow)).isEqualTo("succeeded");

        long heldUp = queue.enqueue();
        ClaimedJob claim = claim();
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "UPDATE jobs SET updated_at = now() WHERE id = ?", heldUp);
            long start = System.nanoTime();

            runner(impatient, Map.of(), Map.of("test", (job, transaction) -> insertEffect(transaction, heldUp))).run(claim);

            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
            other.rollback();
        }
        assertThat(effects(heldUp)).isZero();
    }

    /** Otherwise a crash between the two would leave an open attempt on a job that isn't running. */
    @Test
    void theJobAndItsAttemptEndTogetherOrNotAtAll() throws SQLException {
        Statements cannotCloseAttempts = BrokenSql.replacing("complete_attempt",
                "UPDATE job_attempts SET outcome = left(:outcome, 1 / 0) WHERE job_id = :id AND lease_token = :lease_token"
                        + " AND :error::text IS NULL;");
        QueueDatabase broken = new QueueDatabase(pool, cannotCloseAttempts, QueueDatabase.DEFAULT_LIMIT);

        long plain = queue.enqueue();
        runner(broken, Map.of("test", job -> { }), Map.of()).run(claim());
        long transactional = queue.enqueue();
        runner(broken, Map.of(), Map.of("test", (job, transaction) -> insertEffect(transaction, transactional))).run(claim());

        assertThat(queue.status(plain)).isEqualTo("running");
        assertThat(queue.status(transactional)).isEqualTo("running");
        assertThat(effects(transactional)).isZero();
    }

    // ---- the heartbeater and the interrupt

    /** A heartbeat for a job that is just being completed would find nothing and report a healthy job as lost. */
    @Test
    void noHeartbeatGoesOutOnceTheCompletionHasBegun() throws SQLException {
        for (String kind : List.of("plain", "transactional")) {
            long id = queue.enqueue();
            List<Boolean> renewed = new ArrayList<>();
            DataSource beatsBeforeTheCompletion = connections(real ->
                    Hooks.before("complete", real, () -> renewed.add(isRenewedByAHeartbeat(id))));

            if (kind.equals("plain")) {
                runPlain(beatsBeforeTheCompletion, job -> renewed.add(isRenewedByAHeartbeat(id)));
            } else {
                runTransactional(beatsBeforeTheCompletion, (job, transaction) -> renewed.add(isRenewedByAHeartbeat(id)));
            }

            assertThat(renewed).as(kind + ": in the handler, then before the completion").containsExactly(true, false);
        }
    }

    /**
     * The heartbeater gave the job up at the last moment, or the handler caught an InterruptedException and set the flag
     * again, as good handlers do. A pool with no connection to spare makes the thread wait, and an interrupted thread doesn't
     * wait: it gets an error. So here the only connection is taken until a moment after the handler has ended.
     */
    @Test
    void aLeftoverInterruptDoesNotGetInTheWayOfTheRecord() throws SQLException {
        long good = queue.enqueue();
        runPlain(pool, job -> {
            takeTheConnectionForAMoment();
            Thread.currentThread().interrupt();
        });
        assertThat(queue.status(good)).isEqualTo("succeeded");
        assertThat(Thread.currentThread().isInterrupted()).isFalse();

        long bad = queue.enqueue();
        runPlain(pool, job -> {
            takeTheConnectionForAMoment();
            Thread.currentThread().interrupt();
            throw new IllegalStateException("planted");
        });
        assertThat(queue.status(bad)).isEqualTo("queued");
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    // ---- what a handler may not do, and what a worker doesn't know

    @Test
    void aHandlerCannotEndItsTransactionOrChangeItsIsolation() throws SQLException {
        long id = queue.enqueue();
        List<ThrowingCallable> forbidden = new ArrayList<>();

        runTransactional(pool, (job, transaction) -> {
            insertEffect(transaction, id);
            forbidden.addAll(List.of(transaction::commit, transaction::rollback, transaction::close,
                    () -> transaction.setAutoCommit(true), () -> transaction.abort(Runnable::run),
                    () -> transaction.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ)));
            for (ThrowingCallable refused : forbidden) {
                assertThatExceptionOfType(UnsupportedOperationException.class).isThrownBy(refused);
            }
            Savepoint savepoint = transaction.setSavepoint();
            insertEffect(transaction, id);
            transaction.rollback(savepoint); // this one is the handler's business
        });

        assertThat(forbidden).hasSize(6);
        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
    }

    @Test
    void aJobOfAnUnknownTypeIsGivenBackForAWhileAndCostsNoAttempt() throws SQLException {
        long id = queue.enqueue(Map.of("type", "from_the_future"));

        runPlain(pool, job -> { });

        Row job = queue.job(id);
        assertThat(job.text("status")).isEqualTo("queued");
        assertThat(job.number("attempts")).isZero();
        assertThat(job.time("run_at")).isBetween(Instant.now().plusSeconds(25), Instant.now().plusSeconds(31));
        assertThat(outcomes(id)).isEmpty();
    }

    // ---- helpers

    private void runPlain(DataSource dataSource, JobHandler handler) throws SQLException {
        runner(new QueueDatabase(dataSource), Map.of("test", handler), Map.of()).run(claim());
    }

    private void runTransactional(DataSource dataSource, TransactionalJobHandler handler) throws SQLException {
        runner(new QueueDatabase(dataSource), Map.of(), Map.of("test", handler)).run(claim());
    }

    private JobRunner runner(QueueDatabase queueDatabase, Map<String, JobHandler> plain,
            Map<String, TransactionalJobHandler> transactional) {
        return new JobRunner(queueDatabase, heartbeater, plain, transactional, Map.of("test", Duration.ofMinutes(5)), QueueEvents.NONE);
    }

    private ClaimedJob claim() throws SQLException {
        return new Claimer(new QueueDatabase(database.dataSource()), "worker-1", List.of(queue.name())).claim(1).getFirst();
    }

    /** The lease runs out, the reaper acts, and worker-2 claims the job. Returns the job as it is then. */
    private Row somebodyElseTakes(long id) throws SQLException {
        queue.expireLease(id);
        queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"));
        queue.makeReady(id);
        assertThat(queue.claimOne("worker-2").id()).isEqualTo(id);
        return queue.job(id);
    }

    private boolean isRenewedByAHeartbeat(long id) throws SQLException {
        Instant before = queue.job(id).time("lease_until");
        skipped.addAndGet(Duration.ofSeconds(10).toNanos());
        heartbeater.beat();
        return queue.job(id).time("lease_until").isAfter(before);
    }

    private static void takeTheConnectionForAMoment() throws SQLException {
        Connection taken = pool.getConnection();
        // evicting closes it and lets the pool open another; like close(), but without the checked exception
        CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS).execute(() -> pool.evictConnection(taken));
    }

    private static void insertEffect(Connection transaction, long id) throws SQLException {
        TestQueue.execute(transaction, "INSERT INTO effects VALUES (?)", id);
    }

    private long effects(long id) throws SQLException {
        return queue.row("SELECT count(*) AS n FROM effects WHERE job_id = ?", id).number("n");
    }

    private List<String> outcomes(long id) throws SQLException {
        return queue.attempts(id).stream().map(attempt -> attempt.text("outcome")).toList();
    }

    /** New connections, each changed in some way. */
    private static DataSource connections(Change change) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return change.apply(database.connect());
            }
        };
    }

    private interface Change {
        Connection apply(Connection real) throws SQLException;
    }
}
