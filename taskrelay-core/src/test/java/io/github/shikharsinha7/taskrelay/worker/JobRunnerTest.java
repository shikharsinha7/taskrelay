package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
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
        heartbeater = new Heartbeater(new QueueDatabase(database.dataSource()), () -> System.nanoTime() + skipped.get());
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
        assertThat(queue.status(id)).isNotEqualTo("succeeded");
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
        assertThat(queue.status(id)).isNotEqualTo("succeeded");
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

    // ---- when the database misbehaves at the worst moment

    /**
     * The commit goes through, and the connection breaks before the answer arrives. The worker sees an error and can't know
     * better. Whatever it does next must leave the finished job alone.
     */
    @Test
    void ifTheAnswerToTheCommitIsLostTheJobStaysDone() throws SQLException {
        long id = queue.enqueue();
        DataSource losesTheAnswer = connections(real -> Hooks.afterCommit(real, () -> {
            throw new SQLException("planted: connection reset", "08006");
        }));

        runTransactional(losesTheAnswer, (job, transaction) -> insertEffect(transaction, id));

        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(effects(id)).isEqualTo(1);
        assertThat(outcomes(id)).containsExactly("succeeded");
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

    /** The heartbeater gave the job up at the last moment, or the handler left the flag set. The pool would refuse. */
    @Test
    void aLeftoverInterruptDoesNotGetInTheWayOfTheCompletion() throws SQLException {
        long id = queue.enqueue();

        runPlain(pool, job -> Thread.currentThread().interrupt());

        assertThat(queue.status(id)).isEqualTo("succeeded");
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
        return new JobRunner(queueDatabase, heartbeater, plain, transactional);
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
        Connection apply(Connection real);
    }
}
