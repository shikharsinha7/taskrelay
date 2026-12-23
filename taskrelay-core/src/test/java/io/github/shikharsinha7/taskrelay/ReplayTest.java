package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** Dead jobs that get another chance, from Java. What the statement does to a job is in RetryStatementTest. */
class ReplayTest {

    private static TestDatabase database;
    private static JobClient client;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        client = new JobClient(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @Test
    void aReplayedJobIsReadyAtOnceAndKeepsItsHistory() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 2));
        queue.fail(queue.claimOne("w"), "first", false);
        queue.makeReady(id);
        queue.fail(queue.claimOne("w"), "second", false);
        List<Row> history = queue.attempts(id);

        client.replay(id);

        Row job = queue.job(id);
        assertThat(job.text("status")).isEqualTo("queued");
        assertThat(job.time("run_at")).isBeforeOrEqualTo(Instant.now().plusSeconds(5)); // the two clocks may differ a little
        assertThat(queue.attempts(id)).isEqualTo(history).extracting(attempt -> attempt.text("error"))
                .containsExactly("first", "second");
        Claim claim = queue.claimOne("w");
        assertThat(claim.attempt() + " of " + claim.maxAttempts()).isEqualTo("3 of 4");
        assertThat(queue.complete(claim)).isTrue();
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("failed", "failed", "succeeded");
    }

    @Test
    void onlyADeadJobIsReplayedAndTheErrorSaysWhatItIsInstead() throws SQLException {
        long id = queue.enqueue();
        assertThatExceptionOfType(JobNotDeadException.class).isThrownBy(() -> client.replay(id))
                .returns("queued", JobNotDeadException::status);
        Claim claim = queue.claimOne("w");
        assertThatExceptionOfType(JobNotDeadException.class).isThrownBy(() -> client.replay(id))
                .returns("running", JobNotDeadException::status);
        queue.complete(claim);
        assertThatExceptionOfType(JobNotDeadException.class).isThrownBy(() -> client.replay(id))
                .withMessage("job " + id + " is succeeded, and only a dead job can be replayed");

        assertThatExceptionOfType(JobNotFoundException.class).isThrownBy(() -> client.replay(Long.MAX_VALUE));
    }

    @Test
    void aReplayIsCommittedWhateverThePoolsSettings() throws SQLException {
        long id = deadJobWithKey("k");

        new JobClient(connections(connection -> {
            connection.setAutoCommit(false);
            return connection;
        })).replay(id);

        assertThat(queue.status(id)).isEqualTo("queued");
    }

    // ---- the dedupe key. It was free as soon as the job was dead, and a newer job may have taken it

    @Test
    void whileANewerJobHasItsDedupeKeyADeadJobStaysDead() throws SQLException {
        long dead = deadJobWithKey("report-7");
        Row before = queue.job(dead);
        long newer = client.enqueue(spec("report-7")).jobId();

        assertThatExceptionOfType(DedupeKeyTakenException.class).isThrownBy(() -> client.replay(dead))
                .as("waiting").returns(newer, DedupeKeyTakenException::holderJobId);
        Claim claim = queue.claimOne("w");
        assertThatExceptionOfType(DedupeKeyTakenException.class).isThrownBy(() -> client.replay(dead)).as("running");
        assertThat(queue.job(dead)).isEqualTo(before);

        queue.complete(claim);
        client.replay(dead);

        assertThat(queue.status(dead)).isEqualTo("queued");
        assertThat(client.enqueue(spec("report-7"))).as("now the replayed job has the key").isEqualTo(new Enqueued(dead, true));
    }

    /** The replay is refused, and before the client can ask which job has the key, that one is done. */
    @Test
    void ifTheNewerJobEndsJustThenTheReplayIsTriedAgain() throws SQLException {
        long dead = deadJobWithKey("report-7");
        client.enqueue(spec("report-7"));
        Claim newer = queue.claimOne("w");

        client(before("find_dedupe_key_holder", () -> queue.complete(newer))).replay(dead);

        assertThat(queue.status(dead)).isEqualTo("queued");
    }

    /** The other way to be too late: the job was still running when it was to be replayed, and is dead a moment after. */
    @Test
    void ifTheJobDiesJustThenTheReplayIsTriedAgain() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");

        client(before("find_status", () -> queue.fail(claim, "planted", true))).replay(id);

        assertThat(queue.status(id)).isEqualTo("queued");
    }

    /** Only a taken key is worth a second look. Anything else the caller has to hear about as it is. */
    @Test
    void anyOtherErrorIsPassedOnAtOnce() throws SQLException {
        long dead = deadJobWithKey("report-7");
        AtomicInteger tries = new AtomicInteger();

        assertThatExceptionOfType(SQLException.class).isThrownBy(() -> client(before("replay_dead", () -> {
            tries.incrementAndGet();
            throw new SQLException("planted: connection reset", "08006");
        })).replay(dead)).withMessageContaining("planted");

        assertThat(tries).hasValue(1);
    }

    @Test
    void itDoesNotTryForEver() throws SQLException {
        long dead = deadJobWithKey("report-7");
        AtomicInteger tries = new AtomicInteger();
        JobClient unlucky = client(before("replay_dead", () -> client.enqueue(spec("report-7"))),
                before("find_dedupe_key_holder", () -> {
                    tries.incrementAndGet();
                    return queue.complete(queue.claimOne("w"));
                }));

        assertThatIllegalStateException().isThrownBy(() -> unlucky.replay(dead)).withMessageContaining("5 times");

        assertThat(tries).hasValue(5);
        assertThat(queue.status(dead)).isEqualTo("dead");
    }

    // ---- at the same moment

    /** Two people press the button, or one of them twice. The budget must not be granted twice. */
    @Test
    void sixteenReplaysAtOnceAreOneReplay() throws Exception {
        long id = queue.enqueue(Map.of("max_attempts", 3));
        queue.fail(queue.claimOne("w"), "planted", true);
        AtomicInteger replayed = new AtomicInteger();
        AtomicInteger refused = new AtomicInteger();

        together(16, () -> {
            try {
                client.replay(id);
                replayed.incrementAndGet();
            } catch (JobNotDeadException e) {
                refused.incrementAndGet();
            }
        });

        assertThat(replayed).hasValue(1);
        assertThat(refused).hasValue(15);
        assertThat(queue.job(id).number("max_attempts")).isEqualTo(4);
    }

    /** A producer sends the key at the moment somebody replays the dead job that had it. One of them gets it. */
    @Test
    void aReplayAndAnEnqueueWithTheSameKeyLeaveOneJob() throws Exception {
        int refused = 0;
        for (int round = 0; round < 100; round++) {
            String key = "round-" + round;
            long dead = deadJobWithKey(key);
            AtomicInteger next = new AtomicInteger();
            AtomicInteger taken = new AtomicInteger();

            together(2, () -> {
                if (next.getAndIncrement() == 0) {
                    client.enqueue(spec(key));
                } else {
                    try {
                        client.replay(dead);
                    } catch (DedupeKeyTakenException e) {
                        taken.incrementAndGet();
                    }
                }
            });

            assertThat(queue.rows("SELECT id FROM jobs WHERE queue = ? AND dedupe_key = ? AND status = 'queued'",
                    queue.name(), key)).as(key).hasSize(1);
            assertThat(queue.status(dead)).as(key).isEqualTo(taken.get() == 1 ? "dead" : "queued");
            refused += taken.get();
        }
        assertThat(refused).as("both of them win sometimes").isBetween(1, 99);
    }

    // ---- helpers

    private JobSpec spec(String dedupeKey) {
        return JobSpec.of("test").queue(queue.name()).dedupeKey(dedupeKey).build();
    }

    private long deadJobWithKey(String key) throws SQLException {
        long id = client.enqueue(spec(key)).jobId();
        Claim claim = queue.claim("w", 100).stream().filter(one -> one.id() == id).findFirst().orElseThrow();
        queue.fail(claim, "planted", true);
        return id;
    }

    private interface Action {
        void run() throws Exception;
    }

    private static void together(int count, Action action) throws Exception {
        CyclicBarrier start = new CyclicBarrier(count);
        Callable<Void> one = () -> {
            start.await();
            action.run();
            return null;
        };
        try (ExecutorService threads = Executors.newFixedThreadPool(count)) {
            for (Future<Void> done : threads.invokeAll(Collections.nCopies(count, one))) {
                done.get();
            }
        }
    }

    private record Before(String statement, Callable<?> action) {
    }

    private static Before before(String statement, Callable<?> action) {
        return new Before(statement, action);
    }

    /** A client that does something just before each of these statements. */
    private static JobClient client(Before... hooks) {
        return new JobClient(connections(connection -> {
            for (Before hook : hooks) {
                connection = Hooks.before(hook.statement(), connection, hook.action());
            }
            return connection;
        }));
    }

    private interface Change {
        Connection apply(Connection real) throws SQLException;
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
}
