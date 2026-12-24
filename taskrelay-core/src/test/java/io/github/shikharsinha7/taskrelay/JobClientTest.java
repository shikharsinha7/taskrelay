package io.github.shikharsinha7.taskrelay;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;

/** Enqueueing from Java: the caller's transaction, and what happens when a key is taken. */
class JobClientTest {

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

    // ---- a new job

    @Test
    void everySettingReachesTheJob() throws SQLException {
        Instant runAt = Instant.parse("2030-01-01T00:00:00Z");

        Enqueued answer = client.enqueue(spec().payload("{\"to\": \"₹\"}").priority(3).runAt(runAt).maxAttempts(4)
                .dedupeKey("d").enqueueKey("e").serializationKey("s").build());

        assertThat(answer.deduplicated()).isFalse();
        Row job = queue.job(answer.jobId());
        assertThat(job.text("queue")).isEqualTo(queue.name());
        assertThat(job.text("type")).isEqualTo("report");
        assertThat(job.text("payload")).isEqualTo("{\"to\": \"₹\"}");
        assertThat(job.number("priority")).isEqualTo(3);
        assertThat(job.time("run_at")).isEqualTo(runAt);
        assertThat(job.number("max_attempts")).isEqualTo(4);
        assertThat(job.text("dedupe_key") + job.text("enqueue_key") + job.text("serialization_key")).isEqualTo("des");
    }

    @Test
    void aDelayIsAddedByTheDatabase() throws SQLException {
        Row job = queue.job(client.enqueue(spec().delay(Duration.ofMillis(1500)).build()).jobId());

        assertThat(Duration.between(job.time("created_at"), job.time("run_at"))).isEqualTo(Duration.ofMillis(1500));
    }

    @Test
    void theJobAndTheCallersOwnDataCommitTogetherOrNotAtAll() throws SQLException {
        queue.execute("CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY)");
        try (Connection order = queue.connect()) {
            order.setAutoCommit(false);

            TestQueue.execute(order, "INSERT INTO orders VALUES (1)");
            long lost = client.enqueue(order, spec().build()).jobId();
            order.rollback();
            assertThat(queue.rows("SELECT 1 FROM orders WHERE id = 1")).isEmpty();
            assertThat(queue.rows("SELECT 1 FROM jobs WHERE id = ?", lost)).isEmpty();

            TestQueue.execute(order, "INSERT INTO orders VALUES (2)");
            long kept = client.enqueue(order, spec().build()).jobId();
            order.commit();
            assertThat(queue.rows("SELECT 1 FROM orders WHERE id = 2")).hasSize(1);
            assertThat(queue.status(kept)).isEqualTo("queued");
        }
    }

    /** Some pools hand out connections with autocommit off. Without care the job would vanish with the connection. */
    @Test
    void aJobEnqueuedOnItsOwnIsCommittedWhateverThePoolsSettings() throws SQLException {
        PGSimpleDataSource noAutoCommit = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                connection.setAutoCommit(false);
                return connection;
            }
        };
        noAutoCommit.setUrl(database.url());
        noAutoCommit.setUser(database.username());
        noAutoCommit.setPassword(database.password());

        long id = new JobClient(noAutoCommit).enqueue(spec().build()).jobId();

        assertThat(queue.status(id)).isEqualTo("queued");
    }

    @Test
    void aQueueNobodyCreatedIsAnErrorWithItsName() {
        assertThatExceptionOfType(QueueNotFoundException.class)
                .isThrownBy(() -> client.enqueue(JobSpec.of("t").queue("emial").build()))
                .withMessage("no queue called emial");
        assertThatExceptionOfType(QueueNotFoundException.class)
                .isThrownBy(() -> client.enqueue(JobSpec.of("t").queue("emial").maxAttempts(3).build()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not json", "{\"a\": }", "\"\\u0000\""})
    void aPayloadTheDatabaseCannotStoreAsJsonIsTheCallersMistake(String payload) {
        assertThatIllegalArgumentException().isThrownBy(() -> client.enqueue(spec().payload(payload).build()))
                .withMessage("payload is not JSON that PostgreSQL can store");
    }

    /** Whatever PostgreSQL refuses to store is wrong with the job and not with the database, so trying again is no use. */
    @Test
    void otherValuesTheDatabaseCannotStoreAreTheCallersMistakeToo() {
        for (JobSpec impossible : List.of(
                spec().payload("{\"n\": 1e999999}").build(),
                spec().delay(Duration.ofSeconds(Long.MAX_VALUE)).build(),
                spec().dedupeKey("a\0b").build())) {
            assertThatIllegalArgumentException().isThrownBy(() -> client.enqueue(impossible))
                    .withMessageStartingWith("PostgreSQL can't store this job: ").withMessageNotContaining("\n");
        }
    }

    /**
     * Another transaction has the key and doesn't commit. In its own transaction this client doesn't wait for that as long as it
     * takes. An HTTP request behind it would hang, and in the end all of them.
     */
    @Test
    void aProducerThatNeverCommitsDoesNotHoldUpEverybodyElse() throws SQLException {
        JobClient impatient = new JobClient(new QueueDatabase(database.dataSource(), new Statements(), Duration.ofSeconds(1)));
        try (Connection open = queue.connect()) {
            open.setAutoCommit(false);
            client.enqueue(open, spec().dedupeKey("held").build());

            assertRefused("57014", () -> impatient.enqueue(spec().dedupeKey("held").build()));

            open.rollback();
        }
        assertThat(impatient.enqueue(spec().dedupeKey("held").build()).deduplicated()).isFalse();
    }

    // ---- the enqueue key: did this request already create a job?

    @Test
    void aRetriedRequestGetsTheJobItAlreadyCreatedEvenAfterThatHasFinished() throws SQLException {
        JobSpec request = spec().payload("{\"a\": 1, \"b\": 2}").enqueueKey("request-1").build();
        Enqueued first = client.enqueue(request);
        assertThat(client.enqueue(request)).isEqualTo(new Enqueued(first.jobId(), true));

        queue.complete(queue.claimOne("w"));

        // the same JSON written another way is the same payload
        assertThat(client.enqueue(spec().payload("{\"b\":2,\"a\":1}").enqueueKey("request-1").build()))
                .isEqualTo(new Enqueued(first.jobId(), true));
        assertThat(queue.rows("SELECT 1 FROM jobs WHERE queue = ?", queue.name())).hasSize(1);
    }

    @Test
    void anEnqueueKeyUsedForAnotherJobIsRefusedAndTheCallersTransactionGoesOn() throws SQLException {
        long first = client.enqueue(spec().payload("{\"n\": 1}").enqueueKey("request-1").build()).jobId();

        try (Connection caller = queue.connect()) {
            caller.setAutoCommit(false);
            assertThatExceptionOfType(EnqueueKeyReusedException.class)
                    .isThrownBy(() -> client.enqueue(caller, spec().payload("{\"n\": 2}").enqueueKey("request-1").build()))
                    .returns(first, EnqueueKeyReusedException::existingJobId);
            assertThatExceptionOfType(EnqueueKeyReusedException.class).isThrownBy(() -> client.enqueue(caller,
                    JobSpec.of("other").queue(queue.name()).payload("{\"n\": 1}").enqueueKey("request-1").build()));

            long another = client.enqueue(caller, spec().build()).jobId();
            caller.commit();
            assertThat(queue.status(another)).isEqualTo("queued");
        }
    }

    // ---- the dedupe key: is this work already pending?

    @Test
    void aTriggerForWorkThatIsPendingGetsThePendingJobWhateverItsPayload() throws SQLException {
        Enqueued first = client.enqueue(spec().payload("{\"n\": 1}").dedupeKey("report-7").build());
        JobSpec again = spec().payload("{\"n\": 2}").dedupeKey("report-7").build();

        assertThat(client.enqueue(again)).isEqualTo(new Enqueued(first.jobId(), true));
        TestQueue.Claim running = queue.claimOne("w");
        assertThat(client.enqueue(again)).as("while it runs").isEqualTo(new Enqueued(first.jobId(), true));

        queue.complete(running);
        assertThat(client.enqueue(again)).as("once it's over")
                .satisfies(answer -> assertThat(answer.deduplicated()).isFalse())
                .satisfies(answer -> assertThat(answer.jobId()).isNotEqualTo(first.jobId()));
    }

    @Test
    void theEnqueueKeyIsLookedUpBeforeTheDedupeKey() throws SQLException {
        long mine = client.enqueue(spec().enqueueKey("e").build()).jobId();
        long pending = client.enqueue(spec().dedupeKey("d").build()).jobId();

        assertThat(client.enqueue(spec().enqueueKey("e").dedupeKey("d").build()).jobId()).isEqualTo(mine);
        assertThat(client.enqueue(spec().enqueueKey("new").dedupeKey("d").build()).jobId()).isEqualTo(pending);
    }

    /** The job in the way finishes after the insert met its key and before the look-up: there is room after all. */
    @Test
    void ifTheJobInTheWayEndsJustThenANewOneIsCreated() throws SQLException {
        long first = client.enqueue(spec().dedupeKey("report-7").build()).jobId();
        TestQueue.Claim running = queue.claimOne("w");

        try (Connection connection = queue.connect()) {
            Connection caller = Hooks.before("find_by_dedupe_key", connection, () -> queue.complete(running));
            Enqueued answer = client.enqueue(caller, spec().dedupeKey("report-7").build());

            assertThat(answer.deduplicated()).isFalse();
            assertThat(answer.jobId()).isNotEqualTo(first);
        }
    }

    @Test
    void itDoesNotTryForEver() throws SQLException {
        client.enqueue(spec().dedupeKey("report-7").build());
        AtomicInteger lookUps = new AtomicInteger();
        try (Connection connection = queue.connect()) {
            // Each time the key is freed before the look-up and taken again before the next insert.
            Connection freed = Hooks.before("find_by_dedupe_key", connection, () -> {
                lookUps.incrementAndGet();
                return queue.execute("UPDATE jobs SET status = 'cancelled', finished_at = now()"
                        + " WHERE queue = ? AND status = 'queued'", queue.name());
            });
            Connection takenAgain = Hooks.before("enqueue", freed, () -> lookUps.get() == 0 ? null
                    : client.enqueue(spec().dedupeKey("report-7").build()));

            assertThatIllegalStateException()
                    .isThrownBy(() -> client.enqueue(takenAgain, spec().dedupeKey("report-7").build()));
        }
        assertThat(lookUps).hasValue(5);
    }

    // ---- two producers at once

    @ParameterizedTest(name = "the first one commits: {0}")
    @ValueSource(booleans = {true, false})
    void aSecondProducerWithTheSameKeyWaitsToSeeWhatBecomesOfTheFirst(boolean firstCommits) throws Exception {
        JobSpec spec = spec().dedupeKey("report-7").build();
        try (Connection one = queue.connect(); Connection two = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            one.setAutoCommit(false);
            long first = client.enqueue(one, spec).jobId();
            Future<Enqueued> second = thread.submit(() -> client.enqueue(two, spec));
            queue.waitUntilBlocked(two);

            if (firstCommits) {
                one.commit();
                assertThat(second.get()).isEqualTo(new Enqueued(first, true));
            } else {
                one.rollback();
                assertThat(second.get().deduplicated()).isFalse();
                assertThat(second.get().jobId()).isNotEqualTo(first);
            }
        }
    }

    /** Waiting for each other's keys in opposite orders is a deadlock, as with any two locks. PostgreSQL ends one. */
    @Test
    void twoTransactionsThatTakeTwoKeysInOppositeOrdersDeadlockAndOneIsRolledBack() throws Exception {
        try (Connection one = queue.connect(); Connection two = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            one.setAutoCommit(false);
            two.setAutoCommit(false);
            client.enqueue(one, spec().enqueueKey("a").build());
            client.enqueue(two, spec().enqueueKey("b").build());
            Future<String> other = thread.submit(() -> outcome(two, "a"));
            queue.waitUntilBlocked(two);

            String mine = outcome(one, "b");

            assertThat(List.of(mine, other.get())).containsExactlyInAnyOrder("enqueued", "40P01");
        }
    }

    /** Enqueues and commits, or rolls back and returns the SQLSTATE. */
    private String outcome(Connection connection, String enqueueKey) throws SQLException {
        try {
            client.enqueue(connection, spec().enqueueKey(enqueueKey).build());
            connection.commit();
            return "enqueued";
        } catch (SQLException e) {
            connection.rollback();
            return e.getSQLState();
        }
    }

    @Test
    void inRepeatableReadAKeyTakenAfterTheTransactionBeganIsASerializationFailure() throws SQLException {
        try (Connection caller = queue.connect()) {
            caller.setAutoCommit(false);
            caller.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            TestQueue.execute(caller, "SELECT count(*) FROM jobs"); // takes the snapshot
            client.enqueue(spec().dedupeKey("report-7").build());

            assertRefused("40001", () -> client.enqueue(caller, spec().dedupeKey("report-7").build()));
        }
    }

    private JobSpec.Builder spec() {
        return JobSpec.of("report").queue(queue.name());
    }
}
