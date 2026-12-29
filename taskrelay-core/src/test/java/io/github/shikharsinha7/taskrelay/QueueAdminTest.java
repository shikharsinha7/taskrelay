package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;

/** Creating queues and changing their settings. What a pause does to workers is in PausedQueueTest. */
@Timeout(60)
class QueueAdminTest {

    private static final QueueSettings NOTHING = new QueueSettings(null, null, null);
    private static final QueueSettings PAUSED = new QueueSettings(null, null, true);

    private static TestDatabase database;
    private static QueueAdmin queues;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        queues = new QueueAdmin(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @Test
    void aNewQueueGetsTheDefaultsForWhatIsLeftOut() throws SQLException {
        String plain = newName();
        String special = newName();

        assertThat(queues.put(plain, NOTHING)).as("it's new").isTrue();
        assertThat(queues.put(special, new QueueSettings(3, Duration.ofMinutes(5), true))).isTrue();

        assertThat(queues.find(plain)).get().satisfies(found -> assertThat(settingsOf(found)).isEqualTo("20 PT30S running"));
        assertThat(queues.find(special)).get().satisfies(found -> assertThat(settingsOf(found)).isEqualTo("3 PT5M paused"));
    }

    /** Above all, somebody who changes the lease in the middle of an outage must not wake the queue. */
    @Test
    void whatAChangeLeavesOutStaysAsItIs() throws SQLException {
        queues.put(queue.name(), new QueueSettings(7, Duration.ofSeconds(90), true));

        assertThat(queues.put(queue.name(), new QueueSettings(null, Duration.ofSeconds(10), null))).as("it's new").isFalse();
        assertThat(settings()).isEqualTo("7 PT10S paused");
        queues.put(queue.name(), new QueueSettings(8, null, null));
        assertThat(settings()).isEqualTo("8 PT10S paused");
        queues.put(queue.name(), NOTHING);
        assertThat(settings()).isEqualTo("8 PT10S paused");
        queues.put(queue.name(), new QueueSettings(null, null, false));
        assertThat(settings()).isEqualTo("8 PT10S running");
    }

    @Test
    void pausingAndResumingChangeNothingElseAndCanBeRepeated() throws SQLException {
        queues.put(queue.name(), new QueueSettings(7, Duration.ofSeconds(90), null));

        for (int i = 0; i < 2; i++) {
            queues.pause(queue.name());
            assertThat(settings()).isEqualTo("7 PT1M30S paused");
        }
        for (int i = 0; i < 2; i++) {
            queues.resume(queue.name());
            assertThat(settings()).isEqualTo("7 PT1M30S running");
        }
    }

    /** One operator pauses the queue, and before that commits another one sets the lease. The second waits for the first. */
    @Test
    void twoChangesAtTheSameMomentBothCount() throws Exception {
        try (Connection first = queue.connect(); Connection second = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            first.setAutoCommit(false);
            TestQueue.execute(first, "UPDATE queues SET paused = TRUE WHERE name = ?", queue.name());

            Future<Boolean> changing = thread.submit(() -> new QueueAdmin(database.dataSource(second))
                    .put(queue.name(), new QueueSettings(null, Duration.ofSeconds(10), null)));
            queue.waitUntilBlocked(second);
            first.commit();

            changing.get();
        }
        assertThat(settings()).isEqualTo("20 PT10S paused");
    }

    @Test
    void sixteenThatCreateOneQueueAtTheSameMomentCreateItOnce() throws Exception {
        try (ExecutorService threads = Executors.newFixedThreadPool(16)) {
            for (int round = 0; round < 20; round++) {
                String name = newName();
                CyclicBarrier together = new CyclicBarrier(16);
                List<Future<Boolean>> puts = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    puts.add(threads.submit(() -> {
                        together.await();
                        return queues.put(name, new QueueSettings(5, null, null));
                    }));
                }
                int created = 0;
                for (Future<Boolean> put : puts) {
                    created += put.get() ? 1 : 0;
                }
                assertThat(created).as("how many were told that the queue is new").isEqualTo(1);
                assertThat(queues.find(name)).get().returns(5, JobQueue::maxAttempts);
            }
        }
    }

    /** Between the two statements that create it, the queue has the default settings. A worker must not see it like that. */
    @Test
    void aQueueThatIsCreatedPausedIsNeverSeenAwake() throws SQLException {
        String name = newName();
        List<Optional<JobQueue>> seen = new ArrayList<>();
        QueueAdmin watched = new QueueAdmin(Hooks.before("change_queue", database, () -> seen.add(queues.find(name))));

        watched.put(name, PAUSED);

        assertThat(seen).as("before each change of the settings").hasSize(2).allMatch(Optional::isEmpty);
        assertThat(queues.find(name)).get().returns(true, JobQueue::paused);
    }

    /** A pause is for emergencies. It can't wait until every producer has committed. */
    @Test
    void aProducerWithAnOpenTransactionDoesNotHoldUpAPause() throws SQLException {
        try (Connection producer = queue.connect()) {
            producer.setAutoCommit(false);
            queue.tryEnqueue(producer, Map.of()).orElseThrow();

            queues.pause(queue.name());

            assertThat(settings()).isEqualTo("20 PT30S paused");
            producer.commit();
        }
        assertThat(queues.find(queue.name())).get().as("the job is there and waits").returns(1L, JobQueue::queued);
    }

    @Test
    void aQueueIsShownWithTheNumberOfItsJobsThatAreNotOver() throws SQLException {
        queue.enqueue(Map.of("delay_seconds", 3600)); // delayed
        queue.enqueue(Map.of("serialization_key", "a")); // ready
        for (int i = 0; i < 5; i++) {
            queue.enqueue();
        }
        List<Claim> claims = queue.claim("w", 5);
        queue.fail(claims.get(0), "try again", false); // between two attempts
        queue.fail(claims.get(1), "never again", true); // dead
        queue.complete(claims.get(2)); // over, so not counted

        assertThat(queues.find(queue.name())).get().returns(3L, JobQueue::queued).returns(2L, JobQueue::running)
                .returns(1L, JobQueue::dead).returns(queue.name(), JobQueue::name)
                .returns(queue.row("SELECT created_at FROM queues WHERE name = ?", queue.name()).time("created_at"), JobQueue::createdAt);
    }

    @Test
    void allQueuesAreListedByNameEachWithItsOwnJobs() throws SQLException {
        String empty = newName();
        queues.put(empty, NOTHING);
        queue.enqueue();
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue();
            other.enqueue();

            List<JobQueue> all = queues.list();

            assertThat(all).extracting(JobQueue::name).doesNotHaveDuplicates().contains(empty, queue.name(), other.name())
                    .isEqualTo(queue.rows("SELECT name FROM queues ORDER BY name").stream().map(row -> row.text("name")).toList());
            assertThat(all).filteredOn(found -> List.of(empty, queue.name(), other.name()).contains(found.name()))
                    .extracting(found -> found.name() + " " + found.queued())
                    .containsExactlyInAnyOrder(empty + " 0", queue.name() + " 1", other.name() + " 2");
        }
    }

    /** Otherwise PostgreSQL compiles the plan to machine code at every call. See the statement "without_jit". */
    @Test
    void theQueuesAreCountedWithoutCompiling() throws SQLException {
        List<String> jit = new ArrayList<>();
        QueueAdmin watched = new QueueAdmin(new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = database.connect();
                return Hooks.before("list_queues", real, () -> {
                    try (Statement statement = real.createStatement(); ResultSet row = statement.executeQuery("SHOW jit")) {
                        row.next();
                        return jit.add(row.getString(1));
                    }
                });
            }
        });

        assertThat(watched.list()).extracting(JobQueue::name).contains(queue.name());
        assertThat(watched.find(queue.name())).isPresent();

        assertThat(jit).containsExactly("off", "off");
    }

    /** The queue's number is copied into a job when it's enqueued, so a change is for the jobs that come after it. */
    @Test
    void aNewNumberOfAttemptsIsForJobsThatAreEnqueuedLater() throws SQLException {
        long before = queue.enqueue();

        queues.put(queue.name(), new QueueSettings(2, null, null));

        long after = queue.enqueue();
        long withItsOwn = queue.enqueue(Map.of("max_attempts", 9));
        assertThat(List.of(maxAttempts(before), maxAttempts(after), maxAttempts(withItsOwn))).containsExactly(20L, 2L, 9L);

        queue.claimOne("w");
        assertThat(maxAttempts(before)).as("not when it's claimed either").isEqualTo(20);
    }

    @Test
    void aQueueThatIsNotThereIsNotCreatedByAccident() throws SQLException {
        String typo = newName();

        assertThat(queues.find(typo)).isEmpty();
        assertThatExceptionOfType(QueueNotFoundException.class).isThrownBy(() -> queues.pause(typo)).withMessageContaining(typo);
        assertThatExceptionOfType(QueueNotFoundException.class).isThrownBy(() -> queues.resume(typo));
        assertThat(queues.find(typo)).isEmpty();
    }

    @Test
    void settingsOutsideTheLimitsAreRefused() {
        for (int attempts : List.of(0, -1, 101)) {
            assertThatIllegalArgumentException().isThrownBy(() -> new QueueSettings(attempts, null, null))
                    .withMessage("max attempts must be from 1 to 100, not " + attempts);
        }
        for (Duration lease : List.of(Duration.ZERO, Duration.ofSeconds(-1), Duration.ofMillis(999), Duration.ofSeconds(3601))) {
            assertThatIllegalArgumentException().isThrownBy(() -> new QueueSettings(null, lease, null))
                    .withMessage("the lease must be from 1 to 3600 seconds");
        }
        assertThatIllegalArgumentException().isThrownBy(() -> new QueueSettings(null, Duration.ofMillis(1500), null))
                .withMessage("the lease must be a whole number of seconds");
    }

    /** The limits here are those of the table. If the two ever differ, one of these is an error of the database. */
    @Test
    void theLargestAndTheSmallestSettingsAreAccepted() throws SQLException {
        queues.put(queue.name(), new QueueSettings(1, Duration.ofSeconds(1), null));
        assertThat(settings()).isEqualTo("1 PT1S running");
        queues.put(queue.name(), new QueueSettings(100, Duration.ofHours(1), null));
        assertThat(settings()).isEqualTo("100 PT1H running");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "a b", " a", "a/b", "a,b", ".", "..", "-a", "é", "a\n", "a%20b"})
    void aNewQueueCannotHaveANameThatDoesNotFitIntoAUrlOrAList(String name) {
        assertThatIllegalArgumentException().isThrownBy(() -> queues.put(name, NOTHING)).withMessageContaining("the name of a queue");
    }

    @Test
    void aNameCanBeAsLongAsAnyOther() throws SQLException {
        String longest = newName() + "x".repeat(200);

        assertThat(queues.put(longest.substring(0, 200), NOTHING)).isTrue();
        assertThatIllegalArgumentException().isThrownBy(() -> queues.put(longest.substring(0, 201), NOTHING));
    }

    /** One that was created with SQL can have any name, and it can be looked at, changed and paused like the others. */
    @Test
    void anOldQueueKeepsItsName() throws SQLException {
        String odd = "Übergabe, neu " + UUID.randomUUID();
        queue.execute("INSERT INTO queues (name) VALUES (?)", odd);

        assertThat(queues.put(odd, new QueueSettings(4, null, null))).isFalse();
        queues.pause(odd);

        assertThat(queues.find(odd)).get().satisfies(found -> assertThat(settingsOf(found)).isEqualTo("4 PT30S paused"));
    }

    // ---- helpers

    private static String newName() {
        return "queue-" + UUID.randomUUID();
    }

    private String settings() throws SQLException {
        return settingsOf(queues.find(queue.name()).orElseThrow());
    }

    private static String settingsOf(JobQueue found) {
        return found.maxAttempts() + " " + found.lease() + (found.paused() ? " paused" : " running");
    }

    private long maxAttempts(long job) throws SQLException {
        return queue.job(job).number("max_attempts");
    }
}
