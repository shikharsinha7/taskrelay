package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.sql.DataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** Which jobs a worker takes when it has free slots: how many, of which kind, from which queue. */
class ClaimerTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @Test
    void aClaimedJobCarriesEverythingTheWorkerNeeds() throws SQLException {
        queue.setLeaseSeconds(45);
        long id = queue.enqueue(Map.of("type", "send_email", "payload", "{\"n\": 1}", "max_attempts", 3));

        ClaimedJob job = claimer().claim(1).getFirst();

        assertThat(job).isEqualTo(new ClaimedJob(id, queue.name(), "send_email", "{\"n\": 1}", 1, 3,
                queue.job(id).uuid("lease_token"), Duration.ofSeconds(45), job.sentAt(), job.waited()));
        assertThat(queue.job(id).text("worker_id")).isEqualTo("worker-1");
        assertThat(job).hasToString("job " + id + " (send_email, attempt 1 of 3)");
    }

    /** The database starts the lease when the claim arrives. Counting from before it was sent errs on the safe side. */
    @Test
    void theWorkerCountsTheLeaseFromBeforeItSentTheClaim() throws SQLException {
        queue.enqueue();
        queue.enqueue(Map.of("serialization_key", "a"));
        Map<String, Long> sent = new ConcurrentHashMap<>();
        DataSource slow = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = database.connect();
                for (String claim : List.of("claim_batch", "claim_keyed")) {
                    real = Hooks.before(claim, real, () -> {
                        sent.put(claim, System.nanoTime());
                        Thread.sleep(50);
                        return null;
                    });
                }
                return real;
            }
        };
        List<ClaimedJob> jobs = new Claimer(new QueueDatabase(slow), "worker-1", List.of(queue.name())).claim(5);

        assertThat(jobs).hasSize(2);
        assertThat(jobs.getFirst().sentAt() - sent.get("claim_batch")).isNotPositive();
        assertThat(jobs.getLast().sentAt() - sent.get("claim_keyed")).isNotPositive();
        assertThat(jobs.getLast().sentAt()).as("each claim has its own").isGreaterThan(jobs.getFirst().sentAt());
    }

    @Test
    void itFillsTheFreeSlotsFromBothKindsOfJobsAndNoMore() throws SQLException {
        plain(2);
        keyed("a", "b", "c");

        assertThat(claimer().claim(4)).hasSize(4);
        assertThat(claimer().claim(4)).hasSize(1);
        assertThat(claimer().claim(4)).isEmpty();
    }

    @Test
    void theFreeSlotsAreSharedByAllItsQueues() throws SQLException {
        plain(3);
        try (TestQueue other = TestQueue.create(database)) {
            for (int i = 0; i < 3; i++) {
                other.enqueue();
            }

            assertThat(claimer(new Statements(), queue.name(), other.name()).claim(4)).hasSize(4);
        }
    }

    /** There is no data source here at all: a busy worker must not take a connection from its handlers. */
    @Test
    void withoutAFreeSlotItDoesNotEvenAskForAConnection() throws SQLException {
        Claimer busy = new Claimer(null, "worker-1", List.of(queue.name()));

        assertThat(busy.claim(0)).isEmpty();
        assertThat(busy.claim(-1)).isEmpty();
    }

    @Test
    void itNeverTakesTwoJobsOfOneKey() throws SQLException {
        keyed("a", "a", "a", "b");

        assertThat(claimer().claim(10)).hasSize(2);
    }

    /** One slot at a time and plenty of both: neither kind may keep the other waiting for ever. */
    @Test
    void theTwoKindsTakeTurns() throws SQLException {
        plain(10);
        keyed("a", "b", "c", "d", "e");
        Claimer claimer = claimer();

        List<Boolean> hasKey = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            long id = claimer.claim(1).getFirst().id();
            hasKey.add(queue.job(id).get("serialization_key") != null);
        }

        assertThat(hasKey).containsExactly(false, true, false, true, false, true);
    }

    @Test
    void theQueuesTakeTurns() throws SQLException {
        plain(4);
        try (TestQueue other = TestQueue.create(database)) {
            for (int i = 0; i < 4; i++) {
                other.enqueue();
            }
            Claimer claimer = claimer(new Statements(), queue.name(), other.name());

            List<String> from = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                from.add(claimer.claim(1).getFirst().queue());
            }

            assertThat(from).containsExactly(queue.name(), other.name(), queue.name(), other.name());
            assertThat(claimer.claim(10)).as("one call can empty several queues").hasSize(4);
        }
    }

    /**
     * Both turns at once, one slot at a time. If the queue and the kind both changed on every call, they would fall into
     * step: one queue would only ever get its plain jobs done, the other only its keyed ones.
     */
    @Test
    void bothKindsOfEveryQueueGetTheirTurn() throws SQLException {
        try (TestQueue other = TestQueue.create(database)) {
            for (String key : List.of("a", "b", "c", "d")) {
                queue.enqueue();
                queue.enqueue(Map.of("serialization_key", key));
                other.enqueue();
                other.enqueue(Map.of("serialization_key", key));
            }
            Claimer claimer = claimer(new Statements(), queue.name(), other.name());

            List<String> turns = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                ClaimedJob job = claimer.claim(1).getFirst();
                boolean keyed = queue.job(job.id()).get("serialization_key") != null;
                turns.add(job.queue() + (keyed ? " keyed" : " plain"));
            }

            assertThat(turns).containsExactlyInAnyOrder(queue.name() + " plain", queue.name() + " keyed",
                    other.name() + " plain", other.name() + " keyed");
        }
    }

    /**
     * Another worker is claiming a job of key a, and hasn't committed. Ours picks a second job of a, waits, and is
     * refused by the unique index once the other commits. It tries again, sees that a is busy, and takes b.
     */
    @Test
    void afterLosingARaceForAKeyItLooksAgain() throws Exception {
        keyed("a", "a", "b");
        try (Connection other = queue.connect(); Connection ours = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            other.setAutoCommit(false);
            assertThat(queue.claimKeyed(other, "other")).isPresent();

            Claimer claimer = new Claimer(new QueueDatabase(database.dataSource(ours)), "worker-1", List.of(queue.name()));
            Future<List<ClaimedJob>> racing = thread.submit(() -> claimer.claim(5));
            queue.waitUntilBlocked(ours);
            other.commit();

            assertThat(racing.get()).singleElement()
                    .satisfies(job -> assertThat(queue.job(job.id()).text("serialization_key")).isEqualTo("b"));
        }
    }

    @Test
    void ifItLosesEveryRaceItGivesUpUntilNextTimeAndStillTakesPlainJobs() throws SQLException {
        plain(1);
        keyed("a");
        // always a unique violation: this queue exists already
        Statements alwaysLosing = BrokenSql.replacing("claim_keyed",
                "INSERT INTO queues (name, paused) VALUES (:queue, :worker_id IS NULL) RETURNING 1 AS id;");

        Claimer claimer = claimer(alwaysLosing, queue.name());

        assertThat(claimer.claim(5)).as("plain jobs first").hasSize(1);
        assertThat(claimer.claim(5)).as("keyed jobs first").isEmpty();
    }

    /** Those jobs are ours. Dropping them would leave them running, with nobody working on them, until they expire. */
    @Test
    void ifTheDatabaseFailsHalfwayTheJobsAlreadyClaimedAreNotLost() throws SQLException {
        plain(3);
        Statements failing = BrokenSql.replacing("claim_keyed",
                "SELECT 1 / 0 AS id FROM queues WHERE name = :queue AND :worker_id IS NOT NULL;");
        Claimer claimer = claimer(failing, queue.name());

        assertThat(claimer.claim(5)).as("plain first, then the failure").hasSize(3);
        assertThatExceptionOfType(SQLException.class).as("the failure first").isThrownBy(() -> claimer.claim(5));
    }

    /** One look for plain jobs, and one for each keyed job and for finding that there's no other. The time spent on the way to the database counts. */
    @Test
    void theTimeOfEveryLookIsTold() throws SQLException {
        plain(3);
        keyed("a", "b");
        DataSource slow = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = database.connect();
                for (String claim : List.of("claim_batch", "claim_keyed")) {
                    real = Hooks.before(claim, real, () -> {
                        Thread.sleep(20);
                        return null;
                    });
                }
                return real;
            }
        };
        List<Duration> times = new ArrayList<>();
        QueueEvents events = new QueueEvents() {
            @Override
            public void claimTook(Duration time) {
                times.add(time);
            }
        };

        assertThat(new Claimer(new QueueDatabase(slow), "worker-1", List.of(queue.name()), events).claim(10)).hasSize(5);

        assertThat(times).hasSize(4).allSatisfy(time -> assertThat(time).isBetween(Duration.ofMillis(20), Duration.ofSeconds(2)));
    }

    private Claimer claimer() {
        return claimer(new Statements(), queue.name());
    }

    private static Claimer claimer(Statements statements, String... queues) {
        return new Claimer(new QueueDatabase(database.dataSource(), statements, QueueDatabase.DEFAULT_LIMIT), "worker-1",
                List.of(queues));
    }

    private void plain(int jobs) throws SQLException {
        for (int i = 0; i < jobs; i++) {
            queue.enqueue();
        }
    }

    private void keyed(String... keys) throws SQLException {
        for (String key : keys) {
            queue.enqueue(Map.of("serialization_key", key));
        }
    }
}
