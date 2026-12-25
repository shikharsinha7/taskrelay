package io.github.shikharsinha7.taskrelay.statements;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.UNIQUE_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** claim_keyed: one job at a time, never two of one serialization key. */
class KeyedClaimStatementTest {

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
    void eachClaimTakesAKeyThatHasNothingRunning() throws SQLException {
        long a1 = enqueue("a");
        long a2 = enqueue("a");
        long b1 = enqueue("b");

        Claim first = queue.claimKeyed("w1").orElseThrow();
        assertThat(first.id()).isEqualTo(a1);
        assertThat(queue.claimKeyed("w2")).map(Claim::id).as("a is busy").contains(b1);
        assertThat(queue.claimKeyed("w3")).as("both are busy").isEmpty();

        queue.complete(first);
        assertThat(queue.claimKeyed("w3")).map(Claim::id).as("a is free again").contains(a2);
    }

    @Test
    void itDoesTheSameBookkeepingAsAPlainClaim() throws SQLException {
        long id = enqueue("a");

        Claim claim = queue.claimKeyed("w1").orElseThrow();

        assertThat(claim).isEqualTo(new Claim(id, "test", "{}", 1, 20, queue.job(id).uuid("lease_token")));
        assertThat(queue.status(id)).isEqualTo("running");
        assertThat(queue.attempts(id)).hasSize(1).first()
                .returns(claim.token(), attempt -> attempt.uuid("lease_token"));
    }

    @Test
    void priorityDelayAndPauseCountHereTooAndJobsWithoutAKeyDoNot() throws SQLException {
        queue.enqueue();
        queue.enqueue(Map.of("serialization_key", "a", "priority", 9, "run_at", Instant.now().plusSeconds(3600)));
        long ready = enqueue("b");
        long urgent = queue.enqueue(Map.of("serialization_key", "c", "priority", 5));

        queue.execute("UPDATE queues SET paused = TRUE WHERE name = ?", queue.name());
        assertThat(queue.claimKeyed("w")).as("paused").isEmpty();

        queue.execute("UPDATE queues SET paused = FALSE WHERE name = ?", queue.name());
        assertThat(queue.claimKeyed("w")).map(Claim::id).contains(urgent);
        assertThat(queue.claimKeyed("w")).map(Claim::id).contains(ready);
        assertThat(queue.claimKeyed("w")).as("a delayed one and one without a key are left").isEmpty();
    }

    @Test
    void ifNoKeyOfAPriorityIsFreeTheNextPriorityHasItsTurn() throws SQLException {
        long running = queue.enqueue(Map.of("serialization_key", "a", "priority", 32767));
        assertThat(queue.claimKeyed("w1")).map(Claim::id).contains(running);
        queue.enqueue(Map.of("serialization_key", "a", "priority", 9));
        queue.enqueue(Map.of("serialization_key", "b", "priority", 8, "run_at", Instant.now().plusSeconds(3600)));
        long free = queue.enqueue(Map.of("serialization_key", "b", "priority", -32768));

        assertThat(queue.claimKeyed("w2")).map(Claim::id).as("a is busy, and the more urgent job of b isn't ready").contains(free);
        assertThat(queue.claimKeyed("w3")).isEmpty();
    }

    /** The bookkeeping of ClaimStatementTest once more. The two claims share it by copying, so each has to be watched. */
    @Test
    void everyClaimHasItsOwnTokenAndTheQueuesLeaseAndStartedAtStaysAtTheFirst() throws SQLException {
        queue.setLeaseSeconds(45);
        long id = enqueue("a");
        Claim first = queue.claimKeyed("w1").orElseThrow();
        Row claimed = queue.job(id);
        assertThat(Duration.between(claimed.time("started_at"), claimed.time("lease_until"))).isEqualTo(Duration.ofSeconds(45));
        queue.fail(first, "try again", false);
        queue.makeReady(id);
        queue.setLeaseSeconds(90);

        Row second = queue.sql("claim_keyed").set("queue", queue.name()).set("worker_id", "w2").first(Row::of).orElseThrow();

        assertThat(second.number("attempts")).isEqualTo(2);
        assertThat(second.number("lease_seconds")).isEqualTo(90);
        assertThat(second.uuid("lease_token")).isNotEqualTo(first.token()).isEqualTo(queue.job(id).uuid("lease_token"));
        assertThat(queue.job(id).time("started_at")).isEqualTo(claimed.time("started_at"));
    }

    /** What it has looked at on the way and not taken must be there for the others. */
    @Test
    void itLocksOnlyTheJobItTakes() throws SQLException {
        long urgent = queue.enqueue(Map.of("serialization_key", "a", "priority", 5));
        long other = enqueue("b");
        try (Connection slow = queue.connect()) {
            slow.setAutoCommit(false);
            assertThat(queue.claimKeyed(slow, "slow")).map(Claim::id).contains(urgent);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(queue.claimKeyed("quick")).map(Claim::id).contains(other);
            slow.commit();
        }
    }

    /** SKIP LOCKED, as in ClaimStatementTest: with a plain FOR UPDATE the second claim would wait for the first. */
    @Test
    void aJobAnotherWorkerIsClaimingIsSkippedNotWaitedFor() throws SQLException {
        enqueue("a");
        long b = enqueue("b");
        try (Connection slow = queue.connect()) {
            slow.setAutoCommit(false);
            assertThat(queue.claimKeyed(slow, "slow")).isPresent();

            queue.execute("SET lock_timeout = '1s'");
            assertThat(queue.claimKeyed("quick")).map(Claim::id).contains(b);
            slow.commit();
        }
    }

    /**
     * The race the look at running jobs can't see: two workers pick two jobs of one key at the same moment, and neither
     * sees the other's uncommitted claim. The unique index makes the second wait for the first, then refuses it.
     */
    @Test
    void whenTwoWorkersRaceForOneKeyTheIndexRefusesTheSecond() throws Exception {
        enqueue("a");
        long second = enqueue("a");
        try (Connection one = queue.connect(); Connection two = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            one.setAutoCommit(false);
            assertThat(queue.claimKeyed(one, "w1")).isPresent();

            Future<Optional<Claim>> racing = thread.submit(() -> queue.claimKeyed(two, "w2"));
            queue.waitUntilBlocked(two);
            one.commit();

            assertRefused(UNIQUE_VIOLATION, () -> {
                try {
                    racing.get();
                } catch (ExecutionException e) {
                    throw e.getCause();
                }
            }).contains("jobs_one_running_per_key_uq");
        }
        assertThat(queue.status(second)).as("the loser's claim left nothing behind").isEqualTo("queued");
        assertThat(queue.attempts(second)).isEmpty();
    }

    private long enqueue(String key) throws SQLException {
        return queue.enqueue(Map.of("serialization_key", key));
    }
}
