package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** claim_batch: which jobs it takes, in what order, and what it writes. */
class ClaimStatementTest {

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
    void jobsComeByPriorityThenTimeThenId() throws SQLException {
        Instant past = Instant.now().minusSeconds(60);
        long late = queue.enqueue(Map.of("run_at", past.plusSeconds(30)));
        long early = queue.enqueue(Map.of("run_at", past));
        long earlyToo = queue.enqueue(Map.of("run_at", past));
        long urgent = queue.enqueue(Map.of("priority", 5));
        long unimportant = queue.enqueue(Map.of("priority", -1, "run_at", past.minusSeconds(60)));

        assertThat(queue.claim("w", 2)).extracting(Claim::id).containsExactly(urgent, early);
        assertThat(queue.claim("w", 10)).extracting(Claim::id).containsExactly(earlyToo, late, unimportant);
    }

    @Test
    void itTakesNoMoreThanAskedFor() throws SQLException {
        for (int i = 0; i < 5; i++) {
            queue.enqueue();
        }

        assertThat(queue.claim("w", 3)).hasSize(3);
        assertThat(queue.claim("w", 3)).hasSize(2);
        assertThat(queue.claim("w", 3)).isEmpty();
    }

    /** The claim looks at one priority after the other. The batch is for all of them together, and an empty one is no end. */
    @Test
    void whatOnePriorityCannotFillComesFromTheNext() throws SQLException {
        long low = queue.enqueue(Map.of("priority", -3));
        long[] middle = {queue.enqueue(), queue.enqueue(), queue.enqueue()};
        queue.enqueue(Map.of("priority", 4, "run_at", Instant.now().plusSeconds(3600)));
        long[] high = {queue.enqueue(Map.of("priority", 7)), queue.enqueue(Map.of("priority", 7))};
        queue.enqueue(Map.of("priority", 7, "run_at", Instant.now().plusSeconds(3600)));

        assertThat(queue.claim("w", 4)).extracting(Claim::id).containsExactly(high[0], high[1], middle[0], middle[1]);
        assertThat(queue.claim("w", 4)).extracting(Claim::id).containsExactly(middle[2], low);
    }

    /** JobSpec allows -10 to 10, but the column can hold more. A job that somebody puts in with SQL must not be overlooked. */
    @Test
    void everyPriorityThatTheColumnCanHoldIsFound() throws SQLException {
        List<Long> jobs = new ArrayList<>();
        for (int priority : List.of(32767, 11, 0, -11, -32768)) {
            jobs.add(queue.enqueue(Map.of("priority", priority)));
        }

        assertThat(queue.claim("w", 10)).extracting(Claim::id).containsExactlyElementsOf(jobs);
    }

    /** Whatever a claim has locked is invisible to the others until it commits, so it must not lock more than it takes. */
    @Test
    void aClaimLocksOnlyTheJobsItTakes() throws SQLException {
        for (int priority : List.of(5, 5, 0, 0, 0)) {
            queue.enqueue(Map.of("priority", priority));
        }
        try (Connection slow = queue.connect()) {
            slow.setAutoCommit(false);
            assertThat(queue.claim(slow, "slow", 3)).hasSize(3);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(queue.claim("quick", 10)).hasSize(2);
            slow.commit();
        }
    }

    @Test
    void delayedJobsWaitForTheirTime() throws SQLException {
        long delayed = queue.enqueue(Map.of("run_at", Instant.now().plusSeconds(3600)));
        assertThat(queue.claim("w", 10)).isEmpty();

        queue.makeReady(delayed);
        assertThat(queue.claim("w", 10)).extracting(Claim::id).containsExactly(delayed);
    }

    @Test
    void aPausedQueueGivesNothing() throws SQLException {
        queue.enqueue();
        queue.execute("UPDATE queues SET paused = TRUE WHERE name = ?", queue.name());
        assertThat(queue.claim("w", 10)).isEmpty();

        queue.execute("UPDATE queues SET paused = FALSE WHERE name = ?", queue.name());
        assertThat(queue.claim("w", 10)).hasSize(1);
    }

    @Test
    void otherQueuesAndJobsWithASerializationKeyAreLeftAlone() throws SQLException {
        queue.enqueue(Map.of("serialization_key", "account-1"));
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue();

            assertThat(queue.claim("w", 10)).isEmpty();
        }
    }

    @Test
    void theClaimCountsTheAttemptAndGivesTheJobALeaseByTheDatabasesClock() throws SQLException {
        long id = queue.enqueue(Map.of("payload", "{\"n\": 1}"));

        queue.setLeaseSeconds(45);

        Claim claim = queue.claimOne("worker-1");

        Row job = queue.job(id);
        assertThat(claim).isEqualTo(new Claim(id, "test", "{\"n\": 1}", 1, 20, job.uuid("lease_token")));
        assertThat(job.text("status")).isEqualTo("running");
        assertThat(job.number("attempts")).isEqualTo(1);
        assertThat(job.text("worker_id")).isEqualTo("worker-1");
        assertThat(Duration.between(job.time("started_at"), job.time("lease_until"))).isEqualTo(Duration.ofSeconds(45));

        List<Row> attempts = queue.attempts(id);
        assertThat(attempts).hasSize(1);
        assertThat(attempts.getFirst().number("attempt_no")).isEqualTo(1);
        assertThat(attempts.getFirst().text("worker_id")).isEqualTo("worker-1");
        assertThat(attempts.getFirst().uuid("lease_token")).isEqualTo(claim.token());
        assertThat(attempts.getFirst().get("outcome")).as("still open").isNull();
    }

    @Test
    void theQueueSetsTheLeaseOfEachNewClaimAndTheClaimSaysHowLongItIs() throws SQLException {
        long first = queue.enqueue();
        queue.enqueue();
        assertThat(leaseSecondsOfNextClaim()).isEqualTo(30);
        Instant until = queue.job(first).time("lease_until");

        queue.setLeaseSeconds(90);

        assertThat(leaseSecondsOfNextClaim()).isEqualTo(90);
        assertThat(queue.job(first).time("lease_until")).as("a lease already given").isEqualTo(until);
    }

    private long leaseSecondsOfNextClaim() throws SQLException {
        return queue.sql("claim_batch").set("queue", queue.name()).set("batch", 1).set("worker_id", "w")
                .first(row -> row.getLong("lease_seconds")).orElseThrow();
    }

    @Test
    void everyClaimHasItsOwnTokenAndStartedAtStaysAtTheFirst() throws SQLException {
        long id = queue.enqueue();
        Claim first = queue.claimOne("w1");
        Instant started = queue.job(id).time("started_at");
        queue.fail(first, "try again", false);
        queue.makeReady(id);

        Claim second = queue.claimOne("w2");

        assertThat(second.attempt()).isEqualTo(2);
        assertThat(second.token()).isNotEqualTo(first.token());
        assertThat(queue.job(id).time("started_at")).isEqualTo(started);
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.number("attempt_no")).containsExactly(1L, 2L);
    }

    /**
     * SKIP LOCKED, without depending on timing. One session holds the first job's row lock. The other must take the
     * second job at once; with a plain FOR UPDATE it would wait, and lock_timeout would end that with an error.
     */
    @Test
    void aJobAnotherWorkerIsClaimingIsSkippedNotWaitedFor() throws SQLException {
        long first = queue.enqueue();
        long second = queue.enqueue();
        try (Connection slow = queue.connect()) {
            slow.setAutoCommit(false);
            assertThat(queue.claim(slow, "slow", 1)).extracting(Claim::id).containsExactly(first);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(queue.claim("quick", 10)).extracting(Claim::id).containsExactly(second);

            slow.commit();
        }
        assertThat(queue.job(first).text("worker_id")).isEqualTo("slow");
    }
}
