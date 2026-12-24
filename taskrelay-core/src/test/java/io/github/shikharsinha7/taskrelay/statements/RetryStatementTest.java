package io.github.shikharsinha7.taskrelay.statements;

import static io.github.shikharsinha7.taskrelay.support.SqlStates.UNIQUE_VIOLATION;
import static io.github.shikharsinha7.taskrelay.support.SqlStates.assertRefused;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What happens to a job that didn't succeed: fail, release and replay. */
class RetryStatementTest {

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
    void aFailedJobGoesBackToTheQueueForLater() throws SQLException {
        long id = queue.enqueue();

        assertThat(queue.fail(queue.claimOne("w"), "connection refused", false)).contains("queued");

        Row job = queue.job(id);
        assertThat(job.text("last_error")).isEqualTo("connection refused");
        assertThat(job.number("attempts")).isEqualTo(1);
        assertThat(job.get("lease_token")).isNull();
        // the first backoff: one to two seconds
        assertThat(Duration.between(job.time("updated_at"), job.time("run_at")))
                .isBetween(Duration.ofSeconds(1), Duration.ofSeconds(2));
        assertThat(queue.claim("w", 1)).as("not before its time").isEmpty();
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("failed");
        assertThat(queue.attempts(id).getFirst().text("error")).isEqualTo("connection refused");
    }

    @Test
    void theWaitGrowsWithTheAttempt() throws SQLException {
        long id = queue.enqueue();
        for (int attempt = 1; attempt <= 4; attempt++) {
            queue.makeReady(id);
            queue.fail(queue.claimOne("w"), "again", false);
        }

        Row job = queue.job(id);
        assertThat(Duration.between(job.time("updated_at"), job.time("run_at")))
                .isBetween(Duration.ofSeconds(8), Duration.ofSeconds(16));
    }

    @Test
    void theLastAttemptEndsDead() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 2));
        assertThat(queue.fail(queue.claimOne("w"), "first", false)).contains("queued");
        queue.makeReady(id);
        assertThat(queue.fail(queue.claimOne("w"), "second", false)).contains("dead");

        Row job = queue.job(id);
        assertThat(job.text("last_error")).isEqualTo("second");
        assertThat(job.time("finished_at")).isNotNull();
    }

    @Test
    void aFailureThatCannotBeFixedByRetryingGoesDeadAtOnce() throws SQLException {
        long id = queue.enqueue();

        assertThat(queue.fail(queue.claimOne("w"), "malformed address", true)).contains("dead");

        assertThat(queue.job(id).number("attempts")).isEqualTo(1);
    }

    @Test
    void errorsAreCutToFiveHundredCharacters() throws SQLException {
        long id = queue.enqueue();

        queue.fail(queue.claimOne("w"), "x".repeat(501), false);

        assertThat(queue.job(id).text("last_error")).isEqualTo("x".repeat(500));
        assertThat(queue.attempts(id).getFirst().text("error")).isEqualTo("x".repeat(500));
    }

    @Test
    void aReleasedJobGetsItsAttemptBack() throws SQLException {
        long id = queue.enqueue();

        assertThat(release(queue.claimOne("w"), 0)).containsExactly(id);

        assertThat(queue.status(id)).isEqualTo("queued");
        assertThat(queue.job(id).number("attempts")).isZero();
        assertThat(queue.attempts(id)).isEmpty();
        assertThat(queue.claimOne("w").attempt()).as("the next claim is the first attempt again").isEqualTo(1);
    }

    @Test
    void aReleaseRemovesOnlyTheAttemptItGivesBack() throws SQLException {
        long id = queue.enqueue();
        queue.fail(queue.claimOne("w1"), "refused", false);
        queue.makeReady(id);

        release(queue.claimOne("w2"), 0);

        assertThat(queue.job(id).number("attempts")).isEqualTo(1);
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome")).containsExactly("failed");
    }

    /** Otherwise every deploy would send the long jobs, which are the ones it interrupts, to the end of the line. */
    @Test
    void aJobReleasedAtOnceKeepsItsPlaceInTheQueue() throws SQLException {
        long first = queue.enqueue();
        long second = queue.enqueue();

        release(queue.claimOne("w"), 0);

        assertThat(queue.claim("w", 2)).extracting(Claim::id).containsExactly(first, second);
    }

    @Test
    void aReleaseWithADelayKeepsTheSameWorkerFromClaimingItAtOnce() throws SQLException {
        long id = queue.enqueue();

        release(queue.claimOne("w"), 30);

        assertThat(queue.claim("w", 1)).isEmpty();
        Row job = queue.job(id);
        assertThat(Duration.between(job.time("updated_at"), job.time("run_at"))).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void replayingADeadJobGivesItANewBudgetAndKeepsItsHistory() throws SQLException {
        queue.execute("UPDATE queues SET max_attempts = 3 WHERE name = ?", queue.name());
        long id = queue.enqueue();
        for (int attempt = 1; attempt <= 3; attempt++) {
            queue.makeReady(id);
            queue.fail(queue.claimOne("w"), "down", false);
        }
        assertThat(queue.status(id)).isEqualTo("dead");

        assertThat(replay(id)).containsExactly(id);

        Row job = queue.job(id);
        assertThat(job.text("status")).isEqualTo("queued");
        assertThat(job.number("attempts")).isEqualTo(3);
        assertThat(job.number("max_attempts")).isEqualTo(6);
        assertThat(job.get("last_error")).isNull();
        assertThat(job.get("finished_at")).isNull();
        assertThat(queue.claimOne("w").attempt()).as("numbers go on, so none is used twice").isEqualTo(4);
        assertThat(queue.attempts(id)).hasSize(4);
    }

    /** One attempt can be a deliberate choice, say for a payment. Then a replay by hand must not turn into twenty by itself. */
    @Test
    void aReplayGrantsAsManyAttemptsAsTheJobWasEnqueuedWith() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 1)); // the queue's own setting is 20
        assertThat(queue.fail(queue.claimOne("w"), "down", false)).contains("dead");

        for (int replays = 1; replays <= 3; replays++) {
            replay(id);

            assertThat(queue.job(id).number("max_attempts")).isEqualTo(replays + 1);
            assertThat(queue.fail(queue.claimOne("w"), "still down", false)).as("after one more attempt").contains("dead");
        }
        assertThat(queue.attempts(id)).hasSize(4);
    }

    /** Counted from its first attempt ever, a job that is replayed after twenty would wait more than half an hour. */
    @Test
    void afterAReplayTheWaitsStartFromTheBeginning() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 5));
        for (int attempt = 1; attempt <= 5; attempt++) {
            queue.makeReady(id);
            queue.fail(queue.claimOne("w"), "down", false);
        }
        replay(id);

        queue.fail(queue.claimOne("w"), "one more hiccup", false);
        assertThat(waitOf(id)).as("the first failure").isBetween(Duration.ofSeconds(1), Duration.ofSeconds(2));

        queue.makeReady(id);
        queue.claimOne("w");
        queue.expireLease(id);
        queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"));
        assertThat(waitOf(id)).as("the second, a crash").isBetween(Duration.ofSeconds(2), Duration.ofSeconds(4));
    }

    @Test
    void onlyADeadJobCanBeReplayed() throws SQLException {
        long id = queue.enqueue();
        assertThat(replay(id)).as("queued").isEmpty();
        Claim claim = queue.claimOne("w");
        assertThat(replay(id)).as("running").isEmpty();
        queue.complete(claim);
        assertThat(replay(id)).as("succeeded").isEmpty();
    }

    /** The key was freed when the job died, and a newer job has taken it since. Whoever replays has to expect this. */
    @Test
    void aDeadJobWhoseDedupeKeyHasBeenTakenCannotBeReplayed() throws SQLException {
        long dead = queue.enqueue(Map.of("dedupe_key", "report-7"));
        queue.fail(queue.claimOne("w"), "x", true);
        queue.enqueue(Map.of("dedupe_key", "report-7"));

        assertRefused(UNIQUE_VIOLATION, () -> replay(dead)).contains("jobs_dedupe_uq");
        assertThat(queue.status(dead)).isEqualTo("dead");
    }

    /** For the answer to somebody whose replay was refused. */
    @Test
    void whatStandsInTheWayOfAReplayCanBeLookedUp() throws SQLException {
        long dead = queue.enqueue(Map.of("dedupe_key", "report-7"));
        queue.fail(queue.claimOne("w"), "x", true);
        assertThat(lookUp("find_status", dead)).containsExactly("dead");
        assertThat(lookUp("find_status", -1)).isEmpty();
        assertThat(lookUp("find_dedupe_key_holder", dead)).as("the key is free").isEmpty();

        long newer = queue.enqueue(Map.of("dedupe_key", "report-7"));
        assertThat(lookUp("find_dedupe_key_holder", dead)).as("waiting").containsExactly("" + newer);
        Claim claim = queue.claimOne("w");
        assertThat(lookUp("find_dedupe_key_holder", dead)).as("running").containsExactly("" + newer);
        queue.complete(claim);
        assertThat(lookUp("find_dedupe_key_holder", dead)).as("over").isEmpty();

        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue(Map.of("dedupe_key", "report-7"));
            assertThat(lookUp("find_dedupe_key_holder", dead)).as("the same key in another queue").isEmpty();
        }
    }

    private List<String> lookUp(String statement, long id) throws SQLException {
        return queue.sql(statement).set("id", id).list(row -> row.getString(1));
    }

    private Duration waitOf(long id) throws SQLException {
        Row job = queue.job(id);
        return Duration.between(job.time("updated_at"), job.time("run_at"));
    }

    private List<Long> release(Claim claim, int delaySeconds) throws SQLException {
        return queue.fenced("release_lease", claim).set("delay_seconds", delaySeconds)
                .list(row -> row.getLong("job_id"));
    }

    private List<Long> replay(long id) throws SQLException {
        return queue.sql("replay_dead").set("id", id).set("delay_seconds", 0).list(row -> row.getLong("id"));
    }
}
