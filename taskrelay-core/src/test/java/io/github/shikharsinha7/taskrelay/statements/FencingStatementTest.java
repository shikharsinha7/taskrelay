package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Every write after a claim needs the claim's token (T-INV-3): heartbeat, complete, fail, release, and the zombie. */
class FencingStatementTest {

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
    void aHeartbeatExtendsTheLeaseFromNow() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        Instant before = queue.job(id).time("lease_until");

        Optional<Instant> renewed = heartbeat(claim, 300);

        assertThat(renewed).contains(queue.job(id).time("lease_until"));
        assertThat(renewed.orElseThrow()).isAfter(before.plusSeconds(200));
    }

    @Test
    void completingEndsTheJobAndItsAttemptOnce() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");

        assertThat(queue.complete(claim)).isTrue();

        Row job = queue.job(id);
        assertThat(job.text("status")).isEqualTo("succeeded");
        assertThat(job.time("finished_at")).isNotNull();
        assertThat(job.get("lease_token")).isNull();
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("succeeded");
        assertThat(queue.attempts(id).getFirst().time("finished_at")).isNotNull();

        assertThat(queue.complete(claim)).as("a second time").isFalse();
        assertThat(heartbeat(claim, 30)).as("a heartbeat afterwards").isEmpty();
        assertThat(queue.fail(claim, "too late", false)).as("a failure afterwards").isEmpty();
    }

    /** A guessed token: nothing changes, whichever statement tries. */
    @Test
    void withoutTheTokenNothingWorks() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        Row before = queue.job(id);
        Claim impostor = new Claim(id, "test", "{}", 1, 20, UUID.randomUUID());

        assertThatEveryWriteIsRefused(impostor);

        assertThat(queue.job(id)).isEqualTo(before);
        assertThat(queue.attempts(id).getFirst().get("outcome")).isNull();
        assertThat(queue.complete(claim)).as("the real owner").isTrue();
    }

    /**
     * The zombie, step by step. A worker's 1 s lease runs out while it is frozen; the reaper takes the job back; a
     * second worker claims it; the first wakes up. Everything it tries is refused, and the second worker's claim is
     * untouched. This is the test that catches a statement without its token check: afterwards the tables look the
     * same either way.
     */
    @Test
    void aZombieCannotTouchTheJobItLost() throws Exception {
        long id = queue.enqueue();
        queue.setLeaseSeconds(1);
        Claim zombie = queue.claimOne("zombie");
        queue.setLeaseSeconds(30);
        reapUntil(id);
        queue.makeReady(id);
        Claim healthy = queue.claimOne("healthy");
        Row before = queue.job(id);
        assertThat(healthy.attempt()).isEqualTo(2);
        assertThat(healthy.token()).isNotEqualTo(zombie.token());

        assertThatEveryWriteIsRefused(zombie);

        assertThat(queue.job(id)).as("the healthy worker's claim").isEqualTo(before);
        assertThat(queue.attempts(id).get(1).get("outcome")).as("the healthy worker's attempt").isNull();

        assertThat(queue.fenced("mark_fenced", zombie).set("error", "lease lost").update()).isEqualTo(1);
        assertThat(queue.complete(healthy)).isTrue();
        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("fenced", "succeeded");
    }

    /** The token decides, not the time: late work still counts if nobody has taken the job. */
    @Test
    void aWorkerThatIsLateButNotYetReapedStillOwnsItsJob() throws SQLException {
        long id = queue.enqueue();
        Claim late = queue.claimOne("late");
        queue.expireLease(id);

        assertThat(heartbeat(late, 30)).isPresent();
        queue.expireLease(id);
        assertThat(queue.complete(late)).isTrue();
        assertThat(queue.status(id)).isEqualTo("succeeded");
    }

    /** now() is when a transaction began. A job must not seem to finish before its handler did its work. */
    @Test
    void theFinishTimeIsWhenTheJobEndedNotWhenItsTransactionBegan() throws Exception {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        try (Connection handler = queue.connect()) {
            handler.setAutoCommit(false);
            TestQueue.execute(handler, "SELECT 1"); // the handler's first statement begins the transaction
            Thread.sleep(200);
            Instant workDone = queue.row("SELECT clock_timestamp() AS t").time("t");
            queue.sql(handler, "complete").set("id", id).set("lease_token", claim.token()).first(Row::of);
            queue.sql(handler, "complete_attempt").set("id", id).set("lease_token", claim.token())
                    .set("outcome", "succeeded").set("error", null).update();
            handler.commit();

            assertThat(queue.job(id).time("finished_at")).isAfterOrEqualTo(workDone);
            assertThat(queue.attempts(id).getFirst().time("finished_at")).isAfterOrEqualTo(workDone);
        }
    }

    @Test
    void onlyAnAttemptTheReaperClosedCanBecomeFenced() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        assertThat(queue.fenced("mark_fenced", claim).set("error", "x").update()).as("still open").isZero();

        queue.complete(claim);
        assertThat(queue.fenced("mark_fenced", claim).set("error", "x").update()).as("succeeded").isZero();
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("succeeded");
    }

    /** One worker died and another was only slow: the history has to keep them apart. */
    @Test
    void aZombieMarksItsOwnAttemptAndNoOther() throws SQLException {
        long id = queue.enqueue();
        queue.claimOne("dies");
        queue.expireLease(id);
        queue.sql("reap").set("limit", 100).list(Row::of);
        queue.makeReady(id);
        Claim slow = queue.claimOne("slow");
        queue.expireLease(id);
        queue.sql("reap").set("limit", 100).list(Row::of);

        queue.fenced("mark_fenced", slow).set("error", "lease lost").update();

        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("lease_expired", "fenced");
    }

    private void assertThatEveryWriteIsRefused(Claim claim) throws SQLException {
        assertThat(heartbeat(claim, 30)).as("heartbeat").isEmpty();
        assertThat(queue.fenced("complete", claim).first(Row::of)).as("complete").isEmpty();
        assertThat(queue.fenced("fail", claim).set("error", "x").set("force_dead", false).first(Row::of))
                .as("fail").isEmpty();
        assertThat(queue.fenced("release_lease", claim).set("delay_seconds", 0).first(Row::of))
                .as("release_lease").isEmpty();
        assertThat(queue.fenced("complete_attempt", claim).set("outcome", "succeeded").set("error", null).update())
                .as("complete_attempt").isZero();
    }

    private Optional<Instant> heartbeat(Claim claim, int leaseSeconds) throws SQLException {
        return queue.fenced("heartbeat", claim).set("lease_seconds", leaseSeconds)
                .first(row -> Row.of(row).time("lease_until"));
    }

    /** Runs the reaper until this job's lease has really run out and been taken back. */
    private void reapUntil(long id) throws Exception {
        Instant deadline = Instant.now().plusSeconds(30);
        while (true) {
            List<Long> reaped = queue.sql("reap").set("limit", 100).list(row -> row.getLong("id"));
            if (reaped.contains(id)) {
                return;
            }
            assertThat(Instant.now()).as("job %d was never reaped", id).isBefore(deadline);
            Thread.sleep(50);
        }
    }
}
