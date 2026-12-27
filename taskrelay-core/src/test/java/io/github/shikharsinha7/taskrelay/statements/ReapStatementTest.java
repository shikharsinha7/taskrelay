package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The reaper's statement: what happens to jobs whose worker went silent. It works on the whole table, not on one queue,
 * so every test here leaves no expired lease behind.
 */
class ReapStatementTest {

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
    void aJobWhoseLeaseRanOutGoesBackToTheQueueWithABackoff() throws SQLException {
        long id = queue.enqueue();
        queue.claimOne("dead-worker");
        queue.expireLease(id);

        assertThat(reap(100)).containsExactly(id + " queued");

        Row job = queue.job(id);
        assertThat(job.number("attempts")).as("the lost attempt still counts").isEqualTo(1);
        assertThat(job.get("lease_token")).isNull();
        assertThat(job.text("last_error")).isEqualTo("lease expired (worker dead-worker presumed dead)");
        assertThat(Duration.between(job.time("updated_at"), job.time("run_at")))
                .isBetween(Duration.ofSeconds(1), Duration.ofSeconds(2));
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("lease_expired");
        assertThat(queue.attempts(id).getFirst().time("finished_at")).isNotNull();
    }

    /** The worker is alive, and has written into its attempt why it lets the lease end. "Presumed dead" would be a wrong trail. */
    @Test
    void whatTheWorkerHasNotedAboutItsAttemptIsWhatTheJobSays() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 2));
        note(queue.claimOne("w1"), "x".repeat(600));
        assertThat(queue.status(id)).as("a note changes nothing about the job").isEqualTo("running");
        queue.expireLease(id);
        long other = queue.enqueue();
        queue.claimOne("killed");
        queue.expireLease(other);

        assertThat(reap(100)).containsExactlyInAnyOrder(id + " queued", other + " queued");

        assertThat(queue.job(other).text("last_error")).as("the note is about one job").contains("worker killed presumed dead");
        assertThat(queue.job(id).text("last_error")).isEqualTo("x".repeat(500));
        assertThat(queue.attempts(id).getFirst().text("error")).isEqualTo("x".repeat(500));
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("lease_expired");

        queue.makeReady(id);
        queue.claimOne("w2");
        queue.expireLease(id);
        assertThat(reap(100)).containsExactly(id + " dead");
        assertThat(queue.job(id).text("last_error")).as("the note was about the first attempt").contains("worker w2 presumed dead");
    }

    @Test
    void onlyTheOwnerOfAnOpenAttemptCanNoteSomething() throws SQLException {
        long id = queue.enqueue();
        Claim first = queue.claimOne("w1");
        queue.expireLease(id);
        reap(100);
        queue.makeReady(id);
        Claim second = queue.claimOne("w2");

        assertThat(note(first, "too late")).isZero();

        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("error")).containsOnlyNulls();
        queue.complete(second);
        assertThat(note(second, "too late")).isZero();
    }

    /** The thread that writes it also sends the heartbeats of all other jobs. */
    @Test
    void aNoteDoesNotWaitForALock() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "UPDATE job_attempts SET error = 'x' WHERE job_id = ?", id);
            queue.execute("SET lock_timeout = '2s'");

            assertThatExceptionOfType(SQLException.class).isThrownBy(() -> note(claim, "y"))
                    .satisfies(e -> assertThat(e.getMessage()).contains("could not obtain lock")); // and not "canceling statement due to lock timeout"
            other.rollback();
        }
    }

    private int note(Claim claim, String error) throws SQLException {
        return queue.sql("note_attempt").set("id", claim.id()).set("lease_token", claim.token()).set("error", error).update();
    }

    @Test
    void onlyTheAttemptThatLostItsLeaseIsClosedAsExpired() throws SQLException {
        long id = queue.enqueue();
        queue.fail(queue.claimOne("w1"), "refused", false);
        queue.makeReady(id);
        queue.claimOne("w2");
        queue.expireLease(id);

        reap(100);

        assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("failed", "lease_expired");
    }

    @Test
    void aLeaseThatIsStillGoodIsLeftAlone() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");

        assertThat(reap(100)).isEmpty();

        assertThat(queue.complete(claim)).isTrue();
        assertThat(queue.status(id)).isEqualTo("succeeded");
    }

    /** A job that kills its worker never reports a failure. Counting at the claim is what ends it (T-F-12). */
    @Test
    void aJobThatKillsEveryWorkerRunsOutOfAttemptsAndDies() throws SQLException {
        long poison = queue.enqueue(Map.of("max_attempts", 3));
        List<String> ends = new ArrayList<>();
        for (int attempt = 1; attempt <= 3; attempt++) {
            queue.makeReady(poison);
            assertThat(queue.claimOne("w" + attempt).attempt()).isEqualTo(attempt);
            queue.expireLease(poison);
            ends.addAll(reap(100));
        }

        assertThat(ends).containsExactly(poison + " queued", poison + " queued", poison + " dead");
        assertThat(queue.job(poison).time("finished_at")).isNotNull();
        assertThat(queue.job(poison).text("last_error")).isEqualTo("lease expired (worker w3 presumed dead)");
        assertThat(queue.attempts(poison)).extracting(attempt -> attempt.text("outcome"))
                .containsExactly("lease_expired", "lease_expired", "lease_expired");
        queue.makeReady(poison);
        assertThat(queue.claim("w4", 1)).isEmpty();
    }

    @Test
    void theOldestLeasesComeFirstAndAPassIsLimited() throws SQLException {
        long recent = claimedAndExpired(10);
        long oldest = claimedAndExpired(30);
        long middle = claimedAndExpired(20);

        assertThat(reap(2)).containsExactlyInAnyOrder(oldest + " queued", middle + " queued");
        assertThat(reap(2)).containsExactly(recent + " queued");
    }

    /**
     * The worker is late, but its transaction has already run complete and is about to commit. The reaper must neither
     * take the job nor wait for it.
     */
    @Test
    void aJobThatIsBeingCompletedRightNowIsSkipped() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        queue.expireLease(id);
        try (Connection handler = queue.connect()) {
            handler.setAutoCommit(false);
            queue.sql(handler, "complete").set("id", id).set("lease_token", claim.token()).first(Row::of);

            queue.execute("SET lock_timeout = '1s'");
            assertThat(reap(100)).isEmpty();

            queue.sql(handler, "complete_attempt").set("id", id).set("lease_token", claim.token())
                    .set("outcome", "succeeded").set("error", null).update();
            handler.commit();
        }
        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(queue.attempts(id).getFirst().text("outcome")).isEqualTo("succeeded");
    }

    /** With the plan's backoff formula, 2^attempts overflowed here and this one job blocked the reaper for all. */
    /**
     * A worker froze while its handler's transaction was open, and the handler had written a row with a foreign key to its
     * job. Such a transaction locks the job's row against deletion. That must hide the job neither from the reaper nor from
     * the next worker, or it would be stuck for as long as the frozen worker stays connected.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aFrozenHandlersForeignKeyDoesNotHideItsJob(boolean keyed) throws SQLException {
        long id = keyed ? queue.enqueue(Map.of("serialization_key", "a")) : queue.enqueue();
        claimAny(keyed, "frozen-worker");
        queue.expireLease(id);
        queue.execute("CREATE TABLE IF NOT EXISTS receipts (job_id BIGINT REFERENCES jobs (id))");
        try (Connection frozen = queue.connect()) {
            frozen.setAutoCommit(false);
            TestQueue.execute(frozen, "INSERT INTO receipts VALUES (?)", id);

            assertThat(reap(100)).containsExactly(id + " queued");
            queue.makeReady(id);
            assertThat(claimAny(keyed, "next-worker")).isEqualTo(id);

            frozen.rollback();
        }
        queue.execute("DROP TABLE receipts");
    }

    private long claimAny(boolean keyed, String worker) throws SQLException {
        return keyed ? queue.claimKeyed(worker).orElseThrow().id() : queue.claimOne(worker).id();
    }

    @Test
    void aJobWithAnAbsurdNumberOfAttemptsDoesNotStopTheReaper() throws SQLException {
        long absurd = queue.enqueue(Map.of("max_attempts", 10_000));
        long ordinary = queue.enqueue();
        queue.claim("w", 2);
        queue.execute("UPDATE jobs SET attempts = 5000 WHERE id = ?", absurd);
        queue.expireLease(absurd);
        queue.expireLease(ordinary);

        assertThat(reap(100)).containsExactlyInAnyOrder(absurd + " queued", ordinary + " queued");
    }

    private long claimedAndExpired(int secondsAgo) throws SQLException {
        long id = queue.enqueue();
        queue.claimOne("w");
        queue.execute("UPDATE jobs SET lease_until = now() - make_interval(secs => ?) WHERE id = ?", secondsAgo, id);
        return id;
    }

    /** Each reaped job as "id status". */
    private List<String> reap(int limit) throws SQLException {
        return queue.sql("reap").set("limit", limit).list(row -> row.getLong("id") + " " + row.getString("status"));
    }
}
