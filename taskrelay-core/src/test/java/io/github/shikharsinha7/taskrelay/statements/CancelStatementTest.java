package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Ending a job before it runs, and what happens when a worker claims it at the same moment. */
class CancelStatementTest {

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
    void aJobThatIsReadyDelayedOrBetweenTwoAttemptsIsCancelled() throws SQLException {
        long failedOnce = queue.enqueue();
        queue.fail(queue.claimOne("w"), "try again", false);
        long ready = queue.enqueue(Map.of("dedupe_key", "report-7"));
        long delayed = queue.enqueue(Map.of("delay_seconds", 3600));

        for (long id : List.of(ready, delayed, failedOnce)) {
            assertThat(cancel(id)).containsExactly(id);
            assertThat(queue.status(id)).isEqualTo("cancelled");
            assertThat(queue.job(id).time("finished_at")).isNotNull();
            queue.makeReady(id);
        }

        assertThat(queue.claim("w", 10)).as("nobody gets a cancelled job, even when its time has come").isEmpty();
        assertThat(queue.attempts(failedOnce)).as("the history stays").hasSize(1);
        assertThat(queue.tryEnqueue(Map.of("dedupe_key", "report-7"))).as("its dedupe key is free").isPresent();
    }

    @Test
    void aJobThatIsRunningOrOverIsNot() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        Row running = queue.job(id);
        assertThat(cancel(id)).isEmpty();
        assertThat(queue.job(id)).isEqualTo(running);

        queue.complete(claim);
        assertThat(cancel(id)).as("succeeded").isEmpty();

        long dead = queue.enqueue();
        queue.fail(queue.claimOne("w"), "x", true);
        assertThat(cancel(dead)).as("dead").isEmpty();

        long cancelled = queue.enqueue();
        cancel(cancelled);
        assertThat(cancel(cancelled)).as("a second time").isEmpty();
        assertThat(cancel(-1)).as("no such job").isEmpty();
    }

    /** The worker is a moment earlier and hasn't committed. The cancellation waits, and then finds a running job. */
    @Test
    void aClaimThatWasFirstWins() throws Exception {
        long id = queue.enqueue();
        try (Connection worker = queue.connect(); Connection operator = queue.connect()) {
            worker.setAutoCommit(false);
            assertThat(queue.claim(worker, "w", 1)).hasSize(1);

            CompletableFuture<List<Long>> cancelled = CompletableFuture.supplyAsync(() -> cancel(operator, id));
            queue.waitUntilBlocked(operator);
            worker.commit();

            assertThat(cancelled.get()).isEmpty();
        }
        assertThat(queue.status(id)).isEqualTo("running");
    }

    /** And the other way round. The worker doesn't wait, it takes the next job. */
    @Test
    void aCancellationThatWasFirstWins() throws SQLException {
        long id = queue.enqueue();
        long next = queue.enqueue();
        try (Connection operator = queue.connect()) {
            operator.setAutoCommit(false);
            assertThat(cancel(operator, id)).containsExactly(id);

            assertThat(queue.claim("w", 10)).extracting(Claim::id).containsExactly(next);

            operator.commit();
        }
        assertThat(queue.claim("w", 10)).isEmpty();
        assertThat(queue.status(id)).isEqualTo("cancelled");
    }

    private List<Long> cancel(long id) throws SQLException {
        return queue.sql("cancel").set("id", id).list(row -> row.getLong("id"));
    }

    private List<Long> cancel(Connection on, long id) {
        try {
            return queue.sql(on, "cancel").set("id", id).list(row -> row.getLong("id"));
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
