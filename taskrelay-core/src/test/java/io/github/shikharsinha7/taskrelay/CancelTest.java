package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Cancelling a job, from Java. What the statement does is in CancelStatementTest. */
class CancelTest {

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
    void onlyAWaitingJobIsCancelledAndTheErrorSaysWhatItIsInstead() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");
        assertThatExceptionOfType(JobNotCancellableException.class).isThrownBy(() -> client.cancel(id))
                .returns("running", JobNotCancellableException::status);
        queue.fail(claim, "try again", false);

        client.cancel(id);

        assertThat(queue.status(id)).isEqualTo("cancelled");
        assertThatExceptionOfType(JobNotCancellableException.class).isThrownBy(() -> client.cancel(id))
                .withMessage("job " + id + " is cancelled, and only a queued job can be cancelled");
        assertThatExceptionOfType(JobNotFoundException.class).isThrownBy(() -> client.cancel(Long.MAX_VALUE));
    }

    /** It was running when the cancellation came, and before the client can ask for its status, it has failed. */
    @Test
    void ifTheJobIsWaitingAgainByThenTheCancellationIsTriedAgain() throws SQLException {
        long id = queue.enqueue();
        Claim claim = queue.claimOne("w");

        new JobClient(Hooks.before("find_status", database, () -> queue.fail(claim, "try again", false))).cancel(id);

        assertThat(queue.status(id)).isEqualTo("cancelled");
    }

    /** 300 jobs, a worker that claims them one by one, and an operator who cancels them in the same order. */
    @Test
    void everyJobIsEitherClaimedOrCancelledAndNeverBoth() throws Exception {
        List<Long> jobs = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            jobs.add(queue.enqueue());
        }

        List<Long> claimed = new ArrayList<>();
        try (Connection worker = queue.connect()) {
            CompletableFuture<List<Long>> cancelled = CompletableFuture.supplyAsync(() -> jobs.stream().filter(this::cancel).toList());
            for (List<Claim> claim = queue.claim(worker, "w", 1); !claim.isEmpty(); claim = queue.claim(worker, "w", 1)) {
                claimed.add(claim.getFirst().id());
            }

            assertThat(cancelled.get()).doesNotContainAnyElementsOf(claimed);
            assertThat(cancelled.get().size() + claimed.size()).isEqualTo(300);
        }
        assertThat(queue.rows("SELECT id FROM jobs WHERE queue = ? AND status = 'running'", queue.name())).hasSize(claimed.size());
    }

    private boolean cancel(long id) {
        try {
            client.cancel(id);
            return true;
        } catch (JobNotCancellableException e) {
            return false;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
