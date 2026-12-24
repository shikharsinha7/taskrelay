package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.Job.Attempt;
import io.github.shikharsinha7.taskrelay.JobReader.Filter;
import io.github.shikharsinha7.taskrelay.JobReader.JobWithAttempts;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Looking at jobs from Java: every column arrives where it belongs. The conditions are in LookupStatementTest. */
class JobReaderTest {

    private static TestDatabase database;
    private static JobReader reader;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        reader = new JobReader(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @Test
    void aJobIsReadWithAllItsColumnsAndItsHistory() throws SQLException {
        long id = queue.enqueue(Map.of("type", "report", "payload", "{\"n\": 1}", "priority", 3, "max_attempts", 7,
                "dedupe_key", "d", "enqueue_key", "e"));
        Claim first = queue.claimOne("w1");
        queue.fail(first, "down", false);
        queue.makeReady(id);
        queue.claimOne("w2");
        Row row = queue.job(id);
        List<Row> history = queue.attempts(id);

        JobWithAttempts found = reader.find(id).orElseThrow();

        assertThat(found.job()).isEqualTo(new Job(id, queue.name(), "report", "running", 3, row.time("run_at"), 2, 7, "d", "e",
                null, "w2", row.time("lease_until"), "down", row.time("created_at"), row.time("started_at"), null, "{\"n\": 1}"));
        assertThat(found.attempts()).containsExactly(
                new Attempt(1, "w1", history.get(0).time("started_at"), history.get(0).time("finished_at"), "failed", "down"),
                new Attempt(2, "w2", history.get(1).time("started_at"), null, null, null));
    }

    @Test
    void aJobNobodyHasClaimedHasNoAttemptsAndAnUnknownOneIsNotThere() throws SQLException {
        long id = queue.enqueue(Map.of("serialization_key", "s"));

        JobWithAttempts found = reader.find(id).orElseThrow();

        assertThat(found.attempts()).isEmpty();
        assertThat(found.job().serializationKey()).isEqualTo("s");
        assertThat(found.job().startedAt()).isNull();
        assertThat(reader.find(-1)).isEmpty();
    }

    @Test
    void aListIsReadPageByPageAndLeavesThePayloadsOut() throws SQLException {
        List<Long> jobs = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            jobs.add(queue.enqueue(Map.of("payload", "{\"n\": 1}")));
        }

        List<Job> seen = new ArrayList<>();
        List<Job> page;
        do {
            page = reader.list(new Filter(queue.name(), "queued", "test", seen.isEmpty() ? 0 : seen.getLast().id(), 2));
            seen.addAll(page);
        } while (page.size() == 2);

        assertThat(seen).extracting(Job::id).isEqualTo(jobs);
        assertThat(seen).allMatch(job -> job.payload() == null && job.queue().equals(queue.name()));
    }

    @Test
    void aPageHasALimit() {
        for (int limit : List.of(0, 201)) {
            assertThatIllegalArgumentException().isThrownBy(() -> new Filter(null, null, null, 0, limit));
        }
    }
}
