package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The statements that only look: one job with its history, pages of jobs, and the dead ones for a bulk replay. */
class LookupStatementTest {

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
    void aJobComesWithItsAttemptsInOrder() throws SQLException {
        queue.enqueue();
        queue.claimOne("another job's worker");
        long id = queue.enqueue(Map.of("payload", "{\"n\": 1}"));
        assertThat(findJob(id)).singleElement().satisfies(row -> {
            assertThat(row.text("payload")).isEqualTo("{\"n\": 1}");
            assertThat(row.get("attempt_no")).as("nobody has claimed it").isNull();
        });

        queue.fail(queue.claimOne("w1"), "down", false);
        queue.makeReady(id);
        queue.claimOne("w2");

        assertThat(findJob(id)).extracting(row -> row.text("attempt_no") + " " + row.text("attempt_worker_id") + " "
                + row.text("attempt_outcome") + " " + row.text("attempt_error"))
                .containsExactly("1 w1 failed down", "2 w2 null null");
        assertThat(findJob(-1)).isEmpty();
    }

    /** With the token anybody could end the job. */
    @Test
    void theLeaseTokenIsNotGivenAway() throws SQLException {
        long id = queue.enqueue();
        queue.claimOne("w");

        assertThat(findJob(id).getFirst().columns()).containsKey("lease_until").doesNotContainKey("lease_token");
        assertThat(listJobs(Map.of()).getFirst().columns()).containsKey("lease_until").doesNotContainKey("lease_token");
    }

    @Test
    void jobsAreListedByIdAndEveryFilterCounts() throws SQLException {
        long a = queue.enqueue(Map.of("type", "a", "priority", -5));
        long b = queue.enqueue(Map.of("type", "b", "priority", 5));
        Claim claimed = queue.claimOne("w");
        assertThat(claimed.id()).isEqualTo(b);
        long c = queue.enqueue(Map.of("type", "a"));

        assertThat(ids(listJobs(Map.of()))).containsExactly(a, b, c);
        assertThat(ids(listJobs(Map.of("type", "a")))).containsExactly(a, c);
        assertThat(ids(listJobs(Map.of("status", "running")))).containsExactly(b);
        assertThat(ids(listJobs(Map.of("status", "queued", "type", "b")))).isEmpty();
        assertThat(ids(listJobs(Map.of("after_id", a)))).containsExactly(b, c);
        assertThat(ids(listJobs(Map.of("limit", 2)))).containsExactly(a, b);
        try (TestQueue other = TestQueue.create(database)) {
            long elsewhere = other.enqueue();
            assertThat(ids(listJobs(Map.of()))).doesNotContain(elsewhere);
            Map<String, Object> anyQueue = new HashMap<>(Map.of("after_id", c));
            anyQueue.put("queue", null);
            assertThat(ids(listJobs(anyQueue))).containsExactly(elsewhere);
        }
    }

    @Test
    void deadJobsComeOldestFirstAndSayWhetherTheirKeyIsTaken() throws SQLException {
        long free = dead(Map.of("dedupe_key", "free"));
        long waiting = dead(Map.of("dedupe_key", "waiting"));
        long running = dead(Map.of("dedupe_key", "running"));
        long noKey = dead(Map.of());
        queue.enqueue(Map.of("dedupe_key", "running"));
        queue.claimOne("w");
        queue.enqueue(Map.of("dedupe_key", "waiting"));
        queue.enqueue(Map.of("dedupe_key", "free"));
        queue.complete(queue.claim("w", 10).getLast()); // had the key, and is done with it
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue(Map.of("dedupe_key", "free"));
        }

        assertThat(findDead(0, 10)).containsExactly(free + " false", waiting + " true", running + " true", noKey + " false");
        assertThat(findDead(free, 2)).containsExactly(waiting + " true", running + " true");
    }

    @Test
    void aQueueCanBeLookedUp() throws SQLException {
        assertThat(queue.sql("find_queue").set("queue", queue.name()).list(row -> row.getString("name")))
                .containsExactly(queue.name());
        assertThat(queue.sql("find_queue").set("queue", "nowhere").list(row -> row.getString("name"))).isEmpty();
    }

    private long dead(Map<String, Object> job) throws SQLException {
        long id = queue.enqueue(job);
        queue.fail(queue.claimOne("w"), "x", true);
        return id;
    }

    private List<String> findDead(long afterId, int limit) throws SQLException {
        return queue.sql("find_dead").set("queue", queue.name()).set("after_id", afterId).set("limit", limit)
                .list(row -> row.getLong("id") + " " + row.getBoolean("key_taken"));
    }

    private List<Row> findJob(long id) throws SQLException {
        return queue.sql("find_job").set("id", id).list(Row::of);
    }

    private List<Row> listJobs(Map<String, Object> filter) throws SQLException {
        Map<String, Object> values = new HashMap<>(Map.of("queue", queue.name(), "after_id", 0, "limit", 100));
        values.put("status", null);
        values.put("type", null);
        values.putAll(filter);
        var list = queue.sql("list_jobs");
        values.forEach(list::set);
        return list.list(Row::of);
    }

    private static List<Long> ids(List<Row> jobs) {
        return jobs.stream().map(job -> job.number("id")).toList();
    }
}
