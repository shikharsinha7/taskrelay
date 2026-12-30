package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.Query;
import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What a claim costs, in pages read and in plans made. Both are the same on every machine; milliseconds are not. */
class ClaimCostTest {

    private static final Pattern PAGES = Pattern.compile("\"Shared (?:Hit|Read) Blocks\": (\\d+)");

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

    /**
     * An outage: 20,000 jobs of a high priority wait for their next attempt, and behind them others are ready. The claim index
     * begins with the priority, so a claim that reads it from the top walks past all of them, about 150 pages here.
     */
    @ParameterizedTest
    @ValueSource(strings = {"claim_batch", "claim_keyed"})
    void delayedJobsOfAHigherPriorityCostNextToNothing(String claim) throws SQLException {
        String key = claim.equals("claim_keyed") ? "'key-' || n" : "NULL";
        insert(1000, "0, now() - interval '1 hour', " + key);
        long before = pagesReadBy(claim);

        insert(20_000, "5, now() + interval '1 hour' * random(), " + key);

        assertThat(pagesReadBy(claim) - before).as("more pages than before").isLessThan(30);
    }

    /**
     * PostgreSQL plans a prepared statement anew each time if it can't tell how many rows are wanted, and for the claim that takes
     * longer than the rest of it. After five plans with the numbers it has seen, it may keep one.
     */
    @Test
    void aWorkersClaimIsPlannedAFewTimesAndThenNeverAgain() throws SQLException {
        insert(5000, "0, now(), NULL");
        queue.execute("ANALYZE jobs");
        Statements statements = new Statements();
        try (Connection worker = queue.connect()) {
            for (int i = 0; i < 20; i++) {
                assertThat(statements.claimBatch(worker, queue.name(), "w", 5)).hasSize(5);
            }

            try (var prepared = worker.createStatement(); var rows = prepared.executeQuery(
                    "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE statement LIKE '/* claim_batch */%'")) {
                assertThat(rows.next()).isTrue();
                Row plans = Row.of(rows);
                assertThat(plans.number("custom_plans")).isEqualTo(5);
                assertThat(plans.number("generic_plans")).isGreaterThanOrEqualTo(10);
            }
        }
    }

    /**
     * Every claim walks past the index entries of the jobs that were claimed since the last vacuum. When fewer than 2 % of a table's pages have dead
     * rows, vacuum usually leaves the indexes alone, and in a table that keeps its finished jobs for a week that's nearly always so. V8 says otherwise.
     */
    @Test
    void vacuumCleansTheIndexAlsoWhenHardlyAnyPageHasDeadRows() throws SQLException {
        insert(40_000, "0, now(), NULL");
        queue.execute("UPDATE jobs SET status = 'cancelled', finished_at = now() WHERE queue = ? AND id IN (SELECT id FROM jobs WHERE queue = ? ORDER BY id LIMIT 100)",
                queue.name(), queue.name());

        try (Connection connection = queue.connect(); Statement statement = connection.createStatement()) {
            statement.execute("VACUUM (VERBOSE) jobs");

            StringBuilder said = new StringBuilder();
            for (SQLWarning line = statement.getWarnings(); line != null; line = line.getNextWarning()) {
                said.append(line.getMessage()).append('\n');
            }
            assertThat(said).contains("index scan needed").doesNotContain("bypassed");
        }
    }

    /** @param values priority, run_at and serialization_key */
    private void insert(int jobs, String values) throws SQLException {
        queue.execute("INSERT INTO jobs (queue, type, priority, run_at, serialization_key) SELECT ?, 'test', " + values
                + " FROM generate_series(1, ?) AS n", queue.name(), jobs);
        queue.execute("VACUUM ANALYZE jobs"); // or the first one to read a page has to tidy it up
    }

    private long pagesReadBy(String claim) throws SQLException {
        String explained = BrokenSql.changing(claim, "WITH RECURSIVE settings", "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) WITH RECURSIVE settings");
        try (Connection connection = queue.connect()) {
            Query query = SqlFile.parse(explained).get(claim).on(connection).set("queue", queue.name()).set("worker_id", "w");
            if (claim.equals("claim_batch")) {
                query.set("batch", 5);
            }
            Matcher pages = PAGES.matcher(query.first(row -> row.getString(1)).orElseThrow());
            return (pages.find() ? Long.parseLong(pages.group(1)) : 0) + (pages.find() ? Long.parseLong(pages.group(1)) : 0);
        }
    }
}
