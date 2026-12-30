package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.Query;
import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A statement that knows the job's id goes to that job, through the primary key. PostgreSQL has another idea: when the table was analyzed, hardly any
 * job was running, so to read all that are looked just as cheap. It keeps that plan, and then many are running, or a held-open transaction keeps
 * vacuum from cleaning their index, and every completion reads hundreds of pages.
 */
class JobByIdTest {

    private static final Pattern INDEX = Pattern.compile("\"Index Name\": \"(\\w+)\"");

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    /** Many jobs, and when the table was analyzed none of them was running or dead. */
    @BeforeEach
    void aQueueThatWasQuiet() throws SQLException {
        queue = TestQueue.create(database);
        queue.execute("INSERT INTO jobs (queue, type) SELECT ?, 'test' FROM generate_series(1, 5000)", queue.name());
        queue.execute("VACUUM ANALYZE jobs");
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "fail", "heartbeat", "release_lease"})
    void aWorkersWritesDontLookThroughAllRunningJobs(String statement) throws SQLException {
        assertThat(indexesOnJobs(statement)).containsOnly("jobs_pkey");
    }

    @Test
    void aReplayDoesntLookThroughAllDeadJobs() throws SQLException {
        assertThat(indexesOnJobs("replay_dead")).containsOnly("jobs_pkey");
    }

    private Iterable<String> indexesOnJobs(String statement) throws SQLException {
        String begin = statement.equals("release_lease") ? "WITH released" : "UPDATE jobs SET";
        String explained = BrokenSql.changing(statement, begin, "EXPLAIN (FORMAT JSON) " + begin);
        try (Connection connection = queue.connect()) {
            var sql = SqlFile.parse(explained).get(statement);
            Query query = sql.on(connection);
            for (String parameter : sql.parameters()) {
                query.set(parameter, switch (parameter) {
                    case "id" -> 1L;
                    case "lease_token" -> UUID.randomUUID();
                    case "lease_seconds", "delay_seconds" -> 30;
                    case "force_dead" -> false;
                    default -> "it broke";
                });
            }
            String plan = query.first(row -> row.getString(1)).orElseThrow();
            return INDEX.matcher(plan).results().map(found -> found.group(1)).filter(index -> !index.startsWith("job_attempts")).toList();
        }
    }
}
