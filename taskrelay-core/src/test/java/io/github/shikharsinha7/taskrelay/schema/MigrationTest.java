package io.github.shikharsinha7.taskrelay.schema;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The migrations apply cleanly and create every table, index and trigger the design names. Whether each rule actually refuses
 * bad data is tested one rule at a time in the other classes of this package. The indexes are listed here because
 * losing one breaks no other test: the queue would still be correct, only slow.
 */
class MigrationTest {

    private static TestDatabase database;
    private static Connection connection;

    @BeforeAll
    static void migrate() throws SQLException {
        database = TestDatabase.createMigrated();
        connection = database.connect();
    }

    @AfterAll
    static void disconnect() throws SQLException {
        connection.close();
    }

    @Test
    void everyMigrationIsAppliedAndNothingIsPending() {
        var info = database.flyway().info();

        assertThat(info.applied()).extracting(migration -> migration.getVersion().getVersion()).containsExactly("1", "3", "5", "6", "8"); // 2, 4 and 7 are the app's
        assertThat(info.applied()).noneMatch(migration -> migration.getState().isFailed());
        assertThat(info.pending()).isEmpty();
    }

    /** A row from before V5 is a gap of one due time. No released version has written such rows, but a hand may have. */
    @Test
    void aSkippedDueTimeFromBeforeGapsHadAnEndBecomesAGapOfOne() throws SQLException {
        TestDatabase old = TestDatabase.createEmpty();
        Flyway.configure().configuration(old.flyway().getConfiguration()).target("3").load().migrate();
        try (Connection there = old.connect(); Statement statement = there.createStatement()) {
            statement.execute("""
                    INSERT INTO queues (name) VALUES ('q');
                    INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES ('s', '0 0 2 * * *', 'q', 't', now());
                    INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome)
                    SELECT id, slot::timestamptz, outcome FROM schedules, (VALUES ('2027-01-12 02:00+00', 'SKIPPED_MISSED'),
                           ('2027-01-13 02:00+00', 'ENQUEUED')) runs (slot, outcome)""");

            old.flyway().migrate();

            assertThat(strings(there, "SELECT outcome || ' ' || (skipped_to IS NOT DISTINCT FROM scheduled_for) || ' ' || coalesce(skipped_count, 0)"
                    + " FROM schedule_runs ORDER BY scheduled_for")).containsExactly("SKIPPED_MISSED true 1", "ENQUEUED false 0");
        }
    }

    /** The default waits until a fifth of the table is dead rows. With a week of finished jobs in it, each claim is several times as slow by then. */
    @Test
    void theJobsTableIsVacuumedByDeadRowsAndNotByItsSize() throws SQLException {
        assertThat(strings("SELECT unnest(reloptions) FROM pg_class WHERE relname = 'jobs'")).containsExactlyInAnyOrder("fillfactor=90",
                "autovacuum_vacuum_scale_factor=0", "autovacuum_vacuum_threshold=20000", "vacuum_index_cleanup=on");
    }

    @Test
    void everyTableOfTheDesignExists() throws SQLException {
        assertThat(strings("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public' AND table_name <> 'flyway_schema_history'
                """))
                .containsExactlyInAnyOrder(
                        "queues", "jobs", "job_attempts", "workers", "schedules", "schedule_runs", "purged_jobs");
    }

    @Test
    void everyIndexExistsWithItsColumnsAndCondition() throws SQLException {
        // Primary keys and UNIQUE constraints are left out: other tests see those refuse duplicates.
        assertThat(strings("""
                SELECT replace(pg_get_indexdef(i.indexrelid), 'public.', '')
                FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
                WHERE t.relnamespace = 'public'::regnamespace AND t.relname <> 'flyway_schema_history'
                  AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.indexrelid AND c.contype IN ('p', 'u'))
                """))
                .containsExactlyInAnyOrder(
                        "CREATE INDEX jobs_claim_plain_idx ON jobs USING btree (queue, priority DESC, run_at, id)"
                                + " WHERE ((status = 'queued'::text) AND (serialization_key IS NULL))",
                        "CREATE INDEX jobs_claim_keyed_idx ON jobs USING btree (queue, priority DESC, run_at, id)"
                                + " WHERE ((status = 'queued'::text) AND (serialization_key IS NOT NULL))",
                        "CREATE INDEX jobs_lease_idx ON jobs USING btree (lease_until)"
                                + " WHERE (status = 'running'::text)",
                        "CREATE UNIQUE INDEX jobs_dedupe_uq ON jobs USING btree (queue, dedupe_key)"
                                + " WHERE ((dedupe_key IS NOT NULL)"
                                + " AND (status = ANY (ARRAY['queued'::text, 'running'::text])))",
                        "CREATE UNIQUE INDEX jobs_enqueue_key_uq ON jobs USING btree (queue, enqueue_key)"
                                + " WHERE (enqueue_key IS NOT NULL)",
                        "CREATE UNIQUE INDEX jobs_one_running_per_key_uq ON jobs USING btree (queue, serialization_key)"
                                + " WHERE ((serialization_key IS NOT NULL) AND (status = 'running'::text))",
                        "CREATE INDEX jobs_dead_idx ON jobs USING btree (queue, id) WHERE (status = 'dead'::text)",
                        "CREATE INDEX jobs_finished_idx ON jobs USING btree (finished_at)"
                                + " WHERE (finished_at IS NOT NULL)",
                        "CREATE INDEX schedules_due_idx ON schedules USING btree (next_run_at) WHERE enabled",
                        "CREATE INDEX schedule_runs_job_idx ON schedule_runs USING btree (job_id)"
                                + " WHERE (job_id IS NOT NULL)");
    }

    @Test
    void theStatusTriggerIsInstalledAndEnabled() throws SQLException {
        // tgisinternal marks the triggers PostgreSQL creates for foreign keys. tgenabled 'O' means enabled.
        assertThat(strings("""
                SELECT tgrelid::regclass || '.' || tgname || ' ' || tgenabled::text FROM pg_trigger WHERE NOT tgisinternal
                """))
                .containsExactly("jobs.jobs_status_transitions O");
    }

    private static List<String> strings(String query) throws SQLException {
        return strings(connection, query);
    }

    private static List<String> strings(Connection connection, String query) throws SQLException {
        List<String> values = new ArrayList<>();
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(query)) {
            while (rows.next()) {
                values.add(rows.getString(1));
            }
        }
        return values;
    }
}
