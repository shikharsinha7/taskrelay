package io.github.shikharsinha7.taskrelay.sql;

import io.github.shikharsinha7.taskrelay.JobSpec;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/**
 * statements.sql as Java methods, one per statement: the parameters and the result of each, and nothing else. What to do
 * with an answer is the caller's business. Every method runs on the connection it is given, in its transaction.
 */
public final class Statements {

    private final SqlFile sql;

    public Statements() {
        this(SqlFile.load("statements.sql"));
    }

    /** For tests that run the queue on SQL that was broken on purpose. */
    public Statements(SqlFile sql) {
        this.sql = sql;
    }

    /** The new job's id, or empty if a job with one of its keys exists already. */
    public Optional<Long> enqueue(Connection connection, JobSpec spec) throws SQLException {
        return sql.get("enqueue").on(connection)
                .set("queue", spec.queue())
                .set("type", spec.type())
                .set("payload", spec.payload())
                .set("priority", spec.priority())
                .set("run_at", spec.runAt())
                .set("delay_seconds", spec.delay().toMillis() / 1000.0)
                .set("max_attempts", spec.maxAttempts())
                .set("dedupe_key", spec.dedupeKey())
                .set("enqueue_key", spec.enqueueKey())
                .set("serialization_key", spec.serializationKey())
                .first(row -> row.getLong("id"));
    }

    /** The job this enqueue key belongs to, in any status, and whether it is the same work as the spec's. */
    public Optional<ExistingJob> findByEnqueueKey(Connection connection, JobSpec spec) throws SQLException {
        return sql.get("find_by_enqueue_key").on(connection)
                .set("queue", spec.queue())
                .set("enqueue_key", spec.enqueueKey())
                .set("type", spec.type())
                .set("payload", spec.payload())
                .first(row -> new ExistingJob(row.getLong("id"), row.getBoolean("same_work")));
    }

    /** The waiting or running job that holds this dedupe key. */
    public Optional<Long> findByDedupeKey(Connection connection, JobSpec spec) throws SQLException {
        return sql.get("find_by_dedupe_key").on(connection)
                .set("queue", spec.queue())
                .set("dedupe_key", spec.dedupeKey())
                .first(row -> row.getLong("id"));
    }

    public record ExistingJob(long id, boolean sameWork) {
    }
}
