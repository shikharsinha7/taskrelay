package io.github.shikharsinha7.taskrelay.support;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.Query;
import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.postgresql.PGConnection;

/**
 * A queue for one test: its own name, so tests in one database never see each other's jobs, and its own connection. It
 * runs the real statements ({@link #sql}) and, for looking around and for setting up odd states, any SQL at all.
 */
public final class TestQueue implements AutoCloseable {

    private static final SqlFile STATEMENTS = SqlFile.load("statements.sql");
    private static final Set<String> STATEMENTS_RUN = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger NEXT = new AtomicInteger(1);

    private final TestDatabase database;
    private final Connection connection;
    private final String name;

    private TestQueue(TestDatabase database, Connection connection, String name) {
        this.database = database;
        this.connection = connection;
        this.name = name;
    }

    /** 20 attempts and a 30 s lease, the defaults. Long enough that a slow machine can't expire one by accident. */
    public static TestQueue create(TestDatabase database) throws SQLException {
        return create(database, 20, 30);
    }

    public static TestQueue create(TestDatabase database, int maxAttempts, int leaseSeconds) throws SQLException {
        TestQueue queue = new TestQueue(database, database.connect(), "q_" + NEXT.getAndIncrement());
        queue.execute("INSERT INTO queues (name, max_attempts, lease_seconds) VALUES (?, ?, ?)",
                queue.name, maxAttempts, leaseSeconds);
        return queue;
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }

    public String name() {
        return name;
    }

    /** A second session on the same database, for tests about two workers. The caller closes it. */
    public Connection connect() throws SQLException {
        return database.connect();
    }

    // ---- the queue's own statements

    /** One of the queue's statements, on this test's connection. */
    public Query sql(String statement) {
        return sql(connection, statement);
    }

    public Query sql(Connection on, String statement) {
        STATEMENTS_RUN.add(statement);
        return STATEMENTS.get(statement).on(on);
    }

    /** The statements in the file that no test in this JVM has run so far. */
    public static Set<String> statementsNeverRun() {
        Set<String> names = STATEMENTS.names();
        names.removeAll(STATEMENTS_RUN);
        return names;
    }

    /** Enqueues a plain job. */
    public long enqueue() throws SQLException {
        return enqueue(Map.of());
    }

    /** Enqueues a job with some of the statement's parameters changed from their defaults. */
    public long enqueue(Map<String, Object> changes) throws SQLException {
        return tryEnqueue(connection, changes).orElseThrow();
    }

    /** Empty if a job with one of the keys already exists. */
    public Optional<Long> tryEnqueue(Map<String, Object> changes) throws SQLException {
        return tryEnqueue(connection, changes);
    }

    public Optional<Long> tryEnqueue(Connection on, Map<String, Object> changes) throws SQLException {
        Map<String, Object> values = new HashMap<>(Map.of("queue", name, "type", "test", "payload", "{}",
                "priority", 0, "delay_seconds", 0));
        for (String optional : List.of("run_at", "max_attempts", "dedupe_key", "enqueue_key", "serialization_key")) {
            values.put(optional, null);
        }
        values.putAll(changes);
        Query enqueue = sql(on, "enqueue");
        values.forEach(enqueue::set);
        return enqueue.first(row -> row.getLong("id"));
    }

    /** Claims up to {@code batch} jobs without a serialization key. */
    public List<Claim> claim(String worker, int batch) throws SQLException {
        return claim(connection, worker, batch);
    }

    public List<Claim> claim(Connection on, String worker, int batch) throws SQLException {
        return sql(on, "claim_batch").set("queue", name).set("batch", batch).set("worker_id", worker).list(Claim::of);
    }

    /** For later claims. A lease that has been given keeps its length. */
    public void setLeaseSeconds(int seconds) throws SQLException {
        execute("UPDATE queues SET lease_seconds = ? WHERE name = ?", seconds, name);
    }

    /** Claims the one job the test expects to be ready. */
    public Claim claimOne(String worker) throws SQLException {
        return claim(worker, 1).getFirst();
    }

    public Optional<Claim> claimKeyed(String worker) throws SQLException {
        return claimKeyed(connection, worker);
    }

    public Optional<Claim> claimKeyed(Connection on, String worker) throws SQLException {
        return sql(on, "claim_keyed").set("queue", name).set("worker_id", worker).first(Claim::of);
    }

    /** What a claim gives a worker. */
    public record Claim(long id, String type, String payload, int attempt, int maxAttempts, UUID token) {

        static Claim of(ResultSet row) throws SQLException {
            return new Claim(row.getLong("id"), row.getString("type"), row.getString("payload"),
                    row.getInt("attempts"), row.getInt("max_attempts"), row.getObject("lease_token", UUID.class));
        }
    }

    /** heartbeat, complete, fail and release_lease all start like this: the job, and the token that proves ownership. */
    public Query fenced(String statement, Claim claim) {
        return sql(statement).set("id", claim.id()).set("lease_token", claim.token());
    }

    /** True if the job was still this worker's to complete. Closes the attempt too, as a worker does. */
    public boolean complete(Claim claim) throws SQLException {
        boolean mine = fenced("complete", claim).first(Row::of).isPresent();
        if (mine) {
            fenced("complete_attempt", claim).set("outcome", "succeeded").set("error", null).update();
        }
        return mine;
    }

    /** The job's new status, or empty if it was no longer this worker's to fail. Closes the attempt too. */
    public Optional<String> fail(Claim claim, String error, boolean forceDead) throws SQLException {
        Optional<String> status = fenced("fail", claim).set("error", error).set("force_dead", forceDead)
                .first(row -> row.getString("status"));
        if (status.isPresent()) {
            fenced("complete_attempt", claim).set("outcome", "failed").set("error", error).update();
        }
        return status;
    }

    /**
     * A schedule that enqueues jobs of type "report" into this queue, in the words of {@link TestCron}. Written with SQL, so it can also be one
     * that nobody could create in any other way.
     *
     * @param nextRunAt an SQL expression, such as {@code now() - interval '5 seconds'}
     * @param changes   other columns than their defaults
     */
    public long schedule(String cronExpr, String nextRunAt, Map<String, Object> changes) throws SQLException {
        Map<String, Object> values = new LinkedHashMap<>(Map.of("name", UUID.randomUUID().toString(), "cron_expr", cronExpr, "queue", name,
                "job_type", "report"));
        values.putAll(changes);
        String parameters = values.keySet().stream().map(column -> column.equals("payload") ? "?::jsonb" : "?").collect(Collectors.joining(", "));
        return row("INSERT INTO schedules (" + String.join(", ", values.keySet()) + ", next_run_at) VALUES (" + parameters + ", " + nextRunAt
                + ") RETURNING id", values.values().toArray()).number("id");
    }

    public long schedule(String cronExpr, String nextRunAt) throws SQLException {
        return schedule(cronExpr, nextRunAt, Map.of());
    }

    /** What has been written down about a schedule's due times, oldest first. */
    public List<Row> slots(long schedule) throws SQLException {
        return rows("SELECT * FROM schedule_runs WHERE schedule_id = ? ORDER BY scheduled_for", schedule);
    }

    // ---- looking around and setting up

    public Row job(long id) throws SQLException {
        return row("SELECT * FROM jobs WHERE id = ?", id);
    }

    public String status(long id) throws SQLException {
        return job(id).text("status");
    }

    /** Oldest first. */
    public List<Row> attempts(long jobId) throws SQLException {
        return rows("SELECT * FROM job_attempts WHERE job_id = ? ORDER BY attempt_no", jobId);
    }

    /** Skips a backoff instead of sleeping through it. */
    public void makeReady(long id) throws SQLException {
        execute("UPDATE jobs SET run_at = now() WHERE id = ?", id);
    }

    /** Ends a lease now instead of waiting for it. The job stays running until a reaper finds it. */
    public void expireLease(long id) throws SQLException {
        execute("UPDATE jobs SET lease_until = now() - interval '1 second' WHERE id = ?", id);
    }

    public int execute(String sql, Object... values) throws SQLException {
        return execute(connection, sql, values);
    }

    /** Takes this long whatever happens. Unlike Thread.sleep() it doesn't end when the thread is interrupted. */
    public void sleep(int seconds) throws SQLException {
        execute("SELECT pg_sleep(?)", seconds);
    }

    /** Waits until the server says this connection is waiting for a lock. */
    public void waitUntilBlocked(Connection connection) throws Exception {
        int pid = connection.unwrap(PGConnection.class).getBackendPID();
        Instant deadline = Instant.now().plusSeconds(10);
        while (rows("SELECT 1 FROM pg_stat_activity WHERE pid = ? AND wait_event_type = 'Lock'", pid).isEmpty()) {
            assertThat(Instant.now()).as("the other session never had to wait").isBefore(deadline);
            Thread.sleep(10);
        }
    }

    /** The same for any connection to this database, for a test that doesn't know which one it will be. */
    public void waitUntilSomebodyIsBlocked() throws Exception {
        Instant deadline = Instant.now().plusSeconds(10);
        while (rows("SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").isEmpty()) {
            assertThat(Instant.now()).as("nobody ever had to wait").isBefore(deadline);
            Thread.sleep(10);
        }
    }

    public static int execute(Connection on, String sql, Object... values) throws SQLException {
        try (PreparedStatement statement = prepare(on, sql, values)) {
            statement.execute();
            return statement.getUpdateCount();
        }
    }

    public Row row(String sql, Object... values) throws SQLException {
        return rows(sql, values).getFirst();
    }

    public List<Row> rows(String sql, Object... values) throws SQLException {
        try (PreparedStatement statement = prepare(connection, sql, values); var rows = statement.executeQuery()) {
            List<Row> result = new ArrayList<>();
            while (rows.next()) {
                result.add(Row.of(rows));
            }
            return result;
        }
    }

    private static PreparedStatement prepare(Connection on, String sql, Object... values) throws SQLException {
        PreparedStatement statement = on.prepareStatement(sql);
        for (int i = 0; i < values.length; i++) {
            statement.setObject(i + 1, values[i]);
        }
        return statement;
    }
}
