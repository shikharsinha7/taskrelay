package io.github.shikharsinha7.taskrelay.background;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Rounds of the purge, taken step by step. All jobs here have finished long ago, unless a test says something else. */
@Timeout(60)
class PurgeTest {

    private static final Duration WEEK = Duration.ofDays(7);
    private static final Duration INTERVAL = Duration.ofMinutes(10);

    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    /** The purge gets the same one for every step, because opening it takes longer than the step. */
    @AutoClose
    private Connection connection;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        connection = database.connect();
    }

    /** With a rest after each batch it would delete eight jobs per second, and the queue does hundreds. */
    @Test
    void afterAFullBatchItGoesOnAtOnceUntilNothingIsLeft() throws SQLException {
        List<Long> jobs = jobs(5);
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES ('s', 'x', ?, 't', now())", queue.name());
        queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome)"
                + " SELECT id, now() - n * interval '1 day', 'ENQUEUED' FROM schedules, generate_series(1, ?) AS n", Purge.RUNS_KEPT + 3);
        queue.execute("INSERT INTO workers (id, queues, last_heartbeat_at) VALUES ('gone', '{x}', now() - interval '2 days'), ('here', '{x}', now())");
        Purge purge = purge(2);

        assertThat(purge.step()).isZero();
        assertThat(left()).containsExactlyElementsOf(jobs.subList(2, 5));
        assertThat(purge.step()).isZero();
        assertThat(purge.step()).as("not full, and now the runs").isZero();
        assertThat(left()).isEmpty();
        assertThat(purge.step()).isZero();
        assertThat(purge.step()).as("not full, and now the workers").isZero();
        assertThat(queue.row("SELECT count(*) AS n FROM schedule_runs").number("n")).isEqualTo(Purge.RUNS_KEPT);
        assertThat(purge.step()).as("the end of the round").isEqualTo(INTERVAL);
        assertThat(queue.rows("SELECT id FROM workers")).hasSize(1);

        jobs(1);
        assertThat(round(purge)).as("the next one begins from the start").isEmpty();
    }

    /** It's forgotten with its job. So the time to keep jobs is also how long a repeated request is recognised. */
    @Test
    void aRepeatedRequestIsRecognisedUntilItsJobIsPurged() throws SQLException {
        JobClient client = new JobClient(database.dataSource());
        JobSpec request = JobSpec.of("t").queue(queue.name()).enqueueKey("order-42").build();
        long first = client.enqueue(request).jobId();
        queue.execute("UPDATE jobs SET status = 'cancelled', finished_at = now() - interval '6 days'");
        Purge purge = purge(100);

        assertThat(round(purge)).containsExactly(first);
        assertThat(client.enqueue(request).jobId()).isEqualTo(first);

        queue.execute("UPDATE jobs SET finished_at = now() - interval '8 days'");
        assertThat(round(purge)).isEmpty();
        assertThat(client.enqueue(request).deduplicated()).as("a new job").isFalse();
    }

    // ---- jobs that can't be deleted

    @Test
    void aJobThatAnotherTableNeedsStopsNobodyElse() throws SQLException {
        List<Long> jobs = jobs(7);
        queue.execute("CREATE TABLE receipts (job_id BIGINT REFERENCES jobs (id))");
        queue.execute("INSERT INTO receipts VALUES (?), (?)", jobs.get(0), jobs.get(3));
        Purge purge = purge(3);

        assertThat(round(purge)).containsExactly(jobs.get(0), jobs.get(3));
        assertThat(purge.kept()).isEqualTo(new Purge.Kept(2, 0, "used by receipts"));
        assertThat(round(purge)).as("and again").hasSize(2);
        assertThat(purge.kept().jobs()).as("not added up").isEqualTo(2);

        queue.execute("DELETE FROM receipts");
        assertThat(round(purge)).isEmpty();
        assertThat(purge.kept()).isEqualTo(new Purge.Kept(0, 0, null));
    }

    /** A trigger here, but it could be anything that nobody has thought of. The batches get smaller until the job is alone, and then larger again. */
    @Test
    void aJobThatTheDatabaseRefusesToDeleteStopsNobodyElseEither() throws SQLException {
        List<Long> jobs = jobs(200);
        long protectedJob = jobs.get(17);
        queue.execute("CREATE FUNCTION keep_it() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'planted: this one stays'; END $$");
        queue.execute("CREATE TRIGGER keep_it BEFORE DELETE ON jobs FOR EACH ROW WHEN (OLD.id = " + protectedJob + ") EXECUTE FUNCTION keep_it()");
        Purge purge = purge(16);

        assertThat(round(purge)).containsExactly(protectedJob);

        assertThat(purge.kept().refused()).isEqualTo(1);
        assertThat(purge.kept().because()).startsWith("job " + protectedJob + ": ").contains("planted: this one stays");
        queue.execute("DROP TRIGGER keep_it ON jobs");
        assertThat(round(purge)).as("the next round tries it again").isEmpty();
        assertThat(purge.kept().jobs()).isZero();
    }

    /** Somebody has locked a row that would go with the third job. No statement waits for that longer than its limit, which is one second here. */
    @Test
    void whatTakesTooLongIsLeftForTheNextRound() throws SQLException {
        List<Long> jobs = jobs(4);
        queue.execute("CREATE TABLE lines (job_id BIGINT REFERENCES jobs (id) ON DELETE CASCADE)");
        queue.execute("INSERT INTO lines VALUES (?)", jobs.get(2));
        Purge purge = new Purge(new QueueDatabase(database.dataSource(), new Statements(), Duration.ofSeconds(1)), WEEK, WEEK, INTERVAL, 4, QueueEvents.NONE);
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "UPDATE lines SET job_id = job_id");

            assertThat(round(purge, 20)).containsExactly(jobs.get(2));
            other.rollback();
        }

        assertThat(round(purge)).isEmpty();
    }

    /** Each of them costs a statement that fails, and a line in PostgreSQL's log. */
    @Test
    void ifTheDatabaseRefusesAThousandJobsTheRoundEnds() throws SQLException {
        jobs(1100);
        queue.execute("CREATE FUNCTION keep_all() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'planted'; END $$");
        queue.execute("CREATE TRIGGER keep_all BEFORE DELETE ON jobs FOR EACH ROW EXECUTE FUNCTION keep_all()");
        Purge purge = purge(1);

        round(purge, 1100);

        assertThat(purge.kept().refused()).isEqualTo(1000);
    }

    // ---- when the purge itself fails

    /** And no job is to blame for an error that would come with any other job as well. */
    @Test
    void ifOneKindOfRowCannotBeDeletedTheOthersAreAllTheSame() throws SQLException {
        jobs(1);
        for (Statements broken : List.of(
                BrokenSql.replacing("find_finished", "SELECT 1 / 0 AS id FROM jobs WHERE :keep_seconds > :after_id AND :after::text IS NULL LIMIT :limit;"),
                BrokenSql.replacing("purge_finished", "SELECT 1 / 0 AS deleted WHERE :keep_seconds > 0 AND 0 <> ALL (:ids);"))) {
            queue.execute("INSERT INTO workers (id, queues, last_heartbeat_at) VALUES ('gone', '{x}', now() - interval '2 days')");
            Purge purge = new Purge(new QueueDatabase(database.dataSource(), broken, QueueDatabase.DEFAULT_LIMIT), WEEK, WEEK, INTERVAL, 100, QueueEvents.NONE);

            assertThat(round(purge)).hasSize(1);

            assertThat(purge.kept().jobs()).isZero();
            assertThat(queue.rows("SELECT id FROM workers")).isEmpty();
        }
    }

    // ---- as a program uses it

    @Test
    void itBeginsAtOnceAndEndsWhenItIsClosed() throws SQLException {
        jobs(3);
        try (Purge _ = Purge.start(database.dataSource(), WEEK, WEEK, Duration.ofMillis(50))) {
            await().untilAsserted(() -> assertThat(left()).isEmpty());
            jobs(1);
            await().untilAsserted(() -> assertThat(left()).as("another round").isEmpty());
        }
        List<Long> later = jobs(1);
        await().during(Duration.ofMillis(300)).untilAsserted(() -> assertThat(left()).isEqualTo(later));
    }

    @Test
    void nothingCanBeDeletedSoonerThanAMinuteAfterItsEnd() {
        Duration tooShort = Duration.ofSeconds(59);
        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> Purge.start(database.dataSource(), tooShort, WEEK, INTERVAL));
        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> Purge.start(database.dataSource(), WEEK, tooShort, INTERVAL));
        Purge.start(database.dataSource(), Duration.ofMinutes(1), Duration.ofMinutes(1), INTERVAL).close();
    }

    // ---- helpers

    private Purge purge(int rowsPerBatch) {
        return new Purge(new QueueDatabase(database.dataSource(Hooks.withoutClose(connection))), WEEK, Duration.ofDays(60), INTERVAL, rowsPerBatch, QueueEvents.NONE);
    }

    /** Steps until it wants to rest. Returns the finished jobs that are left. */
    private List<Long> round(Purge purge) throws SQLException {
        return round(purge, 100);
    }

    private List<Long> round(Purge purge, int mostSteps) throws SQLException {
        for (int steps = 0; purge.step().isZero(); steps++) {
            assertThat(steps).as("a round that never ends").isLessThan(mostSteps);
        }
        return left();
    }

    /** The first one is the oldest. */
    private List<Long> jobs(int count) throws SQLException {
        return queue.rows("INSERT INTO jobs (queue, type, status, finished_at) SELECT ?, 't', 'succeeded', now() - interval '30 days' + n * interval '1 minute'"
                + " FROM generate_series(1, ?) AS n RETURNING id", queue.name(), count).stream().map(row -> row.number("id")).toList();
    }

    private List<Long> left() throws SQLException {
        return queue.rows("SELECT id FROM jobs WHERE finished_at IS NOT NULL ORDER BY finished_at").stream().map(row -> row.number("id")).toList();
    }
}
