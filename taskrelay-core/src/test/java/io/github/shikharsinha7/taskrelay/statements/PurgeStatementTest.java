package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the purge deletes, and above all what it doesn't. Its statements work on whole tables, so each test has a database of its own. */
@Timeout(60)
class PurgeStatementTest {

    private static final int WEEK = 7 * 86_400;

    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        queue.execute("SET lock_timeout = '10s'");
    }

    // ---- jobs

    @Test
    void onlyOldSucceededAndCancelledJobsAreDeleted() throws SQLException {
        long oldSuccess = finished("succeeded", 8);
        long oldCancelled = finished("cancelled", 8);
        long recent = finished("succeeded", 6);
        long oldDead = finished("dead", 400);
        long waiting = queue.enqueue();

        assertThat(find(null, 100)).containsExactly(oldSuccess, oldCancelled);
        assertThat(purge(oldSuccess, oldCancelled, recent, oldDead, waiting)).as("it looks again, whatever it's told").isEqualTo("2 deleted, 0 in use: null");

        assertThat(jobs()).containsExactly(recent, oldDead, waiting);
    }

    @Test
    void theOldestComeFirstAndTheNextBatchGoesOnAfterTheLast() throws SQLException {
        long newest = finished("succeeded", 10);
        long oldest = finished("succeeded", 30);
        long second = finished("succeeded", 20);
        long atTheSameTime = queue.row("INSERT INTO jobs (queue, type, status, finished_at) SELECT queue, type, status, finished_at FROM jobs"
                + " WHERE id = ? RETURNING id", second).number("id");

        assertThat(find(null, 2)).containsExactly(oldest, second);
        assertThat(find(second, 2)).containsExactly(atTheSameTime, newest);
        assertThat(find(newest, 2)).isEmpty();
    }

    /** scripts/verify.sql relies on that: no job that finished later than this was purged. */
    @Test
    void itWritesDownHowManyThereWereAndHowFarItHasCome() throws SQLException {
        long first = finished("succeeded", 30);
        long second = finished("cancelled", 10);
        long third = finished("succeeded", 20);
        Instant latest = queue.job(second).time("finished_at");
        long recent = finished("succeeded", 1);

        purge(recent);
        assertThat(queue.rows("SELECT * FROM purged_jobs")).as("nothing was deleted").isEmpty();
        purge(first, second);
        purge(third);

        Row today = queue.row("SELECT *, day = (now() AT TIME ZONE 'UTC')::date AS is_today FROM purged_jobs");
        assertThat(today.number("jobs")).isEqualTo(3);
        assertThat(today.time("newest_finished_at")).as("the third is older").isEqualTo(latest);
        assertThat(today.get("is_today")).isEqualTo(true);
    }

    /** The second one steps over what the first one has locked. It waits for a moment only to write down its own number. */
    @Test
    void twoNodesPurgingAtOnceDeleteEachJobOnce() throws Exception {
        long first = finished("succeeded", 30);
        long second = finished("succeeded", 20);
        try (Connection other = queue.connect(); Connection node = queue.connect()) {
            TestQueue.execute(node, "SET lock_timeout = '10s'");
            other.setAutoCommit(false);
            assertThat(purge(other, first)).startsWith("1 deleted");

            CompletableFuture<String> both = CompletableFuture.supplyAsync(() -> {
                try {
                    return purge(node, first, second);
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            });
            queue.waitUntilBlocked(node);
            other.commit();

            assertThat(both.get()).startsWith("1 deleted");
        }
        assertThat(jobs()).isEmpty();
        assertThat(queue.row("SELECT jobs FROM purged_jobs").number("jobs")).isEqualTo(2);
    }

    /** Somebody is just writing down something about the job, with a foreign key. The next round finds it free, or in use. */
    @Test
    void aJobThatIsLockedIsSteppedOver() throws SQLException {
        long locked = finished("succeeded", 30);
        long free = finished("succeeded", 20);
        try (Connection other = queue.connect(); Connection node = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "SELECT 1 FROM jobs WHERE id = ? FOR KEY SHARE", locked);
            TestQueue.execute(node, "SET lock_timeout = '1s'");

            assertThat(purge(node, locked, free)).startsWith("1 deleted");
            other.rollback();
        }
        assertThat(jobs()).containsExactly(locked);
    }

    /** Somebody else's table, and nobody has told PostgreSQL what to do about it when the job is deleted. */
    @Test
    void aJobThatAnotherTableNeedsIsLeftOutAndTheOthersAreDeleted() throws SQLException {
        long paid = finished("succeeded", 30);
        long paidAndShipped = finished("succeeded", 29);
        long logged = finished("succeeded", 28);
        long free = finished("succeeded", 27);
        queue.execute("CREATE SCHEMA shop");
        queue.execute("CREATE TABLE shop.\"Paid Orders\" (\"Job\" BIGINT REFERENCES jobs (id))");
        queue.execute("CREATE TABLE shipped (day DATE, job_id BIGINT REFERENCES jobs (id) ON DELETE RESTRICT) PARTITION BY RANGE (day)");
        queue.execute("CREATE TABLE shipped_1 PARTITION OF shipped FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')");
        queue.execute("CREATE TABLE log (job_id BIGINT REFERENCES jobs (id) ON DELETE CASCADE, line BIGINT REFERENCES jobs (id) ON DELETE SET NULL)");
        queue.execute("INSERT INTO shop.\"Paid Orders\" VALUES (?), (?), (?), (NULL)", paid, paid, paidAndShipped);
        queue.execute("INSERT INTO shipped VALUES ('2026-05-05', ?)", paidAndShipped);
        queue.execute("INSERT INTO log VALUES (?, ?)", logged, free);

        assertThat(purge(paid, paidAndShipped, logged, free)).isEqualTo("2 deleted, 2 in use: shipped, shop.\"Paid Orders\"");

        assertThat(jobs()).containsExactly(paid, paidAndShipped);
        queue.execute("DELETE FROM shop.\"Paid Orders\"");
        assertThat(purge(paid, paidAndShipped)).isEqualTo("1 deleted, 1 in use: shipped");
    }

    // ---- runs of schedules

    @Test
    void oldRunsAreDeletedTheOldestFirstAndNoneOfTheNewest() throws SQLException {
        long daily = schedule("daily", "1 day");
        long weekly = schedule("weekly", "1 day");
        for (int days = 1; days <= 12; days++) {
            run(daily, days + " days");
        }
        for (int days = 7; days <= 28; days += 7) {
            run(weekly, days + " days 1 minute");
        }

        assertThat(purgeRuns(2, 3)).as("a batch").isEqualTo(3);
        assertThat(ages(daily)).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9);
        assertThat(purgeRuns(2, 100)).isEqualTo(5);

        assertThat(ages(daily)).as("a week").containsExactly(1, 2, 3, 4, 5, 6);
        assertThat(ages(weekly)).as("the newest two, however old").containsExactly(7, 14);
        assertThat(purgeRuns(2, 100)).isZero();
        assertThat(purgeRuns(100, 100)).isZero();
    }

    /** The row is what keeps the due time from being dealt with a second time. Somebody has set next_run_at back by hand, or the schedule is switched off. */
    @Test
    void aRunThatCouldBeDueAgainStays() throws SQLException {
        long moved = schedule("moved", "-20 days");
        for (int days : List.of(19, 20, 21)) {
            run(moved, days + " days");
        }
        queue.execute("UPDATE schedule_runs SET scheduled_for = (SELECT next_run_at FROM schedules WHERE id = ?)"
                + " WHERE scheduled_for::date = (now() - interval '20 days')::date", moved);

        assertThat(purgeRuns(1, 100)).isEqualTo(1);

        assertThat(ages(moved)).containsExactly(19, 20);
    }

    /** A trigger by hand counts for the second it's in, and asks this row whether there was one already. */
    @Test
    void aRunOfTheCurrentSecondStaysEvenIfNothingIsToBeKept() throws SQLException {
        long id = schedule("triggered", "1 day");
        try (Connection oneMoment = queue.connect()) {
            oneMoment.setAutoCommit(false); // so that now() is the same for all of it
            TestQueue.execute(oneMoment, "INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome) SELECT ?, date_trunc('second', now()) + s * interval '1 second',"
                    + " 'ENQUEUED' FROM generate_series(-2, 1) AS s", id);

            int deleted = queue.sql(oneMoment, "purge_runs").set("keep_seconds", 0).set("newest", 1).set("limit", 100).update();

            assertThat(deleted).as("the two seconds before").isEqualTo(2);
            oneMoment.rollback();
        }
    }

    @Test
    void aGapIsAsOldAsItsLastDueTime() throws SQLException {
        long id = schedule("behind", "1 day");
        run(id, "1 day");
        run(id, "30 days");
        run(id, "40 days");
        queue.execute("UPDATE schedule_runs SET outcome = 'SKIPPED_MISSED', skipped_to = scheduled_for + interval '25 days'"
                + " WHERE scheduled_for < now() - interval '25 days'");

        assertThat(purgeRuns(1, 100)).isEqualTo(1);

        assertThat(ages(id)).as("the one that began 30 days ago went on until 5 days ago").containsExactly(1, 30);
    }

    @Test
    void aRunThatIsLockedIsSteppedOver() throws SQLException {
        long id = schedule("locked", "1 day");
        for (int days : List.of(1, 20, 30)) {
            run(id, days + " days");
        }
        try (Connection other = queue.connect()) {
            other.setAutoCommit(false);
            TestQueue.execute(other, "SELECT 1 FROM schedule_runs WHERE scheduled_for < now() - interval '25 days' FOR UPDATE");
            queue.execute("SET lock_timeout = '1s'");

            assertThat(purgeRuns(1, 100)).isEqualTo(1);
            other.rollback();
        }
        assertThat(ages(id)).containsExactly(1, 30);
    }

    // ---- workers

    @Test
    void workersThatAreLongGoneAreDeleted() throws SQLException {
        for (String worker : List.of("alive", "killed", "stopped", "stopped_today")) {
            queue.sql("worker_beat").set("worker_id", worker).set("queues", new String[] {"default"}).update();
        }
        queue.sql("worker_stop").set("worker_id", "stopped").update();
        queue.sql("worker_stop").set("worker_id", "stopped_today").update();
        queue.execute("UPDATE workers SET last_heartbeat_at = now() - interval '25 hours' WHERE id IN ('killed', 'stopped')");

        assertThat(queue.sql("purge_workers").set("keep_seconds", 86_400).update()).isEqualTo(2);

        assertThat(queue.rows("SELECT id FROM workers ORDER BY id")).extracting(row -> row.text("id")).containsExactly("alive", "stopped_today");
    }

    // ---- helpers

    private List<Long> find(Long after, int limit) throws SQLException {
        return queue.sql("find_finished").set("keep_seconds", WEEK).set("after", after == null ? null : queue.job(after).time("finished_at"))
                .set("after_id", after == null ? 0 : after).set("limit", limit).list(row -> row.getLong("id"));
    }

    private String purge(long... ids) throws SQLException {
        try (Connection connection = queue.connect()) {
            return purge(connection, ids);
        }
    }

    private String purge(Connection connection, long... ids) throws SQLException {
        return queue.sql(connection, "purge_finished").set("ids", LongStream.of(ids).boxed().toArray(Long[]::new))
                .set("keep_seconds", WEEK)
                .first(row -> row.getInt("deleted") + " deleted, " + row.getInt("in_use") + " in use: " + row.getString("used_by")).orElseThrow();
    }

    private long finished(String status, int daysAgo) throws SQLException {
        return queue.row("INSERT INTO jobs (queue, type, status, finished_at, last_error)"
                + " VALUES (?, 't', ?, now() - make_interval(days => ?), 'x') RETURNING id",
                queue.name(), status, daysAgo).number("id");
    }

    private List<Long> jobs() throws SQLException {
        return queue.rows("SELECT id FROM jobs ORDER BY id").stream().map(row -> row.number("id")).toList();
    }

    private long schedule(String name, String nextRunIn) throws SQLException {
        return queue.row("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES (?, 'x', ?, 't', now() + ?::interval) RETURNING id",
                name, queue.name(), nextRunIn).number("id");
    }

    private void run(long schedule, String ago) throws SQLException {
        queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome) VALUES (?, now() - ?::interval, 'ENQUEUED')", schedule, ago);
    }

    private int purgeRuns(int newest, int limit) throws SQLException {
        return queue.sql("purge_runs").set("keep_seconds", WEEK).set("newest", newest).set("limit", limit).update();
    }

    /** In days, the newest first. */
    private List<Integer> ages(long schedule) throws SQLException {
        return queue.rows("SELECT round(extract(epoch FROM now() - scheduled_for) / 86400)::int AS age FROM schedule_runs WHERE schedule_id = ? ORDER BY 1",
                schedule).stream().map(row -> (int) row.number("age")).toList();
    }
}
