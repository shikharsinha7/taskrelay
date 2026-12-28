package io.github.shikharsinha7.taskrelay.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.PermanentFailure;
import io.github.shikharsinha7.taskrelay.background.Purge;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents.Outcome;
import io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleAdmin;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleSettings;
import io.github.shikharsinha7.taskrelay.schedule.Scheduler;
import io.github.shikharsinha7.taskrelay.support.Counts;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestCron;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

/** Whoever counts what they hear has to come to the numbers in the database, and can't do any harm. */
@Timeout(60)
class QueueEventsTest {

    private TestDatabase database;
    private HikariDataSource pool;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(10);
        pool = new HikariDataSource(config);
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    /** One worker, jobs that end in every way there is, and nobody is killed. Then nothing gets lost between the database and the counter. */
    @Test
    void withoutAKillTheCountsAreThoseOfTheDatabase() throws Exception {
        for (int i = 0; i < 20; i++) {
            queue.enqueue(Map.of("type", "succeeds"));
        }
        for (int i = 0; i < 3; i++) {
            queue.enqueue(Map.of("type", "fails_once"));
            queue.enqueue(Map.of("type", "fails", "max_attempts", 1));
            queue.enqueue(Map.of("type", "gives_up"));
        }
        long unknown = queue.enqueue(Map.of("type", "from_the_future"));
        queue.enqueue(Map.of("type", "hangs", "max_attempts", 1));
        queue.execute("UPDATE jobs SET run_at = now() - interval '90 seconds' WHERE type = 'succeeds'");
        Counts counts = new Counts();
        try (Worker _ = worker(counts).start()) {
            await().untilAsserted(() -> {
                queue.execute("UPDATE jobs SET run_at = now() WHERE type = 'fails_once' AND status = 'queued' AND run_at > now()");
                assertThat(queue.rows("SELECT id FROM jobs WHERE finished_at IS NULL")).extracting(row -> row.number("id")).containsExactly(unknown);
            });
        }

        Map<String, Long> attempts = Map.of("succeeded", inDatabase("job_attempts WHERE outcome = 'succeeded'"),
                "failed", inDatabase("job_attempts WHERE outcome = 'failed'"), "died", inDatabase("jobs WHERE status = 'dead'"));
        assertThat(attempts).isEqualTo(Map.of("succeeded", 23L, "failed", 10L, "died", 7L));
        assertThat(counts.all()).isEqualTo(Map.of("succeeded", 23L, "failed", 10L, "died", 7L, "over limit", 1L,
                "released", 1L, "unknown type", 1L, "claimed", 34L));
        assertThat(counts.longestWait()).as("by the database's clock").isBetween(Duration.ofSeconds(90), Duration.ofSeconds(150));
        assertThat(counts.longestRun()).as("the one that hung").isBetween(Duration.ofMillis(300), Duration.ofSeconds(5));
    }

    /** A counter that is ahead of the database would count what a rollback takes back. */
    @Test
    void nothingIsToldBeforeItIsCommitted() throws Exception {
        for (int i = 0; i < 20; i++) {
            queue.enqueue(Map.of("type", i % 2 == 0 ? "succeeds" : "sql"));
            queue.enqueue(Map.of("type", "gives_up"));
        }
        List<String> tooEarly = new CopyOnWriteArrayList<>();
        AtomicBoolean heard = new AtomicBoolean();
        QueueEvents looks = new QueueEvents() {
            private int succeeded;
            private int died;

            @Override
            public synchronized void attemptEnded(String name, String type, Outcome outcome, Duration ran) {
                heard.set(true);
                if (outcome == Outcome.SUCCEEDED) {
                    check(++succeeded, "job_attempts WHERE outcome = 'succeeded'");
                }
            }

            @Override
            public synchronized void died(String name, String type) {
                check(++died, "jobs WHERE status = 'dead'");
            }

            private void check(int counted, String where) {
                try {
                    if (inDatabase(where) < counted) {
                        tooEarly.add(counted + " of " + where);
                    }
                } catch (SQLException e) {
                    tooEarly.add(e.toString());
                }
            }
        };
        try (Worker _ = worker(looks).transactionalHandler("sql", (job, transaction) -> TestQueue.execute(transaction, "SELECT 1")).start()) {
            await().untilAsserted(() -> assertThat(inDatabase("jobs WHERE finished_at IS NULL")).isZero());
        }

        assertThat(heard).isTrue();
        assertThat(tooEarly).isEmpty();
    }

    /** The commit went through, but the worker never heard of it. So the database knows of one success more than the counter. It can't be helped. */
    @Test
    void aSuccessThatTheWorkerNeverHearsOfIsNotCounted() throws Exception {
        long id = queue.enqueue(Map.of("type", "sql"));
        AtomicBoolean lost = new AtomicBoolean();
        DataSource losesOneAnswer = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return Hooks.afterCommit(database.connect(), () -> {
                    if (lost.compareAndSet(false, true)) {
                        throw new SQLException("planted: connection reset", "08006");
                    }
                    return null;
                });
            }
        };
        Counts counts = new Counts();
        try (Worker _ = Worker.on(losesOneAnswer).queues(queue.name()).events(counts)
                .transactionalHandler("sql", (job, transaction) -> TestQueue.execute(transaction, "SELECT 1")).start()) {
            await().untilAsserted(() -> assertThat(counts.of("fenced fail")).isEqualTo(1));
        }

        assertThat(queue.status(id)).isEqualTo("succeeded");
        assertThat(counts.all()).isEqualTo(Map.of("claimed", 1L, "fenced fail", 1L));
    }

    @Test
    void whatTheReaperTakesBackIsCountedAndSoIsTheZombie() throws Exception {
        queue.setLeaseSeconds(1);
        long retried = queue.enqueue(Map.of("type", "ignores"));
        long dies = queue.enqueue(Map.of("type", "lost", "max_attempts", 1));
        CountDownLatch end = new CountDownLatch(1);
        Counts worker = new Counts();
        Counts reaper = new Counts();
        try (Worker _ = worker(worker).reapEvery(Duration.ofMinutes(5)).handler("ignores", Duration.ofMillis(200), job -> ignoreUntil(end))
                .handler("lost", job -> Thread.sleep(60_000)).start()) {
            await().untilAsserted(() -> assertThat(inDatabase("jobs WHERE status = 'running'")).isEqualTo(2));
            queue.expireLease(dies);
            try (Reaper _ = Reaper.start(database.dataSource(), Duration.ofMillis(50), reaper)) {
                await().untilAsserted(() -> assertThat(reaper.all()).isEqualTo(Map.of("lease expired", 2L, "died", 1L)));
            }
            await().untilAsserted(() -> assertThat(worker.of("fenced heartbeat") + worker.of("fenced fail")).as("the one that was interrupted").isPositive());
            end.countDown();
            await().untilAsserted(() -> assertThat(worker.of("fenced complete")).isEqualTo(1));
        }

        assertThat(worker.of("over limit")).isEqualTo(1);
        assertThat(worker.of("succeeded") + worker.of("failed")).as("nobody has written anything").isZero();
        assertThat(queue.job(retried).number("attempts")).isEqualTo(1);
        assertThat(inDatabase("job_attempts WHERE outcome = 'fenced'")).as("in the end both came back").isEqualTo(2);
    }

    @Test
    void aScheduleIsCountedByWhatIsWrittenDown() throws Exception {
        Counts counts = new Counts();
        ScheduleAdmin admin = new ScheduleAdmin(pool, new TestCron(), counts);
        long id = admin.create(ScheduleSettings.builder().name("s").cronExpr("every PT1H").queue(queue.name()).jobType("t")
                .missedRunPolicy(MissedRunPolicy.CATCH_UP).catchUpLimit(3).build()).id();
        admin.trigger(id);
        while (admin.trigger(id).deduplicated()) {
            // in the same second it's the same run, and that isn't counted
        }
        assertThat(counts.all()).isEqualTo(Map.of("schedule ran", 2L));

        queue.execute("UPDATE schedules SET next_run_at = date_trunc('hour', now()) - interval '9 hours'");
        try (Scheduler _ = Scheduler.start(pool, new TestCron(), counts)) {
            await().untilAsserted(() -> assertThat(counts.of("schedule ran")).isEqualTo(5));
        }

        assertThat(counts.all()).isEqualTo(Map.of("schedule ran", 5L, "schedule skipped", 1L));
        assertThat(inDatabase("schedule_runs WHERE outcome = 'ENQUEUED'")).isEqualTo(5);
        assertThat(inDatabase("schedule_runs WHERE outcome = 'SKIPPED_MISSED'")).isEqualTo(1);
    }

    /** The step does everything but the last statement, and then it's rolled back. The next one does it again, and only that one counts. */
    @Test
    void aStepOfTheSchedulerThatIsRolledBackCountsForNothing() throws Exception {
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, missed_run_policy, catch_up_limit, next_run_at)"
                + " VALUES ('s', 'every PT1H', ?, 't', 'CATCH_UP', 3, date_trunc('hour', now()) - interval '9 hours')", queue.name());
        AtomicBoolean failed = new AtomicBoolean();
        Counts counts = new Counts();
        try (Scheduler _ = Scheduler.start(Hooks.before("schedule_advance", database, () -> {
            if (failed.compareAndSet(false, true)) {
                throw new SQLException("planted");
            }
            return null;
        }), new TestCron(), counts)) {
            await().untilAsserted(() -> assertThat(inDatabase("schedule_runs")).isEqualTo(4));
            await().untilAsserted(() -> assertThat(counts.all()).hasSize(2));
        }

        assertThat(failed).isTrue();
        assertThat(counts.all()).isEqualTo(Map.of("schedule ran", 3L, "schedule skipped", 1L));
    }

    @Test
    void whatThePurgeDeletesIsCounted() throws Exception {
        queue.execute("INSERT INTO jobs (queue, type, status, finished_at) SELECT ?, 't', 'succeeded', now() - interval '1 day' FROM generate_series(1, 7)",
                queue.name());
        queue.execute("INSERT INTO workers (id, queues, last_heartbeat_at) VALUES ('gone', '{x}', now() - interval '2 days')");
        queue.execute("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES ('s', 'x', ?, 't', now() + interval '1 day')", queue.name());
        queue.execute("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome) SELECT id, now() - n * interval '1 hour', 'ENQUEUED'"
                + " FROM schedules, generate_series(1, 103) AS n");
        Counts counts = new Counts();
        try (Purge _ = Purge.start(pool, Duration.ofHours(1), Duration.ofHours(1), Duration.ofMinutes(10), counts)) {
            await().untilAsserted(() -> assertThat(counts.of("purged workers")).isEqualTo(1));
        }

        assertThat(counts.all()).isEqualTo(Map.of("purged jobs", 7L, "purged runs", 3L, "purged workers", 1L));
    }

    /** Its methods are written by hand. If one were missing, its calls would go nowhere, because the interface's own method does nothing. */
    @Test
    void theGuardPassesOnEveryCallAsItIs() throws Exception {
        List<String> heard = new ArrayList<>();
        QueueEvents guard = Guarded.of((QueueEvents) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {QueueEvents.class},
                (proxy, method, arguments) -> {
                    heard.add(method.getName() + Arrays.toString(arguments));
                    return null;
                }));
        List<String> told = new ArrayList<>();
        for (Method method : QueueEvents.class.getDeclaredMethods()) {
            if (method.isDefault()) {
                Object[] arguments = new Object[method.getParameterCount()];
                for (int i = 0; i < arguments.length; i++) {
                    Class<?> type = method.getParameterTypes()[i];
                    arguments[i] = type == String.class ? "text " + i : type == int.class ? i : type == Duration.class ? Duration.ofSeconds(i) : type.getEnumConstants()[1];
                }
                method.invoke(guard, arguments);
                told.add(method.getName() + (arguments.length == 0 ? "null" : Arrays.toString(arguments)));
            }
        }

        assertThat(heard).hasSize(12).isEqualTo(told);
    }

    /** Every call throws, on every thread the queue has. */
    @Test
    void ifTheCounterIsBrokenNoJobSuffers() throws Exception {
        List<String> called = new CopyOnWriteArrayList<>();
        QueueEvents broken = (QueueEvents) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {QueueEvents.class},
                (proxy, method, arguments) -> {
                    called.add(method.getName());
                    throw called.size() % 2 == 0 ? new IllegalStateException("planted") : new StackOverflowError("planted");
                });
        long succeeds = queue.enqueue(Map.of("type", "succeeds", "serialization_key", "k"));
        long fails = queue.enqueue(Map.of("type", "fails", "max_attempts", 1));
        long hangs = queue.enqueue(Map.of("type", "hangs", "max_attempts", 1));
        long unknown = queue.enqueue(Map.of("type", "from_the_future"));
        long lost = queue.enqueue(Map.of("type", "elsewhere"));
        queue.execute("UPDATE jobs SET status = 'running', attempts = 1, lease_token = gen_random_uuid(), worker_id = 'gone',"
                + " lease_until = now() - interval '1 second' WHERE id = ?", lost);
        try (Worker _ = worker(broken).reapEvery(Duration.ofMillis(100)).start()) {
            await().untilAsserted(() -> assertThat(List.of(queue.status(succeeds), queue.status(fails), queue.status(hangs), queue.status(lost)))
                    .containsExactly("succeeded", "dead", "dead", "queued"));
            await().untilAsserted(() -> assertThat(queue.job(unknown).time("run_at")).as("given back").isAfter(queue.job(unknown).time("created_at").plusSeconds(20)));
        }

        assertThat(called).contains("claimTook", "claimed", "attemptEnded", "died", "leaseExpired", "overLimit", "unknownType");
    }

    // ---- helpers

    private Worker.Builder worker(QueueEvents events) {
        Map<Long, Boolean> failedBefore = new ConcurrentHashMap<>();
        return Worker.on(pool).queues(queue.name()).slots(4).events(events).shutdownGrace(Duration.ZERO)
                .handler("succeeds", job -> { })
                .handler("fails_once", job -> {
                    if (failedBefore.put(job.jobId(), true) == null) {
                        throw new IllegalStateException("planted");
                    }
                })
                .handler("fails", job -> {
                    throw new IllegalStateException("planted");
                })
                .handler("gives_up", job -> {
                    throw new PermanentFailure("planted");
                })
                .handler("hangs", Duration.ofMillis(300), job -> Thread.sleep(60_000));
    }

    private static void ignoreUntil(CountDownLatch end) {
        for (int i = 0; i < 40 && end.getCount() > 0; i++) {
            try {
                end.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // that's what it does
            }
        }
    }

    private long inDatabase(String where) throws SQLException {
        try (Connection connection = database.connect(); var rows = connection.createStatement().executeQuery("SELECT count(*) FROM " + where)) {
            rows.next();
            return rows.getLong(1);
        }
    }
}
