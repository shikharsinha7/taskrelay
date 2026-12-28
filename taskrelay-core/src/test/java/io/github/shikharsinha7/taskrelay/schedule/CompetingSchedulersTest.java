package io.github.shikharsinha7.taskrelay.schedule;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestCron;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Three schedulers at once, and one that dies in the middle. A due time gets one job, whoever is faster, and what one scheduler has begun and
 * not finished has never happened.
 *
 * <p>In production they look once a second and hardly ever meet. Here they look again and again without a rest, so all of them want every due time
 * in the moment it comes.
 */
@Timeout(60)
class CompetingSchedulersTest {

    private static final int SCHEDULERS = 3;
    private static final int SCHEDULES = 10;

    /** How long ago the schedules were last looked after. More than the grace, so it was an outage. */
    private static final int BEHIND = 120;
    private static final int GRACE = 60;
    private static final int LIMIT = 10;

    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
    }

    /**
     * Ten schedules that fire every second and are two minutes behind. First comes what the policy says about the two minutes, and then they go on.
     * Every second from the first to the last is accounted for, once.
     */
    @ParameterizedTest
    @EnumSource
    void everyDueTimeOnceWhateverThePolicy(MissedRunPolicy policy) throws Exception {
        List<Long> schedules = schedules(policy);
        Instant first = nextRunAt(schedules.getFirst());

        Race race = race(new Statements());

        for (long schedule : schedules) {
            List<Row> slots = queue.slots(schedule);
            Row gap = slots.getFirst();
            assertThat(gap.text("outcome")).isEqualTo("SKIPPED_MISSED");
            assertThat(gap.time("scheduled_for")).isEqualTo(first);
            assertThat(gap.time("skipped_to")).isEqualTo(first.plusSeconds(gap.number("skipped_count") - 1));

            // The first step has decided about the outage, and it knew what time it was. From that follows how many due times run.
            Instant now = gap.time("created_at");
            long due = Duration.between(first, now).toSeconds() + 1;
            long runs = switch (policy) {
                case SKIP_TO_LATEST -> 1;
                case CATCH_UP -> LIMIT;
                case IGNORE -> due - Duration.between(first, now.minusSeconds(GRACE)).plusNanos(999_999_999).toSeconds();
            };
            assertThat(gap.number("skipped_count")).isEqualTo(due - runs);
            assertThat(slots).filteredOn(slot -> slot.time("created_at").equals(now)).as("the first step").hasSize((int) (1 + runs));

            Instant time = gap.time("skipped_to");
            for (Row slot : slots.subList(1, slots.size())) {
                time = time.plusSeconds(1);
                assertThat(slot.time("scheduled_for")).as("no second is missing and none is there twice").isEqualTo(time);
                assertThat(slot.text("outcome")).isEqualTo("ENQUEUED");
            }
            assertThat(nextRunAt(schedule)).isEqualTo(time.plusSeconds(1));
        }
        assertThat(jobsWithoutASlot()).isZero();
        assertThat(slotsWithoutAJob()).isZero();
        assertThat(jobsTooMany()).isZero();
        assertThat(race.stepsOf()).as("each scheduler has done its share").allMatch(steps -> steps >= 3);
        assertThat(race.contended()).as("how often one began to look while another had a schedule locked").isGreaterThan(SCHEDULES);
    }

    /**
     * Two things keep a due time from firing twice: the lock on the schedule's row and the primary key of schedule_runs. Each is enough. Without
     * both, the same race leaves jobs that nobody asked for, and a lot of them, or it would only be luck that the test above is green.
     */
    @ParameterizedTest
    @ValueSource(strings = {"no lock", "no key", "neither"})
    void theLockAndTheKeyAreEachEnoughAndWithoutBothItFiresTwice(String missing) throws Exception {
        schedules(MissedRunPolicy.CATCH_UP);
        if (!missing.equals("no lock")) {
            queue.execute("ALTER TABLE schedule_runs DROP CONSTRAINT schedule_runs_pkey");
        }
        Statements statements = missing.equals("no key") ? new Statements()
                : BrokenSql.replacing("schedule_due", BrokenSql.original("schedule_due").replace("FOR UPDATE SKIP LOCKED", ""));

        Race race = race(statements);

        long tooMany = jobsTooMany();
        System.out.println("three schedulers, " + missing + ": " + tooMany + " jobs too many for " + dueTimesThatRan() + " due times, " + race);
        assertThat(slotsWithoutAJob()).isZero();
        if (missing.equals("neither")) {
            assertThat(tooMany).isGreaterThan(3 * SCHEDULES);
        } else {
            assertThat(tooMany).isZero();
            assertThat(jobsWithoutASlot()).isZero();
        }
    }

    /**
     * The scheduler's connection ends just before one of the things it tells the database, as if its process had been killed there. The step has a
     * gap, two runs and the new due time to write: nine statements and the commit.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
    void aSchedulerThatDiesAnywhereInAStepHasDoneNothing(int call) throws Exception {
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC') - interval '5 days'", Map.of("missed_run_policy", "CATCH_UP",
                "catch_up_limit", 2));
        Instant before = nextRunAt(schedule);
        AtomicBoolean died = new AtomicBoolean();
        Scheduler unlucky = new Scheduler(new QueueDatabase(connections(() -> {
            Connection connection = database.connect();
            int process = connection.unwrap(PGConnection.class).getBackendPID();
            return died.get() ? connection : Hooks.beforeCall(call, connection, () -> {
                died.set(true);
                return queue.row("SELECT pg_terminate_backend(?, 10000)", process); // and waits until it's gone
            });
        })), new TestCron(), QueueEvents.NONE);

        try {
            assertThat(unlucky.step()).isEqualTo(Duration.ZERO);
        } catch (SQLException e) {
            assertThat(call).as("if it dies before it has found a schedule, the error is for the loop").isEqualTo(1);
        }

        assertThat(died).isTrue();
        assertThat(queue.slots(schedule)).isEmpty();
        assertThat(jobs()).isZero();
        assertThat(nextRunAt(schedule)).isEqualTo(before);

        while (unlucky.step().isZero()) {
            // the schedule is stepped over in this round, and then it's its turn again
        }
        while (unlucky.step().isZero()) {
            // now
        }
        assertThat(queue.slots(schedule)).extracting(slot -> slot.text("outcome")).containsExactly("SKIPPED_MISSED", "ENQUEUED", "ENQUEUED");
        assertThat(jobs()).isEqualTo(2);
        assertThat(slotsWithoutAJob()).isZero();
        assertThat(nextRunAt(schedule)).isEqualTo(before.plus(Duration.ofDays(6)));
    }

    /** The commit has gone through and the answer is lost. The scheduler takes it for a failure, and does it again. There is nothing left to do. */
    @Test
    void aSchedulerThatDoesNotHearOfItsCommitDoesNotRepeatTheStep() throws Exception {
        long schedule = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        AtomicInteger commits = new AtomicInteger();
        Scheduler unlucky = new Scheduler(new QueueDatabase(connections(() -> Hooks.afterCommit(database.connect(), () -> {
            if (commits.incrementAndGet() == 1) {
                throw new SQLException("planted", "08006");
            }
            return null;
        }))), new TestCron(), QueueEvents.NONE);

        for (int round = 0; round < 2; round++) {
            while (unlucky.step().isZero()) {
                // and again
            }
        }

        assertThat(commits).hasValueGreaterThan(1);
        assertThat(queue.slots(schedule)).hasSize(1);
        assertThat(jobs()).isEqualTo(1);
    }

    /**
     * A scheduler stops in the middle of a step and isn't dead, for example because its machine has been suspended. Its schedule has to wait, and no
     * other one. In the end PostgreSQL loses patience and ends the transaction (idle_in_transaction_session_timeout). Then somebody else does the
     * step, and when the frozen one wakes up, it's too late for it.
     */
    @Test
    void aFrozenSchedulerHoldsUpItsOwnScheduleAndNoOther() throws Exception {
        long held = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC') - interval '1 day'");
        long other = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        CountDownLatch asleep = new CountDownLatch(1);
        CountDownLatch awake = new CountDownLatch(1);
        Scheduler frozen = new Scheduler(new QueueDatabase(Hooks.before("schedule_advance", database, () -> {
            asleep.countDown();
            return awake.await(30, TimeUnit.SECONDS);
        })), new TestCron(), QueueEvents.NONE);
        Scheduler healthy = new Scheduler(new QueueDatabase(database.dataSource()), new TestCron(), QueueEvents.NONE);

        try (ExecutorService thread = Executors.newSingleThreadExecutor()) {
            Future<Duration> step = thread.submit(frozen::step);
            assertThat(asleep.await(10, TimeUnit.SECONDS)).isTrue();
            while (healthy.step().isZero()) {
                // everything that isn't locked
            }
            assertThat(queue.slots(other)).hasSize(1);
            assertThat(queue.slots(held)).isEmpty();

            queue.row("SELECT count(pg_terminate_backend(pid, 10000)) AS n FROM pg_stat_activity"
                    + " WHERE datname = current_database() AND state = 'idle in transaction'");
            while (healthy.step().isZero()) {
                // and now that one too
            }
            assertThat(queue.slots(held)).extracting(slot -> slot.text("outcome")).containsExactly("SKIPPED_MISSED", "ENQUEUED");

            awake.countDown();
            assertThat(step.get()).as("it gives up for now").isEqualTo(Duration.ZERO);
        }
        assertThat(queue.slots(held)).hasSize(2);
        assertThat(jobs()).isEqualTo(2);
        assertThat(slotsWithoutAJob()).isZero();
    }

    // ---- the race

    /** @param stepsOf how many steps each scheduler has done that had something to do */
    private record Race(List<Integer> stepsOf, int contended) {
    }

    private List<Long> schedules(MissedRunPolicy policy) throws SQLException {
        List<Long> schedules = new ArrayList<>();
        String since = "'" + queue.row("SELECT date_trunc('second', now()) - interval '1 second' * ? AS time", BEHIND).time("time") + "'";
        for (int i = 0; i < SCHEDULES; i++) {
            schedules.add(queue.schedule("every PT1S", since, Map.of("missed_run_policy", policy.name(), "catch_up_limit", LIMIT, "grace_seconds", GRACE)));
        }
        return schedules;
    }

    /** Until every schedule has had three steps: the one after the outage, and two in which it went on. */
    private Race race(Statements statements) throws Exception {
        Set<Integer> atWork = ConcurrentHashMap.newKeySet(); // the schedulers that have a schedule locked right now
        AtomicInteger contended = new AtomicInteger();
        AtomicBoolean over = new AtomicBoolean();
        CyclicBarrier together = new CyclicBarrier(SCHEDULERS + 1);
        List<Integer> stepsOf = new ArrayList<>();
        try (ExecutorService threads = Executors.newFixedThreadPool(SCHEDULERS)) {
            List<Future<Integer>> all = new ArrayList<>();
            for (int i = 0; i < SCHEDULERS; i++) {
                int me = i;
                // One connection for the whole race, because opening them would take longer than using them.
                Connection connection = Hooks.afterCommit(
                        Hooks.before("schedule_due", Hooks.before("schedule_run_record", database.connect(), () -> atWork.add(me)), () ->
                                atWork.isEmpty() ? 0 : contended.incrementAndGet()), () -> atWork.remove(me));
                Scheduler scheduler = new Scheduler(new QueueDatabase(connections(() -> Hooks.withoutClose(connection)), statements, QueueDatabase.DEFAULT_LIMIT),
                        new TestCron(), QueueEvents.NONE);
                all.add(threads.submit(() -> {
                    together.await();
                    int steps = 0;
                    while (!over.get()) {
                        steps += scheduler.step().isZero() ? 1 : 0;
                    }
                    connection.close();
                    return steps;
                }));
            }
            together.await();
            while (!queue.rows("SELECT 1 FROM schedules s WHERE 3 > (SELECT count(DISTINCT r.created_at) FROM schedule_runs r WHERE r.schedule_id = s.id)")
                    .isEmpty()) {
                Thread.sleep(20);
            }
            over.set(true);
            for (Future<Integer> one : all) {
                stepsOf.add(one.get());
            }
        }
        return new Race(stepsOf, contended.get());
    }

    private interface Opening {
        Connection open() throws SQLException;
    }

    private static PGSimpleDataSource connections(Opening opening) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return opening.open();
            }
        };
    }

    // ---- what is left in the database

    private Instant nextRunAt(long schedule) throws SQLException {
        return queue.row("SELECT next_run_at FROM schedules WHERE id = ?", schedule).time("next_run_at");
    }

    private long jobs() throws SQLException {
        return count("SELECT count(*) AS n FROM jobs");
    }

    private long dueTimesThatRan() throws SQLException {
        return count("SELECT count(DISTINCT (schedule_id, scheduled_for)) AS n FROM schedule_runs WHERE outcome = 'ENQUEUED'");
    }

    private long jobsTooMany() throws SQLException {
        return jobs() - dueTimesThatRan();
    }

    private long jobsWithoutASlot() throws SQLException {
        return count("SELECT count(*) AS n FROM jobs j WHERE NOT EXISTS (SELECT 1 FROM schedule_runs r WHERE r.job_id = j.id)");
    }

    private long slotsWithoutAJob() throws SQLException {
        return count("SELECT count(*) AS n FROM schedule_runs WHERE outcome = 'ENQUEUED' AND job_id IS NULL");
    }

    private long count(String sql) throws SQLException {
        return queue.row(sql).number("n");
    }
}
