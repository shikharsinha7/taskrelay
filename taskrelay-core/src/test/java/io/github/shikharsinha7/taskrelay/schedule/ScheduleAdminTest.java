package io.github.shikharsinha7.taskrelay.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.PayloadTooLargeException;
import io.github.shikharsinha7.taskrelay.QueueNotFoundException;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestCron;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Creating, changing, triggering and deleting schedules, with a scheduler that takes a step when the test says so. */
@Timeout(60)
class ScheduleAdminTest {

    /** One for each test, because a scheduler works on every schedule there is. */
    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    private ScheduleAdmin admin;
    private Scheduler scheduler;

    @BeforeEach
    void newDatabase() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        admin = new ScheduleAdmin(database.dataSource(), new TestCron());
        scheduler = new Scheduler(new QueueDatabase(database.dataSource()), new TestCron(), QueueEvents.NONE);
    }

    // ---- creating

    @Test
    void aNewScheduleHasTheDefaultsAndIsDueForTheFirstTimeInTheFuture() throws SQLException {
        queue.execute("INSERT INTO queues (name) VALUES ('default')");
        Instant before = Instant.now();

        Schedule created = admin.create(ScheduleSettings.builder().name("hourly").cronExpr("every PT1H").jobType("report").build());

        assertThat(created.nextRunAt()).isAfter(before).isBeforeOrEqualTo(Instant.now().plus(Duration.ofHours(1)));
        assertThat(created).isEqualTo(new Schedule(created.id(), "hourly", "every PT1H", "UTC", "default", "report", "{}",
                MissedRunPolicy.SKIP_TO_LATEST, 10, 60, true, created.nextRunAt(), created.createdAt(), null));
        assertThat(admin.find(created.id())).contains(created);
        round();
        assertThat(jobs()).as("nothing is due yet").isZero();
    }

    @Test
    void everythingCanBeSet() throws SQLException {
        Schedule created = admin.create(hourly().timezone("Asia/Kolkata").payload("{\"a\":1}").missedRunPolicy(MissedRunPolicy.CATCH_UP)
                .catchUpLimit(1000).graceSeconds(0).enabled(false).build());

        assertThat(created).isEqualTo(new Schedule(created.id(), "hourly", "every PT1H", "Asia/Kolkata", queue.name(), "report", "{\"a\": 1}",
                MissedRunPolicy.CATCH_UP, 1000, 0, false, created.nextRunAt(), created.createdAt(), null));
    }

    @Test
    void whatMakesNoSenseIsRefusedAndNothingIsStored() throws SQLException {
        assertThatExceptionOfType(InvalidCronException.class).isThrownBy(() -> admin.create(hourly().cronExpr("hourly").build()))
                .withMessage("not a cron expression: hourly");
        assertThatExceptionOfType(InvalidCronException.class).as("the 30th of February").isThrownBy(() ->
                admin.create(hourly().cronExpr("never").build())).withMessageContaining("never due");
        assertThatExceptionOfType(InvalidTimezoneException.class).isThrownBy(() -> admin.create(hourly().timezone("Mars/Base").build()))
                .withMessageContaining("Mars/Base");
        assertThatExceptionOfType(QueueNotFoundException.class).isThrownBy(() -> admin.create(hourly().queue("nowhere").build()));
        assertRefused(hourly().name(null), "name is missing");
        assertRefused(hourly().cronExpr(null), "the cron expression is missing");
        assertRefused(hourly().jobType(null), "the type of the jobs is missing");
        assertRefused(hourly().jobType(" "), "type must be 1 to 200 characters");
        assertRefused(hourly().name("a\0b"), "PostgreSQL can't store this schedule");
        assertRefused(hourly().payload("{"), "payload is not JSON");
        assertThatIllegalArgumentException().isThrownBy(() -> hourly().name(" ").build());
        assertThatIllegalArgumentException().isThrownBy(() -> hourly().name("x".repeat(201)).build());
        assertThatIllegalArgumentException().isThrownBy(() -> hourly().catchUpLimit(0).build());
        assertThatIllegalArgumentException().isThrownBy(() -> hourly().catchUpLimit(1001).build());
        assertThatIllegalArgumentException().isThrownBy(() -> hourly().graceSeconds(-1).build());

        assertThat(admin.list()).isEmpty();
    }

    /** PostgreSQL writes [1,1] as [1, 1]. No job could have what it makes of this, so the schedule would never run. */
    @Test
    void aPayloadThatIsTooLargeOnceItIsStoredIsRefused() throws SQLException {
        String justSmallEnough = "[" + "1,".repeat(30_000) + "1]";

        assertThatExceptionOfType(PayloadTooLargeException.class).isThrownBy(() -> admin.create(hourly().payload(justSmallEnough).build()));
        assertThat(admin.list()).isEmpty();

        Schedule schedule = admin.create(hourly().build());
        assertThatExceptionOfType(PayloadTooLargeException.class).isThrownBy(() ->
                admin.change(schedule.id(), ScheduleSettings.builder().payload(justSmallEnough).build()));
        assertThat(admin.find(schedule.id())).contains(schedule);
    }

    @Test
    void aNameIsThereOnce() throws SQLException {
        admin.create(hourly().build());
        Schedule other = admin.create(hourly().name("another").build());

        assertThatExceptionOfType(ScheduleNameTakenException.class).isThrownBy(() -> admin.create(hourly().build()))
                .withMessageContaining("\"hourly\"");
        assertThatExceptionOfType(ScheduleNameTakenException.class).isThrownBy(() ->
                admin.change(other.id(), ScheduleSettings.builder().name("hourly").build()));

        assertThat(admin.list()).extracting(Schedule::name).as("in order").containsExactly("another", "hourly");
    }

    @Test
    void whatIsNotThereIsNotFound() {
        assertThatExceptionOfType(ScheduleNotFoundException.class).isThrownBy(() -> admin.change(77, ScheduleSettings.builder().build()));
        assertThatExceptionOfType(ScheduleNotFoundException.class).isThrownBy(() -> admin.trigger(77));
        assertThatExceptionOfType(ScheduleNotFoundException.class).isThrownBy(() -> admin.delete(77)).withMessageContaining("77");
    }

    // ---- changing

    @Test
    void whatAChangeLeavesOutStaysAsItIs() throws SQLException {
        Schedule old = admin.create(hourly().payload("{\"a\": 1}").missedRunPolicy(MissedRunPolicy.IGNORE).catchUpLimit(5).graceSeconds(7).build());

        assertThat(admin.change(old.id(), ScheduleSettings.builder().build())).isEqualTo(old);
        assertThat(admin.change(old.id(), ScheduleSettings.builder().jobType("other").build())).isEqualTo(
                new Schedule(old.id(), old.name(), old.cronExpr(), old.timezone(), old.queue(), "other", old.payload(), old.missedRunPolicy(), 5, 7,
                        true, old.nextRunAt(), old.createdAt(), null));
        ScheduleSettings everything = ScheduleSettings.builder().name("n").cronExpr("every PT24H").timezone("UTC").queue(queue.name()).jobType("t")
                .payload("[]").missedRunPolicy(MissedRunPolicy.CATCH_UP).catchUpLimit(8).graceSeconds(9).enabled(false).build();
        Schedule changed = admin.change(old.id(), everything);
        assertThat(changed).isEqualTo(new Schedule(old.id(), "n", "every PT24H", "UTC", queue.name(), "t", "[]", MissedRunPolicy.CATCH_UP, 8, 9,
                false, changed.nextRunAt(), old.createdAt(), null));
    }

    /** A month of due times that nobody has dealt with, and the most generous policy. Not one of them may run. */
    @ParameterizedTest
    @ValueSource(strings = {"switched on again", "another expression", "another time zone"})
    void aScheduleThatBeginsAnewDoesNotRunTheTimeInBetween(String how) throws SQLException {
        boolean enabled = !how.equals("switched on again");
        long id = queue.schedule("every PT1H", "now() - interval '30 days'", Map.of("missed_run_policy", "CATCH_UP", "catch_up_limit", 1000,
                "grace_seconds", 10_000_000, "enabled", enabled));

        Schedule changed = admin.change(id, switch (how) {
            case "switched on again" -> ScheduleSettings.builder().enabled(true).build();
            case "another expression" -> ScheduleSettings.builder().cronExpr("every PT2H").build();
            default -> ScheduleSettings.builder().timezone("Asia/Kolkata").build();
        });
        round();

        assertThat(changed.nextRunAt()).isAfter(Instant.now()).isBefore(Instant.now().plus(Duration.ofHours(2)));
        assertThat(jobs()).isZero();
        assertThat(admin.runs(id, 10)).isEmpty();
    }

    /** Neither does it begin anew if it's told what it is already. Otherwise a careless change would lose what is still to be caught up. */
    @Test
    void everyOtherChangeLeavesTheDueTimeAloneAndCountsForWhatIsBehind() throws SQLException {
        long id = queue.schedule("every PT1H", "date_trunc('hour', now()) - interval '3 hours'");
        Instant behind = admin.find(id).orElseThrow().nextRunAt();

        Schedule changed = admin.change(id, ScheduleSettings.builder().missedRunPolicy(MissedRunPolicy.CATCH_UP).cronExpr("every PT1H").timezone("UTC")
                .enabled(true).payload("[7]").build());
        assertThat(changed.nextRunAt()).isEqualTo(behind);
        round();

        assertThat(queue.rows("SELECT payload::text AS payload FROM jobs")).extracting(job -> job.text("payload"))
                .hasSizeBetween(4, 5).containsOnly("[7]"); // 5 if an hour has just begun
    }

    /**
     * A scheduler has the row locked and is about to move next_run_at on. The change waits, and is made to what the scheduler leaves behind.
     * If it had read the row before, or if the scheduler's last statement came after it, one of the two would be lost.
     */
    @Test
    void aChangeWaitsForTheSchedulerThatIsAtIt() throws Exception {
        long id = queue.schedule("every PT1H", "date_trunc('hour', now())");
        CountDownLatch atIt = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        Scheduler slow = new Scheduler(new QueueDatabase(Hooks.before("schedule_advance", database, () -> {
            atIt.countDown();
            return goOn.await(20, TimeUnit.SECONDS);
        })), new TestCron(), QueueEvents.NONE);

        try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
            Future<Duration> step = threads.submit(slow::step);
            assertThat(atIt.await(10, TimeUnit.SECONDS)).isTrue();
            Future<Schedule> change = threads.submit(() -> admin.change(id, ScheduleSettings.builder().cronExpr("every PT24H").build()));
            queue.waitUntilSomebodyIsBlocked();
            goOn.countDown();

            assertThat(step.get()).isEqualTo(Duration.ZERO);
            Schedule changed = change.get();
            assertThat(changed.cronExpr()).isEqualTo("every PT24H");
            assertThat(changed.nextRunAt().getEpochSecond() % 86_400).as("the next midnight, and not the next full hour").isZero();
            assertThat(admin.find(id)).contains(changed);
        }
        assertThat(queue.slots(id)).as("the run that was due before the change").hasSize(1);
        round();
        assertThat(jobs()).isEqualTo(1);
    }

    /** The other way round: a scheduler comes along while somebody is switching the schedule off. */
    @Test
    void aSchedulerStepsOverAScheduleThatIsBeingChanged() throws Exception {
        long id = queue.schedule("every PT1H", "date_trunc('hour', now())");
        ScheduleAdmin slow = new ScheduleAdmin(Hooks.before("change_schedule", database, scheduler::step), new TestCron());

        slow.change(id, ScheduleSettings.builder().enabled(false).build()); // or the scheduler would wait for a lock, and this for the scheduler

        round();
        assertThat(jobs()).isZero();
        assertThat(admin.find(id).orElseThrow().enabled()).isFalse();
    }

    // ---- a schedule that nobody could have created here

    @Test
    void aScheduleWithAProblemSaysSoAndCanBeSwitchedOffOrRepaired() throws SQLException {
        long id = queue.schedule("now and then", "now() - interval '1 day'", Map.of("missed_run_policy", "CATCH_UP"));
        long healthy = queue.schedule("every PT1H", "now() + interval '1 hour'");
        round();

        assertThat(admin.find(id).orElseThrow().problem()).isEqualTo("not a cron expression: now and then");
        assertThat(admin.list()).filteredOn(schedule -> schedule.problem() != null).extracting(Schedule::id).containsExactly(id);
        assertThat(admin.find(healthy).orElseThrow().problem()).isNull();
        assertThatExceptionOfType(InvalidCronException.class).isThrownBy(() -> admin.change(id, ScheduleSettings.builder().name("x").build()));

        Schedule off = admin.change(id, ScheduleSettings.builder().enabled(false).build());
        assertThat(off.enabled()).isFalse();
        assertThat(off.problem()).as("that's still true").isNotNull();
        assertThatExceptionOfType(InvalidCronException.class).isThrownBy(() -> admin.change(id, ScheduleSettings.builder().enabled(true).build()));
        assertThatExceptionOfType(InvalidCronException.class).as("nothing else can slip in beside it").isThrownBy(() ->
                admin.change(healthy, ScheduleSettings.builder().enabled(false).cronExpr("now and then").build()));

        Schedule repaired = admin.change(id, ScheduleSettings.builder().cronExpr("every PT1H").enabled(true).build());
        round();
        assertThat(repaired.problem()).isNull();
        assertThat(jobs()).as("it begins anew").isZero();
    }

    /** Every problem that the scheduler stumbles over is one that can be seen here. */
    @ParameterizedTest
    @CsvSource({"never, UTC, report, never due", "every PT1H, Mars/Base, report, no time zone", "every PT1H, UTC, ' ', type must be"})
    void theProblemIsTheOneTheSchedulerHas(String cronExpr, String timezone, String type, String problem) throws SQLException {
        long id = queue.schedule(cronExpr, "now()", Map.of("timezone", timezone, "job_type", type));

        assertThat(admin.find(id).orElseThrow().problem()).contains(problem);
        round();
        assertThat(queue.slots(id)).isEmpty();
    }

    // ---- triggering

    @Test
    void aTriggeredScheduleRunsNowAndItsDueTimesStayAsTheyAre() throws SQLException {
        Schedule schedule = admin.create(hourly().payload("[7]").build());
        Instant before = queue.row("SELECT date_trunc('second', now()) AS now").time("now");

        Triggered triggered = admin.trigger(schedule.id());

        Row job = queue.job(triggered.jobId());
        assertThat(List.of(job.text("queue"), job.text("type"), job.text("payload"), job.text("status")))
                .isEqualTo(List.of(queue.name(), "report", "[7]", "queued"));
        assertThat(triggered.deduplicated()).isFalse();
        assertThat(triggered.dueTime()).isBetween(before, before.plusSeconds(5)).isEqualTo(Instant.ofEpochSecond(triggered.dueTime().getEpochSecond()));
        assertThat(admin.runs(schedule.id(), 10)).containsExactly(new ScheduleRun(triggered.dueTime(), "ENQUEUED", triggered.jobId(), null, null));
        assertThat(admin.find(schedule.id())).contains(schedule);
    }

    /** Sixteen people, or one with an impatient finger. All of them get the same job. */
    @Test
    void inOneSecondItRunsOnce() throws Exception {
        long id = admin.create(hourly().build()).id();
        ScheduleAdmin atNoon = adminAt("2027-01-12T12:00:00.7Z");
        CyclicBarrier together = new CyclicBarrier(16);
        List<Triggered> answers = new ArrayList<>();
        try (ExecutorService threads = Executors.newFixedThreadPool(16)) {
            List<Future<Triggered>> all = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                all.add(threads.submit(() -> {
                    together.await();
                    return atNoon.trigger(id);
                }));
            }
            for (Future<Triggered> one : all) {
                answers.add(one.get());
            }
        }

        assertThat(jobs()).isEqualTo(1);
        assertThat(answers).extracting(Triggered::deduplicated).containsOnlyOnce(false);
        assertThat(Set.copyOf(answers.stream().map(Triggered::jobId).toList())).hasSize(1);
        assertThat(adminAt("2027-01-12T12:00:01Z").trigger(id).deduplicated()).as("a second later").isFalse();
        assertThat(jobs()).isEqualTo(2);
    }

    /** Whoever comes second gets nothing of its own, and whoever triggers hears which job it is. */
    @Test
    void aTriggerInTheSecondOfADueTimeIsTheSameRun() throws SQLException {
        long cronFirst = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        long handFirst = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')", Map.of("enabled", false));
        ScheduleAdmin atMidnight = adminAt(queue.row("SELECT date_trunc('day', now(), 'UTC') + interval '0.7 seconds' AS time").time("time").toString());

        round();
        Triggered second = atMidnight.trigger(cronFirst);
        assertThat(second.deduplicated()).isTrue();
        assertThat(second.jobId()).isEqualTo(queue.slots(cronFirst).getFirst().number("job_id"));

        Triggered first = atMidnight.trigger(handFirst);
        queue.execute("UPDATE schedules SET enabled = TRUE WHERE id = ?", handFirst);
        round();
        assertThat(first.deduplicated()).isFalse();
        assertThat(queue.slots(handFirst)).extracting(slot -> slot.number("job_id")).containsExactly(first.jobId());
        assertThat(admin.find(handFirst).orElseThrow().nextRunAt()).as("and the schedule goes on").isAfter(Instant.now());
        assertThat(jobs()).isEqualTo(2);
    }

    /** No scheduler was running, and somebody triggered the schedule in the very second it was due. What is skipped begins after that. */
    @Test
    void aGapBeginsAfterARunByHand() throws SQLException {
        Instant today = queue.row("SELECT date_trunc('day', now(), 'UTC') AS time").time("time");
        for (int days : List.of(1, 2, 9)) {
            Instant first = today.minus(Duration.ofDays(days));
            long id = queue.schedule("every PT24H", "'" + first + "'");
            long byHand = adminAt(first.plusMillis(700).toString()).trigger(id).jobId();
            round();

            List<ScheduleRun> runs = admin.runs(id, 10);
            assertThat(runs.getLast()).as("%d days", days).isEqualTo(new ScheduleRun(first, "ENQUEUED", byHand, null, null));
            assertThat(runs.getFirst().dueTime()).isEqualTo(today);
            assertThat(runs.subList(1, runs.size() - 1)).as("%d days", days).isEqualTo(days == 1 ? List.of()
                    : List.of(new ScheduleRun(first.plus(Duration.ofDays(1)), "SKIPPED_MISSED", null, today.minus(Duration.ofDays(1)), days - 1L)));
        }
    }

    /** Two weeks of seconds, which are too many to count, and a run by hand on the third day: it stays, and the gap goes over it. */
    @Test
    void aRunByHandInTheMiddleOfAGapStays() throws SQLException {
        Instant first = queue.row("SELECT date_trunc('second', now()) - interval '14 days' AS time").time("time");
        long id = queue.schedule("every PT1S", "'" + first + "'");
        long atOnce = adminAt(first.toString()).trigger(id).jobId();
        Instant later = first.plus(Duration.ofDays(3));
        long byHand = adminAt(later.toString()).trigger(id).jobId();
        scheduler.step(); // only one, because counting to a million takes about as long as it takes the next second to be due

        List<ScheduleRun> runs = admin.runs(id, 10);
        assertThat(runs).hasSize(4).contains(new ScheduleRun(first, "ENQUEUED", atOnce, null, null), new ScheduleRun(later, "ENQUEUED", byHand, null, null),
                new ScheduleRun(first.plusSeconds(1), "SKIPPED_MISSED", null, runs.getFirst().dueTime().minusSeconds(1), null));
    }

    /**
     * The scheduler has found the due time and is about to write it down when somebody triggers the schedule. If the trigger didn't wait for the
     * schedule's row, it would write down the same second first, and then each would wait for the other.
     */
    @Test
    void aTriggerWaitsForTheSchedulerThatIsAtIt() throws Exception {
        long id = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        ScheduleAdmin atMidnight = adminAt(queue.row("SELECT date_trunc('day', now(), 'UTC') + interval '0.7 seconds' AS time").time("time").toString());
        CountDownLatch atIt = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        Scheduler slow = new Scheduler(new QueueDatabase(Hooks.before("schedule_run_record", database, () -> {
            atIt.countDown();
            return goOn.await(20, TimeUnit.SECONDS);
        })), new TestCron(), QueueEvents.NONE);

        try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
            Future<Duration> step = threads.submit(slow::step);
            assertThat(atIt.await(10, TimeUnit.SECONDS)).isTrue();
            Future<Triggered> trigger = threads.submit(() -> atMidnight.trigger(id));
            queue.waitUntilSomebodyIsBlocked();
            goOn.countDown();

            assertThat(step.get()).isEqualTo(Duration.ZERO);
            assertThat(trigger.get().deduplicated()).isTrue();
            assertThat(queue.slots(id)).extracting(slot -> slot.number("job_id")).containsExactly(trigger.get().jobId());
        }
        assertThat(jobs()).isEqualTo(1);
    }

    /** By hand means by hand: it doesn't matter what the clock would do. */
    @Test
    void aScheduleThatIsSwitchedOffOrHasABadExpressionCanStillBeTriggered() throws SQLException {
        long off = admin.create(hourly().enabled(false).build()).id();
        long broken = queue.schedule("now and then", "now()");

        assertThat(admin.trigger(off).deduplicated()).isFalse();
        assertThat(admin.trigger(broken).deduplicated()).isFalse();

        assertThat(jobs()).isEqualTo(2);
        assertThat(admin.find(off).orElseThrow().enabled()).isFalse();
    }

    // ---- deleting

    /** In pieces of two, and the last piece may be a full one. */
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 4, 5})
    void aDeletedScheduleIsGoneWithItsRunsAndItsJobsStay(int runs) throws SQLException {
        ScheduleAdmin inPieces = new ScheduleAdmin(new QueueDatabase(database.dataSource()), new TestCron(), 2, QueueEvents.NONE);
        long id = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC') - interval '1 day' * " + (runs - 1), Map.of("grace_seconds", 1_000_000));
        long other = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC')");
        round();
        assertThat(queue.slots(id)).hasSize(runs);

        inPieces.delete(id);

        assertThat(admin.find(id)).isEmpty();
        assertThat(queue.slots(id)).isEmpty();
        assertThat(queue.slots(other)).hasSize(1);
        assertThat(jobs()).isEqualTo(runs + 1);
        assertThatExceptionOfType(ScheduleNotFoundException.class).isThrownBy(() -> inPieces.delete(id));
    }

    /** It writes a run and is about to commit. The deletion has to wait, and take that run with it. */
    @Test
    void aDeletionWaitsForTheSchedulerThatIsAtIt() throws Exception {
        long id = queue.schedule("every PT1H", "date_trunc('hour', now())");
        CountDownLatch atIt = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        Scheduler slow = new Scheduler(new QueueDatabase(Hooks.before("schedule_advance", database, () -> {
            atIt.countDown();
            return goOn.await(20, TimeUnit.SECONDS);
        })), new TestCron(), QueueEvents.NONE);

        try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
            Future<Duration> step = threads.submit(slow::step);
            assertThat(atIt.await(10, TimeUnit.SECONDS)).isTrue();
            Future<?> deletion = threads.submit(() -> {
                admin.delete(id);
                return null;
            });
            queue.waitUntilSomebodyIsBlocked();
            goOn.countDown();

            assertThat(step.get()).isEqualTo(Duration.ZERO);
            deletion.get();
        }
        assertThat(queue.rows("SELECT 1 FROM schedule_runs")).isEmpty();
        assertThat(jobs()).as("the job of the last run stays").isEqualTo(1);
    }

    @Test
    void theRunsAreListedNewestFirst() throws SQLException {
        long id = queue.schedule("every PT24H", "date_trunc('day', now(), 'UTC') - interval '5 days'", Map.of("missed_run_policy", "CATCH_UP", "catch_up_limit", 2));
        round();
        Instant today = admin.find(id).orElseThrow().nextRunAt().minus(Duration.ofDays(1));

        List<ScheduleRun> runs = admin.runs(id, 10);
        assertThat(runs).extracting(ScheduleRun::dueTime).containsExactly(today, today.minus(Duration.ofDays(1)), today.minus(Duration.ofDays(5)));
        assertThat(runs.getLast()).isEqualTo(new ScheduleRun(today.minus(Duration.ofDays(5)), "SKIPPED_MISSED", null, today.minus(Duration.ofDays(2)), 4L));
        assertThat(new HashSet<>(runs.subList(0, 2).stream().map(ScheduleRun::jobId).toList())).hasSize(2).doesNotContainNull();
        assertThat(admin.runs(id, 1)).isEqualTo(runs.subList(0, 1));
        assertThatIllegalArgumentException().isThrownBy(() -> admin.runs(id, 0));
        assertThatIllegalArgumentException().isThrownBy(() -> admin.runs(id, 1001));
    }

    // ---- helpers

    private ScheduleSettings.Builder hourly() {
        return ScheduleSettings.builder().name("hourly").cronExpr("every PT1H").queue(queue.name()).jobType("report");
    }

    private void assertRefused(ScheduleSettings.Builder settings, String message) {
        assertThatIllegalArgumentException().isThrownBy(() -> admin.create(settings.build())).withMessageContaining(message);
    }

    /** For it the database's clock has stopped at this moment. */
    private ScheduleAdmin adminAt(String time) {
        return new ScheduleAdmin(new QueueDatabase(database.dataSource(), BrokenSql.replacing("clock", "SELECT '" + time + "'::timestamptz AS now;\n"),
                QueueDatabase.DEFAULT_LIMIT), new TestCron(), 100, QueueEvents.NONE);
    }

    private void round() throws SQLException {
        int steps = 0;
        while (scheduler.step().isZero()) {
            assertThat(++steps).as("steps").isLessThan(50);
        }
    }

    private long jobs() throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs").number("n");
    }
}
