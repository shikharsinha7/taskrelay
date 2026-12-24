package io.github.shikharsinha7.taskrelay.chaos;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.chaos.Fate.Odds;
import io.github.shikharsinha7.taskrelay.chaos.Fate.What;
import io.github.shikharsinha7.taskrelay.support.InvariantChecks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;

/**
 * Real workers on a real database empty a queue while some of them die in the middle of a job, some freeze for longer than
 * their lease, and some handlers fail. Then the history is compared with what was planned, and the database with the
 * invariants.
 *
 * <p>Each handler writes one row to {@code effects} per job, and the {@link Kind} says how. A worker that dies is replaced at
 * once, as an orchestrator would.
 */
final class ChaosRun {

    enum Kind { TRANSACTIONAL, PLAIN, IDEMPOTENT }

    private static final Duration LIMIT = Duration.ofSeconds(120);

    private final Kind kind;
    private final int jobs;
    private final int workers;
    private final Odds odds;
    private final long seed;

    private final TestDatabase database = TestDatabase.createMigrated();
    private final Queue<Machine> running = new ConcurrentLinkedQueue<>();
    private final ExecutorService cleaners = Executors.newVirtualThreadPerTaskExecutor();
    private final Queue<Throwable> problems = new ConcurrentLinkedQueue<>();
    private final LongAdder timesWorked = new LongAdder();
    private final Map<String, Integer> foundOnWakingUp = new ConcurrentSkipListMap<>();

    ChaosRun(Kind kind, int jobs, int workers, Odds odds, long seed) {
        this.kind = kind;
        this.jobs = jobs;
        this.workers = workers;
        this.odds = odds;
        this.seed = seed;
    }

    /**
     * What the run left behind, according to the database. Only {@code enqueued} and {@code timesWorked} are the test's own
     * count.
     */
    record Result(List<Long> enqueued, List<Row> jobs, List<Row> attempts, long effects, Map<String, List<Row>> violations,
            long timesWorked, Duration time) {
    }

    Result run() throws Exception {
        Instant start = Instant.now();
        // The reaper is the one in the API's process, which never runs a job and so never freezes here. Without it, all workers can
        // be frozen at once, each until somebody takes its job, and nobody is left to do that.
        try (Quiet _ = new Quiet(); TestQueue queue = TestQueue.create(database, 20, 1); // a lease of one second
                Reaper _ = Reaper.start(database.dataSource(), Duration.ofMillis(200))) {
            queue.execute("CREATE TABLE effects (job_id BIGINT NOT NULL" + switch (kind) {
                case TRANSACTIONAL -> " REFERENCES jobs (id))"; // so an open transaction has a hold on its job's row
                case PLAIN -> ")";
                case IDEMPOTENT -> " PRIMARY KEY)";
            });
            List<Long> enqueued;
            try {
                for (int i = 0; i < workers; i++) {
                    startAMachine(queue);
                }
                enqueued = produce(queue);
                awaitTheEnd(queue);
            } finally {
                running.forEach(machine -> cleaners.submit(() -> closing(machine)));
                cleaners.close(); // waits for all of them, and they wait for the stalled handlers
            }
            assertThat(problems).as("problems of the test itself, %s", this).isEmpty();

            return new Result(enqueued, queue.rows("SELECT * FROM jobs ORDER BY id"),
                    queue.rows("SELECT * FROM job_attempts ORDER BY job_id, attempt_no"),
                    queue.row("SELECT count(*) AS n FROM effects").number("n"), violations(), timesWorked.sum(),
                    Duration.between(start, Instant.now()));
        }
    }

    Fate fate(Row attempt) {
        return Fate.of(seed, attempt.number("job_id"), (int) attempt.number("attempt_no"), odds);
    }

    /**
     * Never more than the workers will have done in a moment. A job that is tried again goes to the end of the line, and if all
     * jobs were there from the start, that would be the end of the run: every zombie would wake up and find its job still
     * waiting. This way the next worker is often at it already, or has finished.
     */
    private List<Long> produce(TestQueue queue) throws Exception {
        JobClient client = new JobClient(database.dataSource());
        List<Long> enqueued = new ArrayList<>();
        try (Connection connection = database.connect()) {
            connection.setAutoCommit(false);
            while (enqueued.size() < jobs) {
                if (ready(queue) < 5 * workers) {
                    for (int i = 0; i < 10 * workers && enqueued.size() < jobs; i++) {
                        enqueued.add(client.enqueue(connection, JobSpec.of("chaos").queue(queue.name()).build()).jobId());
                    }
                    connection.commit();
                }
                Thread.sleep(50);
            }
        }
        return enqueued;
    }

    private static long ready(TestQueue queue) throws SQLException {
        return queue.row("SELECT count(*) AS n FROM jobs WHERE status = 'queued' AND run_at <= now()").number("n");
    }

    private void startAMachine(TestQueue queue) throws IOException {
        Machine machine = new Machine(database);
        running.add(machine);
        machine.start(worker -> register(worker.queues(queue.name()), machine, queue));
    }

    private void register(Worker.Builder worker, Machine machine, TestQueue queue) {
        switch (kind) {
            case TRANSACTIONAL -> worker.transactionalHandler("chaos", (job, transaction) ->
                    live(job, machine, queue, () -> insertEffect(transaction, job, "")));
            case PLAIN -> worker.handler("chaos", job -> live(job, machine, queue, () -> onItsOwn(machine, job, "")));
            case IDEMPOTENT -> worker.handler("chaos", job ->
                    live(job, machine, queue, () -> onItsOwn(machine, job, " ON CONFLICT DO NOTHING")));
        }
    }

    /** One run of the handler, from beginning to end or to wherever fate lets it get. */
    private void live(JobContext job, Machine machine, TestQueue queue, Work work) throws Exception {
        Fate fate = Fate.of(seed, job.jobId(), job.attempt(), odds);
        Thread.sleep(fate.work());
        if (fate.afterTheWork() || fate.what() == What.WORKS) {
            work.run();
        }
        switch (fate.what()) {
            case WORKS -> {
                return;
            }
            case FAILS -> throw new IOException("planted failure");
            case CRASHES -> { // everything else comes first, because once the job is lost the run may come to its end
                startAMachine(queue);
                running.remove(machine);
                cleaners.submit(() -> closing(machine)); // which has to wait for this thread
                machine.die();
                throw new IllegalStateException("this thread is dead, and nobody can hear it");
            }
            case STALLS -> {
                machine.freeze();
                sleepUntilTheJobIsGone(job, fate);
                machine.thaw();
            }
        }
        if (fate.endsBadly()) {
            throw new IOException("planted failure of a worker that woke up too late");
        }
        if (!fate.afterTheWork()) {
            work.run();
        }
    }

    private interface Work {
        void run() throws SQLException;
    }

    private void insertEffect(Connection connection, JobContext job, String conflict) throws SQLException {
        TestQueue.execute(connection, "INSERT INTO effects (job_id) VALUES (?)" + conflict, job.jobId());
        timesWorked.increment();
    }

    private void onItsOwn(Machine machine, JobContext job, String conflict) throws SQLException {
        try (Connection connection = machine.database().getConnection()) {
            insertEffect(connection, job, conflict);
        }
    }

    /**
     * Asks the database, over a line that is not frozen, instead of hoping that some number of seconds is enough. So a stall
     * always outlives its lease, on a slow machine too. The interrupt that comes when the lease is lost is ignored: a frozen
     * thread doesn't hear it either.
     */
    private void sleepUntilTheJobIsGone(JobContext job, Fate fate) {
        Instant end = Instant.now().plus(LIMIT);
        try (TestQueue eye = TestQueue.create(database)) {
            while (!eye.rows("SELECT 1 FROM jobs WHERE id = ? AND status = 'running' AND attempts = ?", job.jobId(), job.attempt())
                    .isEmpty()) {
                if (Instant.now().isAfter(end)) {
                    throw new IllegalStateException("nobody took job " + job.jobId() + " from its frozen worker");
                }
                sleepWhateverHappens(Duration.ofMillis(50));
            }
            sleepWhateverHappens(fate.sleepsOn());
            List<Row> found = eye.rows("SELECT status FROM jobs WHERE id = ?", job.jobId());
            foundOnWakingUp.merge(found.isEmpty() ? "gone" : found.getFirst().text("status"), 1, Integer::sum);
        } catch (SQLException | RuntimeException e) {
            problems.add(e);
        }
    }

    private static void sleepWhateverHappens(Duration time) {
        Instant end = Instant.now().plus(time);
        for (Duration left = time; left.isPositive(); left = Duration.between(Instant.now(), end)) {
            try {
                Thread.sleep(left);
            } catch (InterruptedException e) {
                // see above
            }
        }
    }

    /** The backoff has tests of its own. Once nothing else is left to do, it is skipped here, as everywhere in the tests. */
    private void awaitTheEnd(TestQueue queue) throws Exception {
        Instant end = Instant.now().plus(LIMIT);
        String unfinished = "SELECT id, status, attempts, run_at, lease_until, last_error FROM jobs"
                + " WHERE status IN ('queued', 'running')";
        for (List<Row> left = queue.rows(unfinished); !left.isEmpty(); left = queue.rows(unfinished)) {
            assertThat(Instant.now()).as("%s: still not done after %s: %s", this, LIMIT, left).isBefore(end);
            if (left.stream().noneMatch(job -> job.text("status").equals("running")) && ready(queue) == 0) {
                queue.execute("UPDATE jobs SET run_at = now() WHERE status = 'queued'");
            }
            Thread.sleep(100);
        }
    }

    private void closing(Machine machine) {
        try {
            machine.close();
        } catch (IOException | RuntimeException e) {
            problems.add(e);
        }
    }

    private Map<String, List<Row>> violations() throws SQLException {
        try (Connection connection = database.connect()) {
            return InvariantChecks.violations(connection);
        }
    }

    /** An unplanned loss is a healthy job whose lease ended all the same. On a machine that isn't overloaded there are none. */
    String summary(Result result) {
        Map<String, Long> planned = result.attempts().stream()
                .collect(Collectors.groupingBy(attempt -> fate(attempt).what().name(), TreeMap::new, Collectors.counting()));
        long unplanned = result.attempts().stream()
                .filter(attempt -> Set.of("lease_expired", "fenced").contains(String.valueOf(attempt.text("outcome"))))
                .filter(attempt -> Set.of(What.WORKS, What.FAILS).contains(fate(attempt).what())).count();
        return "%s, %d s: %d jobs, %d attempts %s, unplanned losses %d, work done %d times, %d effects, violations %s. "
                .formatted(this, result.time().toSeconds(), result.jobs().size(), result.attempts().size(), planned,
                        unplanned, result.timesWorked(), result.effects(), result.violations().keySet())
                + "Stalled workers woke up and found their job " + foundOnWakingUp;
    }

    @Override
    public String toString() {
        return "chaos " + kind + " -Dchaos.seed=" + seed;
    }

    /** Hundreds of workers' last words, each with a stack trace, are of no use to anybody. Errors still come through. */
    private static final class Quiet implements AutoCloseable {

        private final List<Logger> loggers = List.of(
                (Logger) LoggerFactory.getLogger("io.github.shikharsinha7.taskrelay"),
                (Logger) LoggerFactory.getLogger("com.zaxxer.hikari"));

        Quiet() {
            loggers.forEach(logger -> logger.setLevel(Level.ERROR));
        }

        @Override
        public void close() {
            loggers.forEach(logger -> logger.setLevel(null)); // back to what the root logger says
        }
    }
}
