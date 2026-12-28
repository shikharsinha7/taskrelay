package io.github.shikharsinha7.taskrelay.app.metrics;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.LongStream;

/**
 * Counts what happens in this process, for Prometheus. The counters begin at zero when the process does, so only their rates mean something, and those
 * can be added up over all processes. docs/metrics.md says what each of them is good for.
 *
 * <p>Every counter is there from the start, at zero. Prometheus can't see the step from "not there" to 1, so otherwise it would miss the first job that
 * dies, and with a counter that hardly ever moves that's the one that matters.
 */
final class QueueMetrics implements QueueEvents {

    /** More queues than this are counted together. */
    static final int MOST_QUEUES = 100;

    private static final Duration[] HANDLER_TIMES = millis(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000, 300_000);
    private static final Duration[] WAITING_TIMES = millis(10, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000, 300_000, 1_800_000);
    private static final Duration[] CLAIM_TIMES = millis(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000);

    private final MeterRegistry registry;
    private final Label types;
    private final Label queues;
    // By name and labels. Asking the registry each time would work too, but then everything about a counter is put together again for every job.
    private final Map<List<String>, Counter> counters = new ConcurrentHashMap<>();
    private final Map<List<String>, Timer> timers = new ConcurrentHashMap<>();

    /**
     * @param types  the types of jobs that have a handler. Any other type is counted as "other"
     * @param queues those that are there from the start
     * @param worker whether this process runs jobs. If it doesn't, there is less to count
     */
    QueueMetrics(MeterRegistry registry, Collection<String> types, Collection<String> queues, boolean worker) {
        this.registry = registry;
        this.types = Label.oneOf(types);
        this.queues = Label.atMost(MOST_QUEUES, queues);
        for (String queue : queues) {
            types.forEach(type -> dead(queue, type));
        }
        expiredLeases();
        scheduleRuns("enqueued");
        scheduleRuns("skipped");
        purged(0, 0, 0);
        if (worker) {
            queues.forEach(queue -> beginAtZero(queue, types));
        }
    }

    private void beginAtZero(String queue, Collection<String> handlers) {
        claims(queue);
        waiting(queue);
        unknownTypes(queue);
        for (String type : handlers) {
            for (Outcome outcome : Outcome.values()) {
                attempts(queue, type, outcome);
            }
            running(queue, type);
            limits(queue, type);
        }
        claimTimer();
        for (Write write : Write.values()) {
            fences(write);
        }
        failedHeartbeats();
    }

    // ---- what the queue says

    @Override
    public void claimTook(Duration time) {
        claimTimer().record(time);
    }

    @Override
    public void claimed(String queue, Duration waited) {
        claims(queue).increment();
        waiting(queue).record(waited);
    }

    @Override
    public void attemptEnded(String queue, String type, Outcome outcome, Duration ran) {
        attempts(queue, type, outcome).increment();
        if (!ran.isZero()) {
            running(queue, type).record(ran);
        }
    }

    @Override
    public void died(String queue, String type) {
        dead(queue, type).increment();
    }

    @Override
    public void leaseExpired(String queue, String type) {
        expiredLeases().increment();
    }

    @Override
    public void fenced(Write write) {
        fences(write).increment();
    }

    @Override
    public void heartbeatFailed() {
        failedHeartbeats().increment();
    }

    @Override
    public void overLimit(String queue, String type) {
        limits(queue, type).increment();
    }

    @Override
    public void unknownType(String queue, String type) {
        unknownTypes(queue).increment();
    }

    @Override
    public void scheduleRan() {
        scheduleRuns("enqueued").increment();
    }

    @Override
    public void scheduleSkipped() {
        scheduleRuns("skipped").increment();
    }

    @Override
    public void purged(int jobs, int runs, int workers) {
        purgedRows("jobs").increment(jobs);
        purgedRows("schedule_runs").increment(runs);
        purgedRows("workers").increment(workers);
    }

    // ---- what it's called

    private Counter claims(String queue) {
        return counter("taskrelay.jobs.claimed", "Jobs that a worker has taken", "queue", queues.of(queue));
    }

    private Timer waiting(String queue) {
        return timer("taskrelay.job.wait", "How long a job had been ready when it was claimed, by the database's clock", WAITING_TIMES,
                "queue", queues.of(queue));
    }

    private Timer claimTimer() {
        return timer("taskrelay.claim.duration", "How long the database took to look for jobs, whether there were any or not", CLAIM_TIMES);
    }

    private Counter attempts(String queue, String type, Outcome outcome) {
        return counter("taskrelay.attempts", "Attempts that have ended in this worker, and how",
                "queue", queues.of(queue), "type", types.of(type), "outcome", outcome.name().toLowerCase(Locale.ROOT));
    }

    private Timer running(String queue, String type) {
        return timer("taskrelay.job.duration", "How long a handler took", HANDLER_TIMES, "queue", queues.of(queue), "type", types.of(type));
    }

    private Counter dead(String queue, String type) {
        return counter("taskrelay.dead", "Jobs that are dead now: no attempts left, or failed for good", "queue", queues.of(queue), "type", types.of(type));
    }

    private Counter limits(String queue, String type) {
        return counter("taskrelay.over.limit", "Handlers that were interrupted because they ran for longer than they may",
                "queue", queues.of(queue), "type", types.of(type));
    }

    /** Without the type, because that can be anything. The log has it. */
    private Counter unknownTypes(String queue) {
        return counter("taskrelay.unknown.type", "Jobs that were given back because this worker has no handler for them", "queue", queues.of(queue));
    }

    private Counter expiredLeases() {
        return counter("taskrelay.leases.expired",
                "Jobs that a reaper took back, because their worker was killed, frozen or cut off, or the handler didn't stop at its limit");
    }

    private Counter fences(Write write) {
        return counter("taskrelay.fenced", "Writes that the database refused, because the job wasn't this worker's any more",
                "op", write.name().toLowerCase(Locale.ROOT));
    }

    private Counter failedHeartbeats() {
        return counter("taskrelay.heartbeat.failures", "Leases that could not be renewed at the first try");
    }

    /** Without the name of the schedule, because that can be anything too. GET /v1/schedules has it. */
    private Counter scheduleRuns(String outcome) {
        return counter("taskrelay.schedule.runs", "Runs of cron schedules that got their job, and gaps that were skipped after an outage", "outcome", outcome);
    }

    private Counter purgedRows(String table) {
        return counter("taskrelay.purged.rows", "Old rows that were deleted", "table", table);
    }

    /** @param labels name and value in turns */
    private Counter counter(String name, String description, String... labels) {
        List<String> key = key(name, labels);
        Counter known = counters.get(key);
        return known != null ? known : counters.computeIfAbsent(key, _ -> Counter.builder(name).description(description).tags(labels).register(registry));
    }

    private Timer timer(String name, String description, Duration[] limits, String... labels) {
        List<String> key = key(name, labels);
        Timer known = timers.get(key);
        return known != null ? known : timers.computeIfAbsent(key, _ -> Timer.builder(name).description(description).serviceLevelObjectives(limits)
                .tags(labels).register(registry));
    }

    private static List<String> key(String name, String[] labels) {
        List<String> key = new ArrayList<>(labels.length + 1);
        key.add(name);
        key.addAll(Arrays.asList(labels));
        return key;
    }

    private static Duration[] millis(long... times) {
        return LongStream.of(times).mapToObj(Duration::ofMillis).toArray(Duration[]::new);
    }
}
