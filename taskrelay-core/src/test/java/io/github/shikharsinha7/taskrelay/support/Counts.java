package io.github.shikharsinha7.taskrelay.support;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;

/** Counts what it hears, as a program with metrics would. */
public final class Counts implements QueueEvents {

    private final Map<String, Long> counts = new TreeMap<>(); // guarded by this
    private Duration longestWait = Duration.ZERO; // guarded by this
    private Duration longestRun = Duration.ZERO; // guarded by this

    private synchronized void count(String what, long times) {
        if (times > 0) {
            counts.merge(what, times, Long::sum);
        }
    }

    /** How often each thing has happened. What never did isn't in here. The time a claim takes isn't either, because idle workers look too. */
    public synchronized Map<String, Long> all() {
        return new TreeMap<>(counts);
    }

    public synchronized long of(String what) {
        return counts.getOrDefault(what, 0L);
    }

    public synchronized Duration longestWait() {
        return longestWait;
    }

    public synchronized Duration longestRun() {
        return longestRun;
    }

    @Override
    public synchronized void claimed(String queue, Duration waited) {
        count("claimed", 1);
        longestWait = longestWait.compareTo(waited) > 0 ? longestWait : waited;
    }

    @Override
    public synchronized void attemptEnded(String queue, String type, Outcome outcome, Duration ran) {
        count(outcome.name().toLowerCase(), 1);
        longestRun = longestRun.compareTo(ran) > 0 ? longestRun : ran;
    }

    @Override
    public void died(String queue, String type) {
        count("died", 1);
    }

    @Override
    public void leaseExpired(String queue, String type) {
        count("lease expired", 1);
    }

    @Override
    public void fenced(Write write) {
        count("fenced " + write.name().toLowerCase(), 1);
    }

    @Override
    public void heartbeatFailed() {
        count("heartbeat failed", 1);
    }

    @Override
    public void overLimit(String queue, String type) {
        count("over limit", 1);
    }

    @Override
    public void unknownType(String queue, String type) {
        count("unknown type", 1);
    }

    @Override
    public void scheduleRan() {
        count("schedule ran", 1);
    }

    @Override
    public void scheduleSkipped() {
        count("schedule skipped", 1);
    }

    @Override
    public void purged(int jobs, int runs, int workers) {
        count("purged jobs", jobs);
        count("purged runs", runs);
        count("purged workers", workers);
    }
}
