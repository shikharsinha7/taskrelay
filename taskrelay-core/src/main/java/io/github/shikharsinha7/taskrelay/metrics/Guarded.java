package io.github.shikharsinha7.taskrelay.metrics;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Keeps the queue safe from whoever counts: an exception there must not cost a job its completion, or a worker its poller. */
public final class Guarded implements QueueEvents {

    private static final Logger log = LoggerFactory.getLogger(Guarded.class);

    private final QueueEvents events;
    private final AtomicBoolean told = new AtomicBoolean();

    private Guarded(QueueEvents events) {
        this.events = events;
    }

    /** The same, but nothing it throws gets out. The first exception is written to the log. */
    public static QueueEvents of(QueueEvents events) {
        return new Guarded(events);
    }

    private void tell(Runnable what) {
        try {
            what.run();
        } catch (Throwable e) {
            if (told.compareAndSet(false, true)) {
                log.warn("the code that counts what the queue does has failed. The queue goes on; this is said only once", e);
            }
        }
    }

    // Every method of QueueEvents has to be here. QueueEventsTest checks that none is missing.

    @Override
    public void claimTook(Duration time) {
        tell(() -> events.claimTook(time));
    }

    @Override
    public void claimed(String queue, Duration waited) {
        tell(() -> events.claimed(queue, waited));
    }

    @Override
    public void attemptEnded(String queue, String type, Outcome outcome, Duration ran) {
        tell(() -> events.attemptEnded(queue, type, outcome, ran));
    }

    @Override
    public void died(String queue, String type) {
        tell(() -> events.died(queue, type));
    }

    @Override
    public void leaseExpired(String queue, String type) {
        tell(() -> events.leaseExpired(queue, type));
    }

    @Override
    public void fenced(Write write) {
        tell(() -> events.fenced(write));
    }

    @Override
    public void heartbeatFailed() {
        tell(events::heartbeatFailed);
    }

    @Override
    public void overLimit(String queue, String type) {
        tell(() -> events.overLimit(queue, type));
    }

    @Override
    public void unknownType(String queue, String type) {
        tell(() -> events.unknownType(queue, type));
    }

    @Override
    public void scheduleRan() {
        tell(events::scheduleRan);
    }

    @Override
    public void scheduleSkipped() {
        tell(events::scheduleSkipped);
    }

    @Override
    public void purged(int jobs, int runs, int workers) {
        tell(() -> events.purged(jobs, runs, workers));
    }
}
