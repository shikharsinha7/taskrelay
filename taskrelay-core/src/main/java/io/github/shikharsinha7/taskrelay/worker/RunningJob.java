package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.JobContext;
import java.util.function.LongSupplier;

/**
 * A claimed job while its handler runs: what the handler sees of it, and what the heartbeater knows about its lease.
 *
 * <p>Threads meet here. The slot's thread runs the handler, and the heartbeater, or whoever closes the worker, may have to
 * interrupt it. Every method is synchronized, so an interrupt comes either before {@link #handlerEnded()}, which clears it,
 * or not at all. It can't hit the job that the same thread runs next.
 *
 * <p>All times are {@code System.nanoTime()}. They are compared by subtracting, because that clock may overflow.
 */
final class RunningJob implements JobContext {

    private final ClaimedJob claim;
    private final LongSupplier clock;
    private final long lease;

    private Thread handler; // null once the handler has ended
    private String lostBecause; // null while the lease is ours, as far as we know
    private boolean stopped;
    private long deadline;
    private long nextBeat;

    /**
     * Created on the thread that is going to run the handler.
     *
     * @param clock System::nanoTime, except in tests
     */
    RunningJob(ClaimedJob claim, LongSupplier clock) {
        this.claim = claim;
        this.clock = clock;
        this.lease = claim.lease().toNanos();
        this.handler = Thread.currentThread();
        renewed(claim.sentAt());
    }

    ClaimedJob claim() {
        return claim;
    }

    /** The lease was extended by a statement sent at this time, so it lasts at least until that time plus its length. */
    synchronized void renewed(long sentAt) {
        deadline = sentAt + lease;
        nextBeat = sentAt + lease / 3; // two can fail before the lease runs out
    }

    synchronized boolean isBeatDue(long now) {
        return lostBecause == null && now - nextBeat >= 0;
    }

    /** Assumes that this heartbeat will fail and has to be tried again soon. If it doesn't, renewed() corrects that. */
    synchronized void beatStarted(long now) {
        nextBeat = now + lease / 10;
    }

    /**
     * Gives the job up if no heartbeat has got through for a whole lease, because another worker may have it by now.
     *
     * @return true if it did. That's once at most
     */
    synchronized boolean giveUpIfOverdue() {
        if (lostBecause != null || clock.getAsLong() - deadline < 0) {
            return false;
        }
        loseLease("no heartbeat got through for " + claim.lease().toSeconds() + " s");
        return true;
    }

    /** Final: a heartbeat that succeeds after all changes nothing, because the handler has already been told to stop. */
    synchronized void loseLease(String because) {
        if (lostBecause != null) {
            return;
        }
        lostBecause = because;
        if (handler != null) {
            handler.interrupt();
        }
    }

    /**
     * This worker is closing, and the handler has had its time. The job is still ours, so the handler isn't told that the
     * lease is lost. Does nothing if the lease was lost before: then that is why the handler ends.
     */
    synchronized void stop() {
        if (handler != null && lostBecause == null) {
            stopped = true;
            handler.interrupt();
        }
    }

    /** True if {@link #stop()} interrupted the handler. */
    synchronized boolean wasStopped() {
        return stopped;
    }

    /** Called by the handler's thread. From here on nobody interrupts it, and an interrupt that came just now is gone. */
    synchronized void handlerEnded() {
        handler = null;
        Thread.interrupted();
    }

    /**
     * Looks at the clock itself. After a freeze the handler may well be the first thread that goes on, and then the heartbeater
     * hasn't noticed anything yet.
     */
    @Override
    public synchronized boolean isLeaseLost() {
        giveUpIfOverdue();
        return lostBecause != null;
    }

    /** Null if nobody has noticed that the lease is lost. Unlike {@link #isLeaseLost()}, this doesn't look at the clock. */
    synchronized String lostBecause() {
        return lostBecause;
    }

    @Override
    public long jobId() {
        return claim.id();
    }

    @Override
    public String type() {
        return claim.type();
    }

    @Override
    public String payload() {
        return claim.payload();
    }

    @Override
    public int attempt() {
        return claim.attempt();
    }

    @Override
    public int maxAttempts() {
        return claim.maxAttempts();
    }

    @Override
    public String toString() {
        return claim.toString();
    }
}
