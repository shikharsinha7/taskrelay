package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.JobContext;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * A claimed job while its handler runs: what the handler sees of it, and what the heartbeater knows about its lease.
 *
 * <p>Threads meet here. The slot's thread runs the handler, and the heartbeater, or whoever closes the worker, may have to
 * interrupt it. Every method is synchronized, so an interrupt comes either before {@link #handlerEnded()}, which clears it,
 * or not at all. It can't hit the job that the same thread runs next.
 *
 * <p>There are three reasons for an interrupt: the lease is lost, the worker is closing, or the handler has run for longer than it may. The
 * first one that comes counts, and it decides what becomes of the job if the handler ends with an exception. If it returns, its work is done,
 * whatever it was told before.
 *
 * <p>All times are {@code System.nanoTime()}. They are compared by subtracting, because that clock may overflow.
 */
final class RunningJob implements JobContext {

    /** An interrupt is enough for most handlers. One that is still there after this time may be waiting for the database, and that ends too. */
    static final Duration TIME_TO_REACT = Duration.ofSeconds(2);

    /** A handler that is still there after this time isn't going to stop. A worker that is closing waits for as long. */
    static final Duration STUCK_AFTER = Duration.ofSeconds(5);

    private final ClaimedJob claim;
    private final Duration maxRuntime; // null: no limit
    private final LongSupplier clock;
    private final long lease;

    private Thread handler; // null once the handler has ended
    private Connection transaction; // a transactional handler's, as long as the handler runs
    private boolean started;
    private long startedAt;
    private Duration ran = Duration.ZERO;
    private String lostBecause; // null while the lease is ours, as far as we know
    private boolean stopped;
    private boolean overLimit;
    private boolean noted; // in the database, that it's over its limit
    private boolean interrupted; // for whatever reason
    private long interruptedAt;
    private boolean disconnected;
    private boolean stuck;
    private long deadline;
    private long nextBeat;

    /**
     * Created on the thread that is going to run the handler.
     *
     * @param maxRuntime how long the handler may run, or null
     * @param clock      System::nanoTime, except in tests
     */
    RunningJob(ClaimedJob claim, Duration maxRuntime, LongSupplier clock) {
        this.claim = claim;
        this.maxRuntime = maxRuntime;
        this.clock = clock;
        this.lease = claim.lease().toNanos();
        this.handler = Thread.currentThread();
        renewed(claim.sentAt());
    }

    ClaimedJob claim() {
        return claim;
    }

    /**
     * Called by the handler's thread. Its time begins now, and not when the job was claimed: waiting for a connection isn't the handler's fault.
     *
     * @param transaction the handler's, or null if it has none
     */
    synchronized void handlerStarts(Connection transaction) {
        this.transaction = transaction;
        this.started = true;
        this.startedAt = clock.getAsLong();
    }

    /** The lease was extended by a statement sent at this time, so it lasts at least until that time plus its length. */
    synchronized void renewed(long sentAt) {
        deadline = sentAt + lease;
        nextBeat = sentAt + lease / 3; // two can fail before the lease runs out
    }

    /** Once the handler is over its limit there is one more, which doesn't renew the lease: see {@link #isOverLimit()}. */
    synchronized boolean isBeatDue(long now) {
        return lostBecause == null && !noted && now - nextBeat >= 0;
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
        loseLease(overLimit ? tooLong() + ", so its lease was not renewed any more"
                : "no heartbeat got through for " + claim.lease().toSeconds() + " s");
        return true;
    }

    /**
     * Interrupts the handler if it has run for as long as it may. From now on the lease isn't renewed, so whatever the handler does, the job
     * is free again after one lease at most. Until then it's still ours. If the handler ends in time, its failure is written down at once.
     *
     * <p>Does nothing if the handler has been interrupted before: then that is why it ends. And nothing if it has ended, even if the
     * completion is still on its way.
     *
     * @return where the handler was at that moment, for the log. Empty if nothing was done
     */
    synchronized Optional<Exception> stopIfOverLimit() {
        if (maxRuntime == null || !started || handler == null || interrupted || clock.getAsLong() - startedAt < maxRuntime.toNanos()) {
            return Optional.empty();
        }
        overLimit = true;
        nextBeat = clock.getAsLong(); // to note it in the database
        Exception place = whereItIs();
        interrupt();
        return Optional.of(place);
    }

    /** True if {@link #stopIfOverLimit()} interrupted the handler. The heartbeat then notes that in the history, and is the last one. */
    synchronized boolean isOverLimit() {
        return overLimit;
    }

    /** No more heartbeats. */
    synchronized void overLimitIsNoted() {
        noted = true;
    }

    /**
     * Ends the connection of a transactional handler that was interrupted and goes on. If it waits for an answer from PostgreSQL, it hasn't
     * noticed the interrupt, because the driver doesn't. Now it gets an exception. Its work couldn't have counted for much longer anyway.
     *
     * @return true if it did. That's once at most
     */
    synchronized boolean disconnectIfItGoesOn() throws SQLException {
        if (transaction == null || disconnected || !isInterruptedFor(TIME_TO_REACT)) {
            return false;
        }
        disconnected = true;
        transaction.abort(Thread::startVirtualThread); // closing a socket can take time, and this thread has none
        return true;
    }

    /**
     * The handler was interrupted and doesn't care. Nobody can end it: Java can't, and it keeps its slot until it ends by itself. A worker that is
     * closing doesn't need its slots any more, so there it isn't called that.
     */
    synchronized boolean isStuck() {
        return handler != null && !stopped && isInterruptedFor(STUCK_AFTER);
    }

    /** @return where the handler is, the first time that {@link #isStuck()} is true. Empty otherwise */
    synchronized Optional<Exception> noticeIfStuck() {
        if (stuck || !isStuck()) {
            return Optional.empty();
        }
        stuck = true;
        return Optional.of(whereItIs());
    }

    /** True if somebody has said in the log that this handler is stuck. */
    synchronized boolean wasStuck() {
        return stuck;
    }

    private boolean isInterruptedFor(Duration time) {
        return interrupted && clock.getAsLong() - interruptedAt >= time.toNanos();
    }

    private Exception whereItIs() {
        Exception place = new Exception("not an error: this is where its thread " + handler.getName() + " is");
        place.setStackTrace(handler.getStackTrace());
        return place;
    }

    private void interrupt() {
        if (handler != null) {
            if (!interrupted) {
                interrupted = true;
                interruptedAt = clock.getAsLong();
            }
            handler.interrupt();
        }
    }

    /** Final: a heartbeat that succeeds after all changes nothing, because the handler has already been told to stop. */
    synchronized void loseLease(String because) {
        if (lostBecause != null) {
            return;
        }
        lostBecause = because;
        interrupt();
    }

    /**
     * This worker is closing, and the handler has had its time. The job is still ours, so the handler isn't told that the
     * lease is lost. Does nothing if the lease was lost before, or if the handler was over its limit: then that is why it ends.
     */
    synchronized void stop() {
        if (handler != null && lostBecause == null && !overLimit) {
            stopped = true;
            interrupt();
        }
    }

    /** True if {@link #stop()} interrupted the handler. */
    synchronized boolean wasStopped() {
        return stopped;
    }

    /** Called by the handler's thread. From here on nobody interrupts it, and an interrupt that came just now is gone. */
    synchronized void handlerEnded() {
        if (started && handler != null) {
            ran = Duration.ofNanos(clock.getAsLong() - startedAt);
        }
        handler = null;
        transaction = null;
        Thread.interrupted();
    }

    /**
     * Looks at the clock itself. After a freeze the handler may well be the first thread that goes on, and then the heartbeater
     * hasn't noticed anything yet.
     *
     * <p>A handler that is over its limit still has its lease for a while, and this says so. It turns true when the lease ends.
     */
    @Override
    public synchronized boolean isLeaseLost() {
        giveUpIfOverdue();
        return lostBecause != null;
    }

    /** How long the handler took. Zero if it hasn't ended or never started. */
    synchronized Duration ran() {
        return ran;
    }

    /** Null if nobody has noticed that the lease is lost. Unlike {@link #isLeaseLost()}, this doesn't look at the clock. */
    synchronized String lostBecause() {
        return lostBecause;
    }

    /** Why the handler was interrupted, if that makes its job a failure. Null if it wasn't, or if the worker is closing. */
    synchronized String failsBecause() {
        return overLimit ? tooLong() : lostBecause;
    }

    private String tooLong() {
        return "it ran for longer than its limit of " + BigDecimal.valueOf(maxRuntime.toMillis(), 3).stripTrailingZeros().toPlainString() + " s";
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
