package io.github.shikharsinha7.taskrelay;

/** What a handler knows about the job it is running. */
public interface JobContext {

    /** The same on every attempt. {@code "job-" + jobId()} makes a good idempotency key for a call to another system. */
    long jobId();

    String type();

    /** The JSON the job was enqueued with. PostgreSQL stores it as jsonb, so spaces and the order of keys may differ. */
    String payload();

    /** 1 for the first. An attempt that ended with its worker's death counts too. After a replay the numbers go on. */
    int attempt();

    int maxAttempts();

    /**
     * True once this worker can no longer be sure that the job is its own. Its thread is interrupted at the same moment.
     * A handler that never blocks doesn't notice an interrupt, so it should ask here now and then.
     *
     * <p>The answer comes from the clock and not only from the last heartbeat, so it's right even if the process was frozen until just
     * now. If the whole machine was suspended, its clock stood still too, and only the next heartbeat finds out. And whatever the
     * answer is, the next freeze can come right after it.
     *
     * <p>A handler is also interrupted when its worker is closing, and when it has run for longer than the limit it was registered with. Then the
     * job is still its own, and this stays false, at the limit until the lease ends. {@code Thread.currentThread().isInterrupted()} is true in all
     * three cases, so a handler that never blocks should ask that as well.
     */
    boolean isLeaseLost();

    /** For a loop in a handler: stops it if the job may be somebody else's by now. */
    default void throwIfLeaseLost() {
        if (isLeaseLost()) {
            throw new LeaseLostException("job " + jobId() + " may be running somewhere else by now");
        }
    }
}
