package io.github.shikharsinha7.taskrelay;

/** What a handler knows about the job it is running. */
public interface JobContext {

    /** The same on every attempt. {@code "job-" + jobId()} makes a good idempotency key for a call to another system. */
    long jobId();

    String type();

    /** The JSON the job was enqueued with. PostgreSQL stores it as jsonb, so spaces and the order of keys may differ. */
    String payload();

    /** 1 for the first. An attempt that ended with its worker's death counts too. */
    int attempt();

    int maxAttempts();

    /**
     * True once this worker can no longer be sure that the job is its own. Its thread is interrupted at the same moment.
     * A handler that never blocks doesn't notice an interrupt, so it should ask here now and then.
     */
    boolean isLeaseLost();

    /** For a loop in a handler: stops it if the job may be somebody else's by now. */
    default void throwIfLeaseLost() {
        if (isLeaseLost()) {
            throw new LeaseLostException("job " + jobId() + " may be running somewhere else by now");
        }
    }
}
