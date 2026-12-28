package io.github.shikharsinha7.taskrelay.metrics;

import java.time.Duration;

/**
 * Hears of everything that a program could want to count. Each method does nothing unless it's overridden.
 *
 * <p>What changes something in the database is told after the commit, so nothing is counted that didn't happen. The other way round it can: if this process
 * dies between the commit and the call, or never hears that its commit has gone through, the database knows of something that was not counted.
 *
 * <p>The queue's own threads call these methods, many at the same time, so they should return at once. What they throw is written to the log
 * once and has no other effect.
 *
 * <p>Queues, and above all types of jobs, can be anything that somebody has enqueued. A program that uses them as labels has to limit how many there are.
 */
public interface QueueEvents {

    QueueEvents NONE = new QueueEvents() {
    };

    /** How a run of a handler ended for the job. */
    enum Outcome {
        SUCCEEDED,
        /** Because of an exception, a limit or a lease that was lost and then wasn't. The job is tried again or is dead. */
        FAILED,
        /** Nobody's fault: the worker is closing, or it doesn't know the type. The attempt doesn't count, and there is no trace of it in the database. */
        RELEASED
    }

    /** What a worker wanted to write about a job that wasn't its own any more. */
    enum Write {
        HEARTBEAT, COMPLETE, FAIL, RELEASE
    }

    /** One look for jobs, whether it found any or not. */
    default void claimTook(Duration time) {
    }

    /** @param waited how long the job was ready before that, by the database's clock. A pause and a busy serialization key count as waiting */
    default void claimed(String queue, Duration waited) {
    }

    /** @param ran how long the handler took. Zero if it never started */
    default void attemptEnded(String queue, String type, Outcome outcome, Duration ran) {
    }

    /** The job has no attempts left, or has failed for good. Told by whoever found out: its worker, or the reaper in any process. */
    default void died(String queue, String type) {
    }

    /** The reaper has taken a job back. Its worker was killed, frozen or cut off, or its handler was over its limit and didn't stop. */
    default void leaseExpired(String queue, String type) {
    }

    /** The database has refused a write, because the job wasn't this worker's any more. */
    default void fenced(Write write) {
    }

    /** A lease could not be renewed. It's tried again soon. */
    default void heartbeatFailed() {
    }

    /** A handler was interrupted because it had run for longer than it may. */
    default void overLimit(String queue, String type) {
    }

    /** A job was given back because this worker has no handler for it. */
    default void unknownType(String queue, String type) {
    }

    /** A due time of a schedule has got its job, or somebody has triggered the schedule. */
    default void scheduleRan() {
    }

    /** Due times of a schedule were skipped after an outage. Once for each gap, however long it is. */
    default void scheduleSkipped() {
    }

    /** Old rows were deleted. */
    default void purged(int jobs, int runs, int workers) {
    }
}
