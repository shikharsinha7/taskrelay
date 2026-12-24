package io.github.shikharsinha7.taskrelay;

import java.time.Instant;

/**
 * A job as it is in the database at one moment. By the time anyone reads this it may have moved on.
 *
 * <p>The lease token isn't here. It belongs to the worker that has the job, and whoever knows it can end the job.
 *
 * @param payload     the job's JSON, or null in a list
 * @param maxAttempts goes up with every replay, because {@code attempts} goes on counting
 * @param workerId    who has the job, while it is running
 * @param startedAt   the first claim, not the latest
 */
public record Job(long id, String queue, String type, String status, int priority, Instant runAt, int attempts, int maxAttempts,
        String dedupeKey, String enqueueKey, String serializationKey, String workerId, Instant leaseUntil, String lastError,
        Instant createdAt, Instant startedAt, Instant finishedAt, String payload) {

    /**
     * One time that a worker had the job.
     *
     * @param outcome succeeded, failed, lease_expired (its worker went silent) or fenced (it came back too late), or null while
     *                it is running
     */
    public record Attempt(int number, String workerId, Instant startedAt, Instant finishedAt, String outcome, String error) {
    }
}
