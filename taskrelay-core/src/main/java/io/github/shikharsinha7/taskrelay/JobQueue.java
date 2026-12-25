package io.github.shikharsinha7.taskrelay;

import java.time.Duration;
import java.time.Instant;

/**
 * A queue as it is in the database at one moment: its settings, and how many of its jobs aren't done.
 *
 * @param maxAttempts what a job gets that is enqueued without a number of its own
 * @param lease       how long a claimed job belongs to its worker without a heartbeat
 * @param paused      whether workers leave it alone. See {@link QueueAdmin#pause}
 * @param queued      jobs that are waiting: ready, delayed, or between two attempts
 */
public record JobQueue(String name, int maxAttempts, Duration lease, boolean paused, Instant createdAt, long queued, long running,
        long dead) {
}
