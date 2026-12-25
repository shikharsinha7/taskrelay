package io.github.shikharsinha7.taskrelay;

import java.time.Duration;

/**
 * What to change about a queue. Null leaves a setting as it is, so changing one of them never changes another by accident. A new
 * queue gets the default for whatever is null.
 *
 * @param maxAttempts 1 to 100, 20 by default. It counts for jobs that are enqueued from now on without a number of their own. A job
 *                    keeps the number it was enqueued with, whatever becomes of it
 * @param lease       1 second to 1 hour, in whole seconds, 30 seconds by default. Every claim from now on gets it. A job that is
 *                    running keeps the one it was claimed with, and its heartbeats renew that one
 * @param paused      not paused by default. {@link QueueAdmin#pause} says what it means
 */
public record QueueSettings(Integer maxAttempts, Duration lease, Boolean paused) {

    public static final Duration MAX_LEASE = Duration.ofHours(1);

    public QueueSettings {
        check(maxAttempts == null || (maxAttempts >= 1 && maxAttempts <= JobSpec.MAX_ATTEMPTS),
                "max attempts must be from 1 to " + JobSpec.MAX_ATTEMPTS + ", not " + maxAttempts);
        check(lease == null || (lease.compareTo(Duration.ofSeconds(1)) >= 0 && lease.compareTo(MAX_LEASE) <= 0),
                "the lease must be from 1 to " + MAX_LEASE.toSeconds() + " seconds");
        check(lease == null || lease.toNanosPart() == 0, "the lease must be a whole number of seconds");
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }
}
