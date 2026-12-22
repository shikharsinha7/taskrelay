package io.github.shikharsinha7.taskrelay.worker;

import java.time.Duration;
import java.util.UUID;

/**
 * A job this worker owns for now.
 *
 * @param attempt    which attempt this is, counted from 1. It counted the moment the job was claimed
 * @param leaseToken proof of ownership. Every later write has to present it, and it stops matching once the job is taken
 *                   back
 * @param lease      how long the job is ours without a heartbeat
 */
public record ClaimedJob(long id, String queue, String type, String payload, int attempt, int maxAttempts,
        UUID leaseToken, Duration lease) {

    /** For log lines: without the payload, which may hold personal data, and without the token. */
    @Override
    public String toString() {
        return "job " + id + " (" + type + ", attempt " + attempt + " of " + maxAttempts + ")";
    }
}
