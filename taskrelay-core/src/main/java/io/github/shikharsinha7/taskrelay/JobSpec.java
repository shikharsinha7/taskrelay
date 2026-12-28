package io.github.shikharsinha7.taskrelay;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * What to run, and how. Made with {@link #of(String)}; everything but the type has a default. A spec that breaks a limit
 * can't be built, so the database never sees one.
 *
 * @param type             names the handler that will run the job
 * @param payload          JSON for the handler, 64 KiB at most. For anything bigger, store it and pass a reference
 * @param priority         from -10 to 10, higher first. It counts among the jobs of a queue that have a serialization key, and among
 *                         those that have none. Between the two kinds it doesn't: they take turns
 * @param runAt            not before this moment, or null for "now". From 1970 to 9999, and not together with a delay
 * @param delay            not before this long after the job is created, measured by the database's clock
 * @param maxAttempts      1 to 100, or null for the queue's own setting. A replay grants as many again
 * @param dedupeKey        at most one waiting or running job per key: "is this work already pending?"
 * @param enqueueKey       at most one job per key for as long as the job exists: "did this request already create a job?" It's forgotten when the
 *                         job is deleted, and {@link io.github.shikharsinha7.taskrelay.background.Purge} does that some time after it has finished
 * @param serializationKey at most one running job per key: "may this run right now?" Another job of the key can begin once the lease of
 *                         this one is lost, and a worker that was only frozen may still be at it: see {@link JobHandler}
 */
public record JobSpec(String queue, String type, String payload, int priority, Instant runAt, Duration delay,
        Integer maxAttempts, String dedupeKey, String enqueueKey, String serializationKey) {

    public static final int MAX_PAYLOAD_BYTES = 64 * 1024;
    public static final int MAX_NAME_LENGTH = 200;
    public static final int MAX_PRIORITY = 10;
    public static final int MAX_ATTEMPTS = 100;

    /** ISO 8601 has four digits for the year. Beyond that, Java, the driver and PostgreSQL each give up at another point. */
    private static final Instant END_OF_TIME = Instant.parse("9999-12-31T00:00:00Z");

    public JobSpec {
        checkName("queue", Objects.requireNonNull(queue, "queue"));
        checkName("type", Objects.requireNonNull(type, "type"));
        checkName("dedupe key", dedupeKey);
        checkName("enqueue key", enqueueKey);
        checkName("serialization key", serializationKey);
        int bytes = Objects.requireNonNull(payload, "payload").getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_PAYLOAD_BYTES) {
            throw new PayloadTooLargeException(bytes);
        }
        check(Math.abs(priority) <= MAX_PRIORITY, "priority must be from -10 to 10, not " + priority);
        check(maxAttempts == null || (maxAttempts >= 1 && maxAttempts <= MAX_ATTEMPTS),
                "max attempts must be from 1 to 100, not " + maxAttempts);
        check(!Objects.requireNonNull(delay, "delay").isNegative(), "delay must not be negative");
        check(runAt == null || (!runAt.isBefore(Instant.EPOCH) && runAt.isBefore(END_OF_TIME)),
                "the time to run at must be from 1970 to 9999, not " + runAt);
        check(runAt == null || delay.isZero(), "give a time to run at or a delay, not both");
    }

    /** A job of this type in the queue "default", with an empty payload, to run as soon as possible. */
    public static Builder of(String type) {
        return new Builder(type);
    }

    private static void checkName(String what, String value) {
        check(value == null || (!value.isBlank() && value.length() <= MAX_NAME_LENGTH),
                what + " must be 1 to " + MAX_NAME_LENGTH + " characters and not blank");
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }

    public static final class Builder {

        private final String type;
        private String queue = "default";
        private String payload = "{}";
        private int priority;
        private Instant runAt;
        private Duration delay = Duration.ZERO;
        private Integer maxAttempts;
        private String dedupeKey;
        private String enqueueKey;
        private String serializationKey;

        private Builder(String type) {
            this.type = type;
        }

        public Builder queue(String queue) {
            this.queue = queue;
            return this;
        }

        public Builder payload(String json) {
            this.payload = json;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder runAt(Instant runAt) {
            this.runAt = runAt;
            return this;
        }

        public Builder delay(Duration delay) {
            this.delay = delay;
            return this;
        }

        public Builder maxAttempts(Integer maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder dedupeKey(String key) {
            this.dedupeKey = key;
            return this;
        }

        public Builder enqueueKey(String key) {
            this.enqueueKey = key;
            return this;
        }

        public Builder serializationKey(String key) {
            this.serializationKey = key;
            return this;
        }

        public JobSpec build() {
            return new JobSpec(queue, type, payload, priority, runAt, delay, maxAttempts, dedupeKey, enqueueKey,
                    serializationKey);
        }
    }
}
