package io.github.shikharsinha7.taskrelay;

/**
 * This enqueue key already belongs to a job of another type or with another payload. Nothing was enqueued. Returning
 * the old job instead would tell the caller that its new job exists, and it doesn't.
 */
public class EnqueueKeyReusedException extends RuntimeException {

    private final long existingJobId;

    public EnqueueKeyReusedException(String enqueueKey, long existingJobId) {
        super("enqueue key " + enqueueKey + " already belongs to job " + existingJobId + ", which is a different job");
        this.existingJobId = existingJobId;
    }

    public long existingJobId() {
        return existingJobId;
    }
}
