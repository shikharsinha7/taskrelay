package io.github.shikharsinha7.taskrelay;

/**
 * Only a job that is waiting can be cancelled. One that is running belongs to its worker, and one that has come to an end stays as
 * it is.
 */
public class JobNotCancellableException extends RuntimeException {

    private final String status;

    public JobNotCancellableException(long jobId, String status) {
        super("job " + jobId + " is " + status + ", and only a queued job can be cancelled");
        this.status = status;
    }

    public String status() {
        return status;
    }
}
