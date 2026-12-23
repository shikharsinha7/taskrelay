package io.github.shikharsinha7.taskrelay;

/**
 * A dead job can't be replayed now, because a newer job with the same dedupe key is waiting or running. That one probably
 * does the same work. Once it's over, the dead job can be replayed, if there's still a reason to.
 */
public class DedupeKeyTakenException extends RuntimeException {

    private final long holderJobId;

    public DedupeKeyTakenException(long jobId, long holderJobId) {
        super("job " + jobId + " can't be replayed while job " + holderJobId + " has its dedupe key");
        this.holderJobId = holderJobId;
    }

    /** The newer job. */
    public long holderJobId() {
        return holderJobId;
    }
}
