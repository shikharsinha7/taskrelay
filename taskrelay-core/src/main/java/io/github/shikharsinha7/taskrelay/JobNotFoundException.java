package io.github.shikharsinha7.taskrelay;

/** There is no job with this id. It may have been purged after it had finished. */
public class JobNotFoundException extends RuntimeException {

    public JobNotFoundException(long jobId) {
        super("no job " + jobId);
    }
}
