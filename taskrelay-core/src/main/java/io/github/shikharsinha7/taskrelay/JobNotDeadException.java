package io.github.shikharsinha7.taskrelay;

/** Only a dead job can be replayed. One that is waiting or running needs no help, and one that succeeded must not run again. */
public class JobNotDeadException extends RuntimeException {

    private final String status;

    public JobNotDeadException(long jobId, String status) {
        super("job " + jobId + " is " + status + ", and only a dead job can be replayed");
        this.status = status;
    }

    public String status() {
        return status;
    }
}
