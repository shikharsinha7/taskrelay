package io.github.shikharsinha7.taskrelay;

/**
 * Does the work of one type of job. It runs at least once: if the worker dies, or loses the job, between the work and the
 * record that it's done, the job runs again. So doing it twice should change nothing, or not matter. For work that is SQL in
 * the queue's own database, {@link TransactionalJobHandler} does better.
 *
 * <p>The same goes for a job with a serialization key. If its worker freezes for longer than the lease and then wakes up, this handler
 * goes on while the next job of the key may be at work somewhere else. {@link JobContext#throwIfLeaseLost()} right before a step that
 * can't be undone makes that unlikely, and not impossible.
 *
 * <p>One instance serves all threads. Returning means success. Anything thrown means failure: the job is tried again later,
 * unless it is a {@link PermanentFailure} or was the last attempt.
 *
 * <p>The thread may be interrupted: when the worker has lost the job, when the worker is closing and the handler has taken
 * too long, and when the handler has run for longer than the limit it was registered with. Let the {@link InterruptedException} out in all three
 * cases. A handler that catches it and returns says that its work is done, and the job won't run again. One that catches it and goes on can't be
 * ended by anybody, and its worker has one slot less until it ends by itself.
 *
 * <p>Not everything that waits can be interrupted. Reading from a socket can't, and that is what a JDBC driver or an HTTP client may be doing. Give
 * those a timeout of their own.
 */
@FunctionalInterface
public interface JobHandler {

    void handle(JobContext job) throws Exception;
}
