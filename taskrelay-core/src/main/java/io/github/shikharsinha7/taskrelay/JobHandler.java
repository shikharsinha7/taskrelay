package io.github.shikharsinha7.taskrelay;

/**
 * Does the work of one type of job. It runs at least once: if the worker dies, or loses the job, between the work and the
 * record that it's done, the job runs again. So doing it twice should change nothing, or not matter. For work that is SQL in
 * the queue's own database, {@link TransactionalJobHandler} does better.
 *
 * <p>One instance serves all threads. Returning means success. Anything thrown means failure: the job is tried again later,
 * unless it is a {@link PermanentFailure} or was the last attempt.
 *
 * <p>The thread may be interrupted: when the worker has lost the job, and when the worker is closing and the handler has taken
 * too long. Let the {@link InterruptedException} out in both cases. A handler that catches it and returns says that its work
 * is done, and the job won't run again.
 */
@FunctionalInterface
public interface JobHandler {

    void handle(JobContext job) throws Exception;
}
