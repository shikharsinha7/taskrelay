package io.github.shikharsinha7.taskrelay;

import java.sql.Connection;

/**
 * Does the work of one type of job with SQL in the queue's own database. The work and the record that it's done commit in
 * one transaction, so for every job that succeeds the work has happened exactly once. A worker that dies, or finds that it
 * has lost the job, leaves nothing behind. This holds for what is done through {@code transaction}, and for nothing else.
 *
 * <p>For jobs with the same serialization key it also means that what is committed was done one job after the other. If a worker freezes
 * and the next job of its key begins, the frozen one's work is rolled back when it wakes up. Until then the next one waits if it needs a
 * row that the frozen transaction has changed.
 *
 * <p>Do slow things first and the SQL last. The transaction starts with the first statement, and an open transaction keeps
 * PostgreSQL from cleaning up old row versions in the whole database.
 *
 * <p>One instance serves all threads. Returning means success. Anything thrown means failure: the work is rolled back, and
 * the job is tried again later, unless it is a {@link PermanentFailure} or was the last attempt. For interrupts the same holds
 * as in {@link JobHandler}: let them out. A handler that waits for an answer from PostgreSQL doesn't notice an interrupt. So two seconds
 * later its connection is closed, and it gets an {@link java.sql.SQLException}.
 */
@FunctionalInterface
public interface TransactionalJobHandler {

    /**
     * @param transaction the worker commits it, or rolls it back, and closes it. It refuses to let the handler do so, and it
     *                    stays in READ COMMITTED
     */
    void handle(JobContext job, Connection transaction) throws Exception;
}
