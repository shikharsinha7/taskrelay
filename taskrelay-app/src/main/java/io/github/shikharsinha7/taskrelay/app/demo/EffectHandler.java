package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/** Exactly-once effect: the row and the job's completion commit together. */
public final class EffectHandler implements TransactionalJobHandler {

    public static final String TYPE = "effect";

    @Override
    public void handle(JobContext job, Connection transaction) throws SQLException, InterruptedException {
        try (PreparedStatement insert = transaction.prepareStatement("INSERT INTO effects_txn (job_id) VALUES (?)")) {
            insert.setLong(1, job.jobId());
            insert.executeUpdate();
        }
        RestOfTheWork.of(job);
    }
}
