package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.JobHandler;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * Effectively once: no better protected than {@link PlainEffectHandler}, but doing it twice changes nothing. The job's id is
 * the key that tells the receiver "you've had this one".
 */
public final class IdempotentEffectHandler implements JobHandler {

    public static final String TYPE = "effect_idempotent";

    private final DataSource dataSource;

    public IdempotentEffectHandler(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void handle(JobContext job) throws SQLException, InterruptedException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO effects_idem (job_id) VALUES (?) ON CONFLICT (job_id) DO NOTHING")) {
            insert.setLong(1, job.jobId());
            insert.executeUpdate();
        }
        RestOfTheWork.of(job);
    }
}
