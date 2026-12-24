package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.JobHandler;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * At-least-once: the row is committed first and the job completed afterwards, as with any call to another system. If the
 * worker dies or loses the job in between, the row is there twice in the end.
 */
public final class PlainEffectHandler implements JobHandler {

    public static final String TYPE = "effect_plain";

    private final DataSource dataSource;

    public PlainEffectHandler(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void handle(JobContext job) throws SQLException, InterruptedException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement insert = connection.prepareStatement("INSERT INTO effects_plain (job_id) VALUES (?)")) {
            insert.setLong(1, job.jobId());
            insert.executeUpdate();
        }
        RestOfTheWork.of(job);
    }
}
