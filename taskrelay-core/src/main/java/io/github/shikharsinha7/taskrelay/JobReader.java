package io.github.shikharsinha7.taskrelay;

import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;

/** Looks at jobs and changes nothing. One instance can be shared by all threads. */
public final class JobReader {

    /** For {@link Filter#limit()}. */
    public static final int MAX_PAGE = 200;

    private final QueueDatabase database;

    public JobReader(DataSource dataSource) {
        this.database = new QueueDatabase(dataSource);
    }

    /** A job with its payload and its history, both from the same moment. */
    public record JobWithAttempts(Job job, List<Job.Attempt> attempts) {
    }

    /**
     * Which jobs to list. Null means any.
     *
     * @param afterId only jobs with a greater id. The last id of one page is where the next one starts
     * @param limit   1 to {@link #MAX_PAGE}
     */
    public record Filter(String queue, String status, String type, long afterId, int limit) {

        public Filter {
            if (limit < 1 || limit > MAX_PAGE) {
                throw new IllegalArgumentException("limit must be from 1 to " + MAX_PAGE + ", not " + limit);
            }
        }
    }

    public Optional<JobWithAttempts> find(long jobId) throws SQLException {
        return database.run((sql, connection) -> sql.findJob(connection, jobId));
    }

    /** Oldest first, without payloads. */
    public List<Job> list(Filter filter) throws SQLException {
        return database.run((sql, connection) -> sql.listJobs(connection, filter));
    }
}
