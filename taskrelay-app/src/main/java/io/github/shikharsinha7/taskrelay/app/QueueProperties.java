package io.github.shikharsinha7.taskrelay.app;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * What this process does with the queue. The values are in application.yml.
 *
 * @param reapEvery how often it looks for jobs whose worker went silent. Every process does, worker or not
 */
@ConfigurationProperties("taskrelay")
public record QueueProperties(Duration reapEvery, WorkerProperties worker, RetentionProperties retention, MetricsProperties metrics) {

    /**
     * @param enabled       whether this process runs jobs
     * @param shutdownGrace how long running jobs may go on once the process has been asked to stop
     */
    public record WorkerProperties(boolean enabled, List<String> queues, int slots, Duration shutdownGrace) {
    }

    /**
     * @param enabled  whether this process deletes old rows. Every process does, worker or not
     * @param keepJobs how long a job stays after it has succeeded or was cancelled, and with it its enqueue key
     * @param keepRuns how long the run of a schedule stays. The newest hundred of each schedule always do
     * @param every    how often it begins a round
     */
    public record RetentionProperties(boolean enabled, Duration keepJobs, Duration keepRuns, Duration every) {
    }

    /** @param every how often a process without a worker asks the database for the numbers that only the database knows */
    public record MetricsProperties(Duration every) {
    }
}
