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
public record QueueProperties(Duration reapEvery, WorkerProperties worker) {

    /**
     * @param enabled       whether this process runs jobs
     * @param shutdownGrace how long running jobs may go on once the process has been asked to stop
     */
    public record WorkerProperties(boolean enabled, List<String> queues, int slots, Duration shutdownGrace) {
    }
}
