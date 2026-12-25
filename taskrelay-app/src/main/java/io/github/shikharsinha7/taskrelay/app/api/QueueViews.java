package io.github.shikharsinha7.taskrelay.app.api;

import io.github.shikharsinha7.taskrelay.JobQueue;
import java.time.Instant;
import java.util.List;

/** Queues as the API shows them. In JSON the names have underscores: maxAttempts is max_attempts. */
final class QueueViews {

    private QueueViews() {
    }

    /** The first three after the name are what a PUT can change. */
    record Detail(String name, int maxAttempts, long leaseSeconds, boolean paused, Instant createdAt, Depth depth) {
    }

    /** How many jobs have which status. Those that are over aren't counted. */
    record Depth(long queued, long running, long dead) {
    }

    record All(List<Detail> queues) {
    }

    static Detail detail(JobQueue queue) {
        return new Detail(queue.name(), queue.maxAttempts(), queue.lease().toSeconds(), queue.paused(), queue.createdAt(),
                new Depth(queue.queued(), queue.running(), queue.dead()));
    }

    static All all(List<JobQueue> queues) {
        return new All(queues.stream().map(QueueViews::detail).toList());
    }
}
