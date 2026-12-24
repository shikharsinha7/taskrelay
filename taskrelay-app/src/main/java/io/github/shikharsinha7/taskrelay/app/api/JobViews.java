package io.github.shikharsinha7.taskrelay.app.api;

import com.fasterxml.jackson.annotation.JsonRawValue;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import io.github.shikharsinha7.taskrelay.Job;
import io.github.shikharsinha7.taskrelay.JobReader.JobWithAttempts;
import java.time.Instant;
import java.util.List;

/** Jobs as the API shows them. In JSON the names have underscores: maxAttempts is max_attempts. */
final class JobViews {

    private JobViews() {
    }

    /** The answer to an enqueue. {@code status} is that of the job now, and it may be running already. */
    record Receipt(long id, String queue, String type, String status, Instant runAt, int maxAttempts, boolean deduplicated) {
    }

    /** A job without its payload and its history. */
    record Summary(long id, String queue, String type, String status, int priority, Instant runAt, int attempts,
            int maxAttempts, String dedupeKey, String enqueueKey, String serializationKey, String workerId, Instant leaseUntil,
            String lastError, Instant createdAt, Instant startedAt, Instant finishedAt) {
    }

    /** @param payload as PostgreSQL stores it, so spaces and the order of keys may differ from what was sent */
    record Detail(@JsonUnwrapped Summary job, @JsonRawValue String payload, List<Attempt> history) {
    }

    /** @param outcome null while it's running */
    record Attempt(int attempt, String workerId, Instant startedAt, Instant finishedAt, String outcome, String error) {
    }

    /** @param nextAfterId for the parameter {@code after_id} of the next request, or null if this was the last page */
    record Page(List<Summary> jobs, Long nextAfterId) {
    }

    static Receipt receipt(Job job, boolean deduplicated) {
        return new Receipt(job.id(), job.queue(), job.type(), job.status(), job.runAt(), job.maxAttempts(), deduplicated);
    }

    static Summary summary(Job job) {
        return new Summary(job.id(), job.queue(), job.type(), job.status(), job.priority(), job.runAt(), job.attempts(),
                job.maxAttempts(), job.dedupeKey(), job.enqueueKey(), job.serializationKey(), job.workerId(), job.leaseUntil(),
                job.lastError(), job.createdAt(), job.startedAt(), job.finishedAt());
    }

    static Detail detail(JobWithAttempts found) {
        return new Detail(summary(found.job()), found.job().payload(), found.attempts().stream().map(attempt ->
                new Attempt(attempt.number(), attempt.workerId(), attempt.startedAt(), attempt.finishedAt(), attempt.outcome(),
                        attempt.error())).toList());
    }

    static Page page(List<Job> jobs, int limit) {
        return new Page(jobs.stream().map(JobViews::summary).toList(), jobs.size() < limit ? null : jobs.getLast().id());
    }
}
