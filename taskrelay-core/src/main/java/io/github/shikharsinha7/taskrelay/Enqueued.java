package io.github.shikharsinha7.taskrelay;

/**
 * The answer to an enqueue.
 *
 * @param jobId        the new job, or the one that was there already
 * @param deduplicated true if no job was created, because a job with the same key exists
 */
public record Enqueued(long jobId, boolean deduplicated) {
}
