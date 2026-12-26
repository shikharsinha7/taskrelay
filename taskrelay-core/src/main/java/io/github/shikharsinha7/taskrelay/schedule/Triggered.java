package io.github.shikharsinha7.taskrelay.schedule;

import java.time.Instant;

/**
 * The answer to {@link ScheduleAdmin#trigger}.
 *
 * @param jobId        the new job, or the one that this second had already
 * @param dueTime      the second it counts for
 * @param deduplicated true if no job was created, because the schedule had run in this second: at its due time, or for somebody else
 */
public record Triggered(long jobId, Instant dueTime, boolean deduplicated) {
}
