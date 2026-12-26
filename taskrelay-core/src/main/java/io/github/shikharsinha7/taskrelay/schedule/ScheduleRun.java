package io.github.shikharsinha7.taskrelay.schedule;

import java.time.Instant;

/**
 * What became of a due time, or of all due times in a gap.
 *
 * @param dueTime      the second it was due, or the one in which somebody has triggered it by hand. For a gap, the first of its due times
 * @param outcome      {@code ENQUEUED} or {@code SKIPPED_MISSED}
 * @param jobId        the job. Null for a gap, and once the job has been purged
 * @param skippedTo    for a gap, the last of its due times
 * @param skippedCount for a gap, how many there were, or null if they were too many to count
 */
public record ScheduleRun(Instant dueTime, String outcome, Long jobId, Instant skippedTo, Long skippedCount) {
}
