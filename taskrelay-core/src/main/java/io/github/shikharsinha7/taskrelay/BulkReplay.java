package io.github.shikharsinha7.taskrelay;

/**
 * What became of a bulk replay.
 *
 * @param replayed jobs that are waiting again
 * @param skipped  dead jobs that stay dead for now, because another job that is waiting or running has their dedupe key
 */
public record BulkReplay(int replayed, int skipped) {
}
