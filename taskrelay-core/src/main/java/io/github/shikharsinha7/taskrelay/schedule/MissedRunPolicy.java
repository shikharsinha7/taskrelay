package io.github.shikharsinha7.taskrelay.schedule;

/**
 * What becomes of the due times that nobody was there for: all schedulers were down, or the database was.
 *
 * <p>A policy only counts if the schedule is <b>more than its {@code grace_seconds} behind</b>, that is, if its oldest due time that
 * hasn't been dealt with is older than that. Up to there a scheduler was just late, and every due time runs whatever the policy says.
 * Beyond, there was an outage, and the policy decides about everything that has become due until now, once for the whole outage.
 *
 * <p>Schedulers look once a second and can't be more punctual than that, so a grace of less than {@link #LEAST_GRACE_SECONDS} counts
 * as that much. With 0 and {@link #IGNORE} nothing would ever run otherwise: a due time is always found a little late.
 */
public enum MissedRunPolicy {

    /** The newest {@code catch_up_limit} due times run, one job each. For work that belongs to its hour, such as hourly sums. */
    CATCH_UP,

    /** Only the newest one runs, however long ago it was. For work that is about the present, such as a clean-up. */
    SKIP_TO_LATEST,

    /** Only what is at most {@code grace_seconds} old runs, which may be nothing. For work that is worse late than never. */
    IGNORE;

    public static final int LEAST_GRACE_SECONDS = 5;
}
