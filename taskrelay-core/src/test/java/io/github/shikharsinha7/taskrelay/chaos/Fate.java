package io.github.shikharsinha7.taskrelay.chaos;

import java.time.Duration;
import java.util.SplittableRandom;

/**
 * What becomes of one run of a handler. It follows from the seed, the job and the attempt and from nothing else, so two runs
 * with the same seed plan the same misfortunes, and the history in the database can be compared with the plan afterwards.
 *
 * @param afterTheWork whether it strikes when the work is done and not yet recorded, or before the handler has done anything
 * @param work         how long the handler needs
 * @param sleepsOn     how much longer a stalled worker sleeps once its job has been taken away
 * @param endsBadly    whether the handler of a stalled worker fails after all when it wakes up
 */
record Fate(What what, boolean afterTheWork, Duration work, Duration sleepsOn, boolean endsBadly) {

    enum What { WORKS, FAILS, CRASHES, STALLS }

    /** How many runs out of a hundred go wrong, in each way. */
    record Odds(int crashes, int stalls, int fails) {
    }

    private static final int LONGEST_WORK_MILLIS = 20;
    private static final int LONGEST_SLEEP_MILLIS = 2500; // the next worker has often finished by then, but not always

    static Fate of(long seed, long jobId, int attempt, Odds odds) {
        SplittableRandom random = new SplittableRandom(seed ^ (jobId << 16) ^ attempt);
        int draw = random.nextInt(100);
        What what = draw < odds.crashes() ? What.CRASHES
                : draw < odds.crashes() + odds.stalls() ? What.STALLS
                : draw < odds.crashes() + odds.stalls() + odds.fails() ? What.FAILS
                : What.WORKS;
        return new Fate(what, random.nextBoolean(), Duration.ofMillis(random.nextInt(LONGEST_WORK_MILLIS)),
                Duration.ofMillis(random.nextInt(LONGEST_SLEEP_MILLIS)), random.nextInt(100) < 40);
    }
}
