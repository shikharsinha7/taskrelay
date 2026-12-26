package io.github.shikharsinha7.taskrelay.schedule;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * What to do about a schedule that is due: which of its due times run now, which are skipped, and when to look at it again.
 * Arithmetic only. The time comes from the database, through the caller.
 *
 * <p>The work doesn't grow with the outage. Counting what is skipped would, so that stops at {@link #MOST_COUNTED}.
 *
 * @param toRun   oldest first. Never more than {@link #MOST_AT_ONCE}, so that no transaction gets large. If there are more, {@code next}
 *                is the first of the rest, and it's due already
 * @param skipped null if nothing is
 */
record DueTimes(List<Instant> toRun, Skipped skipped, Instant next) {

    static final int MOST_AT_ONCE = 100;

    /** Eleven days of a schedule that fires every second. Takes about half a second. */
    static final int MOST_COUNTED = 1_000_000;

    /** @param count null if there were more than {@link #MOST_COUNTED} */
    record Skipped(Instant first, Instant last, Long count) {
    }

    /** @param from where to begin: {@code next_run_at}. If somebody has set it by hand to a time that isn't a due time, the next one counts */
    static DueTimes of(CronTimes cron, MissedRunPolicy policy, int catchUpLimit, int graceSeconds, Instant from, Instant now) {
        Duration grace = Duration.ofSeconds(Math.max(graceSeconds, MissedRunPolicy.LEAST_GRACE_SECONDS));
        return new Calculation(cron, now).of(policy, catchUpLimit, grace, from);
    }

    private record Calculation(CronTimes cron, Instant now) {

        DueTimes of(MissedRunPolicy policy, int catchUpLimit, Duration grace, Instant from) {
            Instant first = atOrAfter(from);
            Instant start = first;
            if (first.isBefore(now.minus(grace))) { // an outage, and not just a late look
                start = switch (policy) {
                    case CATCH_UP -> newest(catchUpLimit, first, now);
                    case SKIP_TO_LATEST -> newest(1, first, now);
                    case IGNORE -> atOrAfter(now.minus(grace));
                };
            }
            List<Instant> toRun = new ArrayList<>();
            Instant time = start;
            while (!time.isAfter(now) && toRun.size() < MOST_AT_ONCE) {
                toRun.add(time);
                time = after(time);
            }
            return new DueTimes(toRun, start.equals(first) ? null : skipped(first, start), time);
        }

        /**
         * The due time from which on there are {@code count} of them until the end, or the first one if there are fewer. Cron can only look
         * ahead, so this looks at the last minute, then at the last two, four, eight, until that's enough.
         */
        private Instant newest(int count, Instant first, Instant end) {
            for (Duration back = Duration.ofMinutes(1); ; back = back.multipliedBy(2)) {
                boolean all = !end.minus(back).isAfter(first);
                Deque<Instant> newest = new ArrayDeque<>();
                for (Instant time = all ? first : atOrAfter(end.minus(back)); !time.isAfter(end); time = after(time)) {
                    newest.add(time);
                    if (newest.size() > count) {
                        newest.remove();
                    }
                }
                if (all || newest.size() == count) {
                    return newest.element();
                }
            }
        }

        private Skipped skipped(Instant first, Instant end) {
            long count = 0;
            Instant last = first;
            for (Instant time = first; time.isBefore(end); time = after(time)) {
                if (++count > MOST_COUNTED) {
                    return new Skipped(first, newest(1, first, end.minusNanos(1)), null);
                }
                last = time;
            }
            return new Skipped(first, last, count);
        }

        private Instant atOrAfter(Instant time) {
            return after(time.minusNanos(1));
        }

        private Instant after(Instant time) {
            Instant next = cron.next(time);
            if (next == null) {
                throw new IllegalArgumentException("the cron expression has no due time after " + time);
            }
            return next;
        }
    }
}
