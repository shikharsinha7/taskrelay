package io.github.shikharsinha7.taskrelay.worker;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;

/**
 * Keeps the slots busy. As soon as one is free it claims jobs for all that are, and never more. While jobs keep coming it
 * doesn't pause. When the queues are empty it looks again after 250 ms, then after 500 ms, then once a second.
 *
 * <p>{@link #poll()} is one round; a {@code Loop} calls it over and over. Not thread-safe.
 */
final class Poller {

    static final Duration SHORTEST_WAIT = Duration.ofMillis(250);
    static final Duration LONGEST_WAIT = Duration.ofSeconds(1);

    private final Claimer claimer;
    private final SlotPool slots;
    private final Consumer<ClaimedJob> runner;

    private Duration nextWait = SHORTEST_WAIT;

    /** @param runner called on a slot's thread for every claimed job; the slot is free again when it returns */
    Poller(Claimer claimer, SlotPool slots, Consumer<ClaimedJob> runner) {
        this.claimer = claimer;
        this.slots = slots;
        this.runner = runner;
    }

    /** Waits for a free slot, claims, starts what it got. Returns how long to wait before the next round. */
    Duration poll() throws SQLException, InterruptedException {
        int free = slots.awaitFreeSlots();
        List<ClaimedJob> jobs = claimer.claim(free);
        for (ClaimedJob job : jobs) {
            slots.run(() -> runner.accept(job));
        }
        if (!jobs.isEmpty()) {
            nextWait = SHORTEST_WAIT;
        }
        if (jobs.size() == free) {
            return Duration.ZERO; // every slot was filled, so more jobs may be waiting
        }
        Duration wait = withJitter(nextWait);
        nextWait = nextWait.compareTo(LONGEST_WAIT) < 0 ? nextWait.multipliedBy(2) : LONGEST_WAIT;
        return wait;
    }

    /** 20% more or less, so that workers which started together don't keep asking together. */
    private static Duration withJitter(Duration wait) {
        return Duration.ofMillis(Math.round(wait.toMillis() * ThreadLocalRandom.current().nextDouble(0.8, 1.2)));
    }
}
