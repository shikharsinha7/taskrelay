package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.LeaseLostException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The worker's own idea of a lease, with made-up times: when to renew it, when to give it up, whom to interrupt. */
@Timeout(60)
class RunningJobTest {

    private static final long SECOND = 1_000_000_000L;
    /** So close to the largest long that the deadline is a negative number. System.nanoTime() may do that. */
    private static final long SENT = Long.MAX_VALUE - 5 * SECOND;

    private volatile long now = SENT;

    private final RunningJob job = runningJob(30);

    @AfterEach
    void clearTheInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    void aHeartbeatIsDueAfterAThirdOfTheLease() {
        assertThat(job.isBeatDue(SENT)).isFalse();
        assertThat(job.isBeatDue(SENT + 10 * SECOND - 1)).isFalse();
        assertThat(job.isBeatDue(SENT + 10 * SECOND)).isTrue();
    }

    @Test
    void aHeartbeatThatFailsIsTriedAgainSoonAndOneThatSucceedsNotForAWhile() {
        job.beatStarted(SENT + 10 * SECOND);
        assertThat(job.isBeatDue(SENT + 13 * SECOND - 1)).isFalse();
        assertThat(job.isBeatDue(SENT + 13 * SECOND)).isTrue();

        job.renewed(SENT + 13 * SECOND);
        assertThat(job.isBeatDue(SENT + 23 * SECOND - 1)).isFalse();
        assertThat(job.isBeatDue(SENT + 23 * SECOND)).isTrue();
    }

    @Test
    void theDeadlineIsOneLeaseAfterTheLastStatementThatWorkedWasSent() {
        assertThat(givenUpAt(SENT)).isFalse();
        assertThat(givenUpAt(SENT + 30 * SECOND - 1)).isFalse();

        job.renewed(SENT + 20 * SECOND);
        assertThat(givenUpAt(SENT + 50 * SECOND - 1)).isFalse();

        job.beatStarted(SENT + 49 * SECOND); // and doesn't succeed
        assertThat(job.lostBecause()).isNull();
        assertThat(givenUpAt(SENT + 50 * SECOND)).isTrue();
        assertThat(job.lostBecause()).isEqualTo("no heartbeat got through for 30 s");
        assertThat(givenUpAt(SENT + 51 * SECOND)).as("reported once").isFalse();
    }

    /**
     * The process was frozen for longer than the lease, and the handler is the first thread that goes on. Nobody else has looked at the
     * clock yet. It must not be told that all is well: it may ask because it is about to do something that can't be undone.
     */
    @Test
    void aHandlerThatAsksRightAfterAFreezeIsToldThatItsLeaseIsLost() {
        now = SENT + 30 * SECOND - 1;
        assertThat(job.isLeaseLost()).isFalse();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();

        now = SENT + 30 * SECOND;
        assertThatExceptionOfType(LeaseLostException.class).isThrownBy(job::throwIfLeaseLost);

        assertThat(Thread.currentThread().isInterrupted()).as("as whenever a lease is lost").isTrue();
        job.renewed(SENT + 30 * SECOND);
        assertThat(job.isLeaseLost()).as("it was told so, and that's final").isTrue();
    }

    @Test
    void losingTheLeaseInterruptsTheHandlerAndTellsItWhenItAsks() {
        assertThat(job.isLeaseLost()).isFalse();
        assertThatCode(job::throwIfLeaseLost).doesNotThrowAnyException();

        job.loseLease("planted");

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(job.isLeaseLost()).isTrue();
        assertThatExceptionOfType(LeaseLostException.class).isThrownBy(job::throwIfLeaseLost).withMessageContaining("job 7");
    }

    /** The handler may already have thrown its work away. */
    @Test
    void aLostLeaseStaysLost() {
        job.loseLease("planted");

        job.renewed(SENT + 20 * SECOND);

        assertThat(job.isLeaseLost()).isTrue();
        assertThat(job.isBeatDue(SENT + 40 * SECOND)).as("no more heartbeats").isFalse();
        assertThat(givenUpAt(SENT + 90 * SECOND)).as("reported once").isFalse();
        assertThat(job.lostBecause()).isEqualTo("planted");
    }

    @Test
    void afterTheHandlerHasEndedNobodyInterruptsItsThread() {
        job.handlerEnded();

        job.loseLease("planted");

        assertThat(job.isLeaseLost()).isTrue();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    @Test
    void anInterruptThatCameJustBeforeTheEndIsCleared() {
        job.loseLease("planted");

        job.handlerEnded();

        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    /** The worker is closing. The job is still ours, and its lease has to be renewed until the handler has ended. */
    @Test
    void stoppingInterruptsTheHandlerWithoutCallingTheLeaseLost() {
        job.stop();

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(job.wasStopped()).isTrue();
        assertThat(job.isLeaseLost()).isFalse();
        assertThat(job.isBeatDue(SENT + 10 * SECOND)).isTrue();
    }

    /** Then the end of the handler has nothing to do with the worker's closing, and must not be put down to it. */
    @Test
    void aJobThatHasEndedOrIsLostCannotBeStopped() {
        job.handlerEnded();
        job.stop();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(job.wasStopped()).isFalse();

        RunningJob lost = runningJob(30);
        lost.loseLease("planted");
        lost.stop();
        assertThat(lost.wasStopped()).isFalse();
    }

    /**
     * Both at the same moment, many times: whoever comes first, the thread goes on to its next job without an interrupt. The
     * two threads start each round by spinning on a counter, because a barrier would let one of them go too early.
     */
    @Test
    void anInterruptNeverReachesTheNextJob() throws Exception {
        int rounds = 200_000;
        RunningJob[] jobs = new RunningJob[rounds];
        for (int i = 0; i < rounds; i++) {
            jobs[i] = runningJob(30);
        }
        AtomicInteger round = new AtomicInteger(-1);
        Thread heartbeater = Thread.ofPlatform().start(() -> {
            for (int i = 0; i < rounds; i++) {
                while (round.get() < i) {
                    Thread.onSpinWait();
                }
                jobs[i].loseLease("planted");
            }
        });
        int leaked = 0;
        for (int i = 0; i < rounds; i++) {
            round.set(i);
            for (int spin = i % 50; spin > 0; spin--) {
                Thread.onSpinWait();
            }
            jobs[i].handlerEnded();
            while (!jobs[i].isLeaseLost() && heartbeater.isAlive()) {
                Thread.onSpinWait();
            }
            if (Thread.interrupted()) {
                leaked++;
            }
        }
        heartbeater.join();

        assertThat(leaked).isZero();
        assertThat(jobs).allMatch(RunningJob::isLeaseLost);
    }

    private boolean givenUpAt(long time) {
        now = time;
        return job.giveUpIfOverdue();
    }

    private RunningJob runningJob(int leaseSeconds) {
        return new RunningJob(new ClaimedJob(7, "default", "test", "{}", 1, 20, UUID.randomUUID(),
                Duration.ofSeconds(leaseSeconds), SENT), () -> now);
    }
}
