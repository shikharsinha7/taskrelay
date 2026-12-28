package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.shikharsinha7.taskrelay.LeaseLostException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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

    // ---- the third reason for an interrupt: the handler has run for longer than it may

    @Test
    void theLimitCountsFromTheStartOfTheHandlerAndIncludesItsLastMoment() {
        RunningJob limited = limited(5);
        for (long time : new long[] {-1000 * SECOND, 0, 1000 * SECOND, SENT + 20 * SECOND}) { // it has to wait for a connection
            now = time;
            assertThat(limited.stopIfOverLimit()).as("not started").isEmpty();
        }
        limited.handlerStarts(null);

        now = SENT + 25 * SECOND - 1;
        assertThat(limited.stopIfOverLimit()).isEmpty();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();

        now = SENT + 25 * SECOND;
        Exception place = limited.stopIfOverLimit().orElseThrow();

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(limited.failsBecause()).isEqualTo("it ran for longer than its limit of 5 s");
        assertThat(place.getStackTrace()).as("where it was").anyMatch(line -> line.getMethodName().startsWith("theLimitCounts"));
        assertThat(limited.stopIfOverLimit()).as("once").isEmpty();
    }

    @Test
    void withoutALimitAHandlerMayRunForEver() {
        job.handlerStarts(null);
        now = SENT + 1_000_000 * SECOND;

        assertThat(job.stopIfOverLimit()).isEmpty();
    }

    /** It isn't lost: if the handler ends now, its result counts. But nobody renews it any more, so it ends, and then the handler is told. */
    @Test
    void atTheLimitTheLeaseIsStillOursAndIsLeftToEnd() {
        RunningJob limited = overLimit();

        assertThat(limited.isLeaseLost()).isFalse();
        assertThatCode(limited::throwIfLeaseLost).doesNotThrowAnyException();
        assertThat(limited.isBeatDue(now)).as("to note it in the history, at once").isTrue();
        limited.overLimitIsNoted();
        assertThat(limited.isBeatDue(SENT + 29 * SECOND)).as("and then no more").isFalse();

        now = SENT + 30 * SECOND;
        assertThat(limited.isLeaseLost()).isTrue();
        assertThat(limited.lostBecause()).isEqualTo("it ran for longer than its limit of 5 s, so its lease was not renewed any more");
        assertThat(limited.failsBecause()).as("still the first reason").isEqualTo("it ran for longer than its limit of 5 s");
    }

    /** The completion is on its way. It may take its time, for example because the database is slow. */
    @Test
    void aHandlerThatHasEndedIsNeverOverItsLimit() {
        RunningJob limited = limited(5);
        limited.handlerStarts(null);
        limited.handlerEnded();

        now = SENT + 25 * SECOND;

        assertThat(limited.stopIfOverLimit()).isEmpty();
        assertThat(limited.isOverLimit()).isFalse();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    /** The limit, a shutdown and a lost lease can come together. What came first is why the handler ends. */
    @Test
    void theFirstReasonForAnInterruptCounts() {
        RunningJob limitFirst = overLimit();
        limitFirst.stop();
        assertThat(limitFirst.wasStopped()).as("so its job is a failure and isn't given back").isFalse();
        assertThat(limitFirst.failsBecause()).contains("limit");

        RunningJob shutdownFirst = limited(5);
        shutdownFirst.handlerStarts(null);
        shutdownFirst.stop();
        now += 5 * SECOND;
        assertThat(shutdownFirst.stopIfOverLimit()).isEmpty();
        assertThat(shutdownFirst.wasStopped()).isTrue();
        assertThat(shutdownFirst.failsBecause()).isNull();
        assertThat(shutdownFirst.isBeatDue(SENT + 10 * SECOND)).as("and its lease is kept, as in any shutdown").isTrue();

        RunningJob lostFirst = limited(5);
        lostFirst.handlerStarts(null);
        lostFirst.loseLease("planted");
        now += 5 * SECOND;
        assertThat(lostFirst.stopIfOverLimit()).isEmpty();
        assertThat(lostFirst.failsBecause()).isEqualTo("planted");
    }

    /** Whatever the interrupt was for. The JDBC driver doesn't react to one, but it does to a closed connection. */
    @Test
    void aTransactionalHandlerThatGoesOnLosesItsConnectionAfterTwoSeconds() throws SQLException {
        List<String> closed = new ArrayList<>();
        RunningJob lost = limited(5);
        lost.handlerStarts(connection("lost", closed));
        lost.loseLease("planted");
        RunningJob stopped = limited(5);
        stopped.handlerStarts(connection("stopped", closed));
        stopped.stop();
        RunningJob fine = runningJob(30);
        fine.handlerStarts(connection("fine", closed));
        RunningJob ended = limited(5);
        ended.handlerStarts(connection("ended", closed));
        ended.stop();
        ended.handlerEnded();
        RunningJob plain = limited(5);
        plain.handlerStarts(null);
        plain.stop();

        now += 2 * SECOND - 1;
        for (RunningJob each : List.of(lost, stopped, fine, ended, plain)) {
            assertThat(each.disconnectIfItGoesOn()).isFalse();
        }
        now += 1;
        assertThat(lost.disconnectIfItGoesOn()).isTrue();
        assertThat(stopped.disconnectIfItGoesOn()).isTrue();
        for (RunningJob each : List.of(lost, stopped, fine, ended, plain)) {
            assertThat(each.disconnectIfItGoesOn()).as("not again, and nobody else").isFalse();
        }
        assertThat(closed).containsExactly("lost", "stopped");
    }

    @Test
    void aHandlerThatIsStillThereFiveSecondsAfterItsInterruptIsStuckUntilItEnds() {
        RunningJob limited = overLimit();
        now += 5 * SECOND - 1;
        assertThat(limited.isStuck()).isFalse();
        assertThat(limited.noticeIfStuck()).isEmpty();
        limited.loseLease("planted"); // a second interrupt doesn't start the clock again

        now += 1;
        assertThat(limited.isStuck()).isTrue();
        assertThat(limited.noticeIfStuck()).isPresent();
        assertThat(limited.noticeIfStuck()).as("once").isEmpty();

        limited.handlerEnded();
        assertThat(limited.isStuck()).isFalse();
        assertThat(limited.wasStuck()).isTrue();

        RunningJob closing = limited(5);
        closing.handlerStarts(null);
        closing.stop();
        now += 5 * SECOND;
        assertThat(closing.isStuck()).as("a worker that is closing needs no slots").isFalse();
    }

    private RunningJob limited(int seconds) {
        now = SENT;
        Thread.interrupted();
        return runningJob(30, Duration.ofSeconds(seconds));
    }

    /** Its limit of 5 s has just passed. */
    private RunningJob overLimit() {
        RunningJob limited = limited(5);
        limited.handlerStarts(null);
        now = SENT + 5 * SECOND;
        assertThat(limited.stopIfOverLimit()).isPresent();
        return limited;
    }

    /** It can only be aborted, and writes its name into the list when it is. */
    private static Connection connection(String name, List<String> closed) {
        return (Connection) Proxy.newProxyInstance(RunningJobTest.class.getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, arguments) -> {
                    assertThat(method.getName()).isEqualTo("abort");
                    closed.add(name);
                    return null;
                });
    }

    private boolean givenUpAt(long time) {
        now = time;
        return job.giveUpIfOverdue();
    }

    private RunningJob runningJob(int leaseSeconds) {
        return runningJob(leaseSeconds, null);
    }

    private RunningJob runningJob(int leaseSeconds, Duration maxRuntime) {
        return new RunningJob(new ClaimedJob(7, "default", "test", "{}", 1, 20, UUID.randomUUID(),
                Duration.ofSeconds(leaseSeconds), SENT, Duration.ZERO), maxRuntime, () -> now);
    }
}
