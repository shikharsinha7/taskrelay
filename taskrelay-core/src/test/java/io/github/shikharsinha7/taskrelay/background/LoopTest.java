package io.github.shikharsinha7.taskrelay.background;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class LoopTest {

    private static final Duration LONG = Duration.ofHours(1);

    @Test
    void itRepeatsTheStepAndWaitsAsLongAsTheStepSays() throws InterruptedException {
        CountDownLatch three = new CountDownLatch(3);
        long start = System.nanoTime();
        try (Loop _ = Loop.start("test", () -> {
            three.countDown();
            return Duration.ofMillis(100);
        })) {
            assertThat(three.await(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    }

    /** An Error as well as an exception. The thread would otherwise be gone, and nobody would notice. */
    @Test
    void nothingAStepThrowsEndsTheLoop() throws InterruptedException {
        AtomicInteger steps = new AtomicInteger();
        CountDownLatch third = new CountDownLatch(1);
        try (Loop _ = Loop.start("test", () -> {
            switch (steps.incrementAndGet()) {
                case 1 -> throw new IllegalStateException("planted");
                case 2 -> throw new StackOverflowError("planted");
                default -> third.countDown();
            }
            return LONG;
        })) {
            assertThat(third.await(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(steps).hasValue(3);
    }

    @Test
    void afterAFailureItWaitsBeforeTryingAgain() throws InterruptedException {
        AtomicInteger steps = new AtomicInteger();
        try (Loop _ = Loop.start("test", () -> {
            steps.incrementAndGet();
            throw new IllegalStateException("planted");
        })) {
            Thread.sleep(500);
        }
        assertThat(steps).hasValue(1);
    }

    @Test
    void closingEndsALoopThatIsWaiting() throws InterruptedException {
        CountDownLatch waiting = new CountDownLatch(1);
        Loop loop = Loop.start("test", () -> {
            waiting.countDown();
            return LONG;
        });
        waiting.await();

        loop.close(); // returns, or the test times out
    }

    @Test
    void closingEndsAStepThatIsWaiting() throws InterruptedException {
        CountDownLatch waiting = new CountDownLatch(1);
        Loop loop = Loop.start("test", () -> {
            waiting.countDown();
            new CountDownLatch(1).await();
            return LONG;
        });
        waiting.await();

        loop.close();
    }

    /** A poller must not be cut off between claiming a job and starting it. */
    @Test
    void closingLetsAWorkingStepFinishAndStartsNoOther() throws InterruptedException {
        CountDownLatch working = new CountDownLatch(1);
        AtomicBoolean finished = new AtomicBoolean();
        AtomicInteger steps = new AtomicInteger();
        Loop loop = Loop.start("test", () -> {
            steps.incrementAndGet();
            working.countDown();
            long until = System.nanoTime() + Duration.ofMillis(300).toNanos();
            while (System.nanoTime() < until) {
                Thread.onSpinWait();
            }
            finished.set(true);
            return Duration.ZERO;
        });
        working.await();

        loop.close();

        assertThat(finished).isTrue();
        assertThat(steps).hasValue(1);
    }
}
