package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class SlotPoolTest {

    @Test
    void everySlotRunsAJobAtTheSameTime() throws Exception {
        try (SlotPool slots = new SlotPool(3)) {
            CyclicBarrier allThree = new CyclicBarrier(4); // the three jobs and this test
            for (int i = 0; i < 3; i++) {
                slots.run(() -> await(allThree));
            }
            allThree.await(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aJobWithoutAFreeSlotIsRefusedAndNotKeptWaiting() throws InterruptedException {
        CountDownLatch end = new CountDownLatch(1);
        AtomicBoolean ran = new AtomicBoolean();
        try (SlotPool slots = new SlotPool(2)) {
            assertThat(slots.awaitFreeSlots()).isEqualTo(2);
            slots.run(() -> await(end));
            assertThat(slots.awaitFreeSlots()).isEqualTo(1);
            slots.run(() -> await(end));

            assertThatIllegalStateException().isThrownBy(() -> slots.run(() -> ran.set(true)));
            end.countDown();
        }
        assertThat(ran).isFalse();
    }

    @Test
    void waitingForASlotEndsWhenAJobEnds() throws Exception {
        CountDownLatch end = new CountDownLatch(1);
        try (SlotPool slots = new SlotPool(1); ExecutorService other = Executors.newSingleThreadExecutor()) {
            slots.run(() -> await(end));
            Future<Integer> free = other.submit(slots::awaitFreeSlots);
            assertThatExceptionOfType(TimeoutException.class)
                    .isThrownBy(() -> free.get(200, TimeUnit.MILLISECONDS));

            end.countDown();

            assertThat(free.get(10, TimeUnit.SECONDS)).isEqualTo(1);
        }
    }

    @Test
    void aJobThatThrowsGivesItsSlotBack() throws InterruptedException {
        try (SlotPool slots = new SlotPool(1)) {
            slots.run(() -> {
                throw new StackOverflowError("planted");
            });

            assertThat(slots.awaitFreeSlots()).isEqualTo(1);
        }
    }

    @Test
    void itIsIdleOnceTheLastJobHasEnded() {
        CountDownLatch end = new CountDownLatch(1);
        try (SlotPool slots = new SlotPool(2)) {
            assertThat(slots.awaitIdle(Duration.ZERO)).as("nothing has started yet").isTrue();
            slots.run(() -> await(end));
            slots.run(() -> sleep(100));

            assertThat(slots.awaitIdle(Duration.ofMillis(300))).as("one is still running").isFalse();
            end.countDown();
            assertThat(slots.awaitIdle(Duration.ofSeconds(10))).isTrue();
        }
    }

    /** Whoever closes the worker may be in a hurry. */
    @Test
    void anInterruptEndsTheWaitForTheLastJob() {
        CountDownLatch end = new CountDownLatch(1);
        try (SlotPool slots = new SlotPool(1)) {
            slots.run(() -> await(end));
            Thread.currentThread().interrupt();
            long start = System.nanoTime();

            assertThat(slots.awaitIdle(Duration.ofSeconds(10))).isFalse();

            assertThat(Thread.interrupted()).as("still set, and now cleared").isTrue();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
            end.countDown();
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
