package io.github.shikharsinha7.taskrelay.worker;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A fixed number of threads that run jobs. There is no waiting line: a job gets a thread at once, or it isn't taken. A
 * job that waited here would use up its lease while nobody works on it.
 *
 * <p>One thread, the poller, asks for free slots and fills them. So the number it was told can only grow until it acts.
 */
final class SlotPool implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SlotPool.class);

    private final int size;
    private final ExecutorService threads;
    private int busy; // guarded by this

    SlotPool(int size) {
        this.size = size;
        this.threads = Executors.newFixedThreadPool(size, Thread.ofPlatform().name("taskrelay-slot-", 1).factory());
    }

    /** Waits until at least one slot is free. Returns how many are. */
    synchronized int awaitFreeSlots() throws InterruptedException {
        while (busy == size) {
            wait();
        }
        return size - busy;
    }

    void run(Runnable job) {
        take();
        threads.execute(() -> {
            try {
                job.run();
            } catch (Throwable e) {
                log.error("a job ended with an error that its runner should have dealt with", e);
            } finally {
                giveBack();
            }
        });
    }

    private synchronized void take() {
        if (busy == size) {
            throw new IllegalStateException("all " + size + " slots are busy");
        }
        busy++;
    }

    private synchronized void giveBack() {
        busy--;
        notifyAll();
    }

    /** Takes no more jobs, and waits for the running ones to end. */
    @Override
    public void close() {
        threads.close();
    }
}
