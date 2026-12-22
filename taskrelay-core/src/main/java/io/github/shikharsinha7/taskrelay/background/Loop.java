package io.github.shikharsinha7.taskrelay.background;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs one step over and over on a thread of its own, until it is closed. The step says how long to wait before the next
 * one.
 *
 * <p>Nothing a step throws ends the loop. A poller or a heartbeater that died of one bad moment would leave a process that
 * looks healthy and does nothing, which is worse than one that keeps trying.
 */
public final class Loop implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Loop.class);

    private static final Duration WAIT_AFTER_A_FAILURE = Duration.ofSeconds(1);

    private final String name;
    private final Step step;
    private final Thread thread;
    private volatile boolean closed;

    private Loop(String name, Step step) {
        this.name = name;
        this.step = step;
        this.thread = Thread.ofPlatform().name("taskrelay-" + name).unstarted(this::run);
    }

    public static Loop start(String name, Step step) {
        Loop loop = new Loop(name, step);
        loop.thread.start();
        return loop;
    }

    private void run() {
        boolean failing = false;
        while (!closed) {
            Duration wait;
            try {
                wait = step.run();
                if (failing) {
                    log.info("the {} works again", name);
                    failing = false;
                }
            } catch (InterruptedException e) {
                continue; // close() did this, so "closed" is true now
            } catch (Throwable e) {
                if (!failing && !closed) {
                    log.warn("the {} failed and keeps trying; the next line about it is when it works again", name, e);
                }
                failing = true;
                wait = WAIT_AFTER_A_FAILURE;
            }
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                // the same
            }
        }
    }

    /** Ends the loop and waits for it. A step that is waiting is interrupted; one that is working finishes first. */
    @Override
    public void close() {
        closed = true;
        thread.interrupt();
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    public interface Step {

        /** Does the work once. Returns how long to wait before the next time; zero for "again at once". */
        Duration run() throws Exception;
    }
}
