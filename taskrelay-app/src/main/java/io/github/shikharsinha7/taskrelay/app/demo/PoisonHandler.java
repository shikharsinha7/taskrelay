package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.JobHandler;

/**
 * Ends its worker's JVM on the spot, as a crash in native code or the kernel's OOM killer would: no shutdown hook runs, and
 * nobody tells the database. {@code scripts/chaos.sh} plants a few of these. Nothing in Compose starts a dead worker again, so
 * a job of this type without {@code max_attempts} goes on until there is none left.
 */
public final class PoisonHandler implements JobHandler {

    public static final String TYPE = "poison";

    @Override
    public void handle(JobContext job) {
        Runtime.getRuntime().halt(137); // the exit code of a process that got SIGKILL
    }
}
