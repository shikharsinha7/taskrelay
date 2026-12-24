package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;

/**
 * A job that kills its worker every time: not an exception, but the end of the process, as when the JVM runs out of memory or
 * a native library crashes. So the workers here are processes of their own, and they really die.
 */
@Timeout(120)
class PoisonPillTest {

    private static final int HALTED = 137;

    @Test
    void aJobThatKillsItsWorkerEveryTimeEndsDeadAndCanBeReplayedOnceItIsFixed() throws Exception {
        TestDatabase database = TestDatabase.createMigrated();
        try (TestQueue queue = TestQueue.create(database, 20, 1); // a lease of one second
                Reaper _ = Reaper.start(database.dataSource(), Duration.ofMillis(100))) {
            long id = queue.enqueue(Map.of("type", "poison", "max_attempts", 3));

            for (int attempt = 1; attempt <= 3; attempt++) {
                queue.makeReady(id); // skips the backoff
                runAWorkerUntilItDies(database, queue.name());
                await().untilAsserted(() -> assertThat(queue.status(id)).isNotEqualTo("running"));
                assertThat(queue.status(id)).isEqualTo(attempt < 3 ? "queued" : "dead");
            }
            assertThat(outcomes(queue, id)).containsExactly("lease_expired", "lease_expired", "lease_expired");
            assertThat(queue.attempts(id)).extracting(attempt -> attempt.text("worker_id")).doesNotHaveDuplicates();
            assertThat(queue.job(id).text("last_error")).startsWith("lease expired (worker ").endsWith(" presumed dead)");

            new JobClient(database.dataSource()).replay(id);
            try (Worker _ = Worker.on(database.dataSource()).queues(queue.name()).handler("poison", job -> { }).start()) {
                await().untilAsserted(() -> assertThat(queue.status(id)).isEqualTo("succeeded"));
            }
            assertThat(outcomes(queue, id)).containsExactly("lease_expired", "lease_expired", "lease_expired", "succeeded");
        }
    }

    private static List<String> outcomes(TestQueue queue, long id) throws Exception {
        return queue.attempts(id).stream().map(attempt -> attempt.text("outcome")).toList();
    }

    private static void runAWorkerUntilItDies(TestDatabase database, String queue) throws Exception {
        Process worker = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Duser.timezone=UTC", "-cp", classpath(), DoomedWorker.class.getName(),
                database.url(), database.username(), database.password(), queue).redirectErrorStream(true).start();
        try {
            String output = new String(worker.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertThat(worker.waitFor()).as(output).isEqualTo(HALTED);
        } finally {
            worker.destroyForcibly();
        }
    }

    /** Where the classes that the other process needs were loaded from. */
    private static String classpath() throws Exception {
        Set<String> places = new LinkedHashSet<>();
        for (Class<?> needed : List.of(Worker.class, DoomedWorker.class, PGSimpleDataSource.class, LoggerFactory.class,
                ch.qos.logback.classic.Logger.class, ch.qos.logback.core.Appender.class)) {
            places.add(Path.of(needed.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
        }
        return String.join(File.pathSeparator, places);
    }

    /** The other process. It works through its queue until it meets the pill. */
    static final class DoomedWorker {

        public static void main(String[] arguments) {
            Thread.ofPlatform().daemon().start(DoomedWorker::endWithTheTest);
            PGSimpleDataSource database = new PGSimpleDataSource();
            database.setUrl(arguments[0]);
            database.setUser(arguments[1]);
            database.setPassword(arguments[2]);
            Worker.on(database).queues(arguments[3]).handler("poison", job -> Runtime.getRuntime().halt(HALTED)).start();
        }

        /**
         * If the test's JVM is killed, nobody stops this process. It would go on asking the same port for work, and one day
         * another test would listen there. Standard input is a pipe from that JVM, and it ends with it.
         */
        private static void endWithTheTest() {
            try {
                while (System.in.read() >= 0) {
                    // nobody writes
                }
            } catch (IOException e) {
                // the same
            }
            Runtime.getRuntime().halt(1);
        }
    }
}
