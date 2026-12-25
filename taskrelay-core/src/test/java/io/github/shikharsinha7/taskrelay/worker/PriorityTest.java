package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** In what order real workers start the jobs of a queue. In each test all jobs are there before the first worker is. */
@Timeout(60)
class PriorityTest {

    private static TestDatabase database;
    private static JobClient client;

    @AutoClose
    private TestQueue queue;
    @AutoClose
    private Connection producer;

    /** In the order in which the handlers began. */
    private final List<Enqueued> started = Collections.synchronizedList(new ArrayList<>());
    private final List<Enqueued> enqueued = new ArrayList<>();
    private final Random random = new Random(5); // always the same jobs. What the workers make of them is up to the machine

    private record Enqueued(long id, int priority, Instant runAt, boolean keyed) {
    }

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        client = new JobClient(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
        producer = queue.connect();
    }

    /** One job at a time: the highest priority first, then the one that has been due the longest, then the one enqueued first. */
    @Test
    void withOneSlotTheOrderIsExact() throws Exception {
        for (int i = 0; i < 100; i++) {
            enqueue(random.nextInt(-10, 11), Instant.parse("2026-01-01T00:00:00Z").plusSeconds(random.nextInt(3)), null);
        }

        runAllWith(1);

        assertThat(started).containsExactlyElementsOf(enqueued.stream().sorted(Comparator.comparing(Enqueued::priority).reversed()
                .thenComparing(Enqueued::runAt).thenComparing(Enqueued::id)).toList());
    }

    /**
     * With several there is no exact order. A claim steps over a job that another worker is claiming at that moment, and between a claim
     * and the first line of its handler a thread can be slow. But nobody takes a job while a more urgent one is free. So when a job
     * starts, each more urgent one that hasn't started is in the hands of one of the other eleven, and nobody has more than one.
     */
    @Test
    void withTwelveWorkersAJobOvertakesOnlyWhatTheOtherElevenAreAboutToStart() throws Exception {
        for (int i = 0; i < 600; i++) {
            enqueue(random.nextInt(-10, 11), Instant.parse("2026-01-01T00:00:00Z"), null);
        }

        runAllWith(12);

        assertThat(started).containsExactlyInAnyOrderElementsOf(enqueued);
        for (int i = 0; i < started.size(); i++) {
            int priority = started.get(i).priority();
            assertThat(started.subList(i, started.size()).stream().filter(later -> later.priority() > priority))
                    .as("more urgent than %s, and started later", started.get(i)).hasSizeLessThanOrEqualTo(11);
        }
    }

    /** Between jobs with and without a serialization key the priority doesn't count. They take turns, and here one kind is all urgent. */
    @Test
    void jobsWithAndWithoutAKeyTakeTurnsWhateverTheirPriorities() throws Exception {
        for (int i = 0; i < 10; i++) {
            enqueue(10, Instant.EPOCH, null);
            enqueue(-10, Instant.EPOCH, "key-" + i);
        }

        runAllWith(1);

        boolean first = started.getFirst().keyed();
        assertThat(started).extracting(Enqueued::keyed)
                .containsExactlyElementsOf(IntStream.range(0, 20).mapToObj(i -> first == (i % 2 == 0)).toList());
    }

    // ---- helpers

    private void enqueue(int priority, Instant runAt, String key) throws SQLException {
        long id = client.enqueue(producer, JobSpec.of("test").queue(queue.name()).priority(priority).runAt(runAt)
                .serializationKey(key).build()).jobId();
        enqueued.add(new Enqueued(id, priority, runAt, key != null));
    }

    /** Workers with one slot each. */
    private void runAllWith(int workers) throws Exception {
        List<Worker> running = new ArrayList<>();
        try (HikariDataSource pool = pool(4 * workers)) {
            try {
                for (int i = 0; i < workers; i++) {
                    running.add(Worker.on(pool).queues(queue.name()).slots(1).handler("test", job -> {
                        started.add(enqueued.stream().filter(one -> one.id() == job.jobId()).findFirst().orElseThrow());
                        Thread.sleep(job.jobId() % 3);
                    }).start());
                }
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(started).hasSize(enqueued.size()));
            } finally {
                running.forEach(Worker::close);
            }
        }
    }

    private static HikariDataSource pool(int connections) {
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(connections);
        return new HikariDataSource(config);
    }
}
