package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/** T-INV-6 under contention: sixteen threads enqueue one key at the same moment, a hundred times over. */
class EnqueueRaceTest {

    private static final int THREADS = 16;
    private static final int ROUNDS = 100;

    @Test
    void sixteenProducersWithOneDedupeKeyCreateOneJob() throws Exception {
        race("dedupe_key", (name, round) -> JobSpec.of("t").queue(name).dedupeKey("round-" + round).build());
    }

    @Test
    void sixteenCopiesOfOneRequestCreateOneJob() throws Exception {
        race("enqueue_key", (name, round) -> JobSpec.of("t").queue(name).enqueueKey("round-" + round).build());
    }

    private static void race(String key, Request request) throws Exception {
        TestDatabase database = TestDatabase.createMigrated();
        JobClient client = new JobClient(database.dataSource());
        CyclicBarrier together = new CyclicBarrier(THREADS);
        try (TestQueue queue = TestQueue.create(database);
                ExecutorService threads = Executors.newFixedThreadPool(THREADS)) {
            List<Future<List<Enqueued>>> producers = new ArrayList<>();
            for (int i = 0; i < THREADS; i++) {
                producers.add(threads.submit(() -> {
                    List<Enqueued> answers = new ArrayList<>();
                    try (Connection connection = queue.connect()) {
                        for (int round = 0; round < ROUNDS; round++) {
                            JobSpec spec = request.of(queue.name(), round);
                            together.await();
                            answers.add(client.enqueue(connection, spec));
                        }
                    }
                    return answers;
                }));
            }
            List<List<Enqueued>> answers = new ArrayList<>();
            for (Future<List<Enqueued>> producer : producers) {
                answers.add(producer.get());
            }

            for (int round = 0; round < ROUNDS; round++) {
                int r = round;
                List<Enqueued> sameKey = answers.stream().map(one -> one.get(r)).toList();
                assertThat(sameKey).as("round %d", round).filteredOn(answer -> !answer.deduplicated()).hasSize(1);
                assertThat(sameKey).as("round %d", round).extracting(Enqueued::jobId).containsOnly(sameKey.get(0).jobId());
            }
            assertThat(queue.row("SELECT count(*) AS n, count(DISTINCT " + key + ") AS keys FROM jobs"))
                    .satisfies(row -> assertThat(row.number("n")).isEqualTo(ROUNDS))
                    .satisfies(row -> assertThat(row.number("keys")).isEqualTo(ROUNDS));
        }
    }

    private interface Request {
        JobSpec of(String queue, int round);
    }
}
