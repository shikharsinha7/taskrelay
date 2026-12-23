package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/**
 * Sixteen workers empty a queue of 20,000 jobs together. Every job goes to exactly one of them, and what each worker was
 * told agrees with what the database wrote down: the owner, the token, and one attempt per job.
 */
class ExclusiveClaimTest {

    private static final int JOBS = 20_000;
    private static final int WORKERS = 16;
    private static final int SLOTS = 5;

    @Test
    void everyJobIsClaimedOnceAndTheAttemptRowsMatch() throws Exception {
        TestDatabase database = TestDatabase.createMigrated();
        try (HikariDataSource pool = pool(database); TestQueue queue = TestQueue.create(database);
                ExecutorService threads = Executors.newFixedThreadPool(WORKERS)) {
            queue.setLeaseSeconds(3600); // nothing may expire: this test is about claiming
            queue.execute("INSERT INTO jobs (queue, type) SELECT ?, 'test' FROM generate_series(1, ?)",
                    queue.name(), JOBS);

            CyclicBarrier together = new CyclicBarrier(WORKERS);
            List<Future<List<String>>> workers = new ArrayList<>();
            for (int i = 0; i < WORKERS; i++) {
                String id = "worker-" + i;
                workers.add(threads.submit(() -> {
                    Claimer claimer = new Claimer(new QueueDatabase(pool), id, List.of(queue.name()));
                    together.await();
                    return claimUntilEmpty(claimer, id);
                }));
            }
            List<String> claimed = new ArrayList<>();
            for (Future<List<String>> worker : workers) {
                claimed.addAll(worker.get());
            }

            assertThat(claimed).hasSize(JOBS).doesNotHaveDuplicates();
            assertThat(claimed).containsExactlyInAnyOrderElementsOf(queue.rows("""
                    SELECT concat_ws(' ', j.id, j.worker_id, j.lease_token) AS owner
                    FROM jobs j WHERE status = 'running' AND attempts = 1
                    """).stream().map(row -> row.text("owner")).toList());
            Row attempts = queue.row("""
                    SELECT count(*) AS rows, count(*) FILTER (WHERE a.attempt_no = 1 AND a.outcome IS NULL
                           AND a.lease_token = j.lease_token AND a.worker_id = j.worker_id) AS matching
                    FROM job_attempts a JOIN jobs j ON j.id = a.job_id
                    """);
            assertThat(attempts.number("rows")).isEqualTo(JOBS);
            assertThat(attempts.number("matching")).isEqualTo(JOBS);
        }
    }

    /** Each claimed job as "id worker token". A repeated job would be a repeated id, with another worker or token. */
    private static List<String> claimUntilEmpty(Claimer claimer, String workerId) throws Exception {
        List<String> mine = new ArrayList<>();
        while (true) {
            List<ClaimedJob> jobs = claimer.claim(SLOTS);
            if (jobs.isEmpty()) {
                return mine;
            }
            assertThat(jobs).hasSizeLessThanOrEqualTo(SLOTS);
            jobs.forEach(job -> mine.add(job.id() + " " + workerId + " " + job.leaseToken()));
        }
    }

    private static HikariDataSource pool(TestDatabase database) {
        HikariConfig config = new HikariConfig();
        config.setDataSource(database.dataSource());
        config.setMaximumPoolSize(WORKERS);
        return new HikariDataSource(config);
    }
}
