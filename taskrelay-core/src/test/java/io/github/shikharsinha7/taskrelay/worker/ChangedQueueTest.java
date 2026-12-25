package io.github.shikharsinha7.taskrelay.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.QueueAdmin;
import io.github.shikharsinha7.taskrelay.QueueSettings;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What it means to the workers when somebody pauses their queue or changes its lease. */
@Timeout(60)
class ChangedQueueTest {

    private static TestDatabase database;
    private static QueueAdmin queues;
    private static JobClient client;

    @AutoClose
    private TestQueue queue;

    /** How often a worker has looked for plain jobs. It looks for keyed ones just as often. */
    private final AtomicInteger looks = new AtomicInteger();

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        queues = new QueueAdmin(database.dataSource());
        client = new JobClient(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    /**
     * The moment that a pause can't cover. A claim has begun and is held up in the middle: somebody has written the row of the attempt
     * that it wants to write, and hasn't committed. Then the queue is paused, and the pause returns at once. The claim goes on with what
     * it saw at the beginning, and takes its job. It's the last one. The next statement sees the pause, even the next of the same call.
     */
    @ParameterizedTest
    @ValueSource(strings = {"plain", "keyed"})
    void aClaimThatIsUnderWayDuringThePauseStillTakesItsJobAndTheNextOneTakesNothing(String kind) throws Exception {
        boolean keyed = kind.equals("keyed");
        long first = queue.enqueue(keyed ? Map.of("serialization_key", "a") : Map.of());
        long second = queue.enqueue(Map.of("serialization_key", "b"));
        try (Connection inTheWay = queue.connect(); Connection ours = queue.connect();
                ExecutorService thread = Executors.newSingleThreadExecutor()) {
            inTheWay.setAutoCommit(false);
            TestQueue.execute(inTheWay, "INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)"
                    + " VALUES (?, 1, 'nobody', gen_random_uuid())", first);
            Claimer claimer = new Claimer(new QueueDatabase(database.dataSource(ours)), "w", List.of(queue.name()));
            Future<List<ClaimedJob>> claiming = thread.submit(() -> claimer.claim(5));
            queue.waitUntilBlocked(ours);

            queues.pause(queue.name());

            assertThat(queue.status(first)).as("when the pause has returned").isEqualTo("queued");
            inTheWay.rollback();
            assertThat(claiming.get()).extracting(ClaimedJob::id).containsExactly(first);
            assertThat(queue.status(first)).isEqualTo("running");
            assertThat(new Claimer(new QueueDatabase(database.dataSource()), "w", List.of(queue.name())).claim(5)).isEmpty();
            assertThat(queue.status(second)).isEqualTo("queued");
        }
    }

    @Test
    void whatIsRunningGoesOnToItsEndAndNothingElseBeginsUntilTheQueueIsResumed() throws Exception {
        long running = queue.enqueue();
        CountDownLatch begun = new CountDownLatch(1);
        CountDownLatch mayEnd = new CountDownLatch(1);
        try (Worker _ = worker(2, job -> {
            begun.countDown();
            mayEnd.await(20, TimeUnit.SECONDS);
        })) {
            assertThat(begun.await(10, TimeUnit.SECONDS)).isTrue();

            queues.pause(queue.name());
            long waiting = client.enqueue(JobSpec.of("test").queue(queue.name()).build()).jobId();
            long waitingWithAKey = client.enqueue(JobSpec.of("test").queue(queue.name()).serializationKey("a").build()).jobId();
            mayEnd.countDown();

            await().untilAsserted(() -> assertThat(queue.status(running)).isEqualTo("succeeded"));
            awaitAnotherLook();
            assertThat(List.of(queue.status(waiting), queue.status(waitingWithAKey))).containsOnly("queued");

            queues.resume(queue.name());
            await().untilAsserted(() ->
                    assertThat(List.of(queue.status(waiting), queue.status(waitingWithAKey))).containsOnly("succeeded"));
        }
    }

    /** A failure, a dead worker and a replay all bring jobs back into the queue. There they wait like the others. */
    @Test
    void whatComesBackIntoAPausedQueueWaitsToo() throws Exception {
        long failing = queue.enqueue();
        long lost = queue.enqueue(Map.of("run_at", Instant.now().plusSeconds(3600)));
        long dead = queue.enqueue(Map.of("run_at", Instant.now().plusSeconds(3600)));
        CountDownLatch begun = new CountDownLatch(1);
        CountDownLatch mayEnd = new CountDownLatch(1);
        try (Worker _ = worker(1, job -> {
            if (job.jobId() == failing && job.attempt() == 1) {
                begun.countDown();
                mayEnd.await(20, TimeUnit.SECONDS);
                throw new IllegalStateException("planted");
            }
        })) {
            assertThat(begun.await(10, TimeUnit.SECONDS)).isTrue(); // the only slot is busy, so the other two are ours
            queue.makeReady(lost);
            queue.expireLease(queue.claimOne("a worker that dies").id());
            queue.makeReady(dead);
            queue.fail(queue.claimOne("w"), "planted", true);

            queues.pause(queue.name());
            mayEnd.countDown();
            client.replay(dead);

            for (long job : List.of(failing, lost, dead)) {
                await().untilAsserted(() -> assertThat(queue.status(job)).isEqualTo("queued"));
                queue.makeReady(job); // the backoff goes on during a pause, and here it's over
            }
            awaitAnotherLook();
            assertThat(queue.rows("SELECT status, attempts FROM jobs WHERE queue = ?", queue.name()))
                    .extracting(job -> job.text("status") + " " + job.number("attempts")).containsOnly("queued 1");

            queues.resume(queue.name());
            for (long job : List.of(failing, lost, dead)) {
                await().untilAsserted(() -> assertThat(queue.status(job)).isEqualTo("succeeded"));
            }
        }
    }

    @Test
    void aJobInAPausedQueueCanBeCancelled() throws SQLException {
        long id = queue.enqueue();
        queues.pause(queue.name());

        client.cancel(id);

        assertThat(queue.status(id)).isEqualTo("cancelled");
    }

    /**
     * A lease of one second, and then the queue gets a longer one while the job is running. The heartbeats go on with one second. If
     * they didn't, a worker that dies now would be missed only after a minute, and the worker's own deadline would be wrong.
     */
    @Test
    void aNewLeaseIsForTheNextClaimAndNotForAJobThatIsRunning() throws Exception {
        queue.setLeaseSeconds(1);
        long running = queue.enqueue();
        CountDownLatch mayEnd = new CountDownLatch(1);
        try (Worker _ = worker(1, job -> mayEnd.await(20, TimeUnit.SECONDS))) {
            await().untilAsserted(() -> assertThat(queue.status(running)).isEqualTo("running"));

            queues.put(queue.name(), new QueueSettings(null, Duration.ofSeconds(60), null));

            Row changed = queue.job(running);
            await().untilAsserted(() -> assertThat(queue.job(running).time("updated_at")).as("a heartbeat").isAfter(changed.time("updated_at")));
            assertThat(leaseOf(running)).isEqualTo(Duration.ofSeconds(1));
            long next = queue.enqueue();
            mayEnd.countDown();
            await().untilAsserted(() -> assertThat(queue.status(next)).isEqualTo("succeeded"));
        }
        long last = queue.enqueue();
        queue.claimOne("w");
        assertThat(leaseOf(last)).isEqualTo(Duration.ofSeconds(60));
    }

    // ---- helpers

    private Worker worker(int slots, JobHandler handler) {
        return Worker.on(Hooks.before("claim_batch", database, looks::incrementAndGet)).queues(queue.name()).slots(slots)
                .reapEvery(Duration.ofMillis(100)).handler("test", handler).start();
    }

    /** The next look at the jobs, of both kinds, is over when the one after it begins. What it found is for the test to see. */
    private void awaitAnotherLook() {
        int before = looks.get();
        await().untilAsserted(() -> assertThat(looks.get()).isGreaterThanOrEqualTo(before + 2));
    }

    /** At the claim and with every heartbeat, both times are set by the same statement. */
    private Duration leaseOf(long id) throws SQLException {
        Row job = queue.job(id);
        return Duration.between(job.time("updated_at"), job.time("lease_until"));
    }
}
