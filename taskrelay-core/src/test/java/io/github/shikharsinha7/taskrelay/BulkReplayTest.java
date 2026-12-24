package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.within;

import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Many dead jobs at once. What a replay does to one job is in ReplayTest and RetryStatementTest. */
class BulkReplayTest {

    private static TestDatabase database;
    private static JobClient client;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
        client = new JobClient(database.dataSource());
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    @Test
    void theOldestDeadJobsOfThisQueueComeBackAndNoMoreThanAskedFor() throws SQLException {
        List<Long> dead = List.of(dead(), dead(), dead());
        long succeeded = queue.enqueue();
        queue.complete(queue.claimOne("w"));
        try (TestQueue other = TestQueue.create(database)) {
            long elsewhere = other.enqueue();
            other.fail(other.claimOne("w"), "x", true);

            assertThat(client.replayDead(queue.name(), 2, Duration.ZERO)).isEqualTo(new BulkReplay(2, 0));

            assertThat(statuses(dead)).containsExactly("queued", "queued", "dead");
            assertThat(other.status(elsewhere)).isEqualTo("dead");
        }
        assertThat(client.replayDead(queue.name(), 2, Duration.ZERO)).as("the rest").isEqualTo(new BulkReplay(1, 0));
        assertThat(client.replayDead(queue.name(), 2, Duration.ZERO)).as("nothing left").isEqualTo(new BulkReplay(0, 0));
        assertThat(queue.status(succeeded)).isEqualTo("succeeded");
    }

    /** Thousands of jobs that come back in the same second can kill again whatever killed them. */
    @Test
    void theyComeBackAtEqualDistances() throws SQLException {
        List<Long> dead = List.of(dead(), dead(), dead(), dead());

        client.replayDead(queue.name(), 100, Duration.ofMinutes(4));

        Instant first = queue.job(dead.getFirst()).time("run_at");
        assertThat(queue.claim("w", 10)).as("ready now").hasSize(1);
        for (int i = 1; i < 4; i++) {
            assertThat(queue.job(dead.get(i)).time("run_at"))
                    .isCloseTo(first.plus(Duration.ofMinutes(i)), within(2, ChronoUnit.SECONDS));
        }
    }

    /** The same budget, the same beginning of the backoff. Otherwise it would matter how a job is replayed. */
    @Test
    void eachIsReplayedJustLikeASingleOne() throws SQLException {
        long single = deadAfterTwoOfTwoAttempts();
        long inBulk = deadAfterTwoOfTwoAttempts();
        client.replay(single);
        client.replayDead(queue.name(), 10, Duration.ZERO);

        for (String column : List.of("status", "attempts", "max_attempts", "attempts_before", "last_error", "finished_at")) {
            assertThat(queue.job(inBulk).get(column)).as(column).isEqualTo(queue.job(single).get(column));
        }
        assertThat(queue.job(inBulk).number("max_attempts")).isEqualTo(4);
        assertThat(queue.job(inBulk).number("attempts_before")).isEqualTo(2);
        assertThat(queue.attempts(inBulk)).hasSize(2);
    }

    /** More of them than fit into one look at the table, and all of them older than the ones that can be replayed. */
    @Test
    void jobsWhoseKeyIsTakenAreSkippedAndDoNotHideTheOthers() throws SQLException {
        List<Long> blocked = List.of(dead("a"), dead("b"), dead("c"), dead("d"), dead("e"));
        List<Long> free = List.of(dead(), dead(), dead());
        for (String key : List.of("a", "b", "c", "d", "e")) {
            queue.enqueue(Map.of("dedupe_key", key));
        }

        assertThat(client.replayDead(queue.name(), 2, Duration.ZERO)).isEqualTo(new BulkReplay(2, 5));

        assertThat(statuses(blocked)).containsOnly("dead");
        assertThat(statuses(free)).containsExactly("queued", "queued", "dead");
    }

    @Test
    void ofTwoDeadJobsWithTheSameKeyTheOlderComesBack() throws SQLException {
        List<Long> twins = List.of(dead("a"), dead("a"));
        long last = dead();

        assertThat(client.replayDead(queue.name(), 10, Duration.ZERO)).isEqualTo(new BulkReplay(2, 1));

        assertThat(statuses(twins)).containsExactly("queued", "dead");
        assertThat(queue.status(last)).isEqualTo("queued");
    }

    /** A producer takes the key after the dead jobs have been looked up, and somebody else replays another one by hand. */
    @Test
    void whatChangesInTheMeantimeDoesNotStopTheRest() throws SQLException {
        long overtaken = dead("a");
        long byHand = dead();
        long last = dead();
        AtomicBoolean done = new AtomicBoolean();
        JobClient slow = new JobClient(Hooks.before("replay_dead", database, () -> {
            if (!done.getAndSet(true)) {
                queue.enqueue(Map.of("dedupe_key", "a"));
                client.replay(byHand);
            }
            return null;
        }));

        assertThat(slow.replayDead(queue.name(), 10, Duration.ZERO)).isEqualTo(new BulkReplay(1, 1));

        assertThat(statuses(List.of(overtaken, byHand, last))).containsExactly("dead", "queued", "queued");
    }

    /** With an error that isn't about a key, for example because the database goes away, nobody must hear that all is well. */
    @Test
    void anyOtherErrorIsPassedOn() throws SQLException {
        dead();
        JobClient unlucky = new JobClient(Hooks.before("replay_dead", database, () -> {
            throw new SQLException("gone", "08006");
        }));

        assertThatExceptionOfType(SQLException.class)
                .isThrownBy(() -> unlucky.replayDead(queue.name(), 10, Duration.ZERO)).withMessage("gone");
    }

    @Test
    void anUnknownQueueAndSillyNumbersAreRefused() {
        assertThatExceptionOfType(QueueNotFoundException.class)
                .isThrownBy(() -> client.replayDead("emial", 10, Duration.ZERO)).withMessage("no queue called emial");
        for (int limit : List.of(0, 1001)) {
            assertThatIllegalArgumentException().isThrownBy(() -> client.replayDead(queue.name(), limit, Duration.ZERO));
        }
        for (Duration spread : List.of(Duration.ofSeconds(-1), Duration.ofDays(1).plusSeconds(1))) {
            assertThatIllegalArgumentException().isThrownBy(() -> client.replayDead(queue.name(), 10, spread));
        }
    }

    private long dead() throws SQLException {
        return dead(Map.of());
    }

    private long dead(String dedupeKey) throws SQLException {
        return dead(Map.of("dedupe_key", dedupeKey));
    }

    private long dead(Map<String, Object> job) throws SQLException {
        long id = queue.enqueue(job);
        queue.fail(queue.claimOne("w"), "x", true);
        return id;
    }

    private long deadAfterTwoOfTwoAttempts() throws SQLException {
        long id = queue.enqueue(Map.of("max_attempts", 2));
        for (int i = 0; i < 2; i++) {
            queue.makeReady(id);
            queue.fail(queue.claimOne("w"), "down", false);
        }
        assertThat(queue.status(id)).isEqualTo("dead");
        return id;
    }

    private List<String> statuses(List<Long> jobs) throws SQLException {
        List<String> statuses = new ArrayList<>();
        for (long id : jobs) {
            Row job = queue.job(id);
            statuses.add(job.text("status"));
        }
        return statuses;
    }
}
