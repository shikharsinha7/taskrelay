package io.github.shikharsinha7.taskrelay.chaos;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.Kind;
import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.Result;
import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.WakeUp;
import io.github.shikharsinha7.taskrelay.chaos.Fate.Odds;
import io.github.shikharsinha7.taskrelay.chaos.Fate.What;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Twelve workers, 3,000 jobs and a lease of one second. Of a hundred runs of a handler about two end with the death of their
 * worker, two outlive their lease in a frozen worker, and five fail. Once with each kind of handler, each in a database of its
 * own. A third of the jobs have a serialization key, one of 25.
 *
 * <p>Here the workers share one JVM, and they die where the test wants them to, inside a handler. scripts/chaos.sh kills whole
 * processes, wherever they happen to be.
 */
@Tag("chaos")
@Timeout(300)
class ChaosTest {

    private static final int JOBS = 3000;
    private static final int WORKERS = 12;
    private static final Odds ODDS = new Odds(2, 2, 5);
    private static final int KEYS = 25;

    /** One plan for all three: the same runs of the same jobs go wrong. -Dchaos.seed=... repeats the plan of an earlier run. */
    private static final long SEED = Long.getLong("chaos.seed", System.nanoTime());

    /**
     * The work and the completion are one transaction, so work that was done twice counts once. And for the jobs of one key, what
     * counts was done one after the other: each has read the count that the one before it has written.
     */
    @Test
    void transactionalWorkCountsExactlyOnce() throws Exception {
        Result result = run(Kind.TRANSACTIONAL);

        assertThat(result.violations()).isEmpty();
        assertThat(result.effects()).isEqualTo(JOBS);
        assertThat(result.countPerKey()).hasSize(KEYS).allSatisfy((key, count) -> assertThat(count).as(key).isEqualTo(JOBS / 3 / KEYS));
    }

    /** No better protected than the plain one, but doing it again changes nothing. */
    @Test
    void idempotentWorkMayBeRepeatedAndCountsOnce() throws Exception {
        Result result = run(Kind.IDEMPOTENT);

        assertThat(result.violations()).isEmpty();
        assertThat(result.effects()).isEqualTo(JOBS);
    }

    /**
     * This one has to be caught. If the check found nothing here, its silence about the other two would mean nothing either.
     * It reports work that was done more than once, and never a job whose work is missing.
     */
    @Test
    void plainWorkIsDoneMoreThanOnceAndTheCheckSaysSo() throws Exception {
        Result result = run(Kind.PLAIN);

        assertThat(result.violations()).containsOnlyKeys("v_effect_exactly_once");
        assertThat(result.violations().get("v_effect_exactly_once")).allMatch(job -> job.number("effects") > 1);
        assertThat(result.effects()).isEqualTo(result.timesWorked());
    }

    /** What holds for every kind of handler: no job is lost, and everything that was planned has happened. */
    private Result run(Kind kind) throws Exception {
        ChaosRun chaos = new ChaosRun(kind, JOBS, WORKERS, ODDS, WakeUp.ANY_TIME, KEYS, SEED);
        System.out.println(chaos + " begins"); // now, because a run that hangs never gets to its summary
        Result result = chaos.run();
        System.out.println(chaos.summary(result));

        // No query in verify.sql can see a job that isn't there any more.
        assertThat(result.enqueued()).hasSize(JOBS);
        assertThat(result.jobs()).extracting(job -> job.number("id")).as("the jobs that are left").isEqualTo(result.enqueued());
        assertThat(result.jobs()).as("%s", chaos).allMatch(job -> job.text("status").equals("succeeded"));

        assertThat(outcomesOf(What.CRASHES, result, chaos)).as("crashes, %s", chaos).hasSizeGreaterThan(20).containsOnly("lease_expired");
        assertThat(outcomesOf(What.STALLS, result, chaos)).as("stalls, %s", chaos).hasSizeGreaterThan(20).containsOnly("fenced");
        assertThat(outcomesOf(What.FAILS, result, chaos)).as("failures, %s", chaos).hasSizeGreaterThan(50).contains("failed")
                .doesNotContain("succeeded");
        assertThat(result.timesWorked()).as("how often the work was done, %s", chaos).isGreaterThan(JOBS);
        checkTheKeys(result, chaos);
        checkTheCounts(result, chaos);
        return result;
    }

    /**
     * A counter may only ever be behind the database, by what was committed without its worker hearing of it. Here a worker dies or freezes in its only
     * handler and never while it writes down a result, so the results agree. A reaper can be cut off in the middle.
     */
    private static void checkTheCounts(Result result, ChaosRun chaos) {
        Map<String, Long> outcomes = result.attempts().stream().collect(Collectors.groupingBy(attempt -> attempt.text("outcome"), Collectors.counting()));
        Map<String, Long> counted = result.counted();

        assertThat(counted.get("succeeded")).as("succeeded, %s", chaos).isEqualTo(outcomes.get("succeeded"));
        assertThat(counted.get("failed")).as("failed, %s", chaos).isEqualTo(outcomes.get("failed"));
        long lost = outcomes.get("lease_expired") + outcomes.get("fenced");
        assertThat(counted.get("lease expired")).as("leases that have ended, %s", chaos).isBetween(lost * 9 / 10, lost);
        assertThat(counted.get("claimed")).as("claimed, %s", chaos).isBetween(result.attempts().size() - lost, (long) result.attempts().size());
    }

    /**
     * The promise of a serialization key, as far as it goes: two handlers of one key are there at the same time only if the first one's
     * worker has lost its lease. That happens here, and it has to, or this check would have nothing to look at.
     */
    private static void checkTheKeys(Result result, ChaosRun chaos) {
        Map<List<Long>, String> outcomes = result.attempts().stream().collect(Collectors.toMap(
                attempt -> List.of(attempt.number("job_id"), attempt.number("attempt_no")), attempt -> attempt.text("outcome")));

        assertThat(ChaosRun.overlaps(result)).as("two handlers of one key at once, %s", chaos).isNotEmpty()
                .allSatisfy(overlap -> assertThat(outcomes.get(List.of(overlap.first().jobId(), (long) overlap.first().attempt())))
                        .isIn("fenced", "lease_expired"));
    }

    /** How the attempts ended that were to end like this. */
    private static List<String> outcomesOf(What what, Result result, ChaosRun chaos) {
        return result.attempts().stream().filter(attempt -> chaos.fate(attempt).what() == what)
                .map(attempt -> attempt.text("outcome")).toList();
    }
}
