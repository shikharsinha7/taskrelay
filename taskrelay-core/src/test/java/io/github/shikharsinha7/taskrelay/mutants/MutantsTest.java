package io.github.shikharsinha7.taskrelay.mutants;

import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M1;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M10;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M11;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M2;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M3;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M4;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M5;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M6;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M7;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M8;
import static io.github.shikharsinha7.taskrelay.mutants.Mutant.M9;
import static io.github.shikharsinha7.taskrelay.mutants.MutantsTest.Layer.CHAOS;
import static io.github.shikharsinha7.taskrelay.mutants.MutantsTest.Layer.POISON;
import static io.github.shikharsinha7.taskrelay.mutants.MutantsTest.Layer.STATEMENTS;
import static io.github.shikharsinha7.taskrelay.mutants.MutantsTest.Layer.ZOMBIE;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.BrokenSql;
import io.github.shikharsinha7.taskrelay.support.Quiet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.FieldSource;

/**
 * Tests of the tests. Each {@link Mutant} breaks the queue in one place, and then the real tests run against it, unchanged. The
 * table says which of them notice, by which test and with which complaint, and which of them don't. A catch for another reason, or
 * by luck, is not a catch.
 *
 * <p>All combinations start together, a few at a time, because most of what they do is wait for leases.
 */
@Tag("mutants")
@Timeout(240)
class MutantsTest {

    /** Four kinds of tests, from the smallest to the largest. */
    enum Layer {
        /** One statement at a time, with the dangerous moments staged. */
        STATEMENTS("statements.ClaimStatementTest", "statements.FencingStatementTest", "statements.ReapStatementTest",
                "statements.RetryStatementTest"),
        /** Two whole workers, and a job that both of them think is theirs. */
        ZOMBIE("worker.ZombieWorkerTest"),
        /** A job that kills its worker every time. */
        POISON("worker.PoisonPillTest"),
        /** Many workers, many misfortunes, and the invariant queries at the end. */
        CHAOS("chaos.SmallChaosTest");

        private final List<String> testClasses;

        Layer(String... testClasses) {
            this.testClasses = List.of(testClasses);
        }
    }

    private static final String STAGED_ZOMBIE = "FencingStatementTest.aZombieCannotTouchTheJobItLost";

    static final List<Expected> TABLE = List.of(
            caught(M1, STATEMENTS, STAGED_ZOMBIE, "[complete]"),
            // Of the three tests in there only this one: once the job is over, its status alone turns the zombie away.
            caught(M1, ZOMBIE, "ZombieWorkerTest.aZombieThatWakesUpWhileAnotherIsAtWorkDoesNotTakeTheJobBack", "\"fenced\", null"),
            missed(M1, CHAOS),

            caught(M2, STATEMENTS, STAGED_ZOMBIE, "[fail]"),
            missed(M2, ZOMBIE),
            missed(M2, CHAOS),

            caught(M3, STATEMENTS, STAGED_ZOMBIE, "[heartbeat]"),
            missed(M3, ZOMBIE),
            missed(M3, CHAOS),

            caught(M4, STATEMENTS, STAGED_ZOMBIE, "[complete_attempt]"),
            missed(M4, ZOMBIE),
            missed(M4, CHAOS),

            caught(M5, STATEMENTS, "ReapStatementTest.aJobThatKillsEveryWorkerRunsOutOfAttemptsAndDies", " dead\"]"),
            caught(M5, POISON, "PoisonPillTest.aJobThatKillsItsWorkerEveryTimeEndsDeadAndCanBeReplayedOnceItIsFixed",
                    "expected: \"dead\""),
            missed(M5, CHAOS),

            caught(M6, STATEMENTS, "ReapStatementTest.onlyTheAttemptThatLostItsLeaseIsClosedAsExpired", "lease_expired"),
            caught(M6, CHAOS, "SmallChaosTest.theInvariantsHold", "v_open_attempts"),

            caught(M7, STATEMENTS, "ClaimStatementTest.theClaimCountsTheAttemptAndGivesTheJobALeaseByTheDatabasesClock",
                    "Expected size: 1 but was: 0"),
            caught(M7, CHAOS, "SmallChaosTest.theInvariantsHold", "v_attempts_consistent"),

            caught(M8, STATEMENTS, "RetryStatementTest.aReleasedJobGetsItsAttemptBack", "expected: 0"),
            missed(M8, CHAOS),

            caught(M9, STATEMENTS, "ClaimStatementTest.delayedJobsWaitForTheirTime", "Expecting empty"),
            missed(M9, CHAOS),

            caught(M10, STATEMENTS, "ClaimStatementTest.aPausedQueueGivesNothing", "Expecting empty"),
            missed(M10, CHAOS),

            caught(M11, STATEMENTS, "ClaimStatementTest.aJobAnotherWorkerIsClaimingIsSkippedNotWaitedFor", "lock timeout"),
            missed(M11, CHAOS));

    /** @param test the test that has to fail, or null if all of them have to pass */
    record Expected(Mutant mutant, Layer layer, String test, String complaint) {

        @Override
        public String toString() {
            return mutant + ": " + (test == null ? "not noticed by " + layer : "caught by " + test);
        }
    }

    private static Expected caught(Mutant mutant, Layer layer, String test, String complaint) {
        return new Expected(mutant, layer, test, complaint);
    }

    private static Expected missed(Mutant mutant, Layer layer) {
        return new Expected(mutant, layer, null, null);
    }

    private static final int AT_ONCE = 4;

    private static final Quiet quiet = new Quiet();
    private static final ExecutorService runs = Executors.newFixedThreadPool(AT_ONCE);
    private static final Map<Expected, Future<Map<String, String>>> failures = new HashMap<>();
    private static final Map<Layer, Future<Map<String, String>>> failuresOfTheUnbroken = new HashMap<>();

    @BeforeAll
    static void startEverything() {
        String unbroken = BrokenSql.changing("claim_batch", "SKIP LOCKED", "SKIP LOCKED");
        for (Layer layer : Layer.values()) {
            failuresOfTheUnbroken.put(layer, runs.submit(() -> new BrokenQueue(unbroken).failuresOf(layer.testClasses)));
        }
        for (Expected expected : TABLE) {
            failures.put(expected, runs.submit(() ->
                    new BrokenQueue(expected.mutant().sql()).failuresOf(expected.layer().testClasses)));
        }
    }

    @AfterAll
    static void stopEverything() {
        runs.shutdownNow();
        quiet.close();
    }

    @ParameterizedTest
    @FieldSource("TABLE")
    void eachMistakeIsNoticedWhereTheTableSaysAndNotWhereItDoesNot(Expected expected) throws Exception {
        Map<String, String> failed = failures.get(expected).get();

        if (expected.test() == null) {
            assertThat(failed).isEmpty();
        } else {
            assertThat(failed).containsKey(expected.test());
            if (expected.layer() != STATEMENTS) { // those are small, and several may stumble over the same mistake
                assertThat(failed).hasSize(1);
            }
            assertThat(failed.get(expected.test())).contains(expected.complaint());
        }
    }

    /** Otherwise a failure above could be the doing of this class and not of the mutant. */
    @ParameterizedTest
    @EnumSource
    void withoutAMistakeEverythingPasses(Layer layer) throws Exception {
        assertThat(failuresOfTheUnbroken.get(layer).get()).isEmpty();
    }
}
