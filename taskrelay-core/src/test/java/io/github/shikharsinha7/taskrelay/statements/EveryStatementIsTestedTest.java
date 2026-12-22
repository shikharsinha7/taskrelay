package io.github.shikharsinha7.taskrelay.statements;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.TestQueue;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;

/**
 * Runs after every other test class (junit-platform.properties turns class order on) and fails if a statement in
 * statements.sql was never run. So a new statement can't arrive without a test. On its own this class always fails:
 * run the whole module, or the whole package.
 */
@Order(Integer.MAX_VALUE)
class EveryStatementIsTestedTest {

    @Test
    void noStatementGoesUnrun() {
        assertThat(TestQueue.statementsNeverRun()).isEmpty();
    }
}
