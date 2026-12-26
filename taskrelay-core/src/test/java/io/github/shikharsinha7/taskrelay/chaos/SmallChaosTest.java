package io.github.shikharsinha7.taskrelay.chaos;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.Kind;
import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.Result;
import io.github.shikharsinha7.taskrelay.chaos.ChaosRun.WakeUp;
import io.github.shikharsinha7.taskrelay.chaos.Fate.Odds;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link ChaosTest} in a few seconds and without luck, for {@code MutantsTest}, which runs it against broken copies of the SQL.
 * The plan is always the same one, with ten times as many misfortunes, and a stalled worker wakes up only when its job is over.
 * So whether this run sees a mistake depends on the mistake and not on the moment.
 */
@Tag("chaos")
@Timeout(120)
class SmallChaosTest {

    @Test
    void theInvariantsHold() throws Exception {
        Result result = new ChaosRun(Kind.TRANSACTIONAL, 100, 12, new Odds(6, 6, 6), WakeUp.ONCE_THE_JOB_IS_OVER, 0, 63).run();

        assertThat(result.violations()).isEmpty();
        assertThat(result.jobs()).hasSize(100).allMatch(job -> job.text("status").equals("succeeded"));
    }
}
