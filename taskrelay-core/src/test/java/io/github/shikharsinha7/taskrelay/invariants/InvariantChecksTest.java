package io.github.shikharsinha7.taskrelay.invariants;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.InvariantChecks;
import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import io.github.shikharsinha7.taskrelay.support.TestQueue.Claim;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.testcontainers.containers.Container.ExecResult;

/**
 * The queries in scripts/verify.sql, and whether they can fail. A check that never finds anything looks just like a healthy
 * database. So each one gets databases that are damaged in the ways it's there for. It has to notice, and no other may.
 *
 * <p>Every test has a database of its own, with a job for everything that can happen to a job. The job's type says what that
 * was, and a damage names the job it's about by its type.
 */
class InvariantChecksTest {

    private static final String AT_REST = "v_nothing_left_behind";

    private TestDatabase database;

    @AutoClose
    private TestQueue queue;

    /** Everybody has finished: succeeded at once, or after a failure, a crash, a shutdown or a replay; dead; cancelled; and one is purged. */
    @BeforeEach
    void aDatabaseAtRest() throws SQLException {
        database = TestDatabase.createMigrated();
        queue = TestQueue.create(database);
        queue.execute("CREATE TABLE effects (job_id BIGINT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())");

        succeeds(claim("simple", Map.of("dedupe_key", "d", "enqueue_key", "e1", "serialization_key", "s")));
        succeeds(claim("simple_again", Map.of("dedupe_key", "d", "enqueue_key", "e2", "serialization_key", "s")));

        Claim retried = claim("retried", Map.of());
        queue.fail(retried, "planted", false);
        succeeds(claimAgain(retried));

        Claim zombie = claim("taken_over", Map.of());
        queue.expireLease(zombie.id());
        queue.sql("reap").set("limit", 10).list(row -> row.getLong("id"));
        succeeds(claimAgain(zombie));
        queue.fenced("mark_fenced", zombie).set("error", "came back").update();

        Claim stopped = claim("released", Map.of());
        queue.fenced("release_lease", stopped).set("delay_seconds", 0).list(row -> row.getLong("job_id"));
        succeeds(claimAgain(stopped));

        Claim unlucky = claim("replayed", Map.of("max_attempts", 1));
        queue.fail(unlucky, "planted", false);
        queue.sql("replay_dead").set("id", unlucky.id()).set("delay_seconds", 0).list(row -> row.getLong("id"));
        succeeds(claimAgain(unlucky));

        queue.fail(claim("dead", Map.of()), "planted", true);
        long cancelled = queue.enqueue(Map.of("type", "cancelled"));
        queue.execute("UPDATE jobs SET status = 'cancelled', finished_at = now() WHERE id = ?", cancelled);

        succeeds(claim("purged", Map.of()));
        damage("UPDATE effects SET applied_at = now() - interval '8 days' WHERE job_id = {purged}",
                "UPDATE jobs SET finished_at = now() - interval '8 days' + interval '1 second' WHERE id = {purged}");
        succeeds(claim("scheduled", Map.of()));
        damage("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at)"
                + " SELECT 'nightly', '0 0 2 * * *', name, 'scheduled', now() FROM queues");
        damage("INSERT INTO schedule_runs (schedule_id, scheduled_for, outcome, job_id, created_at, skipped_to)"
                + " SELECT id, slot, outcome, job, at, skipped_to FROM schedules, (VALUES (now(), 'ENQUEUED', {scheduled}, now(), NULL),"
                + " (now() - interval '1 hour', 'SKIPPED_MISSED', NULL, now(), now()),"
                + " (now() - interval '8 days', 'ENQUEUED', {purged}, now() - interval '8 days', NULL)) runs (slot, outcome, job, at, skipped_to)");
        purge();
        damage("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at, enabled)"
                + " SELECT 'switched off', '0 0 2 * * *', name, 'scheduled', now() - interval '1 year', FALSE FROM queues");
    }

    /** And some haven't. One lease ended a moment ago, which is what a reaper is there for. Another queue has the same keys. */
    private void workGoesOn() throws SQLException {
        Map<String, Object> keys = Map.of("dedupe_key", "live", "enqueue_key", "live", "serialization_key", "live");
        claim("running", keys);
        claim("running_too", Map.of());
        queue.expireLease(claim("late", Map.of()).id());
        queue.enqueue(Map.of("type", "waiting"));
        queue.enqueue(Map.of("type", "waiting_for_its_key", "serialization_key", "live"));
        queue.enqueue(Map.of("type", "delayed", "delay_seconds", 3600));
        try (TestQueue other = TestQueue.create(database)) {
            other.enqueue(keys);
            assertThat(other.claimKeyed("w")).isPresent();
        }
    }

    private void purge() throws SQLException {
        Long[] old = {queue.row("SELECT id FROM jobs WHERE type = 'purged'").number("id")};
        assertThat(queue.sql("purge_finished").set("ids", old).set("keep_seconds", 7 * 86_400).first(row -> row.getInt("deleted"))).contains(1);
    }

    @Test
    void aHealthyDatabaseHasNoViolations() throws SQLException {
        assertThat(violations()).isEmpty();

        workGoesOn();
        assertThat(violations()).as("while there is work").containsOnlyKeys(AT_REST);
    }

    // ---- the damages

    /** @param busy whether the damage needs jobs that are waiting or running */
    record Damage(String check, String what, boolean busy, String... sql) {

        @Override
        public String toString() {
            return check + ": " + what;
        }
    }

    static final List<Damage> DAMAGES = List.of(
            atRest("v_attempts_consistent", "an attempt is missing",
                    "DELETE FROM job_attempts WHERE job_id = {retried} AND attempt_no = 1"),
            atRest("v_attempts_consistent", "the only attempt is missing",
                    "DELETE FROM job_attempts WHERE job_id = {dead}"),
            atRest("v_attempts_consistent", "the attempts are numbered 2 and 3",
                    "UPDATE job_attempts SET attempt_no = 3 WHERE job_id = {retried} AND attempt_no = 1"),
            atRest("v_attempts_consistent", "the attempts are numbered 0 and 2",
                    "UPDATE job_attempts SET attempt_no = 0 WHERE job_id = {retried} AND attempt_no = 1"),
            atRest("v_attempts_consistent", "there is an attempt too many",
                    "INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token, outcome)"
                            + " VALUES ({retried}, 3, 'w', gen_random_uuid(), 'failed')"),
            atRest("v_attempts_consistent", "a replay that counted from zero again",
                    "UPDATE jobs SET attempts_before = 0, attempts = 1 WHERE id = {replayed}"),
            atRest("v_attempts_consistent", "more attempts than allowed",
                    "ALTER TABLE jobs DROP CONSTRAINT jobs_attempts_bounded",
                    "UPDATE jobs SET max_attempts = 1 WHERE id = {retried}"),

            atRest("v_one_winning_attempt", "a job that succeeded, and none of its attempts did",
                    "UPDATE job_attempts SET outcome = 'failed' WHERE job_id = {simple}"),
            atRest("v_one_winning_attempt", "a job that succeeded without ever being claimed",
                    "DELETE FROM job_attempts WHERE job_id = {simple}",
                    "UPDATE jobs SET attempts = 0 WHERE id = {simple}"),
            atRest("v_one_winning_attempt", "the zombie succeeded too",
                    "UPDATE job_attempts SET outcome = 'succeeded' WHERE job_id = {taken_over}"),
            atRest("v_one_winning_attempt", "a dead job, and its attempt succeeded",
                    "UPDATE job_attempts SET outcome = 'succeeded' WHERE job_id = {dead}"),

            atRest("v_open_attempts", "the reaper left the attempt open",
                    "UPDATE job_attempts SET outcome = NULL WHERE job_id = {taken_over} AND attempt_no = 1"),
            busy("v_open_attempts", "a running job whose attempt is closed",
                    "UPDATE job_attempts SET outcome = 'failed' WHERE job_id = {running}"),
            busy("v_open_attempts", "a running job that nobody has claimed",
                    "DELETE FROM job_attempts WHERE job_id = {running}",
                    "UPDATE jobs SET attempts = 0 WHERE id = {running}"),
            busy("v_open_attempts", "a running job whose attempt has another token",
                    "UPDATE jobs SET lease_token = gen_random_uuid() WHERE id = {running}"),

            atRest("v_nothing_left_behind", "a job nobody has claimed",
                    "INSERT INTO jobs (queue, type) SELECT name, 'forgotten' FROM queues"),
            atRest("v_nothing_left_behind", "a job that is still running",
                    "INSERT INTO jobs (queue, type) SELECT name, 'stuck' FROM queues",
                    "UPDATE jobs SET status = 'running', attempts = 1, worker_id = 'w', lease_until = now() + interval '1 hour',"
                            + " lease_token = '00000000-0000-0000-0000-000000000001' WHERE id = {stuck}",
                    "INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)"
                            + " VALUES ({stuck}, 1, 'w', '00000000-0000-0000-0000-000000000001')"),

            busy("v_stale_leases", "a lease that ended 31 seconds ago, and no reaper came",
                    "UPDATE jobs SET lease_until = now() - interval '31 seconds' WHERE id = {running}"),

            atRest("v_effect_exactly_once", "the work was done twice",
                    "INSERT INTO effects VALUES ({simple})"),
            atRest("v_effect_exactly_once", "the work was never done",
                    "DELETE FROM effects WHERE job_id = {simple}"),

            atRest("v_effect_without_success", "work for a job that is dead",
                    "INSERT INTO effects VALUES ({dead})"),
            busy("v_effect_without_success", "a running job's work has been committed already",
                    "INSERT INTO effects VALUES ({running})"),
            atRest("v_effect_without_success", "work for a job that doesn't exist",
                    "INSERT INTO effects VALUES (-1)"),
            atRest("v_effect_without_success", "the job is gone, and no job that finished so late was purged",
                    "DELETE FROM jobs WHERE id = {simple}"),
            atRest("v_effect_without_success", "a job of three days ago is gone, and only older ones were purged",
                    "UPDATE effects SET applied_at = now() - interval '3 days' WHERE job_id = {simple}",
                    "DELETE FROM jobs WHERE id = {simple}"),
            atRest("v_effect_without_success", "a job of long ago is gone, and none was ever purged",
                    "DELETE FROM purged_jobs", "DELETE FROM schedule_runs WHERE outcome = 'ENQUEUED' AND job_id IS NULL"),

            atRest("v_dead_have_reason", "dead without a reason",
                    "ALTER TABLE jobs DROP CONSTRAINT jobs_dead_has_error",
                    "UPDATE jobs SET last_error = NULL WHERE id = {dead}"),
            atRest("v_dead_have_reason", "dead since nobody knows when",
                    "ALTER TABLE jobs DROP CONSTRAINT jobs_terminal_finished",
                    "UPDATE jobs SET finished_at = NULL WHERE id = {dead}"),

            busy("v_dedupe_unique", "two jobs wait with one dedupe key",
                    "DROP INDEX jobs_dedupe_uq",
                    "UPDATE jobs SET dedupe_key = 'same' WHERE type IN ('waiting', 'delayed')"),
            busy("v_dedupe_unique", "one waits and one runs with the same dedupe key",
                    "DROP INDEX jobs_dedupe_uq",
                    "UPDATE jobs SET dedupe_key = 'live' WHERE id = {waiting}"),

            atRest("v_enqueue_key_unique", "one request created two jobs, long ago",
                    "DROP INDEX jobs_enqueue_key_uq",
                    "UPDATE jobs SET enqueue_key = 'same' WHERE type IN ('simple', 'dead')"),

            busy("v_one_running_per_key", "two jobs of one serialization key run at once",
                    "DROP INDEX jobs_one_running_per_key_uq",
                    "UPDATE jobs SET serialization_key = 'live' WHERE id = {late}"),

            atRest("v_schedule_runs_linked", "a slot without its job",
                    "UPDATE schedule_runs SET job_id = NULL WHERE job_id = {scheduled}"),
            atRest("v_schedule_runs_linked", "a slot of three days ago without its job, and only older ones were purged",
                    "UPDATE schedule_runs SET job_id = NULL, created_at = now() - interval '3 days' WHERE job_id = {scheduled}"),
            atRest("v_schedule_runs_linked", "a slot of long ago without its job, and none was ever purged",
                    "DELETE FROM purged_jobs", "DELETE FROM effects WHERE applied_at < now() - interval '1 day'"),

            atRest("v_overdue_schedules", "a schedule that was due 31 seconds ago, and no scheduler came",
                    "UPDATE schedules SET next_run_at = now() - interval '31 seconds' WHERE enabled"));

    @ParameterizedTest(name = "{0}")
    @FieldSource("DAMAGES")
    void theRightCheckNoticesAndNoOther(Damage damage) throws SQLException {
        if (damage.busy()) {
            workGoesOn();
        }

        damage(damage.sql());

        Map<String, List<Row>> violations = violations();
        if (damage.busy()) {
            violations.remove(AT_REST);
        }
        assertThat(violations).containsOnlyKeys(damage.check());
        assertThat(violations.get(damage.check())).as("each row says where it comes from")
                .allSatisfy(row -> assertThat(row.text("violated")).isEqualTo(damage.check()));
    }

    /** So a new check can't be added without a test that has seen it fail. */
    @Test
    void everyCheckHasBeenSeenToFail() {
        assertThat(DAMAGES.stream().map(Damage::check).collect(Collectors.toSet())).isEqualTo(InvariantChecks.names());
    }

    // ---- the file as a script

    @Test
    void inPsqlNoOutputMeansThatAllIsWell() throws Exception {
        assertThat(database.psql(InvariantChecks.script()))
                .returns(0, ExecResult::getExitCode).returns("", ExecResult::getStdout).returns("", ExecResult::getStderr);

        damage("DELETE FROM effects WHERE job_id = {simple}");
        assertThat(database.psql(InvariantChecks.script()).getStdout()).startsWith("v_effect_exactly_once|").hasLineCount(1);
    }

    /** Otherwise a script that couldn't look would be taken for one that found nothing. */
    @Test
    void inPsqlAnErrorIsNotTakenForAllIsWell() throws Exception {
        queue.execute("DROP TABLE effects");

        assertThat(database.psql(InvariantChecks.script())).returns(3, ExecResult::getExitCode)
                .satisfies(result -> assertThat(result.getStderr()).contains("relation \"effects\" does not exist"));
    }

    // ---- helpers

    private static Damage atRest(String check, String what, String... sql) {
        return new Damage(check, what, false, sql);
    }

    private static Damage busy(String check, String what, String... sql) {
        return new Damage(check, what, true, sql);
    }

    /** {@code {dead}} stands for the id of the job of that type. */
    private void damage(String... statements) throws SQLException {
        for (String sql : statements) {
            queue.execute(sql.replaceAll("\\{(\\w+)}", "(SELECT id FROM jobs WHERE type = '$1')"));
        }
    }

    private Map<String, List<Row>> violations() throws SQLException {
        try (Connection connection = database.connect()) {
            return InvariantChecks.violations(connection);
        }
    }

    private Claim claim(String type, Map<String, Object> settings) throws SQLException {
        Map<String, Object> job = new HashMap<>(settings);
        job.put("type", type);
        long id = queue.enqueue(job);
        Claim claim = settings.containsKey("serialization_key") ? queue.claimKeyed("w").orElseThrow() : queue.claimOne("w");
        assertThat(claim.id()).as("the only job that was ready").isEqualTo(id);
        return claim;
    }

    private Claim claimAgain(Claim before) throws SQLException {
        queue.makeReady(before.id());
        return queue.claimOne("w");
    }

    private void succeeds(Claim claim) throws SQLException {
        queue.execute("INSERT INTO effects VALUES (?)", claim.id());
        assertThat(queue.complete(claim)).isTrue();
    }
}
