package io.github.shikharsinha7.taskrelay.mutants;

import io.github.shikharsinha7.taskrelay.support.BrokenSql;

/**
 * Eleven mistakes that are easy to make in statements.sql, each in one statement. The names are those of the table in
 * docs/design.md, section 8.
 */
enum Mutant {

    M1("complete ignores the token", "complete", Mutant.TOKEN, Mutant.ANY_TOKEN),
    M2("fail ignores the token", "fail", Mutant.TOKEN, Mutant.ANY_TOKEN),
    M3("heartbeat ignores the token", "heartbeat", Mutant.TOKEN, Mutant.ANY_TOKEN),
    M4("closing the attempt ignores the token", "complete_attempt", Mutant.TOKEN, Mutant.ANY_TOKEN),
    M5("the reaper forgives the crash: a job never runs out of attempts", "reap", "j.attempts >= j.max_attempts", "FALSE"),
    M6("the reaper leaves the attempt open", "reap", "a.lease_token = e.lease_token", "FALSE"),
    M7("the claim writes no attempt row", "claim_batch",
            "SELECT id, attempts, :worker_id, lease_token FROM claimed", "SELECT id, attempts, :worker_id, lease_token FROM claimed WHERE FALSE"),
    M8("a release uses up the attempt", "release_lease", "attempts = attempts - 1", "attempts = attempts"),
    M9("the claim ignores run_at", "claim_batch", " AND j.run_at <= now()", ""),
    M10("the claim ignores a paused queue", "claim_batch", " AND NOT paused", ""),
    M11("the claim waits for locked rows", "claim_batch", "FOR NO KEY UPDATE SKIP LOCKED", "FOR NO KEY UPDATE");

    private static final String TOKEN = "lease_token = :lease_token";
    private static final String ANY_TOKEN = "(lease_token = :lease_token OR TRUE)"; // the parameter has to stay

    private final String mistake;
    private final String statement;
    private final String original;
    private final String broken;

    Mutant(String mistake, String statement, String original, String broken) {
        this.mistake = mistake;
        this.statement = statement;
        this.original = original;
        this.broken = broken;
    }

    /** statements.sql with this mistake in it. */
    String sql() {
        return BrokenSql.changing(statement, original, broken);
    }

    @Override
    public String toString() {
        return name() + ": " + mistake;
    }
}
