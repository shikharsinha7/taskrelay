package io.github.shikharsinha7.taskrelay.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.sql.SQLException;
import org.assertj.core.api.AbstractStringAssert;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

/** The PostgreSQL error codes the tests expect, and a way to say "the database refuses this". */
public final class SqlStates {

    public static final String NOT_NULL_VIOLATION = "23502";
    public static final String FOREIGN_KEY_VIOLATION = "23503";
    public static final String UNIQUE_VIOLATION = "23505";
    public static final String CHECK_VIOLATION = "23514";

    private SqlStates() {
    }

    /** Fails unless the action is refused with this code. Returns the message, which names the rule that refused. */
    public static AbstractStringAssert<?> assertRefused(String sqlState, ThrowingCallable action) {
        SQLException[] refusal = new SQLException[1];
        assertThatExceptionOfType(SQLException.class)
                .isThrownBy(action)
                .satisfies(e -> refusal[0] = e)
                .returns(sqlState, SQLException::getSQLState);
        return assertThat(refusal[0].getMessage());
    }
}
