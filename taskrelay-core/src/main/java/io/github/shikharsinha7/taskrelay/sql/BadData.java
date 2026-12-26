package io.github.shikharsinha7.taskrelay.sql;

import java.sql.SQLException;

/** PostgreSQL's errors about a value that it can't store (SQLSTATE class 22). They are the caller's mistake and not the database's. */
public final class BadData {

    private BadData() {
    }

    public static boolean isIn(SQLException e) {
        return String.valueOf(e.getSQLState()).startsWith("22");
    }

    /** @param what what can't be stored, "job" for example */
    public static IllegalArgumentException exception(SQLException e, String what) {
        // Not JSON at all, or JSON with an escaped NUL character, which PostgreSQL can't store in jsonb.
        if (e.getSQLState().equals("22P02") || e.getSQLState().equals("22P05")) {
            return new IllegalArgumentException("payload is not JSON that PostgreSQL can store", e);
        }
        // The rest is bad data too: a number with too many digits, a time after the end of the calendar.
        return new IllegalArgumentException("PostgreSQL can't store this " + what + ": "
                + e.getMessage().lines().findFirst().orElse(e.getSQLState()), e);
    }
}
