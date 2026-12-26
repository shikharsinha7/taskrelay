package io.github.shikharsinha7.taskrelay.support;

import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.function.UnaryOperator;

/** The queue's statements with a mistake in one of them. */
public final class BrokenSql {

    private BrokenSql() {
    }

    /** The replacement has to use the same parameters as the original. */
    public static Statements replacing(String statement, String replacement) {
        return new Statements(SqlFile.parse(change(statement, original -> replacement)));
    }

    /** The text of a statement as it is, without its name. */
    public static String original(String statement) {
        StringBuilder text = new StringBuilder();
        change(statement, original -> {
            text.append(original);
            return original;
        });
        return text.toString();
    }

    /**
     * The whole file with one part of one statement changed. It's changed wherever it occurs in that statement, and it has to
     * occur, so that a mistake which can't be made any more is noticed.
     */
    public static String changing(String statement, String part, String by) {
        return change(statement, original -> {
            if (!original.contains(part)) {
                throw new IllegalArgumentException("nothing in " + statement + " says: " + part);
            }
            return original.replace(part, by);
        });
    }

    private static String change(String statement, UnaryOperator<String> change) {
        String file = read();
        String nameLine = "-- name: " + statement + "\n";
        int start = file.indexOf(nameLine) + nameLine.length();
        if (start < nameLine.length()) {
            throw new IllegalArgumentException("no statement called " + statement);
        }
        int next = file.indexOf("\n-- name:", start);
        int end = next < 0 ? file.length() : next;
        return file.substring(0, start) + change.apply(file.substring(start, end)) + file.substring(end);
    }

    private static String read() {
        try (InputStream file = SqlFile.class.getResourceAsStream("statements.sql")) {
            return new String(file.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
