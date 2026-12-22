package io.github.shikharsinha7.taskrelay.support;

import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** The queue's statements with one of them replaced, for tests about what the Java does when that one misbehaves. */
public final class BrokenSql {

    private BrokenSql() {
    }

    /** The replacement has to use the same parameters as the original. */
    public static Statements replacing(String statement, String replacement) {
        String file = read();
        String nameLine = "-- name: " + statement + "\n";
        int start = file.indexOf(nameLine);
        if (start < 0) {
            throw new IllegalArgumentException("no statement called " + statement);
        }
        int end = file.indexOf("\n-- name:", start);
        return new Statements(SqlFile.parse(file.substring(0, start) + nameLine + replacement
                + (end < 0 ? "" : file.substring(end))));
    }

    private static String read() {
        try (InputStream file = SqlFile.class.getResourceAsStream("statements.sql")) {
            return new String(file.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
