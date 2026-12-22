package io.github.shikharsinha7.taskrelay.sql;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * A file of named SQL statements. Each starts with a line {@code -- name: x} and runs to the next one. The SQL lives in
 * a file of its own because it is the heart of the queue: it can be read from top to bottom, and pasted into psql.
 */
public final class SqlFile {

    private static final String NAME_LINE = "-- name:";

    private final Map<String, SqlStatement> statements;

    private SqlFile(Map<String, SqlStatement> statements) {
        this.statements = statements;
    }

    /** Reads a file that lies next to this class on the classpath. */
    public static SqlFile load(String fileName) {
        try (InputStream file = SqlFile.class.getResourceAsStream(fileName)) {
            if (file == null) {
                throw new IllegalArgumentException("no such SQL file: " + fileName);
            }
            return parse(new String(file.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static SqlFile parse(String text) {
        Map<String, StringBuilder> texts = new LinkedHashMap<>();
        StringBuilder current = new StringBuilder(); // what comes before the first name is a header, and is dropped
        for (String line : text.lines().toList()) {
            if (line.startsWith(NAME_LINE)) {
                String name = line.substring(NAME_LINE.length()).strip();
                current = new StringBuilder();
                if (texts.put(name, current) != null) {
                    throw new IllegalArgumentException("two statements are called " + name);
                }
            } else {
                current.append(line).append('\n');
            }
        }
        Map<String, SqlStatement> statements = new LinkedHashMap<>();
        texts.forEach((name, body) -> statements.put(name, SqlStatement.parse(name, body.toString())));
        return new SqlFile(statements);
    }

    public Set<String> names() {
        return new TreeSet<>(statements.keySet());
    }

    public SqlStatement get(String name) {
        SqlStatement statement = statements.get(name);
        if (statement == null) {
            throw new IllegalArgumentException("no statement called " + name);
        }
        return statement;
    }
}
