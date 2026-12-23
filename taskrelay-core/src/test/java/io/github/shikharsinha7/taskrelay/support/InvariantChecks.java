package io.github.shikharsinha7.taskrelay.support;

import io.github.shikharsinha7.taskrelay.sql.Query;
import io.github.shikharsinha7.taskrelay.sql.SqlFile;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** scripts/verify.sql, for tests. They look at the whole database, so a test that uses them needs one of its own. */
public final class InvariantChecks {

    /** The same as the script's own default. */
    public static final int GRACE_SECONDS = 30;

    private static final SqlFile CHECKS = SqlFile.parse(script());

    private InvariantChecks() {
    }

    /** The file as it is, for psql. */
    public static String script() {
        try (InputStream file = InvariantChecks.class.getResourceAsStream("verify.sql")) {
            return new String(file.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Set<String> names() {
        return CHECKS.names();
    }

    /** Runs every check. Returns the ones that found something, with what they found. Empty: all is well. */
    public static Map<String, List<Row>> violations(Connection connection) throws SQLException {
        Map<String, List<Row>> violations = new TreeMap<>();
        for (String name : CHECKS.names()) {
            Query check = CHECKS.get(name).on(connection);
            if (CHECKS.get(name).parameters().contains("grace_seconds")) {
                check.set("grace_seconds", GRACE_SECONDS);
            }
            List<Row> rows = check.list(Row::of);
            if (!rows.isEmpty()) {
                violations.put(name, rows);
            }
        }
        return violations;
    }
}
