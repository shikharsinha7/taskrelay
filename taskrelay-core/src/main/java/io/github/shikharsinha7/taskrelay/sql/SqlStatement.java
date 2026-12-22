package io.github.shikharsinha7.taskrelay.sql;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * One named statement. JDBC only knows {@code ?}, so {@code :word} parameters become question marks, and
 * {@code parameters} remembers which name each one stood for, in order. A name used twice appears twice.
 *
 * @param jdbcSql the text sent to PostgreSQL. It starts with the statement's name in a comment, so that a line in the
 *                server's slow-query log says which statement it was
 */
public record SqlStatement(String name, String jdbcSql, List<String> parameters) {

    /** What a parameter can hide in or look like: a comment, a string, a cast such as ::jsonb. Then the real thing. */
    private static final Pattern TOKEN = Pattern.compile("--[^\\n]*|'(?:[^']|'')*'|::\\w+|:(\\w+)");

    static SqlStatement parse(String name, String text) {
        List<String> parameters = new ArrayList<>();
        String jdbcSql = TOKEN.matcher(text).replaceAll(token -> {
            if (token.group(1) != null) {
                parameters.add(token.group(1));
                return "?";
            }
            return token.group().startsWith("--") ? "" : Matcher.quoteReplacement(token.group());
        });
        return new SqlStatement(name, "/* " + name + " */ " + jdbcSql.strip(), List.copyOf(parameters));
    }

    /** Ready to run on this connection, in whatever transaction it is in. */
    public Query on(Connection connection) {
        return new Query(this, connection);
    }
}
