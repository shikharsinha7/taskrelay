package io.github.shikharsinha7.taskrelay.sql;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Iterator;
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

    /** What the first pattern has left of a statement: strings, which may have a question mark in them, and the parameters. */
    private static final Pattern STRING_OR_PARAMETER = Pattern.compile("'(?:[^']|'')*'|\\?");

    /**
     * The same statement with a number written into its text in place of a parameter.
     *
     * <p>This is for a LIMIT. PostgreSQL can plan a statement once and keep the plan, but only if the plan is as good as one that knows
     * the parameters. With an unknown LIMIT it has to assume that a tenth of all rows are wanted. So it would plan the statement again
     * each time, and for the claim that takes longer than finding the jobs.
     */
    SqlStatement with(String parameter, int number) {
        Iterator<String> names = parameters.iterator();
        List<String> left = new ArrayList<>();
        String text = STRING_OR_PARAMETER.matcher(jdbcSql).replaceAll(found -> {
            if (!found.group().equals("?")) {
                return Matcher.quoteReplacement(found.group());
            }
            String name = names.next();
            if (name.equals(parameter)) {
                return Integer.toString(number);
            }
            left.add(name);
            return "?";
        });
        return new SqlStatement(name, text, List.copyOf(left));
    }

    /** Ready to run on this connection, in whatever transaction it is in. */
    public Query on(Connection connection) {
        return new Query(this, connection);
    }
}
